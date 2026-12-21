use std::{
    ffi::CString,
    fs::{self, File},
    io::{self, Write},
    ops::{Deref, DerefMut},
    os::unix::{ffi::OsStrExt, io::AsRawFd},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{ensure, Context};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};
use uuid::Uuid;

use super::{enterprise, paths::ProtectedTrees, EnterpriseBinding};
use crate::{backup::pg_basebackup::validate_s3_root, fs::overlay, Error, Result};

pub const BINDING_FILE: &str = ".pbkfs-binding.json";
pub const LOCK_FILE: &str = ".pbkfs-lock";
const PROBACKUP_VERSION: u32 = 2;
const BASEBACKUP_VERSION: u32 = 3;
const BASEBACKUP_EXTERNAL_VERSION: u32 = 4;
const BASEBACKUP_S3_VERSION: u32 = 5;

fn legacy_diff_format() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LockMarker {
    pub mount_id: Uuid,
    pub diff_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BindingHeader {
    pub binding_id: Uuid,
    pub pbk_target_path: PathBuf,
    pub created_at: u64,
    pub last_used_at: u64,
    pub owner_pid: i32,
    pub owner_host: String,
    pub pbkfs_version: String,
    /// Storage capabilities of the writer, independent of the package version.
    #[serde(default = "legacy_diff_format")]
    pub diff_format_version: u32,
    pub state: BindingState,
}

/// The original pg_probackup wire layout, including its required source fields.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BindingRecord {
    #[serde(flatten)]
    pub header: BindingHeader,
    pub instance_name: String,
    pub backup_id: String,
    pub pbk_store_path: PathBuf,
    /// Marker that this diff directory has ever been mounted with `--no-wal`.
    /// Defaults to false for backward compatibility with older binding files.
    #[serde(default)]
    pub no_wal_used: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct NativeBinding {
    #[serde(flatten)]
    pub header: BindingHeader,
    pub source: NativeSource,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
enum NativeType {
    #[serde(rename = "pg_basebackup")]
    PgBasebackup,
    #[serde(rename = "pg_basebackup_s3")]
    PgBasebackupS3,
}

impl NativeType {
    fn for_roots(roots: &[PathBuf]) -> Self {
        // As in Chain, reserve the scheme even for malformed URIs.
        if roots
            .iter()
            .any(|p| p.as_os_str().as_bytes().starts_with(b"s3:"))
        {
            Self::PgBasebackupS3
        } else {
            Self::PgBasebackup
        }
    }

    fn validate_force(&self, force: bool) -> Result<()> {
        ensure!(
            !force || *self != Self::PgBasebackupS3,
            "--force is not supported for pg_basebackup_s3"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Eq)]
#[serde(deny_unknown_fields)]
pub struct NativeSource {
    #[serde(rename = "type")]
    kind: NativeType,
    pub roots: Vec<PathBuf>,
    pub identity: Vec<String>,
    /// All external targets across the chain. Only v4 permits this field.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "nonempty_external"
    )]
    pub external: Vec<PathBuf>,
}

// An explicitly empty list is invalid in every version.
fn nonempty_external<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Vec<PathBuf>, D::Error> {
    let paths = Vec::<PathBuf>::deserialize(deserializer)?;
    if paths.is_empty() {
        return Err(serde::de::Error::custom(
            "source.external must not be empty",
        ));
    }
    Ok(paths)
}

// Path equality normalizes separators and dot components, including the // in s3://.
fn same_spelling(a: &[PathBuf], b: &[PathBuf]) -> bool {
    a.iter()
        .map(|p| p.as_os_str())
        .eq(b.iter().map(|p| p.as_os_str()))
}

fn validate_s3_roots(roots: &[PathBuf], external: &[PathBuf]) -> Result<()> {
    ensure!(
        external.is_empty(),
        "pg_basebackup_s3 does not support --pg-external or source.external"
    );
    let mut seen = std::collections::HashSet::new();
    for root in roots {
        validate_s3_root(root)?;
        ensure!(
            seen.insert(root.as_os_str()),
            "duplicate pg_basebackup_s3 root: {}",
            root.display()
        );
    }
    Ok(())
}

impl PartialEq for NativeSource {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.matches_roots(&other.roots)
            && self.identity == other.identity
            && self.external == other.external
    }
}

impl NativeSource {
    fn matches_roots(&self, roots: &[PathBuf]) -> bool {
        match self.kind {
            NativeType::PgBasebackup => self.roots == roots,
            NativeType::PgBasebackupS3 => same_spelling(&self.roots, roots),
        }
    }

    fn format_version(&self) -> u32 {
        if self.kind == NativeType::PgBasebackupS3 {
            BASEBACKUP_S3_VERSION
        } else if self.external.is_empty() {
            BASEBACKUP_VERSION
        } else {
            BASEBACKUP_EXTERNAL_VERSION
        }
    }

    /// Only local inputs participate in physical overlap checks during mount and cleanup.
    pub(crate) fn inputs(&self) -> impl Iterator<Item = &PathBuf> {
        let roots: &[PathBuf] = match self.kind {
            NativeType::PgBasebackup => &self.roots,
            NativeType::PgBasebackupS3 => &[],
        };
        roots.iter().chain(&self.external)
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            !self.roots.is_empty() && self.roots.len() == self.identity.len(),
            "pg_basebackup binding requires a nonempty chain and one identity per root"
        );
        match self.kind {
            NativeType::PgBasebackup => self.validate_local_roots()?,
            NativeType::PgBasebackupS3 => validate_s3_roots(&self.roots, &self.external)?,
        }
        for (root, hash) in self.roots.iter().zip(&self.identity) {
            ensure!(
                hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit()),
                "invalid pg_basebackup SHA256 identity for {}",
                root.display()
            );
        }
        Ok(())
    }

    fn validate_local_roots(&self) -> Result<()> {
        ensure!(
            self.external.windows(2).all(|pair| pair[0] < pair[1]),
            "pg_basebackup source.external must be sorted and unique"
        );
        for (i, root) in self.inputs().enumerate() {
            ensure!(
                root.is_absolute()
                    && !root.as_os_str().as_bytes().contains(&0)
                    && !root
                        .components()
                        .any(|c| c == std::path::Component::ParentDir),
                "invalid pg_basebackup root: {}",
                root.display()
            );
            ensure!(
                !self
                    .inputs()
                    .take(i)
                    .any(|p| p.starts_with(root) || root.starts_with(p)),
                "overlapping pg_basebackup roots at {}",
                root.display()
            );
        }
        Ok(())
    }
}

impl NativeBinding {
    pub fn new(
        roots: &[PathBuf],
        identity: &[String],
        target: &Path,
        pid: i32,
        host: &str,
    ) -> Result<Self> {
        Self::new_with_external(roots, identity, &[], target, pid, host)
    }

    pub fn new_with_external(
        roots: &[PathBuf],
        identity: &[String],
        external: &[PathBuf],
        target: &Path,
        pid: i32,
        host: &str,
    ) -> Result<Self> {
        let source = NativeSource {
            kind: NativeType::for_roots(roots),
            roots: roots.to_vec(),
            identity: identity.to_vec(),
            external: external.to_vec(),
        };
        source.validate()?;
        Ok(Self {
            header: BindingHeader::new(
                source.format_version(),
                target.into(),
                pid,
                host.into(),
                env!("CARGO_PKG_VERSION").into(),
            ),
            source,
        })
    }

    fn validate(&self) -> Result<()> {
        ensure!(
            self.header.diff_format_version == self.source.format_version(),
            "pg_basebackup requires diff format version 3 without source.external or 4 with a nonempty source.external; pg_basebackup_s3 requires version 5"
        );
        self.source.validate()
    }

    /// Reject a different source before opening any layer. Local paths are
    /// compared after canonicalization by Chain; S3 URIs must already be exact.
    pub(crate) fn validate_mount_args(
        previous: Option<&Self>,
        roots: &[PathBuf],
        external: &[PathBuf],
        force: bool,
    ) -> Result<()> {
        let kind = NativeType::for_roots(roots);
        if let Some(b) = previous {
            ensure!(
                kind == b.source.kind,
                "cannot change source type of an existing diff"
            );
        }
        kind.validate_force(force)?;
        if kind == NativeType::PgBasebackupS3 {
            validate_s3_roots(roots, external)?;
            if let Some(b) = previous {
                b.validate_roots(roots)?;
            }
        }
        Ok(())
    }

    fn validate_roots(&self, roots: &[PathBuf]) -> Result<()> {
        ensure!(self.source.matches_roots(roots), "pg_basebackup paths or order differ from binding; use the original chain or a fresh diff");
        Ok(())
    }

    pub fn validate_chain(&self, roots: &[PathBuf], identity: &[String]) -> Result<()> {
        self.validate_chain_with_external(roots, identity, &[])
    }

    pub fn validate_chain_with_external(
        &self,
        roots: &[PathBuf],
        identity: &[String],
        external: &[PathBuf],
    ) -> Result<()> {
        self.validate_roots(roots)?;
        ensure!(
            same_spelling(&self.source.external, external),
            "pg_basebackup external paths differ from binding; restore the original targets or use a fresh diff"
        );
        ensure!(self.source.identity == identity, "pg_basebackup identity differs from binding; restore the original backups or use a fresh diff");
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum Binding {
    PgProbackup(BindingRecord),
    PgBasebackup(NativeBinding),
    PgProbackupS3(EnterpriseBinding),
}

impl Deref for BindingRecord {
    type Target = BindingHeader;
    fn deref(&self) -> &Self::Target {
        &self.header
    }
}

impl DerefMut for BindingRecord {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.header
    }
}

impl Deref for Binding {
    type Target = BindingHeader;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::PgProbackup(b) => &b.header,
            Self::PgBasebackup(b) => &b.header,
            Self::PgProbackupS3(b) => &b.header,
        }
    }
}

impl Binding {
    /// Read the version before selecting a schema. Never try a different schema on error.
    pub fn load(dir: &Path) -> Result<Option<Self>> {
        let path = dir.join(BINDING_FILE);
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
            Ok(m) => ensure!(
                m.is_file(),
                "not a regular binding file: {}",
                path.display()
            ),
        }
        let bytes = fs::read(&path)?;
        #[derive(Deserialize)]
        struct Version {
            #[serde(default = "legacy_diff_format")]
            diff_format_version: u32,
            #[serde(flatten)]
            fields: std::collections::BTreeMap<String, serde::de::IgnoredAny>,
        }
        let version: Version = serde_json::from_slice(&bytes)
            .with_context(|| format!("invalid binding {}", path.display()))?;
        let fields = version.fields;
        let binding = match version.diff_format_version {
            1..=PROBACKUP_VERSION if !fields.contains_key("source") => {
                Self::PgProbackup(serde_json::from_slice(&bytes)?)
            }
            enterprise::VERSION if !["instance_name", "backup_id", "pbk_store_path", "no_wal_used"]
                .iter().any(|key| fields.contains_key(*key)) => {
                let binding: EnterpriseBinding = serde_json::from_slice(&bytes)?;
                binding.validate()?;
                Self::PgProbackupS3(binding)
            }
            BASEBACKUP_VERSION | BASEBACKUP_EXTERNAL_VERSION | BASEBACKUP_S3_VERSION if !["instance_name", "backup_id", "pbk_store_path", "no_wal_used"]
                .iter().any(|key| fields.contains_key(*key)) => {
                let native: NativeBinding = serde_json::from_slice(&bytes)
                    .with_context(|| format!("invalid pg_basebackup binding {}", path.display()))?;
                native.validate()?;
                Self::PgBasebackup(native)
            }
            v => return Err(Error::Cli(format!(
                "unsupported diff format version {v} in {} for this source (pg_probackup: 1/2, pg_basebackup: 3/4, pg_basebackup_s3: 5, pg_probackup_s3: 6); use a compatible PBKFS binary",
                dir.display()
            )).into()),
        };
        Ok(Some(binding))
    }

    fn validate_update(&self, previous: Option<&Self>) -> Result<()> {
        match self {
            Self::PgProbackup(b) => ensure!(
                b.diff_format_version == PROBACKUP_VERSION,
                "pg_probackup writes require diff format version 2"
            ),
            Self::PgBasebackup(b) => b.validate()?,
            Self::PgProbackupS3(b) => b.validate()?,
        }
        if let Some(old) = previous {
            ensure!(
                old.binding_id == self.binding_id,
                "diff binding changed; retry mount"
            );
            match (old, self) {
                (Self::PgProbackup(a), Self::PgProbackup(b)) => {
                    a.validate_store_path(&b.pbk_store_path)?;
                    a.validate_binding_args(Some(&b.instance_name), Some(&b.backup_id))?;
                    ensure!(
                        !a.no_wal_used || b.no_wal_used,
                        "cannot clear --no-wal history"
                    );
                }
                (Self::PgProbackupS3(a), Self::PgProbackupS3(b)) => {
                    ensure!(a.source == b.source, "pg_probackup_s3 identity changed")
                }
                (Self::PgBasebackup(a), Self::PgBasebackup(b)) => {
                    ensure!(
                        a.source.kind == b.source.kind,
                        "cannot change source type of an existing diff"
                    );
                    a.validate_chain_with_external(
                        &b.source.roots,
                        &b.source.identity,
                        &b.source.external,
                    )?;
                }
                _ => anyhow::bail!("cannot change source type of an existing diff"),
            }
        }
        Ok(())
    }

    pub fn write_to_diff(&self, diff: &DiffDir) -> Result<()> {
        diff.lock()?.write_binding(self)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum BindingState {
    Active,
    Released,
    Stale,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiffDir {
    pub path: PathBuf,
    pub writable: bool,
}

impl DiffDir {
    pub fn new<P: AsRef<Path>>(path: P) -> Result<Self> {
        let path = path.as_ref();
        if !path.try_exists()? {
            std::fs::create_dir_all(path)?;
        }
        Self::open(path)
    }

    /// Cleanup must not create the directory it was asked to inspect.
    pub(crate) fn open(path: &Path) -> Result<Self> {
        let meta = fs::metadata(path)
            .with_context(|| format!("cannot inspect diff directory {}", path.display()))?;
        let writable = meta.is_dir() && is_writable(path);
        Ok(Self {
            path: path.to_path_buf(),
            writable,
        })
    }

    pub fn ensure_writable(&self) -> Result<()> {
        if !self.writable {
            return Err(Error::DiffDirNotWritable(self.path.display().to_string()).into());
        }
        Ok(())
    }

    pub fn ensure_directory(&self) -> Result<()> {
        if !fs::metadata(&self.path)?.is_dir() {
            return Err(Error::Cli("diff_dir must be a directory".into()).into());
        }
        Ok(())
    }

    pub fn lock(&self) -> Result<LockedDiff<'_>> {
        let directory = File::open(&self.path)?;
        if unsafe { libc::flock(directory.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error())
                .with_context(|| format!("cannot lock diff directory {}", self.path.display()));
        }
        let locked = LockedDiff {
            diff: self,
            directory,
            owner_pid: std::process::id(),
        };
        self.ensure_writable()?;
        Ok(locked)
    }

    pub fn write_lock(&self, mount_id: Uuid) -> Result<()> {
        let locked = self.lock()?;
        locked.check_available(Binding::load(&self.path)?.as_ref())?;
        locked.write_lock(mount_id)
    }

    pub fn lock_path(&self) -> PathBuf {
        self.path.join(LOCK_FILE)
    }

    pub fn binding_path(&self) -> PathBuf {
        self.path.join(BINDING_FILE)
    }

    pub fn load_binding(&self) -> Result<Option<BindingRecord>> {
        BindingRecord::load_for_mount(&self.path)
    }
}

/// Serialize check-and-publish across processes on the stable directory inode.
/// The marker itself is replaceable and therefore unsuitable for flock.
pub struct LockedDiff<'a> {
    diff: &'a DiffDir,
    directory: File,
    owner_pid: u32,
}

impl Drop for LockedDiff<'_> {
    fn drop(&mut self) {
        // A concurrent fork can keep the open file description alive until exec.
        // Unlock explicitly, but never let a child release its parent's lock.
        if self.owner_pid != std::process::id() {
            return;
        }
        if let Err(err) = self.directory.unlock() {
            warn!(%err, diff_dir = %self.diff.path.display(), "failed to unlock diff directory");
        }
    }
}

impl LockedDiff<'_> {
    /// A second launcher may have committed while this one validated the source.
    pub fn check_available(&self, expected: Option<&Binding>) -> Result<()> {
        let current = Binding::load(&self.diff.path)?;
        ensure!(
            current.as_ref() == expected,
            "diff binding changed during validation; retry mount"
        );
        if self.diff.lock_path().try_exists()? {
            let owner = current.context("lock present without binding metadata; unmount first")?;
            if owner.is_owner_alive() {
                return Err(Error::BindingInUse(owner.owner_pid).into());
            }
            warn!(owner_pid = owner.owner_pid, "recovering stale lock");
        }
        Ok(())
    }

    pub fn write_binding(&self, binding: &Binding) -> Result<()> {
        let existing = Binding::load(&self.diff.path)?;
        binding.validate_update(existing.as_ref())?;
        if let Some(old) = existing {
            if old.owner_pid != binding.owner_pid
                && old.is_owner_alive()
                && self.diff.lock_path().try_exists()?
            {
                return Err(Error::BindingInUse(old.owner_pid).into());
            }
        }
        self.replace(BINDING_FILE, &serde_json::to_vec_pretty(binding)?)
    }

    pub fn write_lock(&self, mount_id: Uuid) -> Result<()> {
        Binding::load(&self.diff.path)?.context("cannot lock an unbound diff")?;
        let marker = LockMarker {
            mount_id,
            diff_dir: self.diff.path.clone(),
        };
        self.replace(LOCK_FILE, &serde_json::to_vec_pretty(&marker)?)
    }

    /// Never unlink a different mount's marker, including after a forced cleanup.
    pub fn remove_marker(&self, mount_id: Uuid) -> Result<bool> {
        let path = self.diff.lock_path();
        if !path.try_exists()? {
            return Ok(false);
        }
        Binding::load(&self.diff.path)?.context("lock without binding")?;
        let marker: LockMarker = serde_json::from_slice(&fs::read(&path)?)?;
        if marker.mount_id != mount_id {
            return Ok(false);
        }
        fs::remove_file(path)?;
        Ok(true)
    }

    fn replace(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let tmp = self
            .diff
            .path
            .join(format!("{name}.{}.tmp", Uuid::new_v4()));
        let mut file = File::create_new(&tmp)?;
        let result = file
            .write_all(bytes)
            .and_then(|()| file.sync_all())
            .and_then(|()| fs::rename(&tmp, self.diff.path.join(name)));
        if let Err(err) = result {
            if let Err(cleanup) = fs::remove_file(&tmp) {
                warn!(path = %tmp.display(), %cleanup, "failed to remove temporary file");
            }
            return Err(err.into());
        }
        self.directory.sync_all()?;
        Ok(())
    }
}

/// Cleanup a diff directory, respecting active mount detection unless forced.
///
/// * Validates writability and presence of lock/binding metadata.
/// * Rejects cleanup when an active owner is detected unless `force` is set.
/// * Removes lock/binding files and wipes diff data while keeping root dir.
pub fn cleanup_diff_dir(diff_dir: &DiffDir, force: bool) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let dir = fs::metadata(&diff_dir.path)?;
    let root = fs::metadata("/")?;
    if (dir.dev(), dir.ino()) == (root.dev(), root.ino()) {
        return Err(Error::Cli("refusing to cleanup root path".into()).into());
    }

    diff_dir.ensure_directory()?;
    let _lock = diff_dir.lock()?;

    let lock_exists = diff_dir.lock_path().try_exists()?;
    let binding = Binding::load(&diff_dir.path)?;
    if let Some(Binding::PgBasebackup(b)) = &binding {
        b.source.kind.validate_force(force)?;
    }
    ensure!(
        !force || !matches!(binding, Some(Binding::PgProbackupS3(_))),
        "--force is not supported for pg_probackup_s3"
    );
    let active_pid = binding.as_ref().and_then(|b| {
        if b.is_owner_alive() {
            Some(b.owner_pid)
        } else {
            None
        }
    });

    if let Some(pid) = active_pid {
        if !force {
            warn!(
                pid,
                diff_dir = %diff_dir.path.display(),
                "cleanup blocked: active mount detected"
            );
            return Err(Error::BindingInUse(pid).into());
        }
        warn!(pid, diff_dir = %diff_dir.path.display(), "forcing cleanup despite active mount");
    }

    if lock_exists && binding.is_none() && !force {
        warn!(diff_dir = %diff_dir.path.display(), "cleanup blocked: lock present without binding");
        return Err(Error::Cli(
            "lock present without binding metadata; unmount first or use --force".into(),
        )
        .into());
    }

    if let Some(binding) = &binding {
        let sources = match binding {
            Binding::PgBasebackup(b) => b.source.inputs().map(PathBuf::as_path).collect(),
            Binding::PgProbackup(b) => vec![b.pbk_store_path.as_path()],
            Binding::PgProbackupS3(_) => vec![],
        };
        ProtectedTrees::check_diff(&diff_dir.path, sources, true)?;
    }

    if lock_exists {
        fs::remove_file(diff_dir.lock_path())?;
    }

    overlay::wipe_diff_dir(&diff_dir.path)?;

    if diff_dir.binding_path().try_exists()? {
        fs::remove_file(diff_dir.binding_path())?;
    }

    if binding.is_some() {
        info!(diff_dir = %diff_dir.path.display(), force, "binding cleared during cleanup");
    }
    info!(diff_dir = %diff_dir.path.display(), force, "cleanup completed");
    Ok(())
}

impl BindingRecord {
    /// Legacy consumers must not open a native diff, even when --force is set.
    pub fn load_for_mount(dir: &Path) -> Result<Option<Self>> {
        match Binding::load(dir)? {
            None => Ok(None),
            Some(Binding::PgProbackup(record)) => Ok(Some(record)),
            Some(b) => Err(Error::Cli(format!(
                "unsupported diff format version {} for pg_probackup",
                b.diff_format_version
            ))
            .into()),
        }
    }

    pub fn new(
        instance_name: impl Into<String>,
        backup_id: impl Into<String>,
        pbk_store_path: impl Into<PathBuf>,
        pbk_target_path: impl Into<PathBuf>,
        owner_pid: i32,
        owner_host: impl Into<String>,
        pbkfs_version: impl Into<String>,
    ) -> Self {
        Self {
            header: BindingHeader::new(
                PROBACKUP_VERSION,
                pbk_target_path.into(),
                owner_pid,
                owner_host.into(),
                pbkfs_version.into(),
            ),
            instance_name: instance_name.into(),
            backup_id: backup_id.into(),
            pbk_store_path: pbk_store_path.into(),
            no_wal_used: false,
        }
    }

    pub fn write_to_diff(&self, diff_dir: &DiffDir) -> Result<()> {
        Binding::PgProbackup(self.clone()).write_to_diff(diff_dir)
    }

    pub fn load_from_diff(diff_dir: &DiffDir) -> Result<Self> {
        diff_dir
            .load_binding()?
            .context("missing pg_probackup binding")
    }

    pub fn validate_store_path(&self, pbk_store: &Path) -> Result<()> {
        if !paths_match(&self.pbk_store_path, pbk_store) {
            return Err(Error::BindingViolation {
                expected: self.pbk_store_path.display().to_string(),
                actual: pbk_store.display().to_string(),
            }
            .into());
        }
        Ok(())
    }

    pub fn validate_binding_args(
        &self,
        instance: Option<&str>,
        backup: Option<&str>,
    ) -> Result<()> {
        if let Some(inst) = instance {
            if !self.instance_name.eq(inst) {
                return Err(Error::BindingViolation {
                    expected: self.instance_name.clone(),
                    actual: inst.to_string(),
                }
                .into());
            }
        }

        if let Some(backup_id) = backup {
            // pg_probackup backup IDs are case-insensitive (commonly uppercased)
            if !self.backup_id.eq_ignore_ascii_case(backup_id) {
                return Err(Error::BindingViolation {
                    expected: self.backup_id.clone(),
                    actual: backup_id.to_string(),
                }
                .into());
            }
        }

        Ok(())
    }
}

impl BindingHeader {
    pub(super) fn new(
        diff_format_version: u32,
        pbk_target_path: PathBuf,
        owner_pid: i32,
        owner_host: String,
        pbkfs_version: String,
    ) -> Self {
        let now = now_secs();
        Self {
            binding_id: Uuid::new_v4(),
            pbk_target_path,
            created_at: now,
            last_used_at: now,
            owner_pid,
            owner_host,
            pbkfs_version,
            diff_format_version,
            state: BindingState::Active,
        }
    }

    pub fn touch(&mut self) {
        self.last_used_at = now_secs();
    }

    pub fn mark_stale(&mut self) {
        self.state = BindingState::Stale;
    }

    pub fn mark_released(&mut self) {
        self.state = BindingState::Released;
    }

    pub fn refresh_for_reuse(
        &mut self,
        pbk_target_path: impl Into<PathBuf>,
        owner_pid: i32,
        owner_host: impl Into<String>,
    ) {
        if self.diff_format_version == 1 {
            self.diff_format_version = PROBACKUP_VERSION;
        }
        self.pbk_target_path = pbk_target_path.into();
        self.owner_pid = owner_pid;
        self.owner_host = owner_host.into();
        self.state = BindingState::Active;
        self.touch();
    }

    pub fn is_owner_alive(&self) -> bool {
        self.state == BindingState::Active && pid_alive(self.owner_pid)
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn is_writable(path: &Path) -> bool {
    let Ok(path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

fn pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    // Linux-only: rely on /proc/<pid> presence to detect liveness
    let path = PathBuf::from("/proc").join(pid.to_string());
    path.exists()
}

fn canonicalize_or(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// Compare two paths for equality after canonicalization, falling back to the
/// original path when canonicalization fails (e.g. the path does not exist).
pub fn paths_match(a: &Path, b: &Path) -> bool {
    canonicalize_or(a) == canonicalize_or(b)
}

#[cfg(test)]
#[path = "../../tests/unit/diff_lock_tests.rs"]
mod tests;
