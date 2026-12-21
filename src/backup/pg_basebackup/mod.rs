//! PostgreSQL 17–19 plain and tar backups, ordered FULL first. Inputs must be immutable
//! and independently verified with pg_verifybackup: loading checks structure
//! and recovery metadata, not relation contents or WAL records.

use crate::fs::crc32c;
mod archive;
pub use crate::storage::validate_s3_root;
#[cfg(feature = "s3")]
pub use archive::write_index;
mod codecs;
mod compressed;
mod discovery;
#[cfg(feature = "s3")]
pub(crate) mod seek;
pub(crate) use discovery::check_bound_scope;
mod tar;
pub(crate) use archive::ArchiveAttr;
use archive::{Archive, Input};
mod links;
mod manifest;
use links::Links;
pub(crate) use links::SPACES;
mod postgres;
mod source;
pub use source::Source;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

use postgres::{Cluster, WalRange};

const MANIFEST: &str = "backup_manifest";
const LABEL: &str = "backup_label";
// pg_basebackup -R can change these files after the server signs its manifest.
const RECOVERY: [&str; 3] = ["postgresql.auto.conf", "standby.signal", "recovery.signal"];
const CONTROL: &str = "global/pg_control";
const VERSION: &str = "PG_VERSION";

#[derive(Debug)]
pub struct Chain {
    roots: Vec<PathBuf>,
    identity: Vec<String>,
    inventories: Vec<Inventory>,
    paths: Vec<Links>,
    archives: Vec<Option<Archive>>,
    external: Vec<PathBuf>,
}

impl Chain {
    /// Validate all layers, including files that disappeared before the last
    /// backup. Only the last layer must supply the WAL needed for recovery.
    pub fn load(roots: &[PathBuf]) -> Result<Self> {
        Self::load_with_external(roots, &[])
    }

    pub fn load_with_external(roots: &[PathBuf], allowed: &[PathBuf]) -> Result<Self> {
        Self::load_selected(roots, allowed, None, None, None)
    }

    pub(crate) fn load_selected(
        roots: &[PathBuf],
        allowed: &[PathBuf],
        search: Option<&Path>,
        _bound_diff: Option<&Path>,
        _seek: Option<(&Path, u64)>,
    ) -> Result<Self> {
        let search = search
            .map(|base| discovery::scope(base, roots))
            .transpose()?;
        let remote = roots.iter().any(|path| is_remote(path));
        if remote {
            ensure!(allowed.is_empty(), "S3 does not accept --pg-external");
            for path in roots {
                validate_s3_root(path)?;
            }
        }
        #[cfg(feature = "s3")]
        let mut clients = crate::storage::s3::Clients::default();
        let mut targets = HashSet::new();
        for path in allowed {
            ensure!(
                path.is_absolute() && path.canonicalize()? == *path,
                "expected canonical absolute external path {path:?}"
            );
            ensure!(
                targets.insert(path.clone()),
                "duplicate external path {path:?}"
            );
        }
        ensure!(!roots.is_empty(), "expected a PostgreSQL FULL backup");
        let mut chain = Self {
            roots: Vec::new(),
            identity: Vec::new(),
            inventories: Vec::new(),
            paths: Vec::new(),
            archives: Vec::new(),
            external: Vec::new(),
        };
        let mut layers = Vec::new();
        let cache = compressed::Cache::default();
        #[cfg(feature = "s3")]
        let cache = compressed::Cache(
            cache.0,
            _seek
                .map(|(diff, n)| seek::Queue::new(diff, n, _bound_diff.is_some()))
                .transpose()?,
        );
        let mut catalog = None;
        let mut pending = roots.iter().rev().cloned().collect::<Vec<_>>();
        while let Some(path) = pending.pop() {
            let root = canonical_root(&path)
                .with_context(|| format!("invalid pg_basebackup root {}", path.display()))?;
            ensure!(
                !chain.roots.contains(&root),
                "duplicate backup root {}",
                root.display()
            );
            let (neighbor, last) = if search.is_some() {
                (Neighbor::Child(layers.last()), layers.is_empty())
            } else {
                (Neighbor::Parent(layers.last()), pending.is_empty())
            };
            let (inventory, layer, links, archive) = Inventory::load(
                &root,
                neighbor,
                last,
                &targets,
                &cache,
                #[cfg(feature = "s3")]
                &mut clients,
                #[cfg(feature = "s3")]
                _bound_diff,
            )
            .with_context(|| format!("invalid pg_basebackup layer {}", root.display()))?;
            if let (Some(base), Some(parent)) = (&search, layer.parent) {
                let index = match &catalog {
                    Some(index) => index,
                    None => catalog.insert(
                        discovery::Catalog::scan(
                            base,
                            #[cfg(feature = "s3")]
                            &mut clients,
                        )
                        .with_context(|| format!("scan --backup-root {}", base.display()))?,
                    ),
                };
                pending.push(
                    index
                        .find(layer.cluster.system_id, parent)
                        .with_context(|| format!("resolve parent of {}", root.display()))?,
                );
            }
            chain.roots.push(root);
            chain.external.extend(links.external().cloned());
            chain.paths.push(links);
            chain.archives.push(archive);
            layers.push(layer);
            chain.inventories.push(inventory);
        }
        // Discovery walks backwards. Keep every per-layer array in FULL-first
        // order for validation, binding, and page reconstruction.
        if search.is_some() {
            layers.reverse();
            chain.roots.reverse();
            chain.paths.reverse();
            chain.archives.reverse();
            chain.inventories.reverse();
        }
        chain.external.sort();
        for target in &targets {
            ensure!(
                chain.external.binary_search(target).is_ok(),
                "unused --pg-external {target:?}"
            );
        }
        for (i, target) in chain.external.iter().enumerate() {
            for other in chain.roots.iter().chain(&chain.external[..i]) {
                ensure!(
                    !other.starts_with(target) && !target.starts_with(other),
                    "overlapping source paths {other:?} and {target:?}"
                );
            }
        }
        chain.identity = Layer::validate_histories(&layers)?;
        Ok(chain)
    }

    pub fn external(&self) -> &[PathBuf] {
        &self.external
    }

    fn open(&self, i: usize, rel: &Path) -> io::Result<Input<'_>> {
        match &self.archives[i] {
            Some(archive) => archive.open(rel),
            None => open_input(&self.backing(i, rel)).map(Input::Plain),
        }
    }

    fn backing(&self, i: usize, rel: &Path) -> PathBuf {
        self.paths[i].backing(&self.roots[i], rel)
    }

    pub fn roots(&self) -> &[PathBuf] {
        &self.roots
    }

    /// One SHA-256 fingerprint per root, in the same order as `roots()`.
    pub fn identity(&self) -> &[String] {
        &self.identity
    }
}

pub(crate) fn is_remote(path: &Path) -> bool {
    path.as_os_str().as_encoded_bytes().starts_with(b"s3:")
}

fn canonical_root(path: &Path) -> Result<PathBuf> {
    if is_remote(path) {
        validate_s3_root(path)?;
        return Ok(path.to_owned());
    }
    ensure!(!path.as_os_str().is_empty(), "empty backup path");
    let mut prefix = PathBuf::new();
    for part in path.components() {
        prefix.push(part);
        ensure!(
            fs::symlink_metadata(&prefix)?.is_dir(),
            "expected directory without symlinks: {}",
            prefix.display()
        );
    }
    Ok(path.canonicalize()?)
}

fn open_input(path: &Path) -> io::Result<File> {
    File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(path)
}

struct Layer {
    cluster: Cluster,
    wal: WalRange,
    parent: Option<postgres::Position>,
    identity: sha2::digest::Output<Sha256>,
    history: Option<postgres::History>,
}

// Explicit chains are read FULL first. Discovery starts at the requested
// layer and checks each edge as soon as its parent has been read.
enum Neighbor<'a> {
    Parent(Option<&'a Layer>),
    Child(Option<&'a Layer>),
}

impl Neighbor<'_> {
    fn check(
        self,
        cluster: Cluster,
        wal: WalRange,
        parent: Option<postgres::Position>,
    ) -> Result<()> {
        let (cluster, wal, parent, previous) = match self {
            Self::Parent(prev) => (cluster, wal, parent, prev.map(|p| (p.cluster, p.wal))),
            Self::Child(Some(child)) => {
                (child.cluster, child.wal, child.parent, Some((cluster, wal)))
            }
            Self::Child(None) => return Ok(()),
        };
        ensure!(parent == previous.map(|(_, range)| range.start),
            "expected FULL then incremental backups in order: parent {parent:?}, previous {previous:?}");
        if let Some((expected, range)) = previous {
            ensure!(
                cluster.compatible(expected),
                "incompatible cluster: {cluster:?}, expected {expected:?}"
            );
            ensure!(
                wal.follows(range),
                "overlapping WAL ranges: parent {range:?}, child {wal:?}"
            );
        }
        Ok(())
    }
}

impl Layer {
    fn validate_histories(layers: &[Self]) -> Result<Vec<String>> {
        let last = layers.last().context("empty backup chain")?;
        let current = last.cluster.timeline;
        let switched = layers.iter().any(|layer| layer.cluster.timeline != current);
        if switched {
            for layer in layers {
                let tli = layer.cluster.timeline;
                ensure!(
                    tli == 1 || layer.history.is_some(),
                    "missing pg_wal/{tli:08X}.history for timeline {tli}"
                );
            }
        }
        // A timeline ID and starting LSN can coincide on independently
        // promoted standbys. A different fork point proves a different branch.
        if let Some(lineage) = layers.iter().rev().find_map(|layer| layer.history.as_ref()) {
            for layer in layers {
                lineage.check(layer.wal, current)?;
            }
            for layer in layers {
                if let Some(history) = &layer.history {
                    ensure!(
                        lineage.matches(layer.cluster.timeline, history),
                        "conflicting timeline history for timeline {}",
                        layer.cluster.timeline
                    );
                }
            }
        }
        let mut identities = Vec::with_capacity(layers.len());
        for layer in layers {
            // Preserve fingerprints for pre-existing single-timeline bindings.
            let mut digest = layer.identity;
            if switched {
                if let Some(history) = layer.history.as_ref() {
                    digest = Sha256::new()
                        .chain_update(digest)
                        .chain_update(history.bytes())
                        .finalize();
                }
            }
            identities.push(format!("{digest:x}"));
        }
        Ok(identities)
    }
}

struct Inventory {
    geometry: postgres::Geometry,
    files: HashMap<PathBuf, u64>,
    dirs: HashSet<PathBuf>,
    label: Vec<u8>,
}

impl std::fmt::Debug for Inventory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inventory")
            .field("files", &self.files.len())
            .field("directories", &self.dirs.len())
            .field("label_bytes", &self.label.len())
            .finish()
    }
}

impl Inventory {
    fn load(
        root: &Path,
        neighbor: Neighbor<'_>,
        last: bool,
        allowed: &HashSet<PathBuf>,
        cache: &compressed::Cache,
        #[cfg(feature = "s3")] clients: &mut crate::storage::s3::Clients,
        #[cfg(feature = "s3")] bound_diff: Option<&Path>,
    ) -> Result<(Self, Layer, Links, Option<Archive>)> {
        let mut files = HashMap::new();
        let mut dirs = HashSet::new();
        let mut links = Links::default();
        let archive = if is_remote(root) {
            #[cfg(not(feature = "s3"))]
            anyhow::bail!("S3 support requires a PBKFS build with --features s3");
            #[cfg(feature = "s3")]
            {
                Some(Archive::remote(
                    root, &mut files, &mut dirs, &mut links, cache, clients, bound_diff,
                )?)
            }
        } else if Archive::present(root)? {
            Some(Archive::scan(
                root, &mut files, &mut dirs, &mut links, cache,
            )?)
        } else {
            links = Links::scan(root, allowed, &mut files, &mut dirs)?;
            None
        };
        let open = |rel: &Path| match &archive {
            Some(archive) if is_remote(root) || rel != Path::new(MANIFEST) => archive.open(rel),
            _ => open_input(&links.input(root, rel)).map(Input::Plain),
        };
        for name in ["base", "global", "pg_tblspc", "pg_wal"] {
            ensure!(dirs.contains(Path::new(name)), "missing directory {name}");
        }
        let read = |name: &str, max: u64| -> Result<Vec<u8>> {
            let &size = files
                .get(Path::new(name))
                .with_context(|| format!("missing {name}"))?;
            ensure!(size <= max, "invalid {name} size {size}, maximum {max}");
            open(Path::new(name))?.read_all(size)
        };
        let version = read(VERSION, 3).context(VERSION)?;
        let control = read(CONTROL, 8192).context(CONTROL)?;
        let cluster = Cluster::parse(&version, &control).context(CONTROL)?;
        let label = read(LABEL, 11024).context(LABEL)?;
        let manifest = read(MANIFEST, isize::MAX as u64).context(MANIFEST)?;
        let name = format!("pg_wal/{:08X}.history", cluster.timeline);
        let history = if cluster.timeline > 1 && files.contains_key(Path::new(&name)) {
            let raw = read(&name, isize::MAX as u64).context("read timeline history")?;
            Some((name, raw))
        } else {
            None
        };
        let wal = manifest::validate(
            &manifest,
            (&files, &links),
            cluster,
            &version,
            &control,
            &label,
            history.as_ref(),
        )
        .context(MANIFEST)?;
        let parent = postgres::check_label(&label, wal).context(LABEL)?;
        neighbor.check(cluster, wal, parent)?;
        if last {
            wal.check_segments(&files, cluster, open)?;
        }

        // Bind the actual bytes, even when the manifest uses a short CRC.
        // Fixed-width digests separate the variable-length fields.
        let mut hash = Sha256::new();
        for raw in [&manifest, &version, &control, &label] {
            hash.update(Sha256::digest(raw));
        }
        let history = if let Some((_, raw)) = history {
            let lineage = postgres::History::parse(raw, cluster.timeline)
                .context("invalid timeline history")?;
            Some(lineage)
        } else {
            None
        };
        for name in RECOVERY {
            if let Some(size) = links.file_size(&files, Path::new(name)) {
                hash.update(name.as_bytes());
                let file = open(Path::new(name))?;
                let mut digest = Sha256::new();
                let mut buffer = [0; 32768];
                ensure!(file.len()? == size, "size changed for {name}");
                for pos in (0..size).step_by(buffer.len()) {
                    let n = (size - pos).min(buffer.len() as u64) as usize;
                    file.read_exact_at(&mut buffer[..n], pos)?;
                    digest.update(&buffer[..n]);
                }
                hash.update(digest.finalize());
            }
        }
        if let Some(archive) = &archive {
            archive.hash(&mut hash);
            files.remove(Path::new("tablespace_map"));
        }
        links.hash(&mut hash);
        let layer = Layer {
            cluster,
            wal,
            parent,
            identity: hash.finalize(),
            history,
        };
        files.remove(Path::new(MANIFEST));
        if links.names().next().is_some() {
            files = files
                .into_iter()
                .map(|(p, len)| (links.project(p), len))
                .collect();
            dirs = dirs.into_iter().map(|p| links.project(p)).collect();
            if dirs.iter().any(|d| d.starts_with(SPACES)) {
                dirs.insert(PathBuf::from(SPACES));
            }
        }
        Ok((
            Self {
                files,
                dirs,
                label,
                geometry: cluster.geometry,
            },
            layer,
            links,
            archive,
        ))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/pg_basebackup_chain_tests.rs"]
mod chain_tests;
