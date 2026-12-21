//! PostgreSQL 18 plain backups, ordered FULL first. Inputs must be immutable
//! and independently verified with pg_verifybackup: loading checks structure
//! and recovery metadata, not relation contents or WAL records.

use crate::fs::crc32c;
mod manifest;
mod pg18;
mod source;
pub use source::Source;

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use sha2::{Digest, Sha256};
use walkdir::WalkDir;

use pg18::{Cluster, WalRange};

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
}

impl Chain {
    /// Validate all layers, including files that disappeared before the last
    /// backup. Only the last layer must supply the WAL needed for recovery.
    pub fn load(roots: &[PathBuf]) -> Result<Self> {
        ensure!(!roots.is_empty(), "expected a PostgreSQL FULL backup");
        let mut chain = Self {
            roots: Vec::new(),
            identity: Vec::new(),
            inventories: Vec::new(),
        };
        let mut previous = None;
        for (i, path) in roots.iter().enumerate() {
            let root = canonical_root(path)
                .with_context(|| format!("invalid pg_basebackup root {}", path.display()))?;
            ensure!(
                !chain.roots.contains(&root),
                "duplicate backup root {}",
                root.display()
            );
            let (inventory, layer) = Inventory::load(&root, previous, i + 1 == roots.len())
                .with_context(|| format!("invalid pg_basebackup layer {}", root.display()))?;
            previous = Some((layer.cluster, layer.wal));
            chain.roots.push(root);
            chain.identity.push(layer.identity);
            chain.inventories.push(inventory);
        }
        Ok(chain)
    }

    pub fn roots(&self) -> &[PathBuf] {
        &self.roots
    }

    /// One SHA-256 fingerprint per root, in the same order as `roots()`.
    pub fn identity(&self) -> &[String] {
        &self.identity
    }
}

fn canonical_root(path: &Path) -> Result<PathBuf> {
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
    identity: String,
}

struct Inventory {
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
        previous: Option<(Cluster, WalRange)>,
        last: bool,
    ) -> Result<(Self, Layer)> {
        let mut files = HashMap::new();
        let mut dirs = HashSet::new();
        for entry in WalkDir::new(root).follow_root_links(false) {
            let entry = entry?;
            let rel = entry.path().strip_prefix(root)?;
            ensure!(rel.to_str().is_some(), "non-UTF-8 backup path: {rel:?}");
            ensure!(
                rel.parent() != Some(Path::new("pg_tblspc")) && rel != Path::new("tablespace_map"),
                "tablespaces are not supported: {rel:?}"
            );
            if entry.file_type().is_dir() {
                dirs.insert(rel.to_owned());
            } else {
                ensure!(entry.file_type().is_file(), "link or special file: {rel:?}");
                let meta = entry.metadata()?;
                ensure!(meta.nlink() == 1, "hard link: {rel:?}");
                files.insert(rel.to_owned(), meta.len());
            }
        }
        for name in ["base", "global", "pg_tblspc", "pg_wal"] {
            ensure!(dirs.contains(Path::new(name)), "missing directory {name}");
        }
        let read = |name: &str, max: u64| -> Result<Vec<u8>> {
            let &size = files
                .get(Path::new(name))
                .with_context(|| format!("missing {name}"))?;
            ensure!(size <= max, "invalid {name} size {size}, maximum {max}");
            let mut data = Vec::new();
            open_input(&root.join(name))?.read_to_end(&mut data)?;
            ensure!(
                data.len() as u64 == size,
                "size changed while reading {name}"
            );
            Ok(data)
        };
        let version = read(VERSION, 3).context(VERSION)?;
        ensure!(
            version == b"18\n",
            "expected PG_VERSION 18, got {version:?}"
        );
        let control = read(CONTROL, 8192).context(CONTROL)?;
        let cluster = Cluster::parse(&control).context(CONTROL)?;
        let label = read(LABEL, 11024).context(LABEL)?;
        let manifest = read(MANIFEST, isize::MAX as u64).context(MANIFEST)?;
        let wal = manifest::validate(&manifest, &files, cluster, &version, &control, &label)
            .context(MANIFEST)?;
        let parent = pg18::check_label(&label, wal).context(LABEL)?;
        ensure!(parent == previous.map(|(_, range)| range.start),
            "expected FULL then incremental backups in order: parent {parent:?}, previous {previous:?}");
        if let Some((expected, range)) = previous {
            ensure!(
                cluster == expected,
                "incompatible cluster: {cluster:?}, expected {expected:?}"
            );
            ensure!(
                wal.follows(range),
                "overlapping WAL ranges: parent {range:?}, child {wal:?}"
            );
        }
        if last {
            wal.check_segments(root, &files, cluster)?;
        }

        // Bind the actual bytes, even when the manifest uses a short CRC.
        // Fixed-width digests separate the variable-length fields.
        let mut hash = Sha256::new();
        for raw in [&manifest, &version, &control, &label] {
            hash.update(Sha256::digest(raw));
        }
        for name in RECOVERY {
            if files.contains_key(Path::new(name)) {
                hash.update(name.as_bytes());
                let mut digest = Sha256::new();
                io::copy(&mut open_input(&root.join(name))?, &mut digest)?;
                hash.update(digest.finalize());
            }
        }
        let layer = Layer {
            cluster,
            wal,
            identity: format!("{:x}", hash.finalize()),
        };
        files.remove(Path::new(MANIFEST));
        Ok((Self { files, dirs, label }, layer))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/pg_basebackup_chain_tests.rs"]
mod chain_tests;
