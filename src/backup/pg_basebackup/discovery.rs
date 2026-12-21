//! Find parent layers by their PostgreSQL identities, never by path order.
//! The catalog is only a locator: load and validate every selected layer again
//! through the same path as an explicit chain, including its actual start LSN.
use super::{canonical_root, is_remote, manifest, open_input, postgres::Position, Input, MANIFEST};
use anyhow::{bail, ensure, Context, Result};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

pub(super) fn scope(base: &Path, roots: &[PathBuf]) -> Result<PathBuf> {
    let [tip] = roots else {
        bail!("--backup-root requires exactly one --pg-basebackup (the final backup)");
    };
    ensure!(
        is_remote(base) == is_remote(tip),
        "--backup-root and --pg-basebackup must both be local or both be S3"
    );
    let base = canonical_root(base)
        .with_context(|| format!("invalid --backup-root {}", base.display()))?;
    let tip = canonical_root(tip)
        .with_context(|| format!("invalid --pg-basebackup {}", tip.display()))?;
    ensure!(
        tip != base && tip.starts_with(&base),
        "final backup {} must be below --backup-root {}",
        tip.display(),
        base.display()
    );
    Ok(base)
}

pub(crate) fn check_bound_scope(base: &Path, roots: &[PathBuf], bound: &[PathBuf]) -> Result<()> {
    let base = scope(base, roots)?;
    let tip = canonical_root(&roots[0])?;
    ensure!(
        bound.last() == Some(&tip) && bound.iter().all(|p| p != &base && p.starts_with(&base)),
        "--pg-basebackup and --backup-root must match the bound chain; omit both to reuse the diff"
    );
    Ok(())
}

// As in the local walk, an object below a layer root is data, not another layer.
#[cfg(feature = "s3")]
pub(super) fn nested<T>(prefix: &str, keys: &std::collections::BTreeMap<String, T>) -> bool {
    prefix
        .match_indices('/')
        .any(|(end, _)| keys.contains_key(&format!("{}/{MANIFEST}", &prefix[..end])))
}

#[derive(Default)]
pub(super) struct Catalog(HashMap<(u64, Position), Vec<PathBuf>>);

impl Catalog {
    pub fn scan(
        base: &Path,
        #[cfg(feature = "s3")] clients: &mut crate::storage::s3::Clients,
    ) -> Result<Self> {
        let mut catalog = Self::default();
        if is_remote(base) {
            #[cfg(not(feature = "s3"))]
            bail!("S3 support requires a PBKFS build with --features s3");
            #[cfg(feature = "s3")]
            catalog.remote(base, clients)?;
        } else {
            catalog.local(base)?;
        }
        Ok(catalog)
    }

    fn record(&mut self, root: PathBuf, raw: &[u8]) -> Result<()> {
        let key = manifest::key(raw)
            .with_context(|| format!("invalid {MANIFEST} in {}", root.display()))?;
        self.0.entry(key).or_default().push(root);
        Ok(())
    }

    fn local(&mut self, base: &Path) -> Result<()> {
        let mut pending = vec![base.to_owned()];
        let mut seen = HashSet::new();
        while let Some(dir) = pending.pop() {
            let meta = fs::symlink_metadata(&dir)?;
            ensure!(
                meta.is_dir() && seen.insert((meta.dev(), meta.ino())),
                "aliased directory under --backup-root: {}",
                dir.display()
            );
            let path = dir.join(MANIFEST);
            if dir != base {
                match fs::symlink_metadata(&path) {
                    Ok(meta) => {
                        ensure!(
                            meta.is_file(),
                            "expected a regular file: {}",
                            path.display()
                        );
                        let file = open_input(&path)
                            .with_context(|| format!("open {}", path.display()))?;
                        let raw = Input::Plain(file)
                            .read_all(meta.len())
                            .with_context(|| format!("read {}", path.display()))?;
                        self.record(dir, &raw)?;
                        // Do not walk the files, WAL and tablespaces inside a backup.
                        continue;
                    }
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e).with_context(|| format!("inspect {}", path.display())),
                }
            }
            for entry in fs::read_dir(&dir).with_context(|| format!("list {}", dir.display()))? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    pending.push(entry.path());
                }
            }
        }
        Ok(())
    }

    #[cfg(feature = "s3")]
    fn remote(&mut self, base: &Path, clients: &mut crate::storage::s3::Clients) -> Result<()> {
        use crate::storage::Storage;
        let inventory =
            clients.inventory_matching(base, |key| key.ends_with("/backup_manifest"))?;
        for (key, object) in &inventory.objects {
            let (prefix, _) = key.rsplit_once('/').context("missing layer prefix")?;
            if nested(prefix, &inventory.objects) {
                continue;
            }
            let root = PathBuf::from(format!("{}/{prefix}", base.display()));
            super::validate_s3_root(&root)?;
            let size = object.size()?;
            ensure!(
                size <= isize::MAX as u64,
                "oversized {MANIFEST} in {}",
                root.display()
            );
            let raw = object
                .range(0, size as usize)
                .with_context(|| format!("read {MANIFEST} in {}", root.display()))?;
            self.record(root, &raw)?;
        }
        Ok(())
    }

    pub fn find(&self, system: u64, parent: Position) -> Result<PathBuf> {
        match self.0.get(&(system, parent)).map(Vec::as_slice) {
            Some([path]) => Ok(path.clone()),
            Some(paths) => bail!("ambiguous parent for system {system}, {parent}: {paths:?}; supply the explicit chain"),
            None => bail!("missing parent for system {system}, {parent}; check --backup-root or supply the explicit chain"),
        }
    }
}
