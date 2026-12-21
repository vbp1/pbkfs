//! Physical path separation shared by mount and cleanup.

use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
};

use anyhow::{ensure, Context};
use walkdir::WalkDir;

use crate::Result;

type Identity = (u64, u64);

fn identity(meta: &fs::Metadata) -> Identity {
    (meta.dev(), meta.ino())
}

/// A bind mount can give the same existing prefix two canonical names.
/// Keep the missing suffix too: siblings under that prefix are independent.
pub(crate) struct Location {
    pub path: PathBuf,
    anchor: Identity,
    suffix: PathBuf,
}

impl Location {
    pub fn resolve(path: &Path) -> Result<Self> {
        ensure!(!path.as_os_str().is_empty(), "empty path");
        let absolute = std::env::current_dir()?.join(path);
        for prefix in absolute.ancestors() {
            match fs::symlink_metadata(prefix) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                Err(e) => {
                    return Err(e).with_context(|| format!("cannot inspect {}", prefix.display()))
                }
                Ok(_) => (),
            }
            // A dangling symlink is not a missing directory.
            let real = prefix
                .canonicalize()
                .with_context(|| format!("cannot resolve {}", prefix.display()))?;
            let meta = fs::metadata(&real)
                .with_context(|| format!("cannot inspect {}", real.display()))?;
            let suffix = absolute.strip_prefix(prefix)?;
            ensure!(
                suffix.as_os_str().is_empty()
                    || (meta.is_dir()
                        && suffix
                            .components()
                            .all(|c| matches!(c, Component::Normal(_)))),
                "invalid path {}",
                path.display()
            );
            let mut path = real;
            if !suffix.as_os_str().is_empty() {
                path.push(suffix);
            }
            return Ok(Self {
                path,
                anchor: identity(&meta),
                suffix: suffix.to_owned(),
            });
        }
        anyhow::bail!("cannot resolve {}", path.display())
    }

    fn exists(&self) -> bool {
        self.suffix.as_os_str().is_empty()
    }

    pub fn separate(&self, other: &Self) -> Result<()> {
        let overlaps = |a: &Path, b: &Path| a.starts_with(b) || b.starts_with(a);
        ensure!(
            !(overlaps(&self.path, &other.path)
                || self.anchor == other.anchor && overlaps(&self.suffix, &other.suffix)),
            "paths must not overlap: {} and {}",
            self.path.display(),
            other.path.display()
        );
        Ok(())
    }
}

/// Walk both sides, including mounted subtrees and individual bind-mounted
/// files. Checking just roots or ancestors misses a shared subtree whose
/// parents differ in both views. Do not follow links inside either tree.
fn visit(root: &Path, mut check: impl FnMut(&Path, Identity) -> Result<()>) -> Result<()> {
    for entry in WalkDir::new(root).follow_root_links(false) {
        let entry = entry?;
        check(entry.path(), identity(&entry.metadata()?))?;
    }
    Ok(())
}

#[derive(Default)]
pub(crate) struct ProtectedTrees {
    roots: Vec<Location>,
    entries: HashMap<Identity, usize>,
}

impl ProtectedTrees {
    pub fn check_diff<'a>(
        diff: &Path,
        roots: impl IntoIterator<Item = &'a Path>,
        allow_missing: bool,
    ) -> Result<Self> {
        let diff = Location::resolve(diff)?;
        let mut protected = Self::default();
        for root in roots {
            // Retain the recorded-path check even if a source has been redirected.
            ensure!(
                !root.starts_with(&diff.path) && !diff.path.starts_with(root),
                "paths must not overlap: {} and {}",
                root.display(),
                diff.path.display()
            );
            let location = Location::resolve(root)?;
            protected.add(location, allow_missing)?;
        }
        protected.check_path(&diff)?;
        if diff.exists() {
            visit(&diff.path, |path, id| protected.check_entry(path, id))?;
        }
        Ok(protected)
    }

    fn add(&mut self, location: Location, allow_missing: bool) -> Result<()> {
        let index = self.roots.len();
        if location.exists() || !allow_missing {
            visit(&location.path, |path, id| {
                if let Some(other) = self.entries.insert(id, index) {
                    ensure!(
                        other == index,
                        "overlapping roots: {} and {}",
                        path.display(),
                        self.roots[other].path.display()
                    );
                }
                Ok(())
            })?;
        } else {
            // Cleanup also supports an already removed source. Its nearest
            // surviving parent must not be inside the diff being wiped.
            self.entries.entry(location.anchor).or_insert(index);
        }
        self.roots.push(location);
        Ok(())
    }

    fn check_entry(&self, path: &Path, id: Identity) -> Result<()> {
        if let Some(&index) = self.entries.get(&id) {
            anyhow::bail!(
                "paths must not overlap: {} and {}",
                path.display(),
                self.roots[index].path.display()
            );
        }
        Ok(())
    }

    pub fn check_path(&self, output: &Location) -> Result<()> {
        for root in &self.roots {
            root.separate(output)?;
        }
        self.check_entry(&output.path, output.anchor)
    }
}
