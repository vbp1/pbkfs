//! Project immutable links without ever putting a host symlink in the diff.
//! Inventory and manifest names are PostgreSQL names. Only after validation do
//! we expose external subtrees under private, mount-relative names.
use super::*;
use std::collections::BTreeMap;

pub(crate) const SPACES: &str = ".pbkfs-spaces";
const WAL: &str = ".pbkfs-wal";
const EXTRA: &str = ".pbkfs-link-";

#[derive(Debug)]
struct Link {
    physical: PathBuf,
    visible: PathBuf,
    relative: PathBuf,
    external: bool,
}

#[derive(Default, Debug)]
pub(super) struct Links {
    entries: BTreeMap<PathBuf, Link>,
}

fn space(rel: &Path) -> bool {
    rel.parent() == Some(Path::new("pg_tblspc"))
}

pub(super) fn reserved(rel: &Path) -> bool {
    rel.starts_with(SPACES)
        || rel.starts_with(WAL)
        || rel.starts_with(".pbkfs")
        || rel
            .as_os_str()
            .as_encoded_bytes()
            .starts_with(EXTRA.as_bytes())
        || rel
            .components()
            .any(|p| p.as_os_str().as_encoded_bytes().starts_with(b".wh."))
}

impl Links {
    pub fn archive_space(&mut self, name: &Path, archive: &Path, oid: &str) {
        let visible = Path::new(SPACES).join(oid);
        self.entries.insert(
            name.to_owned(),
            Link {
                physical: archive.to_owned(),
                relative: Path::new("..").join(&visible),
                visible,
                external: false,
            },
        );
    }

    pub fn scan(
        root: &Path,
        allowed: &HashSet<PathBuf>,
        files: &mut HashMap<PathBuf, u64>,
        dirs: &mut HashSet<PathBuf>,
    ) -> Result<Self> {
        let mut links = Self::default();
        for entry in WalkDir::new(root).follow_root_links(false) {
            let entry = entry?;
            let rel = entry.path().strip_prefix(root)?;
            ensure!(rel.to_str().is_some(), "non-UTF-8 backup path: {rel:?}");
            ensure!(!reserved(rel), "reserved backup path {rel:?}");
            ensure!(
                !space(rel) || entry.file_type().is_symlink(),
                "tablespaces must be links: {rel:?}"
            );
            ensure!(
                rel != Path::new("tablespace_map"),
                "tablespace_map is not a plain backup"
            );
            if entry.file_type().is_symlink() {
                links
                    .add(root, rel, allowed)
                    .with_context(|| format!("invalid link or special file: {rel:?}"))?;
            } else {
                record(&entry, rel, files, dirs)?;
            }
        }
        for (name, link) in &links.entries {
            if link.external {
                for entry in WalkDir::new(&link.physical).follow_root_links(false) {
                    let entry = entry?;
                    let suffix = entry.path().strip_prefix(&link.physical)?;
                    ensure!(
                        suffix.to_str().is_some() && !reserved(suffix),
                        "invalid external path {suffix:?}"
                    );
                    let rel = if suffix.as_os_str().is_empty() {
                        name.clone()
                    } else {
                        name.join(suffix)
                    };
                    record(&entry, &rel, files, dirs)?;
                }
            } else {
                ensure!(
                    files.contains_key(&link.visible) || dirs.contains(&link.visible),
                    "missing link target {name:?}"
                );
            }
        }
        Ok(links)
    }

    fn add(&mut self, root: &Path, rel: &Path, allowed: &HashSet<PathBuf>) -> Result<()> {
        let parent = rel.parent().context("link without parent")?;
        let standard = space(rel) || rel == Path::new("pg_wal");
        ensure!(
            standard
                || (!rel.starts_with("base")
                    && !rel.starts_with("global")
                    && !rel.starts_with("pg_tblspc")
                    && !rel.starts_with("pg_wal")
                    && ![MANIFEST, LABEL, VERSION, "pg_tblspc"]
                        .iter()
                        .any(|n| rel == Path::new(n))),
            "unexpected link in PostgreSQL metadata or data: {rel:?}"
        );
        let physical = root.join(rel).canonicalize()?;
        let external = !physical.starts_with(root);
        ensure!(
            !physical.as_os_str().is_empty()
                && physical.to_str().is_some()
                && !root.starts_with(&physical),
            "invalid link target {physical:?}"
        );
        let visible = if !external {
            let target = physical.strip_prefix(root)?;
            ensure!(
                !standard
                    && !reserved(target)
                    && !rel.starts_with(target)
                    && target != Path::new(MANIFEST),
                "invalid internal link {rel:?} to {target:?}"
            );
            target.to_owned()
        } else if space(rel) {
            let oid = rel
                .file_name()
                .and_then(|s| s.to_str())
                .context("missing tablespace OID")?;
            let n = oid.parse::<u32>()?;
            ensure!(
                n != 0 && oid == n.to_string() && fs::metadata(&physical)?.is_dir(),
                "invalid tablespace {rel:?}"
            );
            Path::new(SPACES).join(oid)
        } else if standard {
            ensure!(
                fs::metadata(&physical)?.is_dir(),
                "expected a WAL directory"
            );
            PathBuf::from(WAL)
        } else {
            ensure!(
                allowed.contains(&physical),
                "external link {rel:?} requires --pg-external {}",
                physical.display()
            );
            PathBuf::from(format!(
                "{EXTRA}{:x}",
                Sha256::digest(rel.as_os_str().as_encoded_bytes())
            ))
        };
        let mut relative = PathBuf::new();
        for _ in parent.components() {
            relative.push("..");
        }
        relative.push(&visible);
        ensure!(
            relative.as_os_str().len() < libc::PATH_MAX as usize,
            "projected link too long: {rel:?}"
        );
        self.entries.insert(
            rel.to_owned(),
            Link {
                physical,
                visible,
                relative,
                external,
            },
        );
        Ok(())
    }

    pub fn external(&self) -> impl Iterator<Item = &PathBuf> {
        self.entries
            .values()
            .filter(|l| l.external)
            .map(|l| &l.physical)
    }

    // An internal alias can also be listed in the manifest. Resolve its size
    // without adding a second regular file to the projected namespace.
    pub fn file_size(&self, files: &HashMap<PathBuf, u64>, rel: &Path) -> Option<u64> {
        if let Some(size) = files.get(rel) {
            return Some(*size);
        }
        // Each internal target is already canonical. Resolve the next name
        // relative to that target, e.g. alias -> conf, conf/a -> conf/b.
        let mut resolved = PathBuf::new();
        for component in rel {
            resolved.push(component);
            if let Some(link) = self.entries.get(&resolved).filter(|l| !l.external) {
                resolved.clone_from(&link.visible);
            }
        }
        files.get(&resolved).copied()
    }

    pub fn hash(&self, hash: &mut Sha256) {
        for (name, l) in &self.entries {
            hash.update(b"link\0");
            for path in [name, &l.physical] {
                hash.update(Sha256::digest(path.as_os_str().as_encoded_bytes()));
            }
        }
    }

    pub fn names(&self) -> impl Iterator<Item = &PathBuf> {
        self.entries.keys()
    }
    pub fn target(&self, rel: &Path) -> Option<&Path> {
        self.entries.get(rel).map(|l| l.relative.as_path())
    }

    pub fn backing(&self, root: &Path, rel: &Path) -> PathBuf {
        if rel == Path::new(SPACES) {
            return root.join("pg_tblspc");
        }
        if reserved(rel) {
            for link in self.entries.values().filter(|l| l.external) {
                if let Ok(suffix) = rel.strip_prefix(&link.visible) {
                    if suffix.as_os_str().is_empty() {
                        return link.physical.clone();
                    }
                    return link.physical.join(suffix);
                }
            }
        }
        root.join(rel)
    }

    // Before projection an external file itself can be a symlink. Open its
    // checked canonical target with O_NOFOLLOW, including for recovery files.
    pub fn input(&self, root: &Path, rel: &Path) -> PathBuf {
        self.entries
            .get(rel)
            .map_or_else(|| root.join(rel), |l| l.physical.clone())
    }

    pub fn project(&self, path: PathBuf) -> PathBuf {
        for prefix in path.ancestors() {
            if let Some(link) = self
                .entries
                .get(prefix)
                .filter(|l| l.external || space(prefix))
            {
                if prefix == path {
                    return link.visible.clone();
                }
                return link.visible.join(path.strip_prefix(prefix).unwrap());
            }
        }
        path
    }
}

fn record(
    entry: &walkdir::DirEntry,
    rel: &Path,
    files: &mut HashMap<PathBuf, u64>,
    dirs: &mut HashSet<PathBuf>,
) -> Result<()> {
    if entry.file_type().is_dir() {
        ensure!(dirs.insert(rel.to_owned()), "duplicate directory {rel:?}");
    } else {
        ensure!(entry.file_type().is_file(), "link or special file: {rel:?}");
        let meta = entry.metadata()?;
        ensure!(meta.nlink() == 1, "hard link: {rel:?}");
        ensure!(
            files.insert(rel.to_owned(), meta.len()).is_none(),
            "duplicate file {rel:?}"
        );
    }
    Ok(())
}
