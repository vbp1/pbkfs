use super::*;

#[derive(PartialEq, Debug)]
struct Entry {
    mode: u32,
    size: u64,
    mtime: (i64, i64),
    ctime: (i64, i64),
    link: Option<PathBuf>,
    digest: Option<[u8; 32]>,
}
fn hash(path: &Path) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    io::copy(&mut File::open(path)?, &mut digest)?;
    Ok(digest.finalize().into())
}
pub(super) struct Snapshot(BTreeMap<PathBuf, Entry>);
pub(super) fn snapshot(dir: &Path) -> Result<Snapshot> {
    let mut entries = BTreeMap::new();
    for entry in WalkDir::new(dir).follow_root_links(false) {
        let e = entry?;
        let p = e.path();
        let m = fs::symlink_metadata(p)?;
        ensure!(
            m.is_dir() || m.is_file() || m.is_symlink(),
            "unexpected file {p:?}"
        );
        entries.insert(
            p.to_owned(),
            Entry {
                mode: m.mode(),
                size: m.len(),
                mtime: (m.mtime(), m.mtime_nsec()),
                ctime: (m.ctime(), m.ctime_nsec()),
                link: m.is_symlink().then(|| fs::read_link(p)).transpose()?,
                digest: m.is_file().then(|| hash(p)).transpose()?,
            },
        );
    }
    Ok(Snapshot(entries))
}
impl Snapshot {
    pub(super) fn check(&self, dir: &Path) -> Result<()> {
        let next = snapshot(dir)?;
        for p in self.0.keys().chain(next.0.keys()) {
            ensure!(self.0.get(p) == next.0.get(p), "unexpected mutation: {p:?}")
        }
        Ok(())
    }
}
pub(super) fn hashes(dir: &Path) -> Result<BTreeMap<PathBuf, [u8; 32]>> {
    let mut result = BTreeMap::new();
    for item in WalkDir::new(dir) {
        let e = item?;
        if e.file_type().is_file() {
            result.insert(e.path().strip_prefix(dir)?.to_owned(), hash(e.path())?);
        }
    }
    Ok(result)
}
pub(super) fn copy_tree(source: &Path, dest: &Path) -> Result<()> {
    for item in WalkDir::new(source).follow_links(true) {
        let entry = item?;
        let p = entry.path();
        let target = dest.join(p.strip_prefix(source)?);
        if entry.file_type().is_dir() {
            fs::create_dir_all(target)?
        } else {
            ensure!(entry.file_type().is_file(), "unexpected entry {p:?}");
            fs::copy(p, target)?;
        }
    }
    Ok(())
}
pub(super) fn names(dir: &Path) -> Result<BTreeSet<String>> {
    fs::read_dir(dir)?
        .map(|e| {
            e?.file_name()
                .into_string()
                .map_err(|n| anyhow::anyhow!("unexpected filename {n:?}"))
        })
        .collect()
}
fn identical(a: &Path, b: &Path) -> Result<()> {
    let mut left = File::open(a)?;
    let mut right = File::open(b)?;
    let size = left.metadata()?.len();
    ensure!(
        size == right.metadata()?.len(),
        "size mismatch: {a:?} {b:?}"
    );
    let mut x = vec![0; 131072];
    let mut y = vec![0; x.len()];
    let mut pos = 0;
    while pos < size {
        let n = (size - pos).min(x.len() as u64) as usize;
        left.read_exact(&mut x[..n])?;
        right.read_exact(&mut y[..n])?;
        ensure!(
            x[..n] == y[..n],
            "byte mismatch: {b:?} block starting at {pos}"
        );
        pos += n as u64;
    }
    ensure!(
        left.read(&mut x)? == 0 && right.read(&mut y)? == 0,
        "trailing data: {b:?}"
    );
    Ok(())
}
pub(super) fn compare(gold: &Path, mounted: &Path) -> Result<()> {
    fn visit(a: &Path, b: &Path, top: bool) -> Result<usize> {
        let mut expected = names(a)?;
        let mut actual = names(b)?;
        if top {
            expected.remove(MANIFEST);
            expected.remove("tablespace_map");
            actual.remove(".pbkfs");
            actual.remove(".pbkfs-spaces");
        }
        ensure!(
            actual == expected,
            "namespace mismatch in {a:?}: {:?}",
            expected.symmetric_difference(&actual)
        );
        let mut count = 0;
        for name in expected {
            let source = a.join(&name);
            let target = b.join(name);
            let kind = source.symlink_metadata()?.file_type();
            ensure!(
                kind == target.symlink_metadata()?.file_type(),
                "file type mismatch: {source:?} {target:?}"
            );
            if kind.is_dir() || kind.is_symlink() {
                // The reference only links to the known tablespace directory.
                ensure!(
                    source.is_dir() && target.is_dir(),
                    "not a directory: {source:?} {target:?}"
                );
                count += visit(&source, &target, false)?
            } else {
                ensure!(kind.is_file(), "not a regular file: {source:?}");
                identical(&source, &target)?;
                count += 1;
            }
        }
        Ok(count)
    }
    let files = visit(gold, mounted, true)?;
    ensure!(files > 0, "no files compared");
    eprintln!("{files} identical files: {gold:?}");
    Ok(())
}
impl Lab {
    pub(super) fn link(&self, rel: impl AsRef<Path>) -> Result<PathBuf> {
        let p = self.mnt.join(rel);
        let target = fs::read_link(&p)?;
        ensure!(
            target.is_relative() && p.canonicalize()?.starts_with(&self.mnt),
            "link escapes mount {p:?}"
        );
        Ok(target)
    }
}
