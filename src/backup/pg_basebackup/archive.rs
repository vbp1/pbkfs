//! A PostgreSQL tar directory. Inventory paths use the manifest spelling;
//! reads use the same projected names as plain layers with tablespaces.
use super::*;
use super::{
    codecs::Codec,
    compressed::{Cache, Stream},
};
use crate::storage::Storage;
use fuser::FileType;
use std::sync::Arc;

#[cfg(feature = "s3")]
#[path = "s3.rs"]
mod s3;
#[cfg(feature = "s3")]
pub use s3::write_index;
#[cfg(feature = "s3")]
pub(super) use s3::Prefix;

const MAP: &str = "tablespace_map";

#[derive(Debug, Clone, Copy)]
pub(crate) struct ArchiveAttr {
    pub kind: FileType,
    pub mode: u32,
    pub mtime: u64,
}

#[derive(Debug)]
enum Backing {
    Direct(Arc<dyn Storage>),
    Compressed(Stream),
}

const FORMATS: [(&str, Option<Codec>); 4] = [
    (".tar", None),
    (".tar.gz", Some(Codec::Gzip)),
    (".tar.lz4", Some(Codec::Lz4)),
    (".tar.zst", Some(Codec::Zstd)),
];

fn format(name: &str) -> Result<(&str, Option<Codec>)> {
    FORMATS
        .iter()
        .find_map(|(ext, codec)| name.strip_suffix(ext).map(|stem| (stem, *codec)))
        .with_context(|| format!("unexpected archive {name}"))
}

#[derive(Debug)]
pub(super) struct Member {
    archive: Arc<Backing>,
    #[cfg(feature = "s3")]
    key: Arc<str>,
    prefix: Vec<u8>,
    offset: u64,
    size: u64,
}

pub(super) enum Input<'a> {
    Plain(File),
    Member(&'a Member, &'a Archive),
}

impl Input<'_> {
    pub fn len(&self) -> io::Result<u64> {
        match self {
            Self::Plain(file) => Ok(file.metadata()?.len()),
            Self::Member(member, ..) => Ok(member.size),
        }
    }

    pub fn read_exact_at(&self, data: &mut [u8], offset: u64) -> io::Result<()> {
        match self {
            Self::Plain(file) => file.read_exact_at(data, offset),
            Self::Member(member, _archive) => {
                if offset > member.size || data.len() as u64 > member.size - offset {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                if offset <= member.prefix.len() as u64
                    && data.len() <= member.prefix.len() - offset as usize
                {
                    data.copy_from_slice(
                        &member.prefix[offset as usize..offset as usize + data.len()],
                    );
                    return Ok(());
                }
                match &*member.archive {
                    Backing::Direct(file) => file.read_exact_at(data, member.offset + offset),
                    Backing::Compressed(stream) => {
                        let pos = member.offset + offset;
                        #[cfg(feature = "s3")]
                        if let Some(cache) = &_archive.metadata {
                            return cache.read(&member.key, pos, data, |buf| {
                                stream.read_exact_at(buf, pos)
                            });
                        }
                        stream.read_exact_at(data, pos)
                    }
                }
            }
        }
    }

    // Only the validation path can consult plain map records. Page reads
    // always use read_exact_at, even before the cache has been published.
    #[cfg(feature = "s3")]
    pub(super) fn read_plain_map(&self, data: &mut [u8]) -> Result<()> {
        let Self::Member(member, archive) = self else {
            anyhow::bail!("expected a plain S3 object")
        };
        let cache = archive
            .metadata
            .as_ref()
            .context("missing plain map cache")?;
        cache.read(&member.key, 0, data, |buf| self.read_exact_at(buf, 0))?;
        Ok(())
    }

    pub fn read_all(&self, size: u64) -> Result<Vec<u8>> {
        ensure!(self.len()? == size, "source size changed");
        let mut data = Vec::new();
        data.try_reserve_exact(size.try_into()?)?;
        data.resize(size as usize, 0);
        self.read_exact_at(&mut data, 0)?;
        ensure!(self.len()? == size, "source size changed while reading");
        Ok(data)
    }
}

#[derive(Debug, Default)]
pub(super) struct Archive {
    members: HashMap<PathBuf, Member>,
    attrs: HashMap<PathBuf, ArchiveAttr>,
    digest: Sha256,
    #[cfg(feature = "s3")]
    headers: Option<s3::Headers>,
    #[cfg(feature = "s3")]
    metadata: Option<s3::Metadata>,
    #[cfg(feature = "s3")]
    pub(super) prefixes: Vec<Arc<Prefix>>,
}

fn regular(path: &Path) -> Result<File> {
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_file() && meta.nlink() == 1,
        "expected regular archive input {path:?}"
    );
    Ok(open_input(path)?)
}

fn map_oids(bytes: &[u8]) -> Result<HashSet<u32>> {
    // Paths can contain escaped newlines. Never interpret them as local paths.
    let mut oids = HashSet::new();
    let mut start = 0;
    let mut escaped = false;
    for (i, &byte) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if byte == b'\\' {
            escaped = true;
            continue;
        }
        if byte != b'\n' {
            continue;
        }
        let line = &bytes[start..i];
        let sep = line
            .iter()
            .position(|b| *b == b' ')
            .context("invalid tablespace_map entry")?;
        let id = std::str::from_utf8(&line[..sep])?;
        let oid = id.parse::<u32>()?;
        ensure!(
            oid != 0 && id == oid.to_string() && sep + 1 < line.len() && oids.insert(oid),
            "invalid or duplicate tablespace {id}"
        );
        start = i + 1;
    }
    ensure!(start == bytes.len(), "truncated tablespace_map");
    Ok(oids)
}

impl Archive {
    pub fn present(root: &Path) -> io::Result<bool> {
        for (ext, _) in FORMATS {
            if root.join(format!("base{ext}")).try_exists()? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn scan(
        root: &Path,
        files: &mut HashMap<PathBuf, u64>,
        dirs: &mut HashSet<PathBuf>,
        links: &mut Links,
        cache: &Cache,
    ) -> Result<Self> {
        let mut archive = Self::default();
        archive.digest.update(b"pbkfs:pg_basebackup:tar\0");
        let mut names = std::collections::BTreeSet::new();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| anyhow::anyhow!("non-UTF-8 archive name"))?;
            ensure!(
                entry.file_type()?.is_file(),
                "unexpected tar directory entry {name}"
            );
            names.insert(name);
        }
        ensure!(names.remove(MANIFEST), "expected backup_manifest");
        let manifest = regular(&root.join(MANIFEST))?;
        files.insert(MANIFEST.into(), manifest.metadata()?.len());
        archive.scan_tar(
            root,
            files,
            dirs,
            links,
            cache,
            (
                names,
                |_: &mut Self, name: &str| -> Result<Arc<dyn Storage>> {
                    Ok(Arc::new(regular(&root.join(name))?))
                },
            ),
        )?;
        Ok(archive)
    }

    fn scan_tar(
        &mut self,
        root: &Path,
        files: &mut HashMap<PathBuf, u64>,
        dirs: &mut HashSet<PathBuf>,
        links: &mut Links,
        cache: &Cache,
        (mut names, mut open): (
            std::collections::BTreeSet<String>,
            impl FnMut(&mut Self, &str) -> Result<Arc<dyn Storage>>,
        ),
    ) -> Result<()> {
        let archive = self;
        let base = FORMATS
            .iter()
            .find_map(|(ext, _)| names.take(&format!("base{ext}")))
            .context("expected base.tar archive")?;
        let dir_attr = ArchiveAttr {
            kind: FileType::Directory,
            mode: 0o700,
            mtime: 0,
        };
        dirs.insert(PathBuf::new());
        archive.attrs.insert(PathBuf::new(), dir_attr);
        let mut spaces = HashSet::new();
        let mut stems = HashSet::new();
        for name in std::iter::once(base).chain(names) {
            let (stem, codec) = format(&name)?;
            ensure!(
                stems.insert(stem.to_owned()),
                "duplicate tar archive {stem}"
            );
            let path = root.join(&name);
            let archive_file = open(archive, &name)?;
            let len = archive_file.size()?;
            let prefix = match stem {
                "base" => PathBuf::new(),
                "pg_wal" => {
                    ensure!(
                        !files.keys().any(|p| p.starts_with("pg_wal")),
                        "WAL present in both base.tar and pg_wal.tar"
                    );
                    PathBuf::from("pg_wal")
                }
                id => {
                    let oid = id.parse::<u32>()?;
                    ensure!(
                        oid != 0 && id == oid.to_string() && spaces.insert(oid),
                        "invalid tablespace archive {name}"
                    );
                    let prefix = Path::new("pg_tblspc").join(id);
                    links.archive_space(&prefix, &path, id);
                    ensure!(dirs.insert(prefix.clone()), "duplicate tablespace {id}");
                    archive.attrs.insert(SPACES.into(), dir_attr);
                    archive
                        .attrs
                        .insert(links.project(prefix.clone()), dir_attr);
                    archive.attrs.insert(
                        prefix.clone(),
                        ArchiveAttr {
                            kind: FileType::Symlink,
                            mode: 0o777,
                            mtime: 0,
                        },
                    );
                    prefix
                }
            };
            archive.digest.update(Sha256::digest(name.as_bytes()));
            archive.digest.update(len.to_le_bytes());
            let archive_file = Arc::new(match codec {
                Some(codec) => {
                    let stream = Stream::new(archive_file, codec, cache);
                    #[cfg(feature = "s3")]
                    let stream =
                        stream.indexed(archive.prefixes.last().and_then(|p| p.index.clone()));
                    Backing::Compressed(stream)
                }
                None => Backing::Direct(archive_file),
            });
            #[cfg(feature = "s3")]
            let key: Arc<str> = name.as_str().into();
            let members = archive
                .scan_members(&archive_file, len)
                .with_context(|| format!("read tar index {path:?}"))?;
            for m in members {
                let rel = prefix.join(&m.path);
                ensure!(
                    !links::reserved(&rel)
                        && rel != Path::new(MANIFEST)
                        && !(prefix.as_os_str().is_empty()
                            && rel.starts_with("pg_tblspc")
                            && rel != Path::new("pg_tblspc")),
                    "invalid archive member {rel:?}"
                );
                let projected = links.project(rel.clone());
                let kind = if m.directory {
                    ensure!(
                        dirs.insert(rel.clone()),
                        "duplicate archive directory {rel:?}"
                    );
                    FileType::Directory
                } else {
                    ensure!(
                        files.insert(rel.clone(), m.size).is_none(),
                        "duplicate archive file {rel:?}"
                    );
                    archive.members.insert(
                        projected.clone(),
                        Member {
                            archive: archive_file.clone(),
                            #[cfg(feature = "s3")]
                            key: key.clone(),
                            prefix: Vec::new(),
                            offset: m.offset,
                            size: m.size,
                        },
                    );
                    FileType::RegularFile
                };
                ensure!(
                    archive
                        .attrs
                        .insert(
                            projected,
                            ArchiveAttr {
                                kind,
                                mode: m.mode,
                                mtime: m.mtime
                            }
                        )
                        .is_none(),
                    "conflicting tar entry {rel:?}"
                );
            }
        }
        for rel in files.keys().chain(dirs.iter()) {
            if let Some(parent) = rel.parent() {
                ensure!(
                    dirs.contains(parent),
                    "missing tar parent {parent:?} for {rel:?}"
                );
            }
        }
        if let Some(&size) = files.get(Path::new(MAP)) {
            let bytes = archive.open(Path::new(MAP))?.read_all(size)?;
            ensure!(
                map_oids(&bytes)? == spaces,
                "tablespace_map does not match tablespace archives"
            );
            archive.digest.update(Sha256::digest(bytes));
        } else {
            ensure!(spaces.is_empty(), "missing tablespace_map");
        }
        Ok(())
    }

    fn scan_members(&mut self, backing: &Backing, len: u64) -> Result<Vec<tar::Member>> {
        #[cfg(feature = "s3")]
        if let Some(headers) = &mut self.headers {
            if headers.replaying() {
                return tar::scan(
                    |_, buf| {
                        headers.next(buf)?;
                        self.digest.update(buf);
                        Ok(())
                    },
                    matches!(backing, Backing::Direct(_)).then_some(len),
                );
            }
        }
        let mut record = |buf: &[u8]| {
            self.digest.update(buf);
            #[cfg(feature = "s3")]
            if let Some(headers) = &mut self.headers {
                headers.record(buf);
            }
        };
        match backing {
            Backing::Compressed(stream) => stream.scan(record),
            Backing::Direct(file) => tar::scan(
                |offset, buf| {
                    file.read_exact_at(buf, offset)?;
                    record(buf);
                    Ok(())
                },
                Some(len),
            ),
        }
    }

    // Direct tar layers have a header transcript. Indexed layers already
    // carry their own prefixes; only direct plain maps need independent GETs.
    #[cfg(feature = "s3")]
    pub(super) fn plain_maps(&self) -> bool {
        self.headers.is_none() && self.metadata.is_some()
    }

    pub fn open(&self, rel: &Path) -> io::Result<Input<'_>> {
        self.members
            .get(rel)
            .map(|m| Input::Member(m, self))
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))
    }

    pub fn attr(&self, rel: &Path) -> Option<ArchiveAttr> {
        self.attrs.get(rel).copied()
    }
    pub fn hash(&self, hash: &mut Sha256) {
        hash.update(self.digest.clone().finalize());
    }
}
