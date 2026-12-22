//! Read immutable layers directly, retaining v1 sidecar verification when present.
//! Object hashes cover physical bytes, including compressed frame boundaries.
use super::*;
use crate::storage::s3::{Clients, Inventory as Listing, Object as Remote};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;

#[path = "s3_metadata.rs"]
mod metadata;
pub(super) use metadata::Metadata;

#[cfg(test)]
#[path = "../../../tests/unit/pg_s3_plain_maps_tests.rs"]
mod plain_maps_tests;

#[path = "s3_prefix.rs"]
mod prefix;
pub(in crate::backup::pg_basebackup) use prefix::Prefix;

const CHUNK: u64 = 1024 * 1024;
const MAX_INDEX: usize = 128 * 1024 * 1024;
const NAME: &str = "pbkfs-index.json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    version: u32,
    checksum: String,
    layer: LayerIndex,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LayerIndex {
    tar: bool,
    dirs: BTreeSet<String>,
    files: BTreeMap<String, Entry>,
    objects: BTreeMap<String, Descriptor>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    offset: u64,
    size: u64,
    mode: u32,
    mtime: u64,
    // Recovery metadata or an incremental header, never relation data.
    prefix: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Descriptor {
    len: u64,
    hashes: Vec<String>,
}

fn digest(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

impl Descriptor {
    fn build(file: File) -> Result<Self> {
        let len = file.metadata()?.len();
        let mut hashes = Vec::new();
        let mut buf = vec![0; len.min(CHUNK) as usize];
        for offset in (0..len).step_by(CHUNK as usize) {
            let block = &mut buf[..CHUNK.min(len - offset) as usize];
            file.read_exact_at(block, offset)?;
            hashes.push(digest(block));
        }
        ensure!(file.metadata()?.len() == len, "object size changed");
        Ok(Self { len, hashes })
    }
}

fn path_name(path: &Path) -> Result<&str> {
    let name = path.to_str().context("index requires UTF-8 paths")?;
    ensure!(
        name != NAME
            && !links::reserved(path)
            && !name.contains('\0')
            && name.split('/').all(|part| !matches!(part, "" | "." | "..")),
        "invalid S3 index path {name:?}"
    );
    Ok(name)
}

fn metadata_len(name: &str, input: &Input<'_>, block: u64) -> Result<u64> {
    let size = input.len()?;
    if matches!(name, VERSION | CONTROL | LABEL | MAP)
        || RECOVERY.contains(&name)
        || name.ends_with(".history")
    {
        return Ok(size);
    }
    if name.starts_with("pg_wal/") {
        return Ok(size.min(40));
    }
    if name
        .rsplit('/')
        .next()
        .is_some_and(|n| n.starts_with("INCREMENTAL."))
        && (name.starts_with("global/")
            || name.starts_with("base/")
            || name.starts_with("pg_tblspc/"))
    {
        let mut raw = [0; 4];
        input.read_exact_at(&mut raw, 4)?;
        let count = u32::from_le_bytes(raw) as u64;
        return Ok(if count == 0 {
            12
        } else {
            (12 + 4 * count).next_multiple_of(block)
        });
    }
    Ok(0)
}

/// Generate before upload. The caller publishes the index last, under a fresh prefix.
pub fn write_index(root: &Path, mut out: impl Write) -> Result<()> {
    ensure!(!is_remote(root), "pg-index requires a local layer");
    let root = canonical_root(root)?;
    let mut files = HashMap::new();
    let mut dirs = HashSet::new();
    let mut links = Links::default();
    let archive = if Archive::present(&root)? {
        Some(Archive::scan(
            &root,
            &mut files,
            &mut dirs,
            &mut links,
            &Cache::default(),
        )?)
    } else {
        links = Links::scan(&root, &HashSet::new(), &mut files, &mut dirs)?;
        ensure!(
            links
                .names()
                .all(|rel| rel.parent() == Some(Path::new("pg_tblspc"))
                    || rel == Path::new("pg_wal")),
            "use tar for nonstandard symbolic links on S3"
        );
        None
    };
    let mut layer = LayerIndex {
        tar: archive.is_some(),
        dirs: BTreeSet::new(),
        files: BTreeMap::new(),
        objects: BTreeMap::new(),
    };
    for rel in dirs {
        if !rel.as_os_str().is_empty() {
            layer.dirs.insert(path_name(&rel)?.to_owned());
        }
    }
    ensure!(
        files.contains_key(Path::new(MANIFEST)),
        "missing backup_manifest"
    );
    let open = |rel: &Path| -> Result<Input<'_>> {
        match &archive {
            Some(a) if rel != Path::new(MANIFEST) => Ok(a.open(&links.project(rel.to_owned()))?),
            _ => Ok(Input::Plain(regular(&root.join(rel))?)),
        }
    };
    let version = open(Path::new(VERSION))?;
    ensure!(version.len()? <= 3, "invalid PG_VERSION");
    let cluster = Cluster::parse(
        &version.read_all(version.len()?)?,
        &open(Path::new(CONTROL))?.read_all(8192)?,
    )?;
    let block = cluster.geometry.page;
    // Visit a compressed archive in decoded order rather than hash-map order.
    let mut ordered = Vec::new();
    for (rel, size) in files {
        let name = path_name(&rel)?;
        let (key, offset) = match open(&rel)? {
            Input::Member(m, _) => (m.key.to_string(), m.offset),
            Input::Plain(_) => (name.to_owned(), 0),
        };
        ordered.push((key, offset, rel, size));
    }
    ordered.sort_unstable();
    let mut budget = MAX_INDEX;
    for (key, offset, rel, size) in ordered {
        if !layer.objects.contains_key(&key) {
            let desc = Descriptor::build(regular(&root.join(&key))?)?;
            layer.objects.insert(key.clone(), desc);
        }
        let name = path_name(&rel)?;
        let mut prefix = Vec::new();
        if layer.tar && name != MANIFEST && format(&key)?.1.is_some() {
            let input = open(&rel)?;
            let len = metadata_len(name, &input, block)?;
            ensure!(
                len <= size && len <= budget as u64,
                "invalid or excessive metadata in {name}"
            );
            budget -= len as usize;
            prefix.resize(len as usize, 0);
            input.read_exact_at(&mut prefix, 0)?;
        }
        let (mode, mtime) = match &archive {
            Some(a) if name != MANIFEST => {
                let attr = a
                    .attr(&links.project(rel.clone()))
                    .context("missing archive metadata")?;
                (attr.mode, attr.mtime)
            }
            _ => {
                let attr = regular(&root.join(&rel))?.metadata()?;
                (
                    attr.mode(),
                    attr.mtime().try_into().context("invalid file timestamp")?,
                )
            }
        };
        layer.files.insert(
            name.to_owned(),
            Entry {
                mode: mode & 0o777,
                mtime,
                key,
                offset,
                size,
                prefix,
            },
        );
    }
    let checksum = digest(&serde_json::to_vec(&layer)?);
    let bytes = serde_json::to_vec(&Envelope {
        version: 1,
        checksum,
        layer,
    })?;
    ensure!(bytes.len() <= MAX_INDEX, "S3 index exceeds 128 MiB");
    out.write_all(&bytes)?;
    out.flush()?;
    Ok(())
}

// Keep only the most recent physical chunk per layer. Pin data by its content,
// not by a presumed equivalence between an S3 ETag and a checksum.
struct Chunk {
    key: String,
    start: u64,
    data: Arc<Vec<u8>>,
}
struct Object {
    last: Arc<Mutex<Option<Chunk>>>,
    key: String,
    remote: Remote,
    len: u64,
    hashes: Option<Vec<String>>,
    prefix: Option<Arc<Prefix>>,
}
impl std::fmt::Debug for Object {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("S3").field(&self.key).finish()
    }
}
impl Storage for Object {
    fn size(&self) -> io::Result<u64> {
        Ok(self.len)
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        if offset >= self.len || buf.is_empty() {
            return Ok(0);
        }
        let start = offset / CHUNK * CHUNK;
        let mut cached = self.last.lock();
        if cached
            .as_ref()
            .is_none_or(|c| c.key != self.key || c.start != start)
        {
            let len = (self.len - start).min(CHUNK) as usize;
            let get = |pos, n| self.remote.range(pos, n).map_err(io::Error::other);
            let verify = |data: &[u8]| {
                if data.len() != len
                    || self
                        .hashes
                        .as_ref()
                        .is_some_and(|hashes| digest(data) != hashes[(start / CHUNK) as usize])
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("S3 SHA256 mismatch for {} at {start}", self.key),
                    ));
                }
                Ok(())
            };
            let data = if let Some(prefix) = &self.prefix {
                prefix.chunk(start, len, get, verify)?
            } else {
                let data = get(start, len)?;
                verify(&data)?;
                data
            };
            let data = Arc::new(data);
            if let Some(index) = self.prefix.as_ref().and_then(|p| p.index.as_ref()) {
                index.offer(start, data.clone())?;
            }
            *cached = Some(Chunk {
                key: self.key.clone(),
                start,
                data,
            });
        }
        let chunk = &cached.as_ref().unwrap().data[(offset - start) as usize..];
        let n = buf.len().min(chunk.len());
        buf[..n].copy_from_slice(&chunk[..n]);
        Ok(n)
    }
}
// Cache the original 512-byte headers, not trusted offsets or file contents.
// Replay goes through the same tar parser and the same bound layer digest.
#[derive(Debug)]
pub(super) struct Headers {
    name: String,
    bytes: Vec<u8>,
    cursor: Option<usize>,
}
impl Headers {
    fn load(id: &str, diff: Option<&Path>) -> Result<Self> {
        let mut h = Self {
            name: format!(".pbkfs-tar-v1-{id}"),
            bytes: Vec::new(),
            cursor: None,
        };
        if let Some(dir) = diff {
            let path = dir.join(&h.name);
            match fs::symlink_metadata(&path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(h),
                Err(e) => return Err(e.into()),
                Ok(meta) => ensure!(
                    meta.is_file() && meta.nlink() == 1,
                    "invalid tar cache {path:?}"
                ),
            }
            use std::io::Read;
            let mut file = regular(&path)?;
            let mut checksum = [0; 32];
            file.read_exact(&mut checksum)?;
            file.read_to_end(&mut h.bytes)?;
            ensure!(
                Sha256::digest(&h.bytes)[..] == checksum,
                "invalid tar cache checksum: {path:?}"
            );
            h.cursor = Some(0);
        }
        Ok(h)
    }
    pub(super) fn replaying(&self) -> bool {
        self.cursor.is_some()
    }
    pub(super) fn next(&mut self, buf: &mut [u8]) -> Result<()> {
        let pos = self.cursor.context("not replaying headers")?;
        let end = pos + buf.len();
        buf.copy_from_slice(self.bytes.get(pos..end).context("truncated tar cache")?);
        self.cursor = Some(end);
        Ok(())
    }
    pub(super) fn record(&mut self, buf: &[u8]) {
        self.bytes.extend_from_slice(buf);
    }
}

impl Archive {
    pub(in crate::backup::pg_basebackup) fn cache_paths(&self, diff: &Path) -> Vec<PathBuf> {
        self.headers
            .iter()
            .map(|h| diff.join(&h.name))
            .chain(self.metadata.iter().map(|m| diff.join(&m.name)))
            .chain(self.prefixes.iter().map(|p| diff.join(&p.name)))
            .chain(
                self.prefixes
                    .iter()
                    .flat_map(|p| [diff.join(p.seek_name()), diff.join(p.range_name())]),
            )
            .collect()
    }

    pub(in crate::backup::pg_basebackup) fn publish_headers(&mut self, diff: &Path) -> Result<()> {
        if let Some(h) = self.headers.take().filter(|h| !h.replaying()) {
            publish(diff, &h.name, &Sha256::digest(&h.bytes), &h.bytes)?;
        }
        if let Some(cache) = self.metadata.take() {
            cache.publish(diff)?;
        }
        Ok(())
    }
}

fn publish(diff: &Path, name: &str, checksum: &[u8], bytes: &[u8]) -> Result<()> {
    let dest = diff.join(name);
    let tmp = diff.join(format!(".pbkfs-tar-tmp-{}", uuid::Uuid::new_v4()));
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    let result = (|| -> Result<()> {
        file.write_all(checksum)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        match fs::symlink_metadata(&dest) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
            Ok(_) => anyhow::bail!("unexpected existing tar cache {dest:?}"),
        }
        fs::rename(&tmp, dest)?;
        Ok(())
    })();
    if result.is_err() {
        fs::remove_file(tmp)?;
    }
    result
}

impl Archive {
    fn direct(
        root: &Path,
        files: &mut HashMap<PathBuf, u64>,
        dirs: &mut HashSet<PathBuf>,
        links: &mut Links,
        cache: &Cache,
        mut inventory: Listing,
        bound_diff: Option<&Path>,
    ) -> Result<Self> {
        let mut archive = Self::default();
        let hash = &mut archive.digest;
        hash.update(b"pbkfs:s3:direct:v1\0");
        hash.update(Sha256::digest(inventory.endpoint.as_bytes()));
        hash.update(Sha256::digest(root.as_os_str().as_encoded_bytes()));
        for (key, obj) in &inventory.objects {
            path_name(Path::new(key))?;
            hash.update(Sha256::digest(key.as_bytes()));
            hash.update(obj.size()?.to_le_bytes());
            hash.update(Sha256::digest(obj.etag().as_bytes()));
        }
        let manifest = inventory
            .objects
            .remove(MANIFEST)
            .context("missing backup_manifest")?;
        archive.insert_object(MANIFEST, manifest, files, links)?;
        if FORMATS
            .iter()
            .any(|(ext, _)| inventory.objects.contains_key(&format!("base{ext}")))
        {
            let id = format!("{:x}", archive.digest.clone().finalize());
            archive.headers = Some(Headers::load(&id, bound_diff)?);
            let names = inventory.objects.keys().cloned().collect::<BTreeSet<_>>();
            if names.iter().any(|n| matches!(format(n), Ok((_, Some(_))))) {
                archive.metadata = Some(Metadata::load(&id, bound_diff)?);
            }
            let last = Arc::new(Mutex::new(None));
            let open = |archive: &mut Self, name: &str| -> Result<Arc<dyn Storage>> {
                let remote = inventory
                    .objects
                    .remove(name)
                    .context("missing S3 archive")?;
                if format(name)?.1.is_none() {
                    return Ok(Arc::new(remote));
                }
                let len = remote.size()?;
                let prefix = Prefix::cached(&id, name, len, format(name)?.1.unwrap(), cache);
                archive.prefixes.push(prefix.clone());
                Ok(Arc::new(Object {
                    last: last.clone(),
                    key: name.to_owned(),
                    len,
                    remote,
                    hashes: None,
                    prefix: Some(prefix),
                }))
            };
            archive.scan_tar(root, files, dirs, links, cache, (names, open))?;
            if let Some(h) = &mut archive.headers {
                if let Some(pos) = h.cursor {
                    ensure!(pos == h.bytes.len(), "trailing tar cache data");
                    h.bytes = Vec::new();
                }
            }
        } else {
            // Object stores have no POSIX directories. Recreate PostgreSQL's
            // standard empty directories, and infer all other parents from keys.
            for path in [
                "pg_commit_ts",
                "pg_dynshmem",
                "pg_logical/mappings",
                "pg_logical/snapshots",
                "pg_notify",
                "pg_replslot",
                "pg_serial",
                "pg_snapshots",
                "pg_stat",
                "pg_stat_tmp",
                "pg_subtrans",
                "pg_tblspc",
                "pg_twophase",
                "pg_wal/archive_status",
                "pg_wal/summaries",
                "pg_multixact/members",
                "pg_multixact/offsets",
            ] {
                dirs.extend(Path::new(path).ancestors().map(Path::to_owned));
            }
            for key in inventory.objects.keys() {
                let rel = Path::new(key);
                ensure!(
                    key != MAP && rel.parent() != Some(Path::new("pg_tblspc")),
                    "invalid plain object {key}"
                );
                dirs.extend(rel.ancestors().skip(1).map(Path::to_owned));
            }
            let directory = ArchiveAttr {
                kind: FileType::Directory,
                mode: 0o700,
                mtime: 0,
            };
            for dir in dirs
                .iter()
                .filter(|d| d.parent() == Some(Path::new("pg_tblspc")))
            {
                let id = dir
                    .file_name()
                    .and_then(|v| v.to_str())
                    .context("missing tablespace oid")?;
                let oid = id.parse::<u32>()?;
                ensure!(oid != 0 && id == oid.to_string(), "invalid tablespace {id}");
                links.archive_space(dir, &root.join(dir), id);
                archive.attrs.insert(SPACES.into(), directory);
                archive.attrs.insert(
                    dir.clone(),
                    ArchiveAttr {
                        kind: FileType::Symlink,
                        mode: 0o777,
                        mtime: 0,
                    },
                );
            }
            for dir in dirs.iter() {
                ensure!(
                    !inventory
                        .objects
                        .contains_key(dir.to_str().context("non UTF-8 path")?)
                        && dir != Path::new(MANIFEST),
                    "file/directory conflict at {dir:?}"
                );
                archive.attrs.insert(links.project(dir.clone()), directory);
            }
            for (key, obj) in inventory.objects {
                archive.insert_object(&key, obj, files, links)?;
            }
            // Use projected names, including external tablespaces, just like Source.
            if archive.members.keys().any(|path| source::is_map(path)) {
                let id = format!("{:x}", archive.digest.clone().finalize());
                archive.metadata = Some(Metadata::load(&id, bound_diff)?);
            }
        }
        Ok(archive)
    }
    fn insert_object(
        &mut self,
        key: &str,
        obj: Remote,
        files: &mut HashMap<PathBuf, u64>,
        links: &Links,
    ) -> Result<()> {
        let size = obj.size()?;
        files.insert(key.into(), size);
        let name = links.project(key.into());
        self.attrs.insert(
            name.clone(),
            ArchiveAttr {
                kind: FileType::RegularFile,
                mode: 0o600,
                mtime: 0,
            },
        );
        self.members.insert(
            name,
            Member {
                key: key.into(),
                archive: Arc::new(Backing::Direct(Arc::new(obj))),
                prefix: Vec::new(),
                offset: 0,
                size,
            },
        );
        Ok(())
    }
}

impl Archive {
    pub(in crate::backup::pg_basebackup) fn remote(
        root: &Path,
        files: &mut HashMap<PathBuf, u64>,
        dirs: &mut HashSet<PathBuf>,
        links: &mut Links,
        cache: &Cache,
        clients: &mut Clients,
        bound_diff: Option<&Path>,
    ) -> Result<Self> {
        let mut inventory = clients.inventory(root).context("list S3 layer")?;
        let Some(index) = inventory.objects.remove(NAME) else {
            return Self::direct(root, files, dirs, links, cache, inventory, bound_diff);
        };
        let size = index.size()?;
        ensure!(
            size > 0 && size <= MAX_INDEX as u64,
            "invalid S3 index size {size}"
        );
        let bytes = index
            .range(0, size as usize)
            .context("read pbkfs-index.json")?;
        let etag = index.etag();
        let Envelope {
            version,
            checksum,
            layer,
        } = serde_json::from_slice(&bytes).context("parse pbkfs-index.json")?;
        ensure!(version == 1, "unsupported S3 index version {version}");
        ensure!(
            digest(&serde_json::to_vec(&layer)?) == checksum,
            "S3 index checksum mismatch"
        );
        let mut archive = Self::default();
        ensure!(
            layer.files.contains_key(MANIFEST),
            "missing backup_manifest"
        );
        archive.digest.update(b"pbkfs:s3:v1\0");
        for data in [
            inventory.endpoint.as_bytes(),
            etag.as_bytes(),
            bytes.as_slice(),
        ] {
            archive.digest.update(Sha256::digest(data));
        }
        let last = Arc::new(Mutex::new(None));
        let mut backing = HashMap::new();
        for (key, desc) in layer.objects {
            path_name(Path::new(&key))?;
            ensure!(
                desc.len.div_ceil(CHUNK) == desc.hashes.len() as u64
                    && desc
                        .hashes
                        .iter()
                        .all(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit())),
                "invalid chunk map {key}"
            );
            let codec = if layer.tar && key != MANIFEST {
                format(&key)?.1
            } else {
                None
            };
            let len = desc.len;
            let remote = inventory
                .objects
                .remove(&key)
                .with_context(|| format!("missing S3 object {key}"))?;
            ensure!(remote.size()? == len, "S3 object size changed: {key}");
            for value in [key.as_bytes(), remote.etag().as_bytes()] {
                archive.digest.update(Sha256::digest(value));
            }
            let prefix = codec.map(|codec| {
                let mut hash = archive.digest.clone();
                hash.update(root.as_os_str().as_encoded_bytes());
                let prefix =
                    Prefix::cached(&format!("{:x}", hash.finalize()), &key, len, codec, cache);
                archive.prefixes.push(prefix.clone());
                prefix
            });
            let seek = prefix.as_ref().and_then(|p| p.index.clone());
            let obj = Arc::new(Object {
                prefix,
                last: last.clone(),
                key: key.clone(),
                remote,
                len,
                hashes: Some(desc.hashes),
            });
            let data = match codec {
                Some(codec) => Backing::Compressed(Stream::new(obj, codec, cache).indexed(seek)),
                None => Backing::Direct(obj),
            };
            backing.insert(key, (len, Arc::new(data)));
        }
        let directory = ArchiveAttr {
            kind: FileType::Directory,
            mode: 0o700,
            mtime: 0,
        };
        dirs.insert(PathBuf::new());
        archive.attrs.insert(PathBuf::new(), directory);
        let mut spaces = HashSet::new();
        for dir in layer.dirs {
            let rel = PathBuf::from(dir);
            path_name(&rel)?;
            if rel.parent() == Some(Path::new("pg_tblspc")) {
                let oid = rel.file_name().unwrap().to_str().unwrap();
                let id = oid.parse::<u32>()?;
                ensure!(id != 0 && oid == id.to_string(), "invalid tablespace {oid}");
                spaces.insert(id);
                links.archive_space(&rel, &root.join(&rel), oid);
                archive.attrs.insert(SPACES.into(), directory);
                archive.attrs.insert(
                    rel.clone(),
                    ArchiveAttr {
                        kind: FileType::Symlink,
                        mode: 0o777,
                        mtime: 0,
                    },
                );
            }
            archive.attrs.insert(links.project(rel.clone()), directory);
            dirs.insert(rel);
        }
        for (name, entry) in layer.files {
            let rel = PathBuf::from(&name);
            path_name(&rel)?;
            ensure!(
                !dirs.contains(&rel) && rel.parent() != Some(Path::new("pg_tblspc")),
                "ambiguous index entry {name}"
            );
            let (len, data) = backing.get(&entry.key).context("unknown S3 object")?;
            let end = entry
                .offset
                .checked_add(entry.size)
                .context("S3 offset overflow")?;
            if !layer.tar || name == MANIFEST {
                ensure!(
                    name == entry.key && entry.offset == 0 && entry.size == *len,
                    "invalid plain object {name}"
                );
            }
            ensure!(
                entry.prefix.len() as u64 <= entry.size
                    && (matches!(&**data, Backing::Compressed(_))
                        || (end <= *len && entry.prefix.is_empty())),
                "invalid S3 bounds {name}"
            );
            ensure!(entry.mode <= 0o777, "invalid S3 mode for {name}");
            let projected = links.project(rel.clone());
            files.insert(rel, entry.size);
            archive.attrs.insert(
                projected.clone(),
                ArchiveAttr {
                    kind: FileType::RegularFile,
                    mode: entry.mode,
                    mtime: entry.mtime,
                },
            );
            archive.members.insert(
                projected,
                Member {
                    key: entry.key.into(),
                    archive: data.clone(),
                    size: entry.size,
                    offset: entry.offset,
                    prefix: entry.prefix,
                },
            );
        }
        for rel in files.keys().chain(dirs.iter()) {
            if let Some(parent) = rel.parent() {
                ensure!(dirs.contains(parent), "missing S3 parent {parent:?}");
            }
        }
        if let Some(&size) = files.get(Path::new(MAP)) {
            ensure!(
                layer.tar && map_oids(&archive.open(Path::new(MAP))?.read_all(size)?)? == spaces,
                "invalid remote tablespace_map"
            );
        } else {
            ensure!(
                !layer.tar || spaces.is_empty(),
                "missing remote tablespace_map"
            );
        }
        Ok(archive)
    }
}
