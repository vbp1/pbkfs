//! Immutable Enterprise catalog. Only the target's namespace is visible.
mod control;
mod pages;
#[cfg(test)]
#[path = "../../../tests/unit/enterprise_catalog_tests.rs"]
mod tests;
use self::{
    control::{Control, Geometry},
    pages::Stream,
};
use super::{header_map::HeaderMap, BackupContentEntry, Overlay, PAGE_SIZE};
use crate::{
    backup::{logical::Logical, pg_basebackup::ArchiveAttr},
    binding::{enterprise::check_selection, EnterpriseIdentity},
    fs::crc32c,
    storage::{
        cache::{Cache, Config},
        s3::{Category, Clients, Object},
        Storage,
    },
};
use anyhow::{ensure, Context, Result};
use fuser::FileType;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    io,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug)]
enum Body {
    Directory,
    Empty,
    Inherited,
    Plain(Arc<Object>),
    Pages(Box<Stream>),
}
#[derive(Debug)]
struct File {
    mode: u32,
    len: u64,
    data: bool,
    body: Body,
}
type Layer = HashMap<PathBuf, File>;
#[derive(Debug)]
pub(crate) struct Catalog {
    layers: Vec<Layer>,
    children: HashMap<PathBuf, Vec<String>>,
    cache: Cache,
    clients: Clients,
}
#[derive(serde::Deserialize)]
struct Entry {
    #[serde(flatten)]
    fields: BackupContentEntry,
    kind: String,
    size: String,
    mode: String,
    is_cfs: String,
}
fn small(obj: &Object, max: u64) -> Result<Vec<u8>> {
    let n = obj.size()?;
    ensure!(n > 0 && n <= max, "invalid size for {obj:?}");
    obj.range(0, n as usize)
}
fn path_ok(s: &str) -> bool {
    !s.contains('\0') && s.split('/').all(|p| !matches!(p, "" | "." | ".."))
}
fn parse_layer(
    list: &[u8],
    objects: &mut BTreeMap<String, Object>,
    full: bool,
    next: &mut usize,
) -> Result<Layer> {
    let map = objects.remove("page_header_map").map(Arc::new);
    let mut layer = Layer::new();
    layer.insert(
        PathBuf::new(),
        File {
            mode: 0o700,
            len: 0,
            data: false,
            body: Body::Directory,
        },
    );
    for line in std::str::from_utf8(list)?.lines() {
        let Entry {
            fields: f,
            kind,
            size,
            mode,
            is_cfs,
        } = serde_json::from_str(line)?;
        let name = &f.path;
        ensure!(
            path_ok(name)
                && !matches!(name.as_str(), "tablespace_map" | "backup_manifest")
                && !name.starts_with("pg_tblspc/"),
            "unsupported path {name:?}"
        );
        ensure!(
            is_cfs == "0" && f.external_dir_num.as_deref() == Some("0"),
            "CFS and external directories unsupported"
        );
        let data = match f.is_datafile.as_deref() {
            Some("1") => true,
            Some("0") => false,
            _ => anyhow::bail!("invalid is_datafile"),
        };
        let size = size.parse::<i64>()?;
        let mode = mode.parse::<u32>()?;
        ensure!(
            mode <= 0o777 && size >= -1 && (!full || size >= 0),
            "invalid size or mode: {name}"
        );
        let algo = f.compress_alg.as_deref().context("missing compression")?;
        ensure!(
            algo == "none" || (data && algo == "lz4"),
            "unsupported compression in {name}"
        );
        let header =
            HeaderMap::parse(&f).map_err(|key| anyhow::anyhow!("invalid {key} in {name}"))?;
        ensure!(
            header.is_some() == (data && size > 0),
            "unexpected or missing page map for {name}"
        );
        let length = if data {
            let blocks = match (&f.n_blocks, size) {
                (None, 0) => 0,
                (Some(s), _) => s.parse::<u64>()?,
                _ => anyhow::bail!("missing block count: {name}"),
            };
            ensure!(
                blocks <= 131072 && (blocks == 0) == (size == 0),
                "invalid relation length: {name}"
            );
            blocks * PAGE_SIZE as u64
        } else if size == -1 {
            f.full_size
                .as_deref()
                .context("missing inherited size")?
                .parse()?
        } else {
            size as u64
        };
        let body = match (kind.as_str(), size) {
            ("dir", 0) if !data => Body::Directory,
            ("reg", 0) => Body::Empty,
            ("reg", -1) => Body::Inherited,
            ("reg", n) if n > 0 => {
                let mut object = objects
                    .remove(&format!("database/{name}"))
                    .with_context(|| format!("missing object: {name}"))?;
                object.category = if name.starts_with("pg_wal/") {
                    Category::Wal
                } else {
                    Category::Data
                };
                let object = Arc::new(object);
                ensure!(object.size()? == n as u64, "wrong length: {name}");
                if let Some(header) = header {
                    *next += 1;
                    Body::Pages(Box::new(Stream {
                        key: *next,
                        object,
                        header,
                        map: map.clone().context("missing page_header_map")?,
                        lz4: algo == "lz4",
                        index: Default::default(),
                    }))
                } else {
                    Body::Plain(object)
                }
            }
            _ => anyhow::bail!("unsupported file: {name}"),
        };
        ensure!(
            layer
                .insert(
                    name.into(),
                    File {
                        mode,
                        len: length,
                        data,
                        body
                    }
                )
                .is_none(),
            "duplicate path {name}"
        );
    }
    ensure!(objects.is_empty(), "unrecognized objects in backup");
    Ok(layer)
}
fn plain<'a>(layer: &'a Layer, name: &str) -> Result<&'a Object> {
    match layer.get(Path::new(name)).map(|f| &f.body) {
        Some(Body::Plain(o)) => Ok(o),
        _ => anyhow::bail!("missing plain {name}"),
    }
}
fn hash_inventory(
    hash: &mut Sha256,
    root: &str,
    inventory: &crate::storage::s3::Inventory,
) -> Result<()> {
    for (path, obj) in &inventory.objects {
        hash.update(serde_json::to_vec(&(
            &inventory.endpoint,
            root,
            path,
            obj.size()?,
            obj.etag(),
        ))?);
    }
    Ok(())
}
impl Catalog {
    pub(crate) fn load(
        store: &Path,
        instance: &str,
        id: &str,
        old: Option<&EnterpriseIdentity>,
        config: Config,
    ) -> Result<(Self, EnterpriseIdentity)> {
        let mut clients = Clients::with_one_retry();
        let mut chain = Vec::new();
        let mut layers = Vec::new();
        let mut hash = Sha256::new();
        let mut next = 0;
        let mut selected = None;
        let mut geometry = None;
        let mut parent = Some(id.to_owned());
        let mut newer_start = u64::MAX;
        while let Some(id) = parent.take() {
            check_selection(store, instance, &id)?;
            ensure!(
                !chain.contains(&id) && chain.len() < 1024,
                "cyclic or excessive chain at {id}"
            );
            if let Some(old) = old {
                ensure!(
                    old.chain.get(chain.len()) == Some(&id),
                    "changed parent in S3 chain"
                );
            }
            let prefix = store.join("backups").join(instance).join(&id);
            let mut inv = clients
                .inventory(&prefix)
                .with_context(|| format!("listing backup {id}"))?;
            hash_inventory(&mut hash, &id, &inv)?;
            let ctl = Control::parse(&small(
                &inv.objects
                    .remove("backup.control")
                    .context("missing backup.control")?,
                1 << 20,
            )?)
            .with_context(|| format!("backup.control {id}"))?;
            let list = small(
                &inv.objects
                    .remove("backup_content.control")
                    .context("missing backup_content.control")?,
                256 << 20,
            )?;
            ensure!(
                crc32c(&list) == ctl.crc,
                "backup_content.control CRC32C mismatch: {id}"
            );
            let layer = parse_layer(&list, &mut inv.objects, ctl.parent.is_none(), &mut next)
                .with_context(|| format!("backup {id}"))?;
            let geo = Geometry::parse(&small(plain(&layer, "global/pg_control")?, 16384)?, &ctl)?;
            ensure!(
                *geometry.get_or_insert(geo) == geo && ctl.stop <= newer_start,
                "incompatible cluster or LSN sequence"
            );
            newer_start = ctl.start;
            parent = ctl.parent.clone();
            let timeline = ctl.timeline;
            let target = selected.get_or_insert(ctl);
            if let Some(child) = layers.last() {
                validate_inheritance(child, &layer)?;
            }
            if !layers.is_empty() {
                ensure!(target.timeline == timeline, "timeline change");
            }
            chain.push(id);
            layers.push(layer);
        }
        let target = selected.context("empty chain")?;
        let geo = geometry.context("missing pg_control")?;
        let top = &mut layers[0];
        let label = small(plain(top, "backup_label")?, 65536)?;
        let segments = target.segments(geo.segment)?;
        ensure!(
            std::str::from_utf8(&label)?
                .lines()
                .next()
                .is_some_and(|s| s.ends_with(&format!("(file {})", segments[0].0))),
            "backup_label disagrees with selected WAL"
        );
        if !target.stream {
            let names: std::collections::HashSet<_> =
                segments.iter().map(|(s, _)| s.as_str()).collect();
            let mut inv = clients
                .inventory_matching(&store.join("wal").join(instance), |name| {
                    names.contains(name)
                })?;
            hash_inventory(&mut hash, "wal", &inv)?;
            for (name, _) in &segments {
                let mut obj = inv
                    .objects
                    .remove(name)
                    .with_context(|| format!("missing uncompressed archive WAL {name}"))?;
                obj.category = Category::Wal;
                ensure!(
                    top.insert(
                        Path::new("pg_wal").join(name),
                        File {
                            mode: 0o600,
                            len: geo.segment,
                            data: false,
                            body: Body::Plain(Arc::new(obj))
                        }
                    )
                    .is_none(),
                    "duplicate WAL {name}"
                );
            }
        }
        for (name, addr) in segments {
            let obj = plain(top, &format!("pg_wal/{name}"))?;
            ensure!(obj.size()? == geo.segment, "invalid WAL length: {name}");
            geo.check_wal(&obj.range(0, 40)?, target.timeline, addr)
                .with_context(|| format!("WAL {name}"))?;
        }
        top.remove(Path::new("database_map"));
        let mut children: HashMap<PathBuf, Vec<String>> = HashMap::new();
        for path in top.keys() {
            if let Some(parent) = path.parent() {
                ensure!(
                    matches!(top.get(parent).map(|f| &f.body), Some(Body::Directory)),
                    "missing directory {}",
                    parent.display()
                );
                children
                    .entry(parent.to_owned())
                    .or_default()
                    .push(path.file_name().unwrap().to_string_lossy().into_owned());
            }
        }
        let identity = EnterpriseIdentity::new(
            store.to_str().context("invalid store")?.into(),
            instance.into(),
            chain,
            format!("{:x}", hash.finalize()),
        );
        ensure!(
            old.is_none_or(|s| *s == identity),
            "pg_probackup_s3 identity changed"
        );
        let catalog = Self {
            layers,
            children,
            cache: Cache::new(config)?,
            clients,
        };
        ensure!(
            catalog
                .read_range(Path::new("PG_VERSION"), 0, 16)?
                .as_deref()
                == Some(b"16\n"),
            "incompatible PG_VERSION"
        );
        Ok((catalog, identity))
    }
}
fn validate_inheritance(child: &Layer, parent: &Layer) -> Result<()> {
    for (path, file) in child {
        if matches!(file.body, Body::Inherited) {
            let base = parent
                .get(path)
                .with_context(|| format!("missing inherited file {}", path.display()))?;
            ensure!(
                base.data == file.data
                    && !matches!(base.body, Body::Directory)
                    && (base.len == file.len || file.data && base.len > file.len),
                "invalid inheritance: {}",
                path.display()
            );
        }
    }
    Ok(())
}
impl Logical for Catalog {
    fn len(&self, path: &Path) -> Option<u64> {
        self.layers[0]
            .get(path)
            .filter(|f| !matches!(f.body, Body::Directory))
            .map(|f| f.len)
    }
    fn children(&self, path: &Path) -> io::Result<Vec<String>> {
        Ok(self.children.get(path).cloned().unwrap_or_default())
    }
    fn archive_attr(&self, path: &Path) -> Option<ArchiveAttr> {
        let file = self.layers[0].get(path)?;
        Some(ArchiveAttr {
            kind: if matches!(file.body, Body::Directory) {
                FileType::Directory
            } else {
                FileType::RegularFile
            },
            mode: file.mode,
            mtime: 0,
        })
    }
    fn read_range(&self, path: &Path, offset: u64, size: usize) -> Result<Option<Vec<u8>>> {
        let Some(file) = self.layers[0].get(path) else {
            return Ok(None);
        };
        if matches!(file.body, Body::Directory) {
            return Err(io::Error::from_raw_os_error(libc::EISDIR).into());
        }
        let count = file.len.saturating_sub(offset).min(size as u64) as usize;
        if count == 0 {
            return Ok(Some(vec![]));
        }
        if file.data {
            return self
                .pages(path, offset, count)
                .map(Some)
                .with_context(|| format!("relation {}", path.display()));
        }
        for layer in &self.layers {
            match &layer.get(path).context("missing inherited file")?.body {
                Body::Inherited => continue,
                Body::Plain(obj) => {
                    return obj
                        .range(offset, count)
                        .map(Some)
                        .with_context(|| format!("{obj:?}"))
                }
                _ => anyhow::bail!("invalid inherited file"),
            }
        }
        anyhow::bail!("unresolved inheritance")
    }
    fn storage_stats(&self) -> Option<serde_json::Value> {
        Some(serde_json::json!({"transport":self.clients.stats(),"cache":self.cache.stats()}))
    }
    fn reset_storage_stats(&self) {
        self.clients.reset();
        self.cache.reset();
    }
}
impl Overlay {
    pub(crate) fn new_enterprise(
        root: PathBuf,
        diff: &Path,
        catalog: Box<Catalog>,
    ) -> Result<Self> {
        Self::with_source(root, diff.to_owned(), vec![], PAGE_SIZE, Some(catalog))
    }
}
