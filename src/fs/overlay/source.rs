//! Immutable backup namespace, lengths and page readers. Overlay owns mutable deltas.

use super::{
    BlockSource, FileMeta, MapError, Overlay, PageSource, MAX_OID_DIGITS, MAX_SEGMENT_DIGITS,
    PAGE_SIZE,
};
use crate::backup::pg_basebackup::ArchiveAttr;
use crate::Result;
use fuser::FileType;
use std::sync::{atomic::Ordering, Arc};
use std::{collections::HashSet, fs, io, path::Path};
use tracing::debug;

pub(in crate::fs) enum BackupEntry {
    Stored(fs::Metadata),
    Archive(ArchiveAttr),
    MetadataOnlyRelation,
}

/// A borrowed view keeps the existing layer and metadata caches shared.
pub(in crate::fs) struct BackupSource<'a>(&'a Overlay);

impl Overlay {
    pub(in crate::fs) fn backup_source(&self) -> BackupSource<'_> {
        BackupSource(self)
    }
}

// A metadata entry may exist without a known logical size. Keep this distinct
// from an absent relation, and use only authoritative block counts for the
// fast path that proves a delta cannot extend the relation.
pub(super) struct RelationLength {
    pub(super) blocks: Option<u64>,
    pub(super) bytes: Option<u64>,
}

impl BackupSource<'_> {
    /// pg_probackup restore skips the database map at the data root.
    pub(in crate::fs) fn hides(&self, rel: &Path) -> bool {
        self.0.native().is_none() && rel == Path::new("database_map")
    }

    pub(in crate::fs) fn lookup(&self, rel: &Path) -> io::Result<Option<BackupEntry>> {
        if let Some(source) = self.0.native() {
            if let Some(attr) = source.archive_attr(rel) {
                return Ok(Some(BackupEntry::Archive(attr)));
            }
            return source.metadata(rel).map(|m| m.map(BackupEntry::Stored));
        }
        // Old WAL segments must never be exposed through a direct lookup.
        if rel.parent() == Some(Path::new("pg_wal")) {
            let Some(layer) = self.0.inner.layers.first() else {
                return Ok(None);
            };
            return match super::probe(&layer.root.join(rel), |p| fs::symlink_metadata(p)) {
                Ok(meta) => Ok(Some(BackupEntry::Stored(meta))),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
                Err(err) => Err(err),
            };
        }
        if let Some((_, path)) = self.0.first_layer(rel)? {
            return Ok(Some(BackupEntry::Stored(super::probe(&path, |p| {
                fs::symlink_metadata(p)
            })?)));
        }
        Ok(self
            .0
            .top_layer_has_datafile(rel)
            .then_some(BackupEntry::MetadataOnlyRelation))
    }

    pub(in crate::fs) fn extend_dir(
        &self,
        rel: &Path,
        names: &mut HashSet<std::ffi::OsString>,
    ) -> io::Result<()> {
        if let Some(source) = self.0.native() {
            let directory = match self.lookup(rel)? {
                Some(BackupEntry::Stored(meta)) => meta.is_dir(),
                Some(BackupEntry::Archive(attr)) => attr.kind == FileType::Directory,
                _ => false,
            };
            if directory {
                names.extend(
                    source
                        .children(rel)?
                        .into_iter()
                        .map(std::ffi::OsString::from),
                );
            }
            return Ok(());
        }
        for (idx, layer) in self.0.inner.layers.iter().enumerate() {
            let entries = match super::probe(&layer.root.join(rel), |p| fs::read_dir(p)) {
                Ok(entries) => Some(entries),
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) if e.raw_os_error() == Some(libc::ENOTDIR) => break,
                Err(e) => return Err(e),
            };
            if let Some(entries) = entries {
                for entry in entries {
                    let name = entry?.file_name();
                    if rel.as_os_str().is_empty() && self.hides(Path::new(&name)) {
                        continue;
                    }
                    // A fork inherited from an older layer is visible only if
                    // its main relation is present in the target metadata.
                    if idx > 0 {
                        let name = name.to_string_lossy();
                        let main = name.split_once('_').map_or(name.as_ref(), |(base, _)| base);
                        if is_main_relation(main) && !self.0.top_layer_has_datafile(rel.join(main))
                        {
                            continue;
                        }
                    }
                    names.insert(name);
                }
            }
            if rel == Path::new("pg_wal") {
                break;
            }
        }
        names.extend(
            self.0
                .virtual_datafile_children(rel)
                .into_iter()
                .map(std::ffi::OsString::from),
        );
        Ok(())
    }

    pub(super) fn ordinary_len(&self, rel: &Path) -> Result<Option<u64>> {
        let overlay = self.0;
        if let Some(source) = overlay.native() {
            return Ok(source.len(rel));
        }
        let mut best = 0;
        for (idx, path) in overlay.matching_layers(rel) {
            if let Ok(meta) = fs::metadata(&path) {
                best = best.max(meta.len());
                if !overlay.inner.layers[idx].incremental {
                    return Ok(Some(best));
                }
            }
        }

        if best == 0 {
            Ok(None)
        } else {
            Ok(Some(best))
        }
    }

    pub(super) fn relation_len(&self, rel: &Path) -> Result<Option<RelationLength>> {
        let Some(meta) = self.0.top_layer_datafile_meta(rel) else {
            return Ok(None);
        };
        Ok(Some(RelationLength {
            blocks: meta.n_blocks,
            bytes: self.probackup_len(rel, meta)?,
        }))
    }

    fn probackup_len(&self, rel: &Path, meta: FileMeta) -> Result<Option<u64>> {
        let overlay = self.0;
        // The target's block count includes inherited pages and reflects truncation.
        // Building a page index here would read every relation during readdirplus.
        if let Some(blocks) = meta.n_blocks {
            let len = blocks
                .checked_mul(overlay.inner.block_size.get() as u64)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "datafile length overflow")
                })?;
            return Ok(Some(len));
        }
        // On incremental layers full_size may describe only the changed pages.
        if !overlay.inner.layers[0].incremental {
            if let Some(len) = meta.full_size {
                if len % overlay.inner.block_size.get() as u64 == 0 {
                    return Ok(Some(len));
                }
            }
        }

        let mut best = 0;
        let matches = overlay.matching_layers(rel);
        if matches.is_empty() {
            return Ok(None);
        }

        for (idx, path) in matches {
            let layer = &overlay.inner.layers[idx];

            // For per-page stored files (all pg_probackup main-fork datafiles),
            // inspect BackupPageHeader stream to find highest block.
            let stream_len = match overlay.pg_block_index(rel, &path) {
                Err(err) if err.is::<MapError>() => return Err(err),
                Ok(index) => index
                    .last_block()
                    .map(|block| overlay.block_offset(block as u64 + 1)),
                _ => None,
            };

            // Use pg_probackup metadata (n_blocks/full_size) when available to
            // avoid truncating to the limited set of changed pages present in
            // an incremental page stream.
            let meta_len = overlay
                .file_meta_len(layer, rel)
                .map(|len| overlay.block_offset(len));

            let logical = match (stream_len, meta_len) {
                (Some(s), Some(m)) => Some(s.max(m)),
                (Some(s), None) => Some(s),
                (None, Some(m)) => Some(m),
                (None, None) => fs::metadata(&path).ok().map(|m| m.len()),
            };

            debug!(
                path = %rel.display(),
                layer = idx,
                stream_len = stream_len.unwrap_or(0),
                meta_len = meta_len.unwrap_or(0),
                logical = logical.unwrap_or(0),
                incremental = layer.incremental,
                "logical_len_layer"
            );

            if let Some(len) = logical {
                if let (Some(m), Some(s)) = (meta_len, stream_len) {
                    if m > s {
                        debug!(
                            path = %rel.display(),
                            layer = idx,
                            meta_blocks = m / overlay.inner.block_size.get() as u64,
                            stream_blocks = s / overlay.inner.block_size.get() as u64,
                            "datafile_logical_len_from_metadata"
                        );
                    }
                }

                best = best.max(len);
                // If we hit a full (non-incremental) layer, that's the base;
                // later incrementals cannot extend logical length beyond it.
                if !layer.incremental {
                    break;
                }
            }
        }

        if best == 0 {
            debug!(path = %rel.display(), best, "logical_len_result_none");
            Ok(None)
        } else {
            debug!(path = %rel.display(), best, "logical_len_result");
            Ok(Some(best))
        }
    }

    pub(super) fn page(&self, rel: &Path, block_idx: u64) -> Result<[u8; PAGE_SIZE]> {
        let overlay = self.0;
        if let Some(native) = overlay.native() {
            let offset = overlay.block_offset(block_idx);
            let len = native.len(rel).unwrap_or(0);
            if offset >= len {
                return Ok([0; PAGE_SIZE]);
            }
            let page = native
                .read_range(rel, offset, PAGE_SIZE)?
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
            // Only bytes beyond the known logical EOF are zero padding.
            anyhow::ensure!(
                page.len() as u64 == (len - offset).min(PAGE_SIZE as u64),
                "short native page {rel:?} at {offset}"
            );
            return Ok(overlay.pad_block(&page));
        }
        for source in self.page_sources(rel)?.iter() {
            let layer = &overlay.inner.layers[source.layer];
            let path = &source.path;
            if source.has_pagemap {
                let map = fs::read(path.with_extension("pagemap"))?;
                if map
                    .get((block_idx / 8) as usize)
                    .is_none_or(|byte| byte & (1 << (block_idx % 8)) == 0)
                {
                    continue;
                }
            }
            let data = if layer.incremental {
                overlay.read_pg_data_block(rel, path, layer.compression, block_idx)?
            } else {
                overlay.read_full_block(rel, path, layer.compression, block_idx)?
            };
            if let Some(data) = data {
                return Ok(overlay.pad_block(&data));
            }
        }

        if overlay.is_pg_datafile(rel) {
            return Ok([0u8; PAGE_SIZE]);
        }

        Err(io::Error::from(io::ErrorKind::NotFound).into())
    }

    pub(super) fn read_block(&self, rel: &Path, block_idx: u64) -> Result<Vec<u8>> {
        let overlay = self.0;
        if overlay.native().is_some() {
            return Ok(self.page(rel, block_idx)?.to_vec());
        }
        // Cache lookup for known sources.
        let mut source: Option<BlockSource> = None;
        if let Ok(mut cache) = overlay.inner.cache.lock() {
            if let Some(entry) = cache.get_mut(rel) {
                if let Some(src) = entry.sources.get(&block_idx).copied() {
                    overlay
                        .inner
                        .metrics
                        .cache_hits
                        .fetch_add(1, Ordering::Relaxed);
                    source = Some(src);
                } else {
                    overlay
                        .inner
                        .metrics
                        .cache_misses
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        if source.is_none() {
            source = overlay.locate_block_source(rel, block_idx)?;
        }

        let mut source = match source {
            Some(s) => s,
            None => {
                if overlay.is_pg_datafile(rel) {
                    return Ok(vec![0u8; overlay.inner.block_size.get()]);
                }
                return Err(io::Error::from(io::ErrorKind::NotFound).into());
            }
        };

        loop {
            match overlay.read_block_from_source(rel, block_idx, source) {
                Ok(data) => {
                    if let Ok(mut cache) = overlay.inner.cache.lock() {
                        cache
                            .entry(rel.to_path_buf())
                            .or_default()
                            .sources
                            .insert(block_idx, source);
                    }
                    return Ok(data);
                }
                Err(err) if overlay.should_retry_missing_block(rel, source, &err) => {
                    debug!(
                        path = %rel.display(),
                        block = block_idx,
                        source = ?source,
                        error = ?err,
                        "block_read_missing_retry"
                    );
                    if let Some(next_source) =
                        overlay.fallback_block_source(rel, block_idx, source)?
                    {
                        if let Ok(mut cache) = overlay.inner.cache.lock() {
                            if let Some(entry) = cache.get_mut(rel) {
                                entry.sources.remove(&block_idx);
                            }
                        }
                        source = next_source;
                        continue;
                    }
                    return Err(err);
                }
                Err(err) => {
                    debug!(
                        path = %rel.display(),
                        block = block_idx,
                        source = ?source,
                        error = ?err,
                        "block_read_error"
                    );
                    return Err(err);
                }
            }
        }
    }

    // Do not hold the shared cache mutex during filesystem probes. Only
    // publish a complete list: an NFS error must not hide a newer layer.
    pub(super) fn page_sources(&self, rel: &Path) -> Result<Arc<[PageSource]>> {
        if let Some(sources) = self
            .0
            .inner
            .cache
            .lock()
            .unwrap()
            .get(rel)
            .and_then(|entry| entry.page_sources.clone())
        {
            return Ok(sources);
        }
        let mut sources = Vec::new();
        for (idx, layer) in self.0.inner.layers.iter().enumerate() {
            let path = layer.root.join(rel);
            if path.try_exists()? {
                let has_pagemap =
                    layer.incremental && path.with_extension("pagemap").try_exists()?;
                sources.push(PageSource {
                    layer: idx,
                    path,
                    has_pagemap,
                });
            }
        }
        let sources: Arc<[PageSource]> = sources.into();
        if !sources.is_empty() {
            self.0
                .inner
                .cache
                .lock()
                .unwrap()
                .entry(rel.to_path_buf())
                .or_default()
                .page_sources = Some(sources.clone());
        }
        Ok(sources)
    }

    pub(super) fn read_range(
        &self,
        rel: &Path,
        offset: u64,
        end: u64,
        layers: &[PageSource],
    ) -> Result<Option<Vec<u8>>> {
        self.0.read_mapped_range(rel, offset, end, layers)
    }
}

fn is_main_relation(name: &str) -> bool {
    fn number(s: &str, digits: usize) -> bool {
        !s.is_empty()
            && s.len() <= digits
            && !s.starts_with('0')
            && s.bytes().all(|c| c.is_ascii_digit())
    }
    match name.split_once('.') {
        Some((oid, seg)) => number(oid, MAX_OID_DIGITS) && number(seg, MAX_SEGMENT_DIGITS),
        None => number(name, MAX_OID_DIGITS),
    }
}
