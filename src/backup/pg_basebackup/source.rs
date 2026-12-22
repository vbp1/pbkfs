//! Read-only logical PGDATA of the last backup, before applying the diff.

#[path = "incremental.rs"]
mod incremental;

use std::collections::HashMap;
use std::fs;
use std::io;
#[cfg(test)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};

use super::{ArchiveAttr, Chain, LABEL};
#[cfg(feature = "s3")]
pub(super) use incremental::is_map;
use incremental::{container, logical_path, Relation};

enum Entry {
    Plain(u64),
    Label(Vec<u8>),
    Incremental(Relation),
}

impl Entry {
    fn len(&self) -> u64 {
        match self {
            Self::Plain(size) => *size,
            Self::Label(data) => data.len() as u64,
            Self::Incremental(relation) => relation.len(),
        }
    }
}

pub struct Source {
    chain: Chain,
    files: HashMap<PathBuf, Entry>,
    directories: HashMap<PathBuf, Vec<String>>,
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Source")
            .field("chain", &self.chain)
            .field("files", &self.files.len())
            .field("directories", &self.directories.len())
            .finish()
    }
}

#[cfg(feature = "s3")]
fn load_plain_maps(archive: &super::Archive, entries: &mut HashMap<PathBuf, Entry>) -> Result<()> {
    use crate::storage::s3::CONNECTIONS;
    use parking_lot::Mutex;
    use std::thread;

    // Distinct relations in a layer are independent. Finish (or fail) this
    // entire layer before inheriting any of its maps in the next one.
    let jobs = Mutex::new(entries.iter_mut().filter_map(|(rel, entry)| match entry {
        Entry::Incremental(relation) => Some((rel, relation)),
        _ => None,
    }));
    let error = Mutex::new(None);
    thread::scope(|scope| -> Result<()> {
        for _ in 0..CONNECTIONS {
            thread::Builder::new().spawn_scoped(scope, || loop {
                if error.lock().is_some() {
                    break;
                }
                let Some((rel, relation)) = jobs.lock().next() else {
                    break;
                };
                let path = container(rel);
                let load = archive
                    .open(&path)
                    .map_err(anyhow::Error::from)
                    .and_then(|input| relation.append_plain_map(input));
                if let Err(e) =
                    load.with_context(|| format!("invalid incremental {}", path.display()))
                {
                    error.lock().get_or_insert(e);
                    break;
                }
            })?;
        }
        Ok(())
    })?;
    error.into_inner().map_or(Ok(()), Err)
}

impl Source {
    pub fn new(mut chain: Chain) -> Result<Self> {
        // Validate even superseded incremental files. Moving each ancestry
        // forward requires an immediate parent and drops deleted names and
        // obsolete maps as soon as the next layer has been processed.
        let mut files = HashMap::new();
        let mut directories = HashMap::new();
        for (i, layer) in std::mem::take(&mut chain.inventories)
            .into_iter()
            .enumerate()
        {
            let root = &chain.roots[i];
            #[cfg(feature = "s3")]
            let plain = chain.archives[i].as_ref().filter(|a| a.plain_maps());
            #[cfg(feature = "s3")]
            let defer_maps = plain.is_some();
            #[cfg(not(feature = "s3"))]
            let defer_maps = false;
            let mut next = HashMap::with_capacity(layer.files.len());
            for (physical, size) in layer.files {
                let (rel, entry) = if let Some(rel) = logical_path(&physical, size, layer.geometry)?
                {
                    let mut relation = match files.remove(&rel) {
                        Some(Entry::Plain(len)) => Relation::from_plain(len, layer.geometry),
                        Some(Entry::Incremental(parent)) => parent,
                        _ => bail!(
                            "missing full-file ancestry for {}",
                            root.join(physical).display()
                        ),
                    };
                    if !defer_maps {
                        relation.append(&physical, chain.open(i, &physical)?, size)?;
                    }
                    (rel, Entry::Incremental(relation))
                } else if physical == Path::new(LABEL) {
                    // pg_combinebackup's write_backup_label preserves all other bytes.
                    let mut label = Vec::with_capacity(layer.label.len());
                    for line in layer.label.split_inclusive(|b| *b == b'\n') {
                        if !line.starts_with(b"INCREMENTAL FROM LSN: ")
                            && !line.starts_with(b"INCREMENTAL FROM TLI: ")
                        {
                            label.extend_from_slice(line);
                        }
                    }
                    (physical, Entry::Label(label))
                } else {
                    (physical, Entry::Plain(size))
                };
                ensure!(
                    !layer.dirs.contains(&rel) && !next.contains_key(&rel),
                    "ambiguous logical path {}",
                    root.join(&rel).display()
                );
                next.insert(rel, entry);
            }
            #[cfg(feature = "s3")]
            if let Some(archive) = plain {
                load_plain_maps(archive, &mut next)?;
            }
            files = next;
            if i + 1 == chain.roots.len() {
                for dir in &layer.dirs {
                    directories.insert(dir.clone(), Vec::new());
                }
                for rel in layer
                    .dirs
                    .iter()
                    .chain(files.keys())
                    .chain(chain.paths[i].names())
                {
                    if let Some(parent) = rel.parent() {
                        let name = rel
                            .file_name()
                            .and_then(|n| n.to_str())
                            .context("invalid child name")?;
                        directories
                            .get_mut(parent)
                            .with_context(|| format!("missing directory {parent:?}"))?
                            .push(name.to_owned());
                    }
                }
                for children in directories.values_mut() {
                    children.sort_unstable();
                }
            }
        }
        Ok(Self {
            chain,
            files,
            directories,
        })
    }

    #[cfg(feature = "s3")]
    pub(crate) fn seek_indexes(&self) -> Vec<std::sync::Arc<super::seek::Index>> {
        self.chain
            .archives
            .iter()
            .flatten()
            .flat_map(|a| &a.prefixes)
            .filter_map(|p| p.index.clone())
            .collect()
    }

    #[cfg(feature = "s3")]
    pub(crate) fn enable_prefixes(&self, diff: &Path, limit: u64, bound: bool) -> Result<()> {
        let streams = self
            .chain
            .archives
            .iter()
            .flatten()
            .flat_map(|a| a.prefixes.iter().map(|p| p.as_ref()))
            .collect();
        super::archive::Prefix::enable(streams, diff, limit, bound)
    }

    #[cfg(feature = "s3")]
    pub(crate) fn cache_paths(&self, diff: &Path) -> Vec<PathBuf> {
        self.chain
            .archives
            .iter()
            .flatten()
            .flat_map(|archive| archive.cache_paths(diff))
            .collect()
    }

    #[cfg(feature = "s3")]
    pub(crate) fn publish_caches(&mut self, diff: &Path) -> Result<()> {
        for archive in self.chain.archives.iter_mut().flatten() {
            archive.publish_headers(diff)?;
        }
        Ok(())
    }

    pub fn chain(&self) -> &Chain {
        &self.chain
    }

    fn backing(&self, rel: &Path) -> PathBuf {
        self.chain.backing(self.chain.roots.len() - 1, rel)
    }

    pub(crate) fn chain_link_below(&self, rel: &Path) -> bool {
        self.chain
            .paths
            .last()
            .is_some_and(|paths| paths.names().any(|name| name.starts_with(rel)))
    }

    pub fn read_link(&self, rel: &Path) -> Option<&Path> {
        self.chain.paths.last()?.target(rel)
    }

    pub(crate) fn archive_attr(&self, rel: &Path) -> Option<ArchiveAttr> {
        let archive = self.chain.archives.last()?.as_ref()?;
        if self.directories.contains_key(rel) || self.read_link(rel).is_some() {
            return archive.attr(rel);
        }
        match self.files.get(rel)? {
            Entry::Incremental(_) => archive.attr(&container(rel)),
            _ => archive.attr(rel),
        }
    }

    /// Physical attributes of a known entry. The empty relative path is the
    /// root. A carrier disappearing after indexing is an I/O error, not None.
    pub fn metadata(&self, rel: &Path) -> io::Result<Option<fs::Metadata>> {
        if self.chain.archives.last().is_some_and(Option::is_some) {
            return Ok(None);
        }
        if self.read_link(rel).is_some() {
            let meta = fs::symlink_metadata(self.backing(rel))?;
            if !meta.is_symlink() {
                return Err(io::Error::from_raw_os_error(libc::EIO));
            }
            return Ok(Some(meta));
        }
        let (path, directory) = match self.files.get_key_value(rel) {
            Some((name, Entry::Incremental(_))) => (self.backing(&container(name)), false),
            Some((name, _)) => (self.backing(name), false),
            None if self.directories.contains_key(rel) => (self.backing(rel), true),
            None => return Ok(None),
        };
        let meta = fs::symlink_metadata(path)?;
        if (directory && !meta.is_dir()) || (!directory && !meta.is_file()) {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        Ok(Some(meta))
    }

    /// Logical file length. Directories and missing paths have no file length.
    pub fn len(&self, rel: &Path) -> Option<u64> {
        self.files.get(rel).map(Entry::len)
    }

    pub fn children(&self, rel: &Path) -> io::Result<Vec<String>> {
        match self.directories.get(rel) {
            Some(names) => {
                self.metadata(rel)?;
                Ok(names.clone())
            }
            None if self.files.contains_key(rel) => {
                Err(io::Error::from_raw_os_error(libc::ENOTDIR))
            }
            None => Err(io::Error::from_raw_os_error(libc::ENOENT)),
        }
    }

    /// Only directly readable, untransformed regular files have a plain path.
    pub fn plain_path(&self, rel: &Path) -> Option<PathBuf> {
        if self.chain.archives.last()?.is_some() {
            return None;
        }
        match self.files.get_key_value(rel) {
            Some((name, Entry::Plain(_))) => Some(self.backing(name)),
            _ => None,
        }
    }

    pub fn read_range(&self, rel: &Path, offset: u64, size: usize) -> Result<Option<Vec<u8>>> {
        let Some((name, entry)) = self.files.get_key_value(rel) else {
            if self.directories.contains_key(rel) {
                return Err(io::Error::from_raw_os_error(libc::EISDIR).into());
            }
            return Ok(None);
        };
        let count = entry.len().saturating_sub(offset).min(size as u64) as usize;
        if count == 0 {
            return Ok(Some(Vec::new()));
        }
        let mut data = Vec::new();
        data.try_reserve_exact(count)?;
        data.resize(count, 0);
        match entry {
            Entry::Plain(_) => {
                self.chain
                    .open(self.chain.roots.len() - 1, name)
                    .and_then(|file| file.read_exact_at(&mut data, offset))
                    .with_context(|| {
                        format!("read {} at {offset} ({count} bytes)", name.display())
                    })?;
            }
            Entry::Label(label) => {
                let start = offset as usize;
                data.copy_from_slice(&label[start..start + count]);
            }
            Entry::Incremental(relation) => relation.read(&self.chain, name, offset, &mut data)?,
        }
        Ok(Some(data))
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/pg_basebackup_source_tests.rs"]
mod tests;
