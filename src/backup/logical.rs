//! Immutable PGDATA view after resolving a backup format's layer rules.
use super::pg_basebackup::{ArchiveAttr, Source};
use crate::Result;
use std::{
    fs, io,
    path::{Path, PathBuf},
};

pub(crate) trait Logical: std::fmt::Debug + Send + Sync {
    fn len(&self, rel: &Path) -> Option<u64>;
    fn children(&self, rel: &Path) -> io::Result<Vec<String>>;
    fn archive_attr(&self, rel: &Path) -> Option<ArchiveAttr>;
    fn read_range(&self, rel: &Path, offset: u64, size: usize) -> Result<Option<Vec<u8>>>;
    fn chain_link_below(&self, _: &Path) -> bool {
        false
    }
    fn read_link(&self, _: &Path) -> Option<&Path> {
        None
    }
    fn plain_path(&self, _: &Path) -> Option<PathBuf> {
        None
    }
    fn metadata(&self, _: &Path) -> io::Result<Option<fs::Metadata>> {
        Ok(None)
    }
    fn storage_stats(&self) -> Option<serde_json::Value> {
        None
    }
    fn reset_storage_stats(&self) {}
}
impl Logical for Source {
    fn len(&self, rel: &Path) -> Option<u64> {
        self.len(rel)
    }
    fn children(&self, rel: &Path) -> io::Result<Vec<String>> {
        self.children(rel)
    }
    fn archive_attr(&self, rel: &Path) -> Option<ArchiveAttr> {
        self.archive_attr(rel)
    }
    fn read_range(&self, rel: &Path, offset: u64, size: usize) -> Result<Option<Vec<u8>>> {
        self.read_range(rel, offset, size)
    }
    fn chain_link_below(&self, rel: &Path) -> bool {
        self.chain_link_below(rel)
    }
    fn read_link(&self, rel: &Path) -> Option<&Path> {
        self.read_link(rel)
    }
    fn plain_path(&self, rel: &Path) -> Option<PathBuf> {
        self.plain_path(rel)
    }
    fn metadata(&self, rel: &Path) -> io::Result<Option<fs::Metadata>> {
        self.metadata(rel)
    }
}
