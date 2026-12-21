//! Immutable physical objects. No backup-format or FUSE dependencies.
use anyhow::{Context, Result};
use std::{fs::File, io, path::Path};

#[cfg(feature = "s3")]
pub(crate) mod cache;
#[cfg(feature = "s3")]
pub(crate) mod s3;

pub(crate) trait Storage: Send + Sync + std::fmt::Debug {
    fn size(&self) -> io::Result<u64>;
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            let n = match self.read_at(buf, offset) {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                result => result?,
            };
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            buf = &mut buf[n..];
            offset = offset
                .checked_add(n as u64)
                .ok_or(io::ErrorKind::InvalidInput)?;
        }
        Ok(())
    }
}
impl Storage for File {
    fn size(&self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        std::os::unix::fs::FileExt::read_at(self, buf, offset)
    }
}

// Binding validation and offline cleanup also work without the network feature.
fn unreserved(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~')
}

fn relative(path: &str) -> bool {
    !path.contains('\0') && path.split('/').all(|s| !matches!(s, "" | "." | ".."))
}

// Inspect the original spelling: Path::components normalizes repeated slashes and dots.
fn root_path(root: &Path) -> Result<&str> {
    root.to_str()
        .and_then(|s| s.strip_prefix("s3://"))
        .filter(|s| s.contains('/') && relative(s) && s.bytes().all(|b| b == b'/' || unreserved(b)))
        .context("expected s3://bucket/prefix with unreserved ASCII path segments")
}

pub fn validate_s3_root(root: &Path) -> Result<()> {
    root_path(root).map(|_| ())
}
