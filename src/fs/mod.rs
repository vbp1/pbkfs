//! Filesystem module scaffolding for pbkfs.
//!
//! Provides a lightweight mount-session handle plus the FUSE adapter and
//! copy-on-write overlay support.

use std::path::{Path, PathBuf};

use crate::{Error, Result};

pub mod delta;
pub mod fuse;
pub mod overlay;
pub mod pending;

// PostgreSQL uses Castagnoli CRC32C, not the IEEE CRC of gzip.
fn crc32c(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = i as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ if crc & 1 != 0 { 0x82f63b78 } else { 0 };
                bit += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };
    !data.iter().fold(!0u32, |crc, &b| {
        (crc >> 8) ^ TABLE[((crc as u8) ^ b) as usize]
    })
}

/// Validate that `path` is an existing, empty directory — the preconditions for
/// mounting a backup onto it.
pub fn validate_empty(path: &Path) -> Result<()> {
    if !path.exists() || !path.is_dir() {
        return Err(Error::InvalidTargetDir(path.display().to_string()).into());
    }

    if std::fs::read_dir(path)
        .map_err(Error::from)?
        .next()
        .is_some()
    {
        return Err(Error::TargetNotEmpty(path.display().to_string()).into());
    }

    Ok(())
}

#[derive(Debug, Clone)]
pub struct MountSession {
    pub mount_id: uuid::Uuid,
    pub pbk_target_path: PathBuf,
}

impl MountSession {
    pub fn new(target: impl AsRef<Path>) -> Self {
        Self {
            mount_id: uuid::Uuid::new_v4(),
            pbk_target_path: target.as_ref().to_path_buf(),
        }
    }
}
