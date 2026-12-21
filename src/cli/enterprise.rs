//! Options for pg_probackup S3 mounts. Keep the remote preflight after fork.
use super::mount::{MountArgs, Selection};
use crate::binding::{enterprise::check_selection, Binding};
use anyhow::{ensure, Result};
use clap::Args;
use std::path::{Path, PathBuf};

#[derive(Clone, Debug, Default, Args, PartialEq, Eq)]
pub struct CacheArgs {
    /// pg_probackup S3 RAM budget, e.g. 256MiB (default), up to 16GiB.
    #[arg(long,hide=!cfg!(feature="s3"))]
    pub s3_cache_memory: Option<String>,
    /// Anonymous disk cache budget (default 0, maximum 1TiB).
    #[arg(long,hide=!cfg!(feature="s3"))]
    pub s3_cache_disk: Option<String>,
    /// Existing directory for a nonzero disk cache (O_TMPFILE required).
    #[arg(long,hide=!cfg!(feature="s3"))]
    pub s3_cache_dir: Option<PathBuf>,
    /// Compressed range size: 256KiB, 1MiB (default) or 4MiB.
    #[arg(long,hide=!cfg!(feature="s3"))]
    pub s3_read_window: Option<String>,
    /// Maximum speculative reads: 1, 2, 4 (default) or 8.
    #[arg(long,hide=!cfg!(feature="s3"))]
    pub s3_prefetch_depth: Option<usize>,
}
#[cfg(feature = "s3")]
fn bytes(s: &str) -> Result<u64> {
    if s == "0" {
        return Ok(0);
    }
    for (unit, scale) in [
        ("KiB", 1 << 10),
        ("MiB", 1 << 20),
        ("GiB", 1 << 30),
        ("TiB", 1u64 << 40),
    ] {
        if let Some(n) = s.strip_suffix(unit) {
            if let Some(value) = n.parse::<u64>().ok().and_then(|n| n.checked_mul(scale)) {
                return Ok(value);
            }
        }
    }
    anyhow::bail!("invalid size {s:?}; use KiB, MiB, GiB or TiB")
}
#[cfg(feature = "s3")]
impl CacheArgs {
    fn config(&self, diff: &Path, target: &Path) -> Result<crate::storage::cache::Config> {
        use crate::binding::paths::Location;
        let ram = bytes(self.s3_cache_memory.as_deref().unwrap_or("256MiB"))?;
        let disk = bytes(self.s3_cache_disk.as_deref().unwrap_or("0"))?;
        let width = bytes(self.s3_read_window.as_deref().unwrap_or("1MiB"))?;
        let depth = self.s3_prefetch_depth.unwrap_or(4);
        ensure!(
            (disk > 0) == self.s3_cache_dir.is_some(),
            "set --s3-cache-dir exactly when --s3-cache-disk is nonzero"
        );
        if let Some(path) = &self.s3_cache_dir {
            let dir = Location::resolve(path)?;
            ensure!(dir.path.is_dir(), "S3 cache directory must exist");
            dir.separate(&Location::resolve(diff)?)?;
            dir.separate(&Location::resolve(target)?)?;
        }
        crate::storage::cache::Config::new(ram, disk, width, depth, self.s3_cache_dir.clone())
    }
}

pub(super) fn selected(args: &MountArgs, previous: &Option<Binding>) -> bool {
    matches!(previous, Some(Binding::PgProbackupS3(_)))
        || args
            .pbk_store
            .as_deref()
            .is_some_and(crate::backup::pg_basebackup::is_remote)
}

pub(super) fn prepare(
    args: &MountArgs,
    previous: Option<&Binding>,
    target: &Path,
    diff: &Path,
) -> Result<Selection> {
    ensure!(
        !args.force && !args.perf_unsafe && !args.no_wal,
        "pg_probackup_s3 rejects --force, --perf-unsafe and --no-wal"
    );
    ensure!(
        args.pg_basebackup.is_empty() && args.pg_external.is_empty() && args.backup_root.is_none(),
        "cannot mix pg_probackup_s3 and pg_basebackup"
    );
    let old = match previous {
        Some(Binding::PgProbackupS3(b)) => Some(b),
        None => None,
        _ => anyhow::bail!("cannot change diff source to pg_probackup_s3"),
    };
    let store = args
        .pbk_store
        .as_deref()
        .or_else(|| old.map(|b| Path::new(&b.source.store)))
        .ok_or_else(|| anyhow::anyhow!("missing S3 store"))?;
    let instance = args
        .instance
        .as_deref()
        .or_else(|| old.map(|b| b.source.instance.as_str()))
        .ok_or_else(|| anyhow::anyhow!("instance is required"))?;
    let id = args
        .backup_id
        .as_deref()
        .or_else(|| old.map(|b| b.source.chain[0].as_str()))
        .ok_or_else(|| anyhow::anyhow!("backup_id is required"))?;
    check_selection(store, instance, id)?;
    if let Some(b) = old {
        ensure!(
            store.to_str() == Some(&b.source.store)
                && instance == b.source.instance
                && id == b.source.chain[0],
            "pg_probackup_s3 selection differs from binding"
        );
    }
    #[cfg(not(feature = "s3"))]
    {
        let _ = (target, diff);
        anyhow::bail!("pg_probackup_s3 requires a PBKFS build with the s3 feature")
    }
    #[cfg(feature = "s3")]
    {
        use crate::{binding::EnterpriseBinding, fs::overlay::enterprise::Catalog};
        let config = args.s3_cache.config(diff, target)?;
        let (source, identity) =
            Catalog::load(store, instance, id, old.map(|b| &b.source), config)?;
        let binding = match old {
            Some(b) => b.clone(),
            None => EnterpriseBinding::new(
                identity,
                target,
                std::process::id() as i32,
                std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".into()),
            ),
        };
        Ok(Selection::Enterprise(binding, Box::new(source)))
    }
}
