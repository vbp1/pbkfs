//! Implementation of `pbkfs mount` subcommand.

use std::{
    fs,
    io::Read,
    os::unix::io::{AsRawFd, FromRawFd},
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicBool, AtomicI32, Ordering},
    sync::mpsc,
    time::Duration,
};

use anyhow::{ensure, Context};
use clap::{Args, ValueEnum};
use serde_json;
use tracing::{debug, info, instrument, warn};

use crate::{
    backup::{
        chain::{BackupChain, ChainIntegrity},
        metadata::BackupStore,
        pg_basebackup::{Chain, Source},
        BackupType,
    },
    binding::{paths_match, Binding, BindingRecord, DiffDir, NativeBinding},
    cli::{daemon::HandshakeWriter, paths, pid},
    env_lock,
    fs::{
        fuse,
        overlay::{Layer as OverlayLayer, Overlay},
        validate_empty, MountSession,
    },
    Error, Result,
};
use ctrlc;

const DEFAULT_LOG_FILE_REL: &str = ".pbkfs/pbkfs.log";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountMode {
    Console,
    Background,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WaitMode {
    /// Foreground mode; waiting is implicit and `--wait/--timeout` are ignored.
    Foreground,
    /// Background mode; wait only for phase-1 "worker started".
    StartOnly,
    /// Background mode; wait for mount completion.
    Wait,
    /// Background mode; wait for completion up to the timeout.
    Timeout(Duration),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum LogSink {
    #[default]
    File,
    Journald,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum LogFormatArg {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonDefaults {
    pub pid_visible: PathBuf,
    pub stat_visible: PathBuf,
    pub log_visible: PathBuf,
    pub pid_diff: PathBuf,
    pub stat_diff: PathBuf,
    pub log_diff: PathBuf,
}

#[cfg(feature = "s3")]
fn compressed_limit(raw: &str) -> std::result::Result<u64, String> {
    let invalid =
        || format!("expected a positive whole number with MiB or GiB, e.g. 256MiB, got {raw:?}");
    let (digits, unit) = raw
        .strip_suffix("MiB")
        .map(|s| (s, 1 << 20))
        .or_else(|| raw.strip_suffix("GiB").map(|s| (s, 1 << 30)))
        .ok_or_else(invalid)?;
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(invalid());
    }
    digits
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .filter(|&n| n > 0 && n <= i64::MAX as u64)
        .ok_or_else(invalid)
}

#[derive(Debug, Clone, Args, Default)]
pub struct MountArgs {
    #[command(flatten)]
    pub s3_cache: super::enterprise::CacheArgs,
    /// Path to the pg_probackup backup store (pbk_store)
    #[cfg_attr(
        feature = "s3",
        arg(help = "Local pg_probackup backup store or Enterprise s3://bucket/prefix")
    )]
    #[arg(short = 'B', long = "pbk-store")]
    pub pbk_store: Option<PathBuf>,

    /// PostgreSQL 17–19 plain or tar backup, including gzip, LZ4 or Zstandard.
    ///
    /// With --backup-root, specify only the final backup. Otherwise repeat in order:
    /// FULL, then each incremental. Omit all source options to reuse a bound native diff.
    /// Do not combine with -B, -I or -i.
    #[arg(long = "pg-basebackup", value_name = "PATH")]
    pub pg_basebackup: Vec<PathBuf>,

    /// Recursively find parents of exactly one --pg-basebackup under this root.
    ///
    /// Match cluster ID, timeline and start LSN. Missing or ambiguous parents are errors.
    #[arg(long, value_name = "PATH")]
    pub backup_root: Option<PathBuf>,

    /// Allow one extra local pg_basebackup link target by its exact absolute path.
    /// Repeat for each target. Existing pg_tblspc and pg_wal targets are automatic.
    #[arg(long = "pg-external", value_name = "PATH")]
    pub pg_external: Vec<PathBuf>,

    /// Budget for S3 seek indexes, temporary overflow and compressed data (e.g. 256MiB or 2GiB total).
    /// Repeat on remount to reuse them. Omit to disable without deleting saved data.
    #[cfg(feature = "s3")]
    #[arg(long, value_name="SIZE", value_parser=compressed_limit)]
    pub s3_compressed_cache: Option<u64>,

    /// Path to empty mount target directory (pbk_target)
    #[arg(short = 'D', long = "mnt-path")]
    pub mnt_path: Option<PathBuf>,

    /// Path to writable diff directory (pbk_diff)
    #[arg(short = 'd', long = "diff-dir")]
    pub diff_dir: Option<PathBuf>,

    /// pg_probackup instance name
    #[arg(short = 'I', long = "instance")]
    pub instance: Option<String>,

    /// Target pg_probackup backup ID
    #[arg(short = 'i', long = "backup-id")]
    pub backup_id: Option<String>,

    /// Accept a dirty diff or corrupt pg_probackup chain. Never bypass native validation.
    #[arg(long, default_value = "false")]
    pub force: bool,

    /// Skip fsync for datafiles (perf only; unsafe). Leaves .pbkfs-dirty until unmount.
    #[arg(long, default_value = "false")]
    pub perf_unsafe: bool,

    /// pg_probackup only: discard WAL writes. This diff cannot be reused.
    #[arg(long, default_value = "false")]
    pub no_wal: bool,

    /// Keep the mount in the foreground (interactive / console mode).
    #[arg(long = "console", default_value_t = false)]
    pub console: bool,

    /// In background mode, wait for mount completion (success/failure). Ignored with `--console`.
    #[arg(long = "wait", default_value_t = false)]
    pub wait: bool,

    /// In background mode, wait for mount completion up to the timeout (seconds). Ignored with `--console`.
    #[arg(long = "timeout")]
    pub timeout: Option<u64>,

    /// Background log sink: explicitly select log file path (host filesystem path).
    #[arg(long = "log-file")]
    pub log_file: Option<PathBuf>,

    /// Log format: text (human) or json.
    #[arg(long = "log-format", value_enum, default_value = "text")]
    pub log_format: LogFormatArg,

    /// Background log sink selection: file (default) or journald.
    #[arg(long = "log-sink", value_enum)]
    pub log_sink: Option<LogSink>,

    /// Override PID file path (relative to mount root or absolute under mnt-path).
    #[arg(long = "pid-file")]
    pub pid_file: Option<PathBuf>,

    /// Force TRACE level regardless of RUST_LOG.
    #[arg(long = "debug", default_value_t = false)]
    pub debug: bool,
}

#[derive(Debug)]
pub struct MountContext {
    /// Present only for a pg_probackup mount.
    pub store: Option<BackupStore>,
    pub chain: Option<BackupChain>,
    pub diff_dir: DiffDir,
    pub binding: Binding,
    pub overlay: Overlay,
    pub session: MountSession,
    pub fuse_handle: Option<fuse::MountHandle>,
    #[cfg(feature = "s3")]
    seek_indexes: Vec<std::sync::Arc<crate::backup::pg_basebackup::seek::Index>>,
}

impl MountContext {
    pub fn perf_unsafe(&self) -> bool {
        self.overlay.perf_unsafe()
    }

    pub fn flush_dirty(&self) -> Result<()> {
        self.overlay.flush_dirty(false)
    }
}

impl MountArgs {
    pub fn mode(&self) -> MountMode {
        if self.console {
            MountMode::Console
        } else {
            MountMode::Background
        }
    }

    pub fn wait_mode(&self) -> WaitMode {
        if self.console {
            return WaitMode::Foreground;
        }
        if let Some(secs) = self.timeout {
            return WaitMode::Timeout(Duration::from_secs(secs));
        }
        if self.wait {
            return WaitMode::Wait;
        }
        WaitMode::StartOnly
    }

    pub fn daemon_defaults(&self) -> Result<DaemonDefaults> {
        let mnt_path = self
            .mnt_path
            .as_ref()
            .ok_or_else(|| Error::Cli("mnt_path is required".into()))?;
        let diff_dir = self
            .diff_dir
            .as_ref()
            .ok_or_else(|| Error::Cli("diff_dir is required".into()))?;

        let (pid_visible, pid_rel) = resolve_under_mount(
            mnt_path,
            self.pid_file.as_deref(),
            crate::cli::pid::DEFAULT_PID_FILE_REL,
        )?;
        let stat_rel = PathBuf::from(crate::cli::pid::DEFAULT_STAT_FILE_REL);
        let log_rel = PathBuf::from(DEFAULT_LOG_FILE_REL);

        let stat_visible = mnt_path.join(&stat_rel);
        let log_visible = mnt_path.join(&log_rel);

        let diff_data = diff_dir.join("data");
        Ok(DaemonDefaults {
            pid_visible,
            stat_visible,
            log_visible,
            pid_diff: diff_data.join(pid_rel),
            stat_diff: diff_data.join(stat_rel),
            log_diff: diff_data.join(log_rel),
        })
    }
}

fn resolve_under_mount(
    mnt_path: &Path,
    override_path: Option<&Path>,
    default_rel: &str,
) -> Result<(PathBuf, PathBuf)> {
    let rel = match override_path {
        None => PathBuf::from(default_rel),
        Some(path) if path.is_absolute() => path
            .strip_prefix(mnt_path)
            .map_err(|_| Error::Cli(format!("path must be under mnt_path: {}", path.display())))?
            .to_path_buf(),
        Some(path) => path.to_path_buf(),
    };
    ensure!(
        rel.file_name().is_some()
            && !rel
                .components()
                .any(|c| c == std::path::Component::ParentDir),
        "--pid-file must name a file under mnt_path without '..': {}",
        rel.display()
    );
    Ok((mnt_path.join(&rel), rel))
}

pub fn execute(args: MountArgs) -> Result<()> {
    let (diff, previous) = load_binding(&args)?;
    let wait = args.wait_mode();
    let background = args.mode() == MountMode::Background;
    // Never fork after starting Tokio. Determine the source from the very
    // same binding snapshot that the worker will validate under the diff lock.
    let remote = super::enterprise::selected(&args, &previous)
        || args
            .pg_basebackup
            .iter()
            .any(|root| crate::backup::pg_basebackup::is_remote(root))
        || matches!(&previous, Some(Binding::PgBasebackup(b)) if b.source.roots.iter().any(|p| crate::backup::pg_basebackup::is_remote(p)));
    let preflight = move || prepare(args, diff, previous);
    if !background {
        return run_mount_worker(preflight()?, None);
    }
    if remote {
        run_launcher(wait, None, preflight)
    } else {
        let ready = preflight()?;
        run_launcher(wait, Some(Duration::from_secs(10)), move || Ok(ready))
    }
}

/// Check if a path is currently mounted (Linux-only, /proc/mounts).
fn is_mounted(path: &Path) -> bool {
    if let Ok(contents) = fs::read_to_string("/proc/mounts") {
        let target = path.to_string_lossy();
        return contents
            .lines()
            .filter_map(|line| line.split_whitespace().nth(1))
            .any(|p| p == target);
    }
    false
}

/// Both CLI modes and in-process mounts use the same read-only preflight.
/// Network-backed sources perform this preflight inside the final worker.
struct Prepared {
    args: MountArgs,
    previous: Option<Binding>,
    selection: Selection,
    target: PathBuf,
    diff: PathBuf,
    files: DaemonDefaults,
    log: Option<PathBuf>,
    limits: fuse::BackgroundLimits,
}

pub(super) enum Selection {
    #[cfg(feature = "s3")]
    Enterprise(
        crate::binding::EnterpriseBinding,
        Box<crate::fs::overlay::enterprise::Catalog>,
    ),
    PgProbackup(BindingRecord),
    PgBasebackup(NativeBinding, Box<Source>),
}

fn load_binding(args: &MountArgs) -> Result<(PathBuf, Option<Binding>)> {
    let diff = paths::destination(
        args.diff_dir
            .as_deref()
            .ok_or_else(|| Error::Cli("diff_dir is required".into()))?,
    )?;
    let previous = Binding::load(&diff)?;
    Ok((diff, previous))
}

fn prepare(mut args: MountArgs, diff: PathBuf, previous: Option<Binding>) -> Result<Prepared> {
    let limits = fuse::BackgroundLimits::from_env()?;
    let target = args
        .mnt_path
        .as_deref()
        .ok_or_else(|| Error::Cli("mnt_path is required".into()))?;
    validate_empty(target)?;
    let target = target.canonicalize()?;
    args.diff_dir = Some(diff.clone());
    let files = args.daemon_defaults()?;
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".into());
    let pid = process::id() as i32;
    ensure!(
        args.backup_root.is_none() || args.pg_basebackup.len() == 1,
        "--backup-root requires exactly one --pg-basebackup (the final backup)"
    );
    let native =
        !args.pg_basebackup.is_empty() || matches!(&previous, Some(Binding::PgBasebackup(_)));
    ensure!(
        args.pg_external.is_empty() || native,
        "--pg-external requires --pg-basebackup or a bound pg_basebackup diff; it cannot be used with pg_probackup"
    );
    #[cfg(feature = "s3")]
    ensure!(
        args.s3_compressed_cache.is_none() || native,
        "--s3-compressed-cache requires pg_basebackup on S3"
    );
    let enterprise = super::enterprise::selected(&args, &previous);
    ensure!(
        enterprise || args.s3_cache == Default::default(),
        "S3 cache options require a pg_probackup_s3 source"
    );
    let selection = if enterprise {
        super::enterprise::prepare(&args, previous.as_ref(), &target, &diff)?
    } else if native {
        ensure!(
            args.pbk_store.is_none() && args.instance.is_none() && args.backup_id.is_none(),
            "pg_basebackup cannot be combined with --pbk-store, --instance or --backup-id"
        );
        ensure!(!args.no_wal, "--no-wal is not supported for pg_basebackup");
        let existing = match &previous {
            Some(Binding::PgBasebackup(b)) => Some(b),
            Some(Binding::PgProbackup(_) | Binding::PgProbackupS3(_)) => {
                anyhow::bail!("cannot use --pg-basebackup with a pg_probackup diff")
            }
            None => None,
        };
        // A bound diff must never rediscover a different chain or issue S3
        // requests outside its saved prefixes, even when repeating the command.
        let (roots, search) = match (existing, args.backup_root.as_deref()) {
            (Some(b), Some(base)) => {
                crate::backup::pg_basebackup::check_bound_scope(
                    base,
                    &args.pg_basebackup,
                    &b.source.roots,
                )?;
                (&b.source.roots, None)
            }
            (Some(b), None) if args.pg_basebackup.is_empty() => (&b.source.roots, None),
            (_, search) => (&args.pg_basebackup, search),
        };
        let allowed = match existing {
            Some(b) if args.pg_external.is_empty() => &b.source.external,
            _ => &args.pg_external,
        };
        NativeBinding::validate_mount_args(existing, roots, allowed, args.force)?;
        #[cfg(feature = "s3")]
        if let Some(limit) = args.s3_compressed_cache {
            ensure!(
                limit > 0
                    && !roots.is_empty()
                    && roots
                        .iter()
                        .all(|p| crate::backup::pg_basebackup::is_remote(p)),
                "--s3-compressed-cache requires pg_basebackup on S3 and a positive size"
            );
        }
        ensure!(
            !args.perf_unsafe
                || !roots
                    .iter()
                    .any(|p| crate::backup::pg_basebackup::is_remote(p)),
            "--perf-unsafe is not supported for pg_basebackup_s3"
        );
        let source = Source::new(Chain::load_selected(
            roots,
            allowed,
            search,
            existing.map(|_| diff.as_path()),
            #[cfg(feature = "s3")]
            args.s3_compressed_cache.map(|n| (diff.as_path(), n)),
            #[cfg(not(feature = "s3"))]
            None,
        )?)?;
        let chain = source.chain();
        let binding = if let Some(b) = existing {
            b.validate_chain_with_external(chain.roots(), chain.identity(), chain.external())?;
            b.clone()
        } else {
            NativeBinding::new_with_external(
                chain.roots(),
                chain.identity(),
                chain.external(),
                &target,
                pid,
                &host,
            )?
        };
        Selection::PgBasebackup(binding, Box::new(source))
    } else {
        let store = args.pbk_store.as_ref().ok_or_else(|| {
            Error::Cli(
                "specify --pbk-store for pg_probackup or --pg-basebackup for a new native diff"
                    .into(),
            )
        })?;
        let store = store
            .canonicalize()
            .with_context(|| Error::InvalidStorePath(store.display().to_string()))?;
        let binding = if let Some(Binding::PgProbackup(b)) = &previous {
            if b.no_wal_used {
                return Err(Error::Cli("diff directory was previously mounted with --no-wal and cannot be reused; choose a fresh pbk_diff".into()).into());
            }
            b.validate_store_path(&store)?;
            b.validate_binding_args(args.instance.as_deref(), args.backup_id.as_deref())?;
            let mut binding = b.clone();
            binding.pbk_store_path = store;
            binding
        } else {
            let instance = args
                .instance
                .as_ref()
                .ok_or_else(|| Error::Cli("instance is required".into()))?;
            let backup = args
                .backup_id
                .as_ref()
                .ok_or_else(|| Error::Cli("backup_id is required".into()))?;
            BindingRecord::new(
                instance,
                backup,
                &store,
                &target,
                pid,
                &host,
                env!("CARGO_PKG_VERSION"),
            )
        };
        Selection::PgProbackup(binding)
    };
    let inputs = match &selection {
        #[cfg(feature = "s3")]
        Selection::Enterprise(..) => vec![],
        Selection::PgProbackup(b) => vec![b.pbk_store_path.clone()],
        Selection::PgBasebackup(b, _) => b.source.inputs().cloned().collect(),
    };
    let caches = match &selection {
        #[cfg(feature = "s3")]
        Selection::PgBasebackup(_, source) => source.cache_paths(&diff),
        _ => Vec::new(),
    };
    let log = paths::validate(&args, &target, &diff, &inputs, &files, &caches)?;
    Ok(Prepared {
        args,
        previous,
        selection,
        target,
        diff,
        files,
        log,
        limits,
    })
}

fn probackup_layers(
    binding: &BindingRecord,
    force: bool,
) -> Result<(BackupStore, BackupChain, Vec<OverlayLayer>)> {
    let store =
        BackupStore::load_from_pg_probackup(&binding.pbk_store_path, &binding.instance_name)?;
    let chain = BackupChain::from_binding(&store, binding)?;
    info!(backup = %binding.backup_id, instance = %binding.instance_name, store_layout = %store.layout, "backup chain resolved");
    // Validate chain integrity
    match chain.integrity_state {
        ChainIntegrity::Incomplete => {
            return Err(Error::Cli(
                "Backup chain is incomplete (missing FULL backup). Cannot mount.".into(),
            )
            .into());
        }
        ChainIntegrity::Corrupt if !force => {
            return Err(Error::Cli(
                "Backup chain contains corrupted backups. Use --force to override (dangerous)."
                    .into(),
            )
            .into());
        }
        ChainIntegrity::Corrupt => {
            warn!("Mounting CORRUPT backup chain (--force enabled). Data may be invalid!");
        }
        ChainIntegrity::Valid => {}
    }

    let mut layers = Vec::new();
    for backup in chain.elements.iter().rev() {
        let root = store.backup_data_root(backup)?;
        layers.push(OverlayLayer {
            root,
            compression: backup.compression_algorithm(),
            incremental: backup.backup_type == BackupType::Incremental,
            backup_mode: backup.backup_mode,
        });
    }

    Ok((store, chain, layers))
}

/// Perform mount orchestration used by both the CLI and tests.
#[instrument(skip(args), fields(mnt = ?args.mnt_path, diff = ?args.diff_dir))]
pub fn mount(args: MountArgs) -> Result<MountContext> {
    let (diff, previous) = load_binding(&args)?;
    start(prepare(args, diff, previous)?, false, None)
}

fn start(
    prepared: Prepared,
    worker: bool,
    handshake: Option<HandshakeWriter>,
) -> Result<MountContext> {
    let diff_dir = DiffDir::new(&prepared.diff)?;
    let locked = diff_dir.lock()?;
    if !matches!(&prepared.selection, Selection::PgProbackup(..)) {
        Overlay::check_native_diff(&prepared.diff)?;
    }
    locked.check_available(prepared.previous.as_ref())?;
    validate_empty(&prepared.target)?;
    let dirty = prepared.diff.join(crate::fs::overlay::DIRTY_MARKER);
    let was_dirty = dirty.try_exists()?;
    if was_dirty && !prepared.args.force {
        return Err(Error::PerfUnsafeDirtyMarker {
            path: dirty.display().to_string(),
        }
        .into());
    }
    if worker {
        pid::check_available(&prepared.files.pid_diff)?;
    }
    let Prepared {
        args,
        previous,
        selection,
        target,
        files,
        log,
        limits,
        ..
    } = prepared;
    let pid = process::id() as i32;
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".into());
    let session = MountSession::new(&target);
    let mut wrote_pid = false;
    let start_worker = || -> Result<()> {
        if worker {
            init_worker_logging(&args, log)?;
            pid::prepare_pid_record(&files.pid_diff, &diff_dir.path, pid)?;
            wrote_pid = true;
            if let Some(hs) = handshake {
                notify_started(hs)?;
            }
        }
        Ok(())
    };
    #[cfg(feature = "s3")]
    let seek_indexes = match &selection {
        Selection::PgBasebackup(_, source) => source.seek_indexes(),
        _ => Vec::new(),
    };
    let mounted = (|| -> Result<MountContext> {
        let (binding, overlay, store, chain) = match selection {
            Selection::PgProbackup(mut b) => {
                // Preserve the existing phase-one handshake before pg_probackup show.
                start_worker()?;
                let (store, chain, layers) = probackup_layers(&b, args.force)?;
                b.refresh_for_reuse(&target, pid, host);
                if args.no_wal {
                    warn!(diff_dir = %diff_dir.path.display(), "mounting with --no-wal: this diff directory cannot be reused later");
                    b.no_wal_used = true;
                }
                let binding = Binding::PgProbackup(b);
                locked.write_binding(&binding)?;
                let overlay = with_overlay_options(&args, || {
                    Overlay::new_with_layers(&store.path, &diff_dir.path, layers)
                })?;
                (binding, overlay, Some(store), Some(chain))
            }
            #[cfg(feature = "s3")]
            Selection::Enterprise(mut b, source) => {
                ensure!(
                    previous.is_some() || !diff_dir.path.join("data").try_exists()?,
                    "unbound diff contains data; use a fresh diff for pg_probackup_s3"
                );
                b.header.refresh_for_reuse(&target, pid, host);
                let root = PathBuf::from(&b.source.store);
                let binding = Binding::PgProbackupS3(b);
                locked.write_binding(&binding)?;
                start_worker()?;
                let overlay = with_overlay_options(&args, || {
                    Overlay::new_enterprise(root, &diff_dir.path, source)
                })?;
                (binding, overlay, None, None)
            }
            Selection::PgBasebackup(mut b, source) => {
                // Do not adopt old data without an identity. Publish the binding before
                // the first worker file, so a crash cannot leave unbound native data.
                ensure!(
                    previous.is_some() || !diff_dir.path.join("data").try_exists()?,
                    "unbound diff contains data; use a fresh diff for pg_basebackup"
                );
                #[cfg(feature = "s3")]
                {
                    // Check all cache names, even if prefixes are disabled this time.
                    // Never make stale files eligible by publishing a new binding.
                    if previous.is_none() {
                        for path in source.cache_paths(&diff_dir.path) {
                            ensure!(
                                !path.try_exists()?,
                                "unexpected cache in an unbound diff: {path:?}"
                            );
                        }
                    }
                    // Under the lock, shrink before the binding's atomic replacement
                    // needs free space. Prefix writes begin only after FUSE starts.
                    if let Some(limit) = args.s3_compressed_cache {
                        source.enable_prefixes(&diff_dir.path, limit, previous.is_some())?;
                    }
                }
                b.header.refresh_for_reuse(&target, pid, host);
                let binding = Binding::PgBasebackup(b);
                locked.write_binding(&binding)?;
                #[cfg(feature = "s3")]
                let source = {
                    let mut source = source;
                    source.publish_caches(&diff_dir.path)?;
                    source
                };
                start_worker()?;
                info!(roots = ?source.chain().roots(), "pg_basebackup chain validated");
                let overlay = with_overlay_options(&args, || {
                    Overlay::new_with_pg_basebackup(*source, &diff_dir.path)
                })?;
                (binding, overlay, None, None)
            }
        };
        if let Some(old) = previous {
            if !paths_match(&old.pbk_target_path, &target) {
                warn!(expected=%old.pbk_target_path.display(), actual=%target.display(), "mount path differs from binding; proceeding with reuse");
            }
        }
        locked.write_lock(session.mount_id)?;
        if overlay.perf_unsafe() {
            fs::write(&dirty, format!("perf-unsafe mount {}", session.mount_id))?;
            warn!(path = %dirty.display(), "perf-unsafe mode enabled: fsyncs are deferred until unmount");
        }
        #[cfg(feature = "s3")]
        if !worker {
            for index in &seek_indexes {
                index.activate()?;
            }
        }
        let handle = fuse::spawn_with_limits(overlay.clone(), &target, limits)?;
        if was_dirty && !overlay.perf_unsafe() {
            warn!(path = %dirty.display(), "forcing mount despite existing perf-unsafe marker");
            if let Err(err) = fs::remove_file(&dirty) {
                handle.unmount();
                return Err(err.into());
            }
        }
        info!(mount_id=%session.mount_id, binding_id=%binding.binding_id, "mount ready");
        Ok(MountContext {
            store,
            chain,
            diff_dir: diff_dir.clone(),
            binding,
            overlay,
            session: session.clone(),
            fuse_handle: Some(handle),
            #[cfg(feature = "s3")]
            seek_indexes,
        })
    })();
    if mounted.is_err() {
        if wrote_pid {
            let _ = fs::remove_file(&files.pid_diff);
        }
        if let Err(err) = locked.remove_marker(session.mount_id) {
            warn!(%err, "failed to remove mount marker");
        }
    }
    mounted
}

fn with_overlay_options(
    args: &MountArgs,
    build: impl FnOnce() -> Result<Overlay>,
) -> Result<Overlay> {
    let _guard = env_lock().lock();
    std::env::set_var(
        "PBKFS_PERF_UNSAFE",
        if args.perf_unsafe { "1" } else { "0" },
    );
    std::env::set_var("PBKFS_NO_WAL", if args.no_wal { "1" } else { "0" });
    build()
}

fn notify_started(hs: HandshakeWriter) -> Result<()> {
    hs.started().context("failed to write handshake")?;
    if let Some(delay_ms) = std::env::var("PBKFS_TEST_DAEMON_DELAY_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
    {
        std::thread::sleep(Duration::from_millis(delay_ms));
    }
    if matches!(
        std::env::var("PBKFS_TEST_DAEMON_CRASH_AFTER_STARTED").as_deref(),
        Ok("1")
    ) {
        // Intentionally exit without writing the phase-2 status.
        unsafe { libc::_exit(2) };
    }
    Ok(())
}

fn run_launcher(
    wait: WaitMode,
    start_timeout: Option<Duration>,
    preflight: impl FnOnce() -> Result<Prepared>,
) -> Result<()> {
    let pipe = crate::cli::daemon::Pipe::new()
        .map_err(|e| Error::Cli(format!("failed to create handshake pipe: {e}")))?;

    let pid = unsafe { libc::fork() };
    if pid < 0 {
        pipe.close_read();
        pipe.close_write();
        return Err(Error::Cli(format!(
            "failed to fork background worker: {}",
            std::io::Error::last_os_error()
        ))
        .into());
    }

    if pid == 0 {
        // Child (worker).
        pipe.close_read();
        let hs = crate::cli::daemon::HandshakeWriter::new(pipe.write_fd);
        if let Err(err) = crate::cli::daemon::daemonize() {
            let _ = hs.mount_error(&format!("daemonize failed: {err}"));
            unsafe { libc::_exit(1) };
        }

        if let Err(err) = preflight().and_then(|prepared| run_mount_worker(prepared, Some(hs))) {
            // Best-effort: if run_mount_worker failed before sending a status,
            // attempt to notify launcher.
            let _ = hs.mount_error(&format!("{err:#}"));
            unsafe { libc::_exit(1) };
        }
        unsafe { libc::_exit(0) };
    }

    // Parent (launcher).
    pipe.close_write();
    let cancelled = std::sync::Arc::new(AtomicBool::new(false));
    let _ = ctrlc::set_handler({
        let cancelled = std::sync::Arc::clone(&cancelled);
        move || {
            cancelled.store(true, Ordering::Relaxed);
        }
    });

    let mut reader = unsafe { std::fs::File::from_raw_fd(pipe.read_fd) };

    // Remote preflight can take multiple independently timed requests before STARTED.
    let (code1, msg1) = match read_handshake(&mut reader, start_timeout, &cancelled) {
        Ok(v) => v,
        Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
            eprintln!("pbkfs: cancelled waiting for worker start; worker may still be running");
            return Ok(());
        }
        Err(err) => {
            return Err(Error::Cli(format!("failed waiting for worker start: {err}")).into());
        }
    };
    if cancelled.load(Ordering::Relaxed) {
        eprintln!("pbkfs: cancelled waiting for worker start; worker may still be running");
        return Ok(());
    }
    match code1 {
        crate::cli::daemon::STATUS_STARTED => {}
        crate::cli::daemon::STATUS_ERR => {
            return Err(Error::Cli(format!("worker failed to start: {}", msg1.trim())).into());
        }
        0xFE => {
            return Err(Error::Cli("worker exited before handshake".into()).into());
        }
        other => {
            return Err(Error::Cli(format!("unexpected handshake status: 0x{other:02X}")).into());
        }
    }

    match wait {
        WaitMode::StartOnly => Ok(()),
        WaitMode::Wait => {
            let (code2, msg2) = match read_handshake(&mut reader, None, &cancelled) {
                Ok(v) => v,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                    eprintln!("pbkfs: cancelled waiting for mount completion; worker may still be running");
                    return Ok(());
                }
                Err(err) => {
                    return Err(
                        Error::Cli(format!("failed waiting for mount completion: {err}")).into(),
                    );
                }
            };
            if cancelled.load(Ordering::Relaxed) {
                eprintln!(
                    "pbkfs: cancelled waiting for mount completion; worker may still be running"
                );
                return Ok(());
            }
            match code2 {
                crate::cli::daemon::STATUS_OK => Ok(()),
                crate::cli::daemon::STATUS_ERR => {
                    Err(Error::Cli(format!("mount failed: {}", msg2.trim())).into())
                }
                0xFE => {
                    Err(Error::Cli("worker exited before reporting mount completion".into()).into())
                }
                other => {
                    Err(Error::Cli(format!("unexpected handshake status: 0x{other:02X}")).into())
                }
            }
        }
        WaitMode::Timeout(t) => {
            match read_handshake(&mut reader, Some(t), &cancelled) {
                Ok((crate::cli::daemon::STATUS_OK, _)) => Ok(()),
                Ok((crate::cli::daemon::STATUS_ERR, msg2)) => {
                    Err(Error::Cli(format!("mount failed: {}", msg2.trim())).into())
                }
                Ok((0xFE, _)) => {
                    Err(Error::Cli("worker exited before reporting mount completion".into()).into())
                }
                Ok((other, _)) => {
                    Err(Error::Cli(format!("unexpected handshake status: 0x{other:02X}")).into())
                }
                Err(err) if err.kind() == std::io::ErrorKind::TimedOut => {
                    eprintln!("pbkfs: mount still in progress (timeout reached); worker may still be running");
                    Ok(())
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {
                    eprintln!("pbkfs: cancelled waiting for mount completion; worker may still be running");
                    Ok(())
                }
                Err(err) => {
                    Err(Error::Cli(format!("failed waiting for mount completion: {err}")).into())
                }
            }
        }
        WaitMode::Foreground => Ok(()),
    }
}

fn read_handshake(
    file: &mut std::fs::File,
    timeout: Option<Duration>,
    cancelled: &std::sync::Arc<AtomicBool>,
) -> std::io::Result<(u8, String)> {
    let start = std::time::Instant::now();
    loop {
        if cancelled.load(Ordering::Relaxed) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Interrupted,
                "cancelled",
            ));
        }
        if let Some(t) = timeout {
            if start.elapsed() >= t {
                return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "timeout"));
            }
        }

        let mut pfd = libc::pollfd {
            fd: file.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let rc = unsafe { libc::poll(&mut pfd, 1, 100) };
        if rc < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            continue;
        }
        if (pfd.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) == 0 {
            continue;
        }
        // If the writer closed the pipe, poll may report only POLLHUP without POLLIN.
        // Treat it as EOF for the handshake protocol.
        if (pfd.revents & (libc::POLLHUP | libc::POLLERR)) != 0 && (pfd.revents & libc::POLLIN) == 0
        {
            return Ok((0xFE, String::new()));
        }

        let mut code = [0u8; 1];
        let n = unsafe { libc::read(file.as_raw_fd(), code.as_mut_ptr() as *mut libc::c_void, 1) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if n == 0 {
            return Ok((0xFE, String::new()));
        }

        if code[0] == crate::cli::daemon::STATUS_ERR {
            let mut buf = Vec::new();
            let _ = file.read_to_end(&mut buf);
            let msg = String::from_utf8_lossy(&buf).to_string();
            return Ok((code[0], msg));
        }
        return Ok((code[0], String::new()));
    }
}

static SIGNAL_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

extern "C" fn signal_handler(sig: i32) {
    // `Relaxed` is sufficient here: this is the classic self-pipe pattern where the
    // handler only needs a best-effort read of the fd to emit a single byte.
    let fd = SIGNAL_WRITE_FD.load(Ordering::Relaxed);
    if fd < 0 {
        return;
    }
    let byte = sig as u8;
    unsafe {
        let _ = libc::write(fd, &byte as *const u8 as *const libc::c_void, 1);
    }
}

fn install_signal_handlers(write_fd: i32) -> std::io::Result<()> {
    SIGNAL_WRITE_FD.store(write_fd, Ordering::Relaxed);
    unsafe {
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
    }
    for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGUSR1, libc::SIGUSR2] {
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = signal_handler as *const () as usize;
            action.sa_flags = 0;
            libc::sigemptyset(&mut action.sa_mask);
            if libc::sigaction(sig, &action, std::ptr::null_mut()) != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

fn init_worker_logging(args: &MountArgs, log: Option<PathBuf>) -> Result<()> {
    use crate::logging::{init_logging, LogFormat, LogSink as Sink, LoggingConfig};
    let sink = match args.mode() {
        MountMode::Console => Sink::Console,
        MountMode::Background => match log {
            Some(path) => Sink::File(path),
            None => Sink::Journald,
        },
    };
    init_logging(LoggingConfig {
        format: match args.log_format {
            LogFormatArg::Text => LogFormat::Human,
            LogFormatArg::Json => LogFormat::Json,
        },
        sink,
        debug: args.debug,
    })
}

fn run_mount_worker(prepared: Prepared, handshake: Option<HandshakeWriter>) -> Result<()> {
    let files = prepared.files.clone();
    let mut ctx = start(prepared, true, handshake)?;
    let result = hold_mount(&mut ctx, &files, handshake.as_ref());
    #[cfg(feature = "s3")]
    let result = result.and(match ctx.seek_indexes.first() {
        Some(index) => index.queue.cancel().map_err(Into::into),
        None => Ok(()),
    });
    let locked = ctx.diff_dir.lock()?;
    if locked.remove_marker(ctx.session.mount_id)? {
        let _ = fs::remove_file(&files.pid_diff);
        let _ = fs::remove_file(&files.stat_diff);
    }
    result
}

fn hold_mount(
    ctx: &mut MountContext,
    defaults: &DaemonDefaults,
    handshake: Option<&crate::cli::daemon::HandshakeWriter>,
) -> Result<()> {
    let Some(handle) = ctx.fuse_handle.take() else {
        return Ok(());
    };

    #[derive(Debug)]
    enum Event {
        Signal(i32),
        Unmounted,
    }

    let (tx, rx) = mpsc::channel();

    // Watch external unmounts.
    let mount_path = ctx.session.pbk_target_path.clone();
    std::thread::spawn({
        let tx = tx.clone();
        move || loop {
            std::thread::sleep(Duration::from_millis(500));
            if !is_mounted(&mount_path) {
                let _ = tx.send(Event::Unmounted);
                break;
            }
        }
    });

    // Dedicated signal thread (self-pipe).
    let mut fds = [0i32; 2];
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(Error::Cli(format!(
            "failed to create signal pipe: {}",
            std::io::Error::last_os_error()
        ))
        .into());
    }
    install_signal_handlers(fds[1])
        .map_err(|e| Error::Cli(format!("failed to install signals: {e}")))?;
    std::thread::spawn({
        let tx = tx.clone();
        move || {
            let mut buf = [0u8; 1];
            loop {
                let n = unsafe { libc::read(fds[0], buf.as_mut_ptr() as *mut _, 1) };
                if n <= 0 {
                    break;
                }
                let sig = buf[0] as i32;
                let _ = tx.send(Event::Signal(sig));
            }
        }
    });

    fs::create_dir_all(
        defaults
            .stat_diff
            .parent()
            .context("missing stat directory")?,
    )?;
    fs::write(&defaults.stat_diff, b"{}")?;

    // Publish optional cache files only after all mandatory worker writes.
    #[cfg(feature = "s3")]
    for index in &ctx.seek_indexes {
        index.activate()?;
    }

    // At this point, the mount is ready and the worker can accept signals.
    if let Some(hs) = handshake {
        if let Err(err) = hs.mount_ok() {
            if err.kind() != std::io::ErrorKind::BrokenPipe {
                return Err(Error::Cli(format!("failed to write handshake: {err}")).into());
            }
            debug!("launcher closed handshake before mount completion status");
        }
    }

    loop {
        match rx.recv() {
            Ok(Event::Unmounted) => {
                info!(
                    "detected external unmount; exiting for {}",
                    ctx.session.pbk_target_path.display()
                );
                handle.unmount();
                break;
            }
            Ok(Event::Signal(sig)) => match sig {
                libc::SIGUSR1 | libc::SIGUSR2 => {
                    // Dump stats in JSON into the diff layer so it's visible through FUSE.
                    let mut stats = serde_json::json!({
                        "pid": process::id(),
                        "overlay": ctx.overlay.metrics(),
                        "fuse": handle.stats_snapshot(),
                    });
                    if let Binding::PgBasebackup(b) = &ctx.binding {
                        stats["source"] = serde_json::to_value(&b.source)?;
                    }
                    if let Binding::PgProbackupS3(b) = &ctx.binding {
                        stats["source"] = serde_json::to_value(&b.source)?;
                    }
                    if let Some(s3) = ctx.overlay.storage_stats() {
                        stats["s3"] = s3;
                    }
                    // A failed stat request must not tear down the running database.
                    if let Err(err) =
                        fs::write(&defaults.stat_diff, serde_json::to_vec_pretty(&stats)?)
                    {
                        warn!(%err, "failed to write stat response; counters not reset");
                        continue;
                    }

                    if sig == libc::SIGUSR2 {
                        // Reset counters after dumping.
                        ctx.overlay.reset_metrics();
                        ctx.overlay.reset_storage_stats();
                        handle.reset_counters();
                    }
                }
                libc::SIGINT | libc::SIGTERM => {
                    info!(
                        "signal received; requesting unmount of {}",
                        ctx.session.pbk_target_path.display()
                    );

                    // IMPORTANT: do not force-detach from the worker on SIGTERM.
                    // If the mount is busy (e.g. PostgreSQL still running), we
                    // must leave the mount in place and keep the worker alive.
                    match crate::cli::unmount::system_unmount(&ctx.session.pbk_target_path) {
                        Ok(()) => {
                            handle.unmount();
                            break;
                        }
                        Err(err)
                            if matches!(
                                err.downcast_ref::<Error>(),
                                Some(Error::Cli(msg)) if msg.to_lowercase().contains("busy")
                            ) =>
                        {
                            warn!(
                                path = %ctx.session.pbk_target_path.display(),
                                error = %err,
                                "unmount requested but mount is busy; keeping worker running"
                            );
                        }
                        Err(err) => {
                            warn!(
                                path = %ctx.session.pbk_target_path.display(),
                                error = %err,
                                "unmount requested but failed; keeping worker running"
                            );
                        }
                    }
                }
                _ => {}
            },
            Err(_) => {
                handle.unmount();
                break;
            }
        }
    }

    if let Err(err) = ctx.overlay.flush_dirty(false) {
        warn!(error = ?err, "failed to flush perf-unsafe dirty set");
    }

    Ok(())
}
