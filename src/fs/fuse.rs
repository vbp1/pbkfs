//! FUSE adapter that projects a read-only base (`pbk_store`) with a
//! copy-on-write diff (`pbk_diff`).

#[cfg(test)]
#[path = "../../tests/unit/backup_namespace_tests.rs"]
mod backup_namespace_tests;
mod detached;
use detached::Detached;
use std::{
    collections::{HashMap, HashSet},
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions},
    io,
    os::unix::ffi::OsStrExt,
    os::unix::fs::{FileExt, MetadataExt, PermissionsExt},
    panic::{self, AssertUnwindSafe},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

use anyhow::Error as AnyhowError;
use crossbeam_channel::{bounded, Receiver, Sender, TrySendError};
use fuser::{
    BackgroundSession, BsdFileFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem,
    FopenFlags, Generation, INodeNo, LockOwner, MountOption, OpenFlags, RenameFlags, ReplyAttr,
    ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen,
    ReplyWrite, Request, WriteFlags,
};
use libc::{EIO, ENOENT};
use serde::Serialize;
use tracing::{debug, error};

use crate::backup::pg_basebackup::ArchiveAttr;
use crate::fs::overlay::{probe, BackupEntry, Overlay};
use crate::fs::pending::{Mutation, PendingOps};
use crate::Result;

const TTL: Duration = Duration::from_secs(1);

fn attr_ttl(rel: &Path) -> Duration {
    // The worker writes this response directly into the diff, outside FUSE.
    if rel == Path::new(crate::cli::pid::DEFAULT_STAT_FILE_REL) {
        Duration::ZERO
    } else {
        TTL
    }
}
const GENERATION: Generation = Generation(0);
#[derive(Debug)]
struct FsWorkerMetricsInner {
    queue_depth: AtomicUsize,
    max_queue_depth: AtomicUsize,
    tasks_total: AtomicU64,
    tasks_failed: AtomicU64,
    rejected: AtomicU64,
    last_task_latency_us: AtomicU64,
}

impl Default for FsWorkerMetricsInner {
    fn default() -> Self {
        Self {
            queue_depth: AtomicUsize::new(0),
            max_queue_depth: AtomicUsize::new(0),
            tasks_total: AtomicU64::new(0),
            tasks_failed: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            last_task_latency_us: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct FsWorkerMetrics {
    pub queue_depth: usize,
    pub max_queue_depth: usize,
    pub tasks_total: u64,
    pub tasks_failed: u64,
    pub rejected: u64,
    pub last_task_latency_us: u64,
}

impl FsWorkerMetricsInner {
    fn snapshot(&self) -> FsWorkerMetrics {
        FsWorkerMetrics {
            queue_depth: self.queue_depth.load(Ordering::Relaxed),
            max_queue_depth: self.max_queue_depth.load(Ordering::Relaxed),
            tasks_total: self.tasks_total.load(Ordering::Relaxed),
            tasks_failed: self.tasks_failed.load(Ordering::Relaxed),
            rejected: self.rejected.load(Ordering::Relaxed),
            last_task_latency_us: self.last_task_latency_us.load(Ordering::Relaxed),
        }
    }

    fn increment_queued(&self) {
        let depth = self.queue_depth.fetch_add(1, Ordering::Relaxed) + 1;
        self.max_queue_depth.fetch_max(depth, Ordering::Relaxed);
    }

    fn decrement_queued(&self) {
        self.queue_depth.fetch_sub(1, Ordering::Relaxed);
    }

    fn record_task(&self, ok: bool, latency_us: u64) {
        self.tasks_total.fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.tasks_failed.fetch_add(1, Ordering::Relaxed);
        }
        self.last_task_latency_us
            .store(latency_us, Ordering::Relaxed);

        let total = self.tasks_total.load(Ordering::Relaxed);
        if !ok || total.is_multiple_of(1000) {
            let snapshot = self.snapshot();
            crate::logging::log_fs_worker_pool_metrics(
                crate::logging::FsWorkerPoolSnapshot {
                    queue_depth: snapshot.queue_depth,
                    max_queue_depth: snapshot.max_queue_depth,
                    tasks_total: snapshot.tasks_total,
                    tasks_failed: snapshot.tasks_failed,
                    rejected: snapshot.rejected,
                    last_task_latency_us: snapshot.last_task_latency_us,
                },
                false,
            );
        }
    }

    fn record_rejected(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
        let snapshot = self.snapshot();
        crate::logging::log_fs_worker_pool_metrics(
            crate::logging::FsWorkerPoolSnapshot {
                queue_depth: snapshot.queue_depth,
                max_queue_depth: snapshot.max_queue_depth,
                tasks_total: snapshot.tasks_total,
                tasks_failed: snapshot.tasks_failed,
                rejected: snapshot.rejected,
                last_task_latency_us: snapshot.last_task_latency_us,
            },
            true,
        );
    }

    fn reset(&self) {
        self.max_queue_depth.store(0, Ordering::Relaxed);
        self.tasks_total.store(0, Ordering::Relaxed);
        self.tasks_failed.store(0, Ordering::Relaxed);
        self.rejected.store(0, Ordering::Relaxed);
        self.last_task_latency_us.store(0, Ordering::Relaxed);
    }
}

#[derive(Debug, Clone)]
pub struct MountStats {
    inner: Arc<MountStatsInner>,
}

#[derive(Debug)]
struct MountStatsInner {
    worker_metrics: Arc<FsWorkerMetricsInner>,
    handle_hits: AtomicU64,
    handle_misses: AtomicU64,
    handle_bypassed_by_design: AtomicU64,
    handles_open: AtomicUsize,
}

#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct MountStatsSnapshot {
    pub handle_hits: u64,
    pub handle_misses: u64,
    pub bypassed_by_design: u64,
    pub handles_open: usize,
    pub queue_depth: usize,
    pub max_queue_depth: usize,
    pub tasks_total: u64,
    pub tasks_failed: u64,
    pub rejected: u64,
    pub last_task_latency_us: u64,
}

impl MountStats {
    fn new(worker_metrics: Arc<FsWorkerMetricsInner>) -> Self {
        Self {
            inner: Arc::new(MountStatsInner {
                worker_metrics,
                handle_hits: AtomicU64::new(0),
                handle_misses: AtomicU64::new(0),
                handle_bypassed_by_design: AtomicU64::new(0),
                handles_open: AtomicUsize::new(0),
            }),
        }
    }

    pub fn snapshot(&self) -> MountStatsSnapshot {
        let worker = self.inner.worker_metrics.snapshot();
        MountStatsSnapshot {
            handle_hits: self.inner.handle_hits.load(Ordering::Relaxed),
            handle_misses: self.inner.handle_misses.load(Ordering::Relaxed),
            bypassed_by_design: self.inner.handle_bypassed_by_design.load(Ordering::Relaxed),
            handles_open: self.inner.handles_open.load(Ordering::Relaxed),
            queue_depth: worker.queue_depth,
            max_queue_depth: worker.max_queue_depth,
            tasks_total: worker.tasks_total,
            tasks_failed: worker.tasks_failed,
            rejected: worker.rejected,
            last_task_latency_us: worker.last_task_latency_us,
        }
    }

    pub fn reset_counters(&self) {
        self.inner.handle_hits.store(0, Ordering::Relaxed);
        self.inner.handle_misses.store(0, Ordering::Relaxed);
        self.inner
            .handle_bypassed_by_design
            .store(0, Ordering::Relaxed);
        self.inner.worker_metrics.reset();
    }

    fn incr_handle_hit(&self) {
        self.inner.handle_hits.fetch_add(1, Ordering::Relaxed);
    }

    fn incr_handle_miss(&self) {
        self.inner.handle_misses.fetch_add(1, Ordering::Relaxed);
    }

    fn incr_handle_bypassed_by_design(&self) {
        self.inner
            .handle_bypassed_by_design
            .fetch_add(1, Ordering::Relaxed);
    }

    fn incr_handles_open(&self) {
        self.inner.handles_open.fetch_add(1, Ordering::Relaxed);
    }

    fn decr_handles_open(&self) {
        self.inner.handles_open.fetch_sub(1, Ordering::Relaxed);
    }
}

// Namespace changes drain reads as well as writes. Separate tracking keeps
// independent reads parallel and releases a ticket even on early return.
struct ReadTicket(Arc<PendingOps>, u64, u64);
impl Drop for ReadTicket {
    fn drop(&mut self) {
        self.0.decrement(self.1, self.2);
    }
}

enum FsTask {
    Read {
        ticket: ReadTicket,
        overlay: Overlay,
        rel: PathBuf,
        offset: u64,
        size: usize,
        reply: ReplyData,
        handle: Option<Arc<File>>,
        xact_reader: Option<Arc<XactReader>>,
        wal_state: Option<WalFileState>, // Some(state) for WAL under --no-wal
    },
    Write {
        ticket: Mutation,
        overlay: Overlay,
        rel: PathBuf,
        offset: u64,
        data: Vec<u8>,
        reply: ReplyWrite,
        handle: Option<Arc<File>>,
    },
    WalWrite {
        ticket: Mutation,
        rel: PathBuf,
        offset: u64,
        len: usize,
        reply: ReplyWrite,
        wal_state: Arc<Mutex<HashMap<PathBuf, WalFileState>>>,
        base_len: u64,
        mode: u32,
    },
    Fsync {
        ticket: Mutation,
        overlay: Overlay,
        rel: PathBuf,
        datasync: bool,
        reply: ReplyEmpty,
    },
}

#[derive(Debug, Clone)]
struct OpenHandle {
    file: Option<Arc<File>>, // diff or base file handle
    from_diff: bool,
}

#[derive(Debug, Clone)]
struct WalFileState {
    logical_size: u64,
    mode: u32,
    present: bool,
}

impl FsTask {
    fn run(self, metrics: &FsWorkerMetricsInner) {
        let start = Instant::now();
        let mut ok = true;

        match self {
            FsTask::Read {
                ticket: _ticket,
                overlay,
                rel,
                offset,
                size,
                reply,
                handle,
                xact_reader,
                wal_state,
            } => {
                let is_wal = overlay.no_wal() && OverlayFs::is_pg_wal_child(&rel);
                // For PostgreSQL datafiles, always route through overlay.read_range()
                // to honor logical lengths, sparse holes, and delta storage.
                if overlay.is_pg_datafile(&rel) || is_wal {
                    if is_wal {
                        if let Some(state) = wal_state {
                            if !state.present {
                                error!(operation="read", path=%rel.display(), offset, size, errno=ENOENT, reason="missing WAL state", "fs_worker_task_failed");
                                ok = false;
                                reply.error(Errno::ENOENT);
                                // handled
                                metrics.record_task(ok, start.elapsed().as_micros() as u64);
                                return;
                            }
                            let logical = state.logical_size;
                            if offset >= logical {
                                reply.data(&[]);
                                metrics.record_task(ok, start.elapsed().as_micros() as u64);
                                return;
                            }
                            let end = (offset + size as u64).min(logical);
                            let buf_len = (end - offset) as usize;
                            let buf = vec![0u8; buf_len];
                            reply.data(&buf);
                            metrics.record_task(ok, start.elapsed().as_micros() as u64);
                            return;
                        }
                    }

                    match overlay.read_range(&rel, offset, size) {
                        Ok(Some(bytes)) => {
                            debug!(
                                path = %rel.display(),
                                offset,
                                size,
                                is_wal,
                                returned = bytes.len(),
                                "fuse_read_pgdata"
                            );
                            // PostgreSQL treats short reads as corruption; if we
                            // somehow produced an empty buffer while a positive
                            // size was requested (e.g., length underestimation),
                            // return zeroed bytes instead of EOF to allow WAL
                            // replay to extend the relation.
                            if bytes.is_empty() && size > 0 {
                                debug!(
                                    path = %rel.display(),
                                    offset,
                                    size,
                                    "fuse_pgdata_zero_fill_empty",
                                );
                                reply.data(&vec![0u8; size]);
                            } else {
                                reply.data(&bytes)
                            }
                        }
                        Ok(None) => {
                            error!(operation="read", path=%rel.display(), offset, size, errno=ENOENT, reason="path absent from overlay", "fs_worker_task_failed");
                            ok = false;
                            reply.error(Errno::ENOENT);
                        }
                        Err(err) => {
                            error!(operation="read", path=%rel.display(), offset, size, errno=EIO, error=%format_args!("{err:#}"), "fs_worker_task_failed");
                            ok = false;
                            reply.error(Errno::EIO);
                        }
                    }
                } else if let Some(file) = handle {
                    let mut buf = vec![0u8; size];
                    match file.read_at(&mut buf, offset) {
                        Ok(read) => {
                            buf.truncate(read);
                            reply.data(&buf);
                        }
                        Err(err) => {
                            if let Some(x) = xact_reader {
                                x.invalidate(&rel);
                            }
                            error!(operation="read_handle", path=%rel.display(), offset, size, errno=err.raw_os_error().unwrap_or(EIO), error=%err, "fs_worker_task_failed");
                            ok = false;
                            reply.error(err.into());
                        }
                    }
                } else {
                    match overlay.read_range(&rel, offset, size) {
                        Ok(Some(bytes)) => reply.data(&bytes),
                        Ok(None) => {
                            error!(operation="read", path=%rel.display(), offset, size, errno=ENOENT, reason="path absent from overlay", "fs_worker_task_failed");
                            ok = false;
                            reply.error(Errno::ENOENT);
                        }
                        Err(err) => {
                            error!(operation="read", path=%rel.display(), offset, size, errno=EIO, error=%format_args!("{err:#}"), "fs_worker_task_failed");
                            ok = false;
                            reply.error(Errno::EIO);
                        }
                    }
                }
            }
            FsTask::Write {
                ticket,
                overlay,
                rel,
                offset,
                data,
                reply,
                handle,
            } => {
                // Wait for all preceding writes to complete (FIFO order)
                ticket.wait();

                let start_off = offset;
                if let Err(err) = overlay.write_at_handle(&rel, start_off, &data, handle.as_deref())
                {
                    error!(
                        operation = "write",
                        error = %format_args!("{err:#}"),
                        path = %rel.display(),
                        offset = start_off,
                        len = data.len(),
                        "fs_worker_write_overlay_failed"
                    );
                    reply.error(OverlayFs::err_from_anyhow(err));
                    metrics.record_task(false, start.elapsed().as_micros() as u64);
                    return;
                }

                debug!(path = %rel.display(), ino=ticket.ino, seq=ticket.seq, "WRITE decrement");
                reply.written(data.len() as u32);
            }
            FsTask::WalWrite {
                ticket,
                rel,
                offset,
                len,
                reply,
                wal_state,
                base_len,
                mode,
            } => {
                ticket.wait();

                {
                    let mut guard = wal_state.lock().unwrap();
                    let entry = guard.entry(rel.clone()).or_insert(WalFileState {
                        logical_size: base_len,
                        mode,
                        present: true,
                    });
                    entry.present = true;
                    entry.mode = if entry.mode == 0 { mode } else { entry.mode };
                    let end = offset.saturating_add(len as u64);
                    entry.logical_size = entry.logical_size.max(base_len).max(end);
                }

                reply.written(len as u32);
            }
            FsTask::Fsync {
                ticket,
                overlay,
                rel,
                datasync,
                reply,
            } => {
                // Wait for all preceding operations to complete (FIFO order)
                ticket.wait();

                if let Err(err) = overlay.fsync_path(&rel, datasync) {
                    error!(operation="fsync", path=%rel.display(), ino=ticket.ino, seq=ticket.seq, datasync, error=%format_args!("{err:#}"), "fs_worker_task_failed");
                    ok = false;
                    reply.error(OverlayFs::err_from_anyhow(err));
                } else {
                    reply.ok();
                }
            }
        }

        let elapsed_us = start.elapsed().as_micros() as u64;
        metrics.record_task(ok, elapsed_us);
    }
}

struct FsWorkerPool {
    tx: Sender<FsTask>,
    _rx: Receiver<FsTask>,
    metrics: Arc<FsWorkerMetricsInner>,
}

fn default_threads(cpus: usize) -> (usize, usize) {
    (cpus.min(4), cpus.min(8))
}

impl FsWorkerPool {
    fn new() -> Self {
        let workers = std::env::var("PBKFS_FS_WORKERS")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|v| *v > 0)
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| default_threads(n.get()).1)
                    .unwrap_or(4)
            });
        let queue_capacity = std::env::var("PBKFS_FS_QUEUE")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(workers * 32);

        let (tx, rx) = bounded::<FsTask>(queue_capacity);
        let shared_rx = rx.clone();
        let metrics = Arc::new(FsWorkerMetricsInner::default());

        for idx in 0..workers {
            let worker_rx = shared_rx.clone();
            let metrics = metrics.clone();
            std::thread::Builder::new()
                .name(format!("pbkfs-fs-worker-{idx}"))
                .spawn(move || {
                    for task in worker_rx {
                        let result = panic::catch_unwind(AssertUnwindSafe(|| {
                            FsTask::run(task, &metrics);
                        }));
                        metrics.decrement_queued();
                        if let Err(panic) = result {
                            metrics.record_task(false, 0);
                            error!(
                                target = "pbkfs::fs_worker",
                                ?panic,
                                "fs_worker_task_panicked"
                            );
                        }
                    }
                })
                .expect("failed to spawn fs worker thread");
        }

        Self {
            tx,
            _rx: rx,
            metrics,
        }
    }

    fn submit(&self, task: FsTask) {
        self.metrics.increment_queued();
        match self.tx.try_send(task) {
            Ok(()) => {}
            Err(TrySendError::Full(task)) => {
                self.metrics.record_rejected();
                FsTask::run(task, &self.metrics);
                self.metrics.decrement_queued();
            }
            Err(TrySendError::Disconnected(task)) => {
                FsTask::run(task, &self.metrics);
                self.metrics.decrement_queued();
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BackgroundLimits {
    max: u16,
    threshold: u16,
}

impl BackgroundLimits {
    const DEFAULT: Self = Self {
        max: 64,
        threshold: 48,
    };

    fn new(max: u16, threshold: Option<u16>) -> Result<Self> {
        let threshold = threshold.unwrap_or_else(|| ((u32::from(max) * 3 / 4) as u16).max(1));
        anyhow::ensure!(
            threshold <= max,
            "PBKFS_FUSE_CONGESTION_THRESHOLD={threshold} exceeds PBKFS_FUSE_MAX_BACKGROUND={max}"
        );
        Ok(Self { max, threshold })
    }

    pub(crate) fn from_env() -> Result<Self> {
        fn read(key: &str) -> Result<Option<u16>> {
            let Some(value) = std::env::var_os(key) else {
                return Ok(None);
            };
            let parsed = value
                .to_str()
                .and_then(|s| s.parse::<std::num::NonZeroU16>().ok())
                .ok_or_else(|| {
                    anyhow::anyhow!("{key}={value:?}: expected an integer in 1..=65535")
                })?;
            Ok(Some(parsed.get()))
        }

        Self::new(
            read("PBKFS_FUSE_MAX_BACKGROUND")?.unwrap_or(Self::DEFAULT.max),
            read("PBKFS_FUSE_CONGESTION_THRESHOLD")?,
        )
    }
}

type StatEntry = (FileAttr, bool, Option<(u64, u64)>);

// One read-only diff descriptor per mount. The namespace guard orders
// reuse against replacement; the first open after invalidation never sets
// KEEP_CACHE. The kernel owns the page cache, not transaction visibility.
#[derive(Default)]
struct XactReader {
    slot: parking_lot::Mutex<Option<(u64, Arc<File>)>>,
}
impl XactReader {
    fn eligible(rel: &Path) -> bool {
        rel.parent() == Some(Path::new("pg_xact"))
    }
    fn reuse(&self, rel: &Path, ino: u64) -> Option<Arc<File>> {
        if !Self::eligible(rel) {
            return None;
        }
        self.slot
            .lock()
            .as_ref()
            .filter(|(id, _)| *id == ino)
            .map(|(_, file)| file.clone())
    }
    fn invalidate(&self, rel: &Path) {
        if rel.starts_with("pg_xact") {
            self.slot.lock().take();
        }
    }
    fn open(&self, path: &Path, ino: u64, id: (u64, u64)) -> io::Result<Arc<File>> {
        let file = Arc::new(File::open(path)?);
        let meta = file.metadata()?;
        if (meta.dev(), meta.ino()) != id {
            return Err(io::Error::from_raw_os_error(libc::ESTALE));
        }
        *self.slot.lock() = Some((ino, file.clone()));
        Ok(file)
    }
}

#[test]
fn xact_cache_only_reuses_live_diff_readers() -> io::Result<()> {
    let d = tempfile::tempdir()?;
    let p = d.path().join("data");
    let rel = Path::new("pg_xact/ABC");
    let cache = XactReader::default();
    fs::write(&p, b"old")?;
    let meta = fs::metadata(&p)?;
    let old = (meta.dev(), meta.ino());
    let reader = cache.open(&p, 42, old)?;
    assert!(Arc::ptr_eq(&reader, &cache.reuse(rel, 42).unwrap()));
    assert!(cache.reuse(rel, 43).is_none());
    assert!(cache.reuse(Path::new("pg_xact/dir/ABC"), 42).is_none());
    assert!(cache.reuse(Path::new("pg_wal/ABC"), 42).is_none());
    cache.invalidate(rel);
    fs::remove_file(&p)?;
    fs::write(&p, b"new")?;
    assert_eq!(
        cache.open(&p, 42, old).unwrap_err().raw_os_error(),
        Some(libc::ESTALE)
    );
    assert!(cache.reuse(rel, 42).is_none());
    let mut buf = [0; 3];
    reader.read_exact_at(&mut buf, 0)?;
    assert_eq!(&buf, b"old");
    Ok(())
}

pub struct OverlayFs {
    xact_reader: Arc<XactReader>,
    overlay: Overlay,
    background: BackgroundLimits,
    no_wal: bool,
    paths: Mutex<HashMap<u64, PathBuf>>,  // ino -> rel path
    inodes: Mutex<HashMap<PathBuf, u64>>, // rel path -> ino
    next_ino: Mutex<u64>,
    handles: Mutex<HashMap<u64, OpenHandle>>, // fh -> handle
    next_fh: AtomicU64,
    open_counts: Mutex<HashMap<u64, usize>>,
    detached: Mutex<HashMap<u64, Detached>>,
    // Shared admission pins names through publication. Handle tables and
    // lookups have their own locks. Only namespace changes, first copy-up
    // and operations that drain an inode require exclusive admission.
    namespace: parking_lot::RwLock<()>,
    reads: Arc<PendingOps>,
    stats: MountStats,
    pending_ops: PendingOps,
    worker_pool: FsWorkerPool,
    wal_state: Arc<Mutex<HashMap<PathBuf, WalFileState>>>,
}

impl OverlayFs {
    pub fn new(overlay: Overlay) -> (Self, MountStats) {
        Self::with_limits(overlay, BackgroundLimits::DEFAULT)
    }

    fn with_limits(overlay: Overlay, background: BackgroundLimits) -> (Self, MountStats) {
        let mut paths = HashMap::new();
        let mut inodes = HashMap::new();
        paths.insert(1, PathBuf::from(""));
        inodes.insert(PathBuf::from(""), 1);
        let pending_ops = PendingOps::new();
        let worker_pool = FsWorkerPool::new();
        let stats = MountStats::new(worker_pool.metrics.clone());
        let no_wal = overlay.no_wal();
        let fs = Self {
            xact_reader: Arc::new(XactReader::default()),
            overlay,
            background,
            no_wal,
            paths: Mutex::new(paths),
            inodes: Mutex::new(inodes),
            next_ino: Mutex::new(2),
            handles: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(2),
            open_counts: Mutex::default(),
            detached: Mutex::default(),
            namespace: parking_lot::RwLock::new(()),
            reads: Arc::new(PendingOps::new()),
            stats: stats.clone(),
            pending_ops,
            worker_pool,
            wal_state: Arc::new(Mutex::new(HashMap::new())),
        };
        (fs, stats)
    }

    fn err_code(err: io::Error) -> Errno {
        err.into()
    }

    fn err_from_anyhow(err: AnyhowError) -> Errno {
        match err.downcast::<io::Error>() {
            Ok(io_err) => Self::err_code(io_err),
            Err(_) => Errno::EIO,
        }
    }

    fn rel_for(&self, ino: u64) -> Option<PathBuf> {
        self.paths.lock().unwrap().get(&ino).cloned()
    }

    fn move_inode(&self, from: &Path, to: &Path) {
        let mut inodes = self.inodes.lock().unwrap();
        let mut paths = self.paths.lock().unwrap();
        if let Some(ino) = inodes.remove(from) {
            paths.insert(ino, to.to_path_buf());
            inodes.insert(to.to_path_buf(), ino);
        }
    }

    fn insert_handle(&self, ino: u64, fh: u64, handle: OpenHandle) {
        *self.open_counts.lock().unwrap().entry(ino).or_default() += 1;
        self.handles.lock().unwrap().insert(fh, handle);
        self.stats.incr_handles_open();
    }

    fn remove_handle(&self, ino: u64, fh: u64) {
        if self.handles.lock().unwrap().remove(&fh).is_none() {
            return;
        }
        let mut counts = self.open_counts.lock().unwrap();
        if let Some(n) = counts.get_mut(&ino) {
            *n -= 1;
            if *n == 0 {
                counts.remove(&ino);
                self.detached.lock().unwrap().remove(&ino);
            }
        }
        self.stats.decr_handles_open();
    }

    fn take_handle_file(&self, fh: u64) -> Option<OpenHandle> {
        self.handles.lock().unwrap().get(&fh).cloned()
    }

    fn get_or_insert_ino(&self, rel: &Path) -> u64 {
        // Hold inodes lock for entire operation to prevent race condition
        let mut inodes = self.inodes.lock().unwrap();
        if let Some(id) = inodes.get(rel).copied() {
            return id;
        }
        // Not found - allocate new ino while still holding inodes lock
        let mut next = self.next_ino.lock().unwrap();
        let ino = *next;
        *next += 1;
        drop(next);
        self.paths.lock().unwrap().insert(ino, rel.to_path_buf());
        inodes.insert(rel.to_path_buf(), ino);
        ino
    }

    fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    fn invalidate_path_caches(&self, rel: &Path) {
        self.overlay.invalidate_cache(rel);
    }

    fn log_handle_snapshot(&self) {
        let overlay_metrics = self.overlay.metrics();
        let stats = self.stats.snapshot();
        let snapshot = crate::logging::OverlayIoSnapshot {
            cache_hits: overlay_metrics.cache_hits,
            cache_misses: overlay_metrics.cache_misses,
            handle_hits: stats.handle_hits,
            handle_misses: stats.handle_misses,
            bypassed_by_design: stats.bypassed_by_design,
            handles_open: stats.handles_open,
            delta_patch_count: overlay_metrics.delta_patch_count,
            delta_full_count: overlay_metrics.delta_full_count,
            delta_patch_avg_size: overlay_metrics.delta_patch_avg_size,
            delta_patch_max_size: overlay_metrics.delta_patch_max_size,
            delta_bitmaps_loaded: overlay_metrics.delta_bitmaps_loaded,
            delta_bitmaps_total_bytes: overlay_metrics.delta_bitmaps_total_bytes,
            delta_punch_holes: overlay_metrics.delta_punch_holes,
            delta_punch_hole_failures: overlay_metrics.delta_punch_hole_failures,
        };
        crate::logging::log_overlay_io_metrics(snapshot);
    }

    // Reserve sidecars even before the first write, so a client cannot
    // pre-create a file that the overlay would later use as delta storage.
    fn is_private_name(&self, parent: &Path, name: &OsStr) -> bool {
        if name.as_encoded_bytes().starts_with(b".wh.")
            || (parent.as_os_str().is_empty()
                && self.overlay.backup_source().hides(Path::new(name)))
        {
            return true;
        }
        let Some(name) = name.to_str() else {
            return false;
        };
        let temporary = |prefix| {
            name.strip_prefix(prefix)
                .is_some_and(|id| id.len() == 36 && uuid::Uuid::parse_str(id).is_ok())
        };
        if temporary(".pbkfs-truncate-")
            || (parent.as_os_str().is_empty() && temporary(".pbkfs-unlinked-"))
        {
            return true;
        }
        match name.rsplit_once('.') {
            Some((stem, "patch" | "full" | "pbkfs-truncate0")) => {
                !stem.is_empty() && self.overlay.is_pg_datafile(&parent.join(stem))
            }
            _ => false,
        }
    }

    fn child_rel(&self, parent: u64, name: &OsStr) -> Option<PathBuf> {
        let parent = self.rel_for(parent)?;
        (!self.is_private_name(&parent, name)).then(|| parent.join(name))
    }

    fn whiteout_rel(&self, rel: &Path) -> Option<PathBuf> {
        let name = rel.file_name()?;
        let mut whiteout = std::ffi::OsString::from(".wh.");
        whiteout.push(name);
        // A valid long name can have no representable Linux whiteout.
        if whiteout.len() > libc::NAME_MAX as usize
            || self.overlay.diff_root().join(rel).as_os_str().len() + 4 >= libc::PATH_MAX as usize
        {
            return None;
        }
        let parent = rel.parent().unwrap_or(Path::new(""));
        Some(parent.join(whiteout))
    }

    fn is_whiteouted(&self, rel: &Path) -> io::Result<bool> {
        match self.whiteout_rel(rel) {
            Some(w) => self.overlay.diff_root().join(w).try_exists(),
            None => Ok(false),
        }
    }

    // The caller holds namespace.read() and has already handled detached files.
    // A live relation was checked at open/create. Unlink and rename take the
    // write lock and retire or move its inode before hiding the old name.
    fn hidden_for_io(&self, ino: u64, rel: &Path, is_relation: bool) -> io::Result<bool> {
        if (is_relation || XactReader::eligible(rel))
            && self.open_counts.lock().unwrap().contains_key(&ino)
        {
            return Ok(false);
        }
        self.is_whiteouted(rel)
    }

    fn create_new_name(&self, rel: &Path) -> io::Result<()> {
        // A newly created relation must not inherit the deleted backup's EOF,
        // pages or patch dictionary, even after a remount.
        if self.overlay.is_pg_datafile(rel) && self.is_whiteouted(rel)? {
            self.overlay
                .truncate_pg_datafile(rel, 0)
                .map_err(|err| io::Error::from_raw_os_error(Self::err_from_anyhow(err).code()))?;
        }
        self.clear_whiteout(rel)
    }

    fn clear_whiteout(&self, rel: &Path) -> io::Result<()> {
        if let Some(wh_rel) = self.whiteout_rel(rel) {
            let wh_path = self.overlay.diff_root().join(wh_rel);
            if wh_path.try_exists()? {
                fs::remove_file(wh_path)?;
            }
        }
        Ok(())
    }

    fn create_whiteout(&self, rel: &Path) -> io::Result<()> {
        if let Some(wh_rel) = self.whiteout_rel(rel) {
            let wh_path = self.overlay.diff_root().join(wh_rel);
            if let Some(parent) = wh_path.parent() {
                fs::create_dir_all(parent)?;
            }
            // The caller checked visibility under the namespace write lock.
            // Never probe the old name again after unlink or rename.
            File::create_new(wh_path)?;
        }
        Ok(())
    }

    fn ensure_parent_dirs(&self, rel: &Path) -> io::Result<()> {
        if let Some(parent) = rel.parent() {
            fs::create_dir_all(self.overlay.diff_root().join(parent))?;
        }
        Ok(())
    }

    fn ensure_diff_copy(&self, rel: &Path) -> io::Result<()> {
        if self.overlay.is_pg_datafile(rel) {
            // Datafiles use delta storage; copy-up of whole files defeats dedup.
            return Ok(());
        }
        self.overlay
            .ensure_copy_up(rel)
            .map_err(|err| io::Error::from_raw_os_error(Self::err_from_anyhow(err).code()))
    }

    fn is_pg_wal_dir(rel: &Path) -> bool {
        rel == Path::new("pg_wal")
    }

    fn is_pg_wal_child(rel: &Path) -> bool {
        rel.parent() == Some(Path::new("pg_wal"))
    }

    fn wal_state_get(&self, rel: &Path) -> Option<WalFileState> {
        self.wal_state.lock().unwrap().get(rel).cloned()
    }

    fn wal_state_upsert<F>(&self, rel: &Path, f: F)
    where
        F: FnOnce(Option<WalFileState>) -> WalFileState,
    {
        let mut guard = self.wal_state.lock().unwrap();
        let current = guard.get(rel).cloned();
        guard.insert(rel.to_path_buf(), f(current));
    }

    fn wal_state_mark_deleted(&self, rel: &Path) {
        self.wal_state_upsert(rel, |existing| WalFileState {
            present: false,
            logical_size: existing
                .as_ref()
                .map(|s| s.logical_size)
                .unwrap_or_else(|| self.wal_backing_len(rel)),
            mode: existing.as_ref().map(|s| s.mode).unwrap_or(0o600),
        });
    }

    fn wal_backing_len(&self, rel: &Path) -> u64 {
        self.overlay
            .logical_len_for(rel)
            .ok()
            .flatten()
            .or_else(|| {
                self.overlay
                    .find_layer_path(rel)
                    .and_then(|(path, _, _)| fs::symlink_metadata(path).ok().map(|m| m.len()))
            })
            .unwrap_or(0)
    }

    fn wal_default_mode(&self, rel: &Path) -> u32 {
        // Try base metadata; fallback to 0o600.
        let layer_roots = self.overlay.layer_roots();
        if let Some((root, _)) = layer_roots.first() {
            let path = root.join(rel);
            if let Ok(meta) = fs::symlink_metadata(&path) {
                return meta.mode() & 0o777;
            }
        }
        0o600
    }

    fn wal_attr_from_state(&self, rel: &Path, state: &WalFileState) -> FileAttr {
        let meta =
            self.overlay
                .find_layer_path(rel)
                .and_then(|(p, _, _)| fs::symlink_metadata(p).ok())
                .or_else(|| fs::symlink_metadata(self.overlay.diff_root().join(rel)).ok())
                .or_else(|| {
                    rel.parent().and_then(|parent| {
                        fs::symlink_metadata(self.overlay.diff_root().join(parent))
                            .ok()
                            .or_else(|| {
                                self.overlay.layer_roots().first().and_then(|(root, _)| {
                                    fs::symlink_metadata(root.join(parent)).ok()
                                })
                            })
                    })
                });

        let (perm, uid, gid, atime, mtime, ctime, blksize, blocks) = if let Some(m) = meta {
            (
                state.mode as u16,
                m.uid(),
                m.gid(),
                m.accessed().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
                m.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
                m.created().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
                m.blksize() as u32,
                m.blocks(),
            )
        } else {
            (
                state.mode as u16,
                0,
                0,
                std::time::SystemTime::UNIX_EPOCH,
                std::time::SystemTime::UNIX_EPOCH,
                std::time::SystemTime::UNIX_EPOCH,
                4096,
                0,
            )
        };

        FileAttr {
            ino: INodeNo(self.get_or_insert_ino(rel)),
            size: state.logical_size,
            blocks,
            atime,
            mtime,
            ctime,
            crtime: ctime,
            kind: FileType::RegularFile,
            perm,
            nlink: 1,
            uid,
            gid,
            rdev: 0,
            blksize,
            flags: 0,
        }
    }

    fn visible_dir_entries(&self, rel: &Path) -> io::Result<Vec<OsString>> {
        let mut names = HashSet::new();
        let diff_dir = self.overlay.diff_root().join(rel);
        // Both directory operations hold namespace.read() throughout enumeration.
        let mut hidden = HashSet::new();
        match probe(&diff_dir, |p| fs::read_dir(p)) {
            Ok(entries) => {
                for entry in entries {
                    let name = entry?.file_name();
                    if let Some(target) = name.as_bytes().strip_prefix(b".wh.") {
                        hidden.insert(OsStr::from_bytes(target).to_owned());
                    } else {
                        names.insert(name);
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(e),
        }
        self.overlay.backup_source().extend_dir(rel, &mut names)?;

        if self.no_wal && Self::is_pg_wal_dir(rel) {
            if let Ok(state) = self.wal_state.lock() {
                for (path, wal) in state.iter() {
                    if path.parent() == Some(rel) {
                        if wal.present {
                            if let Some(name) = path.file_name() {
                                names.insert(name.to_owned());
                            }
                        } else if let Some(name) = path.file_name() {
                            names.remove(name);
                        }
                    }
                }
            }
        }

        let mut sorted: Vec<OsString> = names
            .into_iter()
            .filter(|name| !hidden.contains(name) && !self.is_private_name(rel, OsStr::new(name)))
            .collect();
        sorted.sort();
        Ok(sorted)
    }

    fn needs_whiteout(&self, rel: &Path) -> Result<bool> {
        let backed = self.overlay.backup_source().lookup(rel)?.is_some();
        if backed && self.whiteout_rel(rel).is_none() {
            return Err(io::Error::from_raw_os_error(libc::ENAMETOOLONG).into());
        }
        Ok(backed)
    }

    fn stat_path(&self, rel: &Path) -> Result<Option<(FileAttr, bool)>> {
        Ok(self.stat_details(rel)?.map(|(attr, diff, _)| (attr, diff)))
    }
    fn stat_details(&self, rel: &Path) -> Result<Option<StatEntry>> {
        self.stat_entry(rel, false)
            .inspect_err(|err| error!(path = %rel.display(), error = ?err, "stat_failed"))
    }
    fn listed_attr(&self, rel: &Path) -> Result<Option<FileAttr>> {
        Ok(self.stat_entry(rel, true)?.map(|(attr, _, _)| attr))
    }
    fn stat_entry(&self, rel: &Path, checked_whiteout: bool) -> Result<Option<StatEntry>> {
        if !checked_whiteout && self.is_whiteouted(rel)? {
            return Ok(None);
        }

        // Attr cache disabled: the minor performance benefit (~1-5μs per stat)
        // is not worth the correctness risk from stale sizes after writes.
        // The write() handler invalidates cache BEFORE async worker completes,
        // creating a race where concurrent getattr can cache stale values.

        let source = self.overlay.backup_source();
        if source.hides(rel) {
            return Ok(None);
        }

        if self.no_wal && Self::is_pg_wal_child(rel) {
            if let Some(state) = self.wal_state_get(rel) {
                if !state.present {
                    return Ok(None);
                }
                let attr = self.wal_attr_from_state(rel, &state);
                return Ok(Some((attr, false, None)));
            }
        }

        // Prefer diff over base; if neither has the path but this looks like a
        // PostgreSQL datafile, let the overlay materialize an appropriate
        // backing file (including zero-length relations that existed without
        // any pages at backup time).
        let diff_candidate = self.overlay.diff_root().join(rel);
        let (meta, from_diff) = match probe(&diff_candidate, |p| fs::symlink_metadata(p)) {
            Ok(m) => {
                // The diff root always exists, but its umask must not dictate PGDATA permissions.
                if rel.as_os_str().is_empty() {
                    if let Some(attr) = self.overlay.native().and_then(|s| s.archive_attr(rel)) {
                        return self.archive_stat(rel, attr).map(Some);
                    }
                }
                (m, true)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => match source.lookup(rel)? {
                None => return Ok(None),
                Some(BackupEntry::Stored(meta)) => (meta, false),
                Some(BackupEntry::Archive(attr)) => return self.archive_stat(rel, attr).map(Some),
                Some(BackupEntry::MetadataOnlyRelation) => {
                    self.overlay.ensure_copy_up(rel)?;
                    (fs::symlink_metadata(&diff_candidate)?, true)
                }
            },
            Err(err) => return Err(err.into()),
        };

        // The regular-file handle reads only the selected layer. A longer
        // parent must not extend the reported EOF.
        // Relations have their own logical length across layers and deltas.
        let logical_size = if meta.is_symlink() && !from_diff && self.overlay.native().is_some() {
            self.native_size(rel, FileType::Symlink)?
        } else if meta.is_file() && self.overlay.native().is_some() {
            self.native_size(rel, FileType::RegularFile)?
        } else if meta.is_file() && self.overlay.is_pg_datafile(rel) {
            self.overlay.logical_len_for(rel)?.unwrap_or(meta.len())
        } else {
            meta.len()
        };

        let attr = self.file_attr(rel, &meta, logical_size);
        let id = (from_diff && meta.is_file() && XactReader::eligible(rel))
            .then(|| (meta.dev(), meta.ino()));
        Ok(Some((attr, from_diff, id)))
    }

    fn native_size(&self, rel: &Path, kind: FileType) -> Result<u64> {
        let size = match kind {
            FileType::RegularFile => self.overlay.logical_len_for(rel)?,
            FileType::Symlink => self
                .overlay
                .native()
                .and_then(|s| s.read_link(rel))
                .map(|target| target.as_os_str().len() as u64),
            FileType::Directory => Some(0),
            _ => None,
        };
        size.ok_or_else(|| io::Error::from_raw_os_error(EIO).into())
    }

    fn archive_stat(&self, rel: &Path, entry: ArchiveAttr) -> Result<StatEntry> {
        let size = self.native_size(rel, entry.kind)?;
        let mtime = Overlay::archive_mtime(entry.mtime)?;
        // SAFETY: these calls take no arguments and always return the effective IDs.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let attr = FileAttr {
            ino: INodeNo(self.get_or_insert_ino(rel)),
            size,
            blocks: size.div_ceil(512),
            atime: mtime,
            mtime,
            ctime: mtime,
            crtime: mtime,
            kind: entry.kind,
            perm: if rel.as_os_str().is_empty() {
                0o700
            } else {
                entry.mode as u16
            },
            nlink: if entry.kind == FileType::Directory {
                2
            } else {
                1
            },
            uid,
            gid,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        };
        Ok((attr, false, None))
    }

    fn file_attr(&self, rel: &Path, meta: &fs::Metadata, logical_size: u64) -> FileAttr {
        let file_type = meta.file_type();
        let kind = if file_type.is_dir() {
            FileType::Directory
        } else if file_type.is_file() {
            FileType::RegularFile
        } else if file_type.is_symlink() {
            FileType::Symlink
        } else {
            FileType::RegularFile
        };

        FileAttr {
            ino: INodeNo(self.get_or_insert_ino(rel)),
            size: logical_size,
            blocks: meta.blocks(),
            atime: meta.accessed().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
            mtime: meta.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
            ctime: meta.created().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
            crtime: meta.created().unwrap_or(std::time::SystemTime::UNIX_EPOCH),
            kind,
            perm: meta.mode() as u16,
            nlink: meta.nlink() as u32,
            uid: meta.uid(),
            gid: meta.gid(),
            rdev: 0,
            blksize: meta.blksize() as u32,
            flags: 0,
        }
    }
}

// FUSE callbacks consume the reply on error and cannot use `?` directly.
macro_rules! reply_try {
    ($reply:ident, $op:expr) => {
        match $op {
            Ok(value) => value,
            Err(err) => {
                error!(error = ?err, operation = stringify!($op), "filesystem_lookup_failed");
                $reply.error(Self::err_from_anyhow(err));
                return;
            }
        }
    };
}

impl Filesystem for OverlayFs {
    fn init(&mut self, _req: &Request, config: &mut fuser::KernelConfig) -> io::Result<()> {
        config
            .set_max_background(self.background.max)
            .map_err(|min| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("FUSE max_background must be at least {min}"),
                )
            })?;
        config
            .set_congestion_threshold(self.background.threshold)
            .map_err(|min| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("FUSE congestion_threshold must be at least {min}"),
                )
            })?;
        Ok(())
    }

    fn lookup(&self, _req: &Request, INodeNo(parent): INodeNo, name: &OsStr, reply: ReplyEntry) {
        let _namespace = self.namespace.read();
        let rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        match reply_try!(reply, self.stat_path(&rel)) {
            Some((attr, _)) => reply.entry(&attr_ttl(&rel), &attr, GENERATION),
            None => reply.error(Errno::ENOENT),
        };
    }

    fn forget(&self, _req: &Request, _ino: INodeNo, _nlookup: u64) {
        // `FORGET` releases lookup references, not necessarily active file
        // handles or worker-pool operations. Keep PendingOps state so queued
        // writes/fsyncs can still notify waiters for this inode.
    }

    fn readlink(&self, _req: &Request, INodeNo(ino): INodeNo, reply: ReplyData) {
        let _namespace = self.namespace.read();
        let Some(rel) = self.rel_for(ino) else {
            reply.error(Errno::ENOENT);
            return;
        };
        let Some(source) = self.overlay.native() else {
            reply.error(Errno::ENOSYS);
            return;
        };
        match (
            reply_try!(reply, self.stat_path(&rel)),
            source.read_link(&rel),
        ) {
            (Some((attr, false)), Some(target)) if attr.kind == FileType::Symlink => {
                reply.data(target.as_os_str().as_bytes())
            }
            (None, _) => reply.error(Errno::ENOENT),
            _ => reply.error(Errno::EINVAL),
        }
    }

    fn getattr(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        _fh: Option<FileHandle>,
        reply: ReplyAttr,
    ) {
        let _namespace = self.namespace.read();
        if let Some(old) = self.detached.lock().unwrap().get(&ino) {
            reply.attr(&Duration::ZERO, &old.attr);
            return;
        }
        // Wait for pending writes to complete before getting attributes
        self.pending_ops.wait_barrier(ino);

        let Some(rel) = self.rel_for(ino) else {
            reply.error(Errno::ENOENT);
            return;
        };
        match reply_try!(reply, self.stat_path(&rel)) {
            Some((attr, _)) => reply.attr(&attr_ttl(&rel), &attr),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn open(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        OpenFlags(flags): OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        let write_intent = (flags & libc::O_ACCMODE) != libc::O_RDONLY
            || (flags & (libc::O_TRUNC | libc::O_CREAT)) != 0;
        let shared = self.namespace.read();
        let Some(mut rel) = self.rel_for(ino) else {
            reply.error(Errno::ENOENT);
            return;
        };
        // Copy-up must not expose an incomplete file to a concurrent open.
        // Re-resolve the inode after releasing shared admission: it may have
        // been renamed or unlinked while waiting for exclusive access.
        let _exclusive;
        let virtual_wal = self.no_wal && Self::is_pg_wal_child(&rel);
        if write_intent
            && (XactReader::eligible(&rel)
                || (!self.overlay.is_pg_datafile(&rel)
                    && !virtual_wal
                    && !self.overlay.diff_root().join(&rel).exists()))
        {
            drop(shared);
            _exclusive = self.namespace.write();
            let Some(current) = self.rel_for(ino) else {
                reply.error(Errno::ENOENT);
                return;
            };
            rel = current;
        }
        if write_intent {
            self.xact_reader.invalidate(&rel);
        }
        // Do not skip the pending-write barrier, logical handle registration
        // or the detached-inode checks. Only the pathname probes are elided.
        let reused = if write_intent {
            None
        } else {
            self.xact_reader.reuse(&rel, ino)
        };
        let identity = if reused.is_some() {
            None
        } else if let Some((_, _, id)) = reply_try!(reply, self.stat_details(&rel)) {
            id
        } else {
            self.xact_reader.invalidate(&rel);
            reply.error(Errno::ENOENT);
            return;
        };
        // All relation mutations go through this mount, including writes on
        // O_RDWR handles. Preserve clean pages when another backend opens it.
        let mut open_flags = if self.overlay.is_pg_datafile(&rel) {
            FopenFlags::FOPEN_KEEP_CACHE
        } else {
            FopenFlags::empty()
        };
        // Wait for pending writes to complete before opening the file
        debug!(path = %rel.display(), ino, flags, "OPEN wait_barrier start");
        let barrier = self.pending_ops.wait_barrier(ino);
        debug!(path = %rel.display(), ino, barrier, "OPEN wait_barrier done");

        let mut file = None;
        let mut from_diff = false;
        let is_wal = self.no_wal && Self::is_pg_wal_child(&rel);

        if let Some(reader) = reused {
            file = Some(reader);
            from_diff = true;
            open_flags = FopenFlags::FOPEN_KEEP_CACHE;
        } else if is_wal {
            // Virtual WAL: never copy up or open backing handles.
        } else if write_intent {
            if let Err(err) = self.ensure_diff_copy(&rel) {
                reply.error(Self::err_code(err));
                return;
            }
            // For pg_datafile, do NOT create a file handle even for write intent.
            // Reads must go through overlay.read_range() to correctly handle sparse
            // diff files. Writes will open the diff file on-demand in FsTask::Write.
            if !self.overlay.is_pg_datafile(&rel) {
                let path = self.overlay.diff_root().join(&rel);
                match OpenOptions::new().read(true).write(true).open(&path) {
                    Ok(f) => {
                        file = Some(Arc::new(f));
                        from_diff = true;
                    }
                    Err(err) => {
                        reply.error(Self::err_code(err));
                        return;
                    }
                }
            }
        } else if !self.overlay.is_pg_datafile(&rel) {
            // Only ordinary files use a direct read handle. Relations always
            // read through the overlay, including sparse and inherited pages.
            let diff_path = self.overlay.diff_root().join(&rel);
            if let Some(id) = identity {
                match self.xact_reader.open(&diff_path, ino, id) {
                    Ok(reader) => {
                        file = Some(reader);
                        from_diff = true;
                    }
                    Err(err) => {
                        self.xact_reader.invalidate(&rel);
                        reply.error(Self::err_code(err));
                        return;
                    }
                }
            } else if reply_try!(
                reply,
                probe(&diff_path, Path::try_exists).map_err(AnyhowError::from)
            ) {
                if let Ok(f) = probe(&diff_path, |p| File::open(p)) {
                    file = Some(Arc::new(f));
                    from_diff = true;
                }
            } else {
                match self.overlay.try_layer_path(&rel) {
                    Ok(Some((base_path, _, _))) => {
                        if let Ok(f) = probe(&base_path, |p| File::open(p)) {
                            file = Some(Arc::new(f));
                        }
                    }
                    Ok(None) => (),
                    Err(err) => {
                        reply.error(Self::err_code(err));
                        return;
                    }
                }
            }
        }

        let fh = self.alloc_fh();
        self.insert_handle(ino, fh, OpenHandle { file, from_diff });

        reply.opened(FileHandle(fh), open_flags);
    }

    fn read(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        FileHandle(fh): FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let _namespace = self.namespace.read();
        if let Some(old) = self.detached.lock().unwrap().get_mut(&ino) {
            match old.read(&self.overlay, offset, size) {
                Ok(bytes) => reply.data(&bytes),
                Err(e) => reply.error(Self::err_from_anyhow(e)),
            }
            return;
        }
        let rel = match self.rel_for(ino) {
            Some(p) => p,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        let is_datafile = self.overlay.is_pg_datafile(&rel);
        if reply_try!(
            reply,
            self.hidden_for_io(ino, &rel, is_datafile)
                .map_err(AnyhowError::from)
        ) {
            reply.error(Errno::ENOENT);
            return;
        }

        // Wait for pending writes to complete before reading
        self.pending_ops.wait_barrier(ino);

        let off = offset;
        let is_wal = self.no_wal && Self::is_pg_wal_child(&rel);
        let bypassed_by_design = is_datafile || is_wal;
        let handle = if bypassed_by_design {
            None
        } else {
            self.take_handle_file(fh).and_then(|h| h.file.clone())
        };
        let total = if bypassed_by_design {
            self.stats.incr_handle_bypassed_by_design();
            self.stats
                .inner
                .handle_bypassed_by_design
                .load(Ordering::Relaxed)
        } else if handle.is_some() {
            self.stats.incr_handle_hit();
            self.stats.inner.handle_hits.load(Ordering::Relaxed)
        } else {
            self.stats.incr_handle_miss();
            self.stats.inner.handle_misses.load(Ordering::Relaxed)
        };
        if total % 256 == 0 {
            self.log_handle_snapshot();
        }

        let rel_for_task = rel.clone();
        let wal_state = if is_wal {
            self.wal_state_get(&rel_for_task)
        } else {
            None
        };

        let task = FsTask::Read {
            ticket: ReadTicket(self.reads.clone(), ino, self.reads.increment(ino)),
            overlay: self.overlay.clone(),
            rel: rel_for_task,
            offset: off,
            size: size as usize,
            reply,
            handle,
            xact_reader: XactReader::eligible(&rel).then(|| self.xact_reader.clone()),
            wal_state,
        };
        self.worker_pool.submit(task);
    }

    fn write(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        FileHandle(fh): FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let shared = self.namespace.read();
        let _exclusive;
        let mut current = self.rel_for(ino);
        // A writer must invalidate the slot before any subsequent open can
        // reuse it. Keep this exclusion through publication of its ticket.
        if current.as_deref().is_some_and(XactReader::eligible) {
            drop(shared);
            _exclusive = self.namespace.write();
            current = self.rel_for(ino);
        }
        if let Some(old) = self.detached.lock().unwrap().get_mut(&ino) {
            match old.write(&self.overlay, offset, data) {
                Ok(()) => reply.written(data.len() as u32),
                Err(e) => reply.error(Self::err_from_anyhow(e)),
            }
            return;
        }
        let rel = match current {
            Some(p) => p,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);
        let is_datafile = self.overlay.is_pg_datafile(&rel);
        if reply_try!(
            reply,
            self.hidden_for_io(ino, &rel, is_datafile)
                .map_err(AnyhowError::from)
        ) {
            reply.error(Errno::ENOENT);
            return;
        }

        let is_wal = self.no_wal && Self::is_pg_wal_child(&rel);

        // For pg datafiles we skip upfront copy-up: delta slots are written via Overlay::write_at.
        // For other files we keep the existing fast path with an already opened diff file.
        let mut handle_arc: Option<Arc<File>> = None;
        if !is_datafile && !is_wal {
            let mut handles = self.handles.lock().unwrap();
            if let Some(entry) = handles.get_mut(&fh) {
                if entry.file.is_none() || !entry.from_diff {
                    if let Err(err) = self.ensure_diff_copy(&rel) {
                        reply.error(Self::err_code(err));
                        return;
                    }
                    let path = self.overlay.diff_root().join(&rel);
                    match OpenOptions::new().read(true).write(true).open(&path) {
                        Ok(f) => {
                            entry.file = Some(Arc::new(f));
                            entry.from_diff = true;
                        }
                        Err(err) => {
                            reply.error(Self::err_code(err));
                            return;
                        }
                    }
                }
                handle_arc = entry.file.clone();
            }
        }

        // Keep cache for PostgreSQL datafiles: Overlay::record_write tracks
        // materialized/max_written_end, and a bulk invalidation breaks
        // logical_len calculation and leads to EOF on new pages.
        if !self.overlay.is_pg_datafile(&rel) {
            self.invalidate_path_caches(&rel);
        }

        self.pending_ops.publish(ino, |ticket| {
            let task = if is_wal {
                let base_len = self.wal_backing_len(&rel);
                let mode = self.wal_default_mode(&rel);
                FsTask::WalWrite { ticket, rel, offset, len: data.len(), reply,
                    wal_state: self.wal_state.clone(), base_len, mode }
            } else {
                debug!(path = %rel.display(), ino, seq=ticket.seq, offset, len = data.len(), "WRITE increment");
                FsTask::Write { ticket, overlay:self.overlay.clone(), rel, offset,
                    data: data.to_vec(), reply, handle: handle_arc }
            };
            self.worker_pool.submit(task);
        });
    }

    fn release(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        FileHandle(fh): FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let _namespace = self.namespace.read();
        self.remove_handle(ino, fh);
        reply.ok();
    }

    fn readdir(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let _namespace = self.namespace.read();
        let rel = match self.rel_for(ino) {
            Some(p) => p,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let mut entries = Vec::new();
        entries.push((ino, FileType::Directory, OsString::from(".")));
        let parent_ino = if rel.as_os_str().is_empty() {
            ino
        } else {
            let parent = rel.parent().unwrap_or(Path::new(""));
            self.get_or_insert_ino(parent)
        };
        entries.push((parent_ino, FileType::Directory, OsString::from("..")));

        let names = match self.visible_dir_entries(&rel) {
            Ok(n) => n,
            Err(err) => {
                reply.error(Self::err_code(err));
                return;
            }
        };

        for name in names {
            let child_rel = if rel.as_os_str().is_empty() {
                PathBuf::from(&name)
            } else {
                rel.join(&name)
            };
            if let Some(attr) = reply_try!(reply, self.listed_attr(&child_rel)) {
                entries.push((attr.ino.0, attr.kind, name));
            }
        }

        for (i, (ino, kind, name)) in entries.into_iter().enumerate().skip(offset as usize) {
            if reply.add(INodeNo(ino), (i + 1) as u64, kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn readdirplus(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let _namespace = self.namespace.read();
        let rel = match self.rel_for(ino) {
            Some(p) => p,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let names = match self.visible_dir_entries(&rel) {
            Ok(n) => n,
            Err(err) => {
                reply.error(Self::err_code(err));
                return;
            }
        };

        // Keep the two dot offsets reserved, even if a parent disappears.
        let parent = rel.parent().unwrap_or(Path::new(""));
        let dots = [(".", rel.as_path()), ("..", parent)];
        for (i, (name, path)) in dots.into_iter().enumerate().skip(offset as usize) {
            if let Some((attr, _)) = reply_try!(reply, self.stat_path(path)) {
                if reply.add(attr.ino, (i + 1) as u64, name, &TTL, &attr, GENERATION) {
                    reply.ok();
                    return;
                }
            }
        }
        let mut next = 2;
        for name in names {
            let Some(attr) = reply_try!(reply, self.listed_attr(&rel.join(&name))) else {
                continue;
            };
            next += 1;
            if next > offset && reply.add(attr.ino, next, name, &TTL, &attr, GENERATION) {
                break;
            }
        }
        reply.ok();
    }

    fn create(
        &self,
        _req: &Request,
        INodeNo(parent): INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        _flags: i32,
        _kill_suid_gid: bool,
        _owner: fuser::Owner,
        reply: ReplyCreate,
    ) {
        let _namespace = self.namespace.write();
        let rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);

        if let Err(err) = self.create_new_name(&rel) {
            reply.error(Self::err_code(err));
            return;
        }
        if self.no_wal && Self::is_pg_wal_child(&rel) {
            self.wal_state_upsert(&rel, |_| WalFileState {
                logical_size: 0,
                mode: mode & 0o777,
                present: true,
            });
            let ino = self.get_or_insert_ino(&rel);
            let fh = self.alloc_fh();
            self.insert_handle(
                ino,
                fh,
                OpenHandle {
                    file: None,
                    from_diff: false,
                },
            );
            match reply_try!(reply, self.stat_path(&rel)) {
                Some((attr, _)) => {
                    reply.created(&TTL, &attr, GENERATION, FileHandle(fh), FopenFlags::empty())
                }
                None => reply.error(Errno::ENOENT),
            }
        } else {
            if let Err(err) = self.ensure_parent_dirs(&rel) {
                reply.error(Self::err_code(err));
                return;
            }

            let path = self.overlay.diff_root().join(&rel);
            let mut opts = OpenOptions::new();
            opts.create(true).write(true).read(true).truncate(true);
            match opts.open(&path) {
                Ok(file) => {
                    let _ = file.set_permissions(PermissionsExt::from_mode(mode & 0o777));
                    // A new file has no inherited pages. Do not resolve its
                    // source or re-read a truncate marker after creating it.
                    let meta = reply_try!(reply, file.metadata().map_err(AnyhowError::from));
                    let attr = self.file_attr(&rel, &meta, 0);
                    let fh = self.alloc_fh();
                    self.insert_handle(
                        attr.ino.0,
                        fh,
                        OpenHandle {
                            file: Some(Arc::new(file)),
                            from_diff: true,
                        },
                    );
                    reply.created(&TTL, &attr, GENERATION, FileHandle(fh), FopenFlags::empty());
                }
                Err(err) => reply.error(Self::err_code(err)),
            }
        }
    }

    fn mknod(
        &self,
        _req: &Request,
        INodeNo(parent): INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        _rdev: u32,
        _owner: fuser::Owner,
        reply: ReplyEntry,
    ) {
        let _namespace = self.namespace.write();
        // Only regular files are supported for now.
        let file_type = mode & libc::S_IFMT;
        if !(file_type == 0 || file_type == libc::S_IFREG) {
            reply.error(Errno::EACCES);
            return;
        }

        let rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);

        if let Err(err) = self.create_new_name(&rel) {
            reply.error(Self::err_code(err));
            return;
        }
        if self.no_wal && Self::is_pg_wal_child(&rel) {
            self.wal_state_upsert(&rel, |_| WalFileState {
                logical_size: 0,
                mode: mode & 0o777,
                present: true,
            });
            match reply_try!(reply, self.stat_path(&rel)) {
                Some((attr, _)) => reply.entry(&TTL, &attr, GENERATION),
                None => reply.error(Errno::ENOENT),
            }
            return;
        }

        if let Err(err) = self.ensure_parent_dirs(&rel) {
            reply.error(Self::err_code(err));
            return;
        }

        let path = self.overlay.diff_root().join(&rel);
        match File::create(&path) {
            Ok(file) => {
                let _ = file.set_permissions(PermissionsExt::from_mode(mode & 0o777));
                let meta = reply_try!(reply, file.metadata().map_err(AnyhowError::from));
                let attr = self.file_attr(&rel, &meta, 0);
                reply.entry(&TTL, &attr, GENERATION);
            }
            Err(err) => reply.error(Self::err_code(err)),
        }
    }

    fn mkdir(
        &self,
        _req: &Request,
        INodeNo(parent): INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        _owner: fuser::Owner,
        reply: ReplyEntry,
    ) {
        let _namespace = self.namespace.write();
        let rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);

        if let Err(err) = self.clear_whiteout(&rel) {
            reply.error(Self::err_code(err));
            return;
        }
        if let Err(err) = self.ensure_parent_dirs(&rel) {
            reply.error(Self::err_code(err));
            return;
        }

        let path = self.overlay.diff_root().join(&rel);
        if path.exists() {
            reply.error(Errno::EEXIST);
            return;
        }

        match fs::create_dir(&path) {
            Ok(()) => {
                let _ = fs::set_permissions(&path, PermissionsExt::from_mode(mode & 0o777));
                match reply_try!(reply, self.stat_path(&rel)) {
                    Some((attr, _)) => reply.entry(&TTL, &attr, GENERATION),
                    None => reply.error(Errno::ENOENT),
                }
            }
            Err(err) => reply.error(Self::err_code(err)),
        }
    }

    fn unlink(&self, _req: &Request, INodeNo(parent): INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _namespace = self.namespace.write();
        let rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);

        if reply_try!(reply, self.is_whiteouted(&rel).map_err(AnyhowError::from)) {
            reply.ok();
            return;
        }

        // Wait for pending writes on this file before deleting
        if let Some(ino) = self.inodes.lock().unwrap().get(&rel).copied() {
            self.pending_ops.wait_barrier(ino);
            self.reads.wait_barrier(ino);
        }

        let pinned = match self.pin_destination(&rel) {
            Ok(p) => p,
            Err(e) => {
                reply.error(Self::err_from_anyhow(e));
                return;
            }
        };
        if self.no_wal && Self::is_pg_wal_child(&rel) {
            self.wal_state_mark_deleted(&rel);
            self.retire(&rel, pinned);
            reply.ok();
            return;
        }

        let needs_whiteout = reply_try!(reply, self.needs_whiteout(&rel));
        let diff_path = self.overlay.diff_root().join(&rel);
        if self.overlay.is_pg_datafile(&rel) {
            if let Err(err) = self.overlay.unlink_pg_datafile(&rel) {
                reply.error(Self::err_from_anyhow(err));
                return;
            }
            self.retire(&rel, pinned);
            if needs_whiteout {
                if let Err(err) = self.create_whiteout(&rel) {
                    reply.error(Self::err_code(err));
                    return;
                }
            }
            self.invalidate_path_caches(&rel);
            reply.ok();
            return;
        }

        if reply_try!(reply, diff_path.try_exists().map_err(AnyhowError::from)) {
            match fs::symlink_metadata(&diff_path) {
                Ok(meta) if meta.is_dir() => {
                    reply.error(Errno::EISDIR);
                    return;
                }
                Ok(_) => {
                    if let Err(err) = fs::remove_file(&diff_path) {
                        reply.error(Self::err_code(err));
                        return;
                    }
                }
                Err(err) => {
                    reply.error(Self::err_code(err));
                    return;
                }
            }
        }

        self.retire(&rel, pinned);
        if needs_whiteout {
            if let Err(err) = self.create_whiteout(&rel) {
                reply.error(Self::err_code(err));
                return;
            }
        }

        self.invalidate_path_caches(&rel);

        reply.ok();
    }

    fn rmdir(&self, _req: &Request, INodeNo(parent): INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let _namespace = self.namespace.write();
        let rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);

        if reply_try!(reply, self.is_whiteouted(&rel).map_err(AnyhowError::from)) {
            reply.ok();
            return;
        }

        // Wait for pending operations on this directory
        if let Some(ino) = self.inodes.lock().unwrap().get(&rel).copied() {
            self.pending_ops.wait_barrier(ino);
        }

        match self.visible_dir_entries(&rel) {
            Ok(entries) if !entries.is_empty() => {
                reply.error(Errno::ENOTEMPTY);
                return;
            }
            Ok(_) => {}
            Err(err) => {
                reply.error(Self::err_code(err));
                return;
            }
        }

        let needs_whiteout = reply_try!(reply, self.needs_whiteout(&rel));
        let diff_path = self.overlay.diff_root().join(&rel);
        if reply_try!(reply, diff_path.try_exists().map_err(AnyhowError::from)) {
            if let Err(err) = fs::remove_dir(&diff_path) {
                reply.error(Self::err_code(err));
                return;
            }
        }

        if needs_whiteout {
            if let Err(err) = self.create_whiteout(&rel) {
                reply.error(Self::err_code(err));
                return;
            }
        }

        reply.ok();
    }

    fn rename(
        &self,
        _req: &Request,
        INodeNo(parent): INodeNo,
        name: &OsStr,
        INodeNo(newparent): INodeNo,
        newname: &OsStr,
        _flags: RenameFlags,
        _owner: Option<fuser::Owner>,
        reply: ReplyEmpty,
    ) {
        let _namespace = self.namespace.write();
        let src_rel = match self.child_rel(parent, name) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        let dst_rel = match self.child_rel(newparent, newname) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&src_rel);
        self.xact_reader.invalidate(&dst_rel);

        if reply_try!(
            reply,
            self.is_whiteouted(&src_rel).map_err(AnyhowError::from)
        ) {
            reply.error(Errno::ENOENT);
            return;
        }

        // Reject before copy-up, detaching open handles, or clearing a whiteout.
        // Moving just the backing inode would leave stale deltas at the target.
        let is_relation = self.overlay.is_pg_datafile(&src_rel);
        if is_relation != self.overlay.is_pg_datafile(&dst_rel) {
            reply.error(Errno::EINVAL);
            return;
        }

        let is_src_wal = self.no_wal && Self::is_pg_wal_child(&src_rel);
        let is_dst_wal = self.no_wal && Self::is_pg_wal_child(&dst_rel);

        // Wait for pending writes on source and target before renaming
        {
            let inodes = self.inodes.lock().unwrap();
            if let Some(ino) = inodes.get(&src_rel).copied() {
                drop(inodes);
                self.pending_ops.wait_barrier(ino);
                self.reads.wait_barrier(ino);
            }
        }
        {
            let inodes = self.inodes.lock().unwrap();
            if let Some(ino) = inodes.get(&dst_rel).copied() {
                drop(inodes);
                self.pending_ops.wait_barrier(ino);
                self.reads.wait_barrier(ino);
            }
        }

        let Some((src_attr, _)) = reply_try!(reply, self.stat_path(&src_rel)) else {
            reply.error(Errno::ENOENT);
            return;
        };

        if src_rel == dst_rel {
            reply.ok();
            return;
        }
        // Relative links must not move. A regular file can replace a link
        // (e.g. ALTER SYSTEM); the diff shadows it without touching its target.
        if let Some(source) = self.overlay.native() {
            if src_attr.kind == FileType::Symlink
                || (src_attr.kind == FileType::Directory && source.chain_link_below(&src_rel))
                || (source.chain_link_below(&dst_rel)
                    && (source.read_link(&dst_rel).is_none()
                        || src_attr.kind != FileType::RegularFile))
            {
                reply.error(Errno::EOPNOTSUPP);
                return;
            }
        }
        let pinned = match self.pin_destination(&dst_rel) {
            Ok(p) => p,
            Err(e) => {
                reply.error(Self::err_from_anyhow(e));
                return;
            }
        };
        if is_src_wal || is_dst_wal {
            let src_state = if is_src_wal {
                self.wal_state_get(&src_rel)
            } else {
                None
            };
            let base_len = src_state
                .as_ref()
                .map(|s| s.logical_size)
                .unwrap_or_else(|| self.wal_backing_len(&src_rel));

            if is_src_wal {
                self.wal_state_mark_deleted(&src_rel);
            }
            if is_dst_wal {
                let mode = src_state
                    .as_ref()
                    .map(|s| s.mode)
                    .unwrap_or_else(|| self.wal_default_mode(&dst_rel));
                self.wal_state_upsert(&dst_rel, |_| WalFileState {
                    logical_size: base_len,
                    mode: mode & 0o777,
                    present: true,
                });
            }
            self.retire(&dst_rel, pinned);
            self.move_inode(&src_rel, &dst_rel);
            reply.ok();
            return;
        }

        let needs_whiteout = reply_try!(reply, self.needs_whiteout(&src_rel));
        if let Err(err) = self.ensure_diff_copy(&src_rel) {
            reply.error(Self::err_code(err));
            return;
        }
        if let Err(err) = self.ensure_parent_dirs(&dst_rel) {
            reply.error(Self::err_code(err));
            return;
        }
        let staged = is_relation && self.overlay.native().is_some();
        if !staged {
            if let Err(err) = self.clear_whiteout(&dst_rel) {
                reply.error(Self::err_code(err));
                return;
            }
        }

        if is_relation {
            let mut pinned = pinned;
            let publish = || {
                if staged {
                    if needs_whiteout {
                        self.create_whiteout(&src_rel)?;
                    }
                    if let Err(err) = self.clear_whiteout(&dst_rel) {
                        if needs_whiteout {
                            self.clear_whiteout(&src_rel)?;
                        }
                        return Err(err);
                    }
                    // File replacement is committed. Retire the old inode even
                    // if removing the staging directory subsequently fails.
                    self.retire(&dst_rel, pinned.take());
                    self.move_inode(&src_rel, &dst_rel);
                }
                Ok(())
            };
            if let Err(err) = self.overlay.rename_relation(&src_rel, &dst_rel, publish) {
                reply.error(Self::err_from_anyhow(err));
                return;
            }
            if !staged {
                self.retire(&dst_rel, pinned);
                self.move_inode(&src_rel, &dst_rel);
            }
            if needs_whiteout && !staged {
                if let Err(err) = self.create_whiteout(&src_rel) {
                    reply.error(Self::err_code(err));
                    return;
                }
            }
            self.invalidate_path_caches(&src_rel);
            self.invalidate_path_caches(&dst_rel);
            reply.ok();
            return;
        }

        let src_path = self.overlay.diff_root().join(&src_rel);
        let dst_path = self.overlay.diff_root().join(&dst_rel);

        if let Some(parent) = dst_path.parent() {
            if let Err(err) = fs::create_dir_all(parent) {
                reply.error(Self::err_code(err));
                return;
            }
        }

        match fs::rename(&src_path, &dst_path) {
            Ok(()) => {
                self.retire(&dst_rel, pinned);
                self.move_inode(&src_rel, &dst_rel);
                if needs_whiteout {
                    if let Err(err) = self.create_whiteout(&src_rel) {
                        reply.error(Self::err_code(err));
                        return;
                    }
                }
                self.invalidate_path_caches(&src_rel);
                self.invalidate_path_caches(&dst_rel);
                reply.ok();
            }
            Err(err) => reply.error(Self::err_code(err)),
        }
    }

    fn setattr(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        mode: Option<u32>,
        _uid: Option<u32>,
        _gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<fuser::TimeOrNow>,
        _mtime: Option<fuser::TimeOrNow>,
        _ctime: Option<std::time::SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<std::time::SystemTime>,
        _chgtime: Option<std::time::SystemTime>,
        _bkuptime: Option<std::time::SystemTime>,
        _flags: Option<BsdFileFlags>,
        _kill_suid_gid: bool,
        reply: ReplyAttr,
    ) {
        let _namespace = self.namespace.write();
        if let Some(old) = self.detached.lock().unwrap().get_mut(&ino) {
            match old.setattr(&self.overlay, size, mode) {
                Ok(()) => reply.attr(&Duration::ZERO, &old.attr),
                Err(e) => reply.error(Self::err_from_anyhow(e)),
            }
            return;
        }
        let rel = match self.rel_for(ino) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);
        if reply_try!(reply, self.is_whiteouted(&rel).map_err(AnyhowError::from)) {
            reply.error(Errno::ENOENT);
            return;
        }

        let is_wal = self.no_wal && Self::is_pg_wal_child(&rel);

        // Wait for pending writes before modifying attributes
        self.pending_ops.wait_barrier(ino);

        let Some((mut attr, _)) = reply_try!(reply, self.stat_path(&rel)) else {
            reply.error(Errno::ENOENT);
            return;
        };

        if is_wal {
            self.wal_state_upsert(&rel, |existing| {
                let mut state = existing.unwrap_or(WalFileState {
                    logical_size: self.wal_backing_len(&rel),
                    mode: self.wal_default_mode(&rel),
                    present: true,
                });
                state.present = true;
                if let Some(target_size) = size {
                    state.logical_size = target_size;
                }
                if let Some(bits) = mode {
                    state.mode = bits & 0o777;
                }
                state
            });
            attr.size = size.unwrap_or(attr.size);
            if let Some(bits) = mode {
                attr.perm = (bits & 0o777) as u16;
            }
            reply.attr(&TTL, &attr);
            return;
        }

        if let Some(target_size) = size {
            tracing::debug!(
                path = %rel.display(),
                target_size,
                "setattr_truncate"
            );
            if self.overlay.is_pg_datafile(&rel) {
                if let Err(err) = self.overlay.truncate_pg_datafile(&rel, target_size) {
                    reply.error(Self::err_from_anyhow(err));
                    return;
                }
                self.invalidate_path_caches(&rel);
            } else {
                if let Err(err) = self.ensure_diff_copy(&rel) {
                    reply.error(Self::err_code(err));
                    return;
                }
                let path = self.overlay.diff_root().join(&rel);
                match OpenOptions::new().write(true).open(&path) {
                    Ok(file) => {
                        if let Err(err) = file.set_len(target_size) {
                            reply.error(Self::err_code(err));
                            return;
                        }
                        self.invalidate_path_caches(&rel);
                    }
                    Err(err) => {
                        reply.error(Self::err_code(err));
                        return;
                    }
                }
            }
        }

        if let Some(bits) = mode {
            if let Err(err) = self.ensure_diff_copy(&rel) {
                reply.error(Self::err_code(err));
                return;
            }
            let path = self.overlay.diff_root().join(&rel);
            if let Err(err) = fs::set_permissions(&path, PermissionsExt::from_mode(bits & 0o777)) {
                reply.error(Self::err_code(err));
                return;
            }
            self.invalidate_path_caches(&rel);
        }

        // After a successful truncate the new EOF is authoritative. A second
        // metadata lookup could turn success into an error after data was lost.
        if let Some(len) = size {
            attr.size = len;
            attr.mtime = std::time::SystemTime::now();
        }
        if let Some(bits) = mode {
            attr.perm = (bits & 0o777) as u16;
        }
        if size.is_some() || mode.is_some() {
            attr.ctime = std::time::SystemTime::now();
        }
        reply.attr(&Duration::ZERO, &attr);
    }

    fn flush(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        _fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let _namespace = self.namespace.read();
        if !self.detached.lock().unwrap().contains_key(&ino) && self.rel_for(ino).is_none() {
            reply.error(Errno::ENOENT);
            return;
        }
        reply.ok();
    }

    fn fsync(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        _fh: FileHandle,
        datasync: bool,
        reply: ReplyEmpty,
    ) {
        let _namespace = self.namespace.read();
        if let Some(old) = self.detached.lock().unwrap().get_mut(&ino) {
            match old.sync(datasync) {
                Ok(()) => reply.ok(),
                Err(e) => reply.error(Self::err_code(e)),
            }
            return;
        }
        let rel = match self.rel_for(ino) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        if reply_try!(reply, self.is_whiteouted(&rel).map_err(AnyhowError::from)) {
            reply.error(Errno::ENOENT);
            return;
        }

        self.pending_ops.publish(ino, |ticket| {
            if self.no_wal && Self::is_pg_wal_child(&rel) {
                ticket.wait();
                reply.ok();
                return;
            }
            self.worker_pool.submit(FsTask::Fsync {
                ticket,
                overlay: self.overlay.clone(),
                rel,
                datasync,
                reply,
            });
        });
    }

    fn fallocate(
        &self,
        _req: &Request,
        INodeNo(ino): INodeNo,
        _fh: FileHandle,
        _offset: u64,
        _length: u64,
        _mode: i32,
        reply: ReplyEmpty,
    ) {
        let _namespace = self.namespace.write();
        if self.detached.lock().unwrap().contains_key(&ino) {
            reply.ok();
            return;
        }
        let rel = match self.rel_for(ino) {
            Some(r) => r,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        self.xact_reader.invalidate(&rel);
        if reply_try!(reply, self.is_whiteouted(&rel).map_err(AnyhowError::from)) {
            reply.error(Errno::ENOENT);
            return;
        }

        if self.no_wal && Self::is_pg_wal_child(&rel) {
            reply.ok();
            return;
        }

        if let Err(err) = self.ensure_diff_copy(&rel) {
            reply.error(Self::err_code(err));
            return;
        }
        reply.ok();
    }
}

/// Handle to a running mount; dropping it will not unmount automatically, so
/// callers should invoke `unmount` explicitly to clean up.
pub struct MountHandle {
    mountpoint: String,
    session: BackgroundSession,
    stats: MountStats,
}

impl std::fmt::Debug for MountHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MountHandle")
            .field("mountpoint", &self.mountpoint)
            .finish()
    }
}

impl MountHandle {
    pub fn stats_snapshot(&self) -> MountStatsSnapshot {
        self.stats.snapshot()
    }

    pub fn reset_counters(&self) {
        self.stats.reset_counters();
    }

    pub fn unmount(self) {
        self.session
            .umount_and_join()
            .expect("failed to unmount and join FUSE session");
    }
}

/// Spawn a background FUSE mount for the given overlay. This is best-effort to
/// avoid failing in environments without /dev/fuse; callers should treat errors
/// as non-fatal for now.
pub fn spawn_overlay<P: AsRef<Path>>(overlay: Overlay, mountpoint: P) -> Result<MountHandle> {
    spawn_with_limits(overlay, mountpoint.as_ref(), BackgroundLimits::from_env()?)
}

pub(crate) fn spawn_with_limits(
    overlay: Overlay,
    mountpoint: &Path,
    background: BackgroundLimits,
) -> Result<MountHandle> {
    let mountpoint = mountpoint.to_string_lossy().to_string();
    let mut config = Config::default();
    config.n_threads = Some(match std::env::var("PBKFS_FUSE_RECEIVERS") {
        Ok(v) => v.parse::<std::num::NonZeroUsize>()?.get(),
        Err(std::env::VarError::NotPresent) => {
            default_threads(std::thread::available_parallelism()?.get()).0
        }
        Err(err) => return Err(err.into()),
    });
    config.clone_fd = false;
    config
        .mount_options
        .push(MountOption::FSName("pbkfs".into()));
    let (fs, stats) = OverlayFs::with_limits(overlay.clone(), background);
    match fuser::spawn_mount(fs, &mountpoint, &config) {
        Ok(session) => Ok(MountHandle {
            mountpoint,
            session,
            stats,
        }),
        Err(e) if e.raw_os_error() == Some(libc::ENOSYS) => {
            let (fs_fallback, stats_fallback) = OverlayFs::with_limits(overlay, background);
            config.mount_options.clear();
            let session = fuser::spawn_mount(fs_fallback, &mountpoint, &config)?;
            Ok(MountHandle {
                mountpoint,
                session,
                stats: stats_fallback,
            })
        }
        Err(e) => Err(e.into()),
    }
}

#[test]
fn background_threshold_follows_the_limit() {
    for (max, expected) in [(1, 1), (16, 12), (64, 48), (65535, 49151)] {
        assert_eq!(
            BackgroundLimits::new(max, None).unwrap().threshold,
            expected
        );
    }
    assert_eq!(BackgroundLimits::new(64, Some(12)).unwrap().threshold, 12);
    assert!(BackgroundLimits::new(16, Some(17)).is_err());
}

#[test]
fn automatic_threads_respect_cpu_and_pool_limits() {
    for (cpus, expected) in [
        (1, (1, 1)),
        (2, (2, 2)),
        (4, (4, 4)),
        (6, (4, 6)),
        (8, (4, 8)),
        (72, (4, 8)),
    ] {
        assert_eq!(default_threads(cpus), expected);
    }
}
