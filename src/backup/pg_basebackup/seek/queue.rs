//! Nonblocking fan-out: no network client or storage handle in either worker.
use super::*;
use crossbeam_channel::{bounded, Receiver, Sender};
use std::{
    collections::VecDeque,
    io::{Seek, Write},
    thread::{self, JoinHandle},
};

// A permit is retained until both readers have consumed the chunk. A spilled
// chunk charges its full on-disk length until its anonymous file is closed.
#[derive(Debug)]
pub(super) struct Slot(Arc<AtomicU64>, u64);
impl Slot {
    pub(super) fn take(counter: &Arc<AtomicU64>, n: u64) -> Option<Self> {
        counter
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| v.checked_sub(n))
            .ok()
            .map(|_| Self(counter.clone(), n))
    }
}
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_add(self.1, Ordering::Release);
    }
}
struct Overflow {
    file: File,
    _disk: Slot,
    _cap: Slot,
    sha: [u8; 32],
}
struct WriteJob {
    data: Arc<Vec<u8>>,
    _ram: Slot,
    disk: Slot,
    cap: Slot,
    done: Sender<io::Result<Overflow>>,
}
enum Chunk {
    Memory(Arc<Vec<u8>>, Slot),
    Disk(Receiver<io::Result<Overflow>>),
}
enum Job {
    Build(Arc<Records>, Receiver<Chunk>, Slot),
    Publish(Arc<Records>),
}
struct Feed {
    records: Arc<Records>,
    tx: Sender<Chunk>,
    next: u64,
}
struct Senders {
    jobs: Sender<Job>,
    spill: Sender<WriteJob>,
    feed: Option<Feed>,
}

pub(crate) struct Queue {
    pub(super) budget: Arc<Budget>,
    send: Mutex<Option<Senders>>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    jobs: Arc<AtomicU64>,
    memory: Arc<AtomicU64>,
    pending: Arc<AtomicU64>,
    disk: Arc<AtomicU64>,
}
impl std::fmt::Debug for Queue {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("seek queue")
    }
}
impl Queue {
    pub fn new(diff: &Path, limit: u64, bound: bool) -> io::Result<Arc<Self>> {
        let budget = Arc::new(Budget {
            diff: diff.to_owned(),
            // No disk allocation before validation and the diff lock. Reserve
            // 16 of the 64 MiB input budget for staged record bytes until then.
            staging: Arc::new(AtomicU64::new(16 * M)),
            activated: AtomicBool::new(false),
            full: AtomicBool::new(false),
            available: Arc::new(AtomicU64::new(limit)),
            enabled: AtomicBool::new(!bound),
            error: Mutex::new(None),
            stop: AtomicBool::new(false),
        });
        // Each build owns a permit. Each publication owns staged bytes and
        // can occur at most once per stream, so activation never blocks.
        let (jobs, rx) = crossbeam_channel::unbounded::<Job>();
        let (spill, writer) = bounded::<WriteJob>(8);
        let b = budget.clone();
        let handle = thread::Builder::new()
            .name("pbkfs-spill".into())
            .spawn(move || {
                for write in writer {
                    if b.stop.load(Ordering::Acquire) {
                        break;
                    }
                    if b.full.load(Ordering::Acquire) {
                        continue;
                    }
                    let result = (|| {
                        let mut file = index::anonymous(&b.diff)?;
                        file.write_all(&write.data)?;
                        file.rewind()?;
                        Ok(Overflow {
                            file,
                            _disk: write.disk,
                            _cap: write.cap,
                            sha: Sha256::digest(&*write.data).into(),
                        })
                    })();
                    let _ = write.done.send(result);
                }
            })?;
        let b = budget.clone();
        let worker = thread::Builder::new()
            .name("pbkfs-seek".into())
            .spawn(move || run(rx, b))?;
        Ok(Arc::new(Self {
            budget,
            send: Mutex::new(Some(Senders {
                jobs,
                spill,
                feed: None,
            })),
            handles: Mutex::new(vec![handle, worker]),
            jobs: Arc::new(AtomicU64::new(64)),
            memory: Arc::new(AtomicU64::new(48)),
            pending: Arc::new(AtomicU64::new(8)),
            disk: Arc::new(AtomicU64::new(64 * M)),
        }))
    }
    pub(super) fn activate(&self, records: &Arc<Records>) -> io::Result<()> {
        let mut sender = self.send.lock();
        let s = sender.as_mut().ok_or_else(|| invalid("queue closed"))?;
        if !self.budget.activated.swap(true, Ordering::AcqRel) {
            // Only a current partial feed can be awaiting further input.
            s.feed = None;
            self.budget.enabled.store(true, Ordering::Release);
        }
        if records.activate() {
            s.jobs
                .send(Job::Publish(records.clone()))
                .map_err(|_| invalid("seek worker stopped"))?;
        }
        Ok(())
    }
    fn chunk(&self, spill: &Sender<WriteJob>, data: Arc<Vec<u8>>) -> Option<Chunk> {
        if let Some(slot) = Slot::take(&self.memory, 1) {
            return Some(Chunk::Memory(data, slot));
        }
        if !self.budget.activated.load(Ordering::Acquire) {
            return None;
        }
        let n = data.len() as u64;
        let (tx, rx) = bounded(1);
        let job = WriteJob {
            _ram: Slot::take(&self.pending, 1)?,
            disk: Slot::take(&self.budget.available, n)?,
            cap: Slot::take(&self.disk, n)?,
            data,
            done: tx,
        };
        spill.try_send(job).ok()?;
        Some(Chunk::Disk(rx))
    }
    pub(super) fn offer(
        &self,
        records: &Arc<Records>,
        offset: u64,
        data: Arc<Vec<u8>>,
    ) -> io::Result<()> {
        self.budget.check()?;
        if !self.budget.enabled.load(Ordering::Acquire) || self.budget.full.load(Ordering::Acquire)
        {
            return Ok(());
        }
        let mut sender = self.send.lock();
        let Some(s) = sender.as_mut() else {
            return Ok(());
        };
        if let Some(feed) = &s.feed {
            if !Arc::ptr_eq(&feed.records, records) || feed.next != offset {
                s.feed = None;
            }
        }
        if offset == 0 && !records.existing() {
            let (tx, rx) = bounded(128);
            let Some(permit) = Slot::take(&self.jobs, 1) else {
                return Ok(());
            };
            s.jobs
                .send(Job::Build(records.clone(), rx, permit))
                .map_err(|_| invalid("seek worker stopped"))?;
            s.feed = Some(Feed {
                records: records.clone(),
                tx,
                next: 0,
            });
        }
        let Some(feed) = s.feed.as_mut() else {
            return Ok(());
        };
        feed.next += data.len() as u64;
        let sent = self
            .chunk(&s.spill, data)
            .is_some_and(|chunk| feed.tx.try_send(chunk).is_ok());
        if !sent {
            tracing::debug!(
                offset,
                "seek queue closed or at capacity; retaining verified intervals"
            );
        }
        if !sent || feed.next == records.size {
            s.feed = None;
        }
        Ok(())
    }
    pub fn cancel(&self) -> io::Result<()> {
        self.budget.stop.store(true, Ordering::Release);
        self.finish()
    }
    pub fn finish(&self) -> io::Result<()> {
        self.send.lock().take();
        for h in self.handles.lock().drain(..) {
            if h.join().is_err() {
                return Err(invalid("seek task panic"));
            }
        }
        self.budget.check()
    }
}
impl Drop for Queue {
    fn drop(&mut self) {
        self.budget.stop.store(true, Ordering::Release);
        if let Err(e) = self.finish() {
            tracing::error!(error=%e,"seek shutdown");
        }
    }
}

fn run(rx: Receiver<Job>, budget: Arc<Budget>) {
    #[cfg(target_os = "linux")]
    // Linux nice values are per thread. Never raise an inherited nice value.
    unsafe {
        let nice = libc::getpriority(libc::PRIO_PROCESS, 0);
        if nice < 8 && libc::setpriority(libc::PRIO_PROCESS, 0, 8) != 0 {
            tracing::warn!(error=%io::Error::last_os_error(),"cannot lower seek worker priority");
        }
    }
    for job in rx {
        if budget.stop.load(Ordering::Acquire) {
            break;
        }
        if budget.full.load(Ordering::Acquire) {
            continue;
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match job {
            Job::Publish(records) => records.flush(),
            Job::Build(records, rx, _permit) => {
                let input = Arc::new(Mutex::new(Input {
                    rx,
                    chunks: VecDeque::new(),
                    start: 0,
                    next: [0; 2],
                    total: records.size,
                    stop: budget.clone(),
                }));
                build(&records, Side(input.clone(), 0), Side(input, 1))
            }
        }))
        .unwrap_or_else(|_| Err(invalid("seek worker panic")));
        if let Err(e) = result {
            if e.kind() == io::ErrorKind::ConnectionAborted {
                tracing::debug!(error=%e,"partial compressed seek index");
                continue;
            }
            if matches!(e.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) {
                budget.full.store(true, Ordering::Release);
                tracing::warn!(error=%e,"no space for seek index; stopping indexing");
                continue;
            }
            tracing::error!(error=%e,"compressed seek index failed");
            *budget.error.lock() = Some(e.to_string());
            break;
        }
    }
}

#[cfg(test)]
#[path = "../../../../tests/unit/pg_seek_queue_tests.rs"]
mod tests;

// The conventional and restartable decoders consume the same verified bytes.
// Track separate cursors; only retain the difference in decoder look-ahead.
struct Input {
    rx: Receiver<Chunk>,
    chunks: VecDeque<(VecOrArc, Option<Slot>)>,
    start: u64,
    next: [u64; 2],
    total: u64,
    stop: Arc<Budget>,
}
type VecOrArc = Arc<Vec<u8>>;
struct Side(Arc<Mutex<Input>>, usize);
fn stopped() -> io::Error {
    io::ErrorKind::ConnectionAborted.into()
}
impl Read for Side {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let input = &mut *self.0.lock();
        if input.stop.stop.load(Ordering::Acquire) {
            return Err(stopped());
        }
        let pos = input.next[self.1];
        if pos == input.total || out.is_empty() {
            return Ok(0);
        }
        let chunk = ((pos - input.start) / M) as usize;
        if chunk >= input.chunks.len() {
            if chunk >= 8 {
                // Valid streams may have long runs of empty blocks. Treat
                // decoder skew as queue pressure, never as bad input.
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "decoder look-ahead limit",
                ));
            }
            let item = match input.rx.recv().map_err(|_| stopped())? {
                Chunk::Memory(data, slot) => (data, Some(slot)),
                Chunk::Disk(rx) => {
                    let mut spill = rx.recv().map_err(|_| {
                        if input.stop.stop.load(Ordering::Acquire) {
                            stopped()
                        } else {
                            invalid("spill thread stopped")
                        }
                    })??;
                    let mut data = Vec::new();
                    spill.file.read_to_end(&mut data)?;
                    if Sha256::digest(&data)[..] != spill.sha {
                        return Err(invalid("spill checksum"));
                    }
                    (Arc::new(data), None)
                }
            };
            input.chunks.push_back(item);
        }
        let bytes = &input.chunks[chunk].0[(pos % M) as usize..];
        let n = out.len().min(bytes.len());
        out[..n].copy_from_slice(&bytes[..n]);
        input.next[self.1] += n as u64;
        if input.next[0].min(input.next[1]) >= input.start + M {
            input.chunks.pop_front();
            input.start += M;
        }
        Ok(n)
    }
}
