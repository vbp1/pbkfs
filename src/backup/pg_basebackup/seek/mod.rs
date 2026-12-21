//! Verified random access to unchanged S3 streams. Neither a saved index nor
//! the optional worker substitutes for the initial tar validation pass.
mod decoder;
mod index;
mod queue;
#[cfg(test)]
#[path = "../../../../tests/unit/pg_seek_tests.rs"]
mod tests;
use super::{codecs::Codec, compressed::PAGE};
use index::Records;
pub(super) use index::{Resume, PREFIX};
use parking_lot::Mutex;
pub(crate) use queue::Queue;
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
};
const M: u64 = 1 << 20;
const MAX_STATE: u64 = 32 * M;
fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid compressed seek index: {e}"),
    )
}

#[derive(Debug)]
struct Budget {
    diff: PathBuf,
    staging: Arc<AtomicU64>,
    activated: AtomicBool,
    full: AtomicBool,
    available: Arc<AtomicU64>,
    enabled: AtomicBool,
    error: Mutex<Option<String>>,
    stop: AtomicBool,
}
impl Budget {
    fn reserve(&self, n: u64) -> bool {
        self.available
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |v| v.checked_sub(n))
            .is_ok()
    }
    fn check(&self) -> io::Result<()> {
        if let Some(e) = self.error.lock().as_ref() {
            return Err(invalid(e));
        }
        Ok(())
    }
}
struct Point {
    physical: u64,
    logical: u64,
    state: Vec<u8>,
}

#[derive(Debug)]
pub(crate) struct Index {
    records: Arc<Records>,
    pub queue: Arc<Queue>,
}
impl Index {
    pub(super) fn new(key: &str, size: u64, codec: Codec, queue: &Arc<Queue>) -> Arc<Self> {
        Arc::new(Self {
            queue: queue.clone(),
            records: Arc::new(Records::new(key, size, codec, queue.budget.clone())),
        })
    }
    pub fn activated(&self) -> bool {
        self.queue.budget.activated.load(Ordering::Acquire)
    }
    pub fn has_points(&self) -> bool {
        self.records.end() > 0
    }
    pub fn name(&self) -> &str {
        &self.records.name
    }
    pub fn offer(&self, pos: u64, bytes: Arc<Vec<u8>>) -> io::Result<()> {
        self.queue.offer(&self.records, pos, bytes)
    }
    pub fn lookup(
        &self,
        page: u64,
        from: u64,
        file: &Arc<dyn crate::storage::Storage>,
        previous: Option<Resume>,
    ) -> io::Result<Option<Resume>> {
        self.queue.budget.check()?;
        self.records.lookup(page, from, file, previous)
    }
    pub fn restore(&self, path: &Path, bound: bool) -> io::Result<bool> {
        let n = self.records.restore(path, bound)?;
        if self.queue.budget.reserve(n) {
            Ok(true)
        } else {
            self.records.forget();
            Ok(false)
        }
    }
    pub fn activate(&self) -> io::Result<()> {
        self.queue.budget.check()?;
        self.queue.activate(&self.records)?;
        Ok(())
    }
    pub fn prefix_budget(&self, n: u64) -> u64 {
        let available = &self.queue.budget.available;
        loop {
            let left = available.load(Ordering::Acquire);
            let take = n.min(left.saturating_sub(left / 4));
            if self.queue.budget.reserve(take) {
                return take;
            }
        }
    }
}

// Track actual record sizes; the spill writer shares the byte budget.
fn close_interval(
    records: &Records,
    point: &Point,
    hashes: &mut Vec<[u8; 32]>,
    step: &mut u64,
) -> io::Result<bool> {
    let before = records.budget.available.load(Ordering::Acquire);
    if !records.append(point, hashes)? {
        return Ok(false);
    }
    let after = records.budget.available.load(Ordering::Acquire);
    if after < before.saturating_sub(after).saturating_mul(4) {
        *step = (*step * 2).min(512 * M);
    }
    hashes.clear();
    Ok(true)
}

fn build(
    records: &Records,
    input: impl Read + Send + 'static,
    reference: impl Read + Send + 'static,
) -> io::Result<()> {
    let mut native = records.codec.decoder(reference)?;
    let mut dec = decoder::Decoder::new(records.codec, input, 0, 0, &[])?;
    let mut step = match records.codec {
        Codec::Zstd => 16 * M,
        _ => 4 * M,
    };
    let mut last = 0;
    let mut point: Option<Point> = None;
    let mut cut: Option<Point> = None;
    let mut hashes = Vec::new();
    let mut hash = Sha256::new();
    let mut output = Vec::new();
    let mut expected = Vec::new();
    while dec.next(&mut output)? {
        expected.resize(output.len(), 0);
        native.read_exact(&mut expected)?;
        if expected != output {
            return Err(invalid("decoder output disagrees with native reader"));
        }
        if let Some(p) = &point {
            let start = dec.logical - output.len() as u64;
            let mut off = start.max(p.logical.div_ceil(PAGE) * PAGE);
            while off < dec.logical {
                let end = dec.logical.min((off / PAGE + 1) * PAGE);
                hash.update(&expected[(off - start) as usize..(end - start) as usize]);
                if end % PAGE == 0 {
                    hashes.push(hash.finalize_reset().into());
                    if let Some(next) = cut.take() {
                        if !close_interval(
                            records,
                            point.as_ref().unwrap(),
                            &mut hashes,
                            &mut step,
                        )? {
                            return Ok(());
                        }
                        point = Some(next);
                    }
                }
                off = end;
            }
        }
        // A window too large to snapshot must not grow the hash list indefinitely.
        if hashes.len() >= 32768 {
            return Ok(());
        }
        if cut.is_none()
            && dec.logical - last >= step
            && dec.logical.div_ceil(PAGE) >= records.end()
        {
            if let Some(state) = dec.snapshot()? {
                last = dec.logical;
                let next = Point {
                    logical: last,
                    physical: dec.compressed,
                    state,
                };
                if let Some(current) = point.as_ref() {
                    if last % PAGE != 0 {
                        // The preceding decoder verifies the entire straddling page.
                        cut = Some(next);
                        continue;
                    }
                    if !close_interval(records, current, &mut hashes, &mut step)? {
                        return Ok(());
                    }
                }
                point = Some(next);
            }
        }
    }
    if native.read(&mut [0])? != 0 {
        return Err(invalid("short restartable stream"));
    }
    if let Some(p) = &point {
        records.append(p, &hashes)?;
    }
    Ok(())
}
