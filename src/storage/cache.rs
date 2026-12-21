//! Per-mount cache of immutable physical ranges. Slot reservations include
//! in-flight fills; no HTTP request holds the cache lock.
mod disk;
#[cfg(test)]
#[path = "../../tests/unit/enterprise_cache_tests.rs"]
mod tests;
use super::Storage;
use anyhow::{ensure, Context, Result};
use disk::Disk;
use parking_lot::{Condvar, Mutex};
use std::{
    collections::{BTreeSet, HashMap},
    path::PathBuf,
    sync::Arc,
    thread::JoinHandle,
};
type Key = (usize, u64, usize);
type Data = Arc<Vec<u8>>;
type Source = Arc<dyn Storage>;

pub(crate) struct Config {
    width: u64,
    slots: usize,
    disk: usize,
    depth: usize,
    dir: Option<PathBuf>,
}
impl Config {
    pub fn new(
        ram: u64,
        disk: u64,
        width: u64,
        depth: usize,
        dir: Option<PathBuf>,
    ) -> Result<Self> {
        ensure!(
            matches!(width, 262144 | 1048576 | 4194304) && matches!(depth, 1 | 2 | 4 | 8),
            "expected 256KiB/1MiB/4MiB window and 1/2/4/8 depth"
        );
        let aligned = ram.is_multiple_of(width) && disk.is_multiple_of(width);
        ensure!(
            (1 << 20..=16 << 30).contains(&ram) && disk <= 1 << 40 && aligned && ram / width >= 2 * depth as u64,
            "invalid S3 cache: ram={ram}, disk={disk}, window={width}, depth={depth}; expected window multiples, RAM 1MiB..16GiB (at least twice depth in windows), disk <=1TiB"
        );
        ensure!((disk > 0) == dir.is_some(), "invalid disk cache directory");
        Ok(Self {
            slots: (ram / width) as usize,
            disk: (disk / width) as usize,
            width,
            depth,
            dir,
        })
    }
}
#[derive(Default, serde::Serialize)]
struct Metrics {
    hits: u64,
    misses: u64,
    joined: u64,
    scheduled: u64,
    used: u64,
    wasted: u64,
    errors: u64,
}
struct Slot {
    data: Data,
    age: u64,
    speculative: bool,
}
struct State {
    cfg: Config,
    entries: HashMap<Key, Slot>,
    lru: BTreeSet<(u64, Key)>,
    unused: BTreeSet<(u64, Key)>,
    pending: HashMap<Key, bool>,
    last: HashMap<usize, u64>,
    tick: u64,
    depth: usize,
    good: usize,
    disk: Option<Disk>,
    fatal: Option<String>,
    metrics: Metrics,
}
impl State {
    // Keep the speculative reserve free even when random reads fill the LRU.
    // Charge a fill against its partition from dispatch through publication.
    fn reserve(&self) -> usize {
        (4 * self.cfg.depth).min(self.cfg.slots / 2)
    }
    fn predictions(&self) -> usize {
        self.unused.len() + self.pending.values().filter(|v| **v).count()
    }
    fn admit_demand(&mut self, promoting: bool) -> Result<bool> {
        let pending = self.pending.values().filter(|v| !**v).count();
        if self.lru.len() + pending >= self.cfg.slots - self.reserve() {
            let Some(&(age, key)) = self.lru.first() else {
                // Every demand slot is in flight. Wait for a fill to complete.
                return Ok(false);
            };
            if let Some(disk) = &mut self.disk {
                if key.1.is_multiple_of(self.cfg.width) {
                    disk.insert(key, &self.entries[&key].data)?;
                }
            }
            self.lru.remove(&(age, key));
            self.entries.remove(&key);
        }
        // Only a demand miss can retire an unconsumed prediction.
        if !promoting && self.predictions() == self.reserve() {
            if let Some((_, key)) = self.unused.pop_first() {
                self.entries.remove(&key);
                self.metrics.wasted += 1;
                self.good = 0;
                self.depth = (self.depth / 2).max(1);
            }
        }
        Ok(true)
    }
    fn hit(&mut self, key: Key) -> Option<Data> {
        let slot = self.entries.get_mut(&key)?;
        if slot.speculative {
            self.unused.remove(&(slot.age, key));
            slot.speculative = false;
            self.metrics.used += 1;
            self.good += 1;
            if self.good >= 16 {
                self.good = 0;
                self.depth = (self.depth + 1).min(self.cfg.depth);
            }
        } else {
            self.lru.remove(&(slot.age, key));
        }
        self.tick += 1;
        slot.age = self.tick;
        self.lru.insert((slot.age, key));
        self.metrics.hits += 1;
        Some(slot.data.clone())
    }
    fn publish(&mut self, key: Key, bytes: Data, speculative: bool) {
        self.tick += 1;
        let age = self.tick;
        let index = if speculative {
            &mut self.unused
        } else {
            &mut self.lru
        };
        index.insert((age, key));
        self.entries.insert(
            key,
            Slot {
                data: bytes,
                age,
                speculative,
            },
        );
    }
    fn fail(&mut self, e: &anyhow::Error) {
        self.metrics.errors += 1;
        self.fatal.get_or_insert_with(|| format!("{e:#}"));
    }
}
struct Shared {
    state: Mutex<State>,
    ready: Condvar,
}
impl Shared {
    fn fill(&self, key: Key, source: &dyn Storage) -> Result<Data> {
        let result = (|| -> Result<Data> {
            let mut buf = vec![0; key.2];
            source
                .read_exact_at(&mut buf, key.1)
                .with_context(|| format!("read {source:?} at {}+{}", key.1, key.2))?;
            Ok(Arc::new(buf))
        })();
        let mut s = self.state.lock();
        let speculative = s.pending.remove(&key).unwrap();
        match &result {
            Ok(data) => s.publish(key, data.clone(), speculative),
            Err(e) => {
                tracing::error!(error=%format!("{e:#}"),"S3 cache fill failed");
                s.fail(e);
            }
        }
        self.ready.notify_all();
        result
    }
}
pub(crate) struct Cache {
    shared: Arc<Shared>,
    sender: Option<crossbeam_channel::Sender<(Key, Source)>>,
    workers: Vec<JoinHandle<()>>,
    width: u64,
}
impl std::fmt::Debug for Cache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cache")
            .field("width", &self.width)
            .finish_non_exhaustive()
    }
}
impl Drop for Cache {
    fn drop(&mut self) {
        self.sender.take();
        for worker in self.workers.drain(..) {
            if worker.join().is_err() {
                tracing::error!("S3 prefetch worker panicked");
            }
        }
    }
}
impl Cache {
    pub fn new(cfg: Config) -> Result<Self> {
        let width = cfg.width;
        let depth = cfg.depth;
        let disk = cfg
            .dir
            .as_ref()
            .map(|path| Disk::new(path, cfg.disk, width))
            .transpose()?;
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                cfg,
                disk,
                depth,
                good: 0,
                entries: HashMap::new(),
                lru: BTreeSet::new(),
                unused: BTreeSet::new(),
                pending: HashMap::new(),
                last: HashMap::new(),
                tick: 0,
                fatal: None,
                metrics: Metrics::default(),
            }),
            ready: Condvar::new(),
        });
        let (tx, rx) = crossbeam_channel::bounded::<(Key, Source)>(depth);
        let mut cache = Self {
            shared,
            sender: Some(tx),
            workers: vec![],
            width,
        };
        for _ in 0..depth {
            let shared = cache.shared.clone();
            let rx = rx.clone();
            cache
                .workers
                .push(
                    std::thread::Builder::new()
                        .name("s3-ahead".into())
                        .spawn(move || {
                            for (key, object) in rx {
                                if shared.fill(key, &*object).is_err() {
                                    continue;
                                }
                            }
                        })?,
                );
        }
        Ok(cache)
    }
    pub fn stats(&self) -> serde_json::Value {
        let s = self.shared.state.lock();
        let disk = s.disk.as_ref();
        serde_json::json!({
            "window_bytes": self.width, "slots": s.cfg.slots,
            "occupied": s.entries.len(), "pending": s.pending.len(),
            "reserved": s.reserve(), "predictions": s.predictions(),
            "depth": s.depth, "counters": s.metrics,
            "disk_slots": s.cfg.disk, "disk_occupied": disk.map_or(0,|d|d.index.len()),
            "disk_hits": disk.map_or(0,|d|d.hits), "disk_writes": disk.map_or(0,|d|d.writes)
        })
    }
    pub fn reset(&self) {
        let mut s = self.shared.state.lock();
        s.metrics = Metrics::default();
        if let Some(d) = &mut s.disk {
            d.hits = 0;
            d.writes = 0;
        }
    }
    fn window(&self, id: usize, pos: u64, size: u64) -> Key {
        let base = pos / self.width * self.width;
        (id, base, (size - base).min(self.width) as usize)
    }
    fn schedule(&self, id: usize, mut base: u64, size: u64, source: &Source) -> Result<()> {
        let mut s = self.shared.state.lock();
        for _ in 0..s.depth {
            if base >= size || s.pending.len() >= s.depth {
                break;
            }
            let key = self.window(id, base, size);
            base += self.width;
            if s.entries.contains_key(&key)
                || s.pending.contains_key(&key)
                || s.disk
                    .as_ref()
                    .is_some_and(|disk| disk.index.contains_key(&key))
            {
                continue;
            }
            if s.predictions() >= s.reserve() {
                break;
            }
            self.sender
                .as_ref()
                .unwrap()
                .try_send((key, source.clone()))
                .map_err(|_| anyhow::anyhow!("prefetch queue unavailable"))?;
            s.pending.insert(key, true);
            s.metrics.scheduled += 1;
        }
        Ok(())
    }
    fn get(&self, key: Key, source: &Source) -> Result<Data> {
        let mut s = self.shared.state.lock();
        loop {
            if let Some(reason) = &s.fatal {
                anyhow::bail!("S3 cache failure: {reason}")
            }
            let promoting = s.entries.get(&key).is_some_and(|slot| slot.speculative);
            if promoting && !s.admit_demand(true)? {
                self.shared.ready.wait(&mut s);
                continue;
            }
            if let Some(data) = s.hit(key) {
                return Ok(data);
            }
            if s.pending.contains_key(&key) {
                s.metrics.joined += 1;
                self.shared.ready.wait(&mut s);
                continue;
            }
            let disk = s.disk.as_mut().map(|d| d.get(key)).transpose()?.flatten();
            if !s.admit_demand(false)? {
                self.shared.ready.wait(&mut s);
                continue;
            }
            if let Some(data) = disk {
                let data = Arc::new(data);
                s.publish(key, data.clone(), false);
                return Ok(data);
            }
            s.metrics.misses += 1;
            s.pending.insert(key, false);
            drop(s);
            return self.shared.fill(key, &**source);
        }
    }
    pub fn read(&self, id: usize, source: &Source, mut pos: u64, len: usize) -> Result<Vec<u8>> {
        let size = source.size()?;
        let end = pos.checked_add(len as u64).context("range overflow")?;
        ensure!(end <= size, "range exceeds object");
        let mut out = Vec::with_capacity(len);
        while pos < end {
            let window = self.window(id, pos, size);
            let exact = (id, pos, (end - pos).min(self.width) as usize);
            let key = {
                let mut s = self.shared.state.lock();
                let recent = s.last.insert(id, end);
                let known = |k| {
                    s.entries.contains_key(&k)
                        || s.pending.contains_key(&k)
                        || s.disk.as_ref().is_some_and(|d| d.index.contains_key(&k))
                };
                if known(window)
                    || (!known(exact)
                        && (recent.is_some_and(|p| pos >= p && pos - p <= 32768)
                            || end - pos >= self.width
                            || !out.is_empty()))
                {
                    window
                } else {
                    exact
                }
            };
            let data = self.get(key, source)?;
            let stop = end.min(key.1 + key.2 as u64);
            out.extend_from_slice(&data[(pos - key.1) as usize..(stop - key.1) as usize]);
            if key == window && stop - key.1 >= self.width / 2 {
                self.schedule(id, key.1 + self.width, size, source)?;
            }
            pos = stop;
        }
        Ok(out)
    }
}
