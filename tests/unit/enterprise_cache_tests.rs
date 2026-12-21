use super::*;
use std::{
    io,
    sync::atomic::{AtomicUsize, Ordering},
};
const W: usize = 256 * 1024;
#[derive(Debug, Default)]
struct Counted {
    reads: AtomicUsize,
    short: bool,
}
impl Storage for Counted {
    fn size(&self) -> io::Result<u64> {
        Ok((12 * W) as u64)
    }
    fn read_at(&self, buf: &mut [u8], off: u64) -> io::Result<usize> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.short && off >= W as u64 {
            return Ok(0);
        }
        buf.fill((off as usize / W) as u8);
        Ok(buf.len())
    }
}
fn config() -> Config {
    Config::new(1 << 20, 0, W as u64, 2, None).unwrap()
}
#[test]
fn capacity_includes_pending_and_rejects_oversize() {
    let c = Config::new(16 << 30, 0, W as u64, 8, None).unwrap();
    assert_eq!(c.slots, 65536);
    for n in [0, 16385 << 20, 1 << 19, (1 << 20) + 1] {
        assert!(Config::new(n, 0, W as u64, 2, None).is_err());
    }
    assert!(Config::new(1 << 20, 0, W as u64, 4, None).is_err());
    assert!(Config::new(
        16 << 30,
        (1 << 40) + W as u64,
        W as u64,
        8,
        Some("/tmp".into())
    )
    .is_err());
}
#[test]
fn concurrent_points_share_a_fill_and_keys_are_mount_local() -> Result<()> {
    let cache = Cache::new(config())?;
    let counted = Arc::new(Counted::default());
    let source: Source = counted.clone();
    std::thread::scope(|scope| {
        for _ in 0..12 {
            scope.spawn(|| assert_eq!(cache.read(1, &source, 100, 16).unwrap(), [0; 16]));
        }
    });
    assert_eq!(counted.reads.load(Ordering::Relaxed), 1);
    cache.read(2, &source, 100, 16)?;
    Cache::new(config())?.read(1, &source, 100, 16)?;
    assert_eq!(counted.reads.load(Ordering::Relaxed), 3);
    Ok(())
}
#[test]
fn prefetch_cannot_evict_demand_and_short_fill_fails() -> Result<()> {
    let cache = Cache::new(config())?;
    let source: Source = Arc::new(Counted {
        short: true,
        ..Default::default()
    });
    cache.read(1, &source, 0, W)?;
    assert!(cache.read(1, &source, W as u64, 8).is_err());
    assert!(cache.read(1, &source, 0, 8).is_err());
    Ok(())
}
#[test]
fn sequential_reads_can_prefetch_after_point_reads_fill_memory() -> Result<()> {
    let cache = Cache::new(config())?;
    let source: Source = Arc::new(Counted::default());
    for i in 0..12 {
        cache.read(i, &source, 10, 8)?;
    }
    for i in 0..10 {
        let data = cache.read(12, &source, (i * W) as u64, W)?;
        assert!(data.iter().all(|&b| b == i as u8));
        let s = cache.shared.state.lock();
        assert!(s.entries.len() + s.pending.len() <= s.cfg.slots);
    }
    let s = cache.shared.state.lock();
    assert!(s.metrics.scheduled >= 9);
    assert!(s.metrics.used >= 9);
    Ok(())
}
#[test]
fn protected_entries_throttle_wasted_predictions() -> Result<()> {
    let cache = Cache::new(config())?;
    let mut s = cache.shared.state.lock();
    for i in 0..4 {
        s.publish((i, 0, 1), Arc::new(vec![1]), i >= 2);
    }
    assert_eq!(s.predictions(), s.reserve());
    assert!(s.admit_demand(false)?);
    s.publish((4, 0, 1), Arc::new(vec![1]), false);
    assert_eq!(s.depth, 1);
    assert_eq!(s.entries.len(), 3);
    assert!(s.entries.contains_key(&(1, 0, 1)));
    for i in 0..16 {
        let k = (10 + i, 0, 1);
        assert!(s.predictions() < s.reserve());
        s.publish(k, Arc::new(vec![1]), true);
        assert!(s.admit_demand(true)?);
        assert!(s.hit(k).is_some());
    }
    assert_eq!(s.depth, 2);
    assert_eq!(s.lru.len(), 2);
    assert_eq!(s.metrics.wasted, 1);
    assert_eq!(s.metrics.used, 16);
    Ok(())
}
#[test]
fn disk_hit_after_ram_eviction_and_corruption_is_fatal() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let cfg = Config::new(1 << 20, 2 << 20, W as u64, 1, Some(tmp.path().into()))?;
    let cache = Cache::new(cfg)?;
    let source: Source = Arc::new(Counted::default());
    for i in 0..6 {
        cache.get((i, 0, W), &source)?;
    }
    assert_eq!(cache.get((0, 0, W), &source)?.len(), W);
    assert_eq!(cache.stats()["disk_hits"], 1);
    assert_eq!(tmp.path().read_dir()?.count(), 0);
    cache
        .shared
        .state
        .lock()
        .disk
        .as_mut()
        .unwrap()
        .corrupt((1, 0, W))?;
    assert!(cache.get((1, 0, W), &source).is_err());
    Ok(())
}

#[test]
#[ignore = "allocates 16 GiB of cache payload plus bookkeeping"]
fn fill_sixteen_gib_and_evict() -> Result<()> {
    let cache = Cache::new(Config::new(16 << 30, 0, W as u64, 8, None)?)?;
    let source: Source = Arc::new(Counted::default());
    let slots = 65536;
    let demand = slots - cache.shared.state.lock().reserve();
    let key = |id| (id, W as u64, W);
    for id in 0..demand {
        cache.get(key(id), &source)?;
    }
    // Fill the separate speculative reserve without promoting any of its entries.
    for id in demand..demand + 4 {
        cache.schedule(id, W as u64, source.size()?, &source)?;
        let mut state = cache.shared.state.lock();
        while !state.pending.is_empty() {
            assert!(!cache
                .shared
                .ready
                .wait_for(&mut state, std::time::Duration::from_secs(30))
                .timed_out());
        }
        assert!(state.fatal.is_none());
    }
    {
        let state = cache.shared.state.lock();
        assert_eq!(state.entries.len(), slots);
        assert_eq!(state.predictions(), state.reserve());
        let bytes: usize = state.entries.values().map(|s| s.data.len()).sum();
        assert_eq!(bytes, 16usize << 30);
        assert!(state.entries.values().all(|s| s.data[W - 1] != 0));
    }
    // Promote the first prediction. The oldest demand entry must be gone.
    assert_eq!(cache.get(key(demand), &source)?[0], 1);
    let state = cache.shared.state.lock();
    assert!(!state.entries.contains_key(&key(0)));
    assert_eq!(state.metrics.used, 1);
    assert_eq!(state.entries.len(), slots - 1);
    Ok(())
}
