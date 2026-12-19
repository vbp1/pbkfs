//! Per-inode registration order for concurrent FUSE handlers. A barrier waits
//! for earlier registrations only; the kernel may dispatch overlapping calls
//! to different receivers in either order.

use dashmap::DashMap;
use parking_lot::{Condvar, Mutex};
use std::collections::BTreeSet;
use std::sync::Arc;

struct Registrations {
    next_seq: u64,
    in_flight: BTreeSet<u64>,
}

struct InodeState {
    // Never publish a new sequence number before its entry is visible.
    // Only receivers take publish. Workers must be able to finish while a
    // receiver handles a full queue inline.
    publish: Mutex<()>,
    registered: Mutex<Registrations>,
    condvar: Condvar,
}

impl Default for InodeState {
    fn default() -> Self {
        Self {
            publish: Mutex::new(()),
            registered: Mutex::new(Registrations {
                next_seq: 1,
                in_flight: BTreeSet::new(),
            }),
            condvar: Condvar::new(),
        }
    }
}

impl InodeState {
    fn register(&self) -> u64 {
        let mut active = self.registered.lock();
        let seq = active.next_seq;
        active.next_seq += 1;
        active.in_flight.insert(seq);
        seq
    }
    fn finish(&self, seq: u64) {
        self.registered.lock().in_flight.remove(&seq);
        self.condvar.notify_all();
    }
    fn wait(&self, mut active: parking_lot::MutexGuard<'_, Registrations>, seq: u64) {
        while active.in_flight.first().is_some_and(|&n| n < seq) {
            self.condvar.wait(&mut active);
        }
    }
}

/// Release the registration on every exit, including a worker panic.
pub(crate) struct Mutation {
    state: Arc<InodeState>,
    pub(crate) ino: u64,
    pub(crate) seq: u64,
}
impl Mutation {
    pub(crate) fn wait(&self) {
        self.state.wait(self.state.registered.lock(), self.seq);
    }
}
impl Drop for Mutation {
    fn drop(&mut self) {
        self.state.finish(self.seq);
    }
}

/// Global pending operations tracker with sequence-based ordering.
///
/// Ensures barrier operations wait only for operations that were
/// submitted BEFORE them, not for all pending operations.
#[derive(Default)]
pub struct PendingOps {
    inodes: DashMap<u64, Arc<InodeState>>,
}

impl PendingOps {
    /// Create a new pending operations tracker.
    pub fn new() -> Self {
        Self {
            inodes: DashMap::new(),
        }
    }

    /// Get or create inode state, returning Arc to release DashMap lock.
    fn get_state(&self, ino: u64) -> Arc<InodeState> {
        self.inodes
            .entry(ino)
            .or_insert_with(|| Arc::new(InodeState::default()))
            .clone()
    }

    /// Keep registration and submission ordered for the same inode. Otherwise
    /// all workers could wait for an earlier task not yet put on the queue.
    pub(crate) fn publish(&self, ino: u64, submit: impl FnOnce(Mutation)) {
        let state = self.get_state(ino);
        let _publish = state.publish.lock();
        let ticket = Mutation {
            seq: state.register(),
            ino,
            state: state.clone(),
        };
        submit(ticket);
    }

    pub fn increment(&self, ino: u64) -> u64 {
        self.get_state(ino).register()
    }

    pub fn decrement(&self, ino: u64, seq: u64) {
        if let Some(state) = self.inodes.get(&ino) {
            state.finish(seq);
        }
    }

    pub fn wait_barrier(&self, ino: u64) -> u64 {
        let state = self.get_state(ino);
        let active = state.registered.lock();
        let barrier = active.next_seq;
        state.wait(active, barrier);
        barrier
    }

    pub fn wait_for_preceding(&self, ino: u64, seq: u64) {
        // Do not wait with a DashMap shard locked: other receivers may need it.
        let state = self.inodes.get(&ino).map(|v| v.clone());
        if let Some(state) = state {
            state.wait(state.registered.lock(), seq);
        }
    }

    /// Check if there are pending operations (for testing).
    #[cfg(test)]
    pub fn has_pending(&self, ino: u64) -> bool {
        self.inodes
            .get(&ino)
            .map(|s| !s.registered.lock().in_flight.is_empty())
            .unwrap_or(false)
    }

    /// Cleanup inode entry when inode is forgotten.
    pub fn remove(&self, ino: u64) {
        self.inodes.remove(&ino);
    }

    /// Returns the number of tracked inodes (for testing/metrics).
    #[cfg(test)]
    pub fn inode_count(&self) -> usize {
        self.inodes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn publication_cannot_overtake_an_unqueued_write() {
        let ops = PendingOps::new();
        let (tx, rx) = std::sync::mpsc::channel();
        thread::scope(|scope| {
            let (ready, started) = std::sync::mpsc::channel();
            ops.publish(42, |first| {
                let notify = tx.clone();
                let ops = &ops;
                scope.spawn(move || {
                    ready.send(()).unwrap();
                    ops.publish(42, |second| notify.send(second).unwrap());
                });
                started.recv().unwrap();
                assert!(first.state.publish.try_lock().is_none());
                ops.publish(43, |other| other.wait());
                tx.send(first).unwrap();
            });
        });
        let first = rx.recv().unwrap();
        let second = rx.recv().unwrap();
        assert_eq!((first.seq, second.seq), (1, 2));
        first.wait();
        drop(first);
        second.wait();
        drop(second);
        assert!(!ops.has_pending(42));
    }

    #[test]
    fn abandoned_mutation_does_not_block_barriers() {
        let ops = PendingOps::new();
        ops.publish(42, |ticket| {
            assert!(ops.has_pending(42));
            drop(ticket);
        });
        assert!(!ops.has_pending(42));
        assert_eq!(ops.wait_barrier(42), 2);
    }

    #[test]
    fn test_increment_decrement() {
        let ops = PendingOps::new();
        let ino = 42;

        assert!(!ops.has_pending(ino));

        let seq1 = ops.increment(ino);
        assert!(ops.has_pending(ino));
        assert_eq!(seq1, 1);

        let seq2 = ops.increment(ino);
        assert!(ops.has_pending(ino));
        assert_eq!(seq2, 2);

        ops.decrement(ino, seq1);
        assert!(ops.has_pending(ino));

        ops.decrement(ino, seq2);
        assert!(!ops.has_pending(ino));
    }

    #[test]
    fn test_wait_barrier_immediate() {
        let ops = PendingOps::new();
        let ino = 42;

        // Should return immediately when nothing is pending
        let barrier = ops.wait_barrier(ino);
        assert_eq!(barrier, 1);
    }

    #[test]
    fn test_wait_barrier_waits_for_preceding_only() {
        let ops = Arc::new(PendingOps::new());
        let ino = 42;

        // WRITE1 starts (seq=1, next_seq becomes 2)
        let seq1 = ops.increment(ino);
        assert_eq!(seq1, 1);

        // READ arrives - should wait for WRITE1
        let ops_clone = ops.clone();
        let waiter = thread::spawn(move || ops_clone.wait_barrier(ino));

        // Give waiter time to block
        thread::sleep(Duration::from_millis(50));
        assert!(!waiter.is_finished());

        // WRITE2 starts AFTER READ arrived (seq=2, next_seq becomes 3)
        let seq2 = ops.increment(ino);
        assert_eq!(seq2, 2);

        // Complete WRITE1 - READ should wake up (doesn't need to wait for WRITE2)
        ops.decrement(ino, seq1);

        let barrier = waiter.join().expect("waiter should complete");
        // barrier_seq was 2 when wait_barrier was called
        assert_eq!(barrier, 2);

        // WRITE2 still in flight
        assert!(ops.has_pending(ino));
        ops.decrement(ino, seq2);
        assert!(!ops.has_pending(ino));
    }

    #[test]
    fn test_fifo_order() {
        let ops = Arc::new(PendingOps::new());
        let ino = 42;

        // Simulate: WRITE1 → READ → WRITE2
        // READ should complete after WRITE1, before WRITE2

        let seq1 = ops.increment(ino); // WRITE1 arrives (seq=1)

        // READ arrives and waits
        let ops_for_read = ops.clone();
        let read_handle = thread::spawn(move || {
            // Return when we woke up
            ops_for_read.wait_barrier(ino)
        });

        thread::sleep(Duration::from_millis(30));

        let seq2 = ops.increment(ino); // WRITE2 arrives AFTER READ (seq=2)

        thread::sleep(Duration::from_millis(30));

        // WRITE1 completes
        ops.decrement(ino, seq1);

        // READ should wake up now, not waiting for WRITE2
        let read_barrier = read_handle.join().expect("read should complete");

        // WRITE2 still pending
        assert!(ops.has_pending(ino));
        assert_eq!(seq2, 2);

        ops.decrement(ino, seq2);
        assert!(!ops.has_pending(ino));

        // READ got barrier=2, meaning it waited for seq<2 (only WRITE1)
        assert_eq!(read_barrier, 2);
    }

    #[test]
    fn test_multiple_waiters_at_different_barriers() {
        let ops = Arc::new(PendingOps::new());
        let ino = 42;

        let seq1 = ops.increment(ino); // WRITE1 (seq=1)

        // READ1 waits for WRITE1
        let ops1 = ops.clone();
        let read1 = thread::spawn(move || ops1.wait_barrier(ino));

        thread::sleep(Duration::from_millis(20));

        let seq2 = ops.increment(ino); // WRITE2 (seq=2)

        // READ2 waits for WRITE1 and WRITE2
        let ops2 = ops.clone();
        let read2 = thread::spawn(move || ops2.wait_barrier(ino));

        thread::sleep(Duration::from_millis(20));

        // Complete WRITE1 - READ1 should wake, READ2 still waiting
        ops.decrement(ino, seq1);

        let b1 = read1.join().expect("read1 done");
        thread::sleep(Duration::from_millis(20));
        assert!(!read2.is_finished()); // READ2 still waiting for WRITE2

        // Complete WRITE2 - READ2 should wake
        ops.decrement(ino, seq2);
        let b2 = read2.join().expect("read2 done");

        assert!(b1 < b2); // READ1 had earlier barrier than READ2
    }

    #[test]
    fn test_independent_inodes() {
        let ops = Arc::new(PendingOps::new());

        let seq1 = ops.increment(1);
        let seq2 = ops.increment(2);

        // wait_barrier on ino 1 should not be affected by ino 2
        ops.decrement(1, seq1);
        ops.wait_barrier(1); // immediate

        assert!(ops.has_pending(2));
        ops.decrement(2, seq2);
    }

    #[test]
    fn test_remove_cleans_up_memory() {
        let ops = PendingOps::new();

        // Initially empty
        assert_eq!(ops.inode_count(), 0);

        // Create entries for multiple inodes
        let seq1 = ops.increment(100);
        let seq2 = ops.increment(200);
        let seq3 = ops.increment(300);
        assert_eq!(ops.inode_count(), 3);

        // Complete all operations
        ops.decrement(100, seq1);
        ops.decrement(200, seq2);
        ops.decrement(300, seq3);

        // Entries still exist (just empty in_flight sets)
        assert_eq!(ops.inode_count(), 3);
        assert!(!ops.has_pending(100));
        assert!(!ops.has_pending(200));
        assert!(!ops.has_pending(300));

        // Remove one inode - simulates forget()
        ops.remove(100);
        assert_eq!(ops.inode_count(), 2);

        // Remove remaining inodes
        ops.remove(200);
        ops.remove(300);
        assert_eq!(ops.inode_count(), 0);

        // Removing non-existent inode is a no-op
        ops.remove(999);
        assert_eq!(ops.inode_count(), 0);
    }

    #[test]
    fn test_remove_with_pending_operations() {
        let ops = PendingOps::new();

        // Start operation but don't complete it
        let _seq = ops.increment(42);
        assert!(ops.has_pending(42));
        assert_eq!(ops.inode_count(), 1);

        // Remove while operation is pending (edge case - shouldn't happen
        // in practice since forget is called after all handles are closed)
        ops.remove(42);
        assert_eq!(ops.inode_count(), 0);

        // Subsequent operations on removed inode create fresh state
        let seq2 = ops.increment(42);
        assert_eq!(ops.inode_count(), 1);
        assert_eq!(seq2, 1); // Sequence restarted from 1
        ops.decrement(42, seq2);
    }
}
