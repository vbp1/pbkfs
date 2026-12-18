//! A key stays registered while any caller holds or is waiting for its lock.

use dashmap::DashMap;
use parking_lot::RwLock;
use std::{hash::Hash, ops::Deref, sync::Arc};

pub(super) type LockTable<K> = DashMap<K, Arc<RwLock<()>>>;

pub(super) struct LockLease<'a, K: Eq + Hash> {
    table: &'a LockTable<K>,
    key: K,
    lock: Option<Arc<RwLock<()>>>,
}

impl<'a, K: Copy + Eq + Hash> LockLease<'a, K> {
    pub(super) fn new(table: &'a LockTable<K>, key: K) -> Self {
        // Clone under the shard lock, but never wait for I/O while holding it.
        let lock = table.entry(key).or_default().clone();
        Self {
            table,
            key,
            lock: Some(lock),
        }
    }
}

impl<K: Eq + Hash> Deref for LockLease<'_, K> {
    type Target = RwLock<()>;

    fn deref(&self) -> &Self::Target {
        self.lock.as_deref().expect("lock is present until drop")
    }
}

impl<K: Eq + Hash> Drop for LockLease<'_, K> {
    fn drop(&mut self) {
        // Release our reference first. Otherwise two concurrent drops could
        // both observe another user and leave the entry behind. remove_if
        // excludes new lookups between the last-user check and removal.
        drop(self.lock.take());
        self.table
            .remove_if(&self.key, |_, lock| Arc::strong_count(lock) == 1);
    }
}
