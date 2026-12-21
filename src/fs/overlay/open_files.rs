//! Mount-local descriptor budget shared by backup streams and delta files.
use crate::fs::delta::{open_full, open_patch, BlockBitmap};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    fs::File,
    io,
    os::unix::fs::{FileExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug)]
pub(super) struct OpenFiles {
    capacity: usize,
    cache: Mutex<Cache>,
}

#[derive(Debug, Default)]
struct Cache {
    files: HashMap<PathBuf, (Handle, u64)>,
    clock: u64,
}

const MAX_CAPACITY: libc::rlim_t = 8192;

#[derive(Clone, Debug)]
struct Handle {
    file: Arc<File>,
    // A writer must never follow a stale inode or serve a backup read.
    identity: Option<(u64, u64)>,
}

impl Handle {
    fn writer(file: File) -> io::Result<Self> {
        let meta = file.metadata()?;
        Ok(Self {
            file: Arc::new(file),
            identity: Some((meta.dev(), meta.ino())),
        })
    }
}

impl OpenFiles {
    pub(super) fn new() -> io::Result<Self> {
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: limit is writable and valid for the duration of getrlimit.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self::with_soft_limit(limit.rlim_cur))
    }

    fn with_soft_limit(soft: libc::rlim_t) -> Self {
        Self {
            // Reserve at least three quarters for FUSE and uncached operations.
            capacity: (soft / 4).min(MAX_CAPACITY) as usize,
            cache: Mutex::default(),
        }
    }

    fn cached(&self, path: &Path) -> Option<Handle> {
        let mut cache = self.cache.lock();
        cache.clock += 1;
        let now = cache.clock;
        let (entry, used) = cache.files.get_mut(path)?;
        *used = now;
        Some(entry.clone())
    }

    // Opens, header checks and closes happen outside the global cache lock.
    fn retain(&self, path: &Path, file: Handle) -> Handle {
        if self.capacity == 0 {
            return file;
        }
        let mut cache = self.cache.lock();
        if let Some((existing, _)) = cache.files.get(path) {
            return existing.clone();
        }
        let evicted = if cache.files.len() == self.capacity {
            let oldest = cache
                .files
                .iter()
                .min_by_key(|(_, (_, age))| age)
                .unwrap()
                .0
                .clone();
            cache.files.remove(&oldest)
        } else {
            None
        };
        let now = cache.clock;
        cache.files.insert(path.to_owned(), (file.clone(), now));
        drop(cache);
        drop(evicted);
        file
    }

    fn open(&self, path: &Path) -> io::Result<Arc<File>> {
        let handle = match self.cached(path) {
            Some(entry) => entry,
            None => self.retain(
                path,
                Handle {
                    file: Arc::new(File::open(path)?),
                    identity: None,
                },
            ),
        };
        if handle.identity.is_some() {
            return Err(io::Error::from_raw_os_error(libc::ESTALE));
        }
        Ok(handle.file)
    }

    // The mounted diff is exclusively owned by PBKFS. Validate on each
    // physical open, before another reader or writer can observe the entry.
    pub(super) fn delta(
        &self,
        path: &Path,
        open: fn(&Path) -> crate::Result<File>,
    ) -> crate::Result<Arc<File>> {
        let handle = match self.cached(path) {
            Some(entry) => entry,
            None => {
                let entry = Handle::writer(open(path)?)?;
                let meta = std::fs::metadata(path)?;
                if entry.identity != Some((meta.dev(), meta.ino())) {
                    return Err(io::Error::from_raw_os_error(libc::ESTALE).into());
                }
                self.retain(path, entry)
            }
        };
        if handle.identity.is_none() {
            return Err(io::Error::from_raw_os_error(libc::ESTALE).into());
        }
        Ok(handle.file)
    }

    // Caller holds the relation lock and has already loaded the bitmap.
    pub(super) fn writers(
        &self,
        bitmap: &BlockBitmap,
        patch: &Path,
        full: &Path,
    ) -> crate::Result<(Arc<File>, Arc<File>)> {
        let _init = bitmap.open_writers.lock();
        Ok((self.delta(patch, open_patch)?, self.delta(full, open_full)?))
    }

    pub(super) fn forget_pair(&self, patch: &Path, full: &Path) {
        let mut cache = self.cache.lock();
        let removed = (cache.files.remove(patch), cache.files.remove(full));
        drop(cache);
        drop(removed);
    }

    pub(super) fn read_at(&self, path: &Path, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let file = self.open(path)?;
        if let Err(err) = file.read_exact_at(buf, offset) {
            let mut cache = self.cache.lock();
            if cache
                .files
                .get(path)
                .is_some_and(|(current, _)| Arc::ptr_eq(&current.file, &file))
            {
                cache.files.remove(path);
            }
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn cache_reuses_pair_and_validates_after_eviction() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let files = OpenFiles::with_soft_limit(8);
        let bitmap = BlockBitmap::default();
        let patch = dir.path().join("1.patch");
        let full = dir.path().join("1.full");
        let (p, f) = files.writers(&bitmap, &patch, &full)?;
        let pair = [
            (
                &patch,
                &p,
                crate::fs::delta::existing_patch as fn(&Path) -> crate::Result<File>,
            ),
            (&full, &f, crate::fs::delta::existing_full),
        ];
        for (path, handle, existing) in pair {
            let read = files.delta(path, existing)?;
            assert!(Arc::ptr_eq(handle, &read));
        }
        for (path, handle, existing) in pair {
            let mut magic = [0];
            handle.read_exact_at(&mut magic, 0)?;
            handle.write_all_at(b"?", 0)?;
            for i in 0..files.capacity {
                let other = path.with_extension(format!("{}-{i}", magic[0]));
                fs::write(&other, b"unused")?;
                files.open(&other)?;
            }
            assert!(files.cached(path).is_none());
            assert!(files
                .delta(path, existing)
                .unwrap_err()
                .to_string()
                .contains("bad magic"));
            assert!(files.cached(path).is_none());
            handle.write_all_at(&magic, 0)?;
            let reopened = files.delta(path, existing)?;
            assert!(!Arc::ptr_eq(handle, &reopened));
        }
        Ok(())
    }

    #[test]
    fn delta_read_does_not_recreate_a_missing_delta() -> crate::Result<()> {
        let dir = tempfile::tempdir()?;
        let files = OpenFiles::with_soft_limit(8);
        let path = dir.path().join("1.full");
        let err = files
            .delta(&path, crate::fs::delta::existing_full)
            .unwrap_err();
        assert_eq!(
            err.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!path.try_exists()?);
        Ok(())
    }

    #[test]
    fn capacity_uses_a_quarter_of_the_soft_limit() {
        for (limit, expected) in [
            (0, 0),
            (3, 0),
            (4, 1),
            (1024, 256),
            (1027, 256),
            (32768, 8192),
            (65536, 8192),
            (libc::RLIM_INFINITY, 8192),
        ] {
            assert_eq!(OpenFiles::with_soft_limit(limit).capacity, expected);
        }
    }

    #[test]
    fn writers_share_the_budget_and_survive_eviction() -> crate::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("backup");
        fs::write(&path, b"base")?;
        let patch = tmp.path().join("delta.patch");
        let full = tmp.path().join("delta.full");
        let bitmap = BlockBitmap::default();
        for limit in [0, 4, 8] {
            let files = OpenFiles::with_soft_limit(limit);
            let (p, f) = files.writers(&bitmap, &patch, &full)?;
            let (next_p, next_f) = files.writers(&bitmap, &patch, &full)?;
            assert_eq!(Arc::ptr_eq(&p, &next_p), limit == 8);
            assert_eq!(Arc::ptr_eq(&f, &next_f), limit == 8);
            let source = files.open(&path)?;
            assert_eq!(files.cache.lock().files.len(), files.capacity);
            let mut bytes = [0; 4];
            p.read_exact_at(&mut bytes, 0)?;
            assert_eq!(&bytes, b"PBKP");
            f.read_exact_at(&mut bytes, 0)?;
            assert_eq!(&bytes, b"PBKF");
            files.forget_pair(&patch, &full);
            source.read_exact_at(&mut bytes, 0)?;
            assert_eq!(&bytes, b"base");
            assert_eq!(files.cache.lock().files.len(), usize::from(limit != 0));
        }
        Ok(())
    }

    #[test]
    fn invalidation_reopens_replaced_delta_inodes() -> crate::Result<()> {
        let tmp = tempfile::tempdir()?;
        let files = OpenFiles::with_soft_limit(8);
        let patch = tmp.path().join("delta.patch");
        let full = tmp.path().join("delta.full");
        let bitmap = BlockBitmap::default();
        for path in [&patch, &full] {
            let pair = files.writers(&bitmap, &patch, &full)?;
            files.forget_pair(&patch, &full);
            let replacement = tmp.path().join("replacement");
            fs::copy(path, &replacement)?;
            fs::rename(replacement, path)?;
            let reopened = files.writers(&bitmap, &patch, &full)?;
            let (before, after) = if path == &patch {
                (pair.0, reopened.0)
            } else {
                (pair.1, reopened.1)
            };
            assert_ne!(before.metadata()?.ino(), after.metadata()?.ino());
            assert_eq!(fs::metadata(path)?.ino(), after.metadata()?.ino());
            files.forget_pair(&patch, &full);
        }
        Ok(())
    }

    #[test]
    fn replaced_during_open_is_rejected_before_caching() -> crate::Result<()> {
        fn replace(path: &Path) -> crate::Result<File> {
            let file = open_patch(path)?;
            let tmp = path.with_extension("replacement");
            fs::copy(path, &tmp)?;
            fs::rename(tmp, path)?;
            Ok(file)
        }
        let tmp = tempfile::tempdir()?;
        let files = OpenFiles::with_soft_limit(8);
        let patch = tmp.path().join("delta.patch");
        let err = files.delta(&patch, replace).unwrap_err();
        assert!(files.cached(&patch).is_none());
        assert_eq!(
            err.downcast_ref::<io::Error>().unwrap().raw_os_error(),
            Some(libc::ESTALE)
        );
        Ok(())
    }

    #[test]
    fn zero_capacity_reads_without_retaining_descriptors() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("data");
        fs::write(&path, b"ab")?;
        let files = OpenFiles::with_soft_limit(3);
        let mut buf = [0];
        files.read_at(&path, &mut buf, 1)?;
        assert_eq!(&buf, b"b");
        assert!(files.cache.lock().files.is_empty());
        Ok(())
    }

    #[test]
    fn reuse_and_eviction_preserve_in_flight_reads() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let files = OpenFiles::with_soft_limit(8);
        let path = tmp.path().join("first");
        fs::write(&path, b"ab")?;
        let first = files.open(&path)?;
        assert!(Arc::ptr_eq(&first, &files.open(&path)?));
        for i in 0..files.capacity {
            let other = tmp.path().join(i.to_string());
            fs::write(&other, b"cc")?;
            files.open(&other)?;
        }
        assert_eq!(files.cache.lock().files.len(), files.capacity);
        assert!(!Arc::ptr_eq(&first, &files.open(&path)?));
        let mut buf = [0];
        first.read_exact_at(&mut buf, 1)?;
        assert_eq!(&buf, b"b");
        Ok(())
    }

    #[test]
    fn failed_opens_and_short_reads_are_not_cached() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("data");
        let files = OpenFiles::new()?;
        let mut buf = [0];
        assert_eq!(
            files.read_at(&path, &mut buf, 0).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        fs::write(&path, b"")?;
        assert_eq!(
            files.read_at(&path, &mut buf, 0).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(files.cache.lock().files.is_empty());
        fs::write(&path, b"x")?;
        files.read_at(&path, &mut buf, 0)?;
        assert_eq!(&buf, b"x");
        Ok(())
    }
}
