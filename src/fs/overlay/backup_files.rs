//! Bounded, mount-local descriptors for immutable backup page streams.
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    fs::File,
    io,
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug)]
pub(super) struct BackupFiles {
    capacity: usize,
    cache: Mutex<Cache>,
}

#[derive(Debug, Default)]
struct Cache {
    files: HashMap<PathBuf, (Arc<File>, u64)>,
    clock: u64,
}

const MAX_CAPACITY: libc::rlim_t = 8192;

impl BackupFiles {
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
            // Leave at least three quarters for FUSE, deltas and other files.
            capacity: (soft / 4).min(MAX_CAPACITY) as usize,
            cache: Mutex::default(),
        }
    }

    // An evicted descriptor stays valid for in-flight positional reads.
    fn open(&self, path: &Path) -> io::Result<Arc<File>> {
        if self.capacity == 0 {
            return File::open(path).map(Arc::new);
        }
        let mut cache = self.cache.lock();
        cache.clock += 1;
        let now = cache.clock;
        if let Some((file, used)) = cache.files.get_mut(path) {
            *used = now;
            return Ok(file.clone());
        }
        // Neither open nor close on NFS should serialize unrelated readers.
        drop(cache);
        let file = Arc::new(File::open(path)?);
        let mut cache = self.cache.lock();
        if let Some((existing, _)) = cache.files.get(path) {
            return Ok(existing.clone());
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
        Ok(file)
    }

    pub(super) fn read_at(&self, path: &Path, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let file = self.open(path)?;
        if let Err(err) = file.read_exact_at(buf, offset) {
            let mut cache = self.cache.lock();
            if cache
                .files
                .get(path)
                .is_some_and(|(current, _)| Arc::ptr_eq(current, &file))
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
            assert_eq!(BackupFiles::with_soft_limit(limit).capacity, expected);
        }
    }

    #[test]
    fn zero_capacity_reads_without_retaining_descriptors() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let path = tmp.path().join("data");
        fs::write(&path, b"ab")?;
        let files = BackupFiles::with_soft_limit(3);
        let mut buf = [0];
        files.read_at(&path, &mut buf, 1)?;
        assert_eq!(&buf, b"b");
        assert!(files.cache.lock().files.is_empty());
        Ok(())
    }

    #[test]
    fn reuse_and_eviction_preserve_in_flight_reads() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let files = BackupFiles::with_soft_limit(8);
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
        let files = BackupFiles::new()?;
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
