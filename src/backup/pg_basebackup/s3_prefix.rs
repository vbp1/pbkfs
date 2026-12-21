//! Optional, mount-wide compressed prefix cache. Readers replay from offset
//! zero; a sequential scan must never displace an earlier chunk.
use super::*;
use std::os::unix::fs::FileExt;
use std::sync::OnceLock;

#[cfg(test)]
#[path = "../../../tests/unit/pg_s3_cache_tests.rs"]
mod tests;

const NAME_PREFIX: &str = ".pbkfs-prefix-v1-";
const HASH: u64 = 32;
const STRIDE: u64 = HASH + CHUNK;

#[derive(Debug)]
pub(crate) struct Prefix {
    pub(super) name: String,
    size: u64,
    slot: OnceLock<Slot>,
}

#[derive(Debug)]
struct Slot {
    path: PathBuf,
    budget: u64,
    pool: Arc<Mutex<Pool>>,
}

#[derive(Debug)]
struct Pool {
    active: bool,
    paths: Vec<PathBuf>,
}

fn invalid(reason: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("invalid compressed cache: {reason}"),
    )
}

fn open(path: &Path) -> io::Result<Option<File>> {
    let file = match File::options()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    let attr = file.metadata()?;
    if !attr.is_file() || attr.nlink() != 1 {
        return Err(invalid("expected a private regular file"));
    }
    let mut header = [0; 32];
    FileExt::read_exact_at(&file, &mut header, 0)?;
    if header[..] != Sha256::digest(path.file_name().unwrap().as_encoded_bytes())[..] {
        return Err(invalid("source mismatch"));
    }
    Ok(Some(file))
}

impl Pool {
    fn write_result(&mut self, result: io::Result<()>) -> io::Result<()> {
        match result {
            Err(e) if matches!(e.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT)) => {
                self.active = false;
                // The worker log can be on this very filesystem. Release space first.
                // An unlink failure must not discard a verified S3 response.
                let mut failed = Vec::new();
                for path in &self.paths {
                    if let Err(err) = fs::remove_file(path) {
                        if err.kind() != io::ErrorKind::NotFound {
                            failed.push((path, err));
                        }
                    }
                }
                tracing::warn!(error=%e, "compressed cache full; reading directly from S3 until unmount");
                for (path, err) in failed {
                    tracing::warn!(?path,error=%err,"could not release compressed cache file");
                }
                Ok(())
            }
            r => r,
        }
    }
}

impl Prefix {
    pub(super) fn new(id: &str, key: &str, size: u64) -> Arc<Self> {
        let hash = Sha256::new().chain_update(id).chain_update(key).finalize();
        Arc::new(Self {
            name: format!("{NAME_PREFIX}{hash:x}"),
            size,
            slot: OnceLock::new(),
        })
    }

    // Small streams take only what they need. Share the remaining space equally,
    // counting the file header and every checksum against the limit.
    pub(crate) fn enable(
        mut streams: Vec<&Self>,
        diff: &Path,
        mut remaining: u64,
        bound: bool,
    ) -> Result<()> {
        streams.sort_by_key(|p| (p.size, &p.name));
        let paths: Vec<_> = streams.iter().map(|s| diff.join(&s.name)).collect();
        // Never silently exceed the declared limit or reclaim unrelated files.
        let expected: HashSet<_> = paths.iter().collect();
        for entry in fs::read_dir(diff)? {
            let entry = entry?;
            if entry
                .file_name()
                .as_encoded_bytes()
                .starts_with(NAME_PREFIX.as_bytes())
            {
                ensure!(
                    expected.contains(&entry.path()),
                    "unexpected compressed cache {:?}; inspect the diff or choose a fresh one",
                    entry.path()
                );
            }
        }
        let pool = Arc::new(Mutex::new(Pool {
            active: true,
            paths: paths.clone(),
        }));
        let mut oversized = Vec::new();
        for (i, (stream, path)) in streams.iter().zip(paths).enumerate() {
            let share = remaining / (streams.len() - i) as u64;
            let cost = stream
                .size
                .saturating_add(HASH * (1 + stream.size.div_ceil(CHUNK)));
            let budget = share.min(cost);
            remaining -= budget;
            if let Some(file) = open(&path)? {
                ensure!(
                    bound,
                    "unexpected compressed cache in an unbound diff: {path:?}"
                );
                if file.metadata()?.len() > budget {
                    oversized.push(path.clone());
                }
            }
            stream
                .slot
                .set(Slot {
                    path,
                    budget,
                    pool: pool.clone(),
                })
                .map_err(|_| invalid("already enabled"))?;
        }
        for path in oversized {
            fs::remove_file(path)?;
        }
        Ok(())
    }

    fn checksum(&self, start: u64, bytes: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(&self.name)
            .chain_update(start.to_le_bytes())
            .chain_update(bytes)
            .finalize()
            .into()
    }

    pub(super) fn chunk(
        &self,
        start: u64,
        len: usize,
        get: impl FnOnce(u64, usize) -> io::Result<Vec<u8>>,
        verify: impl FnOnce(&[u8]) -> io::Result<()>,
    ) -> io::Result<Vec<u8>> {
        let Some(slot) = self.slot.get() else {
            let data = get(start, len)?;
            verify(&data)?;
            return Ok(data);
        };
        let mut pool = slot.pool.lock();
        let pos = HASH + start / CHUNK * STRIDE;
        let take = slot.budget.saturating_sub(pos + HASH).min(len as u64) as usize;
        if !pool.active || take == 0 {
            let data = get(start, len)?;
            verify(&data)?;
            return Ok(data);
        }
        let mut data = Vec::with_capacity(len);
        let mut end = HASH;
        if let Some(file) = open(&slot.path)? {
            end = file.metadata()?.len();
            if end > pos {
                let n = (end - pos).min(STRIDE);
                if n <= HASH || n > HASH + take as u64 {
                    return Err(invalid("record length"));
                }
                data.resize((n - HASH) as usize, 0);
                let mut checksum = [0; 32];
                FileExt::read_exact_at(&file, &mut checksum, pos)?;
                FileExt::read_exact_at(&file, &mut data, pos + HASH)?;
                if checksum != self.checksum(start, &data) {
                    return Err(invalid("checksum mismatch"));
                }
            }
        }
        let saved = data.len();
        if saved < len {
            data.extend(get(start + saved as u64, len - saved)?);
        }
        verify(&data)?;
        // Never create a hole when the first request follows a warm decoder.
        if saved < take && end >= pos {
            let write = || -> io::Result<()> {
                let mut opts = File::options();
                opts.write(true)
                    .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
                let file = if end == HASH && !slot.path.try_exists()? {
                    let mut f = opts.create_new(true).mode(0o600).open(&slot.path)?;
                    f.write_all(&Sha256::digest(self.name.as_bytes()))?;
                    f
                } else {
                    opts.open(&slot.path)?
                };
                let meta = file.metadata()?;
                if !meta.is_file() || meta.nlink() != 1 || meta.len() != end {
                    return Err(invalid("file changed"));
                }
                file.write_all_at(&self.checksum(start, &data[..take]), pos)?;
                file.write_all_at(&data[..take], pos + HASH)?;
                file.sync_data()
            };
            pool.write_result(write())?;
        }
        Ok(data)
    }
}
