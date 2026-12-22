//! A bounded transcript of exact, decoded reads made during chain validation.
//! Never consult this file for a FUSE read. A new reader may request different
//! ranges, in which case we read the original archive as on a cold mount.
use super::*;
use std::io::Read;

const LIMIT: usize = 16 << 20;
const RECORD: usize = 32 + 4;

#[derive(Debug, Default)]
struct Records {
    entries: BTreeMap<[u8; 32], Vec<u8>>,
    size: usize,
}

#[derive(Debug)]
pub(in crate::backup::pg_basebackup::archive) struct Metadata {
    pub(super) name: String,
    records: Mutex<Records>,
    loaded: bool,
}

impl Metadata {
    pub(super) fn load(id: &str, diff: Option<&Path>) -> Result<Self> {
        let mut cache = Self {
            name: format!(".pbkfs-meta-v1-{id}"),
            records: Mutex::default(),
            loaded: false,
        };
        let Some(dir) = diff else { return Ok(cache) };
        let path = dir.join(&cache.name);
        match fs::symlink_metadata(&path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(cache),
            Err(e) => return Err(e.into()),
            Ok(_) => (),
        }
        let mut bytes = Vec::new();
        regular(&path)?
            .take((LIMIT + 33) as u64)
            .read_to_end(&mut bytes)?;
        ensure!(
            (32..=LIMIT + 32).contains(&bytes.len()),
            "invalid metadata cache length: {path:?}"
        );
        let (sum, mut body) = bytes.split_at(32);
        ensure!(
            sum == Self::checksum(&cache.name, body),
            "invalid metadata cache checksum: {path:?}"
        );
        let records = cache.records.get_mut();
        records.size = body.len();
        while !body.is_empty() {
            let mut key = [0; 32];
            let mut raw = [0; 4];
            body.read_exact(&mut key)?;
            body.read_exact(&mut raw)?;
            let n = u32::from_le_bytes(raw) as usize;
            ensure!(n > 0 && n <= body.len(), "invalid metadata record length");
            ensure!(
                records.entries.insert(key, body[..n].to_vec()).is_none(),
                "duplicate metadata record"
            );
            body = &body[n..];
        }
        cache.loaded = true;
        Ok(cache)
    }

    fn checksum(name: &str, body: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(name)
            .chain_update(body)
            .finalize()
            .into()
    }

    pub(in crate::backup::pg_basebackup::archive) fn read(
        &self,
        key: &str,
        offset: u64,
        buf: &mut [u8],
        read: impl FnOnce(&mut [u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let id: [u8; 32] = Sha256::new()
            .chain_update(key)
            .chain_update(offset.to_le_bytes())
            .chain_update((buf.len() as u64).to_le_bytes())
            .finalize()
            .into();
        if let Some(data) = self.records.lock().entries.get(&id) {
            if data.len() != buf.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "metadata range length mismatch",
                ));
            }
            buf.copy_from_slice(data);
            return Ok(());
        }
        // Independent plain objects may be fetching their maps concurrently.
        // Never hold the records lock over a network read.
        read(buf)?;
        let mut records = self.records.lock();
        if !self.loaded
            && buf.len() + RECORD <= LIMIT - records.size
            && !records.entries.contains_key(&id)
        {
            records.size += RECORD + buf.len();
            records.entries.insert(id, buf.to_vec());
        }
        Ok(())
    }

    pub(super) fn publish(self, diff: &Path) -> Result<()> {
        if self.loaded {
            return Ok(());
        }
        let records = self.records.into_inner();
        let mut body = Vec::with_capacity(records.size);
        for (key, data) in records.entries {
            body.extend(key);
            body.extend((data.len() as u32).to_le_bytes());
            body.extend(data);
        }
        publish(diff, &self.name, &Self::checksum(&self.name, &body), &body)
    }
}
