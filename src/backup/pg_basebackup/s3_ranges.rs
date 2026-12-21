//! Once there is a seek index, retain recently accessed physical chunks rather
//! than charging for all bytes preceding a seek. Recency is mount-local.
use super::*;
use std::collections::{BTreeMap, HashMap};

pub(super) const PREFIX: &str = ".pbkfs-range-v1-";
pub(super) const WIDTH: u64 = 8 + HASH + CHUNK;
#[derive(Debug, Default)]
pub(super) struct Ranges {
    slots: HashMap<u64, (u64, u64)>,
    order: BTreeMap<u64, u64>,
    clock: u64,
}
impl Ranges {
    fn touch(&mut self, offset: u64, slot: u64) {
        self.clock += 1;
        if let Some((old, _)) = self.slots.insert(offset, (self.clock, slot)) {
            self.order.remove(&old);
        }
        self.order.insert(self.clock, offset);
    }
    pub(super) fn restore(file: &File, total: u64) -> io::Result<Self> {
        let len = file.metadata()?.len() - HASH;
        if !len.is_multiple_of(WIDTH) {
            return Err(invalid("truncated range slot"));
        }
        let mut r = Self::default();
        for slot in 0..len / WIDTH {
            let mut field = [0; 8];
            FileExt::read_exact_at(file, &mut field, HASH + slot * WIDTH)?;
            let off = u64::from_le_bytes(field);
            if off >= total || off % CHUNK != 0 || r.slots.contains_key(&off) {
                return Err(invalid("range offset"));
            }
            r.touch(off, slot);
        }
        Ok(r)
    }
    fn hash(path: &Path, slot: u64, start: u64, bytes: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(path.file_name().unwrap().as_encoded_bytes())
            .chain_update(slot.to_le_bytes())
            .chain_update(start.to_le_bytes())
            .chain_update(bytes)
            .finalize()
            .into()
    }
    pub(super) fn read(
        &mut self,
        path: &Path,
        start: u64,
        len: usize,
    ) -> io::Result<Option<Vec<u8>>> {
        let Some(&(_, slot)) = self.slots.get(&start) else {
            return Ok(None);
        };
        let file = open(path)?.ok_or_else(|| invalid("missing range file"))?;
        let pos = HASH + slot * WIDTH;
        let mut data = vec![0; len];
        let mut header = [0; 40];
        FileExt::read_exact_at(&file, &mut header, pos)?;
        FileExt::read_exact_at(&file, &mut data, pos + 40)?;
        if header[..8] != start.to_le_bytes() || header[8..] != Self::hash(path, slot, start, &data)
        {
            return Err(invalid("compressed range checksum"));
        }
        self.touch(start, slot);
        Ok(Some(data))
    }
    pub(super) fn store(
        &mut self,
        path: &Path,
        budget: u64,
        start: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let count = self.slots.len() as u64;
        let mut opts = File::options();
        opts.read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let file = if count == 0 && !path.try_exists()? {
            let mut f = opts.mode(0o600).create_new(true).open(path)?;
            f.write_all(&Sha256::digest(
                path.file_name().unwrap().as_encoded_bytes(),
            ))?;
            f
        } else {
            opts.open(path)?
        };
        let meta = file.metadata()?;
        let mut key = [0; 32];
        if !meta.is_file() || meta.nlink() != 1 || meta.len() != HASH + count * WIDTH {
            return Err(invalid("changed range file"));
        }
        FileExt::read_exact_at(&file, &mut key, 0)?;
        if key[..] != Sha256::digest(path.file_name().unwrap().as_encoded_bytes())[..] {
            return Err(invalid("range identity"));
        }
        let victim = if count >= (budget - HASH) / WIDTH {
            Some(
                *self
                    .order
                    .first_key_value()
                    .ok_or_else(|| invalid("range cache too small"))?
                    .1,
            )
        } else {
            None
        };
        let slot = victim.map_or(count, |v| self.slots[&v].1);
        let pos = HASH + slot * WIDTH;
        file.write_all_at(data, pos + 40)?;
        if slot == count && data.len() < CHUNK as usize {
            file.set_len(pos + WIDTH)?;
        }
        file.write_all_at(&start.to_le_bytes(), pos)?;
        file.write_all_at(&Self::hash(path, slot, start, data), pos + 8)?;
        file.sync_data()?;
        if let Some(v) = victim {
            let (stamp, _) = self.slots.remove(&v).unwrap();
            self.order.remove(&stamp);
        }
        self.touch(start, slot);
        Ok(())
    }
}
