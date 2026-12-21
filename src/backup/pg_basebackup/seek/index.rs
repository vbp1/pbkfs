//! A disposable, append-only index. A complete record covers whole decoded
//! pages after a decoder boundary. The last short page uses the normal reader.
use super::*;
use parking_lot::RwLock;
use std::{
    collections::BTreeMap,
    ffi::CString,
    os::unix::{
        ffi::OsStrExt,
        fs::{FileExt, MetadataExt, OpenOptionsExt},
        io::AsRawFd,
    },
};

use super::decoder::Decoder;

pub(crate) const PREFIX: &str = ".pbkfs-seek-v1-";
const HEADER: u64 = 64;
const MAX_RECORD: u64 = MAX_STATE + 1024 * 1024;

pub(super) fn anonymous(dir: &Path) -> io::Result<File> {
    File::options()
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(libc::O_TMPFILE)
        .open(dir)
}

fn publish(file: &File, path: &Path) -> io::Result<()> {
    let fd = CString::new(format!("/proc/self/fd/{}", file.as_raw_fd()))?;
    let dest = CString::new(path.as_os_str().as_bytes())?;
    // O_TMPFILE has no path before validation. linkat never replaces a file.
    let rc = unsafe {
        libc::linkat(
            libc::AT_FDCWD,
            fd.as_ptr(),
            libc::AT_FDCWD,
            dest.as_ptr(),
            libc::AT_SYMLINK_FOLLOW,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
struct Entry {
    pos: u64,
    logical: u64,
    compressed: u64,
    packed: u64,
    pages: u64,
}
impl Entry {
    fn first(self) -> u64 {
        self.logical.div_ceil(PAGE)
    }
    fn end(self) -> u64 {
        self.first() + self.pages
    }
    fn size(self) -> u64 {
        HEADER + self.packed + self.pages * 32
    }
    fn header(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        for (b, n) in
            bytes
                .chunks_exact_mut(8)
                .zip([self.logical, self.compressed, self.packed, self.pages])
        {
            b.copy_from_slice(&n.to_le_bytes());
        }
        bytes
    }
    fn digest(self, name: &str, body: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(name)
            .chain_update(self.pos.to_le_bytes())
            .chain_update(self.header())
            .chain_update(body)
            .finalize()
            .into()
    }
    fn load(file: &File, name: &str, pos: u64, total: u64) -> io::Result<(Self, Vec<u8>)> {
        let mut header = [0; 64];
        file.read_exact_at(&mut header, pos)?;
        let field = |i: usize| u64::from_le_bytes(header[i..i + 8].try_into().unwrap());
        let e = Self {
            pos,
            logical: field(0),
            compressed: field(8),
            packed: field(16),
            pages: field(24),
        };
        if e.logical > i64::MAX as u64
            || e.compressed > total
            || e.pages == 0
            || e.pages > 32768
            || e.packed == 0
            || e.packed > MAX_STATE
            || e.size() > MAX_RECORD
        {
            return Err(invalid("snapshot bounds"));
        }
        let mut data = vec![0; (e.size() - HEADER) as usize];
        file.read_exact_at(&mut data, pos + HEADER)?;
        if e.digest(name, &data) != header[32..] {
            return Err(invalid("seek record checksum"));
        }
        Ok((e, data))
    }
}

#[derive(Default, Debug)]
struct State {
    entries: BTreeMap<u64, Entry>,
    pending: Vec<(Entry, Vec<u8>, queue::Slot)>,
    file: Option<Arc<File>>,
    published: bool,
    ready: bool,
    len: u64,
}

#[derive(Debug)]
pub(super) struct Records {
    pub name: String,
    pub size: u64,
    pub codec: Codec,
    pub budget: Arc<Budget>,
    state: RwLock<State>,
}
impl Records {
    pub fn new(key: &str, size: u64, codec: Codec, budget: Arc<Budget>) -> Self {
        let id = Sha256::digest(key.as_bytes());
        Self {
            name: format!("{PREFIX}{id:x}"),
            size,
            codec,
            budget,
            state: RwLock::default(),
        }
    }
    pub fn restore(&self, path: &Path, bound: bool) -> io::Result<u64> {
        let f = match File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            file => file?,
        };
        let meta = f.metadata()?;
        if !bound || !meta.is_file() || meta.nlink() != 1 || meta.len() == 0 {
            return Err(invalid("unexpected seek file"));
        }
        let mut state = self.state.write();
        let mut pos = 0;
        let mut end = 0;
        while pos < meta.len() {
            let (entry, _) = Entry::load(&f, &self.name, pos, self.size)?;
            if entry.first() < end {
                return Err(invalid("overlapping seek records"));
            }
            end = entry.end();
            pos += entry.size();
            state.entries.insert(entry.first(), entry);
        }
        state.len = pos;
        state.published = true;
        state.file = Some(Arc::new(f));
        Ok(pos)
    }
    pub fn forget(&self) {
        *self.state.write() = State::default();
    }
    pub fn activate(&self) -> bool {
        let mut state = self.state.write();
        state.ready = true;
        !state.pending.is_empty()
    }
    // Only the seek worker persists records. Preflight can leave verified
    // bytes in RAM, but even anonymous disk writes require activation.
    pub fn flush(&self) -> io::Result<()> {
        let pending = std::mem::take(&mut self.state.write().pending);
        for (entry, bytes, _permit) in pending {
            if self.budget.stop.load(Ordering::Acquire) {
                break;
            }
            self.persist(entry, &bytes)?;
        }
        Ok(())
    }
    pub fn existing(&self) -> bool {
        self.state.read().published
    }
    pub fn end(&self) -> u64 {
        let s = self.state.read();
        s.pending
            .last()
            .map(|(e, _, _)| e.end())
            .or_else(|| s.entries.last_key_value().map(|(_, e)| e.end()))
            .unwrap_or(0)
    }
    pub fn append(&self, point: &Point, hashes: &[[u8; 32]]) -> io::Result<bool> {
        if hashes.is_empty() {
            return Ok(true);
        }
        // A highly compressible window can fit on disk but exceed the
        // deserialization limit. Never publish an unreadable interval.
        if point.state.len() as u64 > MAX_STATE {
            return Ok(false);
        }
        let pos = self.state.read().len;
        let packed = zstd::bulk::compress(&point.state, 1)?;
        let entry = Entry {
            pos,
            compressed: point.physical,
            logical: point.logical,
            packed: packed.len() as u64,
            pages: hashes.len() as u64,
        };
        if entry.first() < self.end() {
            return Ok(true);
        }
        if entry.packed > MAX_STATE || entry.pages > 32768 || !self.budget.reserve(entry.size()) {
            return Ok(false);
        }
        let mut data = packed;
        for hash in hashes {
            data.extend_from_slice(hash)
        }
        let mut buf = Vec::with_capacity(entry.size() as usize);
        buf.extend_from_slice(&entry.header());
        buf.extend_from_slice(&entry.digest(&self.name, &data));
        buf.extend_from_slice(&data);
        {
            let mut s = self.state.write();
            if !s.ready {
                let Some(slot) = queue::Slot::take(&self.budget.staging, entry.size()) else {
                    self.budget
                        .available
                        .fetch_add(entry.size(), Ordering::Release);
                    return Ok(false);
                };
                s.len += entry.size();
                s.pending.push((entry, buf, slot));
                return Ok(true);
            }
        }
        self.flush()?;
        self.persist(entry, &buf)?;
        Ok(true)
    }
    fn persist(&self, entry: Entry, buf: &[u8]) -> io::Result<()> {
        if self.budget.stop.load(Ordering::Acquire) {
            return Ok(());
        }
        let saved = self.state.read().file.clone();
        let file = match &saved {
            Some(f) => f.clone(),
            None => Arc::new(anonymous(&self.budget.diff)?),
        };
        if let Err(e) = file
            .write_all_at(buf, entry.pos)
            .and_then(|_| file.sync_data())
        {
            file.set_len(entry.pos)?;
            return Err(e);
        }
        if saved.is_none() {
            publish(&file, &self.budget.diff.join(&self.name))?;
        }
        let mut s = self.state.write();
        s.file = Some(file);
        s.published = true;
        s.len = entry.pos + entry.size();
        s.entries.insert(entry.first(), entry);
        tracing::debug!(
            start = entry.first(),
            end = entry.end(),
            compressed = entry.compressed,
            "saved verified seek interval"
        );
        Ok(())
    }
    pub fn lookup(
        &self,
        page: u64,
        from: u64,
        file: &Arc<dyn crate::storage::Storage>,
        previous: Option<Resume>,
    ) -> io::Result<Option<Resume>> {
        let (entry, disk) = {
            let s = self.state.read();
            if !s.ready {
                return Ok(None);
            }
            let Some((_, &entry)) = s.entries.range(..=page).next_back() else {
                return Ok(None);
            };
            if page >= entry.end() || entry.first() <= from {
                return Ok(None);
            }
            (entry, s.file.as_ref().unwrap().clone())
        };
        let (saved, body) = Entry::load(&disk, &self.name, entry.pos, self.size)?;
        if saved.header() != entry.header() {
            return Err(invalid("changed seek record"));
        }
        let (snapshot, checks) = body.split_at(entry.packed as usize);
        // The first page in the next interval may have been served by
        // the decoded FIFO. Reuse the block even if we skip cached pages.
        if let Some(mut resume) = previous.filter(|r| {
            r.next <= entry.first()
                && r.skip == 0
                && entry.first() - r.next <= ((r.block.len() - r.cursor) as u64 / PAGE)
        }) {
            resume.cursor += ((entry.first() - resume.next) * PAGE) as usize;
            resume.next = entry.first();
            resume.first = entry.first();
            resume.checks = checks.to_vec();
            return Ok(Some(resume));
        }
        let snapshot = zstd::bulk::decompress(snapshot, MAX_STATE as usize)?;
        let reader = super::super::compressed::Reader(file.clone(), entry.compressed);
        let decoder = Decoder::new(
            self.codec,
            reader,
            entry.compressed,
            entry.logical,
            &snapshot,
        )?;
        tracing::debug!(
            page,
            compressed = entry.compressed,
            logical = entry.logical,
            "restoring verified seek interval"
        );
        Ok(Some(Resume {
            decoder,
            block: Vec::new(),
            cursor: 0,
            checks: checks.to_vec(),
            first: entry.first(),
            next: entry.first(),
            skip: (entry.first() * PAGE - entry.logical) as usize,
        }))
    }
}

pub(crate) struct Resume {
    decoder: Decoder,
    block: Vec<u8>,
    cursor: usize,
    checks: Vec<u8>,
    first: u64,
    next: u64,
    skip: usize,
}
impl Resume {
    pub fn covers(&self, page: u64) -> bool {
        page >= self.next && page - self.first < (self.checks.len() / 32) as u64
    }
    pub fn read(&mut self, page: u64, out: &mut Vec<u8>) -> io::Result<()> {
        if !self.covers(page) {
            return Err(invalid("unverified seek page"));
        }
        self.skip += ((page - self.next) * PAGE) as usize;
        out.clear();
        while out.len() < PAGE as usize {
            if self.cursor == self.block.len() {
                if !self.decoder.next(&mut self.block)? {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                self.cursor = 0;
            }
            let skip = self.skip.min(self.block.len() - self.cursor);
            self.skip -= skip;
            self.cursor += skip;
            let n = (self.block.len() - self.cursor).min(PAGE as usize - out.len());
            out.extend_from_slice(&self.block[self.cursor..self.cursor + n]);
            self.cursor += n;
        }
        let pos = (page - self.first) as usize * 32;
        if Sha256::digest(&*out)[..] != self.checks[pos..pos + 32] {
            return Err(invalid("restored page checksum"));
        }
        self.next = page + 1;
        Ok(())
    }
}
