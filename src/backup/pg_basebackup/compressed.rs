//! One bounded decompressed page cache and one forward decoder per chain.
//! Never seek a shared descriptor: File::try_clone would share its cursor.
use super::{codecs::Codec, tar};
use crate::storage::Storage;
use anyhow::{ensure, Result};
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read};
use std::sync::Arc;

pub(super) const PAGE: u64 = 256 * 1024;
const CAPACITY: usize = 64 * 1024 * 1024 / PAGE as usize;
type Key = (usize, u64);

struct Cursor {
    id: usize,
    next: u64,
    reader: Box<dyn Read + Send>,
}

#[derive(Default)]
pub(super) struct State {
    #[cfg(feature = "s3")]
    resumed: Option<(usize, super::seek::Resume)>,
    pages: HashMap<Key, Vec<u8>>,
    order: VecDeque<Key>,
    cursor: Option<Cursor>,
    streams: usize,
}

#[derive(Default, Clone)]
pub(super) struct Cache(
    pub(super) Arc<Mutex<State>>,
    #[cfg(feature = "s3")] pub(super) Option<Arc<super::seek::Queue>>,
);

pub(super) struct Stream {
    file: Arc<dyn Storage>,
    codec: Codec,
    cache: Cache,
    #[cfg(feature = "s3")]
    pub(super) seek: Option<Arc<super::seek::Index>>,
    id: usize,
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream")
            .field("id", &self.id)
            .field("codec", &self.codec)
            .finish_non_exhaustive()
    }
}

pub(super) struct Reader(pub(super) Arc<dyn Storage>, pub(super) u64);
impl Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read_at(buf, self.1)?;
        self.1 += n as u64;
        Ok(n)
    }
}

impl Stream {
    pub fn new(file: Arc<dyn Storage>, codec: Codec, cache: &Cache) -> Self {
        let mut state = cache.0.lock();
        state.streams += 1;
        Self {
            file,
            codec,
            cache: cache.clone(),
            #[cfg(feature = "s3")]
            seek: None,
            id: state.streams,
        }
    }

    #[cfg(feature = "s3")]
    pub fn indexed(mut self, idx: Option<Arc<super::seek::Index>>) -> Self {
        self.seek = idx;
        self
    }

    pub fn scan(&self, mut header: impl FnMut(&[u8])) -> Result<Vec<tar::Member>> {
        let mut end = 0;
        let members = tar::scan(
            |offset, buf| {
                self.read_exact_at(buf, offset)?;
                header(buf);
                end = offset + buf.len() as u64;
                Ok(())
            },
            None,
        )?;
        // Even at an exact page boundary, force the decoder through its trailer.
        let mut state = self.cache.0.lock();
        let last = self.page(&mut state, end / PAGE)?;
        ensure!(
            last.len() as u64 == end % PAGE,
            "trailing data after compressed tar"
        );
        state.cursor = None;
        Ok(members)
    }

    fn page<'a>(&self, state: &'a mut State, index: u64) -> io::Result<&'a [u8]> {
        let key = (self.id, index);
        if state.pages.contains_key(&key) {
            return Ok(&state.pages[&key]);
        }
        #[cfg(feature = "s3")]
        if let Some(idx) = &self.seek {
            let from = state
                .cursor
                .as_ref()
                .filter(|c| c.id == self.id && c.next <= index)
                .map_or(0, |c| c.next);
            let previous = state
                .resumed
                .take()
                .filter(|(id, _)| *id == self.id)
                .map(|(_, r)| r);
            let resume = match previous {
                Some(r) if r.covers(index) => Some(r),
                other => idx.lookup(index, from, &self.file, other)?,
            };
            if let Some(mut r) = resume {
                let mut out = Vec::with_capacity(PAGE as usize);
                r.read(index, &mut out)?;
                state.resumed = Some((self.id, r));
                if state.pages.len() == CAPACITY {
                    let oldest = state.order.pop_front().unwrap();
                    state.pages.remove(&oldest);
                }
                state.order.push_back(key);
                return Ok(state.pages.entry(key).or_insert(out));
            }
        }
        // Detach until success. Never reuse the stream after partial reads or errors.
        let mut cursor = match state.cursor.take() {
            Some(cursor) if cursor.id == self.id && cursor.next <= index => cursor,
            _ => Cursor {
                id: self.id,
                next: 0,
                reader: self.codec.decoder(Reader(self.file.clone(), 0))?,
            },
        };
        let mut buf = if state.pages.len() == CAPACITY {
            let oldest = state.order.pop_front().expect("full cache");
            state.pages.remove(&oldest).expect("cache entry")
        } else {
            Vec::with_capacity(PAGE as usize)
        };
        // Skip old pages without flushing the cache during a backward seek.
        loop {
            buf.resize(PAGE as usize, 0);
            let mut n = 0;
            while n < buf.len() {
                let count = cursor.reader.read(&mut buf[n..])?;
                if count == 0 {
                    break;
                }
                n += count;
            }
            buf.truncate(n);
            if cursor.next == index {
                break;
            }
            if buf.len() as u64 != PAGE {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            cursor.next += 1;
        }
        cursor.next += 1;
        state.cursor = Some(cursor);
        state.order.push_back(key);
        Ok(state.pages.entry(key).or_insert(buf))
    }

    pub fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        let mut state = self.cache.0.lock();
        while !buf.is_empty() {
            let page = self.page(&mut state, offset / PAGE)?;
            let start = (offset % PAGE) as usize;
            if start >= page.len() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let n = buf.len().min(page.len() - start);
            buf[..n].copy_from_slice(&page[start..start + n]);
            buf = &mut buf[n..];
            offset += n as u64;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/pg_compressed_tests.rs"]
mod tests;
