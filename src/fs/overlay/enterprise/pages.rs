use super::super::{header_map::HeaderMap, BlockIndex};
use super::*;
use parking_lot::Mutex;

#[derive(Debug)]
pub(super) struct Stream {
    pub object: Arc<dyn Storage>,
    pub key: usize,
    pub map: Arc<Object>,
    pub header: HeaderMap,
    pub lz4: bool,
    pub index: Mutex<Option<Arc<BlockIndex>>>,
}
impl Stream {
    fn index(&self, blocks: u64) -> Result<Arc<BlockIndex>> {
        let mut slot = self.index.lock();
        if let Some(index) = &*slot {
            return Ok(index.clone());
        }
        let index = Arc::new(self.header.read_from(
            &*self.map,
            self.object.size()?,
            PAGE_SIZE,
            Some(blocks),
        )?);
        *slot = Some(index.clone());
        Ok(index)
    }
    fn decode(&self, raw: &[u8], block: u32, page: &mut [u8]) -> Result<()> {
        let n = raw.len() - 8;
        ensure!(
            raw[..4] == block.to_le_bytes() && raw[4..8] == (n as u32).to_le_bytes(),
            "page header disagrees with map at block {block}"
        );
        if n == PAGE_SIZE {
            page.copy_from_slice(&raw[8..]);
        } else {
            ensure!(self.lz4, "unexpected compressed page");
            ensure!(
                lz4_flex::block::decompress_into(&raw[8..], page)? == PAGE_SIZE,
                "short LZ4 page"
            );
        }
        Ok(())
    }
}
impl Catalog {
    pub(super) fn pages(&self, path: &Path, offset: u64, count: usize) -> Result<Vec<u8>> {
        let first = offset / PAGE_SIZE as u64;
        let skip = offset as usize % PAGE_SIZE;
        let n = (skip + count).div_ceil(PAGE_SIZE);
        let mut out = vec![0; n * PAGE_SIZE];
        let mut done = vec![false; n];
        for layer in &self.layers {
            let file = layer.get(path).context("missing relation ancestor")?;
            ensure!(file.data, "changed relation type");
            let blocks = file.len / PAGE_SIZE as u64;
            for (i, filled) in done.iter().enumerate() {
                ensure!(
                    *filled || first + (i as u64) < blocks,
                    "page missing after truncation"
                );
            }
            if let Body::Pages(stream) = &file.body {
                let index = stream
                    .index(blocks)
                    .with_context(|| format!("page_header_map {:?}", stream.map))?;
                let mut i = 0;
                while i < n {
                    let block = (first + i as u64) as u32;
                    if done[i] {
                        i += 1;
                        continue;
                    }
                    let Some(entry) = index.find(block) else {
                        i += 1;
                        continue;
                    };
                    let start = entry.offset - 8;
                    let mut end = entry.offset + entry.compressed_size as u64;
                    let mut j = i + 1;
                    while j < n && j - i < 128 && !done[j] {
                        let Some(next) = index.find((first + j as u64) as u32) else {
                            break;
                        };
                        if next.offset != end + 8 {
                            break;
                        }
                        end = next.offset + next.compressed_size as u64;
                        j += 1;
                    }
                    let buf = self
                        .cache
                        .read(stream.key, &stream.object, start, (end - start) as usize)
                        .with_context(|| format!("{:?} at {start}", stream.object))?;
                    while i < j {
                        let block = (first + i as u64) as u32;
                        let item = index.find(block).context("missing mapped page")?;
                        let p = (item.offset - start) as usize;
                        stream.decode(
                            &buf[p - 8..p + item.compressed_size as usize],
                            block,
                            &mut out[i * PAGE_SIZE..(i + 1) * PAGE_SIZE],
                        )?;
                        done[i] = true;
                        i += 1;
                    }
                }
            }
            if done.iter().all(|d| *d) {
                out.copy_within(skip..skip + count, 0);
                out.truncate(count);
                return Ok(out);
            }
        }
        anyhow::bail!("missing page in FULL backup")
    }
}
