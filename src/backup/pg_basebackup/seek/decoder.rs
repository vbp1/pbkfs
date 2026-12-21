//! Restartable block decoders. Only the ordinary streaming decoder validates
//! a frame. A restart is usable only inside a verified interval (see index).
use super::*;
use bincode::Options;
use iluvatar::compress::{
    checkpoint::Checkpoint,
    decompressor::{DecompressStatus, Decompressor},
    zstd_dec::ZstdDecompressor,
};
use miniz_oxide::inflate::{
    core::{decompress, inflate_flags::*, BlockBoundaryState, DecompressorOxide},
    TINFLStatus,
};
use std::io::{BufRead, BufReader};

pub(super) struct Decoder {
    reader: BufReader<Box<dyn Read + Send>>,
    pub compressed: u64,
    pub logical: u64,
    state: State,
}

enum State {
    Gzip {
        inflater: Box<DecompressorOxide>,
        dict: Vec<u8>,
        pos: usize,
        boundary: bool,
        header: bool,
    },
    Lz4 {
        flags: u8,
        block: usize,
        dict: Vec<u8>,
    },
    Zstd(Box<ZstdDecompressor>),
}

fn u32le(r: &mut impl Read) -> io::Result<u32> {
    let mut b = [0; 4];
    r.read_exact(&mut b)?;
    Ok(u32::from_le_bytes(b))
}
fn discard(r: &mut impl Read, n: u64) -> io::Result<()> {
    if io::copy(&mut r.take(n), &mut io::sink())? != n {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(())
}

impl Decoder {
    pub fn new(
        codec: Codec,
        input: impl Read + Send + 'static,
        compressed: u64,
        logical: u64,
        snapshot: &[u8],
    ) -> io::Result<Self> {
        let mut reader = BufReader::new(Box::new(input) as Box<dyn Read + Send>);
        let mut offset = compressed;
        let state = match codec {
            Codec::Gzip => {
                let mut dict = vec![0; 32768];
                let inflater = if snapshot.is_empty() {
                    DecompressorOxide::new()
                } else {
                    if snapshot.len() != 32770 || snapshot[0] >= 8 {
                        return Err(invalid("gzip snapshot"));
                    }
                    dict.copy_from_slice(&snapshot[2..]);
                    DecompressorOxide::from_block_boundary_state(&BlockBoundaryState {
                        num_bits: snapshot[0],
                        bit_buf: snapshot[1],
                        ..Default::default()
                    })
                };
                State::Gzip {
                    inflater: Box::new(inflater),
                    dict,
                    pos: 0,
                    boundary: false,
                    header: snapshot.is_empty(),
                }
            }
            Codec::Lz4 => {
                let (flags, block, dict) = if snapshot.is_empty() {
                    let mut head = [0; 7];
                    reader.read_exact(&mut head)?;
                    if head[..4] != 0x184d2204_u32.to_le_bytes() || head[4] & 1 != 0 {
                        return Err(invalid("LZ4 frame"));
                    }
                    offset = 7;
                    if head[4] & 8 != 0 {
                        discard(&mut reader, 8)?;
                        offset += 8;
                    }
                    let code = (head[5] >> 4) & 7;
                    if code < 4 {
                        return Err(invalid("LZ4 block code"));
                    }
                    (head[4], 1usize << (8 + 2 * code), Vec::new())
                } else {
                    if !(5..=65541).contains(&snapshot.len()) {
                        return Err(invalid("LZ4 snapshot"));
                    }
                    let block = u32le(&mut &snapshot[1..])? as usize;
                    if !matches!(block, 65536 | 262144 | 1048576 | 4194304) {
                        return Err(invalid("LZ4 block size"));
                    }
                    (snapshot[0], block, snapshot[5..].to_vec())
                };
                State::Lz4 { flags, block, dict }
            }
            Codec::Zstd => {
                let mut dec = Box::<ZstdDecompressor>::default();
                if !snapshot.is_empty() {
                    let point: Checkpoint = bincode::DefaultOptions::new()
                        .with_fixint_encoding()
                        .with_limit(MAX_STATE)
                        .deserialize(snapshot)
                        .map_err(invalid)?;
                    if point.compressed_offset != compressed || point.uncompressed_offset != logical
                    {
                        return Err(invalid("Zstandard checkpoint position"));
                    }
                    dec.restore(&point).map_err(invalid)?;
                }
                State::Zstd(dec)
            }
        };
        Ok(Self {
            reader,
            compressed: offset,
            logical,
            state,
        })
    }

    pub fn snapshot(&self) -> io::Result<Option<Vec<u8>>> {
        Ok(Some(match &self.state {
            State::Gzip {
                inflater,
                dict,
                pos,
                boundary,
                ..
            } => {
                if !boundary {
                    return Ok(None);
                }
                let b = inflater
                    .block_boundary_state()
                    .ok_or_else(|| invalid("missing gzip boundary"))?;
                let mut bytes = vec![b.num_bits, b.bit_buf];
                bytes.extend_from_slice(&dict[*pos..]);
                bytes.extend_from_slice(&dict[..*pos]);
                bytes
            }
            State::Lz4 { flags, block, dict } => {
                let mut bytes = vec![*flags];
                bytes.extend_from_slice(&(*block as u32).to_le_bytes());
                bytes.extend_from_slice(dict);
                bytes
            }
            State::Zstd(dec) => {
                let point = dec
                    .checkpoint(self.compressed, self.logical)
                    .map_err(invalid)?
                    .ok_or_else(|| invalid("missing Zstandard checkpoint"))?;
                if bincode::serialized_size(&point).map_err(invalid)? > MAX_STATE {
                    return Ok(None);
                }
                bincode::serialize(&point).map_err(invalid)?
            }
        }))
    }

    // Return a whole codec block or a bounded part of one. No seek on the
    // underlying storage and no assumption about the size of a gzip member.
    pub fn next(&mut self, out: &mut Vec<u8>) -> io::Result<bool> {
        out.clear();
        let r = &mut self.reader;
        let mut drained_trailer = false;
        while out.is_empty() {
            match &mut self.state {
                State::Gzip {
                    inflater,
                    dict,
                    pos,
                    boundary,
                    header,
                } => {
                    if *header {
                        if r.fill_buf()?.is_empty() {
                            return Ok(false);
                        }
                        let mut h = [0; 10];
                        r.read_exact(&mut h)?;
                        if h[..3] != [31, 139, 8] || h[3] & 0xe0 != 0 {
                            return Err(invalid("gzip header"));
                        }
                        self.compressed += 10;
                        if h[3] & 4 != 0 {
                            let mut len = [0; 2];
                            r.read_exact(&mut len)?;
                            let n = u16::from_le_bytes(len) as u64;
                            discard(r, n)?;
                            self.compressed += 2 + n;
                        }
                        for mask in [8, 16] {
                            if h[3] & mask != 0 {
                                self.compressed += r.skip_until(0)? as u64;
                            }
                        }
                        if h[3] & 2 != 0 {
                            discard(r, 2)?;
                            self.compressed += 2;
                        }
                        *header = false;
                        *pos = 0;
                        dict.fill(0);
                    }
                    let buf = r.fill_buf()?;
                    let flags = TINFL_FLAG_STOP_ON_BLOCK_BOUNDARY
                        | if buf.is_empty() {
                            0
                        } else {
                            TINFL_FLAG_HAS_MORE_INPUT
                        };
                    let (status, n, m) = decompress(inflater, buf, dict, *pos, flags);
                    self.compressed += n as u64;
                    r.consume(n);
                    out.extend_from_slice(&dict[*pos..*pos + m]);
                    *pos = (*pos + m) % dict.len();
                    *boundary = status == TINFLStatus::BlockBoundary;
                    match status {
                        TINFLStatus::Done => {
                            discard(r, 8)?;
                            self.compressed += 8;
                            *header = true;
                            inflater.init();
                        }
                        TINFLStatus::BlockBoundary => (),
                        TINFLStatus::HasMoreOutput | TINFLStatus::NeedsMoreInput if n + m > 0 => (),
                        _ => return Err(invalid(format!("inflate: {status:?}"))),
                    }
                }
                State::Lz4 { flags, block, dict } => {
                    let field = u32le(r)?;
                    self.compressed += 4;
                    if field == 0 {
                        return Ok(false);
                    }
                    let n = (field & 0x7fff_ffff) as usize;
                    if n > *block {
                        return Err(invalid("oversize LZ4 block"));
                    }
                    let mut src = vec![0; n];
                    r.read_exact(&mut src)?;
                    self.compressed += n as u64;
                    if *flags & 16 != 0 {
                        discard(r, 4)?;
                        self.compressed += 4;
                    }
                    if field >> 31 != 0 {
                        *out = src;
                    } else {
                        out.resize(*block, 0);
                        let count = lz4_flex::block::decompress_into_with_dict(&src, out, dict)
                            .map_err(invalid)?;
                        out.truncate(count);
                    }
                    if *flags & 32 == 0 {
                        dict.drain(
                            ..dict
                                .len()
                                .saturating_add(out.len())
                                .saturating_sub(65536)
                                .min(dict.len()),
                        );
                        dict.extend_from_slice(&out[out.len().saturating_sub(65536)..]);
                    }
                }
                State::Zstd(dec) => {
                    out.resize(131072, 0);
                    let result = dec.decompress(r.fill_buf()?, out).map_err(invalid)?;
                    self.compressed += result.bytes_consumed as u64;
                    r.consume(result.bytes_consumed);
                    out.truncate(result.bytes_produced);
                    if out.is_empty() && result.bytes_consumed == 0 {
                        if result.status == DecompressStatus::StreamEnd {
                            return Ok(false);
                        }
                        // iluvatar may consume a buffered checksum on the first EOF
                        // call. Require an explicit StreamEnd on the next one.
                        if drained_trailer || !r.fill_buf()?.is_empty() {
                            return Err(invalid("stalled Zstandard decoder"));
                        }
                        drained_trailer = true;
                    }
                }
            }
        }
        self.logical += out.len() as u64;
        Ok(true)
    }
}
