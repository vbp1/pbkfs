//! Streaming decompression for pg_basebackup tar archives.

use std::collections::VecDeque;
use std::io::{self, BufRead, BufReader, ErrorKind, Read};

use flate2::read::MultiGzDecoder;
use lz4_flex::frame::FrameDecoder;
use zstd::stream::read::Decoder as ZstdDecoder;

#[derive(Debug, Clone, Copy)]
pub(super) enum Codec {
    Gzip,
    Lz4,
    Zstd,
}

impl Codec {
    /// Drain the decoder to EOF on the validation pass, even after the tar terminator.
    pub fn decoder(self, reader: impl Read + Send + 'static) -> io::Result<Box<dyn Read + Send>> {
        match self {
            // pg_wal.tar.gz can contain multiple consecutive gzip members.
            Self::Gzip => Ok(Box::new(MultiGzDecoder::new(reader))),
            Self::Lz4 => Ok(Box::new(Lz4(FrameDecoder::new(Lz4Input::new(reader)?)))),
            Self::Zstd => Ok(Box::new(Zstd(ZstdDecoder::new(reader)?.single_frame()))),
        }
    }
}

// Check the buffered input, including any bytes read ahead by the decoder.
fn require_eof(input: &mut impl BufRead, message: &'static str) -> io::Result<usize> {
    if input.fill_buf()?.is_empty() {
        Ok(0)
    } else {
        Err(io::Error::new(ErrorKind::InvalidData, message))
    }
}

struct Zstd<R>(ZstdDecoder<'static, BufReader<R>>);

impl<R: Read> Read for Zstd<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        match self.0.read(buf)? {
            0 => require_eof(self.0.get_mut(), "trailing data after zstd frame"),
            n => Ok(n),
        }
    }
}

struct Lz4<R: Read>(FrameDecoder<Lz4Input<R>>);

impl<R: Read> Read for Lz4<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        // An empty data block can also produce zero bytes. Only EndMark ends the frame.
        while !self.0.get_ref().end_mark {
            let n = self.0.read(buf)?;
            if n != 0 {
                return Ok(n);
            }
        }
        require_eof(
            &mut self.0.get_mut().reader,
            "trailing data after LZ4 frame",
        )
    }
}

// lz4_flex 0.11.6 treats UnexpectedEof reading a block size as a clean EOF.
// Read those fields ourselves and replay them to FrameDecoder. The decoder still
// handles linked blocks, content length and all checksums. Never buffer a block here.
struct Lz4Input<R> {
    reader: BufReader<R>,
    pending: VecDeque<u8>,
    remaining: usize,
    block_checksum: bool,
    end_mark: bool,
}

impl<R: Read> Lz4Input<R> {
    fn new(reader: R) -> io::Result<Self> {
        let mut reader = BufReader::new(reader);
        let mut header = [0; 7]; // Magic, FLG, BD and one more byte (minimum descriptor).
        reader.read_exact(&mut header)?;
        if header[..4] != 0x184d_2204_u32.to_le_bytes() {
            return Err(io::Error::new(ErrorKind::InvalidData, "expected LZ4 frame"));
        }
        let flags = header[4];
        let content_size = if flags & 0x08 != 0 { 8 } else { 0 };
        let dict_id = if flags & 0x01 != 0 { 4 } else { 0 };
        Ok(Self {
            reader,
            pending: header.into(),
            remaining: content_size + dict_id,
            block_checksum: flags & 0x10 != 0,
            end_mark: false,
        })
    }

    fn next_block(&mut self) -> io::Result<()> {
        let mut field = [0; 4];
        self.reader.read_exact(&mut field).map_err(|err| {
            if err.kind() == ErrorKind::UnexpectedEof {
                io::Error::new(
                    ErrorKind::InvalidData,
                    "missing or truncated LZ4 block size",
                )
            } else {
                err
            }
        })?;
        self.pending.extend(field);
        let size = u32::from_le_bytes(field);
        self.end_mark = size == 0;
        self.remaining = (size & 0x7fff_ffff) as usize;
        if !self.end_mark && self.block_checksum {
            self.remaining += 4;
        }
        Ok(())
    }
}

impl<R: Read> Read for Lz4Input<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pending.is_empty() {
            if self.end_mark {
                // FrameDecoder reads the optional content checksum after EndMark.
                return self.reader.read(buf);
            }
            if self.remaining != 0 {
                let n = self.remaining.min(buf.len());
                self.reader.read_exact(&mut buf[..n])?;
                self.remaining -= n;
                return Ok(n);
            }
            self.next_block()?;
        }
        self.pending.read(buf)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/pg_codec_tests.rs"]
mod tests;
