use super::Codec;
use flate2::{write::GzEncoder, Compression};
use lz4_flex::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};
use std::io::{self, Cursor, Read, Write};

const CODECS: [Codec; 3] = [Codec::Gzip, Codec::Lz4, Codec::Zstd];
const EMPTY_TAR: [u8; 1024] = [0; 1024];

fn encode(codec: Codec, data: &[u8]) -> Vec<u8> {
    match codec {
        Codec::Gzip => {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
            encoder.write_all(data).unwrap();
            encoder.finish().unwrap()
        }
        Codec::Lz4 => {
            let mut encoder = FrameEncoder::new(Vec::new());
            encoder.write_all(data).unwrap();
            encoder.finish().unwrap()
        }
        Codec::Zstd => zstd::stream::encode_all(data, 1).unwrap(),
    }
}

fn decode(codec: Codec, bytes: Vec<u8>) -> io::Result<Vec<u8>> {
    let mut reader = codec.decoder(Cursor::new(bytes))?;
    let mut output = Vec::new();
    reader.read_to_end(&mut output)?;
    Ok(output)
}

struct OneByte(Cursor<Vec<u8>>);

impl Read for OneByte {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = buf.len().min(1);
        self.0.read(&mut buf[..n])
    }
}

#[test]
fn streams_through_short_reads_and_repeated_eof() {
    for codec in CODECS {
        let input = OneByte(Cursor::new(encode(codec, &EMPTY_TAR)));
        let mut reader = codec.decoder(input).unwrap();
        let mut output = [1; 1024];
        for chunk in output.chunks_mut(13) {
            assert_eq!(reader.read(&mut []).unwrap(), 0);
            reader.read_exact(chunk).unwrap();
        }
        assert_eq!(output, EMPTY_TAR);
        assert_eq!(reader.read(&mut [0]).unwrap(), 0);
        assert_eq!(reader.read(&mut [0]).unwrap(), 0);
    }
}

#[test]
fn rejects_every_truncation_including_the_last_byte() {
    for codec in CODECS {
        let encoded = encode(codec, &EMPTY_TAR);
        assert_eq!(decode(codec, encoded.clone()).unwrap(), EMPTY_TAR);
        for cut in 0..encoded.len() {
            assert!(
                decode(codec, encoded[..cut].to_vec()).is_err(),
                "{codec:?} accepted {cut} of {} bytes",
                encoded.len()
            );
        }
    }
}

#[test]
fn rejects_trailing_bytes_after_a_complete_tar() {
    for codec in CODECS {
        for tail in [&b"\0"[..], b"not another compressed stream"] {
            let mut encoded = encode(codec, &EMPTY_TAR);
            encoded.extend_from_slice(tail);
            assert!(decode(codec, encoded).is_err(), "{codec:?}: {tail:?}");
        }
    }
}

#[test]
fn gzip_decodes_all_pg_wal_members_and_checks_the_last_one() {
    let mut encoded = encode(Codec::Gzip, b"first");
    encoded.extend(encode(Codec::Gzip, b"second"));
    assert_eq!(
        decode(Codec::Gzip, encoded.clone()).unwrap(),
        b"firstsecond"
    );
    encoded.pop();
    assert!(decode(Codec::Gzip, encoded).is_err());
}

#[test]
fn rejects_extra_frames_even_if_they_produce_no_output() {
    for codec in [Codec::Lz4, Codec::Zstd] {
        let mut encoded = encode(codec, &EMPTY_TAR);
        encoded.extend(encode(codec, b""));
        assert!(decode(codec, encoded).is_err(), "{codec:?}");
    }
    let mut encoded = encode(Codec::Zstd, &EMPTY_TAR);
    encoded.extend_from_slice(&0x184d_2a50_u32.to_le_bytes()); // Skippable frame.
    encoded.extend_from_slice(&0_u32.to_le_bytes());
    assert!(decode(Codec::Zstd, encoded).is_err());
}

#[test]
fn lz4_empty_data_block_is_not_an_end_mark() {
    let mut encoded = encode(Codec::Lz4, &EMPTY_TAR);
    encoded.truncate(encoded.len() - 4);
    encoded.extend_from_slice(&0x8000_0000_u32.to_le_bytes());
    assert!(decode(Codec::Lz4, encoded.clone()).is_err());
    encoded.extend_from_slice(&0_u32.to_le_bytes());
    assert_eq!(decode(Codec::Lz4, encoded).unwrap(), EMPTY_TAR);
}

#[test]
fn lz4_preserves_linked_blocks_and_checks_the_content_checksum() {
    let data = vec![42; 3 * 65536 + 31];
    let info = FrameInfo::new()
        .block_size(BlockSize::Max64KB)
        .block_mode(BlockMode::Linked)
        .block_checksums(true)
        .content_size(Some(data.len() as u64))
        .content_checksum(true);
    let mut encoder = FrameEncoder::with_frame_info(info, Vec::new());
    encoder.write_all(&data).unwrap();
    let mut encoded = encoder.finish().unwrap();
    assert_eq!(decode(Codec::Lz4, encoded.clone()).unwrap(), data);
    *encoded.last_mut().unwrap() ^= 1;
    assert!(decode(Codec::Lz4, encoded.clone()).is_err());
    encoded.pop();
    assert!(decode(Codec::Lz4, encoded).is_err());
}
