//! PostgreSQL uses Castagnoli CRC32C, not the IEEE CRC of gzip.

pub(crate) fn crc32c(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("sse4.2") {
        // SAFETY: the CPU supports the instructions used by this function.
        return unsafe { sse42(data) };
    }
    software(data)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn sse42(data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u64, _mm_crc32_u8};

    let mut words = data.chunks_exact(8);
    let mut crc = u64::from(!0u32);
    for word in &mut words {
        let value = u64::from_le_bytes(word.try_into().unwrap());
        crc = _mm_crc32_u64(crc, value);
    }
    let mut crc = crc as u32;
    for &byte in words.remainder() {
        crc = _mm_crc32_u8(crc, byte);
    }
    !crc
}

fn software(data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut crc = i as u32;
            let mut bit = 0;
            while bit < 8 {
                crc = (crc >> 1) ^ if crc & 1 != 0 { 0x82f63b78 } else { 0 };
                bit += 1;
            }
            table[i] = crc;
            i += 1;
        }
        table
    };
    !data.iter().fold(!0u32, |crc, &b| {
        (crc >> 8) ^ TABLE[((crc as u8) ^ b) as usize]
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn castagnoli_check_values() {
        for (bytes, expected) in [(b"".as_slice(), 0), (b"123456789".as_slice(), 0xe3069283)] {
            assert_eq!(software(bytes), expected);
            assert_eq!(crc32c(bytes), expected);
        }
    }

    #[test]
    fn runtime_crc_matches_software_for_unaligned_pages_and_tails() {
        let bytes: Vec<_> = (0..=8207).map(|i| (i * 37 + i / 251) as u8).collect();
        for offset in 0..8 {
            for size in (0..=32).chain(8185..=8199) {
                let input = &bytes[offset..offset + size];
                assert_eq!(
                    crc32c(input),
                    software(input),
                    "offset={offset} size={size}"
                );
            }
        }
    }
}
