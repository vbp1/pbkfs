//! The tar dialect written by PostgreSQL 17–19 (src/port/tar.c).

use std::path::PathBuf;

use anyhow::{bail, ensure, Context, Result};

const BLOCK: u64 = 512;
type Header = [u8; BLOCK as usize];
const ZERO: Header = [0; BLOCK as usize];

#[derive(Debug)]
pub(super) struct Member {
    pub path: PathBuf,
    pub offset: u64,
    pub size: u64,
    pub directory: bool,
    pub mode: u32,
    pub mtime: u64,
}

/// Read exactly one block per call, skipping payloads and their padding.
/// For streams the caller checks EOF after the second zero block.
pub(super) fn scan(
    mut read: impl FnMut(u64, &mut [u8]) -> Result<()>,
    len: Option<u64>,
) -> Result<Vec<Member>> {
    let mut block = |pos: u64| -> Result<(Header, u64)> {
        let end = pos
            .checked_add(BLOCK)
            .context("tar block offset overflow")?;
        if let Some(len) = len {
            ensure!(end <= len, "truncated tar block at {pos}, length {len}");
        }
        let mut data = ZERO;
        read(pos, &mut data).with_context(|| format!("read tar block at {pos}"))?;
        Ok((data, end))
    };

    let mut members = Vec::new();
    let mut pos = 0;
    loop {
        let (header, offset) = block(pos)?;
        if header == ZERO {
            let (last, end) = block(offset)?;
            ensure!(last == ZERO, "expected second zero tar block at {offset}");
            if let Some(len) = len {
                ensure!(
                    end == len,
                    "trailing data after tar end at {end}, length {len}"
                );
            }
            return Ok(members);
        }
        let member =
            parse(&header, offset).with_context(|| format!("invalid tar header at {pos}"))?;
        pos = member
            .size
            .checked_next_multiple_of(BLOCK)
            .and_then(|size| offset.checked_add(size))
            .with_context(|| format!("tar size overflow at {pos}: {}", member.size))?;
        members.push(member);
    }
}

fn parse(h: &Header, offset: u64) -> Result<Member> {
    let checksum = 8 * u64::from(b' ')
        + h[..148]
            .iter()
            .chain(&h[156..])
            .map(|&b| u64::from(b))
            .sum::<u64>();
    let stored = number(&h[148..156]).context("invalid tar checksum")?;
    ensure!(
        stored == checksum,
        "tar checksum {stored}, expected {checksum}"
    );
    ensure!(
        &h[257..265] == b"ustar\x0000",
        "invalid tar magic or version"
    );
    ensure!(h[157..257] == [0; 100], "unexpected tar link target");
    ensure!(h[345..] == [0; 167], "unexpected tar prefix or extension");
    for owner in [&h[265..297], &h[297..329]] {
        ensure!(
            &owner[..8] == b"postgres" && owner[8..] == [0; 24],
            "invalid PostgreSQL tar owner"
        );
    }
    ensure!(&h[329..345] == b"0000000 0000000 ", "invalid tar devices");

    let directory = match h[156] {
        b'0' => false,
        b'5' => true,
        kind => bail!("unsupported tar member type {kind:#x}"),
    };
    let mode = number(&h[100..108]).context("invalid tar mode")?;
    ensure!(mode <= 0o7777, "invalid tar mode {mode:o}");
    for id in [&h[108..116], &h[116..124]] {
        u32::try_from(number(id)?).context("tar uid or gid overflow")?;
    }
    let size = number(&h[124..136]).context("invalid tar size")?;
    ensure!(size <= i64::MAX as u64, "tar size {size} exceeds pgoff_t");
    ensure!(!directory || size == 0, "tar directory has size {size}");
    Ok(Member {
        path: path(&h[..100], directory)?,
        offset,
        size,
        directory,
        mode: mode as u32,
        mtime: number(&h[136..148]).context("invalid tar mtime")?,
    })
}

// print_tar_number uses zero-filled octal with a space terminator, switching
// to unsigned big-endian only when the value no longer fits in octal.
fn number(field: &[u8]) -> Result<u64> {
    let mut value = 0u64;
    match field {
        [0x80, bytes @ ..] => {
            for &byte in bytes {
                value = value.checked_mul(256).context("tar number overflow")? | u64::from(byte);
            }
            ensure!(
                value >= 1 << (3 * bytes.len()),
                "noncanonical binary tar number"
            );
        }
        [digits @ .., b' '] => {
            for &digit in digits {
                ensure!(
                    (b'0'..=b'7').contains(&digit),
                    "invalid tar digit {digit:#x}"
                );
                value = value * 8 + u64::from(digit - b'0');
            }
        }
        _ => bail!("invalid tar number {field:?}"),
    }
    Ok(value)
}

fn path(field: &[u8], directory: bool) -> Result<PathBuf> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    let name = std::str::from_utf8(&field[..end]).context("non-UTF-8 tar path")?;
    let padding = &field[end..];
    if padding.iter().any(|&b| b != 0) {
        // receivelog.c opens XXXXXXXX.history.tmp. walmethods.c replaces the
        // name with strlcpy on close, leaving "tmp" after the new NUL.
        ensure!(
            !directory
                && name.strip_suffix(".history").is_some_and(|id| {
                    id.len() == 8 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'A'..=b'F'))
                })
                && padding.starts_with(b"\0tmp")
                && padding[4..].iter().all(|&b| b == 0),
            "invalid tar name padding for {name:?}"
        );
    }
    // tarCreateHeader appends '/' even if the directory name takes 99 bytes.
    let name = if directory {
        let dir = name
            .strip_suffix('/')
            .context("missing tar directory slash")?;
        // basebackup.c emits these two synthetic directories with a leading ./.
        match dir {
            "./pg_wal/archive_status" | "./pg_wal/summaries" => &dir[2..],
            _ => dir,
        }
    } else {
        name
    };
    ensure!(
        name.len() <= 99 && name.split('/').all(|part| !matches!(part, "" | "." | "..")),
        "invalid tar path {name:?}"
    );
    Ok(PathBuf::from(name))
}

#[cfg(test)]
#[path = "../../../tests/unit/pg_tar_tests.rs"]
mod tests;
