//! Validated pg_probackup 2.8.5 and Postgres Pro Enterprise 16 metadata.
use crate::fs::crc32c;
use anyhow::{ensure, Context, Result};
use std::collections::HashMap;

#[derive(Debug)]
pub(super) struct Control {
    pub parent: Option<String>,
    pub stream: bool,
    pub timeline: u32,
    pub start: u64,
    pub stop: u64,
    pub crc: u32,
    pub checksum: u32,
}
fn lsn(s: &str) -> Result<u64> {
    let (a, b) = s.split_once('/').context("invalid LSN")?;
    Ok((u64::from(u32::from_str_radix(a, 16)?) << 32) | u64::from(u32::from_str_radix(b, 16)?))
}
impl Control {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let mut fields = HashMap::new();
        for line in std::str::from_utf8(bytes)?
            .lines()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.starts_with('#'))
        {
            let (name, value) = line
                .split_once('=')
                .context("invalid backup.control field")?;
            ensure!(
                fields.insert(name.trim(), value.trim()).is_none(),
                "duplicate backup.control field"
            );
        }
        let get = |name: &str| {
            fields
                .get(name)
                .copied()
                .with_context(|| format!("missing {name}"))
        };
        for (name, want) in [
            ("program-version", "2.8.5"),
            ("server-version", "16"),
            ("block-size", "8192"),
            ("xlog-block-size", "8192"),
            ("status", "OK"),
            ("from-replica", "false"),
        ] {
            ensure!(get(name)? == want, "unsupported {name}, expected {want}");
        }
        ensure!(
            matches!(get("compress-alg")?, "lz4" | "none"),
            "unsupported compression"
        );
        let parent = fields
            .get("parent-backup-id")
            .map(|s| {
                s.strip_prefix('\'')
                    .and_then(|v| v.strip_suffix('\''))
                    .context("invalid parent-backup-id")
                    .map(str::to_owned)
            })
            .transpose()?;
        ensure!(
            matches!(
                (get("backup-mode")?, parent.is_some()),
                ("FULL", false) | ("PAGE" | "DELTA", true)
            ),
            "invalid backup mode or parent"
        );
        let c = Self {
            parent,
            stream: get("stream")?.parse()?,
            timeline: get("timelineid")?.parse()?,
            start: lsn(get("start-lsn")?)?,
            stop: lsn(get("stop-lsn")?)?,
            crc: get("content-crc")?.parse()?,
            checksum: get("checksum-version")?.parse()?,
        };
        ensure!(
            c.timeline > 0 && c.start < c.stop && c.checksum <= 1,
            "invalid timeline, checksums or LSN interval"
        );
        Ok(c)
    }
    pub fn segments(&self, width: u64) -> Result<Vec<(String, u64)>> {
        let first = self.start / width;
        let last = (self.stop - 1) / width;
        ensure!(last - first < 65536, "WAL range too large");
        let per_log = (1u64 << 32) / width;
        Ok((first..=last)
            .map(|seg| {
                (
                    format!(
                        "{:08X}{:08X}{:08X}",
                        self.timeline,
                        seg / per_log,
                        seg % per_log
                    ),
                    seg * width,
                )
            })
            .collect())
    }
}
fn word(data: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(data[i..i + 4].try_into().unwrap())
}
fn long(data: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(data[i..i + 8].try_into().unwrap())
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Geometry {
    system: u64,
    pub segment: u64,
    checksum: u32,
}
impl Geometry {
    pub fn parse(data: &[u8], control: &Control) -> Result<Self> {
        ensure!(
            data.len() == 16384 && word(data, 8) == 1346700564 && word(data, 12) == 202308061,
            "unsupported Enterprise pg_control layout"
        );
        ensure!(
            crc32c(&data[..324]) == word(data, 324),
            "pg_control CRC32C mismatch"
        );
        ensure!(
            word(data, 248) == 8192
                && word(data, 252) == 131072
                && word(data, 256) == 8192
                && word(data, 284) == control.checksum,
            "incompatible pg_control geometry"
        );
        let segment = long_word(data, 260);
        ensure!(
            segment.is_power_of_two() && (1 << 20..=1 << 30).contains(&segment),
            "invalid WAL segment size"
        );
        Ok(Self {
            system: long(data, 0),
            segment,
            checksum: control.checksum,
        })
    }
    pub fn check_wal(self, data: &[u8], timeline: u32, addr: u64) -> Result<()> {
        ensure!(
            data.len() == 40
                && word(data, 0) & 0x2ffff == 0x2d113
                && word(data, 4) == timeline
                && long(data, 8) == addr
                && long(data, 24) == self.system
                && long_word(data, 32) == self.segment
                && word(data, 36) == 8192,
            "invalid Enterprise WAL header"
        );
        Ok(())
    }
}
fn long_word(data: &[u8], i: usize) -> u64 {
    u64::from(word(data, i))
}
