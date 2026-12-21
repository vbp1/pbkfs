//! On-disk offsets for PostgreSQL 18, x86-64, default build geometry.

use std::collections::HashMap;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};

use super::{crc32c::crc32c, open_input};

pub(super) const BLOCK: u32 = 8192;
pub(super) const SEGMENT_BLOCKS: u32 = 131072;
const WAL_SEGMENT: u64 = 16 * 1024 * 1024;

// Callers read/check the complete fixed-size structure first.
fn word(data: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap())
}

fn long(data: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(data[offset..offset + 8].try_into().unwrap())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Cluster {
    pub system_id: u64,
    pub timeline: u32,
    checksum_version: u32,
}

impl Cluster {
    pub fn parse(data: &[u8]) -> Result<Self> {
        // catalog/pg_control.h: ControlFileData, through offsetof(crc).
        ensure!(
            data.len() == 8192,
            "pg_control length {}, expected 8192",
            data.len()
        );
        let crc = crc32c(&data[..292]);
        ensure!(
            word(data, 292) == crc,
            "pg_control CRC32C mismatch, computed {crc:08x}"
        );
        for (offset, field, expected) in [
            (8, "pg_control_version", 1800),
            (12, "catalog_version_no", 202506291),
            (204, "maxAlign", 8),
            (216, "blcksz", BLOCK),
            (220, "relseg_size", SEGMENT_BLOCKS),
            (224, "xlog_blcksz", BLOCK),
            (228, "xlog_seg_size", WAL_SEGMENT as u32),
            (232, "nameDataLen", 64),
            (236, "indexMaxKeys", 32),
            (240, "toast_max_chunk_size", 1996),
            (244, "loblksize", 2048),
        ] {
            let actual = word(data, offset);
            ensure!(
                actual == expected,
                "unsupported {field} {actual}, expected {expected}"
            );
        }
        ensure!(
            long(data, 208) == 1234567.0f64.to_bits() && data[248] == 1,
            "expected x86-64 floatFormat and float8ByVal"
        );
        let system_id = long(data, 0);
        let timeline = word(data, 48); // checkPointCopy.ThisTimeLineID
        let checksum_version = word(data, 252);
        ensure!(
            system_id != 0 && timeline != 0,
            "invalid system identifier {system_id} or timeline {timeline}"
        );
        ensure!(
            checksum_version <= 1,
            "unsupported data_checksum_version {checksum_version}"
        );
        Ok(Self {
            system_id,
            timeline,
            checksum_version,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd)]
pub(super) struct Position {
    timeline: u32,
    lsn: u64,
}

fn lsn(text: &str) -> Result<u64> {
    let (hi, lo) = text
        .split_once('/')
        .with_context(|| format!("expected LSN X/X, got {text:?}"))?;
    for part in [hi, lo] {
        ensure!(
            (1..=8).contains(&part.len()) && part.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid LSN {text:?}"
        );
    }
    let value = (u64::from_str_radix(hi, 16)? << 32) | u64::from_str_radix(lo, 16)?;
    ensure!(value != 0, "invalid zero LSN");
    Ok(value)
}

#[derive(Clone, Copy, Debug)]
pub(super) struct WalRange {
    pub start: Position,
    end: u64,
}

impl WalRange {
    pub fn follows(self, previous: Self) -> bool {
        self.start.timeline == previous.start.timeline && self.start.lsn >= previous.end
    }

    pub fn new(cluster: Cluster, timeline: u32, start: &str, end: &str) -> Result<Self> {
        ensure!(
            timeline == cluster.timeline,
            "WAL timeline {timeline}, expected {}",
            cluster.timeline
        );
        let start = Position {
            timeline,
            lsn: lsn(start)?,
        };
        let end = lsn(end)?;
        ensure!(start.lsn < end, "invalid WAL range {start:?} to {end}");
        Ok(Self { start, end })
    }

    fn filename(&self, seg: u64) -> String {
        // access/xlog_internal.h: XLogFileName, 256 segments per log id.
        format!(
            "{:08X}{:08X}{:08X}",
            self.start.timeline,
            seg / 256,
            seg % 256
        )
    }

    pub fn check_segments(
        &self,
        root: &Path,
        files: &HashMap<PathBuf, u64>,
        cluster: Cluster,
    ) -> Result<()> {
        for seg in self.start.lsn / WAL_SEGMENT..=(self.end - 1) / WAL_SEGMENT {
            let path = Path::new("pg_wal").join(self.filename(seg));
            let size = files
                .get(&path)
                .with_context(|| format!("missing required WAL {path:?}"))?;
            ensure!(
                *size == WAL_SEGMENT,
                "invalid WAL size {size} for {path:?}, expected {WAL_SEGMENT}"
            );
            // XLogLongPageHeaderData identifies a segment without scanning its records.
            let mut h = [0; 40];
            let file = open_input(&root.join(&path))?;
            file.read_exact_at(&mut h, 0)
                .with_context(|| format!("read WAL header {path:?}"))?;
            let magic = u16::from_le_bytes([h[0], h[1]]);
            let info = u16::from_le_bytes([h[2], h[3]]);
            ensure!(
                magic == 0xd118
                    && info & 0x0002 != 0 // XLP_LONG_HEADER
                    && info & !0x000f == 0 // XLP_ALL_FLAGS
                    && (1..=cluster.timeline).contains(&word(&h, 4))
                    && long(&h, 8) == seg * WAL_SEGMENT
                    && long(&h, 24) == cluster.system_id
                    && word(&h, 32) as u64 == WAL_SEGMENT
                    && word(&h, 36) == BLOCK,
                "invalid PostgreSQL 18 WAL header {path:?}"
            );
            // A promotion copies the old segment prefix. A standby backup does
            // not force a switch. Only bytes before the required range may
            // belong to that older timeline (xlog.c, XLogFileCopy).
            if word(&h, 4) != cluster.timeline {
                let page = self.start.lsn / u64::from(BLOCK) * u64::from(BLOCK);
                // The switch can also fall inside a page. Its original header
                // survives, but must precede the first required record.
                let first_segment = seg * WAL_SEGMENT;
                ensure!(
                    page >= first_segment && self.start.lsn > first_segment + 40,
                    "unexpected timeline in WAL header {path:?}"
                );
                let mut first = [0; 24];
                file.read_exact_at(&mut first, page % WAL_SEGMENT)?;
                ensure!(
                    word(&first, 0) & 0xffff == 0xd118
                        && (word(&h, 4)..=cluster.timeline).contains(&word(&first, 4))
                        && (word(&first, 4) == cluster.timeline || self.start.lsn > page + 24)
                        && long(&first, 8) == page,
                    "invalid first required WAL page {path:?}"
                );
            }
        }
        Ok(())
    }
}

// Match build_backup_content() in access/transam/xlogbackup.c. Recovery reads
// the first fields in order, so an unordered map of label keys is insufficient.
pub(super) fn check_label(raw: &[u8], wal: WalRange) -> Result<Option<Position>> {
    ensure!(
        raw.ends_with(b"\n") && !raw.contains(&0) && !raw.contains(&b'\r'),
        "invalid backup_label lines"
    );
    let mut lines = std::str::from_utf8(raw)?.lines();
    let mut field = |prefix: &str| {
        lines
            .next()
            .and_then(|s| s.strip_prefix(prefix))
            .with_context(|| format!("expected backup_label field {prefix:?}"))
    };
    let start = field("START WAL LOCATION: ")?;
    let (location, filename) = start
        .split_once(" (file ")
        .context("missing start WAL filename")?;
    ensure!(
        lsn(location)? == wal.start.lsn
            && filename.strip_suffix(')')
                == Some(wal.filename(wal.start.lsn / WAL_SEGMENT).as_str()),
        "START WAL LOCATION {start:?} disagrees with WAL range"
    );
    let checkpoint = lsn(field("CHECKPOINT LOCATION: ")?)?;
    ensure!(
        (wal.start.lsn..wal.end).contains(&checkpoint),
        "checkpoint {checkpoint} outside WAL range"
    );
    ensure!(
        field("BACKUP METHOD: ")? == "streamed",
        "expected streamed backup"
    );
    ensure!(
        matches!(field("BACKUP FROM: ")?, "primary" | "standby"),
        "invalid BACKUP FROM"
    );
    ensure!(!field("START TIME: ")?.is_empty(), "empty START TIME");
    field("LABEL: ")?;
    ensure!(
        field("START TIMELINE: ")? == wal.start.timeline.to_string(),
        "START TIMELINE disagrees with WAL range"
    );
    let Some(parent) = lines.next() else {
        return Ok(None);
    };
    let parent = lsn(parent
        .strip_prefix("INCREMENTAL FROM LSN: ")
        .context("expected INCREMENTAL FROM LSN")?)?;
    ensure!(
        lines.next() == Some(format!("INCREMENTAL FROM TLI: {}", wal.start.timeline).as_str()),
        "missing or mismatched INCREMENTAL FROM TLI"
    );
    ensure!(
        lines.next().is_none(),
        "unexpected extra backup_label fields"
    );
    Ok(Some(Position {
        timeline: wal.start.timeline,
        lsn: parent,
    }))
}
