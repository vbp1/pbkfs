//! On-disk offsets for PostgreSQL 17–19, x86-64, variable data and WAL block sizes.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};

use super::{crc32c::crc32c, Input};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Geometry {
    pub page: u64,
    pub segment_blocks: u32,
    wal_page: u32,
    wal_segment: u64,
}

impl Geometry {
    fn parse(data: &[u8], align: usize, wal: usize) -> Result<Self> {
        let block = word(data, align + 12);
        let segment_blocks = word(data, align + 16);
        let wal_page = word(data, wal);
        let wal_segment = word(data, wal + 4);
        ensure!(
            block.is_power_of_two() && (1024..=32768).contains(&block),
            "invalid blcksz {block}"
        );
        // Bound per-relation map allocations, including developer builds
        // configured with --with-segsize-blocks.
        ensure!(
            (1..=16_777_216).contains(&segment_blocks),
            "unsupported relseg_size {segment_blocks}"
        );
        ensure!(
            wal_page.is_power_of_two() && (1024..=65536).contains(&wal_page),
            "invalid xlog_blcksz {wal_page}"
        );
        ensure!(
            wal_segment.is_power_of_two() && (1 << 20..=1 << 30).contains(&wal_segment),
            "invalid xlog_seg_size {wal_segment}"
        );
        // On x86-64 TOAST fits four tuples per page; LOBLKSIZE is BLCKSZ / 4.
        ensure!(
            word(data, wal + 16) == block / 4 - 52,
            "toast_max_chunk_size disagrees with blcksz {block}"
        );
        ensure!(
            word(data, wal + 20) == block / 4,
            "loblksize disagrees with blcksz {block}"
        );
        Ok(Self {
            page: block.into(),
            segment_blocks,
            wal_page,
            wal_segment: wal_segment.into(),
        })
    }
}

// Callers read/check the complete fixed-size structure first.
fn word(data: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(data[offset..offset + 4].try_into().unwrap())
}

fn long(data: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(data[offset..offset + 8].try_into().unwrap())
}

// catalog/pg_control.h, catalog/catversion.h and access/xlog_internal.h.
// The control file has no field offsets on disk. Select the layout from
// PG_VERSION, never by trying several CRC positions until one matches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Layout {
    control: u32,
    catalog: u32,
    crc: usize,
    align: usize,
    wal_magic: u16,
    wal_flags: u16,
}

impl Layout {
    fn for_version(version: &[u8]) -> Result<Self> {
        Ok(match version {
            b"17\n" => Self {
                control: 1700,
                catalog: 202406281,
                crc: 288,
                align: 204,
                wal_magic: 0xd116,
                wal_flags: 0xf,
            },
            b"18\n" => Self {
                control: 1800,
                catalog: 202506291,
                crc: 292,
                align: 204,
                wal_magic: 0xd118,
                wal_flags: 0xf,
            },
            b"19\n" => Self {
                control: 1905,
                catalog: 202610061,
                crc: 308,
                align: 212,
                wal_magic: 0xd122,
                wal_flags: 0x7,
            },
            _ => anyhow::bail!("expected PG_VERSION 17, 18 or 19, got {version:?}"),
        })
    }

    fn valid_page_header(self, page: &[u8]) -> bool {
        let magic = u16::from_le_bytes([page[0], page[1]]);
        let flags = u16::from_le_bytes([page[2], page[3]]);
        magic == self.wal_magic && flags & !self.wal_flags == 0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct Cluster {
    layout: Layout,
    pub geometry: Geometry,
    pub system_id: u64,
    pub timeline: u32,
    checksum_version: u32,
}

impl Cluster {
    pub fn compatible(self, other: Self) -> bool {
        // The timeline is checked against the label, manifest and history.
        Self {
            timeline: other.timeline,
            ..self
        } == other
    }

    pub fn parse(version: &[u8], data: &[u8]) -> Result<Self> {
        // catalog/pg_control.h: ControlFileData, through offsetof(crc).
        ensure!(
            data.len() == 8192,
            "pg_control length {}, expected 8192",
            data.len()
        );
        let layout = Layout::for_version(version)?;
        let crc = crc32c(&data[..layout.crc]);
        ensure!(
            word(data, layout.crc) == crc,
            "pg_control CRC32C mismatch for PG_VERSION {version:?}, computed {crc:08x}"
        );
        let align = layout.align;
        let pg19 = version == b"19\n";
        // PG19 adds slru_pages_per_segment before xlog_blcksz and a
        // separate initial checksum state before the active version.
        let wal = align + if pg19 { 24 } else { 20 };
        for (offset, field, expected) in [
            (8, "pg_control_version", layout.control),
            (12, "catalog_version_no", layout.catalog),
            (align, "maxAlign", 8),
            (wal + 8, "nameDataLen", 64),
            (wal + 12, "indexMaxKeys", 32),
        ] {
            let actual = word(data, offset);
            ensure!(
                actual == expected,
                "unsupported {field} {actual}, expected {expected}"
            );
        }
        ensure!(
            long(data, align + 4) == 1234567.0f64.to_bits() && data[wal + 24] == 1,
            "expected x86-64 floatFormat and float8ByVal"
        );
        let system_id = long(data, 0);
        let timeline = word(data, 48); // checkPointCopy.ThisTimeLineID
        let checksum_version = if pg19 {
            let slru = word(data, align + 20);
            ensure!(
                slru == 32,
                "unsupported slru_pages_per_segment {slru}, expected 32"
            );
            let initial = word(data, wal + 28);
            ensure!(
                initial <= 1,
                "unsupported data_checksum_version_init {initial}"
            );
            word(data, wal + 32)
        } else {
            word(data, wal + 28)
        };
        ensure!(
            system_id != 0 && timeline != 0,
            "invalid system identifier {system_id} or timeline {timeline}"
        );
        ensure!(
            checksum_version <= 1,
            "unsupported data_checksum_version {checksum_version}"
        );
        Ok(Self {
            layout,
            geometry: Geometry::parse(data, align, wal)?,
            system_id,
            timeline,
            checksum_version,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Hash)]
pub(super) struct Position {
    timeline: u32,
    lsn: u64,
}

impl Position {
    pub fn new(timeline: u32, start: &str) -> Result<Self> {
        ensure!(timeline != 0, "invalid zero timeline");
        Ok(Self {
            timeline,
            lsn: lsn(start)?,
        })
    }
}

impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "timeline {}, LSN {:X}/{:X}",
            self.timeline,
            self.lsn >> 32,
            self.lsn as u32
        )
    }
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
    segment: u64,
    end: u64,
}

// History is ordered oldest first. IDs may skip numbers: two promotions of
// the same server can create sibling timelines. Never infer TLI - 1.
pub(super) struct History {
    raw: Vec<u8>,
    switches: Vec<(Position, usize)>,
}

impl History {
    pub fn parse(raw: Vec<u8>, current: u32) -> Result<Self> {
        ensure!(!raw.contains(&0), "NUL in timeline history");
        let mut switches = Vec::new();
        let mut previous = Position {
            timeline: 0,
            lsn: 0,
        };
        let mut offset = 0;
        for line in raw.split_inclusive(|&b| b == b'\n') {
            let line_start = offset;
            offset += line.len();
            let mut fields = line
                .split(u8::is_ascii_whitespace)
                .filter(|s| !s.is_empty());
            let Some(id) = fields.next() else { continue };
            if id.starts_with(b"#") {
                continue;
            }
            // The reason after the LSN can be in the server's encoding.
            ensure!(
                id.iter().all(u8::is_ascii_digit),
                "invalid history timeline"
            );
            let timeline = std::str::from_utf8(id)?.parse::<u32>()?;
            let point = fields.next().context("missing history switchpoint")?;
            let lsn = lsn(std::str::from_utf8(point)?)?;
            ensure!(previous.timeline < timeline && timeline < current,
                "invalid history order: {previous:?}, timeline {timeline} at {lsn}, current {current}");
            previous = Position { timeline, lsn };
            switches.push((previous, line_start));
        }
        ensure!(!switches.is_empty(), "empty timeline history");
        Ok(Self { raw, switches })
    }

    pub fn bytes(&self) -> &[u8] {
        &self.raw
    }

    pub fn matches(&self, timeline: u32, prior: &Self) -> bool {
        // writeTimeLineHistory copies the entire parent file, adds one
        // newline and then writes the parent's switch record. Compare even
        // non-UTF-8 reasons: an equal TLI and LSN do not imply equal history.
        let n = self
            .switches
            .partition_point(|(p, _)| p.timeline < timeline);
        match self.switches.get(n) {
            Some((point, offset)) => {
                point.timeline == timeline
                    && self.raw[..*offset].strip_suffix(b"\n") == Some(prior.bytes())
            }
            None => self.raw == prior.raw,
        }
    }

    pub fn check(&self, range: WalRange, current: u32) -> Result<()> {
        let id = range.start.timeline;
        let n = self.switches.partition_point(|(p, _)| p.timeline < id);
        if id != current {
            let switch = self
                .switches
                .get(n)
                .map(|(point, _)| point)
                .filter(|p| p.timeline == id)
                .with_context(|| format!("timeline {id} is not an ancestor of {current}"))?;
            // PITR can create a newer timeline at an older LSN. The parent
            // contributes only WAL retained by *all* subsequent forks.
            let limit = self.switches[n + 1..]
                .iter()
                .fold(switch.lsn, |end, (later, _)| end.min(later.lsn));
            ensure!(
                range.end <= limit,
                "WAL range {range:?} exceeds switchpoint {limit} of timeline {id}"
            );
        }
        ensure!(
            n == 0 || self.switches[n - 1].0.lsn <= range.start.lsn,
            "WAL range {range:?} starts before timeline {id}"
        );
        Ok(())
    }
}

impl WalRange {
    pub fn follows(self, previous: Self) -> bool {
        self.start.timeline >= previous.start.timeline && self.start.lsn >= previous.end
    }

    pub fn new(cluster: Cluster, timeline: u32, start: &str, end: &str) -> Result<Self> {
        ensure!(
            timeline == cluster.timeline,
            "WAL timeline {timeline}, expected {}",
            cluster.timeline
        );
        let start = Position::new(timeline, start)?;
        let end = lsn(end)?;
        ensure!(start.lsn < end, "invalid WAL range {start:?} to {end}");
        Ok(Self {
            start,
            end,
            segment: cluster.geometry.wal_segment,
        })
    }

    fn filename(&self, seg: u64) -> String {
        // access/xlog_internal.h: XLogFileName uses a 4 GiB log id.
        let per_log = (1u64 << 32) / self.segment;
        format!(
            "{:08X}{:08X}{:08X}",
            self.start.timeline,
            seg / per_log,
            seg % per_log
        )
    }

    pub fn check_segments<'a>(
        &self,
        files: &HashMap<PathBuf, u64>,
        cluster: Cluster,
        open: impl Fn(&Path) -> std::io::Result<Input<'a>>,
    ) -> Result<()> {
        for seg in self.start.lsn / self.segment..=(self.end - 1) / self.segment {
            let path = Path::new("pg_wal").join(self.filename(seg));
            let size = files
                .get(&path)
                .with_context(|| format!("missing required WAL {path:?}"))?;
            ensure!(
                *size == self.segment,
                "invalid WAL size {size} for {path:?}, expected {}",
                self.segment
            );
            // XLogLongPageHeaderData identifies a segment without scanning its records.
            let mut h = [0; 40];
            let file = open(&path)?;
            file.read_exact_at(&mut h, 0)
                .with_context(|| format!("read WAL header {path:?}"))?;
            let info = u16::from_le_bytes([h[2], h[3]]);
            ensure!(
                cluster.layout.valid_page_header(&h)
                    && info & 0x0002 != 0 // XLP_LONG_HEADER
                    && (1..=cluster.timeline).contains(&word(&h, 4))
                    && long(&h, 8) == seg * self.segment
                    && long(&h, 24) == cluster.system_id
                    && word(&h, 32) as u64 == self.segment
                    && word(&h, 36) == cluster.geometry.wal_page,
                "invalid PostgreSQL WAL header {path:?}"
            );
            // A promotion copies the old segment prefix. A standby backup does
            // not force a switch. Only bytes before the required range may
            // belong to that older timeline (xlog.c, XLogFileCopy).
            if word(&h, 4) != cluster.timeline {
                let block = u64::from(cluster.geometry.wal_page);
                let page = self.start.lsn / block * block;
                // The switch can also fall inside a page. Its original header
                // survives, but must precede the first required record.
                let first_segment = seg * self.segment;
                ensure!(
                    page >= first_segment && self.start.lsn > first_segment + 40,
                    "unexpected timeline in WAL header {path:?}"
                );
                let mut first = [0; 24];
                file.read_exact_at(&mut first, page % self.segment)?;
                ensure!(
                    cluster.layout.valid_page_header(&first)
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
                == Some(wal.filename(wal.start.lsn / wal.segment).as_str()),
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
    let tli = lines
        .next()
        .and_then(|s| s.strip_prefix("INCREMENTAL FROM TLI: "))
        .context("missing INCREMENTAL FROM TLI")?;
    let timeline = tli.parse::<u32>()?;
    ensure!(
        timeline != 0 && timeline.to_string() == tli,
        "invalid INCREMENTAL FROM TLI {tli:?}"
    );
    ensure!(
        lines.next().is_none(),
        "unexpected extra backup_label fields"
    );
    Ok(Some(Position {
        timeline,
        lsn: parent,
    }))
}
