//! Manifest v2 as emitted by backend/backup/backup_manifest.c.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use anyhow::{bail, ensure, Context, Result};
use serde::Deserialize;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};

use super::postgres::{Cluster, WalRange};
use super::{crc32c::crc32c, CONTROL, LABEL, MANIFEST, VERSION};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest<F> {
    #[serde(rename = "PostgreSQL-Backup-Manifest-Version")]
    version: u32,
    #[serde(rename = "System-Identifier")]
    system_id: u64,
    #[serde(rename = "Files")]
    files: F,
    #[serde(rename = "WAL-Ranges")]
    ranges: [Range; 1],
    #[serde(rename = "Manifest-Checksum")]
    checksum: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Range {
    #[serde(rename = "Timeline")]
    timeline: u32,
    #[serde(rename = "Start-LSN")]
    start: String,
    #[serde(rename = "End-LSN")]
    end: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    #[serde(rename = "Path")]
    path: Option<String>,
    #[serde(rename = "Encoded-Path")]
    encoded: Option<String>,
    #[serde(rename = "Size")]
    size: u64,
    #[serde(rename = "Last-Modified")]
    _modified: String,
    #[serde(rename = "Checksum-Algorithm")]
    algorithm: Option<String>,
    #[serde(rename = "Checksum")]
    checksum: Option<String>,
}

fn path(path: Option<String>, encoded: Option<String>) -> Result<String> {
    let name = match (path, encoded) {
        (Some(name), None) => name,
        (None, Some(hex)) => {
            ensure!(
                hex.len() % 2 == 0 && hex.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid Encoded-Path"
            );
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
                .collect::<Result<Vec<_>, _>>()?;
            String::from_utf8(bytes).context("non-UTF-8 Encoded-Path")?
        }
        _ => bail!("expected exactly one of Path and Encoded-Path"),
    };
    ensure!(
        !name.contains('\0')
            && name != MANIFEST
            && name.split('/').all(|s| !matches!(s, "" | "." | "..")),
        "invalid manifest path {name:?}"
    );
    Ok(name)
}

fn check_digest(name: &str, algorithm: &str, checksum: &str, data: Option<&[u8]>) -> Result<()> {
    let digits = match algorithm {
        "CRC32C" => 8,
        "SHA224" => 56,
        "SHA256" => 64,
        "SHA384" => 96,
        "SHA512" => 128,
        _ => bail!("unknown checksum algorithm {algorithm:?} for {name}"),
    };
    ensure!(
        checksum.len() == digits && checksum.bytes().all(|b| b.is_ascii_hexdigit()),
        "malformed {algorithm} checksum for {name}"
    );
    if let Some(bytes) = data {
        let actual = match algorithm {
            // pg_checksum_final copies the raw pg_crc32c in machine byte order.
            "CRC32C" => format!("{:08x}", crc32c(bytes).swap_bytes()),
            "SHA224" => format!("{:x}", Sha224::digest(bytes)),
            "SHA256" => format!("{:x}", Sha256::digest(bytes)),
            "SHA384" => format!("{:x}", Sha384::digest(bytes)),
            "SHA512" => format!("{:x}", Sha512::digest(bytes)),
            _ => unreachable!(),
        };
        ensure!(
            checksum.eq_ignore_ascii_case(&actual),
            "{algorithm} checksum mismatch for {name}"
        );
    }
    Ok(())
}

fn parse<F: serde::de::DeserializeOwned>(raw: &[u8]) -> Result<Manifest<F>> {
    // The only bytes not covered by the digest must be the checksum line.
    let text = std::str::from_utf8(raw)?;
    let (prefix, tail) = text
        .strip_suffix('\n')
        .and_then(|s| s.rsplit_once('\n'))
        .context("missing Manifest-Checksum line")?;
    let hash = Sha256::digest(&raw[..=prefix.len()]);
    ensure!(
        tail == format!("\"Manifest-Checksum\": \"{hash:x}\"}}"),
        "manifest SHA256 checksum mismatch"
    );
    let manifest: Manifest<F> = serde_json::from_str(text)?;
    ensure!(
        manifest.version == 2,
        "expected manifest v2, got {}",
        manifest.version
    );
    ensure!(
        manifest.checksum == format!("{hash:x}"),
        "invalid Manifest-Checksum"
    );
    Ok(manifest)
}

// Do not allocate a file inventory for every unrelated backup under the root.
pub(super) fn key(raw: &[u8]) -> Result<(u64, super::postgres::Position)> {
    let manifest = parse::<serde::de::IgnoredAny>(raw)?;
    let [range] = manifest.ranges;
    Ok((
        manifest.system_id,
        super::postgres::Position::new(range.timeline, &range.start)?,
    ))
}

pub(super) fn validate(
    raw: &[u8],
    (files, links): (&HashMap<PathBuf, u64>, &super::Links),
    cluster: Cluster,
    version: &[u8],
    control: &[u8],
    label: &[u8],
    history: Option<&(String, Vec<u8>)>,
) -> Result<WalRange> {
    let manifest = parse::<Vec<Entry>>(raw)?;
    ensure!(
        manifest.system_id == cluster.system_id,
        "System-Identifier {} does not match pg_control {}",
        manifest.system_id,
        cluster.system_id
    );
    let [range] = manifest.ranges;
    let wal = WalRange::new(cluster, range.timeline, &range.start, &range.end)?;

    // --manifest-checksums=NONE omits both fields throughout the manifest.
    // Do not accept a missing metadata digest in a checksummed backup.
    let no_checksums = manifest
        .files
        .iter()
        .all(|entry| entry.algorithm.is_none() && entry.checksum.is_none());
    let mut seen = HashSet::with_capacity(manifest.files.len());
    for entry in manifest.files {
        let name = path(entry.path, entry.encoded)?;
        let rel = Path::new(&name);
        let actual = links
            .file_size(files, rel)
            .with_context(|| format!("missing manifest file {name}"))?;
        ensure!(
            entry.size == actual || super::RECOVERY.contains(&name.as_str()),
            "size mismatch for {name}: {actual}, manifest {}",
            entry.size
        );
        let data = match name.as_str() {
            VERSION => Some(version),
            CONTROL => Some(control),
            LABEL => Some(label),
            _ => history
                .filter(|(path, _)| *path == name)
                .map(|(_, data)| data.as_slice()),
        };
        match (entry.algorithm, entry.checksum) {
            (Some(algorithm), Some(checksum)) => check_digest(&name, &algorithm, &checksum, data)?,
            (None, None) if data.is_none() || no_checksums => (),
            _ => bail!("missing manifest checksum or algorithm for {name}"),
        }
        ensure!(
            seen.insert(PathBuf::from(rel)),
            "duplicate manifest path {name}"
        );
    }
    for rel in files.keys() {
        // Streamed WAL arrives separately. A fetch backup can nevertheless
        // list e.g. archive_status files, which are checked above as usual.
        ensure!(
            rel == Path::new(MANIFEST)
                || rel.starts_with("pg_wal")
                || super::RECOVERY.iter().any(|name| rel == Path::new(name))
                || seen.contains(rel),
            "file not listed in backup_manifest: {rel:?}"
        );
    }
    Ok(wal)
}
