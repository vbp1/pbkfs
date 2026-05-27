//! PID record handling for Phase 8 daemonization (`<MNT_PATH>/.pbkfs/worker.pid`).

use std::{
    fs,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PidRecord {
    pub pid: i32,
    pub diff_dir: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time_ticks: Option<u64>,
}

pub const DEFAULT_PID_FILE_REL: &str = ".pbkfs/worker.pid";
pub const DEFAULT_STAT_FILE_REL: &str = ".pbkfs/stat";

pub fn pid_alive(pid: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    Path::new("/proc").join(pid.to_string()).exists()
}

pub fn pid_matches_record(record: &PidRecord) -> bool {
    if !pid_alive(record.pid) {
        return false;
    }

    match record.start_time_ticks {
        Some(expected) => proc_start_time_ticks(record.pid) == Some(expected),
        None => false,
    }
}

pub fn read_pid_record(path: &Path) -> Result<PidRecord> {
    let bytes = fs::read(path)?;
    let record: PidRecord = serde_json::from_slice(&bytes)?;
    Ok(record)
}

pub fn write_pid_record(path: &Path, record: &PidRecord) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let bytes = serde_json::to_vec_pretty(record)?;
    fs::write(path, bytes)?;
    Ok(())
}

pub fn prepare_pid_record(path: &Path, diff_dir: &Path, pid: i32) -> Result<()> {
    if path.exists() {
        let existing = read_pid_record(path)?;
        if pid_matches_record(&existing)
            || (existing.start_time_ticks.is_none() && pid_alive(existing.pid))
        {
            return Err(Error::Cli(format!(
                "refusing to mount: existing PID file is owned by alive pid {}",
                existing.pid
            ))
            .into());
        }
    }

    write_pid_record(
        path,
        &PidRecord {
            pid,
            diff_dir: diff_dir.to_path_buf(),
            start_time_ticks: proc_start_time_ticks(pid),
        },
    )
}

fn proc_start_time_ticks(pid: i32) -> Option<u64> {
    let stat = fs::read_to_string(Path::new("/proc").join(pid.to_string()).join("stat")).ok()?;
    let after_comm = stat.rsplit_once(") ")?.1;
    let fields: Vec<&str> = after_comm.split_whitespace().collect();
    fields.get(19)?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pid_record_requires_matching_process_start_time() {
        let pid = std::process::id() as i32;
        let start_time_ticks = proc_start_time_ticks(pid).expect("current process stat");
        let record = PidRecord {
            pid,
            diff_dir: PathBuf::from("/tmp/pbkfs-test"),
            start_time_ticks: Some(start_time_ticks),
        };

        assert!(pid_matches_record(&record));

        let stale = PidRecord {
            start_time_ticks: Some(start_time_ticks + 1),
            ..record
        };
        assert!(!pid_matches_record(&stale));
    }

    #[test]
    fn legacy_pid_record_is_not_safe_to_signal() {
        let record = PidRecord {
            pid: std::process::id() as i32,
            diff_dir: PathBuf::from("/tmp/pbkfs-test"),
            start_time_ticks: None,
        };

        assert!(!pid_matches_record(&record));
    }
}
