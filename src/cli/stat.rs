//! Implementation of `pbkfs stat` subcommand.

use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::{fs::OpenOptionsExt, io::AsRawFd},
    path::PathBuf,
    time::{Duration, Instant},
};

use clap::{Args, ValueEnum};
use serde_json;

use crate::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Default)]
pub enum StatFormat {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, Args, Default)]
pub struct StatArgs {
    /// Path to an existing pbkfs mount target
    #[arg(short = 'D', long = "mnt-path")]
    pub mnt_path: Option<PathBuf>,

    /// Output format for both the on-disk stat file and stdout.
    #[arg(long = "format", value_enum, default_value = "text")]
    pub format: StatFormat,

    /// Dump counters and reset them afterwards (SIGUSR2).
    #[arg(long = "counters-reset", default_value_t = false)]
    pub counters_reset: bool,
}

pub fn execute(args: StatArgs) -> Result<()> {
    crate::logging::init_logging(crate::logging::LoggingConfig {
        format: crate::logging::LogFormat::Human,
        sink: crate::logging::LogSink::Console,
        debug: false,
    })?;

    let mnt_path = args
        .mnt_path
        .ok_or_else(|| Error::Cli("mnt_path is required".into()))?;

    let pid_path = mnt_path.join(crate::cli::pid::DEFAULT_PID_FILE_REL);
    let stat_path = mnt_path.join(crate::cli::pid::DEFAULT_STAT_FILE_REL);

    let record = match crate::cli::pid::read_pid_record(&pid_path) {
        Ok(r) => r,
        Err(err) => {
            if let Some(io) = err.downcast_ref::<std::io::Error>() {
                if io.kind() == std::io::ErrorKind::NotFound {
                    return Err(Error::Cli("no active mount".into()).into());
                }
            }
            return Err(err);
        }
    };

    crate::cli::pid::validate_binding(&record, &mnt_path)?;
    if !crate::cli::pid::pid_matches_record(&record) {
        return Err(Error::Cli("mount process not running (stale PID file)".into()).into());
    }

    // Serialize stat clients through the existing worker-owned file. Opening
    // with O_TRUNC would erase another client's response before locking it.
    let mut snapshot = OpenOptions::new()
        .write(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&stat_path)?;
    let deadline = Instant::now() + Duration::from_secs(2);
    while unsafe { libc::flock(snapshot.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::WouldBlock || Instant::now() >= deadline {
            return Err(err.into());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if !crate::cli::pid::pid_matches_record(&record) {
        return Err(Error::Cli("mount process not running (stale PID file)".into()).into());
    }
    // Invalidate the previous response before signalling. Identical snapshots
    // are valid; neither their contents nor mtime can establish freshness.
    snapshot.set_len(0)?;
    let sig = if args.counters_reset {
        libc::SIGUSR2
    } else {
        libc::SIGUSR1
    };
    if unsafe { libc::kill(record.pid, sig) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            return Err(Error::Cli("mount process not running (stale PID file)".into()).into());
        }
        return Err(Error::Cli(format!("failed to signal mount process: {err}")).into());
    }

    let deadline = Instant::now() + Duration::from_secs(2);
    let value = loop {
        let bytes = fs::read(&stat_path)?;
        if !bytes.is_empty() {
            match serde_json::from_slice::<serde_json::Value>(&bytes) {
                Ok(v) => {
                    anyhow::ensure!(
                        v["pid"].as_i64() == Some(i64::from(record.pid))
                            && v["overlay"].is_object()
                            && v["fuse"].is_object(),
                        "invalid stats from mount process {}",
                        record.pid
                    );
                    break v;
                }
                Err(e) if e.is_eof() && Instant::now() < deadline => {}
                Err(e) => return Err(e.into()),
            }
        }
        if Instant::now() >= deadline {
            return Err(Error::Cli("failed to read fresh stats (timeout)".into()).into());
        }
        std::thread::sleep(Duration::from_millis(10));
    };

    match args.format {
        StatFormat::Json => println!("{}", serde_json::to_string_pretty(&value)?),
        StatFormat::Text => {
            let out = format_text(&value);
            snapshot.set_len(0)?;
            snapshot.write_all(out.as_bytes())?;
            println!("{out}");
        }
    }
    Ok(())
}

fn format_text(value: &serde_json::Value) -> String {
    // Simple deterministic formatter for common object-like stats.
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().cloned().collect();
            keys.sort();
            let mut out = String::new();
            for k in keys {
                let v = &map[&k];
                out.push_str(&format!("{k}={}\n", v));
            }
            out
        }
        other => other.to_string(),
    }
}
