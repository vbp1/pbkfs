//! Opt-in real Enterprise chain. Never inherit ambient object-store or database settings.
use anyhow::{ensure, Context, Result};
use std::{env, process::Command};

#[test]
fn real_enterprise_s3() -> Result<()> {
    let Some(gate) = env::var_os("PBKFS_E2E_ENTERPRISE") else {
        eprintln!("skipped: set PBKFS_E2E_ENTERPRISE=1 to run the real Enterprise suite");
        return Ok(());
    };
    ensure!(gate == "1", "expected PBKFS_E2E_ENTERPRISE=1");
    ensure!(cfg!(target_os = "linux"), "requires Linux and FUSE");
    ensure!(cfg!(feature = "s3"), "requires --features s3");
    let mut cmd = Command::new("bash");
    cmd.env_clear()
        .env("PBKFS_BIN", env!("CARGO_BIN_EXE_pbkfs"))
        .env("PBKFS_E2E_ENTERPRISE", gate)
        .arg("tests/integration/enterprise_s3/run.sh");
    for key in [
        "PATH",
        "TMPDIR",
        "POSTGRES_BIN_DIR",
        "PG_PROBACKUP_BIN",
        "PBKFS_MINIO_BIN",
        "PBKFS_MC_BIN",
        "PBKFS_ENTERPRISE_PROFILE",
    ] {
        if let Some(value) = env::var_os(key) {
            cmd.env(key, value);
        }
    }
    let status = cmd.status().context("launching Enterprise S3 suite")?;
    ensure!(status.success(), "Enterprise S3 suite: {status}");
    Ok(())
}
