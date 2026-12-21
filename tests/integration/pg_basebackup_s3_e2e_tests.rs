//! Exercise standard and optionally indexed backups against a private loopback MinIO, never an ambient bucket.
#[cfg(all(target_os = "linux", feature = "s3"))]
mod native_pg;

#[test]
fn real_pg_basebackup_s3() -> anyhow::Result<()> {
    #[cfg(all(target_os = "linux", feature = "s3"))]
    return native_pg::suite("PBKFS_E2E_S3", true);
    #[cfg(not(all(target_os = "linux", feature = "s3")))]
    {
        anyhow::ensure!(
            std::env::var_os("PBKFS_E2E_S3").is_none(),
            "requires Linux and --features s3"
        );
        Ok(())
    }
}
