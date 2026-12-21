//! One process owns the FUSE workers and the PostgreSQL descendants it reaps.
#[cfg(target_os = "linux")]
mod native_pg;

#[test]
fn real_pg_basebackup() -> anyhow::Result<()> {
    #[cfg(target_os = "linux")]
    return native_pg::suite("PBKFS_E2E_PG_BASEBACKUP", false);
    #[cfg(not(target_os = "linux"))]
    anyhow::ensure!(
        std::env::var_os("PBKFS_E2E_PG_BASEBACKUP").is_none(),
        "requires Linux"
    );
    #[cfg(not(target_os = "linux"))]
    Ok(())
}
