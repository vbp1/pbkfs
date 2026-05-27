//! Gated end-to-end test for a real pg_probackup catalog and real PostgreSQL.
//!
//! Enable with `PBKFS_E2E_REAL_PG=1`. By default it uses the local
//! `postgres/pbk_store` catalog that is intentionally not tracked by git.

use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::{Command, Output},
    thread,
    time::{Duration, Instant},
};

use tempfile::tempdir;

const QUERIES: &[(&str, &str)] = &[
    ("account_count", "select count(*) from pgbench_accounts"),
    ("balance_sum", "select sum(abalance) from pgbench_accounts"),
    (
        "positive_account_count",
        "select count(*) from pgbench_accounts where abalance > 0",
    ),
    (
        "positive_balance_sum",
        "select sum(abalance) from pgbench_accounts where abalance > 0",
    ),
];

#[test]
fn real_pg_probackup_mount_matches_real_restore() -> anyhow::Result<()> {
    if env::var("PBKFS_E2E_REAL_PG").ok().as_deref() != Some("1") {
        eprintln!("skipping real PostgreSQL e2e: set PBKFS_E2E_REAL_PG=1 to enable");
        return Ok(());
    }

    let config = E2eConfig::from_env()?;
    config.preflight()?;
    for scenario in &config.scenarios {
        run_real_pg_scenario(&config, scenario)?;
    }

    Ok(())
}

fn run_real_pg_scenario(config: &E2eConfig, scenario: &Scenario) -> anyhow::Result<()> {
    let work = tempdir()?;
    let mount_dir = work.path().join("mnt");
    let diff_dir = work.path().join("diff");
    let restore_dir = work.path().join("restore");
    let socket_dir = work.path().join("sockets");
    let logs_dir = work.path().join("logs");
    fs::create_dir_all(&mount_dir)?;
    fs::create_dir_all(&diff_dir)?;
    fs::create_dir_all(&socket_dir)?;
    fs::create_dir_all(&logs_dir)?;

    let mut cleanup = Cleanup::new(config.pg_ctl.clone(), mount_dir.clone(), diff_dir.clone());

    run(Command::new(pbkfs_bin())
        .arg("cleanup")
        .arg("--diff-dir")
        .arg(&diff_dir)
        .arg("--force"))?;

    run(Command::new(pbkfs_bin())
        .arg("mount")
        .arg("--pbk-store")
        .arg(&config.store)
        .arg("--mnt-path")
        .arg(&mount_dir)
        .arg("--diff-dir")
        .arg(&diff_dir)
        .arg("--instance")
        .arg(&scenario.instance)
        .arg("--backup-id")
        .arg(&scenario.backup_id)
        .arg("--no-wal")
        .arg("--wait")
        .arg("--timeout")
        .arg(config.mount_timeout_secs.to_string())
        .arg("--log-file")
        .arg(logs_dir.join("pbkfs.log")))?;
    wait_for_mountpoint(&mount_dir, Duration::from_secs(config.mount_timeout_secs))?;

    fs::set_permissions(&mount_dir, permissions_700()?)?;
    let mount_port = config.port;
    start_postgres(
        &config.pg_ctl,
        &mount_dir,
        &socket_dir,
        mount_port,
        &logs_dir.join("postgres-mount.log"),
    )?;
    cleanup.pgdata.push(mount_dir.clone());

    let mounted_values = query_values(config, &socket_dir, mount_port)?;

    run(Command::new(&config.pg_probackup)
        .arg("restore")
        .arg("-B")
        .arg(&config.store)
        .arg("--instance")
        .arg(&scenario.instance)
        .arg("-i")
        .arg(&scenario.backup_id)
        .arg("-D")
        .arg(&restore_dir)
        .arg("--no-sync"))?;

    fs::set_permissions(&restore_dir, permissions_700()?)?;
    let restore_port = config.port + 1;
    start_postgres(
        &config.pg_ctl,
        &restore_dir,
        &socket_dir,
        restore_port,
        &logs_dir.join("postgres-restore.log"),
    )?;
    cleanup.pgdata.push(restore_dir.clone());

    let restored_values = query_values(config, &socket_dir, restore_port)?;
    assert_eq!(
        mounted_values, restored_values,
        "mount and restore SELECT results differ for {}/{}",
        scenario.instance, scenario.backup_id
    );

    cleanup.stop_all();
    run(Command::new(pbkfs_bin())
        .arg("unmount")
        .arg("--mnt-path")
        .arg(&mount_dir)
        .arg("--diff-dir")
        .arg(&diff_dir))?;
    wait_for_unmount(&mount_dir, Duration::from_secs(10))?;
    cleanup.unmounted = true;

    Ok(())
}

#[derive(Debug)]
struct E2eConfig {
    store: PathBuf,
    scenarios: Vec<Scenario>,
    pg_ctl: PathBuf,
    psql: PathBuf,
    pg_probackup: PathBuf,
    dbname: String,
    pguser: Option<String>,
    port: u16,
    mount_timeout_secs: u64,
}

#[derive(Debug, Clone)]
struct Scenario {
    instance: String,
    backup_id: String,
}

impl E2eConfig {
    fn from_env() -> anyhow::Result<Self> {
        let store = env::var_os("PBKFS_E2E_STORE")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("postgres/pbk_store")
            });
        let store = store.canonicalize().map_err(|err| {
            anyhow::anyhow!(
                "failed to resolve PBKFS_E2E_STORE {}: {err}",
                store.display()
            )
        })?;
        let scenarios = scenarios_from_env(&store)?;

        Ok(Self {
            store,
            scenarios,
            pg_ctl: resolve_bin("pg_ctl", "PG_CTL_BIN")?,
            psql: resolve_bin("psql", "PSQL_BIN")?,
            pg_probackup: resolve_bin("pg_probackup", "PG_PROBACKUP_BIN")?,
            dbname: env::var("PBKFS_E2E_DBNAME").unwrap_or_else(|_| "pgbench".into()),
            pguser: env::var("PBKFS_E2E_PGUSER").ok(),
            port: env::var("PBKFS_E2E_PORT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(55432),
            mount_timeout_secs: env::var("PBKFS_E2E_MOUNT_TIMEOUT_SECS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(30),
        })
    }

    fn preflight(&self) -> anyhow::Result<()> {
        if !self.store.is_dir() {
            anyhow::bail!("PBKFS_E2E_STORE does not exist: {}", self.store.display());
        }
        if self.scenarios.is_empty() {
            anyhow::bail!("no real PostgreSQL e2e scenarios configured");
        }
        for scenario in &self.scenarios {
            let backup_dir = self
                .store
                .join("backups")
                .join(&scenario.instance)
                .join(&scenario.backup_id);
            if !backup_dir.is_dir() {
                anyhow::bail!("backup directory does not exist: {}", backup_dir.display());
            }
        }
        if !Path::new("/dev/fuse").exists() {
            anyhow::bail!("/dev/fuse is not available; real pbkfs mount cannot run");
        }

        for scenario in &self.scenarios {
            run(Command::new(&self.pg_probackup)
                .arg("show")
                .arg("-B")
                .arg(&self.store)
                .arg("--instance")
                .arg(&scenario.instance)
                .arg("--format=json"))?;
        }
        Ok(())
    }
}

struct Cleanup {
    pg_ctl: PathBuf,
    pgdata: Vec<PathBuf>,
    mount_dir: PathBuf,
    diff_dir: PathBuf,
    unmounted: bool,
}

impl Cleanup {
    fn new(pg_ctl: PathBuf, mount_dir: PathBuf, diff_dir: PathBuf) -> Self {
        Self {
            pg_ctl,
            pgdata: Vec::new(),
            mount_dir,
            diff_dir,
            unmounted: false,
        }
    }

    fn stop_all(&mut self) {
        for data_dir in self.pgdata.drain(..).rev() {
            let _ = Command::new(&self.pg_ctl)
                .arg("-D")
                .arg(data_dir)
                .arg("stop")
                .arg("-m")
                .arg("fast")
                .arg("-w")
                .output();
        }
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        self.stop_all();
        if !self.unmounted {
            let _ = Command::new(pbkfs_bin())
                .arg("unmount")
                .arg("--mnt-path")
                .arg(&self.mount_dir)
                .arg("--diff-dir")
                .arg(&self.diff_dir)
                .output();
            let _ = Command::new("fusermount")
                .arg("-uz")
                .arg(&self.mount_dir)
                .output();
            let _ = Command::new("fusermount3")
                .arg("-uz")
                .arg(&self.mount_dir)
                .output();
        }
    }
}

fn pbkfs_bin() -> &'static str {
    env!("CARGO_BIN_EXE_pbkfs")
}

fn scenarios_from_env(store: &Path) -> anyhow::Result<Vec<Scenario>> {
    match (
        env::var("PBKFS_E2E_INSTANCE").ok(),
        env::var("PBKFS_E2E_BACKUP_ID").ok(),
    ) {
        (Some(instance), Some(backup_id)) => Ok(vec![Scenario {
            instance,
            backup_id,
        }]),
        (None, None) => Ok(default_scenarios(store)),
        _ => anyhow::bail!("PBKFS_E2E_INSTANCE and PBKFS_E2E_BACKUP_ID must be set together"),
    }
}

fn default_scenarios(store: &Path) -> Vec<Scenario> {
    let candidates = [("main", "T68JRR"), ("main-checksums", "T6ZTYL")];
    let mut scenarios = Vec::new();
    for (instance, backup_id) in candidates {
        if store
            .join("backups")
            .join(instance)
            .join(backup_id)
            .is_dir()
        {
            scenarios.push(Scenario {
                instance: instance.into(),
                backup_id: backup_id.into(),
            });
        }
    }
    if scenarios.is_empty() {
        scenarios.push(Scenario {
            instance: "main".into(),
            backup_id: "FULL1".into(),
        });
    }
    scenarios
}

fn resolve_bin(name: &str, env_key: &str) -> anyhow::Result<PathBuf> {
    if let Some(value) = env::var_os(env_key) {
        let path = PathBuf::from(value);
        if path.exists() {
            return Ok(path);
        }
        anyhow::bail!("{env_key} points to a missing binary: {}", path.display());
    }

    if let Some(dir) = env::var_os("POSTGRES_BIN_DIR") {
        let path = PathBuf::from(dir).join(name);
        if path.exists() {
            return Ok(path);
        }
    }

    which(name).ok_or_else(|| anyhow::anyhow!("{name} not found in PATH"))
}

fn which(name: &str) -> Option<PathBuf> {
    if name.contains('/') {
        let path = PathBuf::from(name);
        return path.exists().then_some(path);
    }
    env::var_os("PATH").and_then(|paths| {
        env::split_paths(&paths)
            .map(|dir| dir.join(name))
            .find(|path| path.exists())
    })
}

fn start_postgres(
    pg_ctl: &Path,
    data_dir: &Path,
    socket_dir: &Path,
    port: u16,
    log_file: &Path,
) -> anyhow::Result<()> {
    let options = format!(
        "-p {port} -k {} -c listen_addresses=''",
        socket_dir.display()
    );
    run(Command::new(pg_ctl)
        .arg("-D")
        .arg(data_dir)
        .arg("-w")
        .arg("-t")
        .arg("30")
        .arg("-l")
        .arg(log_file)
        .arg("-o")
        .arg(options)
        .arg("start"))
    .map(|_| ())
}

fn query_values(
    config: &E2eConfig,
    socket_dir: &Path,
    port: u16,
) -> anyhow::Result<Vec<(String, String)>> {
    let mut values = Vec::new();
    for (name, query) in QUERIES {
        let mut cmd = Command::new(&config.psql);
        cmd.arg("-h")
            .arg(socket_dir)
            .arg("-p")
            .arg(port.to_string())
            .arg("-d")
            .arg(&config.dbname)
            .arg("-t")
            .arg("-A")
            .arg("-q")
            .arg("-c")
            .arg(query);
        if let Some(user) = &config.pguser {
            cmd.arg("-U").arg(user);
        }
        let output = run(&mut cmd)?;
        let value = String::from_utf8(output.stdout)?.trim().to_string();
        values.push((name.to_string(), value));
    }
    Ok(values)
}

fn wait_for_mountpoint(path: &Path, timeout: Duration) -> anyhow::Result<()> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if is_mountpoint(path) {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(100));
    }
    anyhow::bail!("mountpoint did not become ready: {}", path.display())
}

fn wait_for_unmount(path: &Path, timeout: Duration) -> anyhow::Result<()> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if !is_mountpoint(path) {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(100));
    }
    anyhow::bail!("mountpoint is still mounted: {}", path.display())
}

fn is_mountpoint(path: &Path) -> bool {
    Command::new("mountpoint")
        .arg("-q")
        .arg(path)
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn run(command: &mut Command) -> anyhow::Result<Output> {
    let output = command.output()?;
    if output.status.success() {
        return Ok(output);
    }
    anyhow::bail!(
        "command failed: {:?}\nstatus: {}\nstdout:\n{}\nstderr:\n{}",
        command,
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[cfg(unix)]
fn permissions_700() -> io::Result<fs::Permissions> {
    use std::os::unix::fs::PermissionsExt;
    Ok(fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn permissions_700() -> io::Result<fs::Permissions> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "real PostgreSQL e2e is supported only on Unix",
    ))
}
