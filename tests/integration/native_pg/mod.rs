//! Shared Linux harness. Each integration binary runs exactly one test, so that
//! adopted daemon workers cannot be confused with another test's children.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, Write},
    os::unix::{
        fs::{symlink, FileExt, MetadataExt, PermissionsExt},
        process::ExitStatusExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::atomic::{AtomicBool, Ordering},
    thread,
    time::{Duration, Instant},
};
use walkdir::WalkDir;
mod archive;
mod minio;
mod mount;
mod plain;
mod tree;

use mount::*;
use tree::*;

fn exercise(lab: &mut Lab, remote: bool) -> Result<()> {
    if !remote {
        plain::run_case(lab, false)?;
        plain::run_case(lab, true)?;
    }
    archive::archives(lab, remote)
}

const MANIFEST: &str = "backup_manifest";
const BINDING: &str = ".pbkfs-binding.json";
const PBKFS: &str = env!("CARGO_BIN_EXE_pbkfs");
static INTERRUPTED: AtomicBool = AtomicBool::new(false);
extern "C" fn interrupt(_: libc::c_int) {
    INTERRUPTED.store(true, Ordering::Relaxed);
}

fn until(seconds: u64, description: &str, mut ready: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    while !ready()? {
        ensure!(
            !INTERRUPTED.load(Ordering::Relaxed),
            "interrupted: {description}"
        );
        ensure!(Instant::now() < deadline, "timeout: {description}");
        thread::sleep(Duration::from_millis(15));
    }
    Ok(())
}
fn wait(child: &mut Child, seconds: u64) -> Result<ExitStatus> {
    until(seconds, &format!("child {}", child.id()), || {
        Ok(child.try_wait()?.is_some())
    })?;
    Ok(child.wait()?)
}
fn alive(child: &mut Child) -> Result<()> {
    if let Some(status) = child.try_wait()? {
        bail!("process {} exited early: {status}", child.id())
    }
    Ok(())
}
fn signal(pid: i32, sig: i32) -> Result<()> {
    ensure!(pid > 0, "invalid child PID");
    // SAFETY: only unreaped children owned by this process are signalled.
    if unsafe { libc::kill(pid, sig) } != 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok(())
}
fn stop(mut child: Child, sig: i32) -> Result<()> {
    alive(&mut child)?;
    signal(child.id() as i32, sig)?;
    let status = wait(&mut child, 90)?;
    ensure!(
        status.success(),
        "child {} exited with {status}",
        child.id()
    );
    Ok(())
}

// Use files, not pipes: COPY can exceed a pipe buffer and a daemon may
// inherit an output descriptor. Never include command environments in errors.
fn output(cmd: &mut Command, expected: Option<&str>) -> Result<Vec<u8>> {
    let mut stdout = tempfile::tempfile()?;
    let mut stderr = tempfile::tempfile()?;
    let name = cmd.get_program().to_string_lossy().into_owned();
    let mut child = cmd
        .stdout(stdout.try_clone()?)
        .stderr(stderr.try_clone()?)
        .spawn()
        .with_context(|| format!("start {name}"))?;
    let status = wait(&mut child, if expected.is_some() { 45 } else { 300 })
        .with_context(|| name.clone())?;
    stderr.rewind()?;
    let mut err = String::new();
    stderr.read_to_string(&mut err)?;
    stdout.rewind()?;
    let mut out = Vec::new();
    stdout.read_to_end(&mut out)?;
    if let Some(reason) = expected {
        ensure!(
            status.code() == Some(1) && err.contains("pbkfs error:") && err.contains(reason),
            "expected rejection {reason:?}, got {status}: {err}"
        );
        eprintln!("Expected: {}", err.trim());
    } else {
        ensure!(
            status.success(),
            "{name} {status}: {err} {}",
            String::from_utf8_lossy(&out)
        );
    }
    Ok(out)
}
fn run(cmd: &mut Command) -> Result<()> {
    output(cmd, None).map(drop)
}
fn text(cmd: &mut Command) -> Result<String> {
    Ok(String::from_utf8(output(cmd, None)?)?.trim_end().to_owned())
}
fn record(p: &Path) -> Result<Value> {
    Ok(serde_json::from_reader(
        File::open(p).with_context(|| format!("open {}", p.display()))?,
    )?)
}
fn option(key: &str, default: u32) -> Result<u32> {
    match env::var(key) {
        Ok(s) => s.parse().with_context(|| format!("invalid {key}={s:?}")),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(e.into()),
    }
}

pub struct Lab {
    root: PathBuf,
    inputs: PathBuf,
    mnt: PathBuf,
    diff: PathBuf,
    bin: Option<PathBuf>,
    major: u32,
    block: u64,
    wal: u32,
    port: u16,
    fuse: String,
    server: Option<minio::Server>,
}
impl Lab {
    fn new(root: PathBuf) -> Result<Self> {
        ensure!(
            root.as_os_str().len() < 85
                && root
                    .as_os_str()
                    .as_encoded_bytes()
                    .iter()
                    .all(|c| c.is_ascii_alphanumeric() || b"/._-".contains(c)),
            "use a short absolute TMPDIR without special characters: {root:?}"
        );
        let block = option("PBKFS_E2E_BLOCK_KIB", 8)?;
        let wal = option("PBKFS_E2E_WAL_MIB", 16)?;
        ensure!(
            block.is_power_of_two() && block <= 32,
            "invalid PBKFS_E2E_BLOCK_KIB={block}"
        );
        ensure!(
            wal.is_power_of_two() && wal <= 1024,
            "invalid PBKFS_E2E_WAL_MIB={wal}"
        );
        let bin = env::var_os("POSTGRES_BIN_DIR").map(PathBuf::from);
        if let Some(dir) = &bin {
            ensure!(
                dir.is_absolute() && dir.is_dir(),
                "invalid POSTGRES_BIN_DIR={dir:?}"
            )
        }
        Ok(Self {
            inputs: root.join("inputs"),
            mnt: root.join("mnt"),
            diff: root.join("diff"),
            root,
            bin,
            major: 0,
            block: u64::from(block) * 1024,
            wal,
            port: 55487,
            fuse: String::new(),
            server: None,
        })
    }
    fn preflight(&mut self) -> Result<()> {
        for tool in [
            "postgres",
            "initdb",
            "pg_basebackup",
            "psql",
            "pg_combinebackup",
            "pg_verifybackup",
            "pg_waldump",
            "pg_ctl",
        ] {
            let version = text(self.pg(tool).arg("--version"))?;
            let major = version
                .split_once("(PostgreSQL) ")
                .context("expected PostgreSQL tool")?
                .1
                .split('.')
                .next()
                .unwrap()
                .parse::<u32>()?;
            if self.major == 0 {
                self.major = option("PBKFS_E2E_PG_MAJOR", major)?;
                eprintln!("{version}");
            }
            ensure!(
                (17..=19).contains(&major) && self.major == major,
                "expected PostgreSQL {} (17..19), got {version}",
                self.major
            );
        }
        OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/fuse")
            .context("open /dev/fuse")?;
        let path = env::var_os("PATH").context("missing PATH")?;
        self.fuse = ["fusermount3", "fusermount"]
            .into_iter()
            .find(|name| env::split_paths(&path).any(|dir| dir.join(name).is_file()))
            .context("need fusermount3 or fusermount")?
            .into();
        run(self.cmd(&self.fuse).arg("--version"))?;
        ensure!(
            text(self.cmd(PBKFS).args(["mount", "--help"]))?.contains("--pg-basebackup"),
            "wrong pbkfs"
        );
        Ok(())
    }
    fn cmd(&self, program: impl AsRef<std::ffi::OsStr>) -> Command {
        let mut c = Command::new(program);
        c.current_dir(&self.root)
            .env_clear()
            .env("PATH", env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.root)
            .env("TMPDIR", &self.root)
            .env("LC_ALL", "C")
            .env("PGHOST", &self.root)
            .env("PGPORT", self.port.to_string())
            .env("PGUSER", "postgres")
            .env("PGDATABASE", "postgres")
            .stdin(Stdio::null());
        c
    }
    fn pg(&self, name: &str) -> Command {
        self.cmd(
            self.bin
                .as_ref()
                .map_or_else(|| PathBuf::from(name), |dir| dir.join(name)),
        )
    }
    fn sql(&self, sql: &str) -> Result<String> {
        // psql stdin gives separate transactions, required by VACUUM and CHECKPOINT.
        let mut input = tempfile::tempfile_in(&self.root)?;
        input.write_all(sql.as_bytes())?;
        input.rewind()?;
        text(
            self.pg("psql")
                .args(["-XAtq", "-v", "ON_ERROR_STOP=1"])
                .stdin(input),
        )
    }
    fn init(&self, name: &str) -> Result<Child> {
        let data = self.root.join(name);
        run(self
            .pg("initdb")
            .arg("-D")
            .arg(&data)
            .args([
                "-U",
                "postgres",
                "--locale=C",
                "-E",
                "UTF8",
                "--data-checksums",
                "--auth=trust",
            ])
            .arg(format!("--wal-segsize={}", self.wal)))?;
        writeln!(OpenOptions::new().append(true).open(data.join("postgresql.conf"))?,"\nwal_level=replica\nsummarize_wal=on\nshared_buffers='32MB'\nautovacuum=off\nfsync=on\nsynchronous_commit=on")?;
        let child = self.start(&data, "")?;
        ensure!(
            self.sql("SHOW block_size")? == self.block.to_string(),
            "expected {} byte pages",
            self.block
        );
        Ok(child)
    }
    fn start(&self, data: &Path, recovery: &str) -> Result<Child> {
        let log = self.root.join("postgres.log");
        let file = File::create(&log)?;
        let mut child = self
            .pg("postgres")
            .arg("-D")
            .arg(data)
            .args(["-c", "listen_addresses=", "-k"])
            .arg(&self.root)
            .arg("-p")
            .arg(self.port.to_string())
            .stdout(file.try_clone()?)
            .stderr(file)
            .spawn()?;
        until(90, "PostgreSQL startup", || {
            alive(&mut child)?;
            let pid = data.join("postmaster.pid");
            if !pid.try_exists()? {
                return Ok(false);
            }
            let state = fs::read_to_string(pid)?;
            Ok(
                state.lines().next() == Some(child.id().to_string().as_str())
                    && state.lines().nth(7).map(str::trim) == Some("ready"),
            )
        })?;
        if !recovery.is_empty() {
            let s = fs::read_to_string(log)?;
            ensure!(
                s.contains(recovery) && s.contains("redo done at"),
                "missing WAL recovery: {recovery}"
            )
        }
        Ok(child)
    }
    fn verify(&self, data: &Path) -> Result<()> {
        run(self.pg("pg_verifybackup").arg(data))
    }
    fn reset(&mut self, name: &str) -> Result<()> {
        self.check_idle()?;
        for entry in fs::read_dir(&self.root)? {
            let e = entry?;
            if e.file_type()?.is_dir() {
                fs::remove_dir_all(e.path())?
            } else {
                fs::remove_file(e.path())?
            }
        }
        eprintln!("PostgreSQL {}: {name}", self.major);
        self.port = 55487;
        for dir in [
            &self.inputs,
            &self.diff,
            &self.mnt,
            &self.root.join("second"),
        ] {
            fs::create_dir(dir)?;
        }
        Ok(())
    }
}
fn incremental(path: &Path) -> PathBuf {
    path.with_file_name(format!(
        "INCREMENTAL.{}",
        path.file_name().unwrap().to_str().unwrap()
    ))
}

pub fn suite(gate: &str, remote: bool) -> Result<()> {
    let Some(value) = env::var_os(gate) else {
        eprintln!("skipping real backups: set {gate}=1");
        return Ok(());
    };
    ensure!(value == "1", "expected {gate}=1 or unset, got {value:?}");
    // SAFETY: this dedicated test binary owns all descendants. The signal
    // handler only sets an atomic flag; cleanup runs on the test thread.
    unsafe {
        ensure!(libc::geteuid() != 0, "run as a non-root user");
        if libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0 {
            return Err(io::Error::last_os_error().into());
        }
        let handler = interrupt as *const () as libc::sighandler_t;
        for sig in [libc::SIGINT, libc::SIGHUP, libc::SIGTERM] {
            if libc::signal(sig, handler) == libc::SIG_ERR {
                return Err(io::Error::last_os_error().into());
            }
        }
        libc::umask(0o077);
    }
    let tmp = tempfile::Builder::new().prefix("pbkfs-native-").tempdir()?;
    let mut lab = Lab::new(tmp.path().canonicalize()?)?;
    // Never recursively delete a live mount, even on panic.
    let _root = tmp.keep();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        lab.preflight()?;
        exercise(&mut lab, remote)?;
        lab.check_idle()
    }))
    .unwrap_or_else(|_| Err(anyhow::anyhow!("E2E panicked")));
    if let Err(err) = &result {
        eprintln!("{err:#}");
        for path in [
            lab.root.join("postgres.log"),
            lab.diff.join("data/.pbkfs/pbkfs.log"),
        ] {
            if let Ok(s) = fs::read_to_string(path) {
                eprintln!("{s}")
            }
        }
    }
    lab.dispose()?;
    result
}
