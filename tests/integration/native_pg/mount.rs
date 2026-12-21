use super::*;

fn children() -> Result<BTreeSet<i32>> {
    // Adopted grandchildren can belong to libtest's main thread.
    let mut pids = BTreeSet::new();
    for task in fs::read_dir("/proc/self/task")? {
        let s = fs::read_to_string(task?.path().join("children"))?;
        for pid in s.split_whitespace() {
            pids.insert(pid.parse()?);
        }
    }
    Ok(pids)
}
fn reap(pid: i32) -> Result<Option<ExitStatus>> {
    let mut status = 0;
    // SAFETY: wait for a particular owned child and supply writable status.
    match unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) } {
        -1 => Err(io::Error::last_os_error().into()),
        0 => Ok(None),
        _ => Ok(Some(ExitStatus::from_raw(status))),
    }
}
pub(super) struct Worker(i32);
impl Lab {
    fn mounts(&self) -> Result<Vec<PathBuf>> {
        let mut targets = Vec::new();
        for line in fs::read_to_string("/proc/self/mountinfo")?.lines() {
            let p = PathBuf::from(line.split_whitespace().nth(4).context("mountinfo")?);
            if p.starts_with(&self.root) {
                targets.push(p)
            }
        }
        Ok(targets)
    }
    pub(super) fn check_idle(&self) -> Result<()> {
        ensure!(
            self.mounts()?.is_empty() && children()?.is_empty(),
            "leaked mounts or children: {:?}, {:?}",
            self.mounts()?,
            children()?
        );
        Ok(())
    }
    pub(super) fn dispose(&self) -> Result<()> {
        for sig in [libc::SIGTERM, libc::SIGKILL] {
            let end = Instant::now() + Duration::from_secs(5);
            let mut sent = BTreeSet::new();
            while Instant::now() < end {
                let pids = children()?;
                if pids.is_empty() {
                    break;
                }
                for pid in pids {
                    if reap(pid)?.is_some() {
                        sent.remove(&pid);
                    } else if sent.insert(pid) {
                        signal(pid, sig)?;
                    }
                }
                thread::sleep(Duration::from_millis(30));
            }
        }
        for path in self.mounts()? {
            if path == self.mnt || path == self.root.join("second") {
                ensure!(
                    self.cmd(&self.fuse)
                        .args(["-u", "-z"])
                        .arg(path)
                        .status()?
                        .success(),
                    "emergency unmount failed"
                )
            }
        }
        self.check_idle()?;
        fs::remove_dir_all(&self.root)?;
        Ok(())
    }
    pub(super) fn command(&self, layers: &[PathBuf], console: bool) -> Command {
        let mut cmd = self.cmd(PBKFS);
        cmd.arg("mount")
            .arg(if console { "--console" } else { "--wait" });
        for layer in layers {
            cmd.arg("--pg-basebackup").arg(layer);
        }
        if let Some(server) = &self.server {
            server.configure(&mut cmd);
        }
        cmd
    }
    pub(super) fn mount_cmd(&self, layers: &[PathBuf], console: bool) -> Command {
        let mut cmd = self.command(layers, console);
        cmd.arg("-D").arg(&self.mnt).arg("-d").arg(&self.diff);
        cmd
    }
    pub(super) fn reject(&self, cmd: &mut Command, reason: &str) -> Result<()> {
        let pids = children()?;
        let mounts = self.mounts()?;
        // Live PostgreSQL keeps writing WAL. Only the binding and owner
        // must stay fixed in that case; compare the entire offline diff.
        let paths = if mounts.is_empty() {
            vec![self.diff.clone()]
        } else {
            vec![self.diff.join(BINDING), self.diff.join(".pbkfs-lock")]
        };
        let before: Vec<_> = paths.iter().map(|p| snapshot(p)).collect::<Result<_>>()?;
        output(cmd, Some(reason))?;
        for &pid in children()?.difference(&pids) {
            until(5, "rejected worker", || Ok(reap(pid)?.is_some()))?;
        }
        ensure!(self.mounts()? == mounts, "unexpected mount after rejection");
        for (saved, path) in before.iter().zip(paths) {
            saved.check(&path)?;
        }
        Ok(())
    }
    pub(super) fn mount(&self, cmd: &mut Command) -> Result<Worker> {
        let console = cmd.get_args().any(|a| a == "--console");
        let ctl = self.mnt.join(".pbkfs");
        let file = ctl.join("worker.pid");
        let prior_log = self.diff.join("data/.pbkfs/pbkfs.log").try_exists()?;
        let id = if console {
            let mut worker = cmd.spawn()?;
            until(90, "console mount", || {
                alive(&mut worker)?;
                Ok(self.mounts()?.contains(&self.mnt)
                    && self.mnt.join(".pbkfs/stat").try_exists()?
                    && file.try_exists()?)
            })?;
            Some(worker.id() as i32)
        } else {
            run(cmd)?;
            None
        };
        ensure!(self.mounts()? == [self.mnt.as_path()], "wrong mount");
        ensure!(
            fs::read_to_string(self.mnt.join("PG_VERSION"))? == format!("{}\n", self.major),
            "wrong PG_VERSION"
        );
        ensure!(
            ctl.symlink_metadata()?.is_dir(),
            "expected .pbkfs directory, not a link"
        );
        ensure!(
            file.symlink_metadata()?.is_file(),
            "expected regular worker.pid"
        );
        let info = record(&file)?;
        let pid = serde_json::from_value::<i32>(info["pid"].clone())?;
        ensure!(
            children()?.contains(&pid)
                && info["diff_dir"] == json!(self.diff)
                && id.is_none_or(|n| n == pid),
            "wrong worker {info}"
        );
        if console {
            let mut expected = BTreeSet::from(["worker.pid".into(), "stat".into()]);
            if prior_log {
                expected.insert("pbkfs.log".into());
            }
            let actual = names(&ctl)?;
            ensure!(
                actual == expected,
                "controls: expected {expected:?}, got {actual:?}"
            );
            compare(&self.diff.join("data/.pbkfs"), &ctl)?;
            ensure!(
                !names(&self.mnt)?.contains(".pbkfs-spaces"),
                "unexpected spaces"
            );
        }
        Ok(Worker(pid))
    }
    pub(super) fn stat(&self, worker: &Worker) -> Result<()> {
        let stats: Value = serde_json::from_slice(&output(
            self.cmd(PBKFS)
                .args(["stat", "-D"])
                .arg(&self.mnt)
                .args(["--format", "json"]),
            None,
        )?)?;
        ensure!(stats["pid"] == worker.0, "unexpected stat pid");
        Ok(())
    }
    pub(super) fn unmount(&self, worker: Worker) -> Result<()> {
        // unmount waits for /proc/PID to disappear: reap the worker concurrently.
        let mut cmd = self
            .cmd(PBKFS)
            .args(["unmount", "-D"])
            .arg(&self.mnt)
            .arg("-d")
            .arg(&self.diff)
            .spawn()?;
        until(40, "worker exit", || {
            if let Some(status) = reap(worker.0)? {
                ensure!(status.success(), "worker {status}");
                return Ok(true);
            }
            ensure!(
                cmd.try_wait()?.is_none_or(|s| s.success()),
                "unmount failed"
            );
            Ok(false)
        })?;
        ensure!(
            wait(&mut cmd, 40)?.success()
                && self.mounts()?.is_empty()
                && !self.diff.join(".pbkfs-lock").try_exists()?,
            "unclean unmount"
        );
        Ok(())
    }
    pub(super) fn crash(&self, worker: Worker) -> Result<()> {
        signal(worker.0, libc::SIGKILL)?;
        until(30, "crashed worker", || {
            if let Some(status) = reap(worker.0)? {
                ensure!(
                    status.signal() == Some(libc::SIGKILL),
                    "wrong worker status"
                );
                return Ok(true);
            }
            Ok(false)
        })?;
        if self.mounts()?.contains(&self.mnt) {
            run(self.cmd(&self.fuse).arg("-u").arg(&self.mnt))?;
        }
        ensure!(
            self.mounts()?.is_empty() && self.diff.join(".pbkfs-lock").is_file(),
            "expected stale lock only"
        );
        Ok(())
    }
    pub(super) fn cleanup(&self) -> Result<()> {
        run(self.cmd(PBKFS).args(["cleanup", "-d"]).arg(&self.diff))?;
        ensure!(names(&self.diff)?.is_empty(), "cleanup left files");
        Ok(())
    }
}
