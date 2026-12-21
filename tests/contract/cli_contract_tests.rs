//! CLI contract tests for pbkfs argument validation.

use pbkfs::{binding::BindingRecord, binding::DiffDir, cli::mount::MountArgs, Error};
use tempfile::tempdir;
use uuid::Uuid;

use parking_lot::ReentrantMutexGuard;
/// RAII env guard serialized with the global pbkfs env_lock to avoid
/// cross-test races when modifying environment variables (e.g. PG_PROBACKUP_BIN).
struct EnvGuard {
    key: &'static str,
    prev: Option<String>,
    _lock: ReentrantMutexGuard<'static, ()>,
}

impl EnvGuard {
    fn new(key: &'static str, value: Option<&str>) -> Self {
        let lock = pbkfs::env_lock().lock();
        let prev = std::env::var(key).ok();
        match value {
            Some(v) => std::env::set_var(key, v),
            None => std::env::remove_var(key),
        }
        Self {
            key,
            prev,
            _lock: lock,
        }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        match &self.prev {
            Some(v) => std::env::set_var(self.key, v),
            None => std::env::remove_var(self.key),
        }
    }
}

#[test]
fn invalid_background_limits_fail_before_creating_a_diff() {
    let dir = tempdir().unwrap();
    let diff = dir.path().join("diff");
    for (max, threshold, key) in [
        ("0", "1", "PBKFS_FUSE_MAX_BACKGROUND"),
        ("65536", "1", "PBKFS_FUSE_MAX_BACKGROUND"),
        ("16", "bad", "PBKFS_FUSE_CONGESTION_THRESHOLD"),
        ("16", "0", "PBKFS_FUSE_CONGESTION_THRESHOLD"),
        ("16", "17", "PBKFS_FUSE_CONGESTION_THRESHOLD"),
    ] {
        for console in [false, true] {
            let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_pbkfs"));
            cmd.arg("mount")
                .arg("-B")
                .arg(dir.path())
                .arg("-D")
                .arg(dir.path())
                .arg("-d")
                .arg(&diff)
                .env("PBKFS_FUSE_MAX_BACKGROUND", max)
                .env("PBKFS_FUSE_CONGESTION_THRESHOLD", threshold);
            if console {
                cmd.arg("--console");
            }
            let output = cmd.output().unwrap();
            let err = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success() && err.contains(key), "{err}");
            assert!(!diff.exists());
        }
    }
}

fn mount_guarded(args: MountArgs) -> pbkfs::Result<pbkfs::cli::mount::MountContext> {
    let _guard = pbkfs::env_lock().lock();
    pbkfs::cli::mount::mount(args)
}

fn native_path(
    store: &std::path::Path,
    backup_id: &str,
    rel: &std::path::Path,
) -> std::path::PathBuf {
    store
        .join("backups")
        .join("main")
        .join(backup_id)
        .join("database")
        .join(rel)
}

fn expect_error(args: &[&str], expected: Error) {
    let err = pbkfs::run(args.iter().copied()).expect_err("command should fail");
    let actual = err
        .downcast_ref::<Error>()
        .unwrap_or_else(|| panic!("unexpected error type: {err:?}"));
    match expected {
        Error::Cli(ref expected_msg) => {
            assert!(matches!(actual, Error::Cli(msg) if msg == expected_msg));
        }
        _ => {
            assert_eq!(
                std::mem::discriminant(actual),
                std::mem::discriminant(&expected)
            );
        }
    }
}

#[test]
fn mount_daemon_flags_parse_and_defaults() -> pbkfs::Result<()> {
    use pbkfs::cli::{mount::LogSink, mount::MountMode, mount::WaitMode, Command};

    let args = pbkfs::cli::parse_args([
        "pbkfs", "mount", "-B", "/store", "-D", "/mnt", "-d", "/diff", "-I", "main", "-i", "FULL1",
    ])?;

    let Command::Mount(mount) = args.command else {
        panic!("expected mount command");
    };

    assert_eq!(mount.mode(), MountMode::Background);
    assert_eq!(mount.wait_mode(), WaitMode::StartOnly);
    assert_eq!(mount.log_sink.unwrap_or_default(), LogSink::File);
    assert!(!mount.debug);

    let defaults = mount.daemon_defaults()?;
    assert_eq!(
        defaults.pid_visible,
        std::path::PathBuf::from("/mnt/.pbkfs/worker.pid")
    );
    assert_eq!(
        defaults.stat_visible,
        std::path::PathBuf::from("/mnt/.pbkfs/stat")
    );
    assert_eq!(
        defaults.log_visible,
        std::path::PathBuf::from("/mnt/.pbkfs/pbkfs.log")
    );

    Ok(())
}

#[test]
fn mount_parses_logging_and_pid_overrides() -> pbkfs::Result<()> {
    use pbkfs::cli::{mount::LogFormatArg, mount::LogSink, Command};

    let args = pbkfs::cli::parse_args([
        "pbkfs",
        "mount",
        "-B",
        "/store",
        "--mnt-path",
        "/mnt",
        "--diff-dir",
        "/diff",
        "--instance",
        "main",
        "--backup-id",
        "FULL1",
        "--log-format",
        "json",
        "--log-sink",
        "journald",
        "--log-file",
        "/var/log/pbkfs.log",
        "--pid-file",
        ".pbkfs/custom.pid",
        "--debug",
    ])?;

    let Command::Mount(mount) = args.command else {
        panic!("expected mount command");
    };

    assert_eq!(mount.log_format, LogFormatArg::Json);
    assert_eq!(mount.log_sink, Some(LogSink::Journald));
    assert_eq!(
        mount.log_file,
        Some(std::path::PathBuf::from("/var/log/pbkfs.log"))
    );
    assert_eq!(
        mount.pid_file,
        Some(std::path::PathBuf::from(".pbkfs/custom.pid"))
    );
    assert!(mount.debug);

    let defaults = mount.daemon_defaults()?;
    assert_eq!(
        defaults.pid_visible,
        std::path::PathBuf::from("/mnt/.pbkfs/custom.pid")
    );
    Ok(())
}

#[test]
fn mount_wait_timeout_priority_rules() -> pbkfs::Result<()> {
    use pbkfs::cli::{mount::WaitMode, Command};

    let args = pbkfs::cli::parse_args([
        "pbkfs",
        "mount",
        "-B",
        "/store",
        "--mnt-path",
        "/mnt",
        "--diff-dir",
        "/diff",
        "--instance",
        "main",
        "--backup-id",
        "FULL1",
        "--wait",
        "--timeout",
        "5",
    ])?;

    let Command::Mount(mount) = args.command else {
        panic!("expected mount command");
    };

    assert_eq!(
        mount.wait_mode(),
        WaitMode::Timeout(std::time::Duration::from_secs(5))
    );
    Ok(())
}

#[test]
fn mount_console_ignores_wait_semantics() -> pbkfs::Result<()> {
    use pbkfs::cli::{mount::MountMode, mount::WaitMode, Command};

    let args = pbkfs::cli::parse_args([
        "pbkfs",
        "mount",
        "-B",
        "/store",
        "--mnt-path",
        "/mnt",
        "--diff-dir",
        "/diff",
        "--instance",
        "main",
        "--backup-id",
        "FULL1",
        "--console",
        "--wait",
        "--timeout",
        "1",
    ])?;

    let Command::Mount(mount) = args.command else {
        panic!("expected mount command");
    };

    assert_eq!(mount.mode(), MountMode::Console);
    assert_eq!(mount.wait_mode(), WaitMode::Foreground);
    Ok(())
}

#[test]
fn unmount_force_flag_and_busy_classification() -> pbkfs::Result<()> {
    use pbkfs::cli::{unmount::UnmountFailureKind, Command};

    let args = pbkfs::cli::parse_args(["pbkfs", "unmount", "--mnt-path", "/mnt", "--force"])?;
    let Command::Unmount(unmount) = args.command else {
        panic!("expected unmount command");
    };
    assert!(unmount.force);

    assert_eq!(
        pbkfs::cli::unmount::classify_unmount_stderr("umount: /mnt: target is busy\n"),
        UnmountFailureKind::Busy
    );
    assert_eq!(
        pbkfs::cli::unmount::classify_unmount_stderr("umount: /mnt: not mounted.\n"),
        UnmountFailureKind::NotMounted
    );
    assert_eq!(
        pbkfs::cli::unmount::classify_unmount_stderr("some other error\n"),
        UnmountFailureKind::Other
    );
    Ok(())
}

#[test]
fn unmount_wait_and_timeout_are_explicit() -> pbkfs::Result<()> {
    for (options, wait, seconds, force) in [
        (&[][..], false, None, false),
        (&["--wait"], true, None, false),
        (&["--timeout", "120"], false, Some(120), false),
        (&["--timeout", "1", "--force"], false, Some(1), true),
    ] {
        let args = pbkfs::cli::parse_args(
            ["pbkfs", "unmount", "-D", "/mnt"]
                .into_iter()
                .chain(options.iter().copied()),
        )?;
        let pbkfs::cli::Command::Unmount(u) = args.command else {
            panic!("expected unmount");
        };
        assert_eq!(
            (u.wait, u.timeout.map(|v| v.get()), u.force),
            (wait, seconds, force)
        );
    }
    Ok(())
}

#[test]
fn unmount_rejects_invalid_wait_options() {
    for options in [
        &["--wait", "--force"][..],
        &["--wait", "--timeout", "1"],
        &["--timeout", "0"],
        &["--timeout", "-1"],
        &["--timeout", "bad"],
    ] {
        assert!(
            pbkfs::cli::clap_command()
                .try_get_matches_from(
                    ["pbkfs", "unmount", "-D", "/mnt"]
                        .into_iter()
                        .chain(options.iter().copied())
                )
                .is_err(),
            "{options:?}"
        );
    }
}

fn cli_help(args: &[&str]) -> String {
    let out = std::process::Command::new(env!("CARGO_BIN_EXE_pbkfs"))
        .args(args)
        .arg("--help")
        .output()
        .unwrap();
    assert!(out.status.success(), "{args:?}: {out:?}");
    assert!(out.stderr.is_empty(), "{out:?}");
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn help_examples_parse_as_cli_commands() {
    let mut pages = vec![cli_help(&[]), cli_help(&["mount"])];
    if cfg!(feature = "s3") {
        pages.push(cli_help(&["pg-index"]));
    }
    for page in pages {
        let mut examples = 0;
        for line in page
            .lines()
            .map(str::trim)
            .filter(|l| l.starts_with("pbkfs "))
        {
            // The shell handles stdout redirection in the pg-index example.
            let argv = line.split(" > ").next().unwrap().split_whitespace();
            pbkfs::cli::clap_command()
                .try_get_matches_from(argv)
                .unwrap_or_else(|err| panic!("invalid example {line}: {err}"));
            examples += 1;
        }
        assert!(examples > 0, "missing examples: {page}");
    }
}

#[test]
fn mount_help_describes_source_selection_and_reuse() {
    let help = cli_help(&["mount"]);
    for text in [
        "--pg-basebackup <PATH>",
        "--backup-root <PATH>",
        "--pg-external <PATH>",
        "pg_probackup only",
        "--no-wal",
        "--pg-basebackup /backups/I2 --backup-root /backups",
        "--pg-basebackup /backups/FULL --pg-basebackup /backups/I1",
        "pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff",
    ] {
        assert!(help.contains(text), "missing {text:?}: {help}");
    }
}

#[cfg(feature = "s3")]
#[test]
fn s3_cache_limit_is_explicit_checked_and_remote_only() {
    for raw in [
        "0MiB",
        "-1MiB",
        "1GB",
        "1.5GiB",
        "4",
        "18446744073709551615GiB",
    ] {
        assert!(
            pbkfs::cli::clap_command()
                .try_get_matches_from(["pbkfs", "mount", "--s3-compressed-cache", raw])
                .is_err(),
            "{raw}"
        );
    }
    for (raw, expected) in [("1MiB", 1u64 << 20), ("2GiB", 2u64 << 30)] {
        let dir = tempdir().unwrap();
        let diff = dir.path().join("diff");
        let m = pbkfs::cli::clap_command()
            .try_get_matches_from(["pbkfs", "mount", "--s3-compressed-cache", raw])
            .unwrap();
        assert_eq!(
            m.subcommand_matches("mount")
                .unwrap()
                .get_one::<u64>("s3_compressed_cache"),
            Some(&expected)
        );
        let e = mount_guarded(MountArgs {
            mnt_path: Some(dir.path().into()),
            diff_dir: Some(diff.clone()),
            s3_compressed_cache: Some(expected),
            pg_basebackup: vec!["/local".into()],
            ..Default::default()
        })
        .unwrap_err();
        assert!(
            e.to_string().contains("requires pg_basebackup on S3"),
            "{e}"
        );
        assert!(!diff.exists());
    }
}

#[test]
fn help_matches_s3_build() {
    let top = cli_help(&[]);
    let mount = cli_help(&["mount"]);
    assert_eq!(
        mount.contains("--s3-compressed-cache <SIZE>"),
        cfg!(feature = "s3")
    );
    assert!(top.contains("pg_probackup") && top.contains("pg_basebackup"));
    for option in [
        "--s3-cache-memory",
        "--s3-cache-disk",
        "--s3-cache-dir",
        "--s3-read-window",
        "--s3-prefetch-depth",
        "-B s3://",
    ] {
        assert_eq!(mount.contains(option), cfg!(feature = "s3"), "{option}");
    }
    if cfg!(feature = "s3") {
        assert!(top.contains("pg-index"));
        assert!(mount.contains("--pg-basebackup s3://"));
        assert!(mount.contains("pbkfs-index.json is optional"));
        assert!(mount.contains("only LIST and GET"));
        let help = cli_help(&["pg-index"]);
        for text in [
            "stdout",
            "pbkfs-index.json",
            "backup_manifest",
            "publish it last",
            "pg-index /backups/FULL >",
        ] {
            assert!(help.contains(text), "missing {text:?}: {help}");
        }
    } else {
        assert!(!top.contains("pg-index"));
        assert!(!mount.contains("s3://"));
        assert!(mount.contains("--features s3"));
        assert!(pbkfs::cli::clap_command()
            .find_subcommand("pg-index")
            .is_none());
    }
}

#[test]
fn unmount_help_mentions_wait_options() -> pbkfs::Result<()> {
    let mut cmd = pbkfs::cli::clap_command();
    let unmount = cmd
        .find_subcommand_mut("unmount")
        .expect("unmount subcommand exists");
    let help = unmount.render_long_help().to_string();
    assert!(help.contains("--force"));
    assert!(help.contains("--wait"));
    assert!(help.contains("--timeout"));
    Ok(())
}

#[test]
fn stat_command_parses_and_flags_work() -> pbkfs::Result<()> {
    use pbkfs::cli::{stat::StatFormat, Command};

    let args = pbkfs::cli::parse_args(["pbkfs", "stat", "--mnt-path", "/mnt"])?;
    let Command::Stat(stat) = args.command else {
        panic!("expected stat command");
    };
    assert_eq!(stat.format, StatFormat::Text);
    assert!(!stat.counters_reset);

    let args = pbkfs::cli::parse_args([
        "pbkfs",
        "stat",
        "--mnt-path",
        "/mnt",
        "--format",
        "json",
        "--counters-reset",
    ])?;
    let Command::Stat(stat) = args.command else {
        panic!("expected stat command");
    };
    assert_eq!(stat.format, StatFormat::Json);
    assert!(stat.counters_reset);

    Ok(())
}

#[test]
fn mount_requires_diff_and_empty_target() {
    // Missing all required paths
    expect_error(
        &["pbkfs", "mount"],
        Error::Cli("diff_dir is required".into()),
    );

    // Non-empty target directory should fail fast
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();
    std::fs::write(target.path().join("keep.txt"), b"occupied").unwrap();

    let err = pbkfs::run([
        "pbkfs",
        "mount",
        "-B",
        store.path().to_str().unwrap(),
        "--mnt-path",
        target.path().to_str().unwrap(),
        "--diff-dir",
        diff.path().to_str().unwrap(),
        "--instance",
        "main",
        "-i",
        "FULL1",
    ])
    .expect_err("non-empty target must fail");

    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::TargetNotEmpty(_)));
}

#[test]
fn mount_errors_for_unknown_store_layout() {
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();

    // No backups/ directory and no backups.json file.
    let err = mount_guarded(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: Some("main".into()),
        backup_id: Some("FULL1".into()),
        force: false,
        perf_unsafe: false,
        no_wal: false,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })
    .expect_err("non-pg_probackup layout should fail");

    let actual = err.downcast_ref::<Error>().expect("should be pbkfs::Error");
    assert!(matches!(actual, Error::InvalidStoreLayout(_)));
}

#[test]
fn mount_sets_and_enforces_no_wal_binding_flag() {
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();

    // Minimal backup contents.
    let base_file = native_path(store.path(), "FULL1", std::path::Path::new("data/base.txt"));
    std::fs::create_dir_all(base_file.parent().unwrap()).unwrap();
    std::fs::write(&base_file, b"base").unwrap();
    write_metadata(store.path());

    let _env = EnvGuard::new("PG_PROBACKUP_BIN", Some("/nonexistent/pg_probackup"));
    let first = mount_guarded(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: Some("main".into()),
        backup_id: Some("FULL1".into()),
        force: false,
        perf_unsafe: false,
        no_wal: true,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })
    .expect("first mount with --no-wal should succeed");

    let binding =
        BindingRecord::load_from_diff(&DiffDir::new(diff.path()).unwrap()).expect("binding exists");
    assert!(
        binding.no_wal_used,
        "binding must record prior --no-wal usage"
    );

    if let Some(handle) = first.fuse_handle {
        handle.unmount();
    }

    let err = mount_guarded(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: Some("main".into()),
        backup_id: Some("FULL1".into()),
        force: false,
        perf_unsafe: false,
        no_wal: false,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })
    .expect_err("reusing diff after --no-wal must fail");

    let actual = err.downcast_ref::<Error>().expect("should be pbkfs::Error");
    assert!(matches!(actual, Error::Cli(msg) if msg.contains("previously mounted with --no-wal")));
}

#[test]
fn mount_prefers_native_layout_over_json_when_both_exist() -> pbkfs::Result<()> {
    let store = tempdir()?;
    let target = tempdir()?;
    let diff = tempdir()?;

    // Native layout data
    let base_file = native_path(store.path(), "FULL1", std::path::Path::new("data/base.txt"));
    std::fs::create_dir_all(base_file.parent().unwrap())?;
    std::fs::write(&base_file, b"native")?;

    // Intentionally write invalid backups.json that would fail if used.
    std::fs::write(store.path().join("backups.json"), b"not json")?;

    // Provide a stub pg_probackup binary via env override.
    let bin_dir = tempdir()?;
    let script_path = bin_dir.path().join("pg_probackup");
    std::fs::write(
        &script_path,
        r#"#!/bin/bash
cat <<'JSON'
[
  {
    "instance": "main",
    "backups": [
      {
        "id": "FULL1",
        "parent-backup-id": null,
        "backup-mode": "FULL",
        "status": "OK",
        "compress-alg": "none",
        "compress-level": null,
        "start-time": "2024-01-01 00:00:00+00",
        "data-bytes": 512,
        "program-version": "2.6.0"
      }
    ]
  }
]
JSON
"#,
    )?;
    let mut perms = std::fs::metadata(&script_path)?.permissions();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        perms.set_mode(0o755);
        std::fs::set_permissions(&script_path, perms)?;
    }
    {
        let _env = EnvGuard::new("PG_PROBACKUP_BIN", Some(script_path.to_str().unwrap()));

        let ctx = pbkfs::cli::mount::mount(MountArgs {
            pg_basebackup: vec![],
            backup_root: None,
            pg_external: vec![],
            #[cfg(feature = "s3")]
            s3_compressed_cache: None,
            s3_cache: Default::default(),
            pbk_store: Some(store.path().to_path_buf()),
            mnt_path: Some(target.path().to_path_buf()),
            diff_dir: Some(diff.path().to_path_buf()),
            instance: Some("main".into()),
            backup_id: Some("FULL1".into()),
            force: false,
            perf_unsafe: false,
            no_wal: false,
            console: false,
            wait: false,
            timeout: None,
            log_file: None,
            log_format: pbkfs::cli::mount::LogFormatArg::Text,
            log_sink: None,
            pid_file: None,
            debug: false,
        })?;

        let contents = ctx
            .overlay
            .read(std::path::Path::new("data/base.txt"))?
            .expect("native data should be readable");
        assert_eq!(b"native", contents.as_slice());

        if let Some(handle) = ctx.fuse_handle {
            handle.unmount();
        }
        let _ = std::fs::remove_file(diff.path().join(pbkfs::binding::LOCK_FILE));
    }

    Ok(())
}

#[cfg(unix)]
#[test]
fn chmod_on_mounted_path_inval_caches() -> pbkfs::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let store = tempdir()?;
    let target = tempdir()?;
    let diff = tempdir()?;

    // Native layout data: single file in backup FULL1.
    let base_file = native_path(store.path(), "FULL1", std::path::Path::new("data/base.txt"));
    std::fs::create_dir_all(base_file.parent().unwrap())?;
    std::fs::write(&base_file, b"native")?;

    // Provide a stub pg_probackup binary via env override to satisfy metadata lookup.
    let bin_dir = tempdir()?;
    let script_path = bin_dir.path().join("pg_probackup");
    std::fs::write(
        &script_path,
        r#"#!/bin/bash
cat <<'JSON'
[
  {
    "instance": "main",
    "backups": [
      {
        "id": "FULL1",
        "parent-backup-id": null,
        "backup-mode": "FULL",
        "status": "OK",
        "compress-alg": "none",
        "compress-level": null,
        "start-time": "2024-01-01 00:00:00+00",
        "data-bytes": 512,
        "program-version": "2.6.0"
      }
    ]
  }
]
JSON
"#,
    )?;
    let mut perms = std::fs::metadata(&script_path)?.permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&script_path, perms)?;

    let _env = EnvGuard::new("PG_PROBACKUP_BIN", Some(script_path.to_str().unwrap()));

    let ctx = pbkfs::cli::mount::mount(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: Some("main".into()),
        backup_id: Some("FULL1".into()),
        force: false,
        perf_unsafe: false,
        no_wal: false,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })?;

    let mounted_file = target.path().join("data/base.txt");
    let meta_before = std::fs::metadata(&mounted_file)?;
    let before_mode = meta_before.permissions().mode() & 0o777;

    // Change mode through the mounted path; cache should be invalidated.
    let mut new_perms = meta_before.permissions();
    new_perms.set_mode(0o700);
    std::fs::set_permissions(&mounted_file, new_perms)?;

    let meta_after = std::fs::metadata(&mounted_file)?;
    let after_mode = meta_after.permissions().mode() & 0o777;

    assert_ne!(before_mode, after_mode, "mode should change");
    assert_eq!(0o700, after_mode, "mode should reflect chmod");

    if let Some(handle) = ctx.fuse_handle {
        handle.unmount();
    }
    let _ = std::fs::remove_file(diff.path().join(pbkfs::binding::LOCK_FILE));

    Ok(())
}

#[test]
fn unmount_requires_mnt_path() {
    expect_error(
        &["pbkfs", "unmount"],
        Error::Cli("mnt_path is required".into()),
    );

    // Non-existent mount path should also error
    let err = pbkfs::run(["pbkfs", "unmount", "--mnt-path", "/no/such/path"])
        .expect_err("invalid path should fail");
    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::InvalidTargetDir(_)));
}

fn write_metadata(store: &std::path::Path) {
    let data_root = native_path(store, "FULL1", std::path::Path::new(""));
    std::fs::create_dir_all(&data_root).unwrap();

    let metadata = serde_json::json!([
        {
            "instance": "main",
            "backups": [
                {
                    "id": "FULL1",
                    "parent-backup-id": null,
                    "backup-mode": "FULL",
                    "status": "OK",
                    "compress-alg": "none",
                    "compress-level": null,
                    "start-time": "2024-01-01T00:00:00Z",
                    "data-bytes": 512u64,
                    "program-version": "2.6.0"
                }
            ]
        }
    ]);

    std::fs::write(
        store.join("backups.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
}

fn write_corrupt_metadata(store: &std::path::Path) {
    let data_root = native_path(store, "FULL1", std::path::Path::new(""));
    std::fs::create_dir_all(&data_root).unwrap();

    let metadata = serde_json::json!([
        {
            "instance": "main",
            "backups": [
                {
                    "id": "FULL1",
                    "parent-backup-id": null,
                    "backup-mode": "FULL",
                    "status": "CORRUPT",
                    "compress-alg": "none",
                    "compress-level": null,
                    "start-time": "2024-01-01T00:00:00Z",
                    "data-bytes": 512u64,
                    "program-version": "2.6.0"
                }
            ]
        }
    ]);

    std::fs::write(
        store.join("backups.json"),
        serde_json::to_vec_pretty(&metadata).unwrap(),
    )
    .unwrap();
}

#[test]
fn mount_reuses_binding_with_diff_only_arguments() -> pbkfs::Result<()> {
    let store = tempdir()?;
    let target = tempdir()?;
    let diff = tempdir()?;

    // Base backup content and metadata
    let base_file = native_path(store.path(), "FULL1", std::path::Path::new("data/base.txt"));
    std::fs::create_dir_all(base_file.parent().unwrap())?;
    std::fs::write(&base_file, b"from-store")?;
    write_metadata(store.path());

    // Existing binding record ties diff to instance/backup.
    let diff_dir = DiffDir::new(diff.path())?;
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        42,
        "host",
        "0.1.0",
    );
    binding.write_to_diff(&diff_dir)?;

    // Prior diff content should be visible after remount.
    let mut legacy = serde_json::to_value(&binding)?;
    legacy
        .as_object_mut()
        .unwrap()
        .remove("diff_format_version");
    std::fs::write(diff_dir.binding_path(), serde_json::to_vec(&legacy)?)?;
    let diff_data = diff.path().join("data").join("data/base.txt");
    std::fs::create_dir_all(diff_data.parent().unwrap())?;
    std::fs::write(&diff_data, b"from-diff")?;

    let ctx = {
        let _env = EnvGuard::new("PG_PROBACKUP_BIN", Some("/nonexistent/pg_probackup"));

        pbkfs::cli::mount::mount(MountArgs {
            pg_basebackup: vec![],
            backup_root: None,
            pg_external: vec![],
            #[cfg(feature = "s3")]
            s3_compressed_cache: None,
            s3_cache: Default::default(),
            pbk_store: Some(store.path().to_path_buf()),
            mnt_path: Some(target.path().to_path_buf()),
            diff_dir: Some(diff.path().to_path_buf()),
            instance: None,
            backup_id: None,
            force: false,
            perf_unsafe: false,
            no_wal: false,
            console: false,
            wait: false,
            timeout: None,
            log_file: None,
            log_format: pbkfs::cli::mount::LogFormatArg::Text,
            log_sink: None,
            pid_file: None,
            debug: false,
        })?
    };

    assert_eq!(binding.binding_id, ctx.binding.binding_id);
    let persisted: serde_json::Value =
        serde_json::from_slice(&std::fs::read(diff_dir.binding_path())?)?;
    assert_eq!(persisted["diff_format_version"], 2);
    let pbkfs::binding::Binding::PgProbackup(record) = &ctx.binding else {
        panic!()
    };
    assert_eq!("main", record.instance_name);
    assert_eq!("FULL1", ctx.chain.as_ref().unwrap().target_backup_id);

    let contents = ctx
        .overlay
        .read(std::path::Path::new("data/base.txt"))?
        .expect("diff content should be visible");
    assert_eq!(b"from-diff", contents.as_slice());

    if let Some(handle) = ctx.fuse_handle {
        handle.unmount();
    }
    let _ = std::fs::remove_file(diff.path().join(pbkfs::binding::LOCK_FILE));

    Ok(())
}

#[test]
fn mount_rejects_binding_mismatch_when_instance_differs() {
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();

    write_metadata(store.path());
    let diff_dir = DiffDir::new(diff.path()).unwrap();
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        7,
        "host",
        "0.1.0",
    );
    binding.write_to_diff(&diff_dir).unwrap();

    let err = mount_guarded(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: Some("other".into()),
        backup_id: Some("FULL1".into()),
        force: false,
        perf_unsafe: false,
        no_wal: false,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })
    .expect_err("mismatched instance should fail");

    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::BindingViolation { .. }));
}

#[test]
fn mount_rejects_binding_mismatch_when_backup_differs() {
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();

    write_metadata(store.path());
    let diff_dir = DiffDir::new(diff.path()).unwrap();
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        7,
        "host",
        "0.1.0",
    );
    binding.write_to_diff(&diff_dir).unwrap();

    let err = mount_guarded(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: Some("main".into()),
        backup_id: Some("INC1".into()),
        force: false,
        perf_unsafe: false,
        no_wal: false,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })
    .expect_err("mismatched backup should fail");

    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::BindingViolation { .. }));
}

#[test]
fn mount_rejects_binding_mismatch_when_store_differs() {
    let store_expected = tempdir().unwrap();
    let store_actual = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();

    write_metadata(store_expected.path());
    write_metadata(store_actual.path());

    let diff_dir = DiffDir::new(diff.path()).unwrap();
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store_expected.path(),
        target.path(),
        9,
        "host",
        "0.1.0",
    );
    binding.write_to_diff(&diff_dir).unwrap();

    let err = mount_guarded(MountArgs {
        pg_basebackup: vec![],
        backup_root: None,
        pg_external: vec![],
        #[cfg(feature = "s3")]
        s3_compressed_cache: None,
        s3_cache: Default::default(),
        pbk_store: Some(store_actual.path().to_path_buf()),
        mnt_path: Some(target.path().to_path_buf()),
        diff_dir: Some(diff.path().to_path_buf()),
        instance: None,
        backup_id: None,
        force: false,
        perf_unsafe: false,
        no_wal: false,
        console: false,
        wait: false,
        timeout: None,
        log_file: None,
        log_format: pbkfs::cli::mount::LogFormatArg::Text,
        log_sink: None,
        pid_file: None,
        debug: false,
    })
    .expect_err("store path mismatch should fail");

    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::BindingViolation { .. }));
}

#[test]
fn cleanup_requires_diff_dir() {
    expect_error(
        &["pbkfs", "cleanup"],
        Error::Cli("diff_dir is required".into()),
    );
}

#[test]
fn cleanup_removes_binding_and_diff_data_when_idle() -> pbkfs::Result<()> {
    let diff = tempdir()?;
    let store = tempdir()?;
    let target = tempdir()?;

    let diff_dir = DiffDir::new(diff.path())?;
    let mut binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        0,
        "host",
        "0.1.0",
    );
    binding.mark_released();
    binding.write_to_diff(&diff_dir)?;

    let diff_file = diff.path().join("data/db/heap");
    std::fs::create_dir_all(diff_file.parent().unwrap())?;
    std::fs::write(&diff_file, b"dirty-bytes")?;

    pbkfs::run([
        "pbkfs",
        "cleanup",
        "--diff-dir",
        diff.path().to_str().unwrap(),
    ])?;

    assert!(!diff_dir.binding_path().exists());
    assert!(!diff_dir.lock_path().exists());
    assert!(!diff_file.exists());

    Ok(())
}

#[test]
fn cleanup_rejects_active_mount_without_force() {
    let diff = tempdir().unwrap();
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();

    let diff_dir = DiffDir::new(diff.path()).unwrap();
    let pid = std::process::id() as i32;
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        pid,
        "host",
        "0.1.0",
    );
    binding.write_to_diff(&diff_dir).unwrap();
    diff_dir.write_lock(Uuid::new_v4()).unwrap();

    let err = pbkfs::run([
        "pbkfs",
        "cleanup",
        "--diff-dir",
        diff.path().to_str().unwrap(),
    ])
    .expect_err("active mount should be rejected");

    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::BindingInUse(p) if *p == pid));
}

#[test]
fn cleanup_force_overrides_active_lock_and_cleans() -> pbkfs::Result<()> {
    let diff = tempdir()?;
    let store = tempdir()?;
    let target = tempdir()?;

    let diff_dir = DiffDir::new(diff.path())?;
    let pid = std::process::id() as i32;
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        pid,
        "host",
        "0.1.0",
    );
    binding.write_to_diff(&diff_dir)?;
    diff_dir.write_lock(Uuid::new_v4())?;

    let diff_file = diff.path().join("data/db/heap");
    std::fs::create_dir_all(diff_file.parent().unwrap())?;
    std::fs::write(&diff_file, b"dirty")?;

    pbkfs::run([
        "pbkfs",
        "cleanup",
        "--diff-dir",
        diff.path().to_str().unwrap(),
        "--force",
    ])?;

    assert!(!diff_dir.binding_path().exists());
    assert!(!diff_dir.lock_path().exists());
    assert!(!diff_file.exists());

    Ok(())
}

#[test]
fn mount_rejects_corrupt_chain_without_force() {
    let store = tempdir().unwrap();
    let target = tempdir().unwrap();
    let diff = tempdir().unwrap();

    let base_file = native_path(store.path(), "FULL1", std::path::Path::new("data/base.txt"));
    std::fs::create_dir_all(base_file.parent().unwrap()).unwrap();
    std::fs::write(&base_file, b"data").unwrap();
    write_corrupt_metadata(store.path());

    let err = {
        let _env = EnvGuard::new("PG_PROBACKUP_BIN", Some("/nonexistent/pg_probackup"));

        pbkfs::cli::mount::mount(MountArgs {
            pg_basebackup: vec![],
            backup_root: None,
            pg_external: vec![],
            #[cfg(feature = "s3")]
            s3_compressed_cache: None,
            s3_cache: Default::default(),
            pbk_store: Some(store.path().to_path_buf()),
            mnt_path: Some(target.path().to_path_buf()),
            diff_dir: Some(diff.path().to_path_buf()),
            instance: Some("main".into()),
            backup_id: Some("FULL1".into()),
            force: false,
            perf_unsafe: false,
            no_wal: false,
            console: false,
            wait: false,
            timeout: None,
            log_file: None,
            log_format: pbkfs::cli::mount::LogFormatArg::Text,
            log_sink: None,
            pid_file: None,
            debug: false,
        })
        .expect_err("corrupt chain should fail without --force")
    };

    let actual = err
        .downcast_ref::<Error>()
        .expect("should downcast to pbkfs::Error");
    assert!(matches!(actual, Error::Cli(msg) if msg.contains("corrupted")));
}

#[test]
fn mount_allows_corrupt_chain_with_force() -> pbkfs::Result<()> {
    let store = tempdir()?;
    let target = tempdir()?;
    let diff = tempdir()?;

    let base_file = native_path(store.path(), "FULL1", std::path::Path::new("data/base.txt"));
    std::fs::create_dir_all(base_file.parent().unwrap())?;
    std::fs::write(&base_file, b"data")?;
    write_corrupt_metadata(store.path());

    let ctx = {
        let _env = EnvGuard::new("PG_PROBACKUP_BIN", Some("/nonexistent/pg_probackup"));

        pbkfs::cli::mount::mount(MountArgs {
            pg_basebackup: vec![],
            backup_root: None,
            pg_external: vec![],
            #[cfg(feature = "s3")]
            s3_compressed_cache: None,
            s3_cache: Default::default(),
            pbk_store: Some(store.path().to_path_buf()),
            mnt_path: Some(target.path().to_path_buf()),
            diff_dir: Some(diff.path().to_path_buf()),
            instance: Some("main".into()),
            backup_id: Some("FULL1".into()),
            force: true,
            perf_unsafe: false,
            no_wal: false,
            console: false,
            wait: false,
            timeout: None,
            log_file: None,
            log_format: pbkfs::cli::mount::LogFormatArg::Text,
            log_sink: None,
            pid_file: None,
            debug: false,
        })?
    };

    assert_eq!("FULL1", ctx.chain.as_ref().unwrap().target_backup_id);

    if let Some(handle) = ctx.fuse_handle {
        handle.unmount();
    }
    let _ = std::fs::remove_file(diff.path().join(pbkfs::binding::LOCK_FILE));

    Ok(())
}

#[test]
fn diff_format_rejected_before_side_effects_even_with_force() -> pbkfs::Result<()> {
    use std::{fs, process::Command};
    let store = tempdir()?;
    let target = tempdir()?;
    let diff = tempdir()?;
    let binding = BindingRecord::new(
        "main",
        "FULL1",
        store.path(),
        target.path(),
        42,
        "host",
        "0.1.0",
    );
    let binding_path = diff.path().join(pbkfs::binding::BINDING_FILE);
    let dirty = diff.path().join(pbkfs::fs::overlay::DIRTY_MARKER);
    fs::write(&dirty, b"preserve")?;
    for version in [0, 3, 4, 999] {
        let mut record = serde_json::to_value(&binding)?;
        record["diff_format_version"] = version.into();
        let bytes = serde_json::to_vec(&record)?;
        fs::write(&binding_path, &bytes)?;
        for mode in ["--console", "--wait"] {
            let result = Command::new(env!("CARGO_BIN_EXE_pbkfs"))
                .arg("mount")
                .arg("-B")
                .arg(store.path())
                .arg("-D")
                .arg(target.path())
                .arg("-d")
                .arg(diff.path())
                .args(["--force", mode])
                .output()?;
            assert!(!result.status.success());
            let stderr = String::from_utf8_lossy(&result.stderr);
            assert!(
                stderr.contains(&format!("unsupported diff format version {version}")),
                "{stderr}"
            );
            assert_eq!(fs::read(&binding_path)?, bytes);
            assert_eq!(fs::read(&dirty)?, b"preserve");
            assert_eq!(fs::read_dir(diff.path())?.count(), 2);
        }
        let err = mount_guarded(MountArgs {
            pbk_store: Some(store.path().into()),
            mnt_path: Some(target.path().into()),
            diff_dir: Some(diff.path().into()),
            force: true,
            ..Default::default()
        })
        .expect_err("rejected version");
        assert!(err.to_string().contains("unsupported diff format version"));
        assert_eq!(fs::read(&dirty)?, b"preserve");
    }
    Ok(())
}

#[test]
fn native_paths_parse_in_supplied_order_in_both_modes() -> pbkfs::Result<()> {
    use pbkfs::cli::{parse_args, Command};
    for mode in ["--console", "--wait"] {
        let args = parse_args([
            "pbkfs",
            "mount",
            "--pg-basebackup",
            "/z",
            "--pg-basebackup",
            "/a",
            "--pg-basebackup",
            "/m",
            "--pg-external",
            "/extra/data",
            "--pg-external",
            "/extra/config",
            "-D",
            "/mnt",
            "-d",
            "/diff",
            mode,
        ])?;
        let Command::Mount(m) = args.command else {
            panic!()
        };
        assert_eq!(
            m.pg_basebackup,
            ["/z", "/a", "/m"].map(std::path::PathBuf::from)
        );
        assert_eq!(
            m.pg_external,
            ["/extra/data", "/extra/config"].map(std::path::PathBuf::from)
        );
        assert!(m.pbk_store.is_none() && m.instance.is_none() && m.backup_id.is_none());
        assert_eq!(m.console, mode == "--console");
    }
    Ok(())
}

#[test]
fn pg_external_requires_a_native_source_before_any_writes() -> pbkfs::Result<()> {
    use std::{fs, process::Command};
    let root = tempdir()?;
    let target = root.path().join("mnt");
    let store = root.path().join("store");
    let diff = root.path().join("diff");
    let log = root.path().join("log");
    fs::create_dir(&target)?;
    fs::create_dir(&store)?;
    for mode in ["--console", "--wait"] {
        for probackup in [false, true] {
            let mut cmd = Command::new(env!("CARGO_BIN_EXE_pbkfs"));
            cmd.args(["mount", mode, "--force", "-D"])
                .arg(&target)
                .arg("-d")
                .arg(&diff)
                .arg("--log-file")
                .arg(&log)
                .arg("--pg-external")
                .arg(root.path().join("config"));
            if probackup {
                cmd.arg("-B").arg(&store).args(["-I", "main", "-i", "FULL"]);
            }
            let out = cmd.output()?;
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && err.contains("--pg-external"),
                "{err}"
            );
            assert!(!diff.exists() && !log.exists());
        }
    }
    Ok(())
}

#[test]
fn native_validation_precedes_worker_files_and_stale_recovery() -> pbkfs::Result<()> {
    use pbkfs::binding::{Binding, NativeBinding, BINDING_FILE, LOCK_FILE};
    use std::{fs, process::Command};
    let root = tempdir()?;
    let target = root.path().join("mnt");
    let diff = root.path().join("diff");
    let log = root.path().join("log");
    let source = root.path().join("missing");
    fs::create_dir(&target)?;
    let invoke = |mode: &str, extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_pbkfs"))
            .args(["mount", "-D"])
            .arg(&target)
            .arg("-d")
            .arg(&diff)
            .arg("--log-file")
            .arg(&log)
            .args([mode, "--force"])
            .args(extra)
            .output()
    };
    for mode in ["--console", "--wait"] {
        for options in [
            &["--backup-root", "/repo"][..],
            &["--backup-root", "/repo", "-B", "/store"],
            &[
                "--backup-root",
                "/repo",
                "--pg-basebackup",
                "a",
                "--pg-basebackup",
                "b",
            ],
            &[
                "--backup-root",
                "s3://bucket/repo",
                "--pg-basebackup",
                "/local",
            ],
        ] {
            let out = invoke(mode, options)?;
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && err.contains("--backup-root"),
                "{err}"
            );
            assert!(!diff.exists() && !log.exists());
        }
        for extra in [
            &["--no-wal"][..],
            &["-B", "/store"],
            &["-I", "main"],
            &["-i", "FULL"],
        ] {
            let mut args = vec!["--pg-basebackup", source.to_str().unwrap()];
            args.extend_from_slice(extra);
            let out = invoke(mode, &args)?;
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success() && err.contains("pg_basebackup"),
                "{err}"
            );
            assert!(!diff.exists() && !log.exists());
        }
        let out = invoke(mode, &["--pg-basebackup", source.to_str().unwrap()])?;
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains(source.to_str().unwrap()));
        assert!(!diff.exists() && !log.exists());
    }
    let native = NativeBinding::new(
        std::slice::from_ref(&source),
        &["a".repeat(64)],
        &target,
        0,
        "host",
    )?;
    Binding::PgBasebackup(native).write_to_diff(&DiffDir::new(&diff)?)?;
    let before = fs::read(diff.join(BINDING_FILE))?;
    let dirty = diff.join(pbkfs::fs::overlay::DIRTY_MARKER);
    fs::write(&dirty, "dirty")?;
    fs::write(diff.join(LOCK_FILE), "stale")?;
    for mode in ["--console", "--wait"] {
        for (extra, expected) in [
            (&[][..], source.to_str().unwrap()),
            (&["--no-wal"], "--no-wal"),
            (&["-B", "/store"], "--pbk-store"),
        ] {
            let out = invoke(mode, extra)?;
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(!out.status.success() && err.contains(expected), "{err}");
            assert_eq!(fs::read(diff.join(BINDING_FILE))?, before);
            assert_eq!(fs::read(diff.join(LOCK_FILE))?, b"stale");
            assert_eq!(fs::read(&dirty)?, b"dirty");
            assert_eq!(fs::read_dir(&diff)?.count(), 3);
            assert!(!log.exists());
        }
    }
    // Cleanup must not need access to the immutable source.
    pbkfs::run(["pbkfs", "cleanup", "-d", diff.to_str().unwrap()])?;
    assert_eq!(fs::read_dir(&diff)?.count(), 0);
    Ok(())
}

#[test]
fn incompatible_control_commands_leave_metadata_untouched() -> pbkfs::Result<()> {
    use pbkfs::{
        binding::{BINDING_FILE, LOCK_FILE},
        cli::pid,
    };
    use std::{fs, process::Command};
    let diff = tempdir()?;
    let target = tempdir()?;
    let binding = diff.path().join(BINDING_FILE);
    let lock = diff.path().join(LOCK_FILE);
    let stat = target.path().join(pid::DEFAULT_STAT_FILE_REL);
    let bytes = br#"{"diff_format_version":999}"#;
    fs::write(&binding, bytes)?;
    fs::write(&lock, "keep")?;
    // Use a non-running PID so a regression cannot signal the test process.
    pid::prepare_pid_record(
        &target.path().join(pid::DEFAULT_PID_FILE_REL),
        diff.path(),
        0,
    )?;
    fs::write(&stat, "snapshot")?;
    for command in ["cleanup", "unmount", "stat"] {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_pbkfs"));
        cmd.arg(command);
        if command != "cleanup" {
            cmd.arg("-D").arg(target.path());
        }
        if command != "stat" {
            cmd.arg("-d").arg(diff.path()).arg("--force");
        }
        let out = cmd.output()?;
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("unsupported diff format version 999"),
            "{command}: {err}"
        );
        assert_eq!(fs::read(&binding)?, bytes);
        assert_eq!(fs::read(&lock)?, b"keep");
        assert_eq!(fs::read(&stat)?, b"snapshot");
    }
    Ok(())
}

#[test]
fn rejects_output_aliases_before_creating_any_worker_file() -> pbkfs::Result<()> {
    use std::{fs, os::unix::fs::symlink, process::Command};
    let root = tempdir()?;
    let store = root.path().join("store");
    let alias = root.path().join("alias");
    let target = root.path().join("mnt");
    let diff = root.path().join("diff");
    fs::create_dir(&store)?;
    fs::create_dir(&target)?;
    symlink(&store, &alias)?;
    let witness = store.join("immutable");
    fs::write(&witness, "keep")?;
    let linked = root.path().join("hardlink");
    fs::hard_link(&witness, &linked)?;
    for (dir, flag, output) in [
        (
            alias.join("nested/diff"),
            "--log-file",
            root.path().join("log"),
        ),
        (target.join("diff"), "--log-file", root.path().join("log")),
        (diff.clone(), "--log-file", alias.join("new/log")),
        (diff.clone(), "--log-file", linked),
        (diff.clone(), "--pid-file", "../../store/immutable".into()),
        (
            diff.clone(),
            "--pid-file",
            target.join("../store/immutable"),
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_pbkfs"))
            .args(["mount", "-B"])
            .arg(&store)
            .args(["-I", "main", "-i", "FULL", "-D"])
            .arg(&target)
            .arg("-d")
            .arg(&dir)
            .arg(flag)
            .arg(output)
            .args(["--wait", "--force"])
            .output()?;
        assert!(!out.status.success(), "{flag} allowed");
        assert!(!dir.exists());
        assert!(!root.path().join("log").exists());
        assert_eq!(fs::read(&witness)?, b"keep");
        assert_eq!(fs::read_dir(&store)?.count(), 1);
    }
    fs::create_dir_all(diff.join("data"))?;
    symlink(&store, diff.join("data/.pbkfs"))?;
    let err = mount_guarded(MountArgs {
        pbk_store: Some(store.clone()),
        instance: Some("main".into()),
        backup_id: Some("FULL".into()),
        mnt_path: Some(target),
        diff_dir: Some(diff),
        ..Default::default()
    })
    .expect_err("worker directory points into a backup");
    assert!(err.to_string().contains("worker path"), "{err}");
    assert_eq!(fs::read_dir(&store)?.count(), 1);
    Ok(())
}

#[test]
fn mount_checks_nested_inodes_before_starting_either_worker() -> pbkfs::Result<()> {
    use std::{fs, process::Command};
    let root = tempdir()?;
    let store = root.path().join("store");
    let diff = root.path().join("diff");
    let target = root.path().join("mnt");
    let log = root.path().join("log");
    fs::create_dir(&target)?;
    fs::create_dir_all(store.join("base/5"))?;
    fs::create_dir_all(diff.join("data/nested"))?;
    let input = store.join("base/5/123");
    fs::write(&input, "immutable")?;
    fs::hard_link(&input, diff.join("data/nested/alias"))?;
    for mode in ["--console", "--wait"] {
        let out = Command::new(env!("CARGO_BIN_EXE_pbkfs"))
            .args(["mount", "-B"])
            .arg(&store)
            .args(["-I", "main", "-i", "FULL", "-D"])
            .arg(&target)
            .arg("-d")
            .arg(&diff)
            .arg("--log-file")
            .arg(&log)
            .args([mode, "--force", "--perf-unsafe"])
            .output()?;
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && err.contains("overlap"), "{err}");
        assert_eq!(fs::read(&input)?, b"immutable");
        assert_eq!(fs::read_dir(&diff)?.count(), 1);
        assert_eq!(fs::read_dir(diff.join("data"))?.count(), 1);
        assert!(!log.exists());
    }
    Ok(())
}

#[test]
fn cleanup_does_not_create_a_missing_diff() -> pbkfs::Result<()> {
    let root = tempdir()?;
    let diff = root.path().join("missing/diff");
    let err =
        pbkfs::run(["pbkfs", "cleanup", "--force", "-d", diff.to_str().unwrap()]).unwrap_err();
    assert_eq!(
        err.downcast_ref::<std::io::Error>().unwrap().kind(),
        std::io::ErrorKind::NotFound
    );
    assert!(!root.path().join("missing").try_exists()?);
    Ok(())
}

#[test]
#[ignore = "requires Linux user and mount namespaces, unshare and mount"]
fn bind_mount_aliases_are_rejected_before_writes_and_cleanup() -> pbkfs::Result<()> {
    use pbkfs::binding::{NativeBinding, BINDING_FILE, LOCK_FILE};
    use std::{fs, process::Command};
    let root = tempdir()?;
    let dir = root.path();
    for path in [
        "store/base/5",
        "diff/data/.pbkfs",
        "diff/data/custom",
        "alias",
        "mnt",
    ] {
        fs::create_dir_all(dir.join(path))?;
    }
    fs::write(dir.join("store/base/5/123"), "immutable")?;
    fs::write(dir.join("log"), "original")?;
    // The bind mount exists only in the child namespace, even on assertion failure.
    let reject = |from: &str, to: &str, args: &[&str]| -> pbkfs::Result<()> {
        let out = Command::new("unshare")
            .current_dir(dir)
            .args([
                "--user",
                "--map-root-user",
                "--mount",
                "--propagation",
                "private",
            ])
            .args([
                "sh",
                "-ec",
                r#"mount --bind "$1" "$2"; shift 2; exec "$@""#,
                "sh",
                from,
                to,
            ])
            .arg(env!("CARGO_BIN_EXE_pbkfs"))
            .args(args)
            .output()?;
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains("overlap"),
            "{from} -> {to}, {args:?}: {err}"
        );
        Ok(())
    };
    let mount = |from: &str, to: &str, mode: &str, diff: &str, pid: &str, log: &str| {
        let mut args = vec![
            "mount", mode, "--force", "-B", "store", "-I", "main", "-i", "FULL",
        ];
        args.extend([
            "-D",
            "mnt",
            "-d",
            diff,
            "--pid-file",
            pid,
            "--log-file",
            log,
        ]);
        reject(from, to, &args)
    };
    for (from, to, diff, pid) in [
        ("store", "alias", "alias", "pid"),
        ("store/base/5", "alias", "alias/new/diff", "pid"),
        ("diff/data/custom", "store", "diff", "pid"),
        ("diff/data/custom", "mnt", "diff", "pid"),
        ("mnt", "alias", "alias/subdir", "pid"),
        ("store/base/5", "diff/data/custom", "diff", "custom/pid"),
        ("store/base/5", "diff/data/.pbkfs", "diff", "pid"),
        (
            "diff/data/.pbkfs",
            "diff/data/custom",
            "diff",
            "custom/stat",
        ),
    ] {
        for mode in ["--console", "--wait"] {
            mount(from, to, mode, diff, pid, "log")?;
        }
    }
    for (from, to, log) in [
        ("store/base/5", "alias", "alias/new/log"),
        ("store/base/5/123", "log", "log"),
        ("diff", "alias", "alias/.pbkfs-binding.json"),
        ("diff", "alias", "alias/.pbkfs-lock"),
        ("diff", "alias", "alias/.pbkfs-dirty"),
        ("diff", "alias", "alias/data/.pbkfs/worker.pid"),
        ("diff", "alias", "alias/data/.pbkfs/stat"),
    ] {
        mount(from, to, "--wait", "diff", ".pbkfs/worker.pid", log)?;
    }
    assert_eq!(fs::read(dir.join("log"))?, b"original");
    assert_eq!(fs::read_dir(dir.join("diff"))?.count(), 1);
    assert_eq!(fs::read_dir(dir.join("diff/data/.pbkfs"))?.count(), 0);
    assert_eq!(fs::read_dir(dir.join("diff/data/custom"))?.count(), 0);

    let binding = NativeBinding::new(
        &[dir.join("store")],
        &["a".repeat(64)],
        &dir.join("mnt"),
        0,
        "host",
    )?;
    let bytes = serde_json::to_vec(&binding)?;
    let diff = dir.join("diff");
    fs::write(diff.join(BINDING_FILE), &bytes)?;
    fs::write(diff.join(LOCK_FILE), "stale")?;
    for (from, to) in [
        ("diff", "store"),
        ("diff/data", "store"),
        ("diff", "store/base/5"),
        ("store/base/5", "diff/data/custom"),
    ] {
        reject(from, to, &["cleanup", "--force", "-d", "diff"])?;
        assert_eq!(fs::read(diff.join(BINDING_FILE))?, bytes);
        assert_eq!(fs::read(diff.join(LOCK_FILE))?, b"stale");
    }
    assert_eq!(fs::read(dir.join("store/base/5/123"))?, b"immutable");
    assert_eq!(fs::read_dir(dir.join("store/base/5"))?.count(), 1);
    Ok(())
}
