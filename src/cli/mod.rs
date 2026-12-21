//! PBKFS command-line interface and subcommand dispatch.

use clap::{CommandFactory, Parser, Subcommand};

use crate::Result;

pub mod cleanup;
pub mod daemon;
mod enterprise;
pub mod mount;
mod paths;
pub mod pid;
pub mod stat;
pub mod unmount;

#[derive(Debug, Clone)]
pub enum Command {
    Mount(Box<mount::MountArgs>),
    #[cfg(feature = "s3")]
    PgIndex(std::path::PathBuf),
    Unmount(unmount::UnmountArgs),
    Cleanup(cleanup::CleanupArgs),
    Stat(stat::StatArgs),
    None,
}

#[derive(Debug, Clone)]
pub struct CliArgs {
    pub command: Command,
}

impl Default for CliArgs {
    fn default() -> Self {
        Self {
            command: Command::None,
        }
    }
}

pub fn dispatch(args: CliArgs) -> Result<()> {
    match args.command {
        Command::Mount(m) => mount::execute(*m),
        #[cfg(feature = "s3")]
        Command::PgIndex(root) => {
            crate::backup::pg_basebackup::write_index(&root, std::io::stdout().lock())
        }
        Command::Unmount(u) => unmount::execute(u),
        Command::Cleanup(c) => cleanup::execute(c),
        Command::Stat(s) => stat::execute(s),
        Command::None => Ok(()),
    }
}

#[derive(Parser, Debug)]
#[command(
    name = "pbkfs",
    version,
    about = "Mount pg_probackup and pg_basebackup backups as writable PostgreSQL data directories",
    after_long_help = "Example: mount a verified FULL backup, inspect it, then unmount it
  pbkfs mount --wait --pg-basebackup /backups/FULL -D /mnt/pgdata -d /data/pbk_diff
  pbkfs stat -D /mnt/pgdata --format json
  pbkfs unmount -D /mnt/pgdata --wait

Stop PostgreSQL before unmounting. Unmount keeps local changes; cleanup discards them.
See 'pbkfs mount --help' for chain selection and remount examples."
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Subcommands>,
}

#[derive(Subcommand, Debug)]
enum Subcommands {
    /// Mount a pg_probackup or pg_basebackup chain with copy-on-write storage.
    ///
    /// Provide an empty mount point (-D) and a separate writable diff (-d).
    /// Verify each backup first. Keep the sources immutable for the life of the diff.
    /// Use --wait to wait for the background mount or --console to stay in the foreground.
    #[command(after_long_help = mount_examples())]
    Mount(Box<mount::MountArgs>),
    #[cfg(feature = "s3")]
    /// Write an optional S3 index for one verified local pg_basebackup layer to stdout.
    ///
    /// Not required to mount. Reads all local
    /// data to map file offsets and compute SHA-256 checksums per 1 MiB chunk.
    /// Does not verify the backup or upload anything. The index limit is 128 MiB.
    #[command(after_long_help = "Example: save the JSON outside the backup directory
  pbkfs pg-index /backups/FULL > /staging/FULL.json

After success, upload the unchanged layer to a fresh S3 prefix.
Name the JSON pbkfs-index.json and publish it last, next to backup_manifest.
Repeat for each incremental backup. Never replace a published index.")]
    PgIndex {
        /// Local plain or tar backup directory, not an S3 URI.
        root: std::path::PathBuf,
    },
    /// Unmount a previously mounted pbkfs target.
    Unmount(unmount::UnmountArgs),
    /// Discard all local changes and the binding in an unmounted diff directory.
    Cleanup(cleanup::CleanupArgs),
    /// Dump pbkfs mount statistics (signals the mount worker).
    Stat(stat::StatArgs),
}

fn mount_examples() -> String {
    let examples = "Examples (alternative mounts):
  Discover the parents of the final pg_basebackup layer:
    pbkfs mount --wait --pg-basebackup /backups/I2 --backup-root /backups -D /mnt/pgdata -d /data/pbk_diff
  Or list every layer, starting with FULL:
    pbkfs mount --wait --pg-basebackup /backups/FULL --pg-basebackup /backups/I1 -D /mnt/pgdata -d /data/pbk_diff
  Reuse a pg_basebackup diff after unmounting, without rescanning the repository:
    pbkfs mount --wait -D /mnt/pgdata -d /data/pbk_diff
  Select a pg_probackup backup by instance and ID:
    pbkfs mount --wait -B /pgbackups -I main -i SBOL94 -D /mnt/main -d /data/diff-main";
    let storage = if cfg!(feature = "s3") {
        "  Discover parents under an S3 prefix:
    pbkfs mount --wait --pg-basebackup s3://bucket/backups/I2 --backup-root s3://bucket/backups -D /mnt/pgdata -d /data/s3-diff

  On remount, budget 2 GiB for seek indexes, spill and compressed data:
    pbkfs mount --wait --s3-compressed-cache 2GiB -D /mnt/pgdata -d /data/s3-diff

  Use existing pg_probackup Enterprise 2.8.5 metadata directly:
    pbkfs mount --wait -B s3://bucket/repo -I main -i SBOL94 -D /mnt/main -d /data/diff-main

S3 needs only LIST and GET. No upload is required. For pg_basebackup, pbkfs-index.json is optional.
Without it, no per-range SHA-256 check is available. Compressed tar requires a full initial scan.
Do not mix local and S3 layers or use --pg-external, --perf-unsafe or --force with S3."
    } else {
        "
This build supports local backups only. For S3, rebuild with --features s3."
    };
    format!("{examples}\n{storage}")
}

/// Parse CLI arguments into internal representation.
pub fn parse_args<I, S>(args: I) -> Result<CliArgs>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let argv: Vec<String> = args.into_iter().map(Into::into).collect();
    let cli = Cli::parse_from(argv);
    let command = match cli.command {
        #[cfg(feature = "s3")]
        Some(Subcommands::PgIndex { root }) => Command::PgIndex(root),
        Some(Subcommands::Mount(args)) => Command::Mount(args),
        Some(Subcommands::Unmount(args)) => Command::Unmount(args),
        Some(Subcommands::Cleanup(args)) => Command::Cleanup(args),
        Some(Subcommands::Stat(args)) => Command::Stat(args),
        None => Command::None,
    };

    Ok(CliArgs { command })
}

/// Build the underlying clap `Command` (useful for help/usage contract tests).
pub fn clap_command() -> clap::Command {
    Cli::command()
}
