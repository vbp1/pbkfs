//! Backup domain module scaffolding.
//!
//! Contains metadata loading from pg_probackup output and backup chain
//! construction/validation utilities.

pub mod chain;
pub(crate) mod logical;
pub mod metadata;
pub mod pg_basebackup;

pub use chain::{BackupChain, ChainIntegrity};
pub use metadata::{
    BackupMetadata, BackupMode, BackupStatus, BackupStore, BackupType, ChecksumState, Compression,
    CompressionAlgorithm,
};
