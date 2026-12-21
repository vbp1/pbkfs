//! Version 6 is a separate source schema, never an upgrade of a local diff.
use super::BindingHeader;
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub(super) const VERSION: u32 = 6;
#[cfg(test)]
#[path = "../../tests/unit/enterprise_binding_tests.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnterpriseBinding {
    #[serde(flatten)]
    pub header: BindingHeader,
    pub source: EnterpriseIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnterpriseIdentity {
    #[serde(rename = "type")]
    kind: Kind,
    pub store: String,
    pub instance: String,
    /// Target first, FULL last. The digest also includes the endpoint.
    pub chain: Vec<String>,
    pub sha256: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Kind {
    #[serde(rename = "pg_probackup_s3")]
    Enterprise,
}

pub(crate) fn check_selection(store: &Path, instance: &str, id: &str) -> Result<()> {
    crate::storage::validate_s3_root(store)?;
    ensure!(
        !matches!(instance, "" | "." | "..")
            && instance
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b)),
        "invalid S3 instance name"
    );
    ensure!(
        !id.is_empty()
            && id
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit()),
        "invalid S3 backup ID"
    );
    Ok(())
}

impl EnterpriseIdentity {
    #[cfg(feature = "s3")]
    pub(crate) fn new(store: String, instance: String, chain: Vec<String>, sha256: String) -> Self {
        Self {
            kind: Kind::Enterprise,
            store,
            instance,
            chain,
            sha256,
        }
    }
}
impl EnterpriseBinding {
    pub(super) fn validate(&self) -> Result<()> {
        let s = &self.source;
        ensure!(
            self.header.diff_format_version == VERSION
                && !s.chain.is_empty()
                && s.sha256.len() == 64
                && s.sha256.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid pg_probackup_s3 binding v6"
        );
        let mut seen = std::collections::HashSet::new();
        for id in &s.chain {
            check_selection(Path::new(&s.store), &s.instance, id)?;
            ensure!(
                seen.insert(id),
                "duplicate backup in pg_probackup_s3 binding"
            );
        }
        Ok(())
    }
    #[cfg(feature = "s3")]
    pub(crate) fn new(source: EnterpriseIdentity, target: &Path, pid: i32, host: String) -> Self {
        Self {
            header: BindingHeader::new(
                VERSION,
                target.to_owned(),
                pid,
                host,
                env!("CARGO_PKG_VERSION").into(),
            ),
            source,
        }
    }
}
