use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::{backup::metadata::BackupStore, binding::BindingRecord, Error, Result};

use super::metadata::{BackupMetadata, BackupType};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ChainIntegrity {
    Valid,
    Incomplete,
    Corrupt,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BackupChain {
    pub target_backup_id: String,
    pub elements: Vec<BackupMetadata>,
    pub integrity_state: ChainIntegrity,
}

impl BackupChain {
    pub fn from_target_backup(store: &BackupStore, target_backup_id: &str) -> Result<Self> {
        store.validate()?;

        let mut lookup: HashMap<String, &BackupMetadata> = HashMap::new();
        for backup in &store.backups {
            lookup.insert(backup.backup_id.clone(), backup);
        }

        let mut seen = HashSet::new();
        let mut current_id = target_backup_id.to_string();
        let mut chain: Vec<BackupMetadata> = Vec::new();
        let mut integrity = ChainIntegrity::Valid;

        while let Some(bk) = lookup.get(&current_id) {
            if !bk.is_ok() {
                integrity = ChainIntegrity::Corrupt;
            }
            if seen.contains(&bk.backup_id) {
                return Err(Error::ChainCycle(bk.backup_id.clone()).into());
            }
            seen.insert(bk.backup_id.clone());

            chain.push((*bk).clone());
            match bk.parent_id.as_deref() {
                None => break,
                Some(parent) => current_id = parent.to_string(),
            }
        }

        chain.reverse();

        // Validate chain starts with a FULL backup.
        if chain.is_empty() || !matches!(chain.first().unwrap().backup_type, BackupType::Full) {
            integrity = ChainIntegrity::Incomplete;
        }

        if !matches!(chain.last().map(|b| b.backup_id.as_str()), Some(id) if id.eq_ignore_ascii_case(target_backup_id))
        {
            return Err(Error::MissingBackup(target_backup_id.to_string()).into());
        }

        Ok(Self {
            target_backup_id: target_backup_id.to_string(),
            elements: chain,
            integrity_state: integrity,
        })
    }

    pub fn from_binding(store: &BackupStore, binding: &BindingRecord) -> Result<Self> {
        binding.validate_store_path(&store.path)?;
        store
            .find_backup(&binding.backup_id)
            .ok_or_else(|| Error::MissingBackup(binding.backup_id.clone()))?;
        Self::from_target_backup(store, &binding.backup_id)
    }
}

