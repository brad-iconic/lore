// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::path::Path;
use std::sync::Arc;

use lore_error_set::prelude::*;
use serde::Deserialize;
use serde::Serialize;

use crate::errors::InvalidArguments;
use crate::event;
use crate::event::EventError;
use crate::immutable;
use crate::interface::LoreError;
use crate::interface::LoreString;
use crate::lore::Hash;
use crate::repository::RepositoryContext;

#[error_set]
pub enum HashError {
    InvalidArguments,
}

impl EventError for HashError {
    fn translated(&self) -> LoreError {
        LoreError::Internal
    }

    fn inner(&self) -> String {
        self.to_string()
    }
}

/// Data for the event reporting the hash of a single file.
#[repr(C)]
#[derive(Clone, PartialEq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LoreFileHashEventData {
    /// Path of the file.
    pub path: LoreString,
    /// Size of the file in bytes.
    pub size: u64,
    /// Content hash of the file.
    pub hash: Hash,
}

fn file_hash_event_data(
    path: impl AsRef<Path>,
    observed: lore_storage::file_hash::ObservedFileHash,
) -> LoreFileHashEventData {
    LoreFileHashEventData {
        path: LoreString::from_path(path),
        size: observed.size,
        hash: observed.hash,
    }
}

pub async fn hash(
    _repository: Arc<RepositoryContext>,
    path: impl AsRef<Path>,
) -> Result<Hash, HashError> {
    // TODO(mjansson): If this is a file in the repository, get the current address
    let observed = immutable::hash_file_observed(path.as_ref())
        .await
        .internal("hashing file")?;

    event::LoreEvent::FileHash(file_hash_event_data(path, observed)).send();

    Ok(observed.hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_hash_event_uses_exact_observed_size_and_hash() {
        let observed = lore_storage::file_hash::ObservedFileHash {
            hash: Hash::from([0xA5; 32]),
            size: 123_456,
        };

        let event = file_hash_event_data("asset.bin", observed);

        assert_eq!(event.size, observed.size);
        assert_eq!(event.hash, observed.hash);
    }
}
