use serde::{Deserialize, Serialize};

/// Resource limits for the expanded contents of a table import ZIP.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TableImportLimits {
    pub max_entries: usize,
    pub max_metadata_bytes: u64,
    pub max_entry_bytes: u64,
    pub max_total_bytes: u64,
    pub max_concurrent: usize,
}

impl Default for TableImportLimits {
    fn default() -> Self {
        Self {
            max_entries: 4096,
            max_metadata_bytes: 4 * 1024 * 1024,
            max_entry_bytes: 256 * 1024 * 1024,
            max_total_bytes: 1024 * 1024 * 1024,
            max_concurrent: 2,
        }
    }
}
