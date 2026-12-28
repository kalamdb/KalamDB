use serde::{Deserialize, Serialize};

/// How to apply the initial result before following live changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncMode {
    Replace,
    Merge,
}
