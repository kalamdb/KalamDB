use serde::{Deserialize, Serialize};

use super::SyncMode;

/// A receipt and its application mode always travel together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncAck {
    pub sync_token: String,
    pub sync_mode: SyncMode,
}
