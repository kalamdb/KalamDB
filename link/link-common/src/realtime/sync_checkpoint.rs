use serde::{Deserialize, Serialize};

use crate::{VersionDomain, VersionId};

/// Persist together with the complete SQL result. Live events never advance this receipt.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SyncCheckpoint {
    pub sync_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<VersionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_domain: Option<VersionDomain>,
}
