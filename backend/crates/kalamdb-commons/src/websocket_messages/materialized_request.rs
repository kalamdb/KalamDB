use super::{ClientMessage, JoinLookup};
use serde::{Deserialize, Serialize};

/// Optional JSON controls. Legacy servers reject JOIN in the original SQL.
#[derive(Serialize, Deserialize)]
pub struct MaterializedRequest {
    #[serde(flatten)]
    pub message: ClientMessage,
    #[serde(default)]
    pub client_join_v1: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_lookup: Option<JoinLookup>,
}
