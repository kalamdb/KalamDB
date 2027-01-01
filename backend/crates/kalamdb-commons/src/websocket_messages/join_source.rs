use super::JoinParent;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Key is the filtered column. Projections are output alias -> source name.
/// The backend adds unprojected primary and edge columns to each feed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinSource {
    pub id: String,
    pub primary_key: String,
    pub key: String,
    pub parent: Option<JoinParent>,
    pub columns: BTreeMap<String, String>,
}
