use serde::{Deserialize, Serialize};

/// The source key equals this column on a previously planned source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinParent {
    pub source: usize,
    pub column: String,
}
