use serde::{Deserialize, Serialize};

/// Rebind one dependent feed. The server validates keys against the original
/// JOIN and compiles a fresh single-table predicate from typed literals.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinLookup {
    pub source: usize,
    /// Identity column pinned by the initial plan. Never used to build SQL.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub primary_key: String,
    pub keys: Vec<serde_json::Value>,
}

impl JoinLookup {
    pub const MAX_KEYS: usize = 1024;
    pub const MAX_KEY_BYTES: usize = 64 * 1024;
}
