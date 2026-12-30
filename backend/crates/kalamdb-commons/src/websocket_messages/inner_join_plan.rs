use super::JoinSource;
use serde::{Deserialize, Serialize};

/// Sources form a tree in dependency order. The first subscription also
/// identifies the group. Each following source joins one earlier source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InnerJoinPlan {
    pub sources: Vec<JoinSource>,
}

impl InnerJoinPlan {
    pub const MAX_SOURCES: usize = 8;

    /// A literal can propagate only along equal columns. Further lookups
    /// depend on the distinct values actually visible to this subscriber.
    pub fn needs_lookup(&self, mut index: usize) -> bool {
        while let Some(parent) = &self.sources[index].parent {
            if parent.source >= index || self.sources[parent.source].key != parent.column {
                return true;
            }
            index = parent.source;
        }
        false
    }
}
