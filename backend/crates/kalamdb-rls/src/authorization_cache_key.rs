use kalamdb_commons::{PolicyId, TableId, UserId};

/// Identity- and generation-complete key for an authorization set.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AuthorizationCacheKey {
    pub policy_id: PolicyId,
    pub policy_generation: u64,
    /// USING and WITH CHECK may have different membership bounds.
    pub check: bool,
    pub principal_id: UserId,
    pub relation_table: TableId,
    /// Epochs start over when a membership provider is rebuilt.
    pub relation_instance: u64,
    pub relation_generation: u64,
    pub snapshot_commit_seq: Option<u64>,
}
