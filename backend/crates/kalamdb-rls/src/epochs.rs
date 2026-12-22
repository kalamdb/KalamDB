use std::sync::{atomic::AtomicU64, Arc};

use kalamdb_commons::TableId;

/// Generation source for a shared membership / relation table.
pub trait MembershipEpoch: Send + Sync {
    fn authorization_generation(&self) -> u64;
    fn has_active_authorization_mutations(&self) -> bool;
}

/// Generation source for the policy catalog of a protected table.
pub trait PolicyCatalogEpoch: Send + Sync {
    fn policy_generation(&self, table_id: &TableId) -> Result<u64, String>;

    /// Optional lock-free atomic generation handle for hot-path live checks.
    fn policy_generation_atomic(
        &self,
        _table_id: &TableId,
    ) -> Result<Option<Arc<AtomicU64>>, String> {
        Ok(None)
    }
}
