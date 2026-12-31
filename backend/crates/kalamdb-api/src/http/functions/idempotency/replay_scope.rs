use kalamdb_commons::Role;
use kalamdb_core::functions::PinnedRoutineDescriptor;
use kalamdb_system::{
    providers::{TablePoliciesTableProvider, UsersTableProvider},
    CatalogStores,
};

/// A stored body is usable only in the exact authorization snapshot that produced it.
/// SQL and nested calls can consult tables and owners outside the outer routine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ReplayScope {
    pub role: Role,
    pub revision: [u8; 32],
    pub catalog: u64,
    pub users: u64,
    pub policies: u64,
    pub memberships: u64,
}

impl ReplayScope {
    pub(super) fn capture(
        stores: &CatalogStores,
        users: &UsersTableProvider,
        policies: &TablePoliciesTableProvider,
        descriptor: &PinnedRoutineDescriptor,
        role: Role,
    ) -> Option<Self> {
        let scope = Self {
            role,
            revision: descriptor.revision_hash,
            catalog: descriptor.catalog_generation,
            users: users.auth_generation(),
            policies: policies.replay_generation(),
            memberships: kalamdb_core::functions::membership_replay_generation()?,
        };
        (stores.contract_generation() == scope.catalog).then_some(scope)
    }
}
