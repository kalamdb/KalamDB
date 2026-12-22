//! Storage-side adapters for [`kalamdb_rls`] epoch traits.
//!
//! Session policy binding and catalog generations for all table providers.

use std::sync::{atomic::AtomicU64, Arc};

use datafusion::{
    catalog::Session,
    error::{DataFusionError, Result as DataFusionResult},
    execution::context::SessionState,
};
use kalamdb_commons::{PolicyCommand, Role, TableId, TableType};
use kalamdb_rls::{MembershipEpoch, PolicyCatalogEpoch};
use kalamdb_session_datafusion::{RlsCommandContext, SessionUserContext};
use kalamdb_system::TablePoliciesTableProvider;

use crate::SharedTableProvider;

impl MembershipEpoch for SharedTableProvider {
    fn authorization_generation(&self) -> u64 {
        self.authorization.authorization_generation()
    }

    fn has_active_authorization_mutations(&self) -> bool {
        self.authorization.has_active_authorization_mutations()
    }
}

/// Adapts [`TablePoliciesTableProvider`] for [`PolicyCatalogEpoch`].
#[derive(Clone)]
pub(crate) struct TablePoliciesEpoch(pub(crate) Arc<TablePoliciesTableProvider>);

impl PolicyCatalogEpoch for TablePoliciesEpoch {
    fn policy_generation(&self, table_id: &TableId) -> Result<u64, String> {
        self.0.policy_generation(table_id).map_err(|error| {
            format!("failed to read RLS policy generation for {table_id}: {error}")
        })
    }

    fn policy_generation_atomic(
        &self,
        table_id: &TableId,
    ) -> Result<Option<Arc<AtomicU64>>, String> {
        self.0.policy_generation_atomic(table_id).map(Some).map_err(|error| {
            format!("failed to read RLS policy generation for {table_id}: {error}")
        })
    }
}

pub(crate) fn session_state_with_rls_command(
    state: &dyn Session,
    command: PolicyCommand,
) -> DataFusionResult<SessionState> {
    let mut state = state
        .as_any()
        .downcast_ref::<SessionState>()
        .ok_or_else(|| DataFusionError::Execution("Expected SessionState".to_string()))?
        .clone();
    state
        .config_mut()
        .options_mut()
        .extensions
        .insert(RlsCommandContext { command });
    Ok(state)
}

pub(crate) fn scan_command(state: &dyn Session) -> PolicyCommand {
    state
        .config()
        .options()
        .extensions
        .get::<RlsCommandContext>()
        .map_or(PolicyCommand::Select, |context| context.command)
}

/// Delegation selects a partition. Only mutation grants use the caller's
/// original role, so reads still see the selected user's allowed rows.
pub(crate) fn policy_role(
    state: &dyn Session,
    table_type: TableType,
    role: Role,
    command: PolicyCommand,
) -> Role {
    if matches!(table_type, TableType::User | TableType::Stream) && command != PolicyCommand::Select
    {
        return state
            .config()
            .options()
            .extensions
            .get::<SessionUserContext>()
            .map_or(role, |context| context.authenticated_role);
    }
    role
}
