//! EXECUTE ACL evaluation for SQL procedures.

use kalamdb_commons::{
    models::{RoutineGrantee, UserId},
    Role,
};
use kalamdb_functions::FunctionsError;
use kalamdb_system::{CatalogRoutine, CatalogStores};
use once_cell::sync::OnceCell;

use super::bind::PinnedRoutineDescriptor;

use crate::error::KalamDbError;

/// The role portion of an EXECUTE ACL, never a decision about an individual.
/// Bound the snapshot to three booleans even if there are many named grants.
#[derive(Clone, Copy, Debug)]
pub(super) struct ExecuteGrants {
    anonymous: bool,
    user: bool,
    service: bool,
}

impl ExecuteGrants {
    fn load(stores: &CatalogStores, routine: &CatalogRoutine) -> Result<Self, KalamDbError> {
        let grants = stores.list_grants(&routine.routine_id).map_err(|error| {
            KalamDbError::CatalogError(format!("failed to load routine grants: {error}"))
        })?;
        let matches = |role| grants.iter().any(|grant| grantee_matches(&grant.grantee, role));
        Ok(Self {
            anonymous: matches(Role::Anonymous),
            user: matches(Role::User),
            service: matches(Role::Service),
        })
    }

    fn allows(self, role: Role) -> bool {
        match role {
            Role::User => self.user,
            Role::Anonymous => self.anonymous,
            Role::Service => self.service,
            Role::Dba | Role::System => true,
        }
    }
}

impl PinnedRoutineDescriptor {
    /// Resolve grants once per pinned catalog version, then evaluate the real
    /// caller on each use. A concurrent DDL commit also fences a cold load.
    pub fn require_execute(
        &self,
        stores: &CatalogStores,
        user_id: &UserId,
        role: Role,
    ) -> Result<(), KalamDbError> {
        if self.catalog_instance != stores.instance_id() {
            return Err(FunctionsError::ContractMismatch("Routine catalog changed".into()).into());
        }
        self.ensure_current(stores)?;
        let result =
            check_execute(stores, &self.routine, user_id, role, Some(&self.execute_grants));
        self.ensure_current(stores)?;
        result
    }

    fn ensure_current(&self, stores: &CatalogStores) -> Result<(), KalamDbError> {
        let actual = stores.contract_generation();
        if self.catalog_generation != actual {
            return Err(FunctionsError::StaleRevision {
                expected: self.catalog_generation.to_string(),
                actual: actual.to_string(),
            }
            .into());
        }
        Ok(())
    }
}

pub fn require_execute(
    stores: &CatalogStores,
    routine: &CatalogRoutine,
    user_id: &UserId,
    role: Role,
) -> Result<(), KalamDbError> {
    check_execute(stores, routine, user_id, role, None)
}

fn check_execute(
    stores: &CatalogStores,
    routine: &CatalogRoutine,
    user_id: &UserId,
    role: Role,
    cached: Option<&OnceCell<ExecuteGrants>>,
) -> Result<(), KalamDbError> {
    if matches!(role, Role::Dba | Role::System) || routine.owner == *user_id {
        return Ok(());
    }
    let grants = match cached {
        Some(cell) => *cell.get_or_try_init(|| ExecuteGrants::load(stores, routine))?,
        None => ExecuteGrants::load(stores, routine)?,
    };
    if grants.allows(role) {
        Ok(())
    } else if matches!(role, Role::Anonymous) {
        Err(KalamDbError::from(FunctionsError::AuthenticationRequired))
    } else {
        Err(KalamDbError::from(FunctionsError::ExecuteDenied(
            routine.routine_id.to_string(),
        )))
    }
}

fn grantee_matches(grantee: &RoutineGrantee, role: Role) -> bool {
    match grantee {
        RoutineGrantee::Public => !matches!(role, Role::Anonymous),
        RoutineGrantee::User => role == Role::User,
        RoutineGrantee::Service => role == Role::Service,
        RoutineGrantee::Anonymous => role == Role::Anonymous,
        RoutineGrantee::Role(name) => role.as_str().eq_ignore_ascii_case(name),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kalamdb_commons::{
        models::{
            RoutineGrantId, RoutineGrantee, RoutineId, RoutineSecurityMode, SchemaId, UserId,
        },
        Role,
    };
    use kalamdb_store::test_utils::InMemoryBackend;
    use kalamdb_system::{CatalogRoutine, CatalogRoutineGrant, CatalogStores};

    use super::require_execute;
    use crate::functions::resolve_pinned_descriptor;

    fn stores() -> CatalogStores {
        CatalogStores::new(Arc::new(InMemoryBackend::new()))
    }

    fn routine() -> CatalogRoutine {
        let ns = SchemaId::new("api");
        CatalogRoutine {
            routine_id: RoutineId::from_parts(Some(&ns), "health"),
            namespace_id: ns,
            name: "health".to_string(),
            owner: UserId::new("owner"),
            security: RoutineSecurityMode::Invoker,
            language: None,
            body: None,
            return_type_id: None,
            return_type_name: None,
            return_is_array: false,
            return_not_null: false,
            comment: None,
            return_data_type: None,
            inline_source_hash: None,
            inline_artifact_id: None,
            kind: kalamdb_commons::models::RoutineKind::default(),
            volatility: kalamdb_commons::models::RoutineVolatility::default(),
            null_safety: kalamdb_commons::models::RoutineNullSafety::default(),
            parallel_safety: kalamdb_commons::models::RoutineParallelSafety::default(),
            cost: None,
            rows: None,
            config_params: None,
        }
    }

    fn grant(routine: &CatalogRoutine, grantee: RoutineGrantee) -> CatalogRoutineGrant {
        CatalogRoutineGrant {
            grant_id: RoutineGrantId::new(&routine.routine_id, &grantee),
            routine_id: routine.routine_id.clone(),
            grantee,
        }
    }

    #[test]
    fn pinned_grants_evaluate_each_caller_and_retire_on_revoke() {
        let stores = stores();
        let routine = routine();
        stores.upsert_routine(routine.clone()).unwrap();
        let grant = grant(&routine, RoutineGrantee::User);
        stores.upsert_grant(grant.clone()).unwrap();
        let pinned = resolve_pinned_descriptor(&stores, &routine.routine_id).unwrap();
        let caller = UserId::new("alice");
        pinned.require_execute(&stores, &routine.owner, Role::Service).unwrap();
        assert!(pinned.execute_grants.get().is_none());
        pinned.require_execute(&stores, &caller, Role::User).unwrap();
        assert!(pinned.execute_grants.get().is_some());
        assert!(pinned.require_execute(&stores, &caller, Role::Service).is_err());
        assert!(pinned.require_execute(&stores, &caller, Role::Anonymous).is_err());
        stores.delete_grant(&grant.grant_id).unwrap();
        assert!(pinned.require_execute(&stores, &caller, Role::User).is_err());
        let revoked = resolve_pinned_descriptor(&stores, &routine.routine_id).unwrap();
        assert!(revoked.require_execute(&stores, &caller, Role::User).is_err());
        stores.upsert_grant(grant).unwrap();
        assert!(revoked.require_execute(&stores, &caller, Role::User).is_err());
        let regranted = resolve_pinned_descriptor(&stores, &routine.routine_id).unwrap();
        regranted.require_execute(&stores, &caller, Role::User).unwrap();
    }

    #[test]
    fn pinned_grants_do_not_cross_catalogs_at_the_same_generation() {
        let first = stores();
        let second = stores();
        let routine = routine();
        first.upsert_routine(routine.clone()).unwrap();
        second.upsert_routine(routine.clone()).unwrap();
        first
            .upsert_grant(grant(&routine, RoutineGrantee::Role("UsEr".into())))
            .unwrap();
        second.upsert_grant(grant(&routine, RoutineGrantee::Service)).unwrap();
        assert_eq!(first.contract_generation(), second.contract_generation());
        let pinned = resolve_pinned_descriptor(&first, &routine.routine_id).unwrap();
        let caller = UserId::new("alice");
        pinned.require_execute(&first, &caller, Role::User).unwrap();
        assert!(pinned.require_execute(&second, &caller, Role::User).is_err());
        let local = resolve_pinned_descriptor(&second, &routine.routine_id).unwrap();
        assert!(local.require_execute(&second, &caller, Role::User).is_err());
        local.require_execute(&second, &caller, Role::Service).unwrap();
    }

    #[test]
    fn execute_denied_before_enter_for_user_without_grant() {
        let stores = stores();
        let routine = routine();
        stores.upsert_routine(routine.clone()).unwrap();
        let err =
            require_execute(&stores, &routine, &UserId::new("alice"), Role::User).unwrap_err();
        assert_eq!(
            err.function_error_code(),
            Some(kalamdb_functions::FunctionErrorCode::ExecuteDenied)
        );
    }

    #[test]
    fn anonymous_denied_by_default() {
        let stores = stores();
        let routine = routine();
        stores.upsert_routine(routine.clone()).unwrap();
        stores.upsert_grant(grant(&routine, RoutineGrantee::Public)).unwrap();
        let err =
            require_execute(&stores, &routine, &UserId::new("anon"), Role::Anonymous).unwrap_err();
        assert_eq!(
            err.function_error_code(),
            Some(kalamdb_functions::FunctionErrorCode::AuthenticationRequired)
        );
    }

    #[test]
    fn explicit_anonymous_grant_allows_execute() {
        let stores = stores();
        let routine = routine();
        stores.upsert_routine(routine.clone()).unwrap();
        stores.upsert_grant(grant(&routine, RoutineGrantee::Anonymous)).unwrap();
        require_execute(&stores, &routine, &UserId::new("anon"), Role::Anonymous).unwrap();
    }

    #[test]
    fn public_grant_does_not_match_anonymous() {
        let stores = stores();
        let routine = routine();
        stores.upsert_routine(routine.clone()).unwrap();
        stores.upsert_grant(grant(&routine, RoutineGrantee::Public)).unwrap();
        require_execute(&stores, &routine, &UserId::new("alice"), Role::User).unwrap();
        let err =
            require_execute(&stores, &routine, &UserId::new("anon"), Role::Anonymous).unwrap_err();
        assert!(err.function_error_code().is_some());
    }
}
