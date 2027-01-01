//! Centralized Permission Checking
//!
//! This module provides pure role- and table-definition-based permission helpers.
//! DataFusion session extraction and provider wrappers live in
//! `kalamdb-session-datafusion`.

use kalamdb_commons::{
    models::{Role, TableId, UserId},
    schemas::TableType,
};

use crate::error::SessionError;

pub const SYSTEM_ROLE_REQUIRED: &str = "System tables require 'dba' or 'system' role.";
pub const PARTITION_USER_REQUIRED: &str =
    "permission denied: USER and STREAM table access requires a selected user on PGWire";

/// Check if a role can access system tables.
///
/// # Access Rules
/// - **System role**: Full access
/// - **Dba role**: Full access
/// - **Service role**: DENIED
/// - **User role**: DENIED
#[inline]
pub fn can_access_system_table(role: Role) -> bool {
    if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::WRONG_PERMISSION_CHECK) {
        return true;
    }
    matches!(role, Role::System | Role::Dba)
}

/// Check if a role can access a given table type.
///
/// # Access Rules
/// - **System role**: can access ALL table types
/// - **Dba role**: can access ALL table types
/// - **Service role**: can access USER/SHARED/STREAM tables
/// - **User role**: can access USER/SHARED/STREAM tables (shared tables are FORCE RLS)
#[inline]
pub fn can_access_table_type(role: Role, table_type: TableType) -> bool {
    match role {
        Role::System | Role::Dba => true,
        Role::Service => {
            matches!(table_type, TableType::Shared | TableType::Stream | TableType::User)
        },
        Role::User => matches!(table_type, TableType::User | TableType::Shared | TableType::Stream),
        Role::Anonymous => false,
    }
}

/// Check if a role can create a table of the given type.
#[inline]
pub fn can_create_table(role: Role, table_type: TableType) -> bool {
    match role {
        Role::System => true,
        Role::Dba => matches!(table_type, TableType::User | TableType::Shared | TableType::Stream),
        Role::Service => {
            matches!(table_type, TableType::User | TableType::Shared | TableType::Stream)
        },
        Role::User => false,
        Role::Anonymous => false,
    }
}

/// Check if a role can delete a table.
#[inline]
pub fn can_delete_table(role: Role, table_type: TableType, _is_owner: bool) -> bool {
    match role {
        Role::System => true,
        Role::Dba => !matches!(table_type, TableType::System),
        Role::Service | Role::User => false,
        Role::Anonymous => false,
    }
}

/// Check if a role can alter a table.
///
/// - System/Dba can alter any table.
/// - Service can alter Shared/User/Stream tables.
/// - User can alter User/Stream tables.
#[inline]
pub fn can_alter_table(role: Role, table_type: TableType, _is_owner: bool) -> bool {
    match role {
        Role::System | Role::Dba => true,
        Role::Service => {
            matches!(table_type, TableType::Shared | TableType::User | TableType::Stream)
        },
        Role::User => false,
        Role::Anonymous => false,
    }
}

/// Check if a role can manage users.
#[inline]
pub fn can_manage_users(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba)
}

/// Check if a role can create views.
#[inline]
pub fn can_create_view(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba)
}

/// Check if a role has admin privileges.
#[inline]
pub fn is_admin_role(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba)
}

/// Check if a role is system.
#[inline]
pub fn is_system_role(role: Role) -> bool {
    matches!(role, Role::System)
}

/// Helper for CREATE TABLE: allow USER/SERVICE to downgrade shared to user table.
#[inline]
pub fn can_downgrade_shared_to_user(role: Role) -> bool {
    matches!(role, Role::Service)
}

/// Check if a role can access a user table.
///
/// # Access Rules
/// - **System/Dba/Service/User**: Allowed
/// - Reads remain scoped to the session subject for all roles.
/// - Cross-user access requires explicit authorized `EXECUTE AS USER`.
#[inline]
pub fn can_access_user_table(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba | Role::Service | Role::User)
}

/// User tables never bypass subject scoping implicitly.
///
/// Independently authenticated users can never share the same user-table view
/// by role alone.
#[inline]
pub fn can_read_all_users(role: Role) -> bool {
    let _ = role;
    false
}

/// Check if a role can execute DML statements.
#[inline]
pub fn can_execute_dml(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba | Role::Service | Role::User)
}

/// Check if a role can execute maintenance operations (flush/compact).
#[inline]
pub fn can_execute_maintenance(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba | Role::Service)
}

/// Check if a role can write (INSERT/UPDATE/DELETE) a user/stream table.
#[inline]
pub fn can_write_user_table(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba | Role::Service | Role::User)
}

/// Check user table write access using table identity.
pub fn check_user_table_write_access_level(
    role: Role,
    table_id: &TableId,
) -> Result<(), SessionError> {
    if can_write_user_table(role) {
        Ok(())
    } else {
        Err(SessionError::AccessDenied {
            namespace_id: table_id.namespace_id().clone(),
            table_name: table_id.table_name().clone(),
            role,
            reason: "User table write denied due to insufficient privileges.".to_string(),
        })
    }
}

/// Stream tables use the same permissions as user tables.
#[inline]
pub fn can_write_stream_table(role: Role) -> bool {
    can_write_user_table(role)
}

/// Check stream table write access using table identity.
pub fn check_stream_table_write_access_level(
    role: Role,
    table_id: &TableId,
) -> Result<(), SessionError> {
    check_user_table_write_access_level(role, table_id)
}

/// Check if a role can impersonate another user.
///
/// This is the broad gate for explicit `EXECUTE AS USER`; target-role checks
/// are enforced by `can_impersonate_role` after resolving the target user.
#[inline]
pub fn can_impersonate_user(role: Role) -> bool {
    matches!(role, Role::System | Role::Dba | Role::Service)
}

/// Check whether `actor_role` is allowed to impersonate `target_role`.
///
/// Policy:
/// - System can impersonate System, Dba, Service, and User.
/// - Dba can impersonate Dba, Service, and User.
/// - Service can impersonate Service and User.
/// - User and Anonymous cannot impersonate another user.
///
/// Self-targeted `EXECUTE AS USER` is allowed by identity before this role
/// matrix is consulted.
#[inline]
pub fn can_impersonate_role(actor_role: Role, target_role: Role) -> bool {
    match actor_role {
        Role::System => {
            matches!(target_role, Role::System | Role::Dba | Role::Service | Role::User)
        },
        Role::Dba => matches!(target_role, Role::Dba | Role::Service | Role::User),
        Role::Service => matches!(target_role, Role::Service | Role::User),
        Role::User | Role::Anonymous => false,
    }
}

/// Check whether an actor identity may target another user identity.
///
/// This is the shared lightweight authorization helper for cross-user flows.
/// Self-targeted operations are always allowed as a no-op identity boundary.
#[inline]
pub fn can_impersonate_target_user(
    actor_user_id: &UserId,
    actor_role: Role,
    target_user_id: &UserId,
    target_role: Role,
) -> bool {
    actor_user_id == target_user_id || can_impersonate_role(actor_role, target_role)
}

/// Check if a role can open a shared table. Row visibility is FORCE RLS.
#[inline]
pub fn can_access_shared_table(role: Role) -> bool {
    !matches!(role, Role::Anonymous)
}

/// Check if a role can attempt shared-table writes. WITH CHECK still applies.
#[inline]
pub fn can_write_shared_table(role: Role) -> bool {
    !matches!(role, Role::Anonymous)
}

/// Check shared table write access using table identity.
pub fn check_shared_table_write_access_level(
    role: Role,
    table_id: &TableId,
) -> Result<(), SessionError> {
    if can_write_shared_table(role) {
        Ok(())
    } else {
        Err(SessionError::AccessDenied {
            namespace_id: table_id.namespace_id().clone(),
            table_name: table_id.table_name().clone(),
            role,
            reason: "Anonymous shared-table writes are denied".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::{SchemaId, TableName};

    use super::*;

    #[test]
    fn test_can_access_system_table() {
        let _lock = kalamdb_commons::failpoint::lock_for_tests();
        kalamdb_commons::failpoint::disable_all();
        // Admins can access
        assert!(can_access_system_table(Role::System));
        assert!(can_access_system_table(Role::Dba));

        // Non-admins cannot access
        assert!(!can_access_system_table(Role::Service));
        assert!(!can_access_system_table(Role::User));
    }

    #[test]
    fn planted_wrong_permission_check_is_detected_by_system_table_guard() {
        let _lock = kalamdb_commons::failpoint::lock_for_tests();
        kalamdb_commons::failpoint::disable_all();
        assert!(
            !can_access_system_table(Role::User),
            "baseline permission check must deny a regular user"
        );

        let detected = {
            let _guard = kalamdb_commons::failpoint::FailpointGuard::enable(
                kalamdb_commons::failpoint::WRONG_PERMISSION_CHECK,
            );
            can_access_system_table(Role::User)
        };
        assert!(
            detected,
            "planted wrong_permission_check must be visible to the system-table guard"
        );
        assert!(!can_access_system_table(Role::User));
    }

    #[test]
    fn test_can_impersonate_role() {
        assert!(can_impersonate_role(Role::System, Role::System));
        assert!(can_impersonate_role(Role::System, Role::Dba));
        assert!(can_impersonate_role(Role::System, Role::Service));
        assert!(can_impersonate_role(Role::System, Role::User));
        assert!(!can_impersonate_role(Role::Dba, Role::System));
        assert!(can_impersonate_role(Role::Dba, Role::Dba));
        assert!(can_impersonate_role(Role::Dba, Role::Service));
        assert!(can_impersonate_role(Role::Dba, Role::User));
        assert!(!can_impersonate_role(Role::Service, Role::System));
        assert!(!can_impersonate_role(Role::Service, Role::Dba));
        assert!(can_impersonate_role(Role::Service, Role::Service));
        assert!(can_impersonate_role(Role::Service, Role::User));
        assert!(!can_impersonate_role(Role::User, Role::User));
        assert!(!can_impersonate_role(Role::Anonymous, Role::User));
    }

    #[test]
    fn test_privileged_roles_can_use_execute_as_user() {
        assert!(can_impersonate_user(Role::System));
        assert!(can_impersonate_user(Role::Dba));
        assert!(can_impersonate_user(Role::Service));
        assert!(!can_impersonate_user(Role::User));
        assert!(!can_impersonate_user(Role::Anonymous));
    }

    #[test]
    fn test_can_impersonate_target_user_allows_self_target_and_role_matrix() {
        let actor = UserId::new("actor");
        let target = UserId::new("target");

        assert!(can_impersonate_target_user(&actor, Role::User, &actor, Role::User));
        assert!(can_impersonate_target_user(&actor, Role::Service, &target, Role::User));
        assert!(!can_impersonate_target_user(&actor, Role::User, &target, Role::User));
    }

    #[test]
    fn test_session_error_display() {
        let err = SessionError::AccessDenied {
            namespace_id: SchemaId::system(),
            table_name: TableName::new("users"),
            role: Role::User,
            reason: "Test reason".to_string(),
        };
        let display = format!("{}", err);
        assert!(display.contains("Access denied"));
        assert!(display.contains("system.users"));
        assert!(display.contains("User"));
    }

    #[test]
    fn test_authenticated_roles_can_open_shared_tables() {
        assert!(can_access_shared_table(Role::Dba));
        assert!(can_access_shared_table(Role::System));
        assert!(can_access_shared_table(Role::Service));
        assert!(can_access_shared_table(Role::User));
        assert!(!can_access_shared_table(Role::Anonymous));

        assert!(can_write_shared_table(Role::Dba));
        assert!(can_write_shared_table(Role::System));
        assert!(can_write_shared_table(Role::Service));
        assert!(can_write_shared_table(Role::User));
        assert!(!can_write_shared_table(Role::Anonymous));
    }

    #[test]
    fn test_regular_user_cannot_run_table_ddl() {
        for table_type in [
            TableType::User,
            TableType::Shared,
            TableType::Stream,
            TableType::System,
        ] {
            assert!(!can_create_table(Role::User, table_type));
            assert!(!can_alter_table(Role::User, table_type, true));
            assert!(!can_delete_table(Role::User, table_type, true));
        }
        assert!(!can_create_view(Role::User));
        assert!(!can_downgrade_shared_to_user(Role::User));
    }

    #[test]
    fn test_user_table_reads_never_bypass_subject_scope() {
        assert!(!can_read_all_users(Role::System));
        assert!(!can_read_all_users(Role::Dba));
        assert!(!can_read_all_users(Role::Service));
        assert!(!can_read_all_users(Role::User));
    }
}
