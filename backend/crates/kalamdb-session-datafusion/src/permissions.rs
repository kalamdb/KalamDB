use datafusion::{
    catalog::Session,
    error::{DataFusionError, Result as DataFusionResult},
    execution::context::SessionState,
};
use kalamdb_commons::{
    models::{ReadContext, Role, SchemaId, TableId, TableName, UserId},
    schemas::TableDefinition,
};
use kalamdb_session::{
    can_access_system_table, can_access_user_table, can_write_user_table, SessionError,
};

use crate::context::SessionUserContext;

#[inline]
pub fn session_error_to_datafusion(err: SessionError) -> DataFusionError {
    DataFusionError::Plan(err.to_string())
}

pub fn extract_session_context(session: &dyn Session) -> Result<&SessionUserContext, SessionError> {
    session
        .as_any()
        .downcast_ref::<SessionState>()
        .ok_or(SessionError::InvalidSessionState("Expected SessionState".to_string()))?
        .config()
        .options()
        .extensions
        .get::<SessionUserContext>()
        .ok_or(SessionError::SessionContextNotFound)
}

pub fn extract_user_role(session: &dyn Session) -> Role {
    extract_session_context(session).map(|ctx| ctx.role).unwrap_or(Role::User)
}

pub fn extract_user_id(session: &dyn Session) -> UserId {
    extract_session_context(session)
        .map(|ctx| ctx.user_id.clone())
        .unwrap_or_else(|_| UserId::anonymous())
}

pub fn extract_user_context(session: &dyn Session) -> Result<(&UserId, Role), SessionError> {
    let ctx = extract_session_context(session)?;
    Ok((&ctx.user_id, ctx.role))
}

pub fn extract_full_user_context(
    session: &dyn Session,
) -> Result<(&UserId, Role, ReadContext), SessionError> {
    let ctx = extract_session_context(session)?;
    Ok((&ctx.user_id, ctx.role, ctx.read_context))
}

fn access_denied(
    namespace_id: SchemaId,
    table_name: TableName,
    role: Role,
    reason: &'static str,
) -> SessionError {
    SessionError::AccessDenied {
        namespace_id,
        table_name,
        role,
        reason: reason.to_string(),
    }
}

fn deny_table(table_id: &TableId, role: Role, reason: &'static str) -> SessionError {
    access_denied(table_id.namespace_id().clone(), table_id.table_name().clone(), role, reason)
}

pub fn check_system_table_access(
    session: &dyn Session,
    table_id: &TableId,
) -> Result<(), SessionError> {
    let role = extract_user_role(session);
    if can_access_system_table(role) {
        Ok(())
    } else {
        Err(deny_table(table_id, role, "System tables require 'dba' or 'system' role."))
    }
}

pub const PARTITION_USER_REQUIRED: &str =
    "permission denied: USER and STREAM table access requires a selected user on PGWire";

pub fn missing_partition_user(session: &dyn Session) -> bool {
    extract_session_context(session).is_ok_and(|context| context.missing_partition_user)
}

pub fn check_user_table_access(
    session: &dyn Session,
    table_id: &TableId,
) -> Result<(), SessionError> {
    let role = extract_user_role(session);
    if missing_partition_user(session) {
        Err(deny_table(table_id, role, PARTITION_USER_REQUIRED))
    } else if can_access_user_table(role) {
        Ok(())
    } else {
        Err(deny_table(table_id, role, "User tables require user/service or admin role"))
    }
}

pub fn check_user_table_write_access(
    session: &dyn Session,
    table_id: &TableId,
) -> Result<(), SessionError> {
    let role = extract_user_role(session);
    if missing_partition_user(session) {
        Err(deny_table(table_id, role, PARTITION_USER_REQUIRED))
    } else if can_write_user_table(role) {
        Ok(())
    } else {
        Err(deny_table(
            table_id,
            role,
            "User table write denied due to insufficient privileges.",
        ))
    }
}

fn check_shared_table_role(
    session: &dyn Session,
    table_def: &TableDefinition,
    reason: &'static str,
) -> Result<(), SessionError> {
    let role = extract_user_role(session);
    if matches!(role, Role::Anonymous) {
        Err(access_denied(
            table_def.namespace_id.clone(),
            table_def.table_name.clone(),
            role,
            reason,
        ))
    } else {
        Ok(())
    }
}

pub fn check_shared_table_access(
    session: &dyn Session,
    table_def: &TableDefinition,
) -> Result<(), SessionError> {
    check_shared_table_role(session, table_def, "Anonymous shared-table access is denied")
}

pub fn check_shared_table_write_access(
    session: &dyn Session,
    table_def: &TableDefinition,
) -> Result<(), SessionError> {
    check_shared_table_role(session, table_def, "Anonymous shared-table writes are denied")
}

pub fn check_system_table_access_by_name(
    session: &dyn Session,
    namespace_id: &SchemaId,
    table_name: &TableName,
) -> Result<(), SessionError> {
    let table_id = TableId::new(namespace_id.clone(), table_name.clone());
    check_system_table_access(session, &table_id)
}

pub struct PermissionChecker;

impl PermissionChecker {
    pub fn check_system_table(session: &dyn Session, table_id: &TableId) -> DataFusionResult<()> {
        check_system_table_access(session, table_id).map_err(session_error_to_datafusion)
    }

    pub fn check_user_table(session: &dyn Session, table_id: &TableId) -> DataFusionResult<()> {
        check_user_table_access(session, table_id).map_err(session_error_to_datafusion)
    }

    pub fn check_shared_table(
        session: &dyn Session,
        table_def: &TableDefinition,
    ) -> DataFusionResult<()> {
        check_shared_table_access(session, table_def).map_err(session_error_to_datafusion)
    }

    pub fn check_shared_table_write(
        session: &dyn Session,
        table_def: &TableDefinition,
    ) -> DataFusionResult<()> {
        check_shared_table_write_access(session, table_def).map_err(session_error_to_datafusion)
    }

    pub fn check_user_table_write(
        session: &dyn Session,
        table_id: &TableId,
    ) -> DataFusionResult<()> {
        check_user_table_write_access(session, table_id).map_err(session_error_to_datafusion)
    }

    #[inline]
    pub fn is_admin(session: &dyn Session) -> bool {
        matches!(extract_user_role(session), Role::System | Role::Dba)
    }

    #[inline]
    pub fn get_role(session: &dyn Session) -> Role {
        extract_user_role(session)
    }

    #[inline]
    pub fn get_user_id(session: &dyn Session) -> UserId {
        extract_user_id(session)
    }
}
