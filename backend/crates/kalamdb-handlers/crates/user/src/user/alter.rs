//! Typed handler for ALTER USER statement

use std::sync::Arc;

use kalamdb_auth::security::password::{
    hash_password, validate_password_characters, validate_password_with_policy, PasswordPolicy,
};
use kalamdb_commons::{AuthType, UserId};
use kalamdb_core::{
    app_context::AppContext,
    error::KalamDbError,
    sql::{
        context::{ExecutionContext, ExecutionResult, ScalarValue},
        executor::handlers::TypedStatementHandler,
    },
};
use kalamdb_sql::ddl::{AlterUserStatement, UserModification};
use kalamdb_system::Role;
use kalamdb_system::{providers::users::models::OidcLink, AuthData};

use crate::helpers::async_blocking::run_blocking;

/// Handler for ALTER USER
pub struct AlterUserHandler {
    app_context: Arc<AppContext>,
    enforce_complexity: bool,
}

impl AlterUserHandler {
    pub fn new(app_context: Arc<AppContext>, enforce_complexity: bool) -> Self {
        Self {
            app_context,
            enforce_complexity,
        }
    }
}

impl TypedStatementHandler<AlterUserStatement> for AlterUserHandler {
    async fn execute(
        &self,
        statement: AlterUserStatement,
        _params: Vec<ScalarValue>,
        context: &ExecutionContext,
    ) -> Result<ExecutionResult, KalamDbError> {
        let app_ctx = self.app_context.clone();
        let user_id = UserId::try_new(statement.username.clone())
            .map_err(|e| KalamDbError::InvalidOperation(e.to_string()))?;
        let existing =
            run_blocking(move || app_ctx.system_tables().users().get_user_by_id(&user_id))
                .await?
                .ok_or_else(|| {
                    KalamDbError::NotFound(format!("User '{}' not found", statement.username))
                })?;

        let mut updated = existing.clone();

        match statement.modification {
            UserModification::SetOidc(ref payload) => {
                let settings = &self.app_context.config().auth.oidc;
                if !context.is_admin()
                    || !settings.enabled
                    || !settings.mapped_user_ids
                    || settings.auto_provision
                    || existing.auth_type != AuthType::Oidc
                    || existing.role != Role::User
                    || existing.deleted_at.is_some()
                    || existing.user_id.is_admin()
                {
                    return Err(KalamDbError::Unauthorized(
                        "Only administrators can bind mapped ordinary users".into(),
                    ));
                }
                let invalid = || {
                    KalamDbError::InvalidOperation(
                        "Expected a positive revision and nonempty configured OIDC links".into(),
                    )
                };
                let mut input: serde_json::Value =
                    serde_json::from_str(payload).map_err(|_| invalid())?;
                let revision = input["revision"].as_u64().filter(|n| *n > 0).ok_or_else(invalid)?;
                if input.as_object().map(|obj| obj.len()) != Some(2) {
                    return Err(invalid());
                }
                let links: Vec<OidcLink> =
                    serde_json::from_value(input["links"].take()).map_err(|_| invalid())?;
                if links.iter().any(|link| {
                    link.subject.trim().is_empty()
                        || (settings.issuer_str() != Some(link.issuer.as_str())
                            && !settings.additional_issuers.contains_key(&link.issuer))
                }) {
                    return Err(invalid());
                }
                let mut links = links.into_iter();
                let first = links.next().ok_or_else(invalid)?;
                let mut data = AuthData::new(first.issuer, first.subject);
                data.links = links.collect();
                data.binding_revision = revision;
                let previous = existing.auth_data.as_ref().ok_or_else(invalid)?;
                if previous.binding_revision == revision
                    && previous.identities().eq(data.identities())
                {
                    return Ok(ExecutionResult::Success {
                        message: "OIDC binding already applied".into(),
                    });
                }
                if previous.binding_revision >= revision {
                    return Err(KalamDbError::InvalidOperation(
                        "Stale OIDC binding revision".into(),
                    ));
                }
                updated.auth_data = Some(data);
            },
            UserModification::SetPassword(ref new_pw) => {
                // Self-service allowed: user modifying own password
                let is_self = context.user_id().as_str() == updated.user_id.as_str();
                if !is_self && !context.is_admin() {
                    return Err(KalamDbError::Unauthorized(
                        "Only admins can change other users' passwords".to_string(),
                    ));
                }
                let enforce_complexity = self.enforce_complexity
                    || self.app_context.config().auth.local.enforce_password_complexity;

                if enforce_complexity {
                    let policy = PasswordPolicy::default().with_enforced_complexity(true);
                    validate_password_with_policy(new_pw, &policy)
                        .map_err(|e| KalamDbError::InvalidOperation(e.to_string()))?;
                } else {
                    validate_password_characters(new_pw)
                        .map_err(|e| KalamDbError::InvalidOperation(e.to_string()))?;
                }
                updated.password_hash =
                    hash_password(new_pw, Some(self.app_context.config().auth.local.bcrypt_cost))
                        .await
                        .map_err(|e| {
                            KalamDbError::InvalidOperation(format!("Password hash error: {}", e))
                        })?;
            },
            UserModification::SetRole(new_role) => {
                if updated.user_id.is_admin() {
                    return Err(KalamDbError::InvalidOperation(
                        "Root user role cannot be changed".to_string(),
                    ));
                }
                if !context.is_admin() {
                    return Err(KalamDbError::Unauthorized(
                        "Only admins can change roles".to_string(),
                    ));
                }
                if context.user_role() == Role::Dba && new_role == Role::System {
                    return Err(KalamDbError::Unauthorized(
                        "DBA cannot grant System role".to_string(),
                    ));
                }
                updated.role = new_role;
            },
            UserModification::SetEmail(ref new_email) => {
                let is_self = context.user_id().as_str() == updated.user_id.as_str();
                if !is_self && !context.is_admin() {
                    return Err(KalamDbError::Unauthorized(
                        "Only admins can update other users' emails".to_string(),
                    ));
                }
                updated.email = Some(new_email.clone());
            },
            UserModification::SetStorageMode(new_storage_mode) => {
                updated.storage_mode = new_storage_mode;
            },
            UserModification::SetStorageId(ref new_storage_id) => {
                if let Some(storage_id) = new_storage_id {
                    let app_ctx = self.app_context.clone();
                    let storage_lookup_id = storage_id.clone();
                    let storage = run_blocking(move || {
                        app_ctx.system_tables().storages().get_storage_by_id(&storage_lookup_id)
                    })
                    .await?;

                    if storage.is_none() {
                        return Err(KalamDbError::InvalidOperation(format!(
                            "Storage '{}' does not exist",
                            storage_id.as_str()
                        )));
                    }
                }

                updated.storage_id = new_storage_id.clone();
            },
        }

        updated.updated_at = chrono::Utc::now().timestamp_millis();

        // Delegate to unified applier (handles standalone vs cluster internally)
        self.app_context
            .applier()
            .update_user(updated)
            .await
            .map_err(|e| KalamDbError::ExecutionError(format!("ALTER USER failed: {}", e)))?;

        // Log DDL operation (with password redaction)
        use crate::helpers::audit;
        let audit_entry = audit::log_ddl_operation(
            context,
            "ALTER",
            "USER",
            &statement.username,
            Some(format!("Modification: {}", statement.modification.display_for_audit())),
            None,
        );
        audit::persist_audit_entry(&self.app_context, &audit_entry).await?;

        Ok(ExecutionResult::Success {
            message: format!("User '{}' updated", statement.username),
        })
    }

    async fn check_authorization(
        &self,
        _statement: &AlterUserStatement,
        context: &ExecutionContext,
    ) -> Result<(), KalamDbError> {
        if !context.is_admin() {
            return Err(KalamDbError::Unauthorized(
                "ALTER USER requires DBA or System role".to_string(),
            ));
        }
        Ok(())
    }
}
