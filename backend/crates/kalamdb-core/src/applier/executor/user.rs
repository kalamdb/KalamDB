//! User Executor - CREATE/ALTER/DROP USER operations
//!
//! This is the SINGLE place where user mutations happen.
//! All methods use spawn_blocking to avoid blocking the tokio runtime
//! with synchronous RocksDB calls.

use std::sync::Arc;

use kalamdb_commons::models::UserId;
use kalamdb_system::User;

use crate::{
    app_context::AppContext,
    applier::{executor::utils::run_blocking_applier, ApplierError},
};

/// Executor for user management operations
pub struct UserExecutor {
    app_context: Arc<AppContext>,
}

impl UserExecutor {
    pub fn new(app_context: Arc<AppContext>) -> Self {
        Self { app_context }
    }

    /// Execute CREATE USER
    pub async fn create_user(&self, user: &User) -> Result<String, ApplierError> {
        log::debug!("CommandExecutorImpl: Creating user {}", user.user_id);
        let app_context = self.app_context.clone();
        let user = user.clone();
        let user_id = user.user_id.clone();
        let result =
            run_blocking_applier(move || {
                app_context.system_tables().users().create_user(user).map_err(|e| {
                    ApplierError::Execution(format!("Failed to create user: {}", e))
                })?;
                Ok(format!("User {} created successfully", user_id))
            })
            .await?;
        Ok(result)
    }

    /// Execute ALTER USER (update)
    pub async fn update_user(&self, user: &User) -> Result<String, ApplierError> {
        log::debug!("CommandExecutorImpl: Updating user {}", user.user_id);
        let app_context = self.app_context.clone();
        let user = user.clone();
        let user_id = user.user_id.clone();
        let result =
            run_blocking_applier(move || {
                app_context.system_tables().users().update_user(user).map_err(|e| {
                    ApplierError::Execution(format!("Failed to update user: {}", e))
                })?;
                Ok(format!("User {} updated successfully", user_id))
            })
            .await?;
        Ok(result)
    }

    /// Execute DROP USER (soft delete)
    ///
    /// Note: The deleted_at timestamp is set internally by delete_user
    pub async fn delete_user(&self, user_id: &UserId) -> Result<String, ApplierError> {
        log::debug!("CommandExecutorImpl: Deleting user {}", user_id);
        let app_context = self.app_context.clone();
        let user_id = user_id.clone();
        let result =
            run_blocking_applier(move || {
                app_context.system_tables().users().delete_user(&user_id).map_err(|e| {
                    ApplierError::Execution(format!("Failed to delete user: {}", e))
                })?;
                Ok(format!("User {} deleted successfully", user_id))
            })
            .await?;
        Ok(result)
    }

    /// Record user login timestamp
    pub async fn record_login(
        &self,
        user_id: &UserId,
        logged_in_at: i64,
    ) -> Result<String, ApplierError> {
        log::debug!("CommandExecutorImpl: Recording login for user {}", user_id);
        let app_context = self.app_context.clone();
        let user_id = user_id.clone();
        let result = run_blocking_applier(move || {
            if app_context
                .system_tables()
                .users()
                .record_login(&user_id, logged_in_at)
                .map_err(|e| {
                    ApplierError::Execution(format!("Failed to update user login: {}", e))
                })?
            {
                return Ok(format!("Login recorded for user {}", user_id));
            }
            Ok(format!("User {} not found for login recording", user_id))
        })
        .await?;
        Ok(result)
    }

    /// Set user lock status
    pub async fn set_user_locked(
        &self,
        user_id: &UserId,
        locked_until: Option<i64>,
    ) -> Result<String, ApplierError> {
        log::debug!(
            "CommandExecutorImpl: Setting user {} locked until {:?}",
            user_id,
            locked_until
        );
        let app_context = self.app_context.clone();
        let user_id = user_id.clone();
        let result = run_blocking_applier(move || {
            if app_context
                .system_tables()
                .users()
                .set_user_locked(&user_id, locked_until)
                .map_err(|e| {
                    ApplierError::Execution(format!("Failed to update user lock: {}", e))
                })?
            {
                if let Some(until) = locked_until {
                    return Ok(format!("User {} locked until {}", user_id, until));
                } else {
                    return Ok(format!("User {} unlocked", user_id));
                }
            }
            Ok(format!("User {} not found for lock update", user_id))
        })
        .await?;
        Ok(result)
    }
}
