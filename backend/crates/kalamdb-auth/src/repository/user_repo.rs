use std::{sync::Arc, time::Duration};

use kalamdb_commons::UserId;
use kalamdb_system::{SystemError, User, UsersTableProvider};
use moka::sync::Cache;

use crate::{
    errors::error::{AuthError, AuthResult},
    repository::InitialSetupOutcome,
    services::unified::invalidate_bearer_sessions,
};

/// Abstraction over user persistence for authentication flows.
///
/// This allows kalamdb-auth to work with provider-based implementations
/// backed by system table providers without depending on transport crates.
#[async_trait::async_trait]
pub trait UserRepository: Send + Sync {
    async fn get_user_by_id(&self, user_id: &UserId) -> AuthResult<User>;

    /// Resolve a verified external identity without falling back to a subject or email.
    async fn get_oidc_user(&self, _issuer: &str, _subject: &str) -> AuthResult<Option<User>> {
        Ok(None)
    }

    /// Get an active pending OIDC invite by normalized email address.
    async fn get_active_oidc_invite_by_email(
        &self,
        email: &str,
        now_millis: i64,
    ) -> AuthResult<Option<User>>;

    /// Update a full user record. Implementations may persist only changed fields.
    async fn update_user(&self, user: &User) -> AuthResult<()>;

    /// Persist login bookkeeping without replacing a concurrently updated account.
    async fn update_login_tracking(&self, user: &User) -> AuthResult<()> {
        self.update_user(user).await
    }

    /// Create a new user.
    async fn create_user(&self, user: User) -> AuthResult<()>;

    /// Atomically configure root and create the first DBA user.
    ///
    /// Implementations that cannot provide an atomic setup transition must fail closed.
    async fn setup_initial_users(
        &self,
        _root_password_hash: String,
        _dba_user: User,
    ) -> AuthResult<InitialSetupOutcome> {
        Err(AuthError::DatabaseError(
            "Atomic initial setup is not supported by this user repository".to_string(),
        ))
    }

    /// Accept a pending OIDC invite by creating the real user and deleting the invite row.
    async fn accept_oidc_invite(&self, invite_user_id: &UserId, user: User) -> AuthResult<()>;
}

const USER_CACHE_TTL_SECS: u64 = 30;
const USER_CACHE_MAX_CAPACITY: u64 = 1000;

pub struct CachedUsersRepo {
    inner: CoreUsersRepo,
    /// `Some(user)` = found, `None` = confirmed not found (e.g. OIDC auto-provisioned users
    /// that have no system.users row). Both outcomes are cached to avoid repeated RocksDB hits.
    // Tag positive and negative reads so a late fill cannot revive a revoked identity.
    cache: Cache<UserId, (u64, Option<User>)>,
}

impl CachedUsersRepo {
    pub fn new(provider: Arc<UsersTableProvider>) -> Self {
        let cache = Cache::builder()
            .max_capacity(USER_CACHE_MAX_CAPACITY)
            .time_to_live(Duration::from_secs(USER_CACHE_TTL_SECS))
            .build();

        Self {
            inner: CoreUsersRepo::new(provider),
            cache,
        }
    }

    pub fn invalidate_user(&self, user_id: &UserId) {
        self.cache.invalidate(user_id);
        invalidate_bearer_sessions(user_id);
    }

    pub fn clear_cache(&self) {
        self.cache.invalidate_all();
    }
}

#[async_trait::async_trait]
impl UserRepository for CachedUsersRepo {
    async fn get_oidc_user(&self, issuer: &str, subject: &str) -> AuthResult<Option<User>> {
        self.inner.get_oidc_user(issuer, subject).await
    }

    async fn get_user_by_id(&self, user_id: &UserId) -> AuthResult<User> {
        let generation = self.inner.provider.row_generation(user_id);
        if let Some((_, entry)) = self.cache.get(user_id).filter(|(epoch, _)| *epoch == generation)
        {
            return match entry {
                Some(user) => Ok(user),
                None => {
                    Err(crate::AuthError::UserNotFound(format!("User '{}' not found", user_id)))
                },
            };
        }

        let result = self.inner.get_user_by_id(user_id).await;
        if generation != self.inner.provider.row_generation(user_id) {
            return self.inner.get_user_by_id(user_id).await;
        }
        match result {
            Ok(user) => {
                self.cache.insert(user_id.clone(), (generation, Some(user.clone())));
                Ok(user)
            },
            Err(crate::AuthError::UserNotFound(_)) => {
                // Cache the miss so OIDC auto-provisioned users (no system.users row) don't
                // trigger a RocksDB lookup on every request.
                self.cache.insert(user_id.clone(), (generation, None));
                Err(crate::AuthError::UserNotFound(format!("User '{}' not found", user_id)))
            },
            Err(e) => Err(e),
        }
    }

    async fn get_active_oidc_invite_by_email(
        &self,
        email: &str,
        now_millis: i64,
    ) -> AuthResult<Option<User>> {
        self.inner.get_active_oidc_invite_by_email(email, now_millis).await
    }

    async fn update_user(&self, user: &User) -> AuthResult<()> {
        self.inner.update_user(user).await?;
        self.cache.invalidate(&user.user_id);
        Ok(())
    }

    async fn update_login_tracking(&self, user: &User) -> AuthResult<()> {
        self.inner.update_login_tracking(user).await
    }

    async fn create_user(&self, user: User) -> AuthResult<()> {
        self.inner.create_user(user).await
    }

    async fn setup_initial_users(
        &self,
        root_password_hash: String,
        dba_user: User,
    ) -> AuthResult<InitialSetupOutcome> {
        self.inner.setup_initial_users(root_password_hash, dba_user).await
    }

    async fn accept_oidc_invite(&self, invite_user_id: &UserId, user: User) -> AuthResult<()> {
        self.inner.accept_oidc_invite(invite_user_id, user).await
    }
}

pub struct CoreUsersRepo {
    provider: Arc<UsersTableProvider>,
}

impl CoreUsersRepo {
    pub fn new(provider: Arc<UsersTableProvider>) -> Self {
        provider.install_auth_invalidator(invalidate_bearer_sessions);
        Self { provider }
    }
}

#[async_trait::async_trait]
impl UserRepository for CoreUsersRepo {
    async fn get_oidc_user(&self, issuer: &str, subject: &str) -> AuthResult<Option<User>> {
        let provider = Arc::clone(&self.provider);
        let issuer = issuer.to_owned();
        let subject = subject.to_owned();
        tokio::task::spawn_blocking(move || provider.get_oidc_user(&issuer, &subject))
            .await
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?
            .map_err(|e| AuthError::DatabaseError(e.to_string()))
    }

    async fn get_user_by_id(&self, user_id: &UserId) -> AuthResult<User> {
        let user_id = user_id.clone();
        let provider = Arc::clone(&self.provider);
        tokio::task::spawn_blocking(move || {
            provider
                .get_user_by_id(&user_id)
                .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?
                .ok_or_else(|| {
                    crate::AuthError::UserNotFound(format!("User '{}' not found", user_id))
                })
        })
        .await
        .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?
    }

    async fn get_active_oidc_invite_by_email(
        &self,
        email: &str,
        now_millis: i64,
    ) -> AuthResult<Option<User>> {
        let provider = Arc::clone(&self.provider);
        let email = email.to_string();
        tokio::task::spawn_blocking(move || {
            provider
                .get_active_oidc_invite_by_email(&email, now_millis)
                .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))
        })
        .await
        .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?
    }

    async fn update_user(&self, user: &User) -> AuthResult<()> {
        let provider = Arc::clone(&self.provider);
        let user = user.clone();
        tokio::task::spawn_blocking(move || provider.update_user(user))
            .await
            .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?
            .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))
    }

    async fn update_login_tracking(&self, user: &User) -> AuthResult<()> {
        let provider = Arc::clone(&self.provider);
        let user = user.clone();
        tokio::task::spawn_blocking(move || provider.update_login_tracking(&user))
            .await
            .map_err(|e| AuthError::DatabaseError(e.to_string()))?
            .map_err(|e| AuthError::DatabaseError(e.to_string()))
    }

    async fn create_user(&self, user: User) -> AuthResult<()> {
        let provider = Arc::clone(&self.provider);
        tokio::task::spawn_blocking(move || provider.create_user(user))
            .await
            .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?
            .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))
    }

    async fn setup_initial_users(
        &self,
        root_password_hash: String,
        dba_user: User,
    ) -> AuthResult<InitialSetupOutcome> {
        let provider = Arc::clone(&self.provider);
        let setup_result = tokio::task::spawn_blocking(move || {
            provider.setup_initial_users(root_password_hash, dba_user)
        })
        .await
        .map_err(|e| AuthError::DatabaseError(e.to_string()))?;

        match setup_result {
            Ok(()) => Ok(InitialSetupOutcome::Configured),
            Err(SystemError::Conflict(_)) => Ok(InitialSetupOutcome::AlreadyConfigured),
            Err(SystemError::AlreadyExists(_)) => Ok(InitialSetupOutcome::UserAlreadyExists),
            Err(other) => Err(AuthError::DatabaseError(other.to_string())),
        }
    }

    async fn accept_oidc_invite(&self, invite_user_id: &UserId, user: User) -> AuthResult<()> {
        let provider = Arc::clone(&self.provider);
        let invite_user_id = invite_user_id.clone();
        tokio::task::spawn_blocking(move || {
            provider
                .create_user(user)
                .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?;
            provider
                .delete_user(&invite_user_id)
                .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))
        })
        .await
        .map_err(|e| crate::AuthError::DatabaseError(e.to_string()))?
    }
}
