//! System.users table provider
//!
//! This module provides a DataFusion TableProvider implementation for the system.users table.
//! Uses `IndexedEntityStore` for automatic secondary index management.
//!
//! ## Indexes
//!
//! The users table has two secondary indexes (managed automatically):
//!
//! 1. **UserRoleIndex** - Query users by role
//!    - Key: `{role}:{user_id}`
//!    - Enables: "All users with role 'admin'"

use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, OnceLock,
    },
};

use datafusion::arrow::array::RecordBatch;
use kalamdb_commons::{
    models::rows::SystemTableRow, websocket::ChangeNotification, AuthType, Role, TableType, UserId,
};
use kalamdb_store::{entity_store::EntityStore, IndexedEntityStore, StorageBackend};
use parking_lot::{Mutex, RwLock};

use super::users_indexes::create_users_indexes;

use crate::{
    error::{SystemError, SystemResultExt},
    providers::{keyed_provider::KeyedTableProvider, users::models::User},
    publish_live_table_change,
    system_row_mapper::{model_to_system_row, system_row_to_model},
    NotificationService, SystemTable,
};

type OidcOwners = HashMap<(String, String), UserId>;

/// Live fanout installed after the process notification service exists.
#[derive(Clone)]
struct DirectWriteNotifier {
    inner: Arc<
        std::sync::OnceLock<
            Arc<dyn NotificationService<Notification = ChangeNotification> + Send + Sync>,
        >,
    >,
}

impl std::fmt::Debug for DirectWriteNotifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("DirectWriteNotifier").finish_non_exhaustive()
    }
}

impl DirectWriteNotifier {
    fn new() -> Self {
        Self {
            inner: Arc::new(std::sync::OnceLock::new()),
        }
    }

    fn install(
        &self,
        service: Arc<dyn NotificationService<Notification = ChangeNotification> + Send + Sync>,
    ) {
        let _ = self.inner.set(service);
    }

    fn get(
        &self,
    ) -> Option<&(dyn NotificationService<Notification = ChangeNotification> + Send + Sync)> {
        self.inner.get().map(Arc::as_ref)
    }
}

/// Type alias for the indexed users store
pub type UsersStore = IndexedEntityStore<UserId, SystemTableRow>;

const USER_ROLE_INDEX: usize = 0;
const USER_EMAIL_INDEX: usize = 1;
const PRIVILEGED_ROLE_CACHE_INITIAL_CAPACITY: usize = 32;

/// System.users table provider using IndexedEntityStore for automatic index management.
///
/// All insert/update/delete operations automatically maintain secondary indexes
/// using RocksDB's atomic WriteBatch - no manual index management needed.
#[derive(Clone, Debug)]
pub struct UsersTableProvider {
    sql: KeyedTableProvider<UserId, SystemTableRow>,
    privileged_roles: Arc<RwLock<HashMap<UserId, Role>>>,
    user_write_lock: Arc<Mutex<()>>,
    auth_invalidator: Arc<OnceLock<fn(&UserId)>>,
    auth_generation: Arc<AtomicU64>,
    // Fixed stripes bound memory even for lookups of nonexistent identities.
    row_generations: Arc<[AtomicU64; 4096]>,
    // The durable authority is system.users. Build once on first mapped use.
    oidc_owners: Arc<RwLock<Option<OidcOwners>>>,
    direct_write_notifier: DirectWriteNotifier,
}

impl UsersTableProvider {
    /// Create a new users table provider with automatic index management.
    ///
    /// # Arguments
    /// * `backend` - Storage backend (RocksDB or mock)
    ///
    /// # Returns
    /// A new UsersTableProvider instance with indexes configured
    pub fn new(backend: Arc<dyn StorageBackend>) -> Self {
        let store = IndexedEntityStore::new(
            backend,
            SystemTable::Users.column_family_name().expect("Users is a table, not a view"),
            create_users_indexes(),
        );
        let provider = Self {
            sql: KeyedTableProvider::from_indexed_rows(
                store,
                User::definition(),
                SystemTable::Users.table_id(),
                SystemTable::Users.table_name(),
                "user_id",
                |value| Some(UserId::new(value)),
            ),
            privileged_roles: Arc::new(RwLock::new(HashMap::with_capacity(
                PRIVILEGED_ROLE_CACHE_INITIAL_CAPACITY,
            ))),
            user_write_lock: Arc::new(Mutex::new(())),
            auth_invalidator: Arc::default(),
            auth_generation: Arc::default(),
            row_generations: Arc::new(std::array::from_fn(|_| AtomicU64::new(0))),
            oidc_owners: Arc::default(),
            direct_write_notifier: DirectWriteNotifier::new(),
        };
        provider
            .refresh_role_caches()
            .expect("failed to initialize system.users role caches from the role index");
        provider
    }

    /// Run beneath the user write lock, after the durable mutation, even if
    /// the requesting task is cancelled while a blocking write is in progress.
    pub fn install_auth_invalidator(&self, invalidate: fn(&UserId)) {
        let _ = self.auth_invalidator.set(invalidate);
    }

    pub fn auth_generation(&self) -> u64 {
        self.auth_generation.load(Ordering::Acquire)
    }

    pub fn row_generation(&self, user_id: &UserId) -> u64 {
        self.row_epoch(user_id).load(Ordering::Acquire)
    }

    fn row_epoch(&self, user_id: &UserId) -> &AtomicU64 {
        let mut hasher = DefaultHasher::new();
        user_id.hash(&mut hasher);
        &self.row_generations[hasher.finish() as usize % self.row_generations.len()]
    }

    fn authorization_changed(&self, user_id: &UserId) {
        self.row_epoch(user_id).fetch_add(1, Ordering::Release);
        self.auth_generation.fetch_add(1, Ordering::AcqRel);
        if let Some(invalidate) = self.auth_invalidator.get() {
            invalidate(user_id);
        }
    }

    /// Install the process live-notification service for direct system.users writes.
    pub fn install_direct_write_notifier(
        &self,
        service: Arc<dyn NotificationService<Notification = ChangeNotification> + Send + Sync>,
    ) {
        self.direct_write_notifier.install(service);
    }

    /// Create a new user.
    ///
    /// Indexes are automatically maintained via `IndexedEntityStore`.
    ///
    /// # Arguments
    /// * `user` - The user to create
    ///
    /// # Returns
    /// Result indicating success or failure
    pub fn create_user(&self, user: User) -> Result<(), SystemError> {
        let write_guard = self.user_write_lock.lock();
        self.check_oidc_owner(&user)?;
        if let Some(existing_row) = self.sql.store().get(&user.user_id)? {
            let existing_user = Self::decode_user_row(&existing_row)?;
            if existing_user.deleted_at.is_none() {
                return Err(SystemError::AlreadyExists(format!(
                    "User '{}' already exists",
                    user.user_id
                )));
            }

            // Reactivate soft-deleted user rows while preserving index consistency.
            let row = Self::encode_user_row(&user)?;
            self.sql
                .store()
                .update_with_old(&user.user_id, Some(&existing_row), &row)
                .into_system_error("reactivate user error")?;
            self.update_oidc_owner(Some(&existing_user), &user);
            self.authorization_changed(&user.user_id);
            self.update_role_caches_for_user(&user);
            drop(write_guard);
            self.notify_persisted_user(ChangeNotification::update(
                SystemTable::Users.table_id(),
                existing_row.fields,
                row.fields,
                vec!["user_id".to_string()],
            ));
            return Ok(());
        }

        // Insert user - indexes are managed automatically
        let row = Self::encode_user_row(&user)?;
        self.sql
            .store()
            .insert(&user.user_id, &row)
            .into_system_error("insert user error")?;
        self.update_oidc_owner(None, &user);
        self.authorization_changed(&user.user_id);
        self.update_role_caches_for_user(&user);
        drop(write_guard);
        self.notify_persisted_user(ChangeNotification::insert(
            SystemTable::Users.table_id(),
            row.fields,
        ));
        Ok(())
    }

    /// Configure root and create the first DBA as one linearizable transition.
    ///
    /// The write lock is shared by every clone of this provider and guards all user mutations. The
    /// state check occurs while holding that lock, and `replace_batch` persists both rows and their
    /// indexes atomically.
    pub fn setup_initial_users(
        &self,
        root_password_hash: String,
        dba_user: User,
    ) -> Result<(), SystemError> {
        if root_password_hash.is_empty() {
            return Err(SystemError::InvalidOperation(
                "Root password hash cannot be empty during setup".to_string(),
            ));
        }
        if dba_user.user_id.is_admin() || dba_user.role != Role::Dba {
            return Err(SystemError::InvalidOperation(
                "Initial setup requires a distinct DBA user".to_string(),
            ));
        }
        if dba_user.password_hash.is_empty() {
            return Err(SystemError::InvalidOperation(
                "DBA password hash cannot be empty during setup".to_string(),
            ));
        }

        let write_guard = self.user_write_lock.lock();
        let root_user_id = UserId::root();
        let existing_root_row = self
            .sql
            .store()
            .get(&root_user_id)?
            .ok_or_else(|| SystemError::NotFound("Root user not found".to_string()))?;
        let mut root_user = Self::decode_user_row(&existing_root_row)?;
        if !root_user.password_hash.is_empty() {
            return Err(SystemError::Conflict("Root password is already configured".to_string()));
        }
        if self.sql.store().get(&dba_user.user_id)?.is_some() {
            return Err(SystemError::AlreadyExists(format!(
                "User '{}' already exists",
                dba_user.user_id
            )));
        }

        root_user.password_hash = root_password_hash;
        root_user.auth_data = None;
        root_user.updated_at = chrono::Utc::now().timestamp_millis();

        let root_row = Self::encode_user_row(&root_user)?;
        let dba_row = Self::encode_user_row(&dba_user)?;
        self.sql
            .store()
            .replace_batch(&[
                (
                    Some((root_user_id.clone(), existing_root_row.clone())),
                    root_user_id,
                    root_row.clone(),
                ),
                (None, dba_user.user_id.clone(), dba_row.clone()),
            ])
            .into_system_error("initial user setup error")?;

        self.authorization_changed(&root_user.user_id);
        self.authorization_changed(&dba_user.user_id);
        self.update_role_caches_for_user(&root_user);
        self.update_role_caches_for_user(&dba_user);
        drop(write_guard);
        self.notify_persisted_user(ChangeNotification::update(
            SystemTable::Users.table_id(),
            existing_root_row.fields,
            root_row.fields,
            vec!["user_id".to_string()],
        ));
        self.notify_persisted_user(ChangeNotification::insert(
            SystemTable::Users.table_id(),
            dba_row.fields,
        ));
        Ok(())
    }

    /// Update an existing user.
    ///
    /// Indexes are automatically maintained via `IndexedEntityStore`.
    /// Stale index entries are removed and new ones added atomically.
    ///
    /// # Arguments
    /// * `user` - The updated user data
    ///
    /// # Returns
    /// Result indicating success or failure
    pub fn update_user(&self, user: User) -> Result<(), SystemError> {
        self.update_existing(&user.user_id.clone(), |_| Ok(user))
    }

    /// Password verification runs outside the write lock. Never allow a stale
    /// login snapshot to overwrite concurrent role, password or lock changes.
    pub fn update_login_tracking(&self, attempted: &User) -> Result<(), SystemError> {
        self.update_existing(&attempted.user_id, |current| {
            if current.deleted_at.is_some()
                || current.is_locked()
                || current.auth_type != attempted.auth_type
                || current.password_hash != attempted.password_hash
                || current.role != attempted.role
            {
                return Err(SystemError::Conflict("Login state changed".into()));
            }
            let mut next = current.clone();
            next.failed_login_attempts = attempted.failed_login_attempts;
            next.locked_until = attempted.locked_until;
            next.last_login_at = attempted.last_login_at;
            next.updated_at = attempted.updated_at;
            Ok(next)
        })
    }

    /// Update only login metadata from the replicated command, under the same
    /// lock as role and password changes.
    pub fn record_login(&self, user_id: &UserId, at: i64) -> Result<bool, SystemError> {
        self.update_tracking_field(user_id, |user| user.last_login_at = Some(at))
    }

    pub fn set_user_locked(
        &self,
        user_id: &UserId,
        until: Option<i64>,
    ) -> Result<bool, SystemError> {
        self.update_tracking_field(user_id, |user| user.locked_until = until)
    }

    fn update_tracking_field(
        &self,
        user_id: &UserId,
        update: impl FnOnce(&mut User),
    ) -> Result<bool, SystemError> {
        match self.update_existing(user_id, |current| {
            let mut next = current.clone();
            update(&mut next);
            Ok(next)
        }) {
            Ok(()) => Ok(true),
            Err(SystemError::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn update_existing(
        &self,
        user_id: &UserId,
        change: impl FnOnce(&User) -> Result<User, SystemError>,
    ) -> Result<(), SystemError> {
        let write_guard = self.user_write_lock.lock();
        let existing_row = self
            .sql
            .store()
            .get(user_id)?
            .ok_or_else(|| SystemError::NotFound(format!("User not found: {user_id}")))?;
        let existing_user = Self::decode_user_row(&existing_row)?;
        let user = change(&existing_user)?;

        if existing_user.user_id.is_admin() && user.role != existing_user.role {
            return Err(SystemError::InvalidOperation(
                "Root user role cannot be changed".to_string(),
            ));
        }

        if let Some(previous) = &existing_user.auth_data {
            if let Some(next) = &user.auth_data {
                if (previous.binding_revision != 0 || next.binding_revision != 0)
                    && (next.binding_revision < previous.binding_revision
                        || (next.binding_revision == previous.binding_revision
                            && previous.identities().ne(next.identities()))
                        || existing_user.deleted_at.is_some())
                {
                    return Err(SystemError::InvalidOperation(
                        "Stale OIDC binding revision".into(),
                    ));
                }
            } else if previous.binding_revision != 0 {
                return Err(SystemError::InvalidOperation("Missing OIDC binding revision".into()));
            }
        }
        self.check_oidc_owner(&user)?;
        // Use update_with_old for efficiency (we already have old entity)
        let new_row = Self::encode_user_row(&user)?;
        self.sql
            .store()
            .update_with_old(&user.user_id, Some(&existing_row), &new_row)
            .into_system_error("update user error")?;
        self.update_oidc_owner(Some(&existing_user), &user);
        if user.role != existing_user.role
            || user.auth_type != existing_user.auth_type
            || user.auth_data != existing_user.auth_data
            || user.password_hash != existing_user.password_hash
            || user.deleted_at != existing_user.deleted_at
            // Clearing an expired lock during successful login does not
            // change effective access or retire the just-created session.
            || (user.locked_until != existing_user.locked_until
                && (user.locked_until.is_some() || existing_user.is_locked()))
        {
            self.authorization_changed(&user.user_id);
        } else {
            self.row_epoch(&user.user_id).fetch_add(1, Ordering::Release);
        }
        self.update_role_caches_for_user(&user);
        drop(write_guard);
        self.notify_persisted_user(ChangeNotification::update(
            SystemTable::Users.table_id(),
            existing_row.fields,
            new_row.fields,
            vec!["user_id".to_string()],
        ));
        Ok(())
    }

    /// Soft delete a user (sets deleted_at timestamp).
    ///
    /// # Arguments
    /// * `user_id` - The ID of the user to delete
    ///
    /// # Returns
    /// Result indicating success or failure
    pub fn delete_user(&self, user_id: &UserId) -> Result<(), SystemError> {
        let write_guard = self.user_write_lock.lock();
        if user_id.is_admin() {
            return Err(SystemError::InvalidOperation(
                "Root user cannot be removed from the system".to_string(),
            ));
        }

        // Get existing user
        let mut user = self
            .sql
            .store()
            .get(user_id)?
            .map(|row| Self::decode_user_row(&row))
            .transpose()?
            .ok_or_else(|| SystemError::NotFound(format!("User not found: {}", user_id)))?;

        // Set deleted_at timestamp (soft delete)
        user.deleted_at = Some(chrono::Utc::now().timestamp_millis());

        // Update user with deleted_at
        let row = Self::encode_user_row(&user)?;
        self.sql.store().update(user_id, &row).into_system_error("update user error")?;
        self.update_oidc_owner(Some(&user), &user);
        self.authorization_changed(&user.user_id);
        self.update_role_caches_for_user(&user);
        drop(write_guard);
        self.notify_persisted_user(ChangeNotification::delete_soft(
            SystemTable::Users.table_id(),
            row.fields,
        ));
        Ok(())
    }

    fn notify_persisted_user(&self, notification: ChangeNotification) {
        let Some(service) = self.direct_write_notifier.get() else {
            return;
        };
        let table_id = SystemTable::Users.table_id();
        if !service.has_subscribers(None, &table_id) {
            return;
        }
        publish_live_table_change(Some(service), TableType::System, None, &table_id, notification);
    }

    /// Get a user by ID.
    ///
    /// # Arguments
    /// * `user_id` - The user ID to lookup
    ///
    /// # Returns
    /// Option<User> if found, None otherwise
    pub fn get_user_by_id(&self, user_id: &UserId) -> Result<Option<User>, SystemError> {
        let row = self.sql.store().get(user_id)?;
        row.map(|value| Self::decode_user_row(&value)).transpose()
    }

    /// Get any active user account by email address.
    ///
    /// This includes both regular users and pending invites, and skips soft-deleted rows.
    pub fn get_active_user_by_email(&self, email: &str) -> Result<Option<User>, SystemError> {
        let normalized_email = normalize_invite_email(email);
        if normalized_email.is_empty() {
            return Ok(None);
        }

        let prefix = format!("{}:", normalized_email);
        let user_ids = self
            .sql
            .store()
            .scan_index_keys_iter(USER_EMAIL_INDEX, Some(prefix.as_bytes()), None)
            .into_system_error("scan user email index error")?;

        for user_id in user_ids {
            let user_id = user_id.into_system_error("decode user email index key error")?;
            let Some(user) = self.get_user_by_id(&user_id)? else {
                continue;
            };

            if user.deleted_at.is_none() {
                return Ok(Some(user));
            }
        }

        Ok(None)
    }

    /// Get the active pending OIDC invite for an email address.
    ///
    /// Returns the newest non-deleted, non-expired invite when multiple historical
    /// rows exist for the same email.
    pub fn get_active_oidc_invite_by_email(
        &self,
        email: &str,
        now_millis: i64,
    ) -> Result<Option<User>, SystemError> {
        let normalized_email = normalize_invite_email(email);
        if normalized_email.is_empty() {
            return Ok(None);
        }

        let prefix = format!("{}:invite:", normalized_email);
        let invite_ids = self
            .sql
            .store()
            .scan_index_keys_iter(USER_EMAIL_INDEX, Some(prefix.as_bytes()), None)
            .into_system_error("scan user email index error")?;

        let mut newest_invite: Option<User> = None;
        for invite_id in invite_ids {
            let invite_id = invite_id.into_system_error("decode user email index key error")?;
            let Some(invite) = self.get_user_by_id(&invite_id)? else {
                continue;
            };

            if invite.auth_type != AuthType::OidcInvite || invite.deleted_at.is_some() {
                continue;
            }
            if !invite.invite_expires_at.is_some_and(|expires_at| expires_at >= now_millis) {
                continue;
            }

            let should_replace = newest_invite
                .as_ref()
                .is_none_or(|existing| invite.created_at > existing.created_at);
            if should_replace {
                newest_invite = Some(invite);
            }
        }

        Ok(newest_invite)
    }

    /// Return the target role used by hot-path impersonation checks.
    ///
    /// Service, DBA, and system user IDs are tracked in a small in-memory map.
    /// Soft-deleted privileged IDs stay classified by their persisted role so
    /// deletion cannot downgrade a privileged ID into regular-user permissions.
    /// User IDs absent from that map are treated as regular users, avoiding a
    /// per-request lookup against `system.users` for high-cardinality users.
    #[inline]
    pub fn role_for_impersonation_target(&self, user_id: &UserId) -> Role {
        self.privileged_roles.read().get(user_id).copied().unwrap_or(Role::User)
    }

    /// Helper to create RecordBatch from users
    pub fn scan_all_users(&self) -> Result<RecordBatch, SystemError> {
        self.sql.scan_all_to_batch()
    }

    fn oidc_keys(user: &User) -> impl Iterator<Item = (String, String)> + '_ {
        user.auth_data
            .iter()
            .filter(|_| user.auth_type == AuthType::Oidc)
            .flat_map(|data| data.identities())
            .map(|(issuer, subject)| (issuer.to_owned(), subject.to_owned()))
    }

    // Called under user_write_lock so a concurrent insert cannot race the initial scan.
    fn ensure_oidc_owners(&self) -> Result<(), SystemError> {
        if self.oidc_owners.read().is_some() {
            return Ok(());
        }
        let mut owners = OidcOwners::new();
        for entry in self.sql.store().scan_iterator(None, None)? {
            let (_, row) = entry?;
            let user = Self::decode_user_row(&row)?;
            if user.deleted_at.is_none() {
                for key in Self::oidc_keys(&user) {
                    if owners.insert(key, user.user_id.clone()).is_some() {
                        return Err(SystemError::InvalidOperation("Ambiguous OIDC binding".into()));
                    }
                }
            }
        }
        *self.oidc_owners.write() = Some(owners);
        Ok(())
    }

    fn check_oidc_owner(&self, user: &User) -> Result<(), SystemError> {
        if user.deleted_at.is_some() || user.auth_type != AuthType::Oidc {
            return Ok(());
        }
        self.ensure_oidc_owners()?;
        let index = self.oidc_owners.read();
        let mut seen = std::collections::HashSet::new();
        for key in Self::oidc_keys(user) {
            if index
                .as_ref()
                .and_then(|owners| owners.get(&key))
                .is_some_and(|owner| owner != &user.user_id)
                || !seen.insert(key)
            {
                return Err(SystemError::AlreadyExists("OIDC identity is already bound".into()));
            }
        }
        Ok(())
    }

    fn update_oidc_owner(&self, old: Option<&User>, user: &User) {
        let mut index = self.oidc_owners.write();
        let Some(owners) = index.as_mut() else { return };
        for key in old.into_iter().flat_map(Self::oidc_keys) {
            if owners.get(&key) == Some(&user.user_id) {
                owners.remove(&key);
            }
        }
        if user.deleted_at.is_none() {
            for key in Self::oidc_keys(user) {
                owners.insert(key, user.user_id.clone());
            }
        }
    }

    /// Resolve a verified pair, rechecking the authoritative row before returning it.
    pub fn get_oidc_user(&self, issuer: &str, subject: &str) -> Result<Option<User>, SystemError> {
        if self.oidc_owners.read().is_none() {
            let _guard = self.user_write_lock.lock();
            self.ensure_oidc_owners()?;
        }
        let key = (issuer.to_owned(), subject.to_owned());
        let owner = self.oidc_owners.read().as_ref().and_then(|owners| owners.get(&key).cloned());
        let Some(id) = owner else { return Ok(None) };
        Ok(self.get_user_by_id(&id)?.filter(|user| {
            user.deleted_at.is_none() && Self::oidc_keys(user).any(|pair| pair == key)
        }))
    }

    /// Return all stored user records (including soft-deleted rows).
    pub fn list_users(&self) -> Result<Vec<User>, SystemError> {
        let rows = self.sql.store().scan_all_typed(None, None, None)?;
        rows.into_iter().map(|(_, row)| Self::decode_user_row(&row)).collect()
    }

    fn refresh_role_caches(&self) -> Result<(), SystemError> {
        let mut roles = HashMap::with_capacity(PRIVILEGED_ROLE_CACHE_INITIAL_CAPACITY);
        for role in [Role::Service, Role::Dba, Role::System] {
            self.load_privileged_role(role, &mut roles)?;
        }
        *self.privileged_roles.write() = roles;
        Ok(())
    }

    fn load_privileged_role(
        &self,
        role: Role,
        roles: &mut HashMap<UserId, Role>,
    ) -> Result<(), SystemError> {
        let prefix = role_index_prefix(role);
        let users = self
            .sql
            .store()
            .scan_index_keys_iter(USER_ROLE_INDEX, Some(prefix.as_slice()), None)
            .into_system_error("scan user role index error")?;

        for user_id in users {
            let user_id = user_id.into_system_error("decode user role index key error")?;
            if let Some(user) = self.get_user_by_id(&user_id)? {
                if is_impersonation_privileged_role(user.role) {
                    roles.insert(user.user_id.clone(), user.role);
                }
            }
        }

        Ok(())
    }

    fn update_role_caches_for_user(&self, user: &User) {
        let mut roles = self.privileged_roles.write();
        if is_impersonation_privileged_role(user.role) {
            roles.insert(user.user_id.clone(), user.role);
        } else {
            roles.remove(&user.user_id);
        }
    }

    fn encode_user_row(user: &User) -> Result<SystemTableRow, SystemError> {
        model_to_system_row(user, &User::definition())
    }

    fn decode_user_row(row: &SystemTableRow) -> Result<User, SystemError> {
        system_row_to_model(row, &User::definition())
    }
}

#[inline]
fn is_impersonation_privileged_role(role: Role) -> bool {
    matches!(role, Role::Service | Role::Dba | Role::System)
}

fn role_index_prefix(role: Role) -> Vec<u8> {
    format!("{}:", role.as_str()).into_bytes()
}

fn normalize_invite_email(email: &str) -> String {
    email.trim().to_ascii_lowercase()
}

crate::impl_keyed_table_provider!(UsersTableProvider);

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use datafusion::datasource::TableProvider;
    use kalamdb_commons::{
        conversions::record_batch_to_json_arrays, websocket::ChangeNotification, AuthType, Role,
        StorageId, TableId,
    };
    use kalamdb_store::test_utils::InMemoryBackend;

    use super::{NotificationService, *};

    #[test]
    fn oidc_owners_survive_reopen_and_reject_conflicting_links() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let users = UsersTableProvider::new(backend.clone());
        let mut owner = create_test_user("app-1");
        owner.auth_type = AuthType::Oidc;
        owner.auth_data = Some(crate::AuthData::new("https://issuer", "provider|123"));
        users.create_user(owner.clone()).unwrap();
        let mut other = owner.clone();
        other.user_id = UserId::new("app-2");
        assert!(users.create_user(other.clone()).is_err());
        other.auth_data = Some(crate::AuthData::new("https://second", "provider|123"));
        users.create_user(other).unwrap();
        drop(users);
        let users = UsersTableProvider::new(backend);
        assert_eq!(
            users.get_oidc_user("https://issuer", "provider|123").unwrap().unwrap().user_id,
            owner.user_id
        );
        assert_eq!(
            users
                .get_oidc_user("https://second", "provider|123")
                .unwrap()
                .unwrap()
                .user_id
                .as_str(),
            "app-2"
        );
        assert!(users.get_oidc_user("https://issuer", "Provider|123").unwrap().is_none());
        users.delete_user(&owner.user_id).unwrap();
        assert!(users.get_oidc_user("https://issuer", "provider|123").unwrap().is_none());
    }

    #[test]
    fn concurrent_link_claims_leave_one_durable_owner() {
        use crate::providers::users::models::OidcLink;
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let users = Arc::new(UsersTableProvider::new(backend.clone()));
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let workers = ["owner-a", "owner-b"].map(|id| {
            let mut row = create_test_user(id);
            row.auth_type = AuthType::Oidc;
            let mut data = crate::AuthData::new("https://first", id);
            row.auth_data = Some(data.clone());
            users.create_user(row.clone()).unwrap();
            data.binding_revision = 1;
            data.links.push(OidcLink {
                issuer: "https://second".into(),
                subject: "one".into(),
            });
            row.auth_data = Some(data);
            let users = users.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                users.update_user(row).map(|_| id)
            })
        });
        let winners =
            workers.into_iter().filter_map(|w| w.join().unwrap().ok()).collect::<Vec<_>>();
        assert_eq!(winners.len(), 1);
        drop(users);
        let reopened = UsersTableProvider::new(backend);
        let winner = reopened.get_oidc_user("https://second", "one").unwrap().unwrap();
        assert_eq!(winner.user_id.as_str(), winners[0]);
        assert_eq!(winner.auth_data.unwrap().binding_revision, 1);
    }

    fn create_test_provider() -> UsersTableProvider {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        UsersTableProvider::new(backend)
    }

    fn create_test_user(id: &str) -> User {
        User {
            user_id: UserId::new(id),
            password_hash: "hashed_password".to_string(),
            role: Role::User,
            name: None,
            email: Some(format!("{}@example.com", id)),
            auth_type: AuthType::Password,
            auth_data: None,
            storage_mode: crate::providers::storages::models::StorageMode::Table,
            storage_id: Some(StorageId::local()),
            failed_login_attempts: 0,
            locked_until: None,
            last_login_at: None,
            created_at: 1000,
            updated_at: 1000,
            last_seen: None,
            deleted_at: None,
            invite_expires_at: None,
            invited_by: None,
        }
    }

    #[test]
    fn get_user_by_id_reads_the_entity_store_without_a_query_plan() {
        let backend = Arc::new(InMemoryBackend::new());
        let provider = UsersTableProvider::new(backend.clone());
        provider.create_user(create_test_user("user1")).unwrap();
        backend.clear_recorded_ops();

        let user = provider.get_user_by_id(&UserId::new("user1")).unwrap().unwrap();

        assert_eq!(user.user_id, UserId::new("user1"));
        let users_partition =
            SystemTable::Users.column_family_name().expect("users is a table").to_string();
        let ops = backend.recorded_ops();
        assert!(!ops.is_empty());
        assert!(
            ops.iter()
                .all(|(kind, partition)| *kind == "get" && partition == &users_partition),
            "get_user_by_id must call IndexedEntityStore::get, recorded {ops:?}"
        );
    }

    #[test]
    fn direct_write_notifies_after_create_user() {
        struct Recording(Mutex<usize>);

        impl NotificationService for Recording {
            type Notification = ChangeNotification;

            fn has_subscribers(&self, _user_id: Option<&UserId>, _table_id: &TableId) -> bool {
                true
            }

            fn notify_table_change(
                &self,
                user_id: Option<UserId>,
                _table_id: TableId,
                _notification: ChangeNotification,
            ) {
                assert!(user_id.is_none());
                *self.0.lock().expect("notifier lock") += 1;
            }
        }

        let provider = create_test_provider();
        let recording = Arc::new(Recording(Mutex::new(0)));
        provider.install_direct_write_notifier(recording.clone());
        provider.create_user(create_test_user("live-user")).unwrap();
        assert_eq!(*recording.0.lock().expect("notifier lock"), 1);
    }

    #[test]
    fn test_create_and_get_user() {
        let provider = create_test_provider();
        let user = create_test_user("user1");

        // Create user
        provider.create_user(user.clone()).unwrap();

        // Get by ID
        let retrieved = provider.get_user_by_id(&UserId::new("user1")).unwrap();
        assert!(retrieved.is_some());
        let retrieved = retrieved.unwrap();
        assert_eq!(retrieved.email, Some("user1@example.com".to_string()));
    }

    #[test]
    fn scan_serializes_user_timestamps_as_json_numbers() {
        let provider = create_test_provider();
        provider.create_user(create_test_user("user1")).unwrap();

        let batch = provider.scan_all_users().unwrap();
        let created_at_index = batch.schema().index_of("created_at").expect("created_at column");
        let rows = record_batch_to_json_arrays(&batch).expect("serialize users batch");
        let created_at = rows[0][created_at_index].inner();

        assert!(
            !created_at.is_null(),
            "system.users created_at should not serialize as JSON null"
        );
        assert_eq!(created_at.as_i64(), Some(1_000_000));
    }

    #[test]
    fn authorization_generation_tracks_only_committed_security_changes() {
        let provider = create_test_provider();
        let mut user = create_test_user("epoch_user");
        provider.create_user(user.clone()).unwrap();
        let initial = provider.auth_generation();
        assert!(provider.create_user(user.clone()).is_err());
        user.last_login_at = Some(2000);
        provider.update_user(user.clone()).unwrap();
        assert_eq!(provider.auth_generation(), initial);
        let stale = user.clone();
        user.role = Role::Service;
        provider.update_user(user.clone()).unwrap();
        assert!(provider.update_login_tracking(&stale).is_err());
        assert!(provider.record_login(&user.user_id, 3000).unwrap());
        assert_eq!(provider.get_user_by_id(&user.user_id).unwrap().unwrap().role, Role::Service);
        assert_eq!(provider.auth_generation(), initial + 1);
        provider.delete_user(&user.user_id).unwrap();
        assert_eq!(provider.auth_generation(), initial + 2);
    }

    #[test]
    fn test_update_user() {
        let provider = create_test_provider();
        let user = create_test_user("user1");

        provider.create_user(user).unwrap();

        // Update user
        let mut updated = provider.get_user_by_id(&UserId::new("user1")).unwrap().unwrap();
        updated.email = Some("newemail@example.com".to_string());
        updated.updated_at = 2000;

        provider.update_user(updated).unwrap();

        // Verify update
        let retrieved = provider.get_user_by_id(&UserId::new("user1")).unwrap().unwrap();
        assert_eq!(retrieved.email, Some("newemail@example.com".to_string()));
        assert_eq!(retrieved.updated_at, 2000);
    }

    #[test]
    fn test_delete_user() {
        let provider = create_test_provider();
        let user = create_test_user("user1");

        provider.create_user(user).unwrap();
        provider.delete_user(&UserId::new("user1")).unwrap();

        // Verify deleted_at is set
        let retrieved = provider.get_user_by_id(&UserId::new("user1")).unwrap().unwrap();
        assert!(retrieved.deleted_at.is_some());
    }

    #[test]
    fn test_impersonation_role_cache_tracks_privileged_users() {
        let provider = create_test_provider();
        let user_id = UserId::new("service1");
        let mut user = create_test_user(user_id.as_str());

        assert_eq!(provider.role_for_impersonation_target(&user_id), Role::User);

        user.role = Role::Service;
        provider.create_user(user.clone()).unwrap();
        assert_eq!(provider.role_for_impersonation_target(&user_id), Role::Service);

        user.role = Role::Dba;
        provider.update_user(user.clone()).unwrap();
        assert_eq!(provider.role_for_impersonation_target(&user_id), Role::Dba);

        user.role = Role::User;
        provider.update_user(user).unwrap();
        assert_eq!(provider.role_for_impersonation_target(&user_id), Role::User);
    }

    #[test]
    fn test_impersonation_role_cache_keeps_deleted_privileged_users_classified() {
        let provider = create_test_provider();
        let user_id = UserId::new("dba1");
        let mut user = create_test_user(user_id.as_str());
        user.role = Role::Dba;

        provider.create_user(user).unwrap();
        assert_eq!(provider.role_for_impersonation_target(&user_id), Role::Dba);

        provider.delete_user(&user_id).unwrap();
        assert_eq!(provider.role_for_impersonation_target(&user_id), Role::Dba);
    }

    #[test]
    fn test_impersonation_role_cache_loads_from_role_index_on_startup() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let provider = UsersTableProvider::new(backend.clone());

        let mut service = create_test_user("service_cached");
        service.role = Role::Service;
        provider.create_user(service).unwrap();

        let mut dba = create_test_user("dba_cached");
        dba.role = Role::Dba;
        provider.create_user(dba).unwrap();

        let user = create_test_user("regular_cached");
        provider.create_user(user).unwrap();

        let reloaded = UsersTableProvider::new(backend);
        assert_eq!(
            reloaded.role_for_impersonation_target(&UserId::new("service_cached")),
            Role::Service
        );
        assert_eq!(reloaded.role_for_impersonation_target(&UserId::new("dba_cached")), Role::Dba);
        assert_eq!(
            reloaded.role_for_impersonation_target(&UserId::new("regular_cached")),
            Role::User
        );
    }

    #[test]
    fn test_scan_all_users() {
        let provider = create_test_provider();

        // Create multiple users
        for i in 1..=3 {
            let user = create_test_user(&format!("user{}", i));
            provider.create_user(user).unwrap();
        }

        // Scan all
        let batch = provider.scan_all_users().unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 18);
    }

    #[test]
    fn test_table_provider_schema() {
        let provider = create_test_provider();
        let schema = provider.schema();
        assert_eq!(schema.fields().len(), 18);
        assert_eq!(schema.field(0).name(), "user_id");
    }

    #[test]
    fn test_get_active_oidc_invite_by_email_uses_email_index() {
        let provider = create_test_provider();
        let mut invite = create_test_user("invite_alice");
        invite.auth_type = AuthType::OidcInvite;
        invite.email = Some("Alice@Example.com".to_string());
        invite.role = Role::Dba;
        invite.invite_expires_at = Some(2_000);

        provider.create_user(invite.clone()).unwrap();

        let found = provider
            .get_active_oidc_invite_by_email("alice@example.com", 1_500)
            .unwrap()
            .expect("active invite should be found");
        assert_eq!(found.user_id, invite.user_id);
        assert_eq!(found.role, Role::Dba);

        assert!(provider
            .get_active_oidc_invite_by_email("alice@example.com", 2_001)
            .unwrap()
            .is_none());
    }
}
