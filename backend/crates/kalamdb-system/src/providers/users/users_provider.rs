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

use std::{collections::HashMap, sync::Arc};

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
            direct_write_notifier: DirectWriteNotifier::new(),
        };
        provider
            .refresh_role_caches()
            .expect("failed to initialize system.users role caches from the role index");
        provider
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
            drop(write_guard);
            self.update_role_caches_for_user(&user);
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
        drop(write_guard);
        self.update_role_caches_for_user(&user);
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

        drop(write_guard);
        self.update_role_caches_for_user(&root_user);
        self.update_role_caches_for_user(&dba_user);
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
        let write_guard = self.user_write_lock.lock();
        // Check if user exists
        let existing = self.sql.store().get(&user.user_id)?;
        if existing.is_none() {
            return Err(SystemError::NotFound(format!("User not found: {}", user.user_id)));
        }

        let existing_row = existing.unwrap();
        let existing_user = Self::decode_user_row(&existing_row)?;

        if existing_user.user_id.is_admin() && user.role != existing_user.role {
            return Err(SystemError::InvalidOperation(
                "Root user role cannot be changed".to_string(),
            ));
        }

        // Use update_with_old for efficiency (we already have old entity)
        let new_row = Self::encode_user_row(&user)?;
        self.sql
            .store()
            .update_with_old(&user.user_id, Some(&existing_row), &new_row)
            .into_system_error("update user error")?;
        drop(write_guard);
        self.update_role_caches_for_user(&user);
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
        drop(write_guard);
        self.update_role_caches_for_user(&user);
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
