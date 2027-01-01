//! Verified-bearer session cache for the HTTP/SQL hot path.
//!
//! After a token has been signature-checked and the user resolved, later requests
//! with the same token skip HMAC + user lookup. Expiry is still checked on every
//! hit. User mutations bump a per-user epoch so cached sessions are dropped
//! immediately (role change, delete, password update).

use std::{
    cell::RefCell,
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, RwLock,
    },
    time::Duration,
};

use kalamdb_commons::{
    models::{ConnectionInfo, UserId},
    AuthType, Role,
};
use kalamdb_observability::coarse_unix_secs;
use moka::sync::Cache;
use once_cell::sync::Lazy;

use crate::models::context::AuthenticatedUser;

const SESSION_CACHE_MAX_ENTRIES: u64 = 4096;
const SESSION_CACHE_IDLE_TTL: Duration = Duration::from_secs(300);

#[derive(Clone)]
pub(super) struct CachedBearerIdentity {
    user_id: UserId,
    role: Role,
    auth_type: AuthType,
    email: Option<String>,
    name: Option<String>,
    created_at: i64,
    updated_at: i64,
    exp: usize,
    epoch_slot: Arc<AtomicU64>,
    seen_epoch: u64,
}

struct HotBearer {
    token: Arc<str>,
    /// Read by the HTTP principal hot path (`lookup_hot`).
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    user_id: UserId,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    role: Role,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    exp: usize,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    epoch_slot: Arc<AtomicU64>,
    #[cfg_attr(not(feature = "http"), allow(dead_code))]
    seen_epoch: u64,
}

impl CachedBearerIdentity {
    pub(super) fn from_authenticated_user(
        user: &AuthenticatedUser,
        exp: usize,
        epoch_slot: Arc<AtomicU64>,
        seen_epoch: u64,
    ) -> Self {
        Self {
            user_id: user.user_id.clone(),
            role: user.role,
            auth_type: user.auth_type,
            email: user.email.clone(),
            name: user.name.clone(),
            created_at: user.created_at,
            updated_at: user.updated_at,
            exp,
            epoch_slot,
            seen_epoch,
        }
    }

    pub(super) fn to_authenticated_user(
        &self,
        connection_info: &ConnectionInfo,
    ) -> AuthenticatedUser {
        let mut user = AuthenticatedUser::with_auth_type(
            self.user_id.clone(),
            self.role,
            self.auth_type,
            self.email.clone(),
            self.name.clone(),
            self.created_at,
            self.updated_at,
            connection_info.clone(),
        );
        user.bearer_lease = Some((self.epoch_slot.clone(), self.seen_epoch, self.exp));
        user
    }
}

static SESSION_CACHE: Lazy<Cache<String, Arc<CachedBearerIdentity>>> = Lazy::new(|| {
    Cache::builder()
        .max_capacity(SESSION_CACHE_MAX_ENTRIES)
        .time_to_idle(SESSION_CACHE_IDLE_TTL)
        .build()
});

static USER_EPOCHS: Lazy<RwLock<HashMap<UserId, Arc<AtomicU64>>>> =
    Lazy::new(|| RwLock::new(HashMap::new()));

// Cache publication and revocation are serialized only on cold authentication.
// Warm reads continue to validate the per-user atomic epoch without this lock.
static PUBLICATION: RwLock<()> = RwLock::new(());
static CACHE_GENERATION: AtomicU64 = AtomicU64::new(0);
static LAST_CACHE_CLEAR: AtomicU64 = AtomicU64::new(0);

pub(super) fn cache_generation() -> u64 {
    CACHE_GENERATION.load(Ordering::Acquire)
}

thread_local! {
    // Bound retained tokens per worker and avoid cross-worker last-token churn.
    static HOT: RefCell<VecDeque<Arc<HotBearer>>> = RefCell::new(VecDeque::with_capacity(4));
}

fn unix_now() -> usize {
    usize::try_from(coarse_unix_secs()).unwrap_or(usize::MAX)
}

/// Untrusted names must not allocate long-lived revocation slots.
pub fn observed_session_epoch(user_id: &UserId) -> u64 {
    USER_EPOCHS
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .get(user_id)
        .map_or(0, |slot| slot.load(Ordering::Acquire))
}

/// Capture once at connection establishment. A warm command needs just an atomic load.
pub fn session_epoch(user_id: &UserId) -> (Arc<AtomicU64>, u64) {
    let slot = epoch_slot(user_id);
    let seen = slot.load(Ordering::Acquire);
    (slot, seen)
}

fn epoch_slot(user_id: &UserId) -> Arc<AtomicU64> {
    if let Some(slot) = USER_EPOCHS
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(user_id)
        .cloned()
    {
        return slot;
    }

    let mut epochs = USER_EPOCHS.write().unwrap_or_else(|poisoned| poisoned.into_inner());
    epochs
        .entry(user_id.clone())
        .or_insert_with(|| Arc::new(AtomicU64::new(0)))
        .clone()
}

fn token_is_current(exp: usize, epoch_slot: &AtomicU64, seen_epoch: u64) -> bool {
    unix_now() < exp && epoch_slot.load(Ordering::Acquire) == seen_epoch
}

fn install_hot(token: &str, identity: &CachedBearerIdentity) {
    let hot = Arc::new(HotBearer {
        token: Arc::from(token),
        user_id: identity.user_id.clone(),
        role: identity.role,
        exp: identity.exp,
        epoch_slot: Arc::clone(&identity.epoch_slot),
        seen_epoch: identity.seen_epoch,
    });
    HOT.with_borrow_mut(|entries| {
        entries.retain(|entry| entry.token.as_ref() != token);
        if entries.len() == 4 {
            entries.pop_back();
        }
        entries.push_front(hot);
    });
}

#[cfg(feature = "http")]
fn lookup_hot(token: &str) -> Option<(UserId, Role)> {
    HOT.with_borrow(|entries| {
        let hot = entries.iter().find(|entry| entry.token.as_ref() == token)?;
        token_is_current(hot.exp, &hot.epoch_slot, hot.seen_epoch)
            .then(|| (hot.user_id.clone(), hot.role))
    })
}

/// Drop cached bearer sessions for `user_id` (role change, delete, password update).
pub fn invalidate_bearer_sessions(user_id: &UserId) {
    let _publication = PUBLICATION.write().unwrap_or_else(|poisoned| poisoned.into_inner());
    // Stamp the affected user with a globally ordered revision. In-flight
    // OIDC verification may only learn the local user ID after provisioning.
    let generation = CACHE_GENERATION.fetch_add(1, Ordering::AcqRel) + 1;
    epoch_slot(user_id).store(generation, Ordering::Release);
}

/// Identity fields the SQL hot path needs. Does not clone email or name.
#[cfg(feature = "http")]
pub(super) fn lookup_cached_bearer_principal(token: &str) -> Option<(UserId, Role)> {
    if let Some(principal) = lookup_hot(token) {
        return Some(principal);
    }

    let cached = SESSION_CACHE.get(token)?;
    if !token_is_current(cached.exp, &cached.epoch_slot, cached.seen_epoch) {
        SESSION_CACHE.invalidate(token);
        return None;
    }
    install_hot(token, &cached);
    Some((cached.user_id.clone(), cached.role))
}

pub(super) fn lookup_cached_bearer_session(
    token: &str,
    connection_info: &ConnectionInfo,
) -> Option<AuthenticatedUser> {
    let cached = SESSION_CACHE.get(token)?;
    if !token_is_current(cached.exp, &cached.epoch_slot, cached.seen_epoch) {
        SESSION_CACHE.invalidate(token);
        return None;
    }
    install_hot(token, &cached);
    Some(cached.to_authenticated_user(connection_info))
}

#[cfg(test)]
pub(super) fn store_cached_bearer_session(token: &str, user: &AuthenticatedUser, exp: usize) {
    store_cached_bearer_session_at_generation(token, user, exp, cache_generation());
}

pub(super) fn store_cached_bearer_session_at_generation(
    token: &str,
    user: &AuthenticatedUser,
    exp: usize,
    generation: u64,
) -> Option<(Arc<AtomicU64>, u64, usize)> {
    let _publication = PUBLICATION.read().unwrap_or_else(|poisoned| poisoned.into_inner());
    if unix_now() >= exp || generation < LAST_CACHE_CLEAR.load(Ordering::Acquire) {
        return None;
    }
    let epoch_slot = epoch_slot(&user.user_id);
    let seen_epoch = epoch_slot.load(Ordering::Acquire);
    if seen_epoch > generation {
        return None;
    }
    let identity =
        Arc::new(CachedBearerIdentity::from_authenticated_user(user, exp, epoch_slot, seen_epoch));
    install_hot(token, &identity);
    let lease = (identity.epoch_slot.clone(), seen_epoch, exp);
    SESSION_CACHE.insert(token.to_string(), identity);
    Some(lease)
}

/// Fence in-flight verifications and retire hot entries on every worker.
pub(super) fn clear_bearer_session_cache() {
    let _publication = PUBLICATION.write().unwrap_or_else(|poisoned| poisoned.into_inner());
    let generation = CACHE_GENERATION.fetch_add(1, Ordering::AcqRel) + 1;
    LAST_CACHE_CLEAR.store(generation, Ordering::Release);
    let mut epochs = USER_EPOCHS.write().unwrap_or_else(|poisoned| poisoned.into_inner());
    for slot in epochs.values() {
        slot.fetch_add(1, Ordering::AcqRel);
    }
    epochs.clear();
    HOT.with_borrow_mut(VecDeque::clear);
    SESSION_CACHE.invalidate_all();
    SESSION_CACHE.run_pending_tasks();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_user(user_id: &str, role: Role) -> AuthenticatedUser {
        AuthenticatedUser::with_auth_type(
            UserId::new(user_id),
            role,
            AuthType::Password,
            Some("user@example.com".to_string()),
            Some("User".to_string()),
            1,
            2,
            ConnectionInfo::new(Some("10.0.0.1".to_string())),
        )
    }

    fn future_exp() -> usize {
        unix_now().saturating_add(3600)
    }

    #[test]
    fn unrelated_provisioning_does_not_retire_a_resolved_identity() {
        let user = test_user("provisioned", Role::Service);
        let generation = cache_generation();
        invalidate_bearer_sessions(&UserId::new("other-provisioned-user"));
        let lease = store_cached_bearer_session_at_generation(
            "provisioned-token",
            &user,
            future_exp(),
            generation,
        )
        .unwrap();
        invalidate_bearer_sessions(&user.user_id);
        assert!(!token_is_current(lease.2, &lease.0, lease.1));
    }

    #[test]
    fn authentication_started_before_invalidation_cannot_repopulate_cache() {
        let user = test_user("publication-race-user", Role::Dba);
        let generation = cache_generation();
        invalidate_bearer_sessions(&user.user_id);
        store_cached_bearer_session_at_generation(
            "publication-race-token",
            &user,
            future_exp(),
            generation,
        );
        assert!(lookup_cached_bearer_principal("publication-race-token").is_none());
    }

    #[test]
    fn configuration_change_invalidates_worker_cache_and_pending_publication() {
        let user = test_user("previous-issuer", Role::User);
        let generation = cache_generation();
        store_cached_bearer_session("previous-token", &user, future_exp());
        assert!(lookup_cached_bearer_principal("previous-token").is_some());
        std::thread::spawn(clear_bearer_session_cache).join().unwrap();
        assert!(lookup_cached_bearer_principal("previous-token").is_none());
        store_cached_bearer_session_at_generation("pending", &user, future_exp(), generation);
        assert!(lookup_cached_bearer_session("pending", &user.connection_info).is_none());
    }

    #[test]
    fn cache_hit_reuses_identity_with_current_connection() {
        clear_bearer_session_cache();
        let user = test_user("cache_user_hit", Role::Dba);
        store_cached_bearer_session("token-hit", &user, future_exp());

        let current = ConnectionInfo::new(Some("127.0.0.1".to_string()));
        let cached = lookup_cached_bearer_session("token-hit", &current).expect("cache hit");

        assert_eq!(cached.user_id.as_str(), "cache_user_hit");
        assert_eq!(cached.role, Role::Dba);
        assert_eq!(cached.email.as_deref(), Some("user@example.com"));
        assert_eq!(cached.connection_info.remote_addr.as_deref(), Some("127.0.0.1"));
    }

    #[test]
    fn expired_entry_is_not_returned() {
        clear_bearer_session_cache();
        let user = test_user("cache_user_exp", Role::User);
        store_cached_bearer_session("token-exp", &user, unix_now().saturating_sub(1));

        assert!(lookup_cached_bearer_session("token-exp", &user.connection_info).is_none());
    }

    #[test]
    fn invalidate_user_drops_cached_session() {
        clear_bearer_session_cache();
        let user = test_user("cache_user_inv", Role::User);
        store_cached_bearer_session("token-inv", &user, future_exp());
        assert!(lookup_cached_bearer_session("token-inv", &user.connection_info).is_some());

        invalidate_bearer_sessions(&user.user_id);

        assert!(lookup_cached_bearer_session("token-inv", &user.connection_info).is_none());
    }
}
