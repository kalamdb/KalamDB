use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use dashmap::DashMap;

use crate::{AuthorizationCacheKey, AuthorizationSet};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct AuthorizationCacheScope {
    policy_id: kalamdb_commons::PolicyId,
    check: bool,
    principal_id: kalamdb_commons::UserId,
    relation_table: kalamdb_commons::TableId,
}

impl From<&AuthorizationCacheKey> for AuthorizationCacheScope {
    fn from(key: &AuthorizationCacheKey) -> Self {
        Self {
            policy_id: key.policy_id.clone(),
            check: key.check,
            principal_id: key.principal_id.clone(),
            relation_table: key.relation_table.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuthorizationCacheMetrics {
    pub hits: u64,
    pub misses: u64,
}

// Eviction only drops the cache reference. Active subscriptions keep their
// immutable sets. Do not retain every account that has ever connected.
const MAX_CACHED_SCOPES: usize = 4096;

#[derive(Debug, Default)]
struct CacheIndex {
    latest: HashMap<AuthorizationCacheScope, AuthorizationCacheKey>,
    order: VecDeque<AuthorizationCacheScope>,
}

/// Principal- and generation-scoped cache of immutable authorization sets.
#[derive(Debug, Default)]
pub struct AuthorizationCache {
    sets: DashMap<AuthorizationCacheKey, Arc<AuthorizationSet>>,
    latest_keys: Mutex<CacheIndex>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl AuthorizationCache {
    pub fn peek(&self, key: &AuthorizationCacheKey) -> Option<Arc<AuthorizationSet>> {
        self.sets.get(key).map(|entry| Arc::clone(entry.value()))
    }

    pub fn get(&self, key: &AuthorizationCacheKey) -> Option<Arc<AuthorizationSet>> {
        let value = self.sets.get(key).map(|entry| Arc::clone(entry.value()));
        if value.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        value
    }

    pub fn insert(&self, key: AuthorizationCacheKey, set: Arc<AuthorizationSet>) {
        let scope = AuthorizationCacheScope::from(&key);
        let mut latest_keys =
            self.latest_keys.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(stale_key) = latest_keys.latest.insert(scope.clone(), key.clone()) {
            if stale_key != key {
                self.sets.remove(&stale_key);
            }
        } else {
            latest_keys.order.push_back(scope);
            if latest_keys.order.len() > MAX_CACHED_SCOPES {
                if let Some(expired) = latest_keys.order.pop_front() {
                    if let Some(key) = latest_keys.latest.remove(&expired) {
                        self.sets.remove(&key);
                    }
                }
            }
        }
        self.sets.insert(key, set);
    }

    pub fn metrics(&self) -> AuthorizationCacheMetrics {
        AuthorizationCacheMetrics {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion::scalar::ScalarValue;
    use kalamdb_commons::{
        AuthorizationRelation, InvalidationStrategy, PolicyId, PrincipalExpr, TableId, UserId,
    };

    use super::*;

    fn cache_key(relation_generation: u64) -> AuthorizationCacheKey {
        let protected_table = TableId::from_strings("app", "messages");
        AuthorizationCacheKey {
            policy_id: PolicyId::new(protected_table, "member_read").unwrap(),
            policy_generation: 1,
            check: false,
            principal_id: UserId::new("alice"),
            relation_table: TableId::from_strings("app", "members"),
            relation_generation,
            snapshot_commit_seq: None,
        }
    }

    fn authorization_set() -> Arc<AuthorizationSet> {
        let protected_table = TableId::from_strings("app", "messages");
        let relation_table = TableId::from_strings("app", "members");
        Arc::new(AuthorizationSet::from_keys(
            AuthorizationRelation {
                protected_table,
                protected_keys: vec![1],
                relation_table: relation_table.clone(),
                relation_keys: vec![2],
                principal_column: 1,
                principal: PrincipalExpr::CurrentUser,
                static_predicates: Vec::new(),
                dependencies: vec![relation_table],
                invalidation: InvalidationStrategy::TargetedPrincipal,
            },
            vec![vec![ScalarValue::Utf8(Some("group-a".to_string()))]],
        ))
    }

    #[test]
    fn principal_churn_is_bounded_and_does_not_destroy_live_sets() {
        let cache = AuthorizationCache::default();
        let first = cache_key(0);
        cache.insert(first.clone(), authorization_set());
        let live = cache.get(&first).unwrap();
        for i in 0..MAX_CACHED_SCOPES {
            let mut key = cache_key(0);
            key.principal_id = UserId::new(format!("other-{i}"));
            cache.insert(key, Arc::clone(&live));
        }
        assert!(cache.peek(&first).is_none());
        assert_eq!(cache.sets.len(), MAX_CACHED_SCOPES);
        assert_eq!(cache.latest_keys.lock().unwrap().order.len(), MAX_CACHED_SCOPES);
    }

    #[test]
    fn membership_check_and_using_have_independent_generations() {
        let cache = AuthorizationCache::default();
        let read = cache_key(1);
        let check = AuthorizationCacheKey {
            check: true,
            ..read.clone()
        };
        let read_set = authorization_set();
        let check_set = authorization_set();
        cache.insert(read.clone(), Arc::clone(&read_set));
        cache.insert(check.clone(), Arc::clone(&check_set));
        assert!(Arc::ptr_eq(&cache.get(&read).unwrap(), &read_set));
        assert!(Arc::ptr_eq(&cache.get(&check).unwrap(), &check_set));
        cache.insert(cache_key(2), authorization_set());
        assert!(cache.peek(&read).is_none());
        assert!(Arc::ptr_eq(&cache.get(&check).unwrap(), &check_set));
    }

    #[test]
    fn inserting_new_generation_evicts_stale_scope_entry() {
        let cache = AuthorizationCache::default();
        let stale = cache_key(1);
        let current = cache_key(2);

        cache.insert(stale.clone(), authorization_set());
        cache.insert(current.clone(), authorization_set());

        assert!(cache.peek(&stale).is_none());
        assert!(cache.peek(&current).is_some());
    }
}
