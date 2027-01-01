use std::{
    collections::{HashMap, VecDeque},
    hash::Hash,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};

use dashmap::DashMap;

use crate::{AuthorizationCacheKey, AuthorizationSet};

const MAX_CACHED_SCOPES: usize = 16_384;
const MAX_CACHED_KEYS: usize = 512_000;

#[derive(Debug)]
struct ClockEntry<V> {
    value: V,
    referenced: AtomicBool,
}

#[derive(Debug)]
struct ClockIndex<S, K> {
    latest: HashMap<S, (K, usize)>,
    order: VecDeque<S>,
    total_weight: usize,
}

/// Generation-scoped CLOCK (second-chance LRU) cache bounded by both scope count
/// and total entry weight (e.g., total membership keys).
///
/// Reads take a shard read lock. Only inserts lock the eviction index.
#[derive(Debug)]
pub struct ClockScopedCache<S, K, V>
where
    S: Eq + Hash + Clone,
    K: Eq + Hash + Clone,
{
    entries: DashMap<K, ClockEntry<V>>,
    index: Mutex<ClockIndex<S, K>>,
    max_scopes: usize,
    max_weight: usize,
}

impl<S, K, V> Default for ClockScopedCache<S, K, V>
where
    S: Eq + Hash + Clone,
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn default() -> Self {
        Self::with_limits(MAX_CACHED_SCOPES, MAX_CACHED_KEYS)
    }
}

impl<S, K, V> ClockScopedCache<S, K, V>
where
    S: Eq + Hash + Clone,
    K: Eq + Hash + Clone,
    V: Clone,
{
    pub fn with_limits(max_scopes: usize, max_weight: usize) -> Self {
        Self {
            entries: DashMap::new(),
            index: Mutex::new(ClockIndex {
                latest: HashMap::new(),
                order: VecDeque::new(),
                total_weight: 0,
            }),
            max_scopes: max_scopes.max(1),
            max_weight: max_weight.max(1),
        }
    }

    pub fn peek(&self, key: &K) -> Option<V> {
        self.entries.get(key).map(|entry| entry.value().value.clone())
    }

    pub fn get(&self, key: &K) -> Option<V> {
        self.entries.get(key).map(|entry| {
            entry.value().referenced.store(true, Ordering::Relaxed);
            entry.value().value.clone()
        })
    }

    pub fn insert(&self, scope: S, key: K, value: V, weight: usize) {
        // The caller still owns the result. One oversized principal must not
        // evict the entire working set or exceed the retained key budget.
        if weight > self.max_weight {
            return;
        }
        let mut index = self.index.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((stale_key, old_weight)) =
            index.latest.insert(scope.clone(), (key.clone(), weight))
        {
            index.total_weight =
                index.total_weight.saturating_sub(old_weight).saturating_add(weight);
            if stale_key != key {
                self.entries.remove(&stale_key);
            }
        } else {
            index.total_weight = index.total_weight.saturating_add(weight);
            index.order.push_back(scope.clone());
        }

        self.entries.insert(
            key,
            ClockEntry {
                value,
                referenced: AtomicBool::new(false),
            },
        );

        // Give each entry one second chance. Concurrent hits cannot keep
        // refreshing all entries indefinitely or leave the cache over budget.
        let first_pass = index.order.len();
        for scanned in 0..first_pass.saturating_mul(2) {
            if index.latest.len() <= self.max_scopes && index.total_weight <= self.max_weight {
                break;
            }
            let Some(candidate) = index.order.pop_front() else {
                break;
            };
            if candidate == scope && index.latest.len() > 1 {
                index.order.push_back(candidate);
                continue;
            }
            let Some((candidate_key, _)) = index.latest.get(&candidate) else {
                continue;
            };
            let second_chance = self
                .entries
                .get(candidate_key)
                .is_some_and(|e| e.value().referenced.swap(false, Ordering::Relaxed));
            if scanned < first_pass && second_chance {
                index.order.push_back(candidate);
                continue;
            }
            if let Some((evicted_key, evicted_weight)) = index.latest.remove(&candidate) {
                index.total_weight = index.total_weight.saturating_sub(evicted_weight);
                self.entries.remove(&evicted_key);
            }
        }
    }
}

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

/// Principal- and generation-scoped cache of immutable authorization sets.
#[derive(Debug, Default)]
pub struct AuthorizationCache {
    inner: ClockScopedCache<AuthorizationCacheScope, AuthorizationCacheKey, Arc<AuthorizationSet>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

impl AuthorizationCache {
    pub fn with_limits(max_scopes: usize, max_keys: usize) -> Self {
        Self {
            inner: ClockScopedCache::with_limits(max_scopes, max_keys),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        }
    }

    pub fn peek(&self, key: &AuthorizationCacheKey) -> Option<Arc<AuthorizationSet>> {
        self.inner.peek(key)
    }

    pub fn get(&self, key: &AuthorizationCacheKey) -> Option<Arc<AuthorizationSet>> {
        let value = self.inner.get(key);
        if value.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        value
    }

    pub fn insert(&self, key: AuthorizationCacheKey, set: Arc<AuthorizationSet>) {
        let scope = AuthorizationCacheScope::from(&key);
        let weight = set.key_count();
        self.inner.insert(scope, key, set, weight);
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
            relation_instance: 1,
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
    fn principal_churn_is_bounded_and_retains_hot_entries() {
        let cache = AuthorizationCache::with_limits(8, 1024);
        let hot = cache_key(0);
        cache.insert(hot.clone(), authorization_set());
        let live = cache.get(&hot).unwrap();
        for i in 0..8 {
            let mut key = cache_key(0);
            key.principal_id = UserId::new(format!("cold-{i}"));
            cache.insert(key, Arc::clone(&live));
        }
        assert!(cache.peek(&hot).is_some());
        assert_eq!(cache.inner.entries.len(), 8);
        for i in 8..24 {
            let mut key = cache_key(0);
            key.principal_id = UserId::new(format!("cold-{i}"));
            cache.insert(key, Arc::clone(&live));
        }
        assert!(cache.peek(&hot).is_none());
        assert_eq!(cache.inner.entries.len(), 8);
    }

    #[test]
    fn key_budget_bounds_total_cached_keys() {
        let cache = AuthorizationCache::with_limits(64, 3);
        let live = authorization_set();
        for i in 0..10 {
            let mut key = cache_key(0);
            key.principal_id = UserId::new(format!("user-{i}"));
            cache.insert(key, Arc::clone(&live));
        }
        assert!(cache.inner.entries.len() <= 3);
        assert!(cache.inner.index.lock().unwrap().total_weight <= 3);
    }

    #[test]
    fn replacement_provider_does_not_reuse_a_matching_membership_epoch() {
        let cache = AuthorizationCache::default();
        let mut key = cache_key(2);
        cache.insert(key.clone(), authorization_set());
        assert!(cache.get(&key).is_some());
        key.relation_instance += 1;
        assert!(cache.get(&key).is_none());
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
