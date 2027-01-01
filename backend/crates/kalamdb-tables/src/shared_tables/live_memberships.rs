//! Keep only live principals. SQL binds use striped per-principal epochs.
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Weak,
};

use dashmap::DashMap;
use datafusion::scalar::ScalarValue;
use kalamdb_commons::{models::rows::Row, UserId};
use kalamdb_rls::MembershipEpoch;

use super::scope_impact::{scope_mutation_impact, ScopeMutationImpact};

// Separate policies may bind the same principal with different keys, bounds or predicates.
type Dependency = (String, Vec<String>);
type Principals = Arc<DashMap<String, Weak<Lease>>>;

#[derive(Default)]
pub(super) struct LiveMemberships(DashMap<Dependency, Principals>);

struct Lease {
    registry: Weak<LiveMemberships>,
    dependency: Dependency,
    principal: UserId,
    stale: AtomicBool,
}

impl MembershipEpoch for Lease {
    #[inline]
    fn authorization_generation(&self) -> u64 {
        0
    }

    #[inline]
    fn has_active_authorization_mutations(&self) -> bool {
        self.stale.load(Ordering::Acquire)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        if let Some(users) = registry.0.get(&self.dependency).map(|e| Arc::clone(e.value())) {
            // A new bind can replace a retiring lease before this drop runs.
            users.remove_if(self.principal.as_str(), |_, w| std::ptr::eq(w.as_ptr(), self));
            if users.is_empty() {
                registry.0.remove_if(&self.dependency, |_, bucket| bucket.is_empty());
            }
        }
    }
}

impl Drop for LiveMemberships {
    fn drop(&mut self) {
        // After a provider replacement, writes reach a different registry.
        // Retire existing subscriptions so they bind to the new one.
        self.invalidate(std::iter::empty());
    }
}

impl LiveMemberships {
    #[inline]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn watch(
        self: &Arc<Self>,
        column: &str,
        inputs: Vec<String>,
        user: &UserId,
    ) -> Arc<dyn MembershipEpoch> {
        let dependency = (column.to_owned(), inputs);
        // Pin the outer bucket until registration completes. Lease::drop may
        // otherwise detach an empty bucket between lookup and insertion.
        let users = self
            .0
            .get(&dependency)
            .unwrap_or_else(|| self.0.entry(dependency.clone()).or_default().downgrade());
        // Simultaneous subscriptions for one user must share a lease. Replacing
        // a still-live weak pointer would leave one session outside revocation.
        let mut slot = users.entry(user.as_str().to_owned()).or_default();
        if let Some(lease) = slot.upgrade() {
            return lease;
        }
        let lease = Arc::new(Lease {
            registry: Arc::downgrade(self),
            dependency,
            principal: user.clone(),
            stale: AtomicBool::new(false),
        });
        *slot = Arc::downgrade(&lease);
        lease
    }

    /// Caller holds the mutation guard. Empty input means the mutation scope is unknown.
    pub(super) fn invalidate<'a>(&self, rows: impl IntoIterator<Item = &'a Row>) {
        self.invalidate_by(rows, |row, column| row.values.get(column));
    }

    /// Only a full UPDATE pair can prove that an existing evaluator still
    /// represents exactly the same membership. Unknown values fail closed.
    pub(super) fn invalidate_updates<'a>(
        &self,
        pairs: impl IntoIterator<Item = (&'a Row, &'a Row)>,
    ) {
        let images = pairs
            .into_iter()
            .flat_map(|(before, after)| [(before, Some(after)), (after, Some(before))]);
        self.invalidate_images(images, |row, column| row.values.get(column));
    }

    pub(super) fn invalidate_by<'a, T: 'a>(
        &self,
        rows: impl IntoIterator<Item = &'a T>,
        value: impl Fn(&'a T, &str) -> Option<&'a ScalarValue>,
    ) {
        self.invalidate_images(rows.into_iter().map(|row| (row, None)), value);
    }

    fn invalidate_images<'a, T: 'a>(
        &self,
        images: impl IntoIterator<Item = (&'a T, Option<&'a T>)>,
        value: impl Fn(&'a T, &str) -> Option<&'a ScalarValue>,
    ) {
        if self.0.is_empty() {
            return;
        }
        // Snapshot dependency entries so Lease::drop never contends on outer shards.
        let deps: Vec<(Dependency, Principals)> = self
            .0
            .iter()
            .map(|entry| (entry.key().clone(), Arc::clone(entry.value())))
            .collect();
        if deps.is_empty() {
            return;
        }
        let images: Vec<(&'a T, Option<&'a T>)> = images.into_iter().collect();
        let mut retired = Vec::new();
        for ((column, inputs), users) in &deps {
            match scope_mutation_impact(column, inputs, &images, &value) {
                ScopeMutationImpact::Global => drain_users(users, &mut retired),
                ScopeMutationImpact::Principals(principals) => {
                    for id in principals {
                        if let Some((_, weak)) = users.remove(id) {
                            if let Some(lease) = weak.upgrade() {
                                retired.push(lease);
                            }
                        }
                    }
                },
            }
        }
        for lease in &retired {
            lease.stale.store(true, Ordering::Release);
        }
        // Drop strong references after retiring so Lease::drop runs outside any DashMap ref.
        drop(retired);
    }
}

fn drain_users(users: &DashMap<String, Weak<Lease>>, retired: &mut Vec<Arc<Lease>>) {
    let keys: Vec<String> = users.iter().map(|entry| entry.key().clone()).collect();
    for key in keys {
        if let Some((_, weak)) = users.remove(&key) {
            if let Some(lease) = weak.upgrade() {
                retired.push(lease);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn retired_provider_invalidates_outstanding_membership_leases() {
        let registry = Arc::new(LiveMemberships::default());
        let lease = registry.watch("member", vec!["room".into()], &UserId::new("alice"));
        let provider_clone = registry.clone();
        drop(registry);
        assert!(!lease.has_active_authorization_mutations());
        drop(provider_clone);
        assert!(lease.has_active_authorization_mutations());
    }

    #[test]
    fn progress_preserves_live_access_but_key_bound_filter_and_principal_changes_retire_it() {
        let registry = Arc::new(LiveMemberships::default());
        let row = |values: [&str; 5]| {
            Row::new(
                ["member", "room", "floor", "role", "progress"]
                    .into_iter()
                    .zip(values)
                    .map(|(k, v)| (k.to_owned(), ScalarValue::from(v)))
                    .collect(),
            )
        };
        let before = row(["alice", "a", "1", "member", "3"]);
        let watch = |user: &str| {
            registry.watch(
                "member",
                vec!["room".into(), "floor".into(), "role".into()],
                &UserId::new(user),
            )
        };
        let lease = watch("alice");
        let strict = registry.watch("member", vec!["progress".into()], &UserId::new("alice"));
        registry.invalidate_updates([(&before, &row(["alice", "a", "1", "member", "4"]))]);
        assert!(!lease.has_active_authorization_mutations());
        assert!(strict.has_active_authorization_mutations());
        let bob = watch("bob");
        for changed in [
            row(["alice", "b", "1", "member", "3"]),
            row(["alice", "a", "2", "member", "3"]),
            row(["alice", "a", "1", "admin", "3"]),
            Row::new(BTreeMap::from([("member".into(), ScalarValue::from("alice"))])),
            row(["bob", "a", "1", "member", "3"]),
        ] {
            let current = watch("alice");
            registry.invalidate_updates([(&before, &changed)]);
            assert!(current.has_active_authorization_mutations());
        }
        assert!(bob.has_active_authorization_mutations());
    }

    #[test]
    fn ordinal_insert_invalidates_only_matching_principal() {
        let registry = Arc::new(LiveMemberships::default());
        let alice = registry.watch("member", vec![], &UserId::new("alice"));
        let bob = registry.watch("member", vec![], &UserId::new("bob"));
        let rows = [vec![ScalarValue::from("room"), ScalarValue::from("bob")]];
        registry.invalidate_by(&rows, |row, column| {
            assert_eq!(column, "member");
            row.get(1)
        });
        assert!(!alice.has_active_authorization_mutations());
        assert!(bob.has_active_authorization_mutations());
    }

    #[test]
    fn changing_principal_retires_both_leases_and_releases_idle_entries() {
        let registry = Arc::new(LiveMemberships::default());
        let watch = |id: &str| registry.watch("member", vec![], &UserId::new(id));
        let row = |id: &str| Row::new(BTreeMap::from([("member".into(), ScalarValue::from(id))]));
        let (a, b, c) = (watch("a"), watch("b"), watch("c"));
        registry.invalidate([&row("a"), &row("b")]);
        assert!(a.has_active_authorization_mutations());
        assert!(b.has_active_authorization_mutations());
        assert!(!c.has_active_authorization_mutations());
        let rebound = watch("a");
        drop(a);
        assert!(!rebound.has_active_authorization_mutations());
        registry.invalidate(std::iter::empty());
        assert!(c.has_active_authorization_mutations());
        assert!(rebound.has_active_authorization_mutations());
        drop((b, c, rebound));
        assert!(registry.0.is_empty());
        drop(watch("one-shot"));
        assert!(registry.0.is_empty());
    }
}
