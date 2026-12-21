//! Keep only live principals. SQL binds still use the full generation fence.
use datafusion::scalar::ScalarValue;
use kalamdb_commons::{models::rows::Row, UserId};
use kalamdb_rls::MembershipEpoch;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
};

// Separate policies may bind the same principal with different keys, bounds or predicates.
type Dependency = (String, Vec<String>);
type Principals = HashMap<String, Weak<Lease>>;

#[derive(Default)]
pub(super) struct LiveMemberships(Mutex<HashMap<Dependency, Principals>>);

struct Lease {
    registry: Weak<LiveMemberships>,
    dependency: Dependency,
    principal: UserId,
    stale: AtomicBool,
}

impl MembershipEpoch for Lease {
    fn authorization_generation(&self) -> u64 {
        0
    }
    fn has_active_authorization_mutations(&self) -> bool {
        self.stale.load(Ordering::Acquire)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        let mut columns = registry.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(users) = columns.get_mut(&self.dependency) {
            // A new bind can replace a retiring lease before this drop acquires the lock.
            if users
                .get(self.principal.as_str())
                .is_some_and(|w| std::ptr::eq(w.as_ptr(), self))
            {
                users.remove(self.principal.as_str());
            }
            if users.is_empty() {
                columns.remove(&self.dependency);
            }
        }
    }
}

impl LiveMemberships {
    pub(super) fn watch(
        self: &Arc<Self>,
        column: &str,
        inputs: Vec<String>,
        user: &UserId,
    ) -> Arc<dyn MembershipEpoch> {
        let mut columns = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let dependency = (column.to_owned(), inputs);
        let users = columns.entry(dependency.clone()).or_default();
        if let Some(lease) = users.get(user.as_str()).and_then(Weak::upgrade) {
            return lease;
        }
        let lease = Arc::new(Lease {
            registry: Arc::downgrade(self),
            dependency,
            principal: user.clone(),
            stale: AtomicBool::new(false),
        });
        users.insert(user.as_str().to_owned(), Arc::downgrade(&lease));
        lease
    }

    /// Caller holds the global write fence. Empty input means the mutation scope is unknown.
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
        let mut retired = Vec::new();
        let mut columns = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if columns.is_empty() {
            return;
        }
        let mut known = false;
        for (row, other) in images {
            known = true;
            for ((column, inputs), users) in columns.iter_mut() {
                if other.is_some_and(|other| {
                    std::iter::once(column).chain(inputs).all(|key| {
                        matches!((value(row,key),value(other,key)), (Some(a),Some(b)) if a == b)
                    })
                }) {
                    continue;
                }
                match value(row, column) {
                    Some(ScalarValue::Utf8(Some(id)) | ScalarValue::LargeUtf8(Some(id))) => {
                        if let Some(lease) = users.remove(id).and_then(|w| w.upgrade()) {
                            retired.push(lease);
                        }
                    },
                    _ => retired.extend(users.drain().filter_map(|(_, w)| w.upgrade())),
                }
            }
        }
        if !known {
            for users in columns.values_mut() {
                retired.extend(users.drain().filter_map(|(_, w)| w.upgrade()));
            }
        }
        for lease in &retired {
            lease.stale.store(true, Ordering::Release);
        }
        // Lease::drop takes the lock. Never release the last strong reference inside it.
        drop(columns);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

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
        assert!(registry.0.lock().unwrap().is_empty());
        drop(watch("one-shot"));
        assert!(registry.0.lock().unwrap().is_empty());
    }
}
