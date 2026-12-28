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

type Principals = HashMap<String, Weak<Lease>>;

#[derive(Default)]
pub(super) struct LiveMemberships(Mutex<HashMap<String, Principals>>);

struct Lease {
    registry: Weak<LiveMemberships>,
    column: String,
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
        if let Some(users) = columns.get_mut(&self.column) {
            // A new bind can replace a retiring lease before this drop acquires the lock.
            if users
                .get(self.principal.as_str())
                .is_some_and(|w| std::ptr::eq(w.as_ptr(), self))
            {
                users.remove(self.principal.as_str());
            }
            if users.is_empty() {
                columns.remove(&self.column);
            }
        }
    }
}

impl LiveMemberships {
    pub(super) fn watch(self: &Arc<Self>, column: &str, user: &UserId) -> Arc<dyn MembershipEpoch> {
        let mut columns = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let users = columns.entry(column.to_owned()).or_default();
        if let Some(lease) = users.get(user.as_str()).and_then(Weak::upgrade) {
            return lease;
        }
        let lease = Arc::new(Lease {
            registry: Arc::downgrade(self),
            column: column.to_owned(),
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

    pub(super) fn invalidate_by<'a, T: 'a>(
        &self,
        rows: impl IntoIterator<Item = &'a T>,
        value: impl Fn(&'a T, &str) -> Option<&'a ScalarValue>,
    ) {
        let mut retired = Vec::new();
        let mut columns = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if columns.is_empty() {
            return;
        }
        let mut known = false;
        for row in rows {
            known = true;
            for (column, users) in columns.iter_mut() {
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
    fn ordinal_insert_invalidates_only_matching_principal() {
        let registry = Arc::new(LiveMemberships::default());
        let alice = registry.watch("member", &UserId::new("alice"));
        let bob = registry.watch("member", &UserId::new("bob"));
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
        let watch = |id: &str| registry.watch("member", &UserId::new(id));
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
