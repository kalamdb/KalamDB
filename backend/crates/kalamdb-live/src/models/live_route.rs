use std::{collections::HashSet, sync::Arc};

use datafusion_common::ScalarValue;

/// Principal-bound candidate route for one shared-table live subscription.
///
/// `Keyed` stores conversation/owner values behind an `Arc` so indexing and unindexing
/// share the set instead of cloning every scalar on each registry update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LiveRoute {
    Broadcast,
    Deny,
    Keyed(Arc<HashSet<(Arc<str>, ScalarValue)>>),
}

impl LiveRoute {
    pub(crate) fn filtered(self, filter: Option<&kalamdb_row_filter::RowFilter>) -> Self {
        let Some(filter) = filter else {
            return self;
        };
        let Self::Keyed(mut keys) = self else {
            return self;
        };
        if keys.iter().any(|(name, value)| !filter.permits_key(name, value)) {
            Arc::make_mut(&mut keys).retain(|(name, value)| filter.permits_key(name, value));
            Arc::make_mut(&mut keys).shrink_to_fit();
        }
        Self::Keyed(keys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kalamdb_row_filter::RowFilter;

    #[test]
    fn narrow_only_proven_equalities_and_preserve_other_policy_branches() {
        let route = LiveRoute::Keyed(Arc::new(HashSet::from([
            (Arc::from("room"), ScalarValue::from("a")),
            (Arc::from("room"), ScalarValue::from("b")),
            (Arc::from("owner"), ScalarValue::from("alice")),
        ])));
        let filter = RowFilter::parse("'a' = room AND active = true").unwrap();
        let LiveRoute::Keyed(keys) = route.clone().filtered(Some(&filter)) else {
            panic!()
        };
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&(Arc::from("room"), ScalarValue::from("a"))));
        assert!(keys.contains(&(Arc::from("owner"), ScalarValue::from("alice"))));
        for query in ["room = 'a' OR active = true", "room != 'b'", "other = 'a'"] {
            assert_eq!(route.clone().filtered(Some(&RowFilter::parse(query).unwrap())), route);
        }
    }
}
