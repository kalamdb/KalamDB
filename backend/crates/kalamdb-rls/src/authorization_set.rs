use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use datafusion::scalar::ScalarValue;
use kalamdb_commons::{
    models::row_level_security::MembershipLowerBound, models::rows::Row, schemas::TableDefinition,
    AuthorizationRelation, PolicyScalar, PredicateOperator, ScalarPredicate, UserId,
};

use crate::row_access::{scalar_equals_policy, scalar_equals_principal};

/// Shareable, memory-compact key/floor table built from a relation table scan.
///
/// Wrapped in an [`Arc`] so multiple policies reading the same relation shape
/// share one allocation in memory.
#[derive(Debug, Clone)]
pub struct AuthorizationKeys {
    inner: AuthorizationKeysInner,
}

#[derive(Debug, Clone)]
enum AuthorizationKeysInner {
    Single(CompactMap<()>),
    Bounded(CompactMap<i64>, Option<i64>),
    Composite(HashSet<Vec<ScalarValue>>),
}

/// Type-specialized map that stores `Utf8` keys as `Box<str>` (16 B) and
/// `Int64` keys as `i64` (8 B) instead of full `ScalarValue` enums (~48 B),
/// falling back to `ScalarValue` only for other or mixed types.
/// `CompactMap<()>` has zero value overhead and acts as a compact set.
#[derive(Debug, Clone)]
enum CompactMap<V> {
    Empty,
    Utf8(HashMap<Box<str>, V>),
    Int64(HashMap<i64, V>),
    Other(HashMap<ScalarValue, V>),
}

impl<V> CompactMap<V> {
    fn insert_with(&mut self, key: ScalarValue, value: V, merge: impl FnOnce(&mut V, V)) {
        if key.is_null() {
            return;
        }
        match self {
            Self::Empty => match key {
                ScalarValue::Utf8(Some(s)) => {
                    *self = Self::Utf8(HashMap::from([(s.into_boxed_str(), value)]));
                },
                ScalarValue::Int64(Some(n)) => {
                    *self = Self::Int64(HashMap::from([(n, value)]));
                },
                other => {
                    *self = Self::Other(HashMap::from([(other, value)]));
                },
            },
            Self::Utf8(map) => match key {
                ScalarValue::Utf8(Some(s)) => {
                    if let Some(existing) = map.get_mut(s.as_str()) {
                        merge(existing, value);
                    } else {
                        map.insert(s.into_boxed_str(), value);
                    }
                },
                other => {
                    let mut promoted: HashMap<ScalarValue, V> = map
                        .drain()
                        .map(|(s, v)| (ScalarValue::Utf8(Some(s.into_string())), v))
                        .collect();
                    insert_or_merge(&mut promoted, other, value, merge);
                    *self = Self::Other(promoted);
                },
            },
            Self::Int64(map) => match key {
                ScalarValue::Int64(Some(n)) => insert_or_merge(map, n, value, merge),
                other => {
                    let mut promoted: HashMap<ScalarValue, V> =
                        map.drain().map(|(n, v)| (ScalarValue::Int64(Some(n)), v)).collect();
                    insert_or_merge(&mut promoted, other, value, merge);
                    *self = Self::Other(promoted);
                },
            },
            Self::Other(map) => insert_or_merge(map, key, value, merge),
        }
    }

    #[inline]
    fn get(&self, key: &ScalarValue) -> Option<&V> {
        match self {
            Self::Empty => None,
            Self::Utf8(map) => match key {
                ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => map.get(s.as_str()),
                _ => None,
            },
            Self::Int64(map) => match key {
                ScalarValue::Int64(Some(n)) => map.get(n),
                _ => None,
            },
            Self::Other(map) => map.get(key),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Utf8(map) => map.len(),
            Self::Int64(map) => map.len(),
            Self::Other(map) => map.len(),
        }
    }

    fn to_scalars(&self) -> Vec<ScalarValue> {
        match self {
            Self::Empty => Vec::new(),
            Self::Utf8(map) => map.keys().map(|s| ScalarValue::Utf8(Some(s.to_string()))).collect(),
            Self::Int64(map) => map.keys().map(|&n| ScalarValue::Int64(Some(n))).collect(),
            Self::Other(map) => map.keys().cloned().collect(),
        }
    }
}

fn insert_or_merge<K: Eq + std::hash::Hash, V>(
    map: &mut HashMap<K, V>,
    key: K,
    value: V,
    merge: impl FnOnce(&mut V, V),
) {
    match map.entry(key) {
        std::collections::hash_map::Entry::Occupied(mut e) => merge(e.get_mut(), value),
        std::collections::hash_map::Entry::Vacant(e) => {
            e.insert(value);
        },
    }
}

impl AuthorizationKeys {
    pub fn key_count(&self) -> usize {
        match &self.inner {
            AuthorizationKeysInner::Single(keys) => keys.len(),
            AuthorizationKeysInner::Bounded(floors, _) => floors.len(),
            AuthorizationKeysInner::Composite(keys) => keys.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.key_count() == 0
    }
}

#[derive(Debug, Clone)]
pub struct AuthorizationSet {
    relation: AuthorizationRelation,
    bound: Option<MembershipLowerBound>,
    keys: Arc<AuthorizationKeys>,
}

impl AuthorizationSet {
    pub fn from_keys(relation: AuthorizationRelation, keys: Vec<Vec<ScalarValue>>) -> Self {
        let inner = if relation.relation_keys.len() == 1 {
            let mut map = CompactMap::Empty;
            for mut key in keys {
                if key.len() == 1 && !key[0].is_null() {
                    map.insert_with(key.swap_remove(0), (), |_, _| {});
                }
            }
            AuthorizationKeysInner::Single(map)
        } else {
            AuthorizationKeysInner::Composite(
                keys.into_iter().filter(|key| !key.iter().any(ScalarValue::is_null)).collect(),
            )
        };
        Self {
            relation,
            bound: None,
            keys: Arc::new(AuthorizationKeys { inner }),
        }
    }

    pub fn from_shared_keys(
        relation: AuthorizationRelation,
        bound: Option<MembershipLowerBound>,
        keys: Arc<AuthorizationKeys>,
    ) -> Self {
        Self {
            relation,
            bound,
            keys,
        }
    }

    pub fn shared_keys(&self) -> Arc<AuthorizationKeys> {
        Arc::clone(&self.keys)
    }

    pub fn from_memberships<'a>(
        relation: AuthorizationRelation,
        bound: Option<MembershipLowerBound>,
        relation_table: &TableDefinition,
        principal: &UserId,
        rows: impl IntoIterator<Item = &'a Row>,
    ) -> Self {
        let Some(bound) = bound else {
            return Self::from_relation_rows(relation, relation_table, principal, rows);
        };
        let mut floors = CompactMap::Empty;
        let mut min_floor: Option<i64> = None;
        if let Some((principal_col, static_cols)) =
            resolve_relation_filter(relation_table, &relation)
        {
            if let [key_id] = relation.relation_keys.as_slice() {
                if let (Some(key_col), Some(bound_col)) = (
                    col_name(relation_table, *key_id),
                    col_name(relation_table, bound.relation_column),
                ) {
                    for row in rows {
                        if !relation_row_applies(principal_col, &static_cols, row, principal) {
                            continue;
                        }
                        let Some(key) = row.values.get(key_col).filter(|v| !v.is_null()) else {
                            continue;
                        };
                        let Some(ScalarValue::Int64(Some(floor))) = row.values.get(bound_col)
                        else {
                            continue;
                        };
                        // EXISTS succeeds if any matching row admits this value.
                        min_floor = Some(min_floor.map_or(*floor, |min| min.min(*floor)));
                        floors
                            .insert_with(key.clone(), *floor, |min, next| *min = (*min).min(next));
                    }
                }
            }
        }
        Self {
            relation,
            bound: Some(bound),
            keys: Arc::new(AuthorizationKeys {
                inner: AuthorizationKeysInner::Bounded(floors, min_floor),
            }),
        }
    }

    pub fn from_relation_rows<'a>(
        relation: AuthorizationRelation,
        relation_table: &TableDefinition,
        principal: &UserId,
        rows: impl IntoIterator<Item = &'a Row>,
    ) -> Self {
        let Some((principal_col, static_cols)) = resolve_relation_filter(relation_table, &relation)
        else {
            return Self::from_keys(relation, Vec::new());
        };
        let Some(key_cols) = relation
            .relation_keys
            .iter()
            .map(|id| col_name(relation_table, *id))
            .collect::<Option<Vec<_>>>()
        else {
            return Self::from_keys(relation, Vec::new());
        };

        if let [key_col] = key_cols.as_slice() {
            let mut map = CompactMap::Empty;
            for row in rows {
                if relation_row_applies(principal_col, &static_cols, row, principal) {
                    if let Some(value) = row.values.get(*key_col).filter(|v| !v.is_null()) {
                        map.insert_with(value.clone(), (), |_, _| {});
                    }
                }
            }
            return Self {
                relation,
                bound: None,
                keys: Arc::new(AuthorizationKeys {
                    inner: AuthorizationKeysInner::Single(map),
                }),
            };
        }

        let keys = rows
            .into_iter()
            .filter(|row| relation_row_applies(principal_col, &static_cols, row, principal))
            .filter_map(|row| {
                key_cols
                    .iter()
                    .map(|name| row.values.get(*name).cloned())
                    .collect::<Option<Vec<_>>>()
            })
            .collect();
        Self::from_keys(relation, keys)
    }

    pub(crate) fn lower_bound(&self) -> Option<MembershipLowerBound> {
        match (&self.keys.inner, self.bound) {
            (AuthorizationKeysInner::Bounded(_, _), Some(bound)) => Some(bound),
            _ => None,
        }
    }

    pub fn key_count(&self) -> usize {
        self.keys.key_count()
    }

    pub fn floor_for_key(&self, key: &ScalarValue) -> Option<i64> {
        match &self.keys.inner {
            AuthorizationKeysInner::Bounded(floors, _) => floors.get(key).copied(),
            _ => None,
        }
    }

    /// Computed once while building the shared map. An unfiltered scan should
    /// not walk the caller's full membership list again on every cache hit.
    pub fn min_floor(&self) -> Option<i64> {
        match &self.keys.inner {
            AuthorizationKeysInner::Bounded(_, min) => *min,
            _ => None,
        }
    }

    pub(crate) fn contains_protected_row_named<S: AsRef<str>>(
        &self,
        key_cols: &[S],
        bound_col: Option<&str>,
        row: &Row,
    ) -> bool {
        if let (AuthorizationKeysInner::Bounded(floors, _), Some(bound)) =
            (&self.keys.inner, self.bound)
        {
            let ([key_col], Some(bound_col)) = (key_cols, bound_col) else {
                return false;
            };
            let Some(&floor) = row.values.get(key_col.as_ref()).and_then(|k| floors.get(k)) else {
                return false;
            };
            let Some(ScalarValue::Int64(Some(value))) = row.values.get(bound_col) else {
                return false;
            };
            return if bound.inclusive {
                *value >= floor
            } else {
                *value > floor
            };
        }
        if let [key_col] = key_cols {
            return row.values.get(key_col.as_ref()).is_some_and(|value| {
                !value.is_null() && self.contains_key(std::slice::from_ref(value))
            });
        }
        let key = key_cols
            .iter()
            .map(|name| row.values.get(name.as_ref()).cloned())
            .collect::<Option<Vec<_>>>();
        key.is_some_and(|key| self.contains_key(&key))
    }

    pub fn contains_protected_row(&self, table: &TableDefinition, row: &Row) -> bool {
        let Some(key_cols) = self
            .relation
            .protected_keys
            .iter()
            .map(|id| col_name(table, *id))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        let bound_col = self.bound.and_then(|b| col_name(table, b.protected_column));
        self.contains_protected_row_named(&key_cols, bound_col, row)
    }

    /// Candidate selection only. Always check the resolved protected row before delivery.
    pub fn contains_key(&self, key: &[ScalarValue]) -> bool {
        if key.iter().any(ScalarValue::is_null) {
            return false;
        }
        match &self.keys.inner {
            AuthorizationKeysInner::Single(keys) => matches!(key, [v] if keys.get(v).is_some()),
            AuthorizationKeysInner::Bounded(floors, _) => {
                matches!(key, [v] if floors.get(v).is_some())
            },
            AuthorizationKeysInner::Composite(keys) => keys.contains(key),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub(crate) fn bounded_keys(&self, max: usize) -> Option<Vec<ScalarValue>> {
        (self.key_count() <= max).then(|| self.single_keys()).flatten()
    }

    pub(crate) fn single_keys(&self) -> Option<Vec<ScalarValue>> {
        match &self.keys.inner {
            AuthorizationKeysInner::Single(keys) => Some(keys.to_scalars()),
            AuthorizationKeysInner::Bounded(floors, _) => Some(floors.to_scalars()),
            AuthorizationKeysInner::Composite(_) => None,
        }
    }
}

fn col_name(table: &TableDefinition, column_id: u64) -> Option<&str> {
    table
        .columns
        .iter()
        .find(|column| column.column_id == column_id)
        .map(|column| column.column_name.as_str())
}

fn resolve_relation_filter<'a>(
    table: &'a TableDefinition,
    relation: &'a AuthorizationRelation,
) -> Option<(&'a str, Vec<(&'a str, &'a ScalarPredicate)>)> {
    let principal_col = col_name(table, relation.principal_column)?;
    let static_cols = relation
        .static_predicates
        .iter()
        .map(|p| col_name(table, p.column_id).map(|name| (name, p)))
        .collect::<Option<Vec<_>>>()?;
    Some((principal_col, static_cols))
}

fn relation_row_applies(
    principal_col: &str,
    static_cols: &[(&str, &ScalarPredicate)],
    row: &Row,
    principal: &UserId,
) -> bool {
    row.values
        .get(principal_col)
        .is_some_and(|value| scalar_equals_principal(value, principal))
        && static_cols.iter().all(|(name, predicate)| {
            row.values.get(*name).is_some_and(|value| {
                if value.is_null() || matches!(predicate.value, PolicyScalar::Null) {
                    return false;
                }
                let eq = scalar_equals_policy(value, &predicate.value);
                match predicate.operator {
                    PredicateOperator::Eq => eq,
                    PredicateOperator::NotEq => !eq,
                }
            })
        })
}

#[cfg(test)]
mod tests {
    use datafusion::scalar::ScalarValue;
    use kalamdb_commons::{
        datatypes::KalamDataType,
        schemas::{ColumnDefinition, TableOptions, TableType},
        InvalidationStrategy, PolicyScalar, PrincipalExpr, SchemaId, TableId, TableName,
    };

    use super::*;

    fn membership_table() -> TableDefinition {
        TableDefinition::new(
            SchemaId::new("app"),
            TableName::new("members"),
            TableType::Shared,
            vec![
                ColumnDefinition::primary_key(1, "user_id", 1, KalamDataType::Text),
                ColumnDefinition::simple(2, "group_id", 2, KalamDataType::Text),
                ColumnDefinition::simple(3, "status", 3, KalamDataType::Text),
                ColumnDefinition::simple(4, "position", 4, KalamDataType::BigInt),
            ],
            TableOptions::shared(),
            None,
        )
        .unwrap()
    }

    fn relation_with_status_not_equal() -> AuthorizationRelation {
        let relation_table = TableId::from_strings("app", "members");
        AuthorizationRelation {
            protected_table: TableId::from_strings("app", "messages"),
            protected_keys: vec![2],
            relation_table: relation_table.clone(),
            relation_keys: vec![2],
            principal_column: 1,
            principal: PrincipalExpr::CurrentUser,
            static_predicates: vec![ScalarPredicate {
                column_id: 3,
                operator: PredicateOperator::NotEq,
                value: PolicyScalar::String("blocked".to_string()),
            }],
            dependencies: vec![relation_table],
            invalidation: InvalidationStrategy::TargetedPrincipal,
        }
    }

    #[test]
    fn membership_floor_is_per_key_and_principal_and_requires_a_value() {
        let table = membership_table();
        let floor = 9_007_199_254_740_993_i64;
        let seat = |user: &str, group: &str, status: &str, position: Option<i64>| {
            Row::from_vec(vec![
                ("user_id".into(), ScalarValue::Utf8(Some(user.into()))),
                ("group_id".into(), ScalarValue::Utf8(Some(group.into()))),
                ("status".into(), ScalarValue::Utf8(Some(status.into()))),
                ("position".into(), ScalarValue::Int64(position)),
            ])
        };
        let rows = [
            seat("alice", "a", "active", Some(floor + 1)),
            seat("alice", "a", "active", Some(floor)),
            seat("alice", "a", "blocked", Some(1)),
            seat("alice", "b", "active", Some(1)),
            seat("alice", "c", "active", None),
            seat("bob", "a", "active", Some(1)),
        ];
        for inclusive in [false, true] {
            let set = AuthorizationSet::from_memberships(
                relation_with_status_not_equal(),
                Some(MembershipLowerBound {
                    protected_column: 4,
                    relation_column: 4,
                    inclusive,
                }),
                &table,
                &UserId::new("alice"),
                &rows,
            );
            let visible = |group, position| {
                set.contains_protected_row(&table, &seat("writer", group, "active", position))
            };
            assert!(!visible("a", None));
            assert!(!visible("a", Some(floor - 1)));
            assert_eq!(visible("a", Some(floor)), inclusive);
            assert!(visible("a", Some(floor + 1)));
            assert!(visible("b", Some(2)));
            assert!(!visible("c", Some(i64::MAX)));
            assert_eq!(set.key_count(), 2);
            assert_eq!(set.min_floor(), Some(1));
        }
    }

    #[test]
    fn null_does_not_satisfy_not_equal_membership_predicate() {
        let row = Row::from_vec(vec![
            ("user_id".to_string(), ScalarValue::Utf8(Some("alice".to_string()))),
            ("group_id".to_string(), ScalarValue::Utf8(Some("group-a".to_string()))),
            ("status".to_string(), ScalarValue::Utf8(None)),
        ]);
        let set = AuthorizationSet::from_relation_rows(
            relation_with_status_not_equal(),
            &membership_table(),
            &UserId::new("alice"),
            [&row],
        );
        assert!(set.is_empty());
    }

    #[test]
    fn null_membership_key_does_not_authorize_null_protected_key() {
        let row = Row::from_vec(vec![
            ("user_id".to_string(), ScalarValue::Utf8(Some("alice".to_string()))),
            ("group_id".to_string(), ScalarValue::Utf8(None)),
            ("status".to_string(), ScalarValue::Utf8(Some("active".to_string()))),
        ]);
        let set = AuthorizationSet::from_relation_rows(
            relation_with_status_not_equal(),
            &membership_table(),
            &UserId::new("alice"),
            [&row],
        );
        assert!(set.is_empty());
        assert!(!set.contains_key(&[ScalarValue::Utf8(None)]));
    }
}
