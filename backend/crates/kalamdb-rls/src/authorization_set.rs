use std::collections::{HashMap, HashSet};

use datafusion::scalar::ScalarValue;
use kalamdb_commons::{
    models::row_level_security::MembershipLowerBound, models::rows::Row, schemas::TableDefinition,
    AuthorizationRelation, PolicyScalar, PredicateOperator, ScalarPredicate, UserId,
};

use crate::row_access::{column_value, scalar_equals_policy, scalar_equals_principal};

#[derive(Debug, Clone)]
pub struct AuthorizationSet {
    relation: AuthorizationRelation,
    keys: AuthorizationKeys,
}

#[derive(Debug, Clone)]
enum AuthorizationKeys {
    Single(HashSet<ScalarValue>),
    Bounded(MembershipLowerBound, HashMap<ScalarValue, i64>),
    Composite(HashSet<Vec<ScalarValue>>),
}

impl AuthorizationSet {
    pub fn from_keys(relation: AuthorizationRelation, keys: Vec<Vec<ScalarValue>>) -> Self {
        let keys = if relation.relation_keys.len() == 1 {
            AuthorizationKeys::Single(
                keys.into_iter()
                    .filter_map(|mut key| {
                        (key.len() == 1 && !key[0].is_null()).then(|| key.swap_remove(0))
                    })
                    .collect(),
            )
        } else {
            AuthorizationKeys::Composite(
                keys.into_iter().filter(|key| !key.iter().any(ScalarValue::is_null)).collect(),
            )
        };
        Self { relation, keys }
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
        let mut floors = HashMap::<ScalarValue, i64>::new();
        if let [key_id] = relation.relation_keys.as_slice() {
            for row in rows {
                if !relation_row_applies(&relation, relation_table, row, principal) {
                    continue;
                }
                let Some(key) = column_value(relation_table, row, *key_id).filter(|v| !v.is_null())
                else {
                    continue;
                };
                let Some(ScalarValue::Int64(Some(floor))) =
                    column_value(relation_table, row, bound.relation_column)
                else {
                    continue;
                };
                // EXISTS succeeds if any matching row admits this value.
                floors
                    .entry(key.clone())
                    .and_modify(|min| *min = (*min).min(*floor))
                    .or_insert(*floor);
            }
        }
        Self {
            relation,
            keys: AuthorizationKeys::Bounded(bound, floors),
        }
    }

    pub fn from_relation_rows<'a>(
        relation: AuthorizationRelation,
        relation_table: &TableDefinition,
        principal: &UserId,
        rows: impl IntoIterator<Item = &'a Row>,
    ) -> Self {
        if let [column_id] = relation.relation_keys.as_slice() {
            let keys = rows
                .into_iter()
                .filter(|row| relation_row_applies(&relation, relation_table, row, principal))
                .filter_map(|row| column_value(relation_table, row, *column_id).cloned())
                .filter(|value| !value.is_null())
                .collect();
            return Self {
                relation,
                keys: AuthorizationKeys::Single(keys),
            };
        }

        let keys = rows
            .into_iter()
            .filter(|row| relation_row_applies(&relation, relation_table, row, principal))
            .filter_map(|row| {
                relation
                    .relation_keys
                    .iter()
                    .map(|column_id| column_value(relation_table, row, *column_id).cloned())
                    .collect::<Option<Vec<_>>>()
            })
            .collect();
        Self::from_keys(relation, keys)
    }

    pub(crate) fn lower_bound(&self) -> Option<MembershipLowerBound> {
        match &self.keys {
            AuthorizationKeys::Bounded(bound, _) => Some(*bound),
            _ => None,
        }
    }

    pub fn contains_protected_row(&self, table: &TableDefinition, row: &Row) -> bool {
        if let AuthorizationKeys::Bounded(bound, floors) = &self.keys {
            let [key_id] = self.relation.protected_keys.as_slice() else {
                return false;
            };
            let Some(floor) = column_value(table, row, *key_id).and_then(|key| floors.get(key))
            else {
                return false;
            };
            let Some(ScalarValue::Int64(Some(value))) =
                column_value(table, row, bound.protected_column)
            else {
                return false;
            };
            return if bound.inclusive {
                value >= floor
            } else {
                value > floor
            };
        }
        if let [column_id] = self.relation.protected_keys.as_slice() {
            return column_value(table, row, *column_id).is_some_and(|value| {
                !value.is_null() && self.contains_key(std::slice::from_ref(value))
            });
        }

        let key = self
            .relation
            .protected_keys
            .iter()
            .map(|column_id| column_value(table, row, *column_id).cloned())
            .collect::<Option<Vec<_>>>();
        key.is_some_and(|key| self.contains_key(&key))
    }

    /// Candidate selection only. Always check the resolved protected row before delivery.
    pub fn contains_key(&self, key: &[ScalarValue]) -> bool {
        if key.iter().any(ScalarValue::is_null) {
            return false;
        }
        match &self.keys {
            AuthorizationKeys::Single(keys) => {
                let [value] = key else {
                    return false;
                };
                keys.contains(value)
            },
            AuthorizationKeys::Bounded(_, floors) => {
                matches!(key, [value] if floors.contains_key(value))
            },
            AuthorizationKeys::Composite(keys) => keys.contains(key),
        }
    }

    pub fn is_empty(&self) -> bool {
        match &self.keys {
            AuthorizationKeys::Single(keys) => keys.is_empty(),
            AuthorizationKeys::Bounded(_, floors) => floors.is_empty(),
            AuthorizationKeys::Composite(keys) => keys.is_empty(),
        }
    }

    /// Clone the single-column membership keys once while a live subscription is bound.
    ///
    /// Composite authorization relations are intentionally not exposed as scalar live routes.
    pub(crate) fn bounded_keys(&self, max: usize) -> Option<Vec<ScalarValue>> {
        match &self.keys {
            AuthorizationKeys::Single(keys) if keys.len() <= max => {
                Some(keys.iter().cloned().collect())
            },
            AuthorizationKeys::Bounded(_, floors) if floors.len() <= max => {
                Some(floors.keys().cloned().collect())
            },
            _ => None,
        }
    }

    pub(crate) fn single_keys(&self) -> Option<Vec<ScalarValue>> {
        match &self.keys {
            AuthorizationKeys::Single(keys) => Some(keys.iter().cloned().collect()),
            AuthorizationKeys::Bounded(_, floors) => Some(floors.keys().cloned().collect()),
            AuthorizationKeys::Composite(_) => None,
        }
    }
}

fn relation_row_applies(
    relation: &AuthorizationRelation,
    table: &TableDefinition,
    row: &Row,
    principal: &UserId,
) -> bool {
    column_value(table, row, relation.principal_column)
        .is_some_and(|value| scalar_equals_principal(value, principal))
        && relation
            .static_predicates
            .iter()
            .all(|predicate| static_predicate_matches(table, row, predicate))
}

fn static_predicate_matches(
    table: &TableDefinition,
    row: &Row,
    predicate: &ScalarPredicate,
) -> bool {
    let Some(value) = column_value(table, row, predicate.column_id) else {
        return false;
    };
    if value.is_null() || matches!(predicate.value, PolicyScalar::Null) {
        return false;
    }
    let equals = scalar_equals_policy(value, &predicate.value);
    match predicate.operator {
        PredicateOperator::Eq => equals,
        PredicateOperator::NotEq => !equals,
    }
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
