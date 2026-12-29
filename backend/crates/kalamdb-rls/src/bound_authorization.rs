use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use datafusion::{logical_expr::Expr, scalar::ScalarValue};
use kalamdb_commons::{
    conversions::parse_string_as_scalar,
    models::{datatypes::ToArrowType, rows::Row},
    schemas::TableDefinition,
    BoundExprShape, PolicyId, PolicyProgram, PolicyScalar, PrincipalExpr,
};

use crate::{
    extract_authorization_constraint, AuthorizationDependencyGuard, AuthorizationSet,
    BoundTablePolicies, LiveAuthorizationRoute,
};

/// Pre-resolved membership policy evaluator so hot-path row checks avoid
/// linearly scanning `TableDefinition::columns`.
#[derive(Debug, Clone)]
struct ResolvedMembership {
    key_columns: Vec<Arc<str>>,
    bound_column: Option<Arc<str>>,
    set: Arc<AuthorizationSet>,
}

/// Principal-bound policy evaluator shared by SQL, DML, catch-up, and live authorization.
///
/// Dependency epochs are checked on both sides of evaluation. This is a seqlock-style security
/// check: a membership change racing an evaluation invalidates the whole result.
#[derive(Debug, Clone)]
pub struct BoundAuthorization {
    table: Arc<TableDefinition>,
    policies: BoundTablePolicies,
    sets: HashMap<PolicyId, Arc<AuthorizationSet>>,
    /// Populated when all policies are membership relations (fast path).
    resolved_memberships: Option<Vec<ResolvedMembership>>,
    dependencies: Vec<AuthorizationDependencyGuard>,
}

impl BoundAuthorization {
    pub fn new(
        table: Arc<TableDefinition>,
        policies: BoundTablePolicies,
        sets: HashMap<PolicyId, Arc<AuthorizationSet>>,
        dependencies: Vec<AuthorizationDependencyGuard>,
    ) -> Self {
        let resolved_memberships = (!policies.bypasses_rls() && policies.all_membership_policies())
            .then(|| {
                let col = |id: u64| {
                    table
                        .columns
                        .iter()
                        .find(|c| c.column_id == id)
                        .map(|c| Arc::<str>::from(c.column_name.as_str()))
                };
                policies
                    .policies()
                    .iter()
                    .map(|policy| {
                        let relation = policy.program.relation()?;
                        let set = sets.get(&policy.policy_id)?;
                        if set.lower_bound() != policy.program.lower_bound() {
                            return None;
                        }
                        let key_columns = relation
                            .protected_keys
                            .iter()
                            .map(|&id| col(id))
                            .collect::<Option<Vec<_>>>()?;
                        let bound_column = match policy.program.lower_bound() {
                            Some(bound) => Some(col(bound.protected_column)?),
                            None => None,
                        };
                        Some(ResolvedMembership {
                            key_columns,
                            bound_column,
                            set: Arc::clone(set),
                        })
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .flatten();

        Self {
            table,
            policies,
            sets,
            resolved_memberships,
            dependencies,
        }
    }

    /// Candidate primary/protected keys when every applicable policy is a
    /// membership policy keyed on the same single column.
    ///
    /// Keys are candidates. Recheck the resolved rows before returning them.
    pub fn bounded_membership_keys(&self, max: usize) -> Option<Vec<ScalarValue>> {
        self.policies.common_membership_protected_key()?;
        let policies = self.policies.policies();
        if let [single] = policies {
            return self.sets.get(&single.policy_id)?.bounded_keys(max);
        }
        let mut union = HashSet::new();
        for policy in policies {
            union.extend(self.sets.get(&policy.policy_id)?.bounded_keys(max)?);
            if union.len() > max {
                return None;
            }
        }
        Some(union.into_iter().collect())
    }

    /// Derive a leakproof `(protected_column_name, min_inclusive_i64)` lower
    /// bound when every applicable policy is a `BoundedMembership` constraining
    /// the same BIGINT column.
    pub fn membership_lower_bound_pushdown(
        &self,
        filter: Option<&Expr>,
    ) -> Option<(Arc<str>, i64)> {
        let memberships = self.resolved_memberships.as_ref()?;
        let first = memberships.first()?;
        let bound_col = first.bound_column.as_ref()?;
        if !memberships.iter().all(|m| m.bound_column.as_ref() == Some(bound_col)) {
            return None;
        }
        let requested_keys = first
            .key_columns
            .first()
            .filter(|_| {
                self.policies.common_membership_protected_key().is_some()
                    && first.key_columns.len() == 1
            })
            .and_then(|name| extract_authorization_constraint(filter, name))
            .map(|c| c.values);

        let mut min_floor: Option<i64> = None;
        for m in memberships {
            let bound = m.set.lower_bound()?;
            let floor = match &requested_keys {
                Some(keys) => keys.iter().filter_map(|key| m.set.floor_for_key(key)).min(),
                None => m.set.min_floor(),
            };
            let Some(floor) = floor else { continue };
            let Some(effective) = (if bound.inclusive {
                Some(floor)
            } else {
                floor.checked_add(1)
            }) else {
                // An exclusive i64::MAX branch admits no BIGINT values.
                continue;
            };
            min_floor = Some(min_floor.map_or(effective, |min| min.min(effective)));
        }
        min_floor.map(|floor| (Arc::clone(bound_col), floor))
    }

    #[inline]
    pub fn is_current(&self) -> bool {
        self.dependencies.iter().all(AuthorizationDependencyGuard::is_current)
    }

    /// Admin bypass: every row is allowed, and the row body is not an input.
    ///
    /// Still false when the dependency epoch has moved. Callers then fail closed.
    pub fn allows_all_current_rows(&self) -> bool {
        self.is_current() && self.policies.bypasses_rls()
    }

    #[inline]
    pub(crate) fn authorizes_unchecked(&self, row: &Row) -> bool {
        if let Some(ref memberships) = self.resolved_memberships {
            return memberships.iter().any(|m| {
                m.set
                    .contains_protected_row_named(&m.key_columns, m.bound_column.as_deref(), row)
            });
        }
        self.policies.authorizes_row_with_sets(&self.table, row, &self.sets)
    }

    pub fn authorizes(&self, row: &Row) -> bool {
        self.is_current() && self.authorizes_unchecked(row) && self.is_current()
    }

    /// Derive bounded candidate keys for live routing from this principal-bound authorization.
    ///
    /// The route never grants access. Callers must still invoke [`Self::authorizes`] before
    /// delivery so policy and dependency generation changes fail closed.
    pub fn live_route(&self) -> Result<LiveAuthorizationRoute, String> {
        if self.policies.bypasses_rls() {
            return Ok(LiveAuthorizationRoute::Broadcast);
        }
        if self.policies.is_default_deny() {
            return Ok(LiveAuthorizationRoute::Deny);
        }

        let mut keys = HashSet::new();
        for policy in self.policies.policies() {
            match &policy.program {
                PolicyProgram::AuthorizationRelation(relation)
                | PolicyProgram::BoundedMembership { relation, .. } => {
                    let [protected_column_id] = relation.protected_keys.as_slice() else {
                        return Err(
                            "live RLS membership routing requires one protected key".to_string()
                        );
                    };
                    let set = self.sets.get(&policy.policy_id).ok_or_else(|| {
                        format!("live RLS authorization set is missing for {}", policy.policy_id)
                    })?;
                    let values = set.single_keys().ok_or_else(|| {
                        "live RLS membership routing does not support composite keys".to_string()
                    })?;
                    keys.extend(values.into_iter().map(|value| (*protected_column_id, value)));
                },
                PolicyProgram::RowLocal {
                    expr:
                        BoundExprShape::ColumnEqualsPrincipal {
                            column_id,
                            principal: PrincipalExpr::CurrentUser,
                        },
                } => {
                    let column = self
                        .table
                        .columns
                        .iter()
                        .find(|column| column.column_id == *column_id)
                        .ok_or_else(|| {
                            format!("live RLS route column {column_id} does not exist")
                        })?;
                    let data_type =
                        column.data_type().to_arrow_type().map_err(|error| error.to_string())?;
                    let value =
                        parse_string_as_scalar(self.policies.principal().as_str(), &data_type)?;
                    keys.insert((*column_id, value));
                },
                PolicyProgram::RowLocal {
                    expr: BoundExprShape::ColumnEqualsScalar { column_id, value },
                } => {
                    let Some(value) = policy_scalar_text(value) else {
                        continue;
                    };
                    let column = self
                        .table
                        .columns
                        .iter()
                        .find(|column| column.column_id == *column_id)
                        .ok_or_else(|| {
                            format!("live RLS route column {column_id} does not exist")
                        })?;
                    let data_type =
                        column.data_type().to_arrow_type().map_err(|error| error.to_string())?;
                    let value = parse_string_as_scalar(&value, &data_type)?;
                    keys.insert((*column_id, value));
                },
                PolicyProgram::RowLocal {
                    expr: BoundExprShape::Literal(true),
                } => return Ok(LiveAuthorizationRoute::Broadcast),
                PolicyProgram::RowLocal {
                    expr: BoundExprShape::Literal(false),
                } => {},
                PolicyProgram::RowLocal { .. } => {
                    return Err("live RLS policy is not keyed by a bounded equality".to_string())
                },
            }
        }

        if keys.is_empty() {
            Ok(LiveAuthorizationRoute::Deny)
        } else {
            Ok(LiveAuthorizationRoute::Keyed(keys))
        }
    }

    /// Evaluates a batch with two epoch checks instead of two checks per row.
    pub fn authorizes_all<'a>(&self, rows: impl IntoIterator<Item = &'a Row>) -> bool {
        self.is_current()
            && rows.into_iter().all(|row| self.authorizes_unchecked(row))
            && self.is_current()
    }

    /// Filters one resolved MVCC batch and rejects the entire result if an epoch changes.
    pub fn filter_authorized<T>(
        &self,
        items: impl IntoIterator<Item = T>,
        row: impl Fn(&T) -> &Row,
    ) -> Option<Vec<T>> {
        if !self.is_current() {
            return None;
        }
        let authorized =
            items.into_iter().filter(|item| self.authorizes_unchecked(row(item))).collect();
        self.is_current().then_some(authorized)
    }
}

fn policy_scalar_text(value: &PolicyScalar) -> Option<String> {
    match value {
        PolicyScalar::Null => None,
        PolicyScalar::Boolean(value) => Some(value.to_string()),
        PolicyScalar::Int64(value) => Some(value.to_string()),
        PolicyScalar::UInt64(value) => Some(value.to_string()),
        PolicyScalar::Float64(value) => Some(value.to_string()),
        PolicyScalar::String(value) => Some(value.clone()),
    }
}
