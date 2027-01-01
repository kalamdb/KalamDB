//! Table RLS orchestration: policy binding, membership loading, and scan authorization.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, RwLock,
    },
};

use dashmap::DashMap;
use datafusion::{
    error::{DataFusionError, Result as DataFusionResult},
    logical_expr::{col, lit, Expr},
    scalar::ScalarValue,
};
use kalamdb_commons::{
    ids::{SharedTableRowId, VersionId},
    models::row_level_security::MembershipLowerBound,
    models::{rows::Row, schemas::ColumnDefinition, UserId},
    AuthorizationRelation, PolicyCommand, PredicateOperator, Role, TableId, TableType,
};
use kalamdb_rls::{
    extract_authorization_constraint, AuthorizationCache, AuthorizationCacheMetrics,
    AuthorizationDependencyGuard, AuthorizationKeys, AuthorizationMutationGuard,
    AuthorizationPolicyGuard, AuthorizationSet, BoundAuthorization, BoundLiveAuthorization,
    BoundPolicy, BoundTablePolicies, ClockScopedCache, EpochCounter, EpochTarget, MembershipEpoch,
    PrincipalEpochView, StripedEpochTable,
};
use tokio::sync::OnceCell;

use super::{
    live_memberships::LiveMemberships,
    scope_impact::{scope_mutation_impact, ScopeMutationImpact},
};
use crate::{
    error::KalamDbError,
    rls::TablePoliciesEpoch,
    shared_tables::SharedTableRow,
    utils::base::{self, BaseTableProvider, TableProviderCore},
    versioned::engine::{
        scan::ScanWithVersionResolutionParams, SharedScanContext, SharedTableProvider,
    },
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RelationScopeKey {
    principal_column: String,
    inputs: Vec<String>,
}

/// Relation-level key shared across protected tables & policies that read the
/// same shape from a relation table (e.g. `shared_messages` and
/// `shared_conversations_preview` reading `shared_conversation_users`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SharedKeysScope {
    principal_column: u64,
    relation_keys: Vec<u64>,
    bound_relation_column: Option<u64>,
    static_predicates: Vec<(u64, bool, String)>,
    principal_id: UserId,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct SharedKeysCacheKey {
    scope: SharedKeysScope,
    relation_generation: u64,
    snapshot_commit_seq: Option<u64>,
}

type SharedKeysCache =
    ClockScopedCache<SharedKeysScope, SharedKeysCacheKey, Arc<AuthorizationKeys>>;
type InFlightLoadCell = Arc<OnceCell<Result<Arc<AuthorizationKeys>, String>>>;

/// Writers increment the current counter while holding the registry read lock.
/// When a new dependency is registered, only earlier writers need to drain.
/// Keep that barrier visible to every binder, even after a timeout or cancellation.
#[derive(Default)]
struct ScopeRegistry {
    entries: Vec<(RelationScopeKey, Arc<StripedEpochTable>)>,
    active: Arc<AtomicU64>,
    draining: Vec<(usize, Arc<AtomicU64>)>,
}

impl ScopeRegistry {
    fn ready(&self, key: &RelationScopeKey) -> Option<Arc<StripedEpochTable>> {
        let index = self.entries.iter().position(|(existing, _)| existing == key)?;
        if self
            .draining
            .iter()
            .any(|(first, counter)| index >= *first && counter.load(Ordering::Acquire) != 0)
        {
            return None;
        }
        Some(Arc::clone(&self.entries[index].1))
    }

    fn register(&mut self, key: &RelationScopeKey, fast_active: &Arc<AtomicU64>) {
        self.draining.retain(|(_, counter)| counter.load(Ordering::Acquire) != 0);
        if self.entries.iter().any(|(existing, _)| existing == key) {
            return;
        }
        if self.entries.is_empty() && fast_active.load(Ordering::SeqCst) != 0 {
            self.draining.push((0, Arc::clone(fast_active)));
        }
        if self.active.load(Ordering::Acquire) != 0 {
            self.draining.push((self.entries.len(), std::mem::take(&mut self.active)));
        }
        self.entries.push((key.clone(), Arc::default()));
    }
}

/// Declared before the caller's cell handle so the last waiter releases its
/// reference before checking the map. This also runs on future cancellation.
struct LoadCleanup<'a> {
    loads: &'a DashMap<SharedKeysCacheKey, InFlightLoadCell>,
    key: &'a SharedKeysCacheKey,
}

impl Drop for LoadCleanup<'_> {
    fn drop(&mut self) {
        // New waiters acquire their handle under the same shard lock.
        self.loads.remove_if(self.key, |_, cell| Arc::strong_count(cell) == 1);
    }
}

#[derive(Clone)]
pub(crate) struct TableAuthorization {
    instance: u64,
    cache: Arc<AuthorizationCache>,
    shared_keys: Arc<SharedKeysCache>,
    in_flight_loads: Arc<DashMap<SharedKeysCacheKey, InFlightLoadCell>>,
    live: Arc<LiveMemberships>,
    table_global: Arc<EpochCounter>,
    has_scopes: Arc<AtomicBool>,
    fast_active: Arc<AtomicU64>,
    scopes: Arc<RwLock<ScopeRegistry>>,
}

impl TableAuthorization {
    pub fn new() -> Self {
        Self::with_membership(false)
    }

    pub fn with_membership(membership: bool) -> Self {
        // The protected table can outlive its membership provider. Distinguish
        // providers even when both have processed the same number of writes.
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
        Self {
            instance: NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed),
            cache: Arc::new(AuthorizationCache::default()),
            shared_keys: Arc::new(SharedKeysCache::default()),
            in_flight_loads: Arc::new(DashMap::new()),
            live: Arc::default(),
            table_global: Arc::new(EpochCounter::new()),
            // A rebuilt membership provider uses the global guard until its
            // first bind installs principal-specific stripes.
            has_scopes: Arc::new(AtomicBool::new(membership)),
            fast_active: Arc::new(AtomicU64::new(0)),
            scopes: Arc::default(),
        }
    }

    pub fn authorization_generation(&self) -> u64 {
        self.table_global.generation()
    }

    pub fn has_active_authorization_mutations(&self) -> bool {
        self.table_global.has_active_mutations()
    }

    async fn ensure_scope(
        &self,
        key: RelationScopeKey,
    ) -> Result<Arc<StripedEpochTable>, KalamDbError> {
        if let Some(table) = self.peek_scope(&key) {
            return Ok(table);
        }
        {
            let mut registry =
                self.scopes.write().unwrap_or_else(std::sync::PoisonError::into_inner);
            self.has_scopes.store(true, Ordering::SeqCst);
            registry.register(&key, &self.fast_active);
        }
        wait_until_idle(|| self.peek_scope(&key).is_none()).await?;
        // The registry only grows. New writers cannot enter a retired counter.
        self.peek_scope(&key).ok_or_else(|| {
            KalamDbError::InvalidOperation("RLS scope unavailable after registration".into())
        })
    }

    fn peek_scope(&self, key: &RelationScopeKey) -> Option<Arc<StripedEpochTable>> {
        self.scopes.read().unwrap_or_else(std::sync::PoisonError::into_inner).ready(key)
    }

    /// Lock-free mutation guard when no RLS scopes have been registered on this table.
    ///
    /// Uses a SeqCst Dekker handshake with [`Self::ensure_scope`]: writers
    /// increment `fast_active` before checking `has_scopes`, while scope
    /// registration sets `has_scopes = true` before inspecting `fast_active`
    /// and adding it to `ScopeRegistry::draining`.
    #[inline]
    fn try_begin_unscoped(&self) -> Option<AuthorizationMutationGuard> {
        if self.has_scopes.load(Ordering::Acquire) {
            return None;
        }
        self.fast_active.fetch_add(1, Ordering::SeqCst);
        if self.has_scopes.load(Ordering::SeqCst) {
            self.fast_active.fetch_sub(1, Ordering::SeqCst);
            return None;
        }
        self.table_global.begin();
        Some(AuthorizationMutationGuard::from_started_one(
            Arc::clone(&self.fast_active),
            EpochTarget::TableGlobal(Arc::clone(&self.table_global)),
        ))
    }

    fn begin_scoped_images<'a, T: 'a>(
        &self,
        images: impl IntoIterator<Item = (&'a T, Option<&'a T>)>,
        value: impl Fn(&'a T, &str) -> Option<&'a ScalarValue>,
    ) -> AuthorizationMutationGuard {
        if let Some(guard) = self.try_begin_unscoped() {
            return guard;
        }
        let registry = self.scopes.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let scopes = &registry.entries;
        if scopes.is_empty() {
            return AuthorizationMutationGuard::begin_one(
                Arc::clone(&registry.active),
                Some(EpochTarget::TableGlobal(Arc::clone(&self.table_global))),
            );
        }
        let images: Vec<(&'a T, Option<&'a T>)> = images.into_iter().collect();
        let mut targets = Vec::with_capacity(scopes.len());
        for (scope_key, table) in scopes.iter() {
            match scope_mutation_impact(
                &scope_key.principal_column,
                &scope_key.inputs,
                &images,
                &value,
            ) {
                ScopeMutationImpact::Global => {
                    targets.push(EpochTarget::ScopeGlobal(Arc::clone(table)));
                },
                ScopeMutationImpact::Principals(principals) => {
                    let mut stripes: Vec<usize> =
                        principals.into_iter().map(StripedEpochTable::stripe_index).collect();
                    stripes.sort_unstable();
                    stripes.dedup();
                    for stripe in stripes {
                        targets.push(EpochTarget::ScopeStripe(Arc::clone(table), stripe));
                    }
                },
            }
        }
        // Increment counters while holding `scopes.read()` so one-time scope
        // registration observes every pre-existing mutation.
        AuthorizationMutationGuard::begin_many(Arc::clone(&registry.active), targets)
    }

    pub fn begin_mutation<'a>(
        &self,
        rows: impl IntoIterator<Item = &'a Row>,
    ) -> AuthorizationMutationGuard {
        if let Some(guard) = self.try_begin_unscoped() {
            if !self.live.is_empty() {
                self.live.invalidate(rows);
            }
            return guard;
        }
        let rows: Vec<&'a Row> = rows.into_iter().collect();
        let guard = self
            .begin_scoped_images(rows.iter().copied().map(|row| (row, None)), |row, col| {
                row.values.get(col)
            });
        self.live.invalidate(rows);
        guard
    }

    pub(crate) fn begin_update<'a>(
        &self,
        pairs: impl IntoIterator<Item = (&'a Row, &'a Row)>,
    ) -> AuthorizationMutationGuard {
        if let Some(guard) = self.try_begin_unscoped() {
            if !self.live.is_empty() {
                self.live.invalidate_updates(pairs);
            }
            return guard;
        }
        let pairs: Vec<(&'a Row, &'a Row)> = pairs.into_iter().collect();
        let images = pairs
            .iter()
            .copied()
            .flat_map(|(before, after)| [(before, Some(after)), (after, Some(before))]);
        let guard = self.begin_scoped_images(images, |row, col| row.values.get(col));
        self.live.invalidate_updates(pairs);
        guard
    }

    pub(crate) fn begin_ordinal_mutation(
        &self,
        rows: &[Vec<ScalarValue>],
        ordinal: impl Fn(&str) -> Option<usize>,
    ) -> AuthorizationMutationGuard {
        if let Some(guard) = self.try_begin_unscoped() {
            if !self.live.is_empty() {
                self.live.invalidate_by(rows, |row, column| row.get(ordinal(column)?));
            }
            return guard;
        }
        let guard = self.begin_scoped_images(rows.iter().map(|row| (row, None)), |row, column| {
            row.get(ordinal(column)?)
        });
        self.live.invalidate_by(rows, |row, column| row.get(ordinal(column)?));
        guard
    }

    pub(crate) fn begin_commit(&self) -> AuthorizationMutationGuard {
        if let Some(guard) = self.try_begin_unscoped() {
            return guard;
        }
        let registry = self.scopes.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        AuthorizationMutationGuard::begin_one(
            Arc::clone(&registry.active),
            Some(EpochTarget::TableGlobal(Arc::clone(&self.table_global))),
        )
    }

    pub fn cache_metrics(&self) -> AuthorizationCacheMetrics {
        self.cache.metrics()
    }

    pub fn bind_policies(
        &self,
        core: &TableProviderCore,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
    ) -> Result<BoundTablePolicies, KalamDbError> {
        if matches!(role, Role::System | Role::Dba) {
            return Ok(BoundTablePolicies::admin_bypass(user_id.clone()));
        }

        // SHARED is always protected. For partitioned tables the first
        // policy adds default-deny inside the existing owner boundary.
        let unconfigured = || match core.table_type() {
            TableType::User | TableType::Stream => {
                BoundTablePolicies::admin_bypass(user_id.clone())
            },
            TableType::Shared | TableType::System => {
                BoundTablePolicies::default_deny(user_id.clone())
            },
        };
        let Some(provider) = core.services.table_policies.as_ref() else {
            return Ok(unconfigured());
        };

        let compiled = provider
            .compiled_for_table(core.table_id(), u64::from(core.table_def().schema_version))
            .map_err(|error| {
                KalamDbError::InvalidOperation(format!(
                    "failed to bind RLS policies for {}: {}",
                    core.table_id(),
                    error
                ))
            })?;

        if compiled.policies.is_empty() {
            return Ok(unconfigured());
        }

        Ok(if check {
            BoundTablePolicies::bind_check(
                compiled.policies.as_ref(),
                user_id.clone(),
                role,
                command,
            )
        } else {
            BoundTablePolicies::bind(compiled.policies.as_ref(), user_id.clone(), role, command)
        })
    }

    pub async fn bind_authorization(
        &self,
        host: &TableProviderCore,
        policies: &BoundTablePolicies,
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<BoundAuthorization, KalamDbError> {
        self.bind_scoped(host, policies, snapshot_commit_seq, false).await
    }

    async fn bind_scoped(
        &self,
        host: &TableProviderCore,
        policies: &BoundTablePolicies,
        snapshot_commit_seq: Option<VersionId>,
        live: bool,
    ) -> Result<BoundAuthorization, KalamDbError> {
        let mut leases = Vec::new();
        let mut sets = HashMap::new();
        let mut dependencies: HashMap<(TableId, RelationScopeKey), AuthorizationDependencyGuard> =
            HashMap::new();
        for policy in policies.policies() {
            let Some(relation) = policy.program.relation() else {
                continue;
            };
            let relation_provider = resolve_relation_provider(host, &relation.relation_table)?;
            let bound = policy.program.lower_bound();
            let (scope_key, principal_epoch) =
                prepare_policy_epoch(&relation_provider, relation, bound, policies.principal())
                    .await?;

            let dep_key = (relation.relation_table.clone(), scope_key.clone());
            let dependency = dependencies.entry(dep_key).or_insert_with(|| {
                AuthorizationDependencyGuard::capture(
                    relation.relation_table.clone(),
                    Arc::clone(&principal_epoch) as Arc<dyn MembershipEpoch>,
                )
            });

            // Subscribe before reading the set so concurrent writes fail closed.
            if live {
                leases.push(AuthorizationDependencyGuard::capture(
                    relation.relation_table.clone(),
                    relation_provider.authorization.live.watch(
                        &scope_key.principal_column,
                        scope_key.inputs.clone(),
                        policies.principal(),
                    ),
                ));
            }
            if let Some(set) = self
                .load_policy_set(
                    &relation_provider,
                    policies,
                    policy,
                    relation,
                    bound,
                    dependency,
                    snapshot_commit_seq,
                    false,
                )
                .await?
            {
                sets.insert(policy.policy_id.clone(), set);
            }
        }
        let dependencies = dependencies.into_values().collect::<Vec<_>>();
        if dependencies.iter().any(|dependency| !dependency.is_current()) {
            return Err(KalamDbError::InvalidOperation(
                "RLS dependency changed while authorization was bound".to_string(),
            ));
        }
        Ok(BoundAuthorization::new(
            Arc::clone(host.table_def()),
            policies.clone(),
            sets,
            if live { leases } else { dependencies },
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn load_policy_set(
        &self,
        relation_provider: &SharedTableProvider,
        policies: &BoundTablePolicies,
        policy: &BoundPolicy,
        relation: &AuthorizationRelation,
        bound: Option<MembershipLowerBound>,
        dependency: &AuthorizationDependencyGuard,
        snapshot_commit_seq: Option<VersionId>,
        skip_unindexed_miss: bool,
    ) -> Result<Option<Arc<AuthorizationSet>>, KalamDbError> {
        let relation_generation = dependency.expected_generation();
        if !dependency.is_current() {
            return Err(KalamDbError::InvalidOperation(format!(
                "RLS relation {} is changing; authorization fails closed",
                relation.relation_table
            )));
        }
        let cache_key = policies.authorization_cache_key(
            policy,
            policies.principal(),
            &relation.relation_table,
            relation_provider.authorization.instance,
            relation_generation,
            snapshot_commit_seq.map(VersionId::as_u64),
        );
        if let Some(set) = self.cache.get(&cache_key) {
            if dependency.is_current() {
                return Ok(Some(set));
            }
        }
        if skip_unindexed_miss {
            let relation_table = relation_provider.core.table_def();
            let is_indexed = relation_provider.core.primary_key_column_id()
                == relation.principal_column
                || principal_is_scalar_indexed(relation_table, relation.principal_column);
            if !is_indexed {
                return Ok(None);
            }
        }
        let shared_keys = relation_provider
            .authorization
            .load_or_get_shared_keys(
                relation_provider,
                relation,
                bound,
                policies.principal(),
                relation_generation,
                snapshot_commit_seq,
            )
            .await?;
        if !dependency.is_current() {
            return Err(KalamDbError::InvalidOperation(format!(
                "RLS relation {} changed while authorization was built; authorization fails closed",
                relation.relation_table
            )));
        }
        let set =
            Arc::new(AuthorizationSet::from_shared_keys(relation.clone(), bound, shared_keys));
        self.cache.insert(cache_key, Arc::clone(&set));
        Ok(Some(set))
    }

    async fn load_or_get_shared_keys(
        &self,
        relation_provider: &SharedTableProvider,
        relation: &AuthorizationRelation,
        bound: Option<MembershipLowerBound>,
        principal: &UserId,
        relation_generation: u64,
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<Arc<AuthorizationKeys>, KalamDbError> {
        let scope = SharedKeysScope {
            principal_column: relation.principal_column,
            relation_keys: relation.relation_keys.clone(),
            bound_relation_column: bound.map(|b| b.relation_column),
            static_predicates: relation
                .static_predicates
                .iter()
                .map(|p| {
                    (
                        p.column_id,
                        matches!(p.operator, PredicateOperator::Eq),
                        format!("{:?}", p.value),
                    )
                })
                .collect(),
            principal_id: principal.clone(),
        };
        let shared_key = SharedKeysCacheKey {
            scope: scope.clone(),
            relation_generation,
            snapshot_commit_seq: snapshot_commit_seq.map(VersionId::as_u64),
        };
        if let Some(keys) = self.shared_keys.get(&shared_key) {
            return Ok(keys);
        }

        // Singleflight: coalesce concurrent misses for the same principal & relation shape.
        let _cleanup = LoadCleanup {
            loads: &self.in_flight_loads,
            key: &shared_key,
        };
        let cell = Arc::clone(
            self.in_flight_loads
                .entry(shared_key.clone())
                .or_insert_with(|| Arc::new(OnceCell::new()))
                .value(),
        );
        cell.get_or_init(|| async {
            // Another load may have completed between the first cache check
            // and joining this flight. Only the initializer publishes keys.
            if let Some(keys) = self.shared_keys.get(&shared_key) {
                return Ok(keys);
            }
            let set = load_membership_authorization_set(
                relation_provider,
                relation_provider.core.table_def(),
                relation,
                bound,
                principal,
                snapshot_commit_seq,
            )
            .await
            .map_err(|error| error.to_string())?;
            let keys = set.shared_keys();
            self.shared_keys
                .insert(scope, shared_key.clone(), Arc::clone(&keys), keys.key_count());
            Ok(keys)
        })
        .await
        .clone()
        .map_err(KalamDbError::InvalidOperation)
    }

    pub async fn ensure_rows_authorized(
        &self,
        host: &TableProviderCore,
        policies: &BoundTablePolicies,
        rows: &[Row],
        snapshot_commit_seq: Option<VersionId>,
        operation: &str,
    ) -> DataFusionResult<()> {
        if policies.bypasses_rls() {
            return Ok(());
        }
        let authorization = self
            .bind_authorization(host, policies, snapshot_commit_seq)
            .await
            .map_err(crate::error::into_datafusion)?;
        if authorization.authorizes_all(rows) {
            Ok(())
        } else {
            Err(DataFusionError::Plan(format!(
                "row-level security {} policy denied row on {}",
                operation,
                host.table_id()
            )))
        }
    }

    pub async fn check_rows_authorized(
        &self,
        host: &TableProviderCore,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
        rows: &[Row],
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<(), KalamDbError> {
        let policies = self.bind_policies(host, user_id, role, command, check)?;
        self.ensure_rows_authorized(
            host,
            &policies,
            rows,
            snapshot_commit_seq,
            if check { "WITH CHECK" } else { "USING" },
        )
        .await
        .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))
    }

    pub async fn bind_live_authorization(
        &self,
        host: &TableProviderCore,
        user_id: &UserId,
        role: Role,
    ) -> Result<BoundLiveAuthorization, KalamDbError> {
        let policy_guard = host
            .services
            .table_policies
            .as_ref()
            .map(|provider| {
                AuthorizationPolicyGuard::capture(
                    host.table_id().clone(),
                    Arc::new(TablePoliciesEpoch(Arc::clone(provider))),
                )
            })
            .transpose()
            .map_err(KalamDbError::InvalidOperation)?;
        let policies = self.bind_policies(host, user_id, role, PolicyCommand::Select, false)?;
        let authorization = self.bind_scoped(host, &policies, None, true).await?;
        if policy_guard.as_ref().is_some_and(|guard| !guard.is_current()) {
            return Err(KalamDbError::InvalidOperation(
                "RLS policy catalog changed while binding live authorization".to_string(),
            ));
        }
        Ok(BoundLiveAuthorization::new(authorization, policy_guard))
    }

    pub fn authorization_plan_details(
        &self,
        host: &TableProviderCore,
        scan_context: &SharedScanContext,
        filter: Option<&Expr>,
    ) -> Option<String> {
        if scan_context.policies.bypasses_rls() {
            return Some(append_policy_explain(
                "RlsAuthorization bypass=admin",
                &scan_context.policies,
            ));
        }
        if scan_context.policies.is_default_deny() {
            return Some(append_policy_explain(
                "RlsAuthorization strategy=DefaultDeny",
                &scan_context.policies,
            ));
        }
        if let Some((policy, relation)) = scan_context.policies.single_membership_policy() {
            let constraint = relation
                .protected_keys
                .first()
                .and_then(|column_id| {
                    host.table_def().columns.iter().find(|column| column.column_id == *column_id)
                })
                .and_then(|column| extract_authorization_constraint(filter, &column.column_name));
            let cache_hit = resolve_relation_provider(host, &relation.relation_table)
                .ok()
                .is_some_and(|relation_provider| {
                    let Ok(scope_key) = relation_scope_key(
                        relation_provider.core.table_def(),
                        relation,
                        policy.program.lower_bound(),
                    ) else {
                        return false;
                    };
                    let Some(scope_table) = relation_provider.authorization.peek_scope(&scope_key)
                    else {
                        return false;
                    };
                    let epoch = PrincipalEpochView::new(
                        Arc::clone(&relation_provider.authorization.table_global),
                        scope_table,
                        scan_context.policies.principal().as_str(),
                    );
                    let generation = epoch.authorization_generation();
                    !epoch.has_active_authorization_mutations()
                        && self
                            .cache
                            .peek(&scan_context.policies.authorization_cache_key(
                                policy,
                                scan_context.policies.principal(),
                                &relation.relation_table,
                                relation_provider.authorization.instance,
                                generation,
                                scan_context.snapshot_commit_seq.map(VersionId::as_u64),
                            ))
                            .is_some()
                });
            let strategy = constraint
                .map(|constraint| format!("{:?}", constraint.strategy))
                .unwrap_or_else(|| "CachedAuthorizationSet".to_string());
            return Some(append_policy_explain(
                &format!(
                    "RlsAuthorization strategy={strategy}, auth_cache={}",
                    if cache_hit { "hit" } else { "miss" }
                ),
                &scan_context.policies,
            ));
        }
        if let Some(protected_col_id) = scan_context.policies.common_membership_protected_key() {
            let strategy = host
                .table_def()
                .columns
                .iter()
                .find(|column| column.column_id == protected_col_id)
                .and_then(|column| extract_authorization_constraint(filter, &column.column_name))
                .map(|constraint| format!("{:?}", constraint.strategy))
                .unwrap_or_else(|| "CachedAuthorizationSet".to_string());
            return Some(append_policy_explain(
                &format!("RlsAuthorization strategy={strategy}"),
                &scan_context.policies,
            ));
        }
        Some(append_policy_explain(
            "RlsAuthorization strategy=RowLocal",
            &scan_context.policies,
        ))
    }

    pub async fn pre_authorize_scan(
        &self,
        host: &TableProviderCore,
        scan_context: &SharedScanContext,
        filter: Option<&Expr>,
    ) -> Result<bool, KalamDbError> {
        if scan_context.policies.bypasses_rls() {
            return Ok(true);
        }
        if scan_context.policies.is_default_deny() {
            return Ok(false);
        }
        let Some(protected_column_id) = scan_context.policies.common_membership_protected_key()
        else {
            return Ok(true);
        };
        let Some(protected_column) = host
            .table_def()
            .columns
            .iter()
            .find(|column| column.column_id == protected_column_id)
        else {
            return Ok(false);
        };
        let constraint = extract_authorization_constraint(filter, &protected_column.column_name);

        let mut any_match = false;
        let mut any_non_empty = false;
        for policy in scan_context.policies.policies() {
            let Some(relation) = policy.program.relation() else {
                return Ok(true);
            };
            let relation_provider = resolve_relation_provider(host, &relation.relation_table)?;
            let bound = policy.program.lower_bound();
            let (_, principal_epoch) = prepare_policy_epoch(
                &relation_provider,
                relation,
                bound,
                scan_context.policies.principal(),
            )
            .await?;
            let dependency = AuthorizationDependencyGuard::capture(
                relation.relation_table.clone(),
                principal_epoch as Arc<dyn MembershipEpoch>,
            );
            let Some(set) = self
                .load_policy_set(
                    &relation_provider,
                    &scan_context.policies,
                    policy,
                    relation,
                    bound,
                    &dependency,
                    scan_context.snapshot_commit_seq,
                    true,
                )
                .await?
            else {
                return Ok(true);
            };
            any_non_empty |= !set.is_empty();
            if let Some(ref constraint) = constraint {
                any_match |= constraint
                    .values
                    .iter()
                    .any(|value| set.contains_key(std::slice::from_ref(value)));
            }
        }
        Ok(if constraint.is_some() {
            any_match
        } else {
            any_non_empty
        })
    }

    /// Derive an optional leakproof lower-bound filter (`sequence >= floor`)
    /// from bounded membership policies for Parquet/index pruning.
    pub async fn rls_pushdown_filter(
        &self,
        host: &TableProviderCore,
        scan_context: &SharedScanContext,
        filter: Option<&Expr>,
    ) -> Result<Option<Expr>, KalamDbError> {
        if scan_context.policies.bypasses_rls()
            || scan_context.policies.is_default_deny()
            || !scan_context
                .policies
                .policies()
                .iter()
                .all(|policy| policy.program.lower_bound().is_some())
        {
            return Ok(None);
        }
        let authorization = self
            .bind_authorization(host, &scan_context.policies, scan_context.snapshot_commit_seq)
            .await?;
        Ok(authorization
            .membership_lower_bound_pushdown(filter)
            .map(|(column_name, floor)| col(column_name.as_ref()).gt_eq(lit(floor))))
    }

    pub async fn authorize_resolved_rows(
        &self,
        host: &TableProviderCore,
        scan_context: &SharedScanContext,
        rows: Vec<(SharedTableRowId, SharedTableRow)>,
    ) -> Result<Vec<(SharedTableRowId, SharedTableRow)>, KalamDbError> {
        if scan_context.policies.bypasses_rls() {
            return Ok(rows);
        }
        if scan_context.policies.is_default_deny() {
            return Ok(Vec::new());
        }
        let authorization = self
            .bind_authorization(host, &scan_context.policies, scan_context.snapshot_commit_seq)
            .await?;
        authorization.filter_authorized(rows, |(_, row)| &row.fields).ok_or_else(|| {
            KalamDbError::InvalidOperation(
                "RLS dependency changed while rows were authorized".to_string(),
            )
        })
    }
}

async fn wait_until_idle(busy: impl Fn() -> bool) -> Result<(), KalamDbError> {
    for millis in [1, 2, 4, 8, 16, 32] {
        if !busy() {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(millis)).await;
    }
    if busy() {
        return Err(KalamDbError::InvalidOperation(
            "RLS dependency still changing; authorization fails closed".into(),
        ));
    }
    Ok(())
}

async fn prepare_policy_epoch(
    relation_provider: &SharedTableProvider,
    relation: &AuthorizationRelation,
    bound: Option<MembershipLowerBound>,
    principal: &UserId,
) -> Result<(RelationScopeKey, Arc<PrincipalEpochView>), KalamDbError> {
    let scope_key = relation_scope_key(relation_provider.core.table_def(), relation, bound)?;
    let scope_table = relation_provider.authorization.ensure_scope(scope_key.clone()).await?;
    let epoch = Arc::new(PrincipalEpochView::new(
        Arc::clone(&relation_provider.authorization.table_global),
        scope_table,
        principal.as_str(),
    ));
    wait_until_idle(|| epoch.has_active_authorization_mutations()).await?;
    Ok((scope_key, epoch))
}

async fn load_membership_authorization_set(
    relation_provider: &SharedTableProvider,
    relation_table: &kalamdb_commons::schemas::TableDefinition,
    relation: &AuthorizationRelation,
    bound: Option<MembershipLowerBound>,
    principal: &UserId,
    snapshot_commit_seq: Option<VersionId>,
) -> Result<AuthorizationSet, KalamDbError> {
    // A mutable secondary key can move between versions. A current PK read
    // cannot repair a historical scan, so resolve that snapshot without pruning.
    let principal_is_pk = relation_table
        .columns
        .iter()
        .any(|column| column.column_id == relation.principal_column && column.is_primary_key);
    let principal_filter = if snapshot_commit_seq.is_some() && !principal_is_pk {
        None
    } else {
        indexed_principal_filter(relation_provider, relation_table, relation, principal)
    };

    let mut required_column_ids = relation.relation_keys.clone();
    required_column_ids.push(relation.principal_column);
    required_column_ids.extend(bound.map(|limit| limit.relation_column));
    required_column_ids
        .extend(relation.static_predicates.iter().map(|predicate| predicate.column_id));

    // Resolve current membership versions and tombstones even on a projected Parquet scan.
    let mut cold_columns =
        base::compute_metadata_only_cold_columns(relation_provider.primary_key_field_name());
    push_missing_column_names(&mut cold_columns, &relation_table.columns, &required_column_ids);
    let storage_ordinals = relation_storage_ordinals(relation_provider, &cold_columns);

    let relation_rows = relation_provider
        .scan_with_version_resolution_to_kvs_result_async(ScanWithVersionResolutionParams {
            actor: None,
            filter: principal_filter.as_ref(),
            since_seq: None,
            limit: None,
            keep_deleted: false,
            cold_columns: Some(&cold_columns),
            snapshot_commit_seq,
            include_diagnostics: false,
            storage_ordinals,
        })
        .await?
        .rows;

    // A composite PK component cannot move within a physical identity.
    // Its projected MVCC winners are final, including cold rows and tombstones.
    if principal_filter.is_some() && !principal_is_pk {
        // Secondary prefix scan can return stale cold versions after the
        // principal column changes and flushes to a newer Parquet segment.
        let pk_name = relation_provider.primary_key_field_name();
        let mut seen = HashSet::new();
        let mut pk_values = Vec::new();
        for (_, row) in &relation_rows {
            let Some(pk) = row.fields.get(pk_name) else {
                continue;
            };
            if seen.insert(pk.clone()) {
                if let Ok(text) = kalamdb_commons::conversions::scalar_to_pk_string(pk) {
                    pk_values.push(text);
                }
            }
        }
        let targets = relation_provider.load_mutation_targets(None, &pk_values).await?;
        let winners: Vec<Row> = targets
            .into_iter()
            .filter_map(crate::versioned::optional_live_row)
            .map(|(_, winner)| winner.fields)
            .collect();
        return Ok(AuthorizationSet::from_memberships(
            relation.clone(),
            bound,
            relation_table,
            principal,
            winners.iter(),
        ));
    }
    Ok(AuthorizationSet::from_memberships(
        relation.clone(),
        bound,
        relation_table,
        principal,
        relation_rows.iter().map(|(_, row)| &row.fields),
    ))
}

fn relation_storage_ordinals(
    relation_provider: &SharedTableProvider,
    column_names: &[String],
) -> Option<Vec<usize>> {
    let storage = relation_provider.core.storage_schema();
    if storage.fields.is_empty() {
        return None;
    }
    let mut ordinals = Vec::with_capacity(column_names.len());
    for name in column_names {
        if let Some(idx) = storage.fields.iter().position(|f| f.name == *name) {
            if !ordinals.contains(&idx) {
                ordinals.push(idx);
            }
        }
    }
    let covers_all = storage
        .fields
        .iter()
        .enumerate()
        .all(|(i, f)| f.dropped || ordinals.contains(&i));
    (!covers_all).then_some(ordinals)
}

fn relation_scope_key(
    relation_table: &kalamdb_commons::schemas::TableDefinition,
    relation: &AuthorizationRelation,
    bound: Option<MembershipLowerBound>,
) -> Result<RelationScopeKey, KalamDbError> {
    let name_of = |id: u64, msg: &str| {
        relation_table
            .columns
            .iter()
            .find(|c| c.column_id == id)
            .map(|c| c.column_name.clone())
            .ok_or_else(|| KalamDbError::InvalidOperation(msg.into()))
    };
    let principal_column = name_of(relation.principal_column, "Missing membership principal")?;
    let mut inputs = relation
        .relation_keys
        .iter()
        .copied()
        .chain(bound.map(|b| b.relation_column))
        .chain(relation.static_predicates.iter().map(|p| p.column_id))
        .map(|id| name_of(id, "Missing membership dependency"))
        .collect::<Result<Vec<_>, _>>()?;
    inputs.sort();
    inputs.dedup();
    Ok(RelationScopeKey {
        principal_column,
        inputs,
    })
}

/// Append policy column names that are not already in `names`.
pub(crate) fn push_missing_column_names(
    names: &mut Vec<String>,
    columns: &[ColumnDefinition],
    column_ids: &[u64],
) {
    for column_id in column_ids {
        let Some(column) = columns.iter().find(|column| column.column_id == *column_id) else {
            continue;
        };
        if !names.iter().any(|name| name == &column.column_name) {
            names.push(column.column_name.clone());
        }
    }
}

pub(crate) fn resolve_relation_provider(
    host: &TableProviderCore,
    relation_table: &TableId,
) -> Result<SharedTableProvider, KalamDbError> {
    let provider =
        host.services
            .schema_registry
            .get_table_provider(relation_table)
            .ok_or_else(|| {
                KalamDbError::InvalidOperation(format!(
                    "RLS relation provider {relation_table} is unavailable"
                ))
            })?;
    crate::as_shared_table(provider.as_ref()).cloned().ok_or_else(|| {
        KalamDbError::InvalidOperation(format!(
            "RLS relation {relation_table} must be a shared table"
        ))
    })
}

fn append_policy_explain(details: &str, policies: &BoundTablePolicies) -> String {
    match policies.explain_policies() {
        Some(fragment) => format!("{details}, {fragment}"),
        None => details.to_string(),
    }
}

fn principal_is_scalar_indexed(
    relation_table: &kalamdb_commons::schemas::TableDefinition,
    principal_column: u64,
) -> bool {
    relation_table.scalar_indexes.iter().any(|index| {
        index
            .columns
            .first()
            .is_some_and(|column_id| column_id.as_u64() == principal_column)
    })
}

fn indexed_principal_filter(
    relation_provider: &SharedTableProvider,
    relation_table: &kalamdb_commons::schemas::TableDefinition,
    relation: &AuthorizationRelation,
    principal: &UserId,
) -> Option<Expr> {
    let indexed = principal_is_scalar_indexed(relation_table, relation.principal_column)
        || (relation_provider.core.primary_key_column_id() == relation.principal_column
            && !relation_table.has_composite_key());
    if !indexed {
        return None;
    }
    let column = relation_table
        .columns
        .iter()
        .find(|column| column.column_id == relation.principal_column)?;
    let data_type = relation_provider
        .schema_ref()
        .field_with_name(&column.column_name)
        .ok()?
        .data_type()
        .clone();
    let scalar =
        kalamdb_commons::conversions::parse_string_as_scalar(principal.as_str(), &data_type)
            .ok()?;
    Some(col(column.column_name.as_str()).eq(lit(scalar)))
}

#[cfg(test)]
mod registration_tests {
    use super::*;

    #[test]
    fn rebuilt_membership_provider_fences_replays_before_first_bind() {
        let auth = TableAuthorization::with_membership(true);
        let before = AuthorizationMutationGuard::replay_generation().unwrap();
        let mutation = auth.begin_mutation(std::iter::empty());
        assert!(AuthorizationMutationGuard::replay_generation().is_none());
        drop(mutation);
        assert_ne!(AuthorizationMutationGuard::replay_generation().unwrap(), before);
        let unscoped = TableAuthorization::new();
        let current = AuthorizationMutationGuard::replay_generation();
        let _write = unscoped.begin_mutation(std::iter::empty());
        assert_eq!(AuthorizationMutationGuard::replay_generation(), current);
    }

    #[tokio::test]
    async fn waits_for_short_commit_and_fails_closed_on_busy_relation() {
        let auth = TableAuthorization::new();
        let previous = auth.authorization_generation();
        let mutation = auth.begin_commit();
        let (ready, ()) =
            tokio::join!(wait_until_idle(|| auth.has_active_authorization_mutations()), async {
                tokio::task::yield_now().await;
                drop(mutation);
            });
        ready.unwrap();
        assert_ne!(previous, auth.authorization_generation());

        let _pending = auth.begin_commit();
        assert!(wait_until_idle(|| auth.has_active_authorization_mutations()).await.is_err());
    }

    #[tokio::test]
    async fn unrelated_principal_and_non_rls_updates_do_not_bump_alice_epoch() {
        let auth = TableAuthorization::new();
        let scope = auth
            .ensure_scope(RelationScopeKey {
                principal_column: "user_id".into(),
                inputs: vec!["conversation_id".into(), "eligible_from_sequence".into()],
            })
            .await
            .unwrap();
        let alice =
            PrincipalEpochView::new(Arc::clone(&auth.table_global), Arc::clone(&scope), "alice");
        let bob =
            PrincipalEpochView::new(Arc::clone(&auth.table_global), Arc::clone(&scope), "bob");
        let (alice_gen, bob_gen) =
            (alice.authorization_generation(), bob.authorization_generation());
        let seat = |user: &str, floor: i64, read: i64| {
            Row::from_vec(vec![
                ("user_id".into(), ScalarValue::from(user)),
                ("conversation_id".into(), ScalarValue::from("conv-1")),
                ("eligible_from_sequence".into(), ScalarValue::Int64(Some(floor))),
                ("last_read_sequence".into(), ScalarValue::Int64(Some(read))),
            ])
        };

        {
            let _guard = auth.begin_mutation([&seat("bob", 10, 1)]);
            assert!(bob.has_active_authorization_mutations());
            assert!(!alice.has_active_authorization_mutations());
        }
        assert_eq!(alice.authorization_generation(), alice_gen);
        assert_ne!(bob.authorization_generation(), bob_gen);

        let before = seat("alice", 10, 1);
        let read_only = seat("alice", 10, 50);
        {
            let _guard = auth.begin_update([(&before, &read_only)]);
            assert!(!alice.has_active_authorization_mutations());
        }
        assert_eq!(alice.authorization_generation(), alice_gen);

        let floor_changed = seat("alice", 25, 50);
        {
            let _guard = auth.begin_update([(&read_only, &floor_changed)]);
            assert!(alice.has_active_authorization_mutations());
        }
        assert_ne!(alice.authorization_generation(), alice_gen);
    }
}
