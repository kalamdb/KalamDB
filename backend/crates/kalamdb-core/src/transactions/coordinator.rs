use std::{
    collections::HashSet,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use dashmap::{mapref::entry::Entry, DashMap};
use kalamdb_commons::{
    models::{NodeId, TableId, TransactionId, TransactionOrigin, TransactionState, UserId},
    MemoryBudgets, MemoryLedger, TableType,
};
use kalamdb_raft::RaftExecutor;
use kalamdb_sharding::GroupId;
use kalamdb_transactions::{admit_versioned_commit, primary_key_claims};
use tokio::{runtime::Handle, time::MissedTickBehavior};
use uuid::Uuid;

use super::{
    ActiveTransactionMetric, CommitSequenceTracker, ExecutionOwnerKey, StagedMutation,
    TransactionCommitResult, TransactionHandle, TransactionOverlay, TransactionRaftBinding,
    TransactionWriteSet,
};
use crate::{app_context::AppContext, error::KalamDbError};

/// In-memory coordinator for active explicit transactions.
#[derive(Debug)]
pub struct TransactionCoordinator {
    app_context: Arc<AppContext>,
    commit_sequence_tracker: Arc<CommitSequenceTracker>,
    active_by_owner: DashMap<ExecutionOwnerKey, TransactionId>,
    active_by_id: DashMap<TransactionId, TransactionHandle>,
    write_sets: DashMap<TransactionId, TransactionWriteSet>,
    memory_ledger: Arc<MemoryLedger>,
}

impl TransactionCoordinator {
    pub fn new(
        app_context: Arc<AppContext>,
        commit_sequence_tracker: Arc<CommitSequenceTracker>,
    ) -> Self {
        let config = app_context.config();
        let memory_ledger = Arc::new(MemoryLedger::new(MemoryBudgets::from_existing(
            config.max_transaction_buffer_bytes,
            config.datafusion.memory_limit,
        )));
        Self {
            app_context,
            commit_sequence_tracker,
            active_by_owner: DashMap::new(),
            active_by_id: DashMap::new(),
            write_sets: DashMap::new(),
            memory_ledger,
        }
    }

    pub fn memory_ledger(&self) -> Arc<MemoryLedger> {
        Arc::clone(&self.memory_ledger)
    }

    pub fn start_timeout_sweeper(self: &Arc<Self>) {
        let timeout = self.timeout_duration();
        let sweep_interval = Self::timeout_sweep_interval(timeout);
        let coordinator = Arc::downgrade(self);

        match Handle::try_current() {
            Ok(handle) => {
                handle.spawn(async move {
                    Self::run_timeout_sweeper(coordinator, sweep_interval).await;
                });
            },
            Err(error) => {
                log::warn!(
                    "transaction timeout sweeper was not started because no Tokio runtime is \
                     active: {}",
                    error
                );
            },
        }
    }

    pub fn begin(
        &self,
        owner_key: ExecutionOwnerKey,
        owner_id: Arc<str>,
        origin: TransactionOrigin,
    ) -> Result<TransactionId, KalamDbError> {
        let transaction_id = TransactionId::new(Uuid::now_v7().to_string());
        let handle = TransactionHandle::new(
            transaction_id.clone(),
            owner_key,
            Arc::clone(&owner_id),
            origin,
            self.initial_raft_binding(),
            Instant::now(),
        );

        match self.active_by_owner.entry(owner_key) {
            Entry::Occupied(mut entry) => {
                let existing_transaction_id = entry.get().clone();
                let existing_is_open = self
                    .active_by_id
                    .get(&existing_transaction_id)
                    .map(|handle| handle.state.is_open())
                    .unwrap_or(false);

                if existing_is_open {
                    return Err(KalamDbError::Conflict(format!(
                        "owner '{}' already has an active transaction",
                        owner_id
                    )));
                }

                self.release_primary_key_claims(&existing_transaction_id);
                self.active_by_id.remove(&existing_transaction_id);
                self.write_sets.remove(&existing_transaction_id);
                self.active_by_id.insert(transaction_id.clone(), handle);
                entry.insert(transaction_id.clone());
                Ok(transaction_id)
            },
            Entry::Vacant(entry) => {
                self.active_by_id.insert(transaction_id.clone(), handle);
                entry.insert(transaction_id.clone());
                Ok(transaction_id)
            },
        }
    }

    pub fn stage(
        &self,
        transaction_id: &TransactionId,
        mutation: StagedMutation,
    ) -> Result<(), KalamDbError> {
        if mutation.table_type == TableType::Stream {
            return Err(KalamDbError::InvalidOperation(
                "stream tables are not supported inside explicit transactions".to_string(),
            ));
        }

        if mutation.table_type == TableType::System {
            return Err(KalamDbError::InvalidOperation(
                "system tables are not supported inside explicit transactions".to_string(),
            ));
        }

        if &mutation.transaction_id != transaction_id {
            return Err(KalamDbError::InvalidOperation(format!(
                "staged mutation transaction mismatch: expected '{}', got '{}'",
                transaction_id, mutation.transaction_id
            )));
        }

        let estimated_bytes = mutation.approximate_size_bytes();
        let table_id = mutation.table_id.clone();

        self.validate_table_access(
            transaction_id,
            &mutation.table_id,
            mutation.table_type,
            mutation.user_id.as_ref(),
        )?;

        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;

        if !handle.state.is_open() {
            return Err(Self::state_error(transaction_id, handle.state, "stage writes in"));
        }

        if let Err(error) = self.ensure_bound_leadership_is_current(transaction_id, &mut handle) {
            drop(handle);
            self.mark_transaction_aborted(transaction_id);
            return Err(error);
        }

        let projected_buffer_bytes = handle.write_bytes.saturating_add(estimated_bytes);
        let max_transaction_buffer_bytes = self.app_context.config().max_transaction_buffer_bytes;
        if projected_buffer_bytes > max_transaction_buffer_bytes {
            drop(handle);
            return Err(self.abort_for_buffer_limit(
                transaction_id,
                projected_buffer_bytes,
                max_transaction_buffer_bytes,
            ));
        }
        if let Err(error) = self.memory_ledger.try_reserve_staged(estimated_bytes, 1) {
            drop(handle);
            return Err(self.abort_for_process_budget(transaction_id, &error));
        }

        let mut write_set = self
            .write_sets
            .entry(transaction_id.clone())
            .or_insert_with(|| TransactionWriteSet::new(transaction_id.clone()));
        write_set.stage_with_estimated_size(mutation, estimated_bytes);
        handle.record_staged_write(table_id, write_set.affected_rows(), write_set.buffer_bytes);
        Ok(())
    }

    pub fn stage_batch(
        &self,
        transaction_id: &TransactionId,
        mutations: Vec<StagedMutation>,
    ) -> Result<(), KalamDbError> {
        if mutations.is_empty() {
            return Ok(());
        }

        let mut validated_targets: HashSet<(TableId, TableType, Option<UserId>)> = HashSet::new();
        let mut touched_tables = HashSet::new();
        let mut estimated_sizes = Vec::with_capacity(mutations.len());
        let mut total_estimated_bytes = 0usize;

        for mutation in &mutations {
            if mutation.table_type == TableType::Stream {
                return Err(KalamDbError::InvalidOperation(
                    "stream tables are not supported inside explicit transactions".to_string(),
                ));
            }

            if mutation.table_type == TableType::System {
                return Err(KalamDbError::InvalidOperation(
                    "system tables are not supported inside explicit transactions".to_string(),
                ));
            }

            if &mutation.transaction_id != transaction_id {
                return Err(KalamDbError::InvalidOperation(format!(
                    "staged mutation transaction mismatch: expected '{}', got '{}'",
                    transaction_id, mutation.transaction_id
                )));
            }

            let estimated_bytes = mutation.approximate_size_bytes();
            estimated_sizes.push(estimated_bytes);
            total_estimated_bytes = total_estimated_bytes.saturating_add(estimated_bytes);
            touched_tables.insert(mutation.table_id.clone());

            let target = (mutation.table_id.clone(), mutation.table_type, mutation.user_id.clone());
            if validated_targets.insert(target) {
                self.validate_table_access(
                    transaction_id,
                    &mutation.table_id,
                    mutation.table_type,
                    mutation.user_id.as_ref(),
                )?;
            }
        }

        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;

        if !handle.state.is_open() {
            return Err(Self::state_error(transaction_id, handle.state, "stage writes in"));
        }

        if let Err(error) = self.ensure_bound_leadership_is_current(transaction_id, &mut handle) {
            drop(handle);
            self.mark_transaction_aborted(transaction_id);
            return Err(error);
        }

        let projected_buffer_bytes = handle.write_bytes.saturating_add(total_estimated_bytes);
        let max_transaction_buffer_bytes = self.app_context.config().max_transaction_buffer_bytes;
        if projected_buffer_bytes > max_transaction_buffer_bytes {
            drop(handle);
            return Err(self.abort_for_buffer_limit(
                transaction_id,
                projected_buffer_bytes,
                max_transaction_buffer_bytes,
            ));
        }
        if let Err(error) =
            self.memory_ledger.try_reserve_staged(total_estimated_bytes, mutations.len())
        {
            drop(handle);
            return Err(self.abort_for_process_budget(transaction_id, &error));
        }

        let mut write_set = self
            .write_sets
            .entry(transaction_id.clone())
            .or_insert_with(|| TransactionWriteSet::new(transaction_id.clone()));

        for (mutation, estimated_bytes) in mutations.into_iter().zip(estimated_sizes) {
            write_set.stage_with_estimated_size(mutation, estimated_bytes);
        }

        handle.record_staged_write_batch(
            touched_tables,
            write_set.affected_rows(),
            write_set.buffer_bytes,
        );
        Ok(())
    }

    pub async fn commit(
        &self,
        transaction_id: &TransactionId,
    ) -> Result<TransactionCommitResult, KalamDbError> {
        let owner_key = {
            let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
                KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
            })?;

            if !handle.state.is_open() {
                return Err(Self::state_error(transaction_id, handle.state, "commit"));
            }

            if let Err(error) = self.ensure_bound_leadership_is_current(transaction_id, &mut handle)
            {
                drop(handle);
                self.mark_transaction_aborted(transaction_id);
                return Err(error);
            }

            handle.mark_state(TransactionState::Committing);
            handle.owner_key
        };

        let write_set = self.write_sets.remove(transaction_id).map(|(_, write_set)| write_set);

        let Some(write_set) = write_set.filter(|ws| !ws.ordered_mutations.is_empty()) else {
            return self.seal_committed_without_propose(&owner_key, transaction_id, 0);
        };

        let affected_rows = write_set.affected_rows();
        let sealed = {
            let _fold = kalamdb_observability::dml_stage::stage_guard(
                kalamdb_observability::dml_stage::DmlStage::StagingFold,
            );
            match write_set.fold_commit_owned() {
                Ok(sealed) => sealed,
                Err(error) => {
                    self.abort_open_commit(&owner_key, transaction_id);
                    return Err(KalamDbError::InvalidOperation(error.to_string()));
                },
            }
        };
        if sealed.folded.is_empty() {
            if let Err(error) = self
                .admit_staged_commit_accounted(&sealed.admission_history, sealed.accounted_bytes)
            {
                self.abort_open_commit(&owner_key, transaction_id);
                return Err(error);
            }
            return self.seal_committed_without_propose(&owner_key, transaction_id, affected_rows);
        }
        if let Err(error) = self.admit_staged_commit(&sealed.folded) {
            self.abort_open_commit(&owner_key, transaction_id);
            return Err(error);
        }
        let mutations = sealed.folded;
        drop(sealed.admission_history);

        let response = match self
            .app_context
            .applier()
            .commit_transaction(transaction_id.clone(), mutations)
            .await
        {
            Ok(response) => {
                self.release_primary_key_claims(transaction_id);
                response
            },
            Err(error) => {
                self.abort_open_commit(&owner_key, transaction_id);
                let source = error.into_coded();
                return Err(source
                    .with_context(
                        kalamdb_commons::ErrorCode::CommitFailed,
                        [kalamdb_commons::ErrorArg::text(transaction_id.to_string())],
                    )
                    .into());
            },
        };

        let Some(committed_commit_seq) = response.committed_commit_seq() else {
            self.release_held(transaction_id);
            return Err(KalamDbError::InvalidOperation(format!(
                "transaction '{}' commit response missing commit_seq",
                transaction_id
            )));
        };
        let (notifications_sent, manifest_updates, publisher_events) =
            response.committed_side_effect_counts().unwrap_or((0, 0, 0));

        self.active_by_owner.remove(&owner_key);
        self.release_held(transaction_id);

        let Some((_, mut sealed_handle)) = self.active_by_id.remove(transaction_id) else {
            return Err(KalamDbError::NotFound(format!(
                "transaction '{}' not found during commit",
                transaction_id
            )));
        };
        if let TransactionRaftBinding::BoundCluster { group_id, .. } = sealed_handle.raft_binding {
            self.commit_sequence_tracker.observe_committed(group_id, committed_commit_seq);
        }
        sealed_handle.mark_state(TransactionState::Committed);
        crate::functions::flush_staged_publishes(self.app_context.as_ref(), transaction_id)?;

        Ok(TransactionCommitResult::committed(
            transaction_id.clone(),
            affected_rows,
            Some(committed_commit_seq),
            super::TransactionSideEffects {
                notifications_sent,
                manifest_updates,
                publisher_events,
            },
        ))
    }

    pub fn rollback(&self, transaction_id: &TransactionId) -> Result<(), KalamDbError> {
        let owner_key = {
            let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
                KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
            })?;

            if matches!(
                handle.state,
                TransactionState::TimedOut
                    | TransactionState::Aborted
                    | TransactionState::RolledBack
            ) {
                let owner_key = handle.owner_key;
                drop(handle);
                self.release_held(transaction_id);
                self.write_sets.remove(transaction_id);
                self.release_primary_key_claims(transaction_id);
                crate::functions::drop_staged_publishes(self.app_context.as_ref(), transaction_id);
                self.active_by_owner.remove(&owner_key);
                self.active_by_id.remove(transaction_id);
                return Ok(());
            }

            if handle.state.is_terminal() {
                return Err(Self::state_error(transaction_id, handle.state, "rollback"));
            }

            handle.mark_state(TransactionState::RollingBack);
            handle.owner_key
        };

        self.release_held(transaction_id);
        self.write_sets.remove(transaction_id);
        self.release_primary_key_claims(transaction_id);
        crate::functions::drop_staged_publishes(self.app_context.as_ref(), transaction_id);
        self.active_by_owner.remove(&owner_key);
        let Some((_, mut sealed_handle)) = self.active_by_id.remove(transaction_id) else {
            return Err(KalamDbError::NotFound(format!(
                "transaction '{}' not found during rollback",
                transaction_id
            )));
        };
        sealed_handle.mark_state(TransactionState::RolledBack);

        Ok(())
    }

    pub fn get_overlay(&self, transaction_id: &TransactionId) -> Option<TransactionOverlay> {
        self.write_sets.get(transaction_id).map(|write_set| write_set.merged_overlay())
    }

    /// Snapshot of one table's staged rows. Cloning the overlay is a refcount bump.
    pub fn get_table_overlay(
        &self,
        transaction_id: &TransactionId,
        table_id: &TableId,
    ) -> Option<TransactionOverlay> {
        self.write_sets
            .get(transaction_id)
            .and_then(|write_set| write_set.overlay_for_table(table_id))
    }

    pub fn get_handle(&self, transaction_id: &TransactionId) -> Option<TransactionHandle> {
        self.active_by_id.get(transaction_id).map(|handle| handle.clone())
    }

    #[doc(hidden)]
    pub fn force_raft_binding_for_test(
        &self,
        transaction_id: &TransactionId,
        raft_binding: TransactionRaftBinding,
    ) -> Result<(), KalamDbError> {
        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;
        handle.raft_binding = raft_binding;
        Ok(())
    }

    pub fn validate_table_access(
        &self,
        transaction_id: &TransactionId,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
    ) -> Result<(), KalamDbError> {
        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;

        if !handle.state.is_open() {
            return Err(Self::state_error(transaction_id, handle.state, "access"));
        }

        let Some(group_id) = self.resolve_group_id(table_id, table_type, user_id)? else {
            handle.touch();
            return Ok(());
        };

        let result = match handle.raft_binding {
            TransactionRaftBinding::LocalSingleNode {
                group_id: bound_group_id,
            } => match bound_group_id {
                Some(bound_group_id) if bound_group_id != group_id => {
                    Err(Self::cross_group_access_error(
                        transaction_id,
                        bound_group_id,
                        table_id,
                        group_id,
                    ))
                },
                Some(_) => Ok(()),
                None => {
                    handle.raft_binding = TransactionRaftBinding::LocalSingleNode {
                        group_id: Some(group_id),
                    };
                    Ok(())
                },
            },
            TransactionRaftBinding::UnboundCluster => {
                // Procedure calls execute on the meta leader. That node is often
                // a follower of the data shard that owns the table. Bind to the
                // data leader anyway: commit forwards the Raft proposal there,
                // and a leadership change still aborts the transaction.
                match self.current_leader_for_group(group_id) {
                    Some(leader_node_id) => {
                        handle.raft_binding = TransactionRaftBinding::BoundCluster {
                            group_id,
                            leader_node_id,
                        };
                        Ok(())
                    },
                    None => Err(KalamDbError::NotLeader { leader_addr: None }),
                }
            },
            TransactionRaftBinding::BoundCluster {
                group_id: bound_group_id,
                ..
            } => {
                if bound_group_id != group_id {
                    Err(Self::cross_group_access_error(
                        transaction_id,
                        bound_group_id,
                        table_id,
                        group_id,
                    ))
                } else {
                    Ok(())
                }
            },
        };

        match result {
            Ok(()) => {
                if handle.snapshot_pin.is_none() {
                    handle.snapshot_pin = Some(
                        self.commit_sequence_tracker
                            .pin_guard(group_id, handle.snapshot_log_index.as_ref())
                            .into(),
                    );
                }
                handle.touch();
                Ok(())
            },
            Err(error) => Err(error),
        }
    }

    /// Whether the transaction pin is still the commit frontier for this table's group.
    pub fn snapshot_matches_frontier(
        &self,
        transaction_id: &TransactionId,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
    ) -> Result<bool, KalamDbError> {
        self.validate_table_access(transaction_id, table_id, table_type, user_id)?;
        let Some(pinned) =
            self.get_handle(transaction_id).and_then(|handle| handle.snapshot_commit_seq())
        else {
            return Ok(false);
        };
        let Some(group_id) = self.resolve_group_id(table_id, table_type, user_id)? else {
            return Ok(false);
        };
        Ok(self.commit_sequence_tracker.frontier(group_id) == pinned)
    }

    /// Current commit frontier for a user or shared table group.
    pub fn group_frontier(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
    ) -> Result<u64, KalamDbError> {
        let group_id = self.resolve_group_id(table_id, table_type, user_id)?.ok_or_else(|| {
            KalamDbError::InvalidOperation(format!("table '{table_id}' has no commit group"))
        })?;
        Ok(self.commit_sequence_tracker.frontier(group_id))
    }

    pub fn active_metrics(&self) -> Vec<ActiveTransactionMetric> {
        let now = Instant::now();
        let mut metrics = self
            .active_by_id
            .iter()
            .filter_map(|entry| {
                let handle = entry.value();
                if handle.state.is_terminal() {
                    return None;
                }

                Some(ActiveTransactionMetric {
                    transaction_id: handle.transaction_id.clone(),
                    owner_id: Arc::clone(&handle.owner_id),
                    state: handle.state,
                    age_ms: now.duration_since(handle.started_at).as_millis() as u64,
                    idle_ms: now.duration_since(handle.last_activity_at).as_millis() as u64,
                    write_count: handle.write_count,
                    write_bytes: handle.write_bytes,
                    touched_tables_count: handle.touched_tables.len(),
                    snapshot_commit_seq: handle.snapshot_commit_seq().unwrap_or(0),
                    origin: handle.origin,
                })
            })
            .collect::<Vec<_>>();

        metrics.sort_by(|left, right| {
            left.origin
                .as_str()
                .cmp(right.origin.as_str())
                .then_with(|| left.transaction_id.as_str().cmp(right.transaction_id.as_str()))
        });
        metrics
    }

    pub fn active_for_owner(&self, owner_key: &ExecutionOwnerKey) -> Option<TransactionId> {
        self.active_by_owner.get(owner_key).map(|transaction_id| transaction_id.clone())
    }

    pub fn reject_ddl_in_transaction(
        &self,
        transaction_id: &TransactionId,
    ) -> Result<(), KalamDbError> {
        if let Some(handle) = self.active_by_id.get(transaction_id) {
            if !matches!(handle.state, TransactionState::Committed | TransactionState::RolledBack) {
                return Err(KalamDbError::InvalidOperation(format!(
                    "DDL is not allowed inside explicit transaction '{}'",
                    transaction_id
                )));
            }
        }

        Ok(())
    }

    fn timeout_duration(&self) -> Duration {
        Duration::from_secs(self.app_context.config().transaction_timeout_secs.max(1))
    }

    fn timeout_sweep_interval(timeout: Duration) -> Duration {
        let timeout_secs = timeout.as_secs().max(1);
        Duration::from_secs((timeout_secs / 2).clamp(1, 5))
    }

    fn seal_committed_without_propose(
        &self,
        owner_key: &ExecutionOwnerKey,
        transaction_id: &TransactionId,
        affected_rows: usize,
    ) -> Result<TransactionCommitResult, KalamDbError> {
        self.active_by_owner.remove(owner_key);
        self.release_held(transaction_id);
        let Some((_, mut sealed_handle)) = self.active_by_id.remove(transaction_id) else {
            crate::functions::drop_staged_publishes(self.app_context.as_ref(), transaction_id);
            return Err(KalamDbError::NotFound(format!(
                "transaction '{}' not found during commit",
                transaction_id
            )));
        };
        sealed_handle.mark_state(TransactionState::Committed);
        self.release_primary_key_claims(transaction_id);
        crate::functions::flush_staged_publishes(self.app_context.as_ref(), transaction_id)?;
        Ok(TransactionCommitResult::committed(
            transaction_id.clone(),
            affected_rows,
            None,
            super::TransactionSideEffects::default(),
        ))
    }

    fn abort_open_commit(&self, owner_key: &ExecutionOwnerKey, transaction_id: &TransactionId) {
        self.active_by_owner.remove(owner_key);
        self.release_held(transaction_id);
        if let Some((_, mut sealed_handle)) = self.active_by_id.remove(transaction_id) {
            sealed_handle.mark_state(TransactionState::Aborted);
        }
        self.release_primary_key_claims(transaction_id);
        crate::functions::drop_staged_publishes(self.app_context.as_ref(), transaction_id);
    }

    pub fn mark_transaction_aborted(&self, transaction_id: &TransactionId) {
        if let Some(mut handle) = self.active_by_id.get_mut(transaction_id) {
            handle.mark_state(TransactionState::Aborted);
        }
    }

    pub fn savepoint(
        &self,
        transaction_id: &TransactionId,
        name: &str,
    ) -> Result<(), KalamDbError> {
        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;

        if !handle.state.is_open() {
            return Err(Self::state_error(transaction_id, handle.state, "savepoint"));
        }

        handle.touch();
        drop(handle);

        let mut write_set = self
            .write_sets
            .entry(transaction_id.clone())
            .or_insert_with(|| TransactionWriteSet::new(transaction_id.clone()));
        write_set.push_savepoint(name);
        Ok(())
    }

    pub fn release_savepoint(
        &self,
        transaction_id: &TransactionId,
        name: &str,
    ) -> Result<(), KalamDbError> {
        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;

        if !handle.state.is_open() {
            return Err(Self::state_error(transaction_id, handle.state, "release savepoint"));
        }

        handle.touch();
        drop(handle);

        let released = self
            .write_sets
            .get_mut(transaction_id)
            .map(|mut write_set| write_set.release_savepoint(name))
            .unwrap_or(false);
        if !released {
            return Err(KalamDbError::NotFound(format!(
                "savepoint \"{}\" does not exist",
                name.trim()
            )));
        }
        Ok(())
    }

    pub fn rollback_to_savepoint(
        &self,
        transaction_id: &TransactionId,
        name: &str,
    ) -> Result<(), KalamDbError> {
        let mut handle = self.active_by_id.get_mut(transaction_id).ok_or_else(|| {
            KalamDbError::NotFound(format!("transaction '{}' not found", transaction_id))
        })?;

        if !matches!(
            handle.state,
            TransactionState::OpenRead | TransactionState::OpenWrite | TransactionState::Aborted
        ) {
            return Err(Self::state_error(transaction_id, handle.state, "rollback to savepoint"));
        }

        let previous_bytes = handle.write_bytes;
        let previous_count = handle.write_count;
        let Some((write_count, write_bytes)) = self
            .write_sets
            .get_mut(transaction_id)
            .and_then(|mut write_set| write_set.rollback_to_savepoint(name))
        else {
            return Err(KalamDbError::NotFound(format!(
                "savepoint \"{}\" does not exist",
                name.trim()
            )));
        };

        handle.write_count = write_count;
        handle.write_bytes = write_bytes;
        self.memory_ledger.release_staged(
            previous_bytes.saturating_sub(write_bytes),
            previous_count.saturating_sub(write_count),
        );
        handle.has_write_set = write_count > 0;
        handle.mark_state(if write_count > 0 {
            TransactionState::OpenWrite
        } else {
            TransactionState::OpenRead
        });
        Ok(())
    }

    async fn run_timeout_sweeper(coordinator: Weak<Self>, sweep_interval: Duration) {
        let mut interval = tokio::time::interval(sweep_interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);

        loop {
            interval.tick().await;

            let Some(coordinator) = coordinator.upgrade() else {
                break;
            };

            coordinator.sweep_timed_out_transactions();
        }
    }

    fn sweep_timed_out_transactions(&self) {
        let timeout = self.timeout_duration();
        let now = Instant::now();
        let expired_transactions = self
            .active_by_id
            .iter()
            .filter_map(|entry| {
                let handle = entry.value();
                if handle.state.is_open() && now.duration_since(handle.last_activity_at) >= timeout
                {
                    Some((
                        handle.transaction_id.clone(),
                        now.duration_since(handle.started_at),
                        now.duration_since(handle.last_activity_at),
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        for (transaction_id, age, idle) in expired_transactions {
            self.timeout_transaction(&transaction_id, age, idle);
        }
    }

    fn timeout_transaction(&self, transaction_id: &TransactionId, age: Duration, idle: Duration) {
        let Some(mut handle) = self.active_by_id.get_mut(transaction_id) else {
            return;
        };

        if !handle.state.is_open() {
            return;
        }

        handle.mark_state(TransactionState::TimedOut);
        drop(handle);
        self.release_held(transaction_id);
        self.write_sets.remove(transaction_id);
        self.release_primary_key_claims(transaction_id);

        tracing::warn!(
            transaction_id = %transaction_id,
            age_ms = age.as_millis() as u64,
            idle_ms = idle.as_millis() as u64,
            "transaction timed out"
        );
    }

    fn release_primary_key_claims(&self, transaction_id: &TransactionId) {
        primary_key_claims().release_owner(transaction_id);
    }

    /// Return this transaction's staged payload and overlay charge. A second call is a no-op.
    fn release_held(&self, transaction_id: &TransactionId) {
        let Some(mut handle) = self.active_by_id.get_mut(transaction_id) else {
            return;
        };
        let bytes = std::mem::take(&mut handle.write_bytes);
        let mutations = std::mem::take(&mut handle.write_count);
        drop(handle);
        self.memory_ledger.release_staged(bytes, mutations);
    }

    fn discard_staged_transaction(&self, transaction_id: &TransactionId) {
        if let Some(mut handle) = self.active_by_id.get_mut(transaction_id) {
            handle.mark_state(TransactionState::Aborted);
        }
        self.write_sets.remove(transaction_id);
        self.release_primary_key_claims(transaction_id);
    }

    fn abort_for_buffer_limit(
        &self,
        transaction_id: &TransactionId,
        projected_buffer_bytes: usize,
        max_transaction_buffer_bytes: usize,
    ) -> KalamDbError {
        self.release_held(transaction_id);
        self.discard_staged_transaction(transaction_id);
        tracing::warn!(
            transaction_id = %transaction_id,
            projected_buffer_bytes,
            max_transaction_buffer_bytes,
            "transaction buffer limit exceeded"
        );
        KalamDbError::InvalidOperation(format!(
            "transaction '{}' exceeded buffer limit of {} bytes and was aborted",
            transaction_id, max_transaction_buffer_bytes
        ))
    }

    fn abort_for_process_budget(
        &self,
        transaction_id: &TransactionId,
        error: &kalamdb_commons::MemoryBudgetError,
    ) -> KalamDbError {
        self.release_held(transaction_id);
        self.discard_staged_transaction(transaction_id);
        tracing::warn!(
            transaction_id = %transaction_id,
            error = %error,
            "process memory budget exceeded"
        );
        KalamDbError::InvalidOperation(format!(
            "transaction '{}' exceeded process memory budget and was aborted: {error}",
            transaction_id
        ))
    }

    fn state_error(
        transaction_id: &TransactionId,
        state: TransactionState,
        action: &str,
    ) -> KalamDbError {
        match state {
            TransactionState::TimedOut => KalamDbError::InvalidOperation(format!(
                "cannot {} transaction '{}' because it timed out and was aborted",
                action, transaction_id
            )),
            TransactionState::Aborted => KalamDbError::InvalidOperation(format!(
                "cannot {} transaction '{}' because it was aborted",
                action, transaction_id
            )),
            _ => KalamDbError::InvalidOperation(format!(
                "cannot {} transaction '{}' while it is {}",
                action, transaction_id, state
            )),
        }
    }

    fn initial_raft_binding(&self) -> TransactionRaftBinding {
        if self.app_context.is_cluster_mode() {
            TransactionRaftBinding::UnboundCluster
        } else {
            TransactionRaftBinding::LocalSingleNode { group_id: None }
        }
    }

    fn cross_group_access_error(
        transaction_id: &TransactionId,
        bound_group_id: GroupId,
        table_id: &TableId,
        group_id: GroupId,
    ) -> KalamDbError {
        KalamDbError::InvalidOperation(format!(
            "explicit transaction '{}' is already bound to data raft group '{}' and \
             cannot access table '{}' in group '{}'",
            transaction_id, bound_group_id, table_id, group_id
        ))
    }

    fn admit_staged_commit(&self, mutations: &[StagedMutation]) -> Result<(), KalamDbError> {
        self.admit_staged_commit_accounted(
            mutations,
            mutations.iter().map(StagedMutation::approximate_size_bytes).sum(),
        )
    }

    fn admit_staged_commit_accounted(
        &self,
        mutations: &[StagedMutation],
        accounted_bytes: usize,
    ) -> Result<(), KalamDbError> {
        let mut groups = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            groups.push(self.resolve_group_id(
                &mutation.table_id,
                mutation.table_type,
                mutation.user_id.as_ref(),
            )?);
        }
        let max_bytes = self.app_context.config().max_transaction_buffer_bytes;
        admit_versioned_commit(mutations, &groups, max_bytes, mutations.len() as u64)
            .map_err(|error| KalamDbError::InvalidOperation(error.to_string()))?;
        if accounted_bytes > max_bytes {
            return Err(KalamDbError::InvalidOperation(format!(
                "transaction buffer of {accounted_bytes} bytes exceeds max_transaction_buffer_bytes {max_bytes}"
            )));
        }
        Ok(())
    }

    fn resolve_group_id(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
    ) -> Result<Option<GroupId>, KalamDbError> {
        let router = self.app_context.shard_router();
        let group_id = match table_type {
            TableType::User => router.user_group_id(user_id.ok_or_else(|| {
                KalamDbError::InvalidOperation(format!(
                    "transactional access to user table '{}' requires user_id",
                    table_id
                ))
            })?),
            TableType::Shared => self.app_context.shared_group_id(table_id)?,
            TableType::Stream => {
                return Err(KalamDbError::InvalidOperation(
                    "stream tables are not supported inside explicit transactions".to_string(),
                ));
            },
            TableType::System => return Ok(None),
        };

        Ok(Some(group_id))
    }

    fn current_leader_for_group(&self, group_id: GroupId) -> Option<NodeId> {
        if !self.app_context.is_cluster_mode() {
            return Some(self.app_context.executor().node_id());
        }

        let executor = self.app_context.executor();
        let raft_executor = executor.as_any().downcast_ref::<RaftExecutor>()?;
        raft_executor.manager().current_leader(group_id)
    }

    fn ensure_bound_leadership_is_current(
        &self,
        transaction_id: &TransactionId,
        handle: &mut TransactionHandle,
    ) -> Result<(), KalamDbError> {
        let TransactionRaftBinding::BoundCluster {
            group_id,
            leader_node_id,
        } = handle.raft_binding
        else {
            return Ok(());
        };

        let current_leader_node_id = self.current_leader_for_group(group_id);
        if current_leader_node_id == Some(leader_node_id) {
            return Ok(());
        }

        handle.mark_state(TransactionState::Aborted);
        Err(Self::leader_change_error(
            transaction_id,
            group_id,
            leader_node_id,
            current_leader_node_id,
        ))
    }

    fn leader_change_error(
        transaction_id: &TransactionId,
        group_id: GroupId,
        prior_leader_node_id: NodeId,
        current_leader_node_id: Option<NodeId>,
    ) -> KalamDbError {
        let current_leader = current_leader_node_id
            .map(|node_id| node_id.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        KalamDbError::InvalidOperation(format!(
            "transaction '{}' was aborted because leader for bound raft group '{}' changed from \
             node '{}' to '{}'; retry in a new transaction",
            transaction_id, group_id, prior_leader_node_id, current_leader
        ))
    }
}

#[async_trait::async_trait]
impl kalamdb_transactions::TransactionEngine for TransactionCoordinator {
    async fn begin(
        &self,
        owner_key: ExecutionOwnerKey,
        owner_id: Arc<str>,
        origin: TransactionOrigin,
    ) -> kalamdb_transactions::TransactionEngineResult<TransactionId> {
        TransactionCoordinator::begin(self, owner_key, owner_id, origin)
            .map_err(kalamdb_transactions::TransactionEngineError::operation)
    }

    async fn commit(
        &self,
        transaction_id: &TransactionId,
    ) -> kalamdb_transactions::TransactionEngineResult<()> {
        TransactionCoordinator::commit(self, transaction_id)
            .await
            .map(|_| ())
            .map_err(|error| kalamdb_transactions::TransactionEngineError::Sql {
                sqlstate: error.sqlstate(),
                message: error.user_message().into_owned(),
            })
    }

    async fn rollback(
        &self,
        transaction_id: &TransactionId,
    ) -> kalamdb_transactions::TransactionEngineResult<()> {
        TransactionCoordinator::rollback(self, transaction_id)
            .map_err(kalamdb_transactions::TransactionEngineError::operation)
    }

    fn active_for_owner(&self, owner_key: &ExecutionOwnerKey) -> Option<TransactionId> {
        TransactionCoordinator::active_for_owner(self, owner_key)
    }

    fn get_handle(&self, transaction_id: &TransactionId) -> Option<TransactionHandle> {
        TransactionCoordinator::get_handle(self, transaction_id)
    }
}
