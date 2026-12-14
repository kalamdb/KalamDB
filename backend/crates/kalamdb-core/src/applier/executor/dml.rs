//! DML Executor - Handles data manipulation (INSERT/UPDATE/DELETE)
//!
//! This module contains the logic for executing data operations against
//! specific table providers. It is designed to be stateless and thread-safe,
//! allowing concurrent execution from multiple Data Raft groups.
//!
//! ## Design
//!
//! - Stateless: No internal locks, safe for parallel execution across shards
//! - Unified: Same code path for standalone and cluster modes
//! - Provider-agnostic: Handles User, Stream, and Shared table types

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use kalamdb_commons::{
    ids::{SharedTableRowId, UserTableRowId, VersionId},
    models::{rows::Row, OperationKind, TopicOp, TransactionId, UserId},
    schemas::TableType,
    websocket::{ChangeNotification, ChangeType},
    MemoryClass, PkBucketKey, Reservation, TableId,
};
use kalamdb_raft::{assign_entry_versions, TransactionApplyResult};
use kalamdb_sharding::GroupId;
use kalamdb_system::{FileRef, NotificationService as NotificationServiceTrait, TopicPublisher};
use kalamdb_tables::{
    batch_baseline_requests, AuthoritativeBaseline, BaselineRequest, KalamTableProvider,
    PlannedScopeFinish, SharedTableRow, TargetResolutionCache, UserTableRow, BASELINE_BATCH_LIMIT,
};
use kalamdb_transactions::{admit_versioned_commit, ScopedTargetKey, StagedMutation, TableScope};

use super::prepared_commit::{CommitFinish, FileCleanupIntent, PreparedCommitBatch};
use crate::{
    app_context::AppContext,
    applier::{
        error::ApplierError,
        executor::utils::fileref_util::{
            collect_file_refs_from_row, collect_replaced_file_refs_for_update,
            delete_file_refs_best_effort,
        },
    },
    providers::StreamTableEngine,
    transactions::CommitSideEffectPlan,
};

/// Executor for DML operations (Data Plane)
///
/// This executor is stateless and designed for concurrent access from
/// multiple Data Raft groups. Each method accesses the schema registry
/// to get the appropriate provider and performs the operation.
fn vector_upsert(
    provider: &KalamTableProvider,
    version: VersionId,
    fields: &Row,
) -> Option<PlannedScopeFinish> {
    if provider.has_vector_columns() {
        Some(PlannedScopeFinish::Upsert {
            version,
            row: fields.clone(),
        })
    } else {
        None
    }
}

fn vector_delete(
    provider: &KalamTableProvider,
    version: VersionId,
    pk: &str,
) -> Option<PlannedScopeFinish> {
    if provider.has_vector_columns() {
        Some(PlannedScopeFinish::Delete {
            version,
            pk: pk.to_string(),
        })
    } else {
        None
    }
}

fn table_has_file_column(app_context: &AppContext, table_id: &TableId) -> bool {
    app_context.schema_registry().get(table_id).is_some_and(|cached| {
        cached.table.columns.iter().any(|column| {
            matches!(column.data_type(), kalamdb_commons::models::datatypes::KalamDataType::File)
        })
    })
}

fn shared_update_targets(
    updates: &[Row],
    pk_values: Option<&[String]>,
    filter: Option<&str>,
    versions: &[VersionId],
) -> Result<Vec<(String, Row, VersionId)>, ApplierError> {
    if let Some(pk_values) = pk_values {
        if pk_values.len() != updates.len() || pk_values.len() != versions.len() {
            return Err(ApplierError::Validation(format!(
                "shared update version count {} does not match {} primary keys and {} update rows",
                versions.len(),
                pk_values.len(),
                updates.len()
            )));
        }
        return Ok(pk_values
            .iter()
            .zip(updates.iter().cloned())
            .zip(versions.iter().copied())
            .map(|((pk, row), version)| (pk.clone(), row, version))
            .collect());
    }

    if updates.len() != 1 || versions.len() != 1 {
        return Err(ApplierError::Validation(
            "shared update without pk_values writes one final row and requires one version slot"
                .into(),
        ));
    }
    let pk_value = filter.ok_or_else(|| {
        ApplierError::Validation("Update requires filter with PK value".to_string())
    })?;
    Ok(vec![(pk_value.to_string(), updates[0].clone(), versions[0])])
}

pub struct DmlExecutor {
    app_context: Arc<AppContext>,
}

impl DmlExecutor {
    /// Create a new DmlExecutor
    pub fn new(app_context: Arc<AppContext>) -> Self {
        Self { app_context }
    }

    fn dml_group_id(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
    ) -> Option<GroupId> {
        let router = self.app_context.shard_router();
        match table_type {
            TableType::User | TableType::Stream => user_id.map(|uid| router.user_group_id(uid)),
            TableType::Shared => self.app_context.shared_group_id(table_id).ok(),
            TableType::System => None,
        }
    }

    fn admission_groups(&self, mutations: &[StagedMutation]) -> Vec<Option<GroupId>> {
        mutations
            .iter()
            .map(|mutation| match mutation.table_type {
                TableType::Stream | TableType::System => None,
                TableType::User | TableType::Shared => self.dml_group_id(
                    &mutation.table_id,
                    mutation.table_type,
                    mutation.user_id.as_ref(),
                ),
            })
            .collect()
    }

    fn local_versions(&self, slot_count: usize) -> Result<(u64, Vec<VersionId>), ApplierError> {
        let log_index = self.app_context.commit_sequence_tracker().allocate_next();
        let versions = assign_entry_versions(log_index, slot_count)
            .map_err(|error| ApplierError::Validation(error.to_string()))?;
        Ok((log_index, versions))
    }

    fn log_index_from_versions(versions: &[VersionId]) -> Result<u64, ApplierError> {
        let version = versions
            .first()
            .ok_or_else(|| ApplierError::Validation("DML apply missing VersionId".to_string()))?;
        Ok(version.as_u64() >> 16)
    }

    fn defer_observe(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
        log_index: u64,
    ) {
        let tracker = self.app_context.commit_sequence_tracker();
        let group_id = self.dml_group_id(table_id, table_type, user_id);
        kalamdb_store::defer_after_persist(move || {
            if let Some(group_id) = group_id {
                tracker.observe_committed(group_id, log_index);
            }
        });
    }

    fn defer_observe_and_dispatch(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
        log_index: u64,
        side_effect_plan: crate::transactions::CommitSideEffectPlan,
    ) -> usize {
        let notifications_sent = side_effect_plan
            .notifications
            .iter()
            .map(|dispatch| dispatch.notifications.len())
            .sum();
        let tracker = self.app_context.commit_sequence_tracker();
        let group_id = self.dml_group_id(table_id, table_type, user_id);
        let notification_service = Arc::clone(self.app_context.notification_service());
        let topic_publisher = self.app_context.topic_publisher();
        kalamdb_store::defer_after_persist(move || {
            if let Some(group_id) = group_id {
                tracker.observe_committed(group_id, log_index);
            }
            for dispatch in &side_effect_plan.notifications {
                for notification in &dispatch.notifications {
                    let publish_user =
                        notification.actor_user_id.clone().or_else(|| {
                            match &dispatch.owner_scope {
                                crate::transactions::FanoutOwnerScope::Shared => None,
                                crate::transactions::FanoutOwnerScope::User(uid) => {
                                    Some(uid.clone())
                                },
                            }
                        });
                    if topic_publisher.has_topics_for_table(&notification.table_id) {
                        let op = Self::topic_op_for_change(&notification.change_type);
                        if let Err(error) = topic_publisher.publish_for_table(
                            &notification.table_id,
                            op,
                            &notification.row_data,
                            publish_user.as_ref(),
                        ) {
                            log::warn!(
                                "Topic publish failed for transaction change on table {}: {}",
                                notification.table_id,
                                error
                            );
                        }
                    }
                }
            }
            let _ = notification_service.dispatch_commit_plan(&side_effect_plan);
        });
        notifications_sent
    }

    /// Queue one committed change for post-persist topic publish and live fanout.
    ///
    /// Topic delivery does not require a live subscriber. The deferred hook
    /// publishes only after the Raft batch is durable.
    fn stage_commit_notification(
        &self,
        plan: &mut crate::transactions::CommitSideEffectPlan,
        owner_scope: crate::transactions::FanoutOwnerScope,
        notification: ChangeNotification,
    ) {
        let publish =
            self.app_context.topic_publisher().has_topics_for_table(&notification.table_id);
        if publish {
            plan.record_publisher_event();
        }
        let table_type = match &owner_scope {
            crate::transactions::FanoutOwnerScope::Shared => TableType::Shared,
            crate::transactions::FanoutOwnerScope::User(_) => TableType::User,
        };
        let notify_scope =
            crate::live_adapters::live_notify_scope(table_type, owner_scope.user_id());
        let live = NotificationServiceTrait::has_subscribers(
            self.app_context.notification_service().as_ref(),
            notify_scope.as_ref(),
            &notification.table_id,
        );
        if publish || live {
            plan.push_notification(owner_scope, notification);
        }
    }

    async fn load_provider(
        &self,
        table_id: &TableId,
        provider_label: &'static str,
    ) -> Result<Arc<kalamdb_tables::KalamTableProvider>, ApplierError> {
        let schema_registry = self.app_context.schema_registry();

        if let Some(provider) = schema_registry.get_kalam_provider(table_id) {
            return Ok(provider);
        }

        schema_registry.get_table_if_exists_async(table_id).await.map_err(|e| {
            ApplierError::Execution(format!(
                "Failed to reload {} metadata for {}: {}",
                provider_label, table_id, e
            ))
        })?;

        schema_registry
            .get_kalam_provider(table_id)
            .ok_or_else(|| ApplierError::not_found(provider_label, table_id))
    }

    fn table_has_file_columns(&self, table_id: &TableId) -> bool {
        match self.app_context.schema_registry().get_table_if_exists(table_id) {
            Ok(Some(table_def)) => table_def.columns.iter().any(|column| {
                column.data_type() == kalamdb_commons::models::datatypes::KalamDataType::File
            }),
            Ok(None) => false,
            Err(error) => {
                log::warn!(
                    "Failed to load table definition for {} while checking file columns: {}",
                    table_id,
                    error
                );
                false
            },
        }
    }

    fn validate_file_columns_for_rows(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: Option<&UserId>,
        rows: &[Row],
    ) -> Result<(), ApplierError> {
        let Some(cached) = self.app_context.schema_registry().get(table_id) else {
            return Ok(());
        };
        validate_and_commit_file_columns_for_rows(
            &self.app_context,
            &cached,
            table_id,
            table_type,
            user_id,
            rows,
        )
        .map_err(ApplierError::Validation)
    }

    fn collect_file_refs_for_prior_row(
        &self,
        table_id: &TableId,
        prior_row: &Row,
        operation_kind: OperationKind,
        payload: Option<&Row>,
    ) -> Vec<FileRef> {
        match operation_kind {
            OperationKind::Update => {
                let Some(payload) = payload else {
                    log::warn!(
                        "Missing update payload while collecting file refs for {}",
                        table_id
                    );
                    return Vec::new();
                };
                collect_replaced_file_refs_for_update(
                    self.app_context.as_ref(),
                    table_id,
                    prior_row,
                    payload,
                )
            },
            OperationKind::Delete => {
                collect_file_refs_from_row(self.app_context.as_ref(), table_id, prior_row)
            },
            OperationKind::Insert => Vec::new(),
        }
    }

    fn emit_autocommit_notification(
        &self,
        user_id: Option<&UserId>,
        notification: ChangeNotification,
    ) {
        self.emit_autocommit_notification_with_scope(user_id, user_id, notification);
    }

    fn emit_shared_autocommit_notification(
        &self,
        actor_user_id: Option<&UserId>,
        notification: ChangeNotification,
    ) {
        self.emit_autocommit_notification_with_scope(None, actor_user_id, notification);
    }

    fn emit_autocommit_notification_with_scope(
        &self,
        subscriber_user_id: Option<&UserId>,
        actor_user_id: Option<&UserId>,
        notification: ChangeNotification,
    ) {
        let table_type = if subscriber_user_id.is_some() {
            TableType::User
        } else {
            TableType::Shared
        };
        let notify_scope = crate::live_adapters::live_notify_scope(table_type, subscriber_user_id);
        let has_live_subscribers = NotificationServiceTrait::has_subscribers(
            self.app_context.notification_service().as_ref(),
            notify_scope.as_ref(),
            &notification.table_id,
        );
        let table_id = notification.table_id.clone();
        let notification_service = Arc::clone(self.app_context.notification_service());
        let topic_publisher = self.app_context.topic_publisher();
        let publish_user = actor_user_id.cloned();
        kalamdb_store::defer_after_persist(move || {
            if topic_publisher.has_topics_for_table(&notification.table_id) {
                let op = Self::topic_op_for_change(&notification.change_type);
                if let Err(error) = topic_publisher.publish_for_table(
                    &notification.table_id,
                    op,
                    &notification.row_data,
                    publish_user.as_ref(),
                ) {
                    log::warn!(
                        "Topic publish failed for autocommit change on table {}: {}",
                        notification.table_id,
                        error
                    );
                }
            }
            if has_live_subscribers {
                crate::live_adapters::publish_live_table_change(
                    Some(notification_service.as_ref()),
                    table_type,
                    notify_scope.as_ref(),
                    &table_id,
                    notification,
                );
            }
        });
    }

    // =========================================================================
    // User Table Operations (per-user sharded data)
    // =========================================================================

    /// Insert rows into a user table
    pub async fn insert_user_data(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        rows: &[Row],
    ) -> Result<usize, ApplierError> {
        let (_log_index, versions) = self.local_versions(rows.len())?;
        self.insert_user_data_with_versions(table_id, user_id, rows.to_vec(), &versions)
            .await
    }

    pub async fn insert_user_data_with_versions(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<usize, ApplierError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let log_index = Self::log_index_from_versions(versions)?;
        self.validate_file_columns_for_rows(table_id, TableType::User, Some(user_id), &rows)?;

        let provider_arc = self.load_provider(table_id, "Table provider").await?;

        // Try a user table first, then StreamTableEngine
        if provider_arc.is_user() {
            let provider = provider_arc.as_ref();
            let row_ids = provider
                .insert_user_batch_with_versions(user_id, rows, versions)
                .await
                .map_err(|e| ApplierError::from_table(e, "Failed to insert batch"))?;
            self.defer_observe(table_id, TableType::User, Some(user_id), log_index);
            log::debug!("DmlExecutor: Inserted {} rows into {}", row_ids.len(), table_id);
            Ok(row_ids.len())
        } else if let Some(provider) = provider_arc.as_stream() {
            let row_ids = provider.insert_batch(user_id, rows, versions).await.map_err(|e| {
                ApplierError::Execution(format!("Failed to insert stream batch: {}", e))
            })?;
            self.defer_observe(table_id, TableType::Stream, Some(user_id), log_index);
            log::debug!("DmlExecutor: Inserted {} stream rows into {}", row_ids.len(), table_id);
            Ok(row_ids.len())
        } else {
            Err(ApplierError::Execution(format!(
                "Provider type mismatch for user table {}",
                table_id
            )))
        }
    }

    /// Insert ordinal field payloads for a user table. `Ok(None)` means this table is not a user
    /// table and the caller should decode logical rows.
    pub async fn insert_user_encoded_fields(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        payloads: &[Vec<u8>],
        versions: &[VersionId],
    ) -> Result<Option<usize>, ApplierError> {
        if payloads.is_empty() {
            return Ok(Some(0));
        }
        if table_has_file_column(self.app_context.as_ref(), table_id) {
            return Ok(None);
        }
        let provider_arc = self.load_provider(table_id, "Table provider").await?;
        if !provider_arc.is_user() {
            return Ok(None);
        }
        let provider = provider_arc.as_ref();
        let log_index = Self::log_index_from_versions(versions)?;
        let count = provider
            .insert_user_encoded_fields_with_versions(user_id, payloads, versions)
            .await
            .map_err(|error| ApplierError::from_table(error, "Failed to insert batch"))?;
        self.defer_observe(table_id, TableType::User, Some(user_id), log_index);
        Ok(Some(count))
    }

    /// Update rows in a user table
    pub async fn update_user_data(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        updates: &[Row],
        filter: Option<&str>,
    ) -> Result<usize, ApplierError> {
        let (_log_index, versions) = self.local_versions(1)?;
        self.update_user_data_with_versions(table_id, user_id, updates, filter, &versions)
            .await
    }

    pub async fn update_user_data_with_versions(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        updates: &[Row],
        filter: Option<&str>,
        versions: &[VersionId],
    ) -> Result<usize, ApplierError> {
        let pk_value = filter.ok_or_else(|| {
            ApplierError::Validation("Update requires filter with PK value".to_string())
        })?;

        let update_row = updates.first().ok_or_else(|| {
            ApplierError::Validation("Update requires at least one update row".to_string())
        })?;
        let log_index = Self::log_index_from_versions(versions)?;
        let version = *versions.first().expect("version");
        self.validate_file_columns_for_rows(table_id, TableType::User, Some(user_id), updates)?;

        let provider_arc = self.load_provider(table_id, "Table provider").await?;

        if provider_arc.is_user() {
            let provider = provider_arc.as_ref();
            let applied = provider
                .update_user_batch_deferred(
                    user_id,
                    &[(pk_value.to_string(), update_row.clone(), version)],
                )
                .await
                .map_err(|e| ApplierError::Execution(format!("Failed to update row: {}", e)))?;

            if let Some(mutation) = applied.into_iter().next() {
                if let Some(notification) = mutation.notification {
                    self.emit_autocommit_notification(Some(user_id), notification);
                }
                let replaced_refs = self.collect_file_refs_for_prior_row(
                    table_id,
                    &mutation.prior,
                    OperationKind::Update,
                    mutation.payload.as_ref(),
                );
                self.queue_replaced_files(vec![FileCleanupIntent {
                    table_id: table_id.clone(),
                    table_type: TableType::User,
                    user_id: Some(user_id.clone()),
                    file_refs: replaced_refs,
                }])
                .await;
                self.defer_observe(table_id, TableType::User, Some(user_id), log_index);
                Ok(1)
            } else {
                Ok(0)
            }
        } else if let Some(provider) = provider_arc.as_stream() {
            self.update_stream_provider(provider, user_id, pk_value, update_row.clone(), version)
                .await
        } else {
            Err(ApplierError::Execution(format!(
                "Provider type mismatch for user table {}",
                table_id
            )))
        }
    }

    /// Delete rows from a user table
    pub async fn delete_user_data(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        pk_values: Option<&[String]>,
    ) -> Result<usize, ApplierError> {
        let slot_count = pk_values.map(|values| values.len()).unwrap_or(0);
        let (_log_index, versions) = self.local_versions(slot_count.max(1))?;
        self.delete_user_data_with_versions(table_id, user_id, pk_values, &versions)
            .await
    }

    pub async fn delete_user_data_with_versions(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        pk_values: Option<&[String]>,
        versions: &[VersionId],
    ) -> Result<usize, ApplierError> {
        let pk_values = pk_values.ok_or_else(|| {
            ApplierError::Validation("Delete requires pk_values list".to_string())
        })?;

        if pk_values.is_empty() {
            return Ok(0);
        }
        let log_index = Self::log_index_from_versions(versions)?;

        let provider_arc = self.load_provider(table_id, "Table provider").await?;

        if provider_arc.is_user() {
            let provider = provider_arc.as_ref();
            let applied =
                provider
                    .delete_user_batch_deferred(user_id, pk_values, versions)
                    .await
                    .map_err(|e| ApplierError::Execution(format!("Failed to delete row: {}", e)))?;
            let deleted_count = applied.len();
            let mut cleanup = Vec::new();
            for mutation in applied {
                if let Some(notification) = mutation.notification {
                    self.emit_autocommit_notification(Some(user_id), notification);
                }
                cleanup.push(FileCleanupIntent {
                    table_id: table_id.clone(),
                    table_type: TableType::User,
                    user_id: Some(user_id.clone()),
                    file_refs: self.collect_file_refs_for_prior_row(
                        table_id,
                        &mutation.prior,
                        OperationKind::Delete,
                        None,
                    ),
                });
            }
            self.queue_replaced_files(cleanup).await;
            log::debug!("DmlExecutor: Deleted {} rows from {}", deleted_count, table_id);
            if deleted_count > 0 {
                self.defer_observe(table_id, TableType::User, Some(user_id), log_index);
            }
            Ok(deleted_count)
        } else if let Some(provider) = provider_arc.as_stream() {
            let mut deleted_count = 0;
            for (pk_value, version) in pk_values.iter().zip(versions.iter().copied()) {
                if provider
                    .delete_by_id_field(user_id, pk_value, version)
                    .await
                    .map_err(|e| ApplierError::Execution(format!("Failed to delete row: {}", e)))?
                {
                    deleted_count += 1;
                }
            }
            log::debug!("DmlExecutor: Deleted {} stream rows from {}", deleted_count, table_id);
            Ok(deleted_count)
        } else {
            Err(ApplierError::Execution(format!(
                "Provider type mismatch for user table {}",
                table_id
            )))
        }
    }

    // =========================================================================
    // Shared Table Operations (global data, not per-user)
    // =========================================================================

    /// Insert rows into a shared table
    pub async fn insert_shared_data(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        rows: &[Row],
    ) -> Result<usize, ApplierError> {
        let (_log_index, versions) = self.local_versions(rows.len())?;
        self.insert_shared_data_with_versions(table_id, actor_user_id, rows.to_vec(), &versions)
            .await
    }

    pub async fn insert_shared_data_with_versions(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<usize, ApplierError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let log_index = Self::log_index_from_versions(versions)?;
        self.validate_file_columns_for_rows(table_id, TableType::Shared, None, &rows)?;

        let provider_arc = self.load_provider(table_id, "Shared table provider").await?;

        if provider_arc.is_shared() {
            let provider = provider_arc.as_ref();
            let row_ids = provider
                .insert_shared_batch_with_versions(actor_user_id, rows, versions)
                .await
                .map_err(|e| ApplierError::from_table(e, "Failed to insert batch"))?;
            self.defer_observe(table_id, TableType::Shared, actor_user_id, log_index);
            log::debug!("DmlExecutor: Inserted {} shared rows into {}", row_ids.len(), table_id);
            Ok(row_ids.len())
        } else {
            Err(ApplierError::Execution(format!(
                "Provider type mismatch for shared table {}",
                table_id
            )))
        }
    }

    /// Insert ordinal field payloads for a shared table.
    pub async fn insert_shared_encoded_fields(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        payloads: &[Vec<u8>],
        versions: &[VersionId],
    ) -> Result<Option<usize>, ApplierError> {
        if payloads.is_empty() {
            return Ok(Some(0));
        }
        if table_has_file_column(self.app_context.as_ref(), table_id) {
            return Ok(None);
        }
        let provider_arc = self.load_provider(table_id, "Shared table provider").await?;
        if !provider_arc.is_shared() {
            return Ok(None);
        }
        let provider = provider_arc.as_ref();
        let log_index = Self::log_index_from_versions(versions)?;
        let count = provider
            .insert_shared_encoded_fields_with_versions(actor_user_id, payloads, versions)
            .await
            .map_err(|error| ApplierError::from_table(error, "Failed to insert batch"))?;
        self.defer_observe(table_id, TableType::Shared, actor_user_id, log_index);
        Ok(Some(count))
    }

    /// Update rows in a shared table
    pub async fn update_shared_data(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        updates: &[Row],
        filter: Option<&str>,
    ) -> Result<usize, ApplierError> {
        let (_log_index, versions) = self.local_versions(1)?;
        self.update_shared_data_with_versions(
            table_id,
            actor_user_id,
            updates,
            None,
            filter,
            &versions,
        )
        .await
    }

    pub async fn update_shared_data_with_versions(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        updates: &[Row],
        pk_values: Option<&[String]>,
        filter: Option<&str>,
        versions: &[VersionId],
    ) -> Result<usize, ApplierError> {
        if updates.is_empty() {
            return Ok(0);
        }
        let targets = shared_update_targets(updates, pk_values, filter, versions)?;
        let log_index = Self::log_index_from_versions(versions)?;
        self.validate_file_columns_for_rows(table_id, TableType::Shared, None, updates)?;

        let provider_arc = self.load_provider(table_id, "Shared table provider").await?;

        if provider_arc.is_shared() {
            let provider = provider_arc.as_ref();
            let applied = provider
                .update_shared_batch_deferred(&targets)
                .await
                .map_err(|e| ApplierError::Execution(format!("Failed to update row: {}", e)))?;
            let affected_rows = applied.len();
            let mut cleanup = Vec::new();
            for mutation in applied {
                if let Some(notification) = mutation.notification {
                    self.emit_shared_autocommit_notification(actor_user_id, notification);
                }
                cleanup.push(FileCleanupIntent {
                    table_id: table_id.clone(),
                    table_type: TableType::Shared,
                    user_id: None,
                    file_refs: self.collect_file_refs_for_prior_row(
                        table_id,
                        &mutation.prior,
                        OperationKind::Update,
                        mutation.payload.as_ref(),
                    ),
                });
            }
            self.queue_replaced_files(cleanup).await;

            log::debug!("DmlExecutor: Updated {} shared row(s) in {}", affected_rows, table_id);
            if affected_rows > 0 {
                self.defer_observe(table_id, TableType::Shared, actor_user_id, log_index);
            }
            Ok(affected_rows)
        } else {
            Err(ApplierError::Execution(format!(
                "Provider type mismatch for shared table {}",
                table_id
            )))
        }
    }

    /// Delete rows from a shared table
    pub async fn delete_shared_data(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        pk_values: Option<&[String]>,
    ) -> Result<usize, ApplierError> {
        let slot_count = pk_values.map(|values| values.len()).unwrap_or(0);
        let (_log_index, versions) = self.local_versions(slot_count.max(1))?;
        self.delete_shared_data_with_versions(table_id, actor_user_id, pk_values, &versions)
            .await
    }

    pub async fn delete_shared_data_with_versions(
        &self,
        table_id: &TableId,
        actor_user_id: Option<&UserId>,
        pk_values: Option<&[String]>,
        versions: &[VersionId],
    ) -> Result<usize, ApplierError> {
        let pk_values = pk_values.ok_or_else(|| {
            ApplierError::Validation("Delete requires pk_values list".to_string())
        })?;

        if pk_values.is_empty() {
            return Ok(0);
        }
        if versions.len() != pk_values.len() {
            return Err(ApplierError::Validation(format!(
                "delete version count {} does not match primary key count {}",
                versions.len(),
                pk_values.len()
            )));
        }
        let log_index = Self::log_index_from_versions(versions)?;

        let provider_arc = self.load_provider(table_id, "Shared table provider").await?;

        if provider_arc.is_shared() {
            let provider = provider_arc.as_ref();
            let applied = provider
                .delete_shared_batch_deferred(pk_values, versions)
                .await
                .map_err(|e| ApplierError::Execution(format!("Failed to delete row: {}", e)))?;
            let deleted_count = applied.len();
            let mut cleanup = Vec::new();
            for mutation in applied {
                if let Some(notification) = mutation.notification {
                    self.emit_shared_autocommit_notification(actor_user_id, notification);
                }
                cleanup.push(FileCleanupIntent {
                    table_id: table_id.clone(),
                    table_type: TableType::Shared,
                    user_id: None,
                    file_refs: self.collect_file_refs_for_prior_row(
                        table_id,
                        &mutation.prior,
                        OperationKind::Delete,
                        None,
                    ),
                });
            }
            self.queue_replaced_files(cleanup).await;

            log::debug!("DmlExecutor: Deleted {} shared rows from {}", deleted_count, table_id);
            if deleted_count > 0 {
                self.defer_observe(table_id, TableType::Shared, actor_user_id, log_index);
            }
            Ok(deleted_count)
        } else {
            Err(ApplierError::Execution(format!(
                "Provider type mismatch for shared table {}",
                table_id
            )))
        }
    }

    async fn prevalidate_user_transaction_batch(
        &self,
        transaction_id: &TransactionId,
        mutations: &[StagedMutation],
    ) -> Result<(), ApplierError> {
        if let Some(first_mutation) = mutations.first() {
            if let Some(user_id) = first_mutation.user_id.as_ref() {
                let all_inserts_same_table_and_user = mutations.iter().all(|mutation| {
                    &mutation.transaction_id == transaction_id
                        && mutation.operation_kind == OperationKind::Insert
                        && mutation.table_id == first_mutation.table_id
                        && mutation.user_id.as_ref() == Some(user_id)
                });

                if all_inserts_same_table_and_user {
                    let provider_arc =
                        self.load_provider(&first_mutation.table_id, "Table provider").await?;
                    if !provider_arc.is_user() {
                        return Err(ApplierError::Execution(format!(
                            "Provider type mismatch for user table {}",
                            first_mutation.table_id
                        )));
                    }
                    let provider = provider_arc.as_ref();

                    let batch_rows: Vec<&Row> =
                        mutations.iter().map(|mutation| &mutation.payload).collect();

                    provider.validate_user_insert_rows(user_id, batch_rows).await.map_err(
                        |error| ApplierError::from_table(error, "Failed to insert batch row"),
                    )?;

                    return Ok(());
                }
            }
        }

        let mut seen_insert_keys = HashSet::with_capacity(mutations.len());
        let mut cached_provider: Option<(TableId, Arc<kalamdb_tables::KalamTableProvider>)> = None;

        for mutation in mutations {
            if mutation.operation_kind != OperationKind::Insert {
                continue;
            }

            if &mutation.transaction_id != transaction_id {
                return Err(ApplierError::Validation(format!(
                    "staged mutation transaction mismatch: expected '{}', got '{}'",
                    transaction_id, mutation.transaction_id
                )));
            }

            let user_id = mutation.user_id.clone().ok_or_else(|| {
                ApplierError::Validation(
                    "user transaction batch mutation missing user_id".to_string(),
                )
            })?;

            let provider_arc = if cached_provider
                .as_ref()
                .map(|(table_id, _)| table_id == &mutation.table_id)
                .unwrap_or(false)
            {
                Arc::clone(&cached_provider.as_ref().expect("cached provider").1)
            } else {
                let provider_arc = self.load_provider(&mutation.table_id, "Table provider").await?;
                cached_provider = Some((mutation.table_id.clone(), Arc::clone(&provider_arc)));
                provider_arc
            };
            if !provider_arc.is_user() {
                return Err(ApplierError::Execution(format!(
                    "Provider type mismatch for user table {}",
                    mutation.table_id
                )));
            }
            let provider = provider_arc.as_ref();

            let batch_key =
                format!("{}|{}|{}", mutation.table_id, user_id.as_str(), mutation.primary_key);
            if !seen_insert_keys.insert(batch_key) {
                return Err(ApplierError::Execution(format!(
                    "Failed to insert batch row: Already exists: Primary key violation: value \
                     '{}' appears multiple times in the transaction batch for column '{}'",
                    mutation.primary_key,
                    provider.primary_key_field_name()
                )));
            }
        }

        Ok(())
    }

    async fn prevalidate_shared_transaction_batch(
        &self,
        transaction_id: &TransactionId,
        mutations: &[StagedMutation],
    ) -> Result<(), ApplierError> {
        let mut seen_insert_keys = HashSet::with_capacity(mutations.len());
        let mut cached_provider: Option<(TableId, Arc<kalamdb_tables::KalamTableProvider>)> = None;

        for mutation in mutations {
            if mutation.operation_kind != OperationKind::Insert {
                continue;
            }

            if &mutation.transaction_id != transaction_id {
                return Err(ApplierError::Validation(format!(
                    "staged mutation transaction mismatch: expected '{}', got '{}'",
                    transaction_id, mutation.transaction_id
                )));
            }

            let provider_arc = if cached_provider
                .as_ref()
                .map(|(table_id, _)| table_id == &mutation.table_id)
                .unwrap_or(false)
            {
                Arc::clone(&cached_provider.as_ref().expect("cached provider").1)
            } else {
                let provider_arc =
                    self.load_provider(&mutation.table_id, "Shared table provider").await?;
                cached_provider = Some((mutation.table_id.clone(), Arc::clone(&provider_arc)));
                provider_arc
            };
            if !provider_arc.is_shared() {
                return Err(ApplierError::Execution(format!(
                    "Provider type mismatch for shared table {}",
                    mutation.table_id
                )));
            }
            let provider = provider_arc.as_ref();

            let batch_key = format!("{}|{}", mutation.table_id, mutation.primary_key);
            if !seen_insert_keys.insert(batch_key) {
                return Err(ApplierError::Execution(format!(
                    "Failed to insert batch row: Already exists: Primary key violation: value \
                     '{}' appears multiple times in the transaction batch for column '{}'",
                    mutation.primary_key,
                    provider.primary_key_field_name()
                )));
            }
        }

        Ok(())
    }

    pub async fn apply_user_transaction_batch_with_versions(
        &self,
        transaction_id: &TransactionId,
        mutations: &[StagedMutation],
        versions: &[VersionId],
    ) -> Result<TransactionApplyResult, ApplierError> {
        self.apply_versioned_commit(TableType::User, transaction_id, mutations, versions)
            .await
    }

    pub async fn apply_shared_transaction_batch_with_versions(
        &self,
        transaction_id: &TransactionId,
        mutations: &[StagedMutation],
        versions: &[VersionId],
    ) -> Result<TransactionApplyResult, ApplierError> {
        self.apply_versioned_commit(TableType::Shared, transaction_id, mutations, versions)
            .await
    }

    /// Validate a user or shared commit, build one operation list, then submit it.
    ///
    /// Shared `WITH CHECK` stays on `SharedTableAuthorization` when the statement is
    /// staged. This path does not add a second policy checker.
    async fn apply_versioned_commit(
        &self,
        table_type: TableType,
        transaction_id: &TransactionId,
        mutations: &[StagedMutation],
        versions: &[VersionId],
    ) -> Result<TransactionApplyResult, ApplierError> {
        let log_index = Self::log_index_from_versions(versions)?;
        if mutations.is_empty() {
            return Ok(TransactionApplyResult {
                rows_affected: 0,
                log_index,
                notifications_sent: 0,
                manifest_updates: 0,
                publisher_events: 0,
            });
        }
        if !matches!(table_type, TableType::User | TableType::Shared) {
            return Err(ApplierError::Validation(
                "versioned commit requires a user or shared table".to_string(),
            ));
        }
        let max_bytes = self.app_context.config().max_transaction_buffer_bytes;
        admit_versioned_commit(
            mutations,
            &self.admission_groups(mutations),
            max_bytes,
            versions.len() as u64,
        )
        .map_err(|error| ApplierError::Validation(error.to_string()))?;

        let encoded_bytes = mutations.iter().map(StagedMutation::approximate_size_bytes).sum();
        let _encoded_reservation = self
            .app_context
            .try_transaction_coordinator()
            .map(|coordinator| {
                Reservation::reserve(
                    &coordinator.memory_ledger(),
                    MemoryClass::EncodedBatch,
                    encoded_bytes,
                )
            })
            .transpose()
            .map_err(|error| ApplierError::Validation(error.to_string()))?;

        for mutation in mutations {
            if matches!(mutation.operation_kind, OperationKind::Insert | OperationKind::Update) {
                self.validate_file_columns_for_rows(
                    &mutation.table_id,
                    table_type,
                    if table_type == TableType::User {
                        mutation.user_id.as_ref()
                    } else {
                        None
                    },
                    std::slice::from_ref(&mutation.payload),
                )?;
            }
        }

        if table_type == TableType::User {
            self.prevalidate_user_transaction_batch(transaction_id, mutations).await?;
        } else {
            self.prevalidate_shared_transaction_batch(transaction_id, mutations).await?;
        }

        let first = &mutations[0];
        let mut prepared = PreparedCommitBatch {
            membership_fences: Default::default(),
            log_index,
            storage_operations: Vec::new(),
            rows_affected: 0,
            post_commit_effects: super::prepared_commit::PostCommitEffectPlan {
                notifications: CommitSideEffectPlan::new(transaction_id.clone()),
                file_cleanup_intents: Vec::new(),
            },
            finishes: Vec::new(),
            user_scopes: Vec::new(),
            user_scope_providers: Vec::new(),
            shared_scopes: Vec::new(),
            shared_scope_providers: Vec::new(),
            frontier_table_id: first.table_id.clone(),
            frontier_table_type: table_type,
            frontier_user_id: first.user_id.clone(),
        };

        let same_table_inserts = mutations.iter().all(|mutation| {
            &mutation.transaction_id == transaction_id
                && mutation.operation_kind == OperationKind::Insert
                && mutation.table_id == first.table_id
                && (table_type == TableType::Shared || mutation.user_id == first.user_id)
        });
        if same_table_inserts && (table_type == TableType::Shared || first.user_id.is_some()) {
            return self
                .prepare_same_table_inserts(table_type, mutations, versions, prepared)
                .await;
        }

        self.prepare_mixed_versioned_commit(
            table_type,
            transaction_id,
            mutations,
            versions,
            &mut prepared,
        )
        .await?;
        self.submit_prepared_commit(prepared).await
    }

    async fn prepare_same_table_inserts(
        &self,
        table_type: TableType,
        mutations: &[StagedMutation],
        versions: &[VersionId],
        mut prepared: PreparedCommitBatch,
    ) -> Result<TransactionApplyResult, ApplierError> {
        let first = &mutations[0];
        let provider_label = if table_type == TableType::User {
            "Table provider"
        } else {
            "Shared table provider"
        };
        let provider_arc = self.load_provider(&first.table_id, provider_label).await?;
        if let Some(fence) = provider_arc.shared_commit_fence() {
            prepared.membership_fences.insert(first.table_id.clone(), fence);
        }
        let rows: Vec<Row> = mutations.iter().map(|mutation| mutation.payload.clone()).collect();
        if table_type == TableType::User {
            let user_id = first.user_id.clone().ok_or_else(|| {
                ApplierError::Validation(
                    "user transaction batch mutation missing user_id".to_string(),
                )
            })?;
            if !provider_arc.is_user() {
                return Err(ApplierError::Execution(format!(
                    "Provider type mismatch for user table {}",
                    first.table_id
                )));
            }
            let planned = provider_arc
                .plan_user_insert_batch(&user_id, rows, versions)
                .await
                .map_err(|error| ApplierError::from_table(error, "Failed to insert batch rows"))?;
            if planned.applied.len() != mutations.len() {
                return Err(ApplierError::Execution(format!(
                    "User transaction batch insert length mismatch: expected {}, got {}",
                    mutations.len(),
                    planned.applied.len()
                )));
            }
            prepared.storage_operations = planned.operations;
            prepared.rows_affected = planned.applied.len();
            for (_row_key, notification) in planned.applied {
                prepared.post_commit_effects.notifications.record_manifest_update();
                if let Some(notification) = notification {
                    self.stage_commit_notification(
                        &mut prepared.post_commit_effects.notifications,
                        crate::transactions::FanoutOwnerScope::User(user_id.clone()),
                        notification,
                    );
                }
            }
            prepared.finishes.push(CommitFinish::UserInsert {
                provider: provider_arc,
                user_id,
                entries: planned.entries,
            });
        } else {
            if !provider_arc.is_shared() {
                return Err(ApplierError::Execution(format!(
                    "Provider type mismatch for shared table {}",
                    first.table_id
                )));
            }
            let planned = provider_arc
                .plan_shared_insert_batch(rows, versions)
                .await
                .map_err(|error| ApplierError::from_table(error, "Failed to insert batch rows"))?;
            if planned.applied.len() != mutations.len() {
                return Err(ApplierError::Execution(format!(
                    "Shared transaction batch insert length mismatch: expected {}, got {}",
                    mutations.len(),
                    planned.applied.len()
                )));
            }
            prepared.storage_operations = planned.operations;
            prepared.rows_affected = planned.applied.len();
            for (mutation, (_row_key, notification)) in mutations.iter().zip(planned.applied) {
                prepared.post_commit_effects.notifications.record_manifest_update();
                if let Some(notification) = notification {
                    self.stage_commit_notification(
                        &mut prepared.post_commit_effects.notifications,
                        crate::transactions::FanoutOwnerScope::Shared,
                        notification.with_actor(mutation.user_id.clone()),
                    );
                }
            }
            prepared.finishes.push(CommitFinish::SharedInsert {
                provider: provider_arc,
                entries: planned.entries,
            });
        }
        self.submit_prepared_commit(prepared).await
    }

    async fn prepare_mixed_versioned_commit(
        &self,
        table_type: TableType,
        transaction_id: &TransactionId,
        mutations: &[StagedMutation],
        versions: &[VersionId],
        prepared: &mut PreparedCommitBatch,
    ) -> Result<(), ApplierError> {
        let _targets = kalamdb_observability::dml_stage::stage_guard(
            kalamdb_observability::dml_stage::DmlStage::TargetResolution,
        );
        #[derive(Clone)]
        enum PlannedHot {
            User(UserTableRowId, UserTableRow),
            Shared(SharedTableRowId, SharedTableRow),
        }

        #[derive(Clone)]
        enum StorageBaseline {
            User(AuthoritativeBaseline<UserTableRowId, UserTableRow>),
            Shared(AuthoritativeBaseline<SharedTableRowId, SharedTableRow>),
        }

        /// Authoritative storage baseline, or the row this commit already wrote.
        #[derive(Clone)]
        enum CachedTarget {
            Storage(StorageBaseline),
            Written(PlannedHot),
        }

        fn live_fields(target: &CachedTarget) -> Option<&Row> {
            match target {
                CachedTarget::Written(PlannedHot::User(_, row)) if !row._deleted => {
                    Some(&row.fields)
                },
                CachedTarget::Written(PlannedHot::Shared(_, row)) if !row._deleted => {
                    Some(&row.fields)
                },
                CachedTarget::Storage(StorageBaseline::User(AuthoritativeBaseline::Hot {
                    row,
                    ..
                })) if !row._deleted => Some(&row.fields),
                CachedTarget::Storage(StorageBaseline::User(AuthoritativeBaseline::Cold {
                    row,
                })) => Some(&row.fields),
                CachedTarget::Storage(StorageBaseline::Shared(AuthoritativeBaseline::Hot {
                    row,
                    ..
                })) if !row._deleted => Some(&row.fields),
                CachedTarget::Storage(StorageBaseline::Shared(AuthoritativeBaseline::Cold {
                    row,
                })) => Some(&row.fields),
                _ => None,
            }
        }

        let provider_label = if table_type == TableType::User {
            "Table provider"
        } else {
            "Shared table provider"
        };
        let mut cached_provider: Option<(TableId, Arc<kalamdb_tables::KalamTableProvider>)> = None;
        let mut written: TargetResolutionCache<CachedTarget> = TargetResolutionCache::new();

        // One load per distinct key. A primary-key claim held until commit or
        // rollback keeps another writer off that key, so this baseline stays
        // the committed row until this batch submits. `check_expected_max_version`
        // is not called with `None`: this path has no row-version snapshot.
        // Read pins use `snapshot_matches_frontier`. A liveness recheck after
        // a claim wait is a conflict retry and is not one of these loads.
        // Range DELETE already calls `load_mutation_target` once per key;
        // this prefetch is that same load for both DELETE and UPDATE.
        let requests = mutations.iter().map(|mutation| {
            let scope_user = if table_type == TableType::User {
                mutation.user_id.as_ref()
            } else {
                None
            };
            BaselineRequest {
                key: ScopedTargetKey::new(
                    mutation.table_id.clone(),
                    TableScope::for_mutation(table_type, scope_user),
                    PkBucketKey::Text(mutation.primary_key.clone()),
                ),
                primary_key: mutation.primary_key.clone(),
                insert_only: mutation.operation_kind == OperationKind::Insert,
            }
        });
        let batches = batch_baseline_requests(requests, BASELINE_BATCH_LIMIT);
        let mut providers: HashMap<TableId, Arc<KalamTableProvider>> = HashMap::new();
        for batch in batches {
            let Some(table_id) = batch.first().map(|request| request.key.table_id.clone()) else {
                continue;
            };
            let provider_arc = if let Some(provider) = providers.get(&table_id) {
                Arc::clone(provider)
            } else {
                let provider_arc = self.load_provider(&table_id, provider_label).await?;
                providers.insert(table_id, Arc::clone(&provider_arc));
                provider_arc
            };
            let skip_generated_inserts = provider_arc.is_auto_increment_pk();
            let pending: Vec<_> = batch
                .into_iter()
                .filter(|request| {
                    !(skip_generated_inserts && request.insert_only)
                        && written.get(&request.key).is_none()
                })
                .collect();
            if pending.is_empty() {
                continue;
            }
            let primary_keys: Vec<String> =
                pending.iter().map(|request| request.primary_key.clone()).collect();
            let baselines = if table_type == TableType::User {
                let TableScope::User(user_id) = &pending[0].key.scope else {
                    return Err(ApplierError::Validation(
                        "user transaction batch mutation missing user_id".to_string(),
                    ));
                };
                provider_arc
                    .load_user_baselines(user_id, &primary_keys)
                    .await
                    .map_err(|error| {
                        ApplierError::Execution(format!("Failed to resolve row baseline: {error}"))
                    })?
                    .into_iter()
                    .map(StorageBaseline::User)
                    .collect::<Vec<_>>()
            } else {
                provider_arc
                    .load_shared_baselines(&primary_keys)
                    .await
                    .map_err(|error| {
                        ApplierError::Execution(format!("Failed to resolve row baseline: {error}"))
                    })?
                    .into_iter()
                    .map(StorageBaseline::Shared)
                    .collect::<Vec<_>>()
            };
            for (request, stored) in pending.into_iter().zip(baselines) {
                written.insert(request.key, CachedTarget::Storage(stored));
            }
        }

        for (mutation, version) in mutations.iter().zip(versions.iter().copied()) {
            if &mutation.transaction_id != transaction_id {
                return Err(ApplierError::Validation(format!(
                    "staged mutation transaction mismatch: expected '{}', got '{}'",
                    transaction_id, mutation.transaction_id
                )));
            }

            let provider_arc = if cached_provider
                .as_ref()
                .map(|(table_id, _)| table_id == &mutation.table_id)
                .unwrap_or(false)
            {
                Arc::clone(&cached_provider.as_ref().expect("cached provider").1)
            } else {
                let provider_arc = self.load_provider(&mutation.table_id, provider_label).await?;
                if !prepared.membership_fences.contains_key(&mutation.table_id) {
                    if let Some(fence) = provider_arc.shared_commit_fence() {
                        prepared.membership_fences.insert(mutation.table_id.clone(), fence);
                    }
                }
                cached_provider = Some((mutation.table_id.clone(), Arc::clone(&provider_arc)));
                provider_arc
            };

            let scope_user = if table_type == TableType::User {
                Some(mutation.user_id.clone().ok_or_else(|| {
                    ApplierError::Validation(
                        "user transaction batch mutation missing user_id".to_string(),
                    )
                })?)
            } else {
                None
            };
            if table_type == TableType::User && !provider_arc.is_user() {
                return Err(ApplierError::Execution(format!(
                    "Provider type mismatch for user table {}",
                    mutation.table_id
                )));
            }
            if table_type == TableType::Shared && !provider_arc.is_shared() {
                return Err(ApplierError::Execution(format!(
                    "Provider type mismatch for shared table {}",
                    mutation.table_id
                )));
            }

            let written_key = ScopedTargetKey::new(
                mutation.table_id.clone(),
                TableScope::for_mutation(table_type, scope_user.as_ref()),
                PkBucketKey::Text(mutation.primary_key.clone()),
            );
            let known = written.get(&written_key).cloned();
            let file_refs_to_delete =
                if matches!(mutation.operation_kind, OperationKind::Update | OperationKind::Delete)
                    && self.table_has_file_columns(&mutation.table_id)
                {
                    known.as_ref().and_then(live_fields).map_or_else(Vec::new, |fields| {
                        self.collect_file_refs_for_prior_row(
                            &mutation.table_id,
                            fields,
                            mutation.operation_kind,
                            Some(&mutation.payload),
                        )
                    })
                } else {
                    Vec::new()
                };

            let applied_notification = if table_type == TableType::User {
                let user_id = scope_user.clone().expect("user scope");
                let pk_name = provider_arc.primary_key_field_name();
                match mutation.operation_kind {
                    OperationKind::Insert => {
                        let predecessor = match known {
                            Some(CachedTarget::Written(PlannedHot::User(key, row))) => {
                                if !row._deleted {
                                    return Err(ApplierError::Execution(format!(
                                        "Failed to insert batch row: Already exists: Primary key \
                                         violation: value '{}' appears multiple times in the \
                                         transaction batch for column '{pk_name}'",
                                        mutation.primary_key
                                    )));
                                }
                                Some((key, row))
                            },
                            Some(CachedTarget::Storage(StorageBaseline::User(
                                AuthoritativeBaseline::Hot { key, row },
                            ))) => {
                                if !row._deleted {
                                    return Err(ApplierError::Execution(format!(
                                        "Failed to insert batch row: Primary key violation: value \
                                         '{}' already exists in column '{pk_name}' (hot storage)",
                                        mutation.primary_key
                                    )));
                                }
                                Some((key, row))
                            },
                            Some(CachedTarget::Storage(StorageBaseline::User(
                                AuthoritativeBaseline::Cold { .. },
                            ))) => {
                                return Err(ApplierError::Execution(format!(
                                    "Failed to insert batch row: Primary key violation: value \
                                     '{}' already exists in column '{pk_name}' (cold storage)",
                                    mutation.primary_key
                                )));
                            },
                            Some(CachedTarget::Storage(StorageBaseline::User(
                                AuthoritativeBaseline::Missing,
                            )))
                            | None => None,
                            Some(_) => {
                                return Err(ApplierError::Execution(format!(
                                    "Provider type mismatch for user table {}",
                                    mutation.table_id
                                )));
                            },
                        };
                        let (row_key, notification, fields) = provider_arc
                            .plan_user_insert(
                                &user_id,
                                mutation.payload.clone(),
                                version,
                                predecessor,
                                &mut prepared.storage_operations,
                            )
                            .await
                            .map_err(|error| {
                                ApplierError::from_table(error, "Failed to insert batch row")
                            })?;
                        let op = vector_upsert(provider_arc.as_ref(), version, &fields);
                        written.insert(
                            written_key,
                            CachedTarget::Written(PlannedHot::User(
                                row_key,
                                UserTableRow {
                                    user_id: user_id.clone(),
                                    _version: version,
                                    _deleted: false,
                                    fields,
                                },
                            )),
                        );
                        prepared.push_user_scope(Arc::clone(&provider_arc), user_id, op);
                        Some(notification)
                    },
                    OperationKind::Update => {
                        let baseline = match known {
                            Some(CachedTarget::Written(PlannedHot::User(key, row))) => {
                                Some(AuthoritativeBaseline::Hot { key, row })
                            },
                            Some(CachedTarget::Storage(StorageBaseline::User(baseline))) => {
                                Some(baseline)
                            },
                            None => None,
                            Some(_) => {
                                return Err(ApplierError::Execution(format!(
                                    "Provider type mismatch for user table {}",
                                    mutation.table_id
                                )));
                            },
                        };
                        let updated = provider_arc
                            .plan_user_update(
                                &user_id,
                                mutation.primary_key.as_str(),
                                mutation.payload.clone(),
                                version,
                                baseline,
                                &mut prepared.storage_operations,
                            )
                            .await
                            .map_err(|error| {
                                ApplierError::Execution(format!("Failed to update row: {error}"))
                            })?;
                        let Some((row_key, row, notification)) = updated else {
                            continue;
                        };
                        let op = vector_upsert(provider_arc.as_ref(), version, &row.fields);
                        written.insert(
                            written_key,
                            CachedTarget::Written(PlannedHot::User(row_key, row)),
                        );
                        prepared.push_user_scope(Arc::clone(&provider_arc), user_id, op);
                        Some(notification)
                    },
                    OperationKind::Delete => {
                        let baseline = match known {
                            Some(CachedTarget::Written(PlannedHot::User(key, row))) => {
                                Some(AuthoritativeBaseline::Hot { key, row })
                            },
                            Some(CachedTarget::Storage(StorageBaseline::User(baseline))) => {
                                Some(baseline)
                            },
                            None => None,
                            Some(_) => {
                                return Err(ApplierError::Execution(format!(
                                    "Provider type mismatch for user table {}",
                                    mutation.table_id
                                )));
                            },
                        };
                        let deleted = provider_arc
                            .plan_user_delete(
                                &user_id,
                                mutation.primary_key.as_str(),
                                version,
                                baseline,
                                &mut prepared.storage_operations,
                            )
                            .await
                            .map_err(|error| {
                                ApplierError::Execution(format!("Failed to delete row: {error}"))
                            })?;
                        let Some((row_key, row, notification)) = deleted else {
                            continue;
                        };
                        let op =
                            vector_delete(provider_arc.as_ref(), version, &mutation.primary_key);
                        written.insert(
                            written_key,
                            CachedTarget::Written(PlannedHot::User(row_key, row)),
                        );
                        prepared.push_user_scope(Arc::clone(&provider_arc), user_id, op);
                        Some(notification)
                    },
                }
            } else {
                let pk_name = provider_arc.primary_key_field_name();
                match mutation.operation_kind {
                    OperationKind::Insert => {
                        let predecessor = match known {
                            Some(CachedTarget::Written(PlannedHot::Shared(key, row))) => {
                                if !row._deleted {
                                    return Err(ApplierError::Execution(format!(
                                        "Failed to insert batch row: Already exists: Primary key \
                                         violation: value '{}' appears multiple times in the \
                                         transaction batch for column '{pk_name}'",
                                        mutation.primary_key
                                    )));
                                }
                                Some((key, row))
                            },
                            Some(CachedTarget::Storage(StorageBaseline::Shared(
                                AuthoritativeBaseline::Hot { key, row },
                            ))) => {
                                if !row._deleted {
                                    return Err(ApplierError::Execution(format!(
                                        "Failed to insert batch row: Primary key violation: value \
                                         '{}' already exists in column '{pk_name}' (hot storage)",
                                        mutation.primary_key
                                    )));
                                }
                                Some((key, row))
                            },
                            Some(CachedTarget::Storage(StorageBaseline::Shared(
                                AuthoritativeBaseline::Cold { .. },
                            ))) => {
                                return Err(ApplierError::Execution(format!(
                                    "Failed to insert batch row: Primary key violation: value \
                                     '{}' already exists in column '{pk_name}' (cold storage)",
                                    mutation.primary_key
                                )));
                            },
                            Some(CachedTarget::Storage(StorageBaseline::Shared(
                                AuthoritativeBaseline::Missing,
                            )))
                            | None => None,
                            Some(_) => {
                                return Err(ApplierError::Execution(format!(
                                    "Provider type mismatch for shared table {}",
                                    mutation.table_id
                                )));
                            },
                        };
                        let (row_key, notification, fields) = provider_arc
                            .plan_shared_insert(
                                mutation.payload.clone(),
                                version,
                                predecessor,
                                &mut prepared.storage_operations,
                            )
                            .await
                            .map_err(|error| {
                                ApplierError::from_table(error, "Failed to insert batch row")
                            })?;
                        let op = vector_upsert(provider_arc.as_ref(), version, &fields);
                        written.insert(
                            written_key,
                            CachedTarget::Written(PlannedHot::Shared(
                                row_key,
                                SharedTableRow {
                                    _version: version,
                                    _deleted: false,
                                    fields,
                                },
                            )),
                        );
                        prepared.push_shared_scope(Arc::clone(&provider_arc), op);
                        Some(
                            notification.map(|notification| {
                                notification.with_actor(mutation.user_id.clone())
                            }),
                        )
                    },
                    OperationKind::Update => {
                        let baseline = match known {
                            Some(CachedTarget::Written(PlannedHot::Shared(key, row))) => {
                                Some(AuthoritativeBaseline::Hot { key, row })
                            },
                            Some(CachedTarget::Storage(StorageBaseline::Shared(baseline))) => {
                                Some(baseline)
                            },
                            None => None,
                            Some(_) => {
                                return Err(ApplierError::Execution(format!(
                                    "Provider type mismatch for shared table {}",
                                    mutation.table_id
                                )));
                            },
                        };
                        let updated = provider_arc
                            .plan_shared_update(
                                mutation.primary_key.as_str(),
                                mutation.payload.clone(),
                                version,
                                baseline,
                                &mut prepared.storage_operations,
                            )
                            .await
                            .map_err(|error| {
                                ApplierError::Execution(format!("Failed to update row: {error}"))
                            })?;
                        let Some((row_key, row, notification)) = updated else {
                            continue;
                        };
                        let op = vector_upsert(provider_arc.as_ref(), version, &row.fields);
                        written.insert(
                            written_key,
                            CachedTarget::Written(PlannedHot::Shared(row_key, row)),
                        );
                        prepared.push_shared_scope(Arc::clone(&provider_arc), op);
                        Some(
                            notification.map(|notification| {
                                notification.with_actor(mutation.user_id.clone())
                            }),
                        )
                    },
                    OperationKind::Delete => {
                        let baseline = match known {
                            Some(CachedTarget::Written(PlannedHot::Shared(key, row))) => {
                                Some(AuthoritativeBaseline::Hot { key, row })
                            },
                            Some(CachedTarget::Storage(StorageBaseline::Shared(baseline))) => {
                                Some(baseline)
                            },
                            None => None,
                            Some(_) => {
                                return Err(ApplierError::Execution(format!(
                                    "Provider type mismatch for shared table {}",
                                    mutation.table_id
                                )));
                            },
                        };
                        let deleted = provider_arc
                            .plan_shared_delete(
                                mutation.primary_key.as_str(),
                                version,
                                baseline,
                                &mut prepared.storage_operations,
                            )
                            .await
                            .map_err(|error| {
                                ApplierError::Execution(format!("Failed to delete row: {error}"))
                            })?;
                        let Some((row_key, row, notification)) = deleted else {
                            continue;
                        };
                        let op =
                            vector_delete(provider_arc.as_ref(), version, &mutation.primary_key);
                        written.insert(
                            written_key,
                            CachedTarget::Written(PlannedHot::Shared(row_key, row)),
                        );
                        prepared.push_shared_scope(Arc::clone(&provider_arc), op);
                        Some(
                            notification.map(|notification| {
                                notification.with_actor(mutation.user_id.clone())
                            }),
                        )
                    },
                }
            };

            if !file_refs_to_delete.is_empty() {
                prepared.post_commit_effects.file_cleanup_intents.push(FileCleanupIntent {
                    table_id: mutation.table_id.clone(),
                    table_type,
                    user_id: if table_type == TableType::User {
                        scope_user.clone()
                    } else {
                        None
                    },
                    file_refs: file_refs_to_delete,
                });
            }
            prepared.rows_affected += 1;
            prepared.post_commit_effects.notifications.record_manifest_update();
            if let Some(notification) = applied_notification.flatten() {
                let scope = if table_type == TableType::User {
                    crate::transactions::FanoutOwnerScope::User(
                        scope_user.clone().expect("user scope"),
                    )
                } else {
                    crate::transactions::FanoutOwnerScope::Shared
                };
                self.stage_commit_notification(
                    &mut prepared.post_commit_effects.notifications,
                    scope,
                    notification,
                );
            }
        }
        Ok(())
    }

    async fn queue_replaced_files(&self, intents: Vec<FileCleanupIntent>) {
        super::file_cleanup_queue::queue_file_cleanup(Arc::clone(&self.app_context), intents).await;
    }

    async fn submit_prepared_commit(
        &self,
        mut prepared: PreparedCommitBatch,
    ) -> Result<TransactionApplyResult, ApplierError> {
        let mut operations = std::mem::take(&mut prepared.storage_operations);
        let cleanup_queued = match super::file_cleanup_queue::cleanup_puts(
            self.app_context.storage_backend().as_ref(),
            &prepared.post_commit_effects.file_cleanup_intents,
        ) {
            Ok(puts) => {
                operations.extend(puts);
                true
            },
            Err(error) => {
                log::warn!("file cleanup intent was not recorded: {error}");
                false
            },
        };
        if !operations.is_empty() {
            self.app_context.storage_backend().batch(operations).map_err(|error| {
                ApplierError::Execution(format!("commit batch failed: {error}"))
            })?;
        }

        prepared.membership_fences.clear();
        let _post_commit = kalamdb_observability::dml_stage::stage_guard(
            kalamdb_observability::dml_stage::DmlStage::PostCommit,
        );
        for finish in std::mem::take(&mut prepared.finishes) {
            finish.run().await;
        }
        prepared.run_scope_finishes().await;
        if cleanup_queued && !prepared.post_commit_effects.file_cleanup_intents.is_empty() {
            let app = Arc::clone(&self.app_context);
            let immediate = Arc::clone(&app);
            let stored = kalamdb_store::defer_after_persist_async(async move {
                super::file_cleanup_queue::drain_file_cleanup(app).await;
            });
            if !stored {
                super::file_cleanup_queue::drain_file_cleanup(immediate).await;
            }
        } else {
            for intent in &prepared.post_commit_effects.file_cleanup_intents {
                delete_file_refs_best_effort(
                    self.app_context.as_ref(),
                    &intent.table_id,
                    intent.table_type,
                    intent.user_id.as_ref(),
                    &intent.file_refs,
                )
                .await;
            }
        }

        let notifications_sent = self.defer_observe_and_dispatch(
            &prepared.frontier_table_id,
            prepared.frontier_table_type,
            prepared.frontier_user_id.as_ref(),
            prepared.log_index,
            prepared.post_commit_effects.notifications.clone(),
        );
        Ok(TransactionApplyResult {
            rows_affected: prepared.rows_affected,
            log_index: prepared.log_index,
            notifications_sent,
            manifest_updates: prepared.post_commit_effects.notifications.manifest_updates,
            publisher_events: prepared.post_commit_effects.notifications.publisher_events,
        })
    }

    // =========================================================================
    // Helper Methods
    // =========================================================================

    #[inline]
    fn topic_op_for_change(change_type: &ChangeType) -> TopicOp {
        match change_type {
            ChangeType::Insert => TopicOp::Insert,
            ChangeType::Update => TopicOp::Update,
            ChangeType::Delete => TopicOp::Delete,
        }
    }

    /// Update with fallback for StreamTableEngine
    async fn update_stream_provider(
        &self,
        provider: &StreamTableEngine,
        user_id: &UserId,
        pk_value: &str,
        updates: Row,
        version: VersionId,
    ) -> Result<usize, ApplierError> {
        match provider.update_by_id_field(user_id, pk_value, updates.clone(), version).await {
            Ok(result) => Ok(usize::from(result.is_some())),
            Err(kalamdb_tables::TableError::NotFound(_)) => {
                if let Some(key) =
                    provider.find_row_key_by_id_field(user_id, pk_value).await.map_err(|e| {
                        ApplierError::Execution(format!("Failed to find row key: {}", e))
                    })?
                {
                    let updated =
                        provider.update(user_id, &key, updates, version).await.map_err(|e| {
                            ApplierError::Execution(format!("Failed to update row: {}", e))
                        })?;
                    Ok(usize::from(updated.is_some()))
                } else {
                    Ok(0)
                }
            },
            Err(e) => Err(ApplierError::Execution(format!("Failed to update row: {}", e))),
        }
    }
}

pub(crate) fn validate_and_commit_file_columns_for_rows(
    app_context: &Arc<AppContext>,
    cached_table: &crate::schema_registry::CachedTableData,
    table_id: &TableId,
    table_type: TableType,
    user_id: Option<&UserId>,
    rows: &[Row],
) -> Result<(), String> {
    let file_columns: Vec<&str> = cached_table
        .table
        .columns
        .iter()
        .filter(|col| col.data_type() == kalamdb_commons::models::datatypes::KalamDataType::File)
        .map(|col| col.column_name.as_str())
        .collect();
    if file_columns.is_empty() {
        return Ok(());
    }
    let storage_id = cached_table.storage_id.clone();
    let file_service = app_context.file_storage_service();
    for row in rows {
        for &col_name in &file_columns {
            let Some(scalar) = row.values.get(col_name) else {
                continue;
            };
            if scalar.is_null() {
                continue;
            }
            let raw_text = match scalar {
                datafusion::scalar::ScalarValue::Utf8(Some(text))
                | datafusion::scalar::ScalarValue::LargeUtf8(Some(text))
                | datafusion::scalar::ScalarValue::Utf8View(Some(text)) => text.as_str(),
                other => {
                    return Err(format!(
                        "column '{col_name}' is of type pg_catalog.file and cannot be constructed \
                         from {:?}; use file_put()",
                        other.data_type()
                    ));
                },
            };
            let file_ref = FileRef::try_from_json(raw_text).map_err(|error| {
                format!(
                    "invalid or forged pg_catalog.file reference in column '{col_name}': {error}"
                )
            })?;
            file_service
                .validate_and_commit_file_ref(&file_ref, &storage_id, table_type, table_id, user_id)
                .map_err(|error| {
                    format!(
                        "forged or invalid pg_catalog.file reference in column '{col_name}': \
                         {error}"
                    )
                })?;
        }
    }
    Ok(())
}
