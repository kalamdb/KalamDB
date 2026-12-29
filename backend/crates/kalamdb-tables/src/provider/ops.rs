//! Typed reads and writes on [`KalamTableProvider`].
//!
//! Callers outside this crate use these methods. The user and shared bodies
//! stay in the versioned engine, and stream writes stay on [`StreamTableEngine`].

use std::sync::Arc;

use datafusion::{arrow::datatypes::SchemaRef, logical_expr::Expr, scalar::ScalarValue};
use kalamdb_commons::{
    ids::{SharedTableRowId, UserTableRowId, VersionId},
    models::{rows::Row, ReadContext, UserId},
    websocket::ChangeNotification,
    PolicyCommand, Role,
};
use kalamdb_rls::{
    AuthorizationCacheMetrics, AuthorizationMutationGuard, BoundAuthorization,
    BoundLiveAuthorization,
};
use kalamdb_store::Operation;

/// Insert rows encoded into storage operations, with effects still unstaged.
pub struct PlannedInsertBatch<K, V> {
    pub operations: Vec<Operation>,
    pub applied: Vec<(K, Option<ChangeNotification>)>,
    pub entries: Vec<(K, V)>,
}

use super::{KalamTableProvider, ProviderKind, VersionedTableEngine};
use crate::{
    error::KalamDbError,
    shared_tables::{
        shared_table_authorization::TableAuthorization, SharedTableIndexedStore,
        SharedTableProvider, SharedTableRow,
    },
    user_tables::{UserTableIndexedStore, UserTableProvider, UserTableRow},
    utils::{
        base::{BaseTableProvider, TableProviderCore},
        row_utils::system_user_id,
    },
    versioned::{authoritative_baseline, AuthoritativeBaseline, DeferredMutation},
};

fn not_user() -> KalamDbError {
    KalamDbError::InvalidOperation("table provider is not a user table".into())
}

fn not_shared() -> KalamDbError {
    KalamDbError::InvalidOperation("table provider is not a shared table".into())
}

impl KalamTableProvider {
    /// Keep new RLS binds outside the gap between planning and committing shared writes.
    pub fn shared_commit_fence(&self) -> Option<kalamdb_rls::AuthorizationMutationGuard> {
        self.as_shared().map(|provider| provider.authorization.begin_commit())
    }

    pub fn user(core: Arc<TableProviderCore>, store: Arc<UserTableIndexedStore>) -> Self {
        Self::from_user(UserTableProvider::new(core, store))
    }

    pub fn shared(core: Arc<TableProviderCore>, store: Arc<SharedTableIndexedStore>) -> Self {
        Self::from_shared(SharedTableProvider::new(core, store))
    }

    pub fn is_user(&self) -> bool {
        self.as_user().is_some()
    }

    pub fn is_shared(&self) -> bool {
        self.as_shared().is_some()
    }

    pub fn is_stream(&self) -> bool {
        self.as_stream().is_some()
    }

    pub fn user_store(&self) -> Option<Arc<UserTableIndexedStore>> {
        self.as_user().map(UserTableProvider::store)
    }

    pub fn shared_store(&self) -> Option<Arc<SharedTableIndexedStore>> {
        self.as_shared().map(SharedTableProvider::store)
    }

    pub async fn sync_version_bound(
        &self,
        actor: &UserId,
        window: Option<(Option<VersionId>, usize)>,
    ) -> Result<Option<VersionId>, KalamDbError> {
        if let Some(user) = self.as_user() {
            user.sync_version_bound(actor, window).await
        } else {
            self.as_shared().ok_or_else(not_shared)?.sync_version_bound(actor, window).await
        }
    }

    pub fn is_auto_increment_pk(&self) -> bool {
        self.as_user().is_some_and(UserTableProvider::is_auto_increment_pk)
            || self.as_shared().is_some_and(SharedTableProvider::is_auto_increment_pk)
    }

    pub fn has_vector_columns(&self) -> bool {
        self.as_user().is_some_and(UserTableProvider::has_vector_columns)
            || self.as_shared().is_some_and(SharedTableProvider::has_vector_columns)
    }

    pub async fn load_user_baseline(
        &self,
        user_id: &UserId,
        pk_value: &str,
    ) -> Result<AuthoritativeBaseline<UserTableRowId, UserTableRow>, KalamDbError> {
        let target = self
            .as_user()
            .ok_or_else(not_user)?
            .load_mutation_target(Some(user_id), pk_value)
            .await?;
        Ok(authoritative_baseline(target))
    }

    pub async fn load_shared_baseline(
        &self,
        pk_value: &str,
    ) -> Result<AuthoritativeBaseline<SharedTableRowId, SharedTableRow>, KalamDbError> {
        let target = self
            .as_shared()
            .ok_or_else(not_shared)?
            .load_mutation_target(None, pk_value)
            .await?;
        Ok(authoritative_baseline(target))
    }

    pub async fn load_user_baselines(
        &self,
        user_id: &UserId,
        pk_values: &[String],
    ) -> Result<Vec<AuthoritativeBaseline<UserTableRowId, UserTableRow>>, KalamDbError> {
        let targets = self
            .as_user()
            .ok_or_else(not_user)?
            .load_mutation_targets(Some(user_id), pk_values)
            .await?;
        Ok(targets.into_iter().map(authoritative_baseline).collect())
    }

    pub async fn load_shared_baselines(
        &self,
        pk_values: &[String],
    ) -> Result<Vec<AuthoritativeBaseline<SharedTableRowId, SharedTableRow>>, KalamDbError> {
        let targets = self
            .as_shared()
            .ok_or_else(not_shared)?
            .load_mutation_targets(None, pk_values)
            .await?;
        Ok(targets.into_iter().map(authoritative_baseline).collect())
    }

    pub fn primary_key_field_name(&self) -> &str {
        if let Some(provider) = self.as_user() {
            return provider.primary_key_field_name();
        }
        if let Some(provider) = self.as_shared() {
            return provider.primary_key_field_name();
        }
        self.as_stream()
            .map(crate::stream_tables::StreamTableEngine::primary_key_name)
            .unwrap_or("")
    }

    pub async fn insert_user_batch_with_versions(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<UserTableRowId>, KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .insert_batch_with_versions(Some(user_id), rows, versions)
            .await
    }

    pub async fn insert_shared_batch_with_versions(
        &self,
        actor_user_id: Option<&UserId>,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<SharedTableRowId>, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .insert_batch_with_versions(actor_user_id, rows, versions)
            .await
    }

    pub async fn insert_user_encoded_fields_with_versions(
        &self,
        user_id: &UserId,
        payloads: &[Vec<u8>],
        versions: &[VersionId],
    ) -> Result<usize, KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .insert_encoded_fields_with_versions(Some(user_id), payloads, versions)
            .await
    }

    pub async fn insert_shared_encoded_fields_with_versions(
        &self,
        actor_user_id: Option<&UserId>,
        payloads: &[Vec<u8>],
        versions: &[VersionId],
    ) -> Result<usize, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .insert_encoded_fields_with_versions(actor_user_id, payloads, versions)
            .await
    }

    pub async fn update_user_batch_deferred(
        &self,
        user_id: &UserId,
        updates: &[(String, Row, VersionId)],
    ) -> Result<Vec<DeferredMutation<UserTableRowId>>, KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .update_batch_by_pk_values_deferred(Some(user_id), updates)
            .await
    }

    pub async fn delete_user_batch_deferred(
        &self,
        user_id: &UserId,
        pk_values: &[String],
        versions: &[VersionId],
    ) -> Result<Vec<DeferredMutation<UserTableRowId>>, KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .delete_batch_by_pk_values_deferred(Some(user_id), pk_values, versions)
            .await
    }

    pub async fn update_shared_batch_deferred(
        &self,
        updates: &[(String, Row, VersionId)],
    ) -> Result<Vec<DeferredMutation<SharedTableRowId>>, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .update_batch_by_pk_values_deferred(None, updates)
            .await
    }

    pub async fn delete_shared_batch_deferred(
        &self,
        pk_values: &[String],
        versions: &[VersionId],
    ) -> Result<Vec<DeferredMutation<SharedTableRowId>>, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .delete_batch_by_pk_values_deferred(None, pk_values, versions)
            .await
    }

    pub async fn validate_user_insert_rows<'a, I>(
        &self,
        user_id: &UserId,
        rows: I,
    ) -> Result<(), KalamDbError>
    where
        I: IntoIterator<Item = &'a Row>,
    {
        self.as_user()
            .ok_or_else(not_user)?
            .validate_insert_batch_rows(Some(user_id), rows)
            .await?;
        Ok(())
    }

    pub async fn insert_user_batch_deferred_prevalidated(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<(UserTableRowId, Option<ChangeNotification>)>, KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .insert_batch_deferred_prevalidated_with_versions(Some(user_id), rows, versions)
            .await
    }

    pub async fn insert_shared_batch_deferred_prevalidated(
        &self,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<Vec<(SharedTableRowId, Option<ChangeNotification>)>, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .insert_batch_deferred_prevalidated_with_versions(None, rows, versions)
            .await
    }

    pub async fn plan_user_insert_batch(
        &self,
        user_id: &UserId,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<PlannedInsertBatch<UserTableRowId, UserTableRow>, KalamDbError> {
        let (operations, applied, entries, ()) = self
            .as_user()
            .ok_or_else(not_user)?
            .plan_insert_batch_prevalidated(Some(user_id), rows, versions)
            .await?;
        Ok(PlannedInsertBatch {
            operations,
            applied,
            entries,
        })
    }

    pub async fn plan_shared_insert_batch(
        &self,
        rows: Vec<Row>,
        versions: &[VersionId],
    ) -> Result<
        (PlannedInsertBatch<SharedTableRowId, SharedTableRow>, AuthorizationMutationGuard),
        KalamDbError,
    > {
        let (operations, applied, entries, guard) = self
            .as_shared()
            .ok_or_else(not_shared)?
            .plan_insert_batch_prevalidated(None, rows, versions)
            .await?;
        Ok((
            PlannedInsertBatch {
                operations,
                applied,
                entries,
            },
            guard,
        ))
    }

    pub async fn finish_user_insert_batch(
        &self,
        user_id: &UserId,
        entries: &[(UserTableRowId, UserTableRow)],
    ) -> Result<(), KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .finish_planned_insert(Some(user_id), entries)
            .await;
        Ok(())
    }

    pub async fn finish_shared_insert_batch(
        &self,
        entries: &[(SharedTableRowId, SharedTableRow)],
    ) -> Result<(), KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .finish_planned_insert(None, entries)
            .await;
        Ok(())
    }

    pub async fn finish_user_scope(
        &self,
        user_id: &UserId,
        ops: &[crate::versioned::PlannedScopeFinish],
    ) -> Result<(), KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .finish_planned_scope(Some(user_id), ops)
            .await;
        Ok(())
    }

    pub async fn finish_shared_scope(
        &self,
        ops: &[crate::versioned::PlannedScopeFinish],
    ) -> Result<(), KalamDbError> {
        self.as_shared().ok_or_else(not_shared)?.finish_planned_scope(None, ops).await;
        Ok(())
    }

    pub async fn plan_user_insert(
        &self,
        user_id: &UserId,
        row_data: Row,
        version: VersionId,
        previous: Option<(UserTableRowId, UserTableRow)>,
        operations: &mut Vec<Operation>,
    ) -> Result<(UserTableRowId, Option<ChangeNotification>, Row), KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .plan_insert_deferred(Some(user_id), row_data, version, previous, operations)
            .await
            .map(|(key, notice, fields, ())| (key, notice, fields))
    }

    pub async fn plan_user_update(
        &self,
        user_id: &UserId,
        pk_value: &str,
        updates: Row,
        version: VersionId,
        known: Option<AuthoritativeBaseline<UserTableRowId, UserTableRow>>,
        operations: &mut Vec<Operation>,
    ) -> Result<Option<(UserTableRowId, UserTableRow, Option<ChangeNotification>)>, KalamDbError>
    {
        self.as_user()
            .ok_or_else(not_user)?
            .plan_update_by_pk_value_deferred_with_hot(
                Some(user_id),
                pk_value,
                updates,
                version,
                known,
                operations,
            )
            .await
            .map(|result| result.map(|(key, row, notice, ())| (key, row, notice)))
    }

    pub async fn plan_user_delete(
        &self,
        user_id: &UserId,
        pk_value: &str,
        version: VersionId,
        known: Option<AuthoritativeBaseline<UserTableRowId, UserTableRow>>,
        operations: &mut Vec<Operation>,
    ) -> Result<Option<(UserTableRowId, UserTableRow, Option<ChangeNotification>)>, KalamDbError>
    {
        self.as_user()
            .ok_or_else(not_user)?
            .plan_delete_by_pk_value_deferred_with_hot(
                Some(user_id),
                pk_value,
                version,
                known,
                operations,
            )
            .await
            .map(|result| result.map(|(key, row, notice, ())| (key, row, notice)))
    }

    pub async fn plan_shared_insert(
        &self,
        row_data: Row,
        version: VersionId,
        previous: Option<(SharedTableRowId, SharedTableRow)>,
        operations: &mut Vec<Operation>,
    ) -> Result<
        (SharedTableRowId, Option<ChangeNotification>, Row, AuthorizationMutationGuard),
        KalamDbError,
    > {
        self.as_shared()
            .ok_or_else(not_shared)?
            .plan_insert_deferred(None, row_data, version, previous, operations)
            .await
    }

    pub async fn plan_shared_update(
        &self,
        pk_value: &str,
        updates: Row,
        version: VersionId,
        known: Option<AuthoritativeBaseline<SharedTableRowId, SharedTableRow>>,
        operations: &mut Vec<Operation>,
    ) -> Result<
        Option<(
            SharedTableRowId,
            SharedTableRow,
            Option<ChangeNotification>,
            AuthorizationMutationGuard,
        )>,
        KalamDbError,
    > {
        self.as_shared()
            .ok_or_else(not_shared)?
            .plan_update_by_pk_value_deferred_with_hot(
                None, pk_value, updates, version, known, operations,
            )
            .await
    }

    pub async fn plan_shared_delete(
        &self,
        pk_value: &str,
        version: VersionId,
        known: Option<AuthoritativeBaseline<SharedTableRowId, SharedTableRow>>,
        operations: &mut Vec<Operation>,
    ) -> Result<
        Option<(
            SharedTableRowId,
            SharedTableRow,
            Option<ChangeNotification>,
            AuthorizationMutationGuard,
        )>,
        KalamDbError,
    > {
        self.as_shared()
            .ok_or_else(not_shared)?
            .plan_delete_by_pk_value_deferred_with_hot(None, pk_value, version, known, operations)
            .await
    }

    pub async fn delete_user_by_pk_value_deferred(
        &self,
        user_id: &UserId,
        pk_value: &str,
        version: VersionId,
    ) -> Result<Option<(UserTableRowId, Option<ChangeNotification>)>, KalamDbError> {
        self.as_user()
            .ok_or_else(not_user)?
            .delete_by_pk_value_deferred(Some(user_id), pk_value, version)
            .await
    }

    pub async fn find_user_by_pk(
        &self,
        user_id: &UserId,
        pk_value: &ScalarValue,
    ) -> Result<Option<(UserTableRowId, UserTableRow)>, KalamDbError> {
        self.as_user().ok_or_else(not_user)?.find_by_pk(Some(user_id), pk_value).await
    }

    pub async fn find_by_pk(
        &self,
        pk_value: &ScalarValue,
    ) -> Result<Option<(SharedTableRowId, SharedTableRow)>, KalamDbError> {
        self.as_shared().ok_or_else(not_shared)?.find_by_pk(None, pk_value).await
    }

    pub async fn shared_row_by_pk_value(
        &self,
        pk_value: &str,
    ) -> Result<Option<Row>, KalamDbError> {
        self.as_shared().ok_or_else(not_shared)?.row_by_pk_value(pk_value).await
    }

    fn policy_engine(&self) -> (&TableProviderCore, &TableAuthorization) {
        match &self.kind {
            ProviderKind::Versioned(VersionedTableEngine::User(table)) => {
                (&table.core, &table.authorization)
            },
            ProviderKind::Versioned(VersionedTableEngine::Shared(table)) => {
                (&table.core, &table.authorization)
            },
            ProviderKind::Stream(table) => (&table.core, &table.authorization),
        }
    }

    pub fn bind_policies(
        &self,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
    ) -> Result<kalamdb_rls::BoundTablePolicies, KalamDbError> {
        let (core, engine) = self.policy_engine();
        engine.bind_policies(core, user_id, role, command, check)
    }

    pub async fn bind_live_authorization(
        &self,
        user_id: &UserId,
        role: Role,
    ) -> Result<BoundLiveAuthorization, KalamDbError> {
        let (core, engine) = self.policy_engine();
        engine.bind_live_authorization(core, user_id, role).await
    }

    /// Bind once for a statement that needs to check multiple row images.
    pub async fn bind_authorization(
        &self,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
        snapshot: Option<VersionId>,
    ) -> Result<BoundAuthorization, KalamDbError> {
        let (core, engine) = self.policy_engine();
        let policies = engine.bind_policies(core, user_id, role, command, check)?;
        engine.bind_authorization(core, &policies, snapshot).await
    }

    /// Evaluate a whole mutation before any rows are staged or applied.
    pub async fn rows_authorized(
        &self,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
        rows: &[Row],
        snapshot: Option<VersionId>,
    ) -> Result<bool, KalamDbError> {
        let (core, engine) = self.policy_engine();
        let policies = engine.bind_policies(core, user_id, role, command, check)?;
        if policies.bypasses_rls() {
            return Ok(true);
        }
        if policies.is_default_deny() {
            return Ok(false);
        }
        let auth = engine.bind_authorization(core, &policies, snapshot).await?;
        Ok(auth.authorizes_all(rows))
    }

    pub async fn check_shared_rows_authorized(
        &self,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
        rows: &[Row],
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<(), KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .check_rows_authorized(user_id, role, command, check, rows, snapshot_commit_seq)
            .await
    }

    pub async fn bind_shared_live_authorization(
        &self,
        user_id: &UserId,
        role: Role,
    ) -> Result<BoundLiveAuthorization, KalamDbError> {
        self.as_shared().ok_or_else(not_shared)?;
        self.bind_live_authorization(user_id, role).await
    }

    pub async fn user_row_by_pk_value(
        &self,
        user_id: &UserId,
        pk_value: &str,
    ) -> Result<Option<Row>, KalamDbError> {
        let user = self.as_user().ok_or_else(not_user)?;
        let pk = crate::versioned::pk_column_scalar(
            &user.core.schema_ref(),
            user.core.primary_key_field_name(),
            pk_value,
        )?;
        Ok(self.find_user_by_pk(user_id, &pk).await?.map(|(_, row)| row.fields))
    }

    pub async fn select_authorizes_file_path(
        &self,
        user_id: &UserId,
        role: Role,
        subfolder: &str,
        stored_name: &str,
    ) -> Result<bool, KalamDbError> {
        if let Some(user) = self.as_user() {
            return user.select_authorizes_file_path(user_id, role, subfolder, stored_name).await;
        }
        self.as_shared()
            .ok_or_else(not_shared)?
            .select_authorizes_file_path(user_id, role, subfolder, stored_name)
            .await
    }

    pub fn authorization_cache_metrics(&self) -> AuthorizationCacheMetrics {
        self.as_shared()
            .expect("authorization cache metrics require a shared table")
            .authorization_cache_metrics()
    }

    pub async fn patch_latest_commit_seq_by_pk(
        &self,
        pk_value: &str,
        version: VersionId,
    ) -> Result<bool, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .patch_latest_commit_seq_by_pk(pk_value, version)
            .await
    }

    pub async fn scan_with_version_resolution_to_kvs_async(
        &self,
        user_id: &UserId,
        filter: Option<&Expr>,
        since_seq: Option<VersionId>,
        limit: Option<usize>,
        keep_deleted: bool,
        cold_columns: Option<&[String]>,
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<Vec<(SharedTableRowId, SharedTableRow)>, KalamDbError> {
        let shared = self.as_shared().ok_or_else(not_shared)?;
        BaseTableProvider::scan_with_version_resolution_to_kvs_async(
            shared,
            user_id,
            filter,
            since_seq,
            limit,
            keep_deleted,
            cold_columns,
            snapshot_commit_seq,
        )
        .await
    }

    pub async fn can_reclaim_shared_archive(
        &self,
        expected_rows: u64,
        expected_files: usize,
    ) -> Result<bool, KalamDbError> {
        self.as_shared()
            .ok_or_else(not_shared)?
            .can_reclaim_archive(expected_rows, expected_files)
            .await
    }

    pub async fn shared_has_live_row(&self) -> Result<bool, KalamDbError> {
        let rows = self
            .scan_with_version_resolution_to_kvs_async(
                system_user_id(),
                None,
                None,
                Some(1),
                false,
                None,
                None,
            )
            .await?;
        Ok(!rows.is_empty())
    }

    /// Direct non-transaction single-PK point lookup that skips DataFusion
    /// `SessionState`, `Expr` construction, `provider.scan`, and `DeferredBatchExec`.
    ///
    /// Returns `Ok(None)` whenever the caller should fall back to `provider.scan`.
    pub async fn try_direct_point_get(
        &self,
        user_id: &UserId,
        role: Role,
        read_context: ReadContext,
        missing_partition_user: bool,
        pk_value: &ScalarValue,
        projection: Option<&[usize]>,
    ) -> Result<Option<(SchemaRef, Vec<Row>)>, KalamDbError> {
        if let Some(provider) = self.as_user() {
            return provider
                .try_direct_point_get(
                    user_id,
                    role,
                    read_context,
                    missing_partition_user,
                    pk_value,
                    projection,
                )
                .await;
        }
        if let Some(provider) = self.as_shared() {
            return provider
                .try_direct_point_get(
                    user_id,
                    role,
                    read_context,
                    missing_partition_user,
                    pk_value,
                    projection,
                )
                .await;
        }
        Ok(None)
    }
}
