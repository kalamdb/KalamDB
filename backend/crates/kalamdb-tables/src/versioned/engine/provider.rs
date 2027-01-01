//! One versioned table provider. User and shared scopes supply the row types.

use std::{collections::HashMap, sync::Arc};

use datafusion::{error::DataFusionError, scalar::ScalarValue};
use kalamdb_commons::{
    conversions::{scalar_to_pk_string, scalar_value_to_bytes},
    ids::{SeqId, VersionId},
    models::{rows::Row, UserId},
    TableType,
};
use kalamdb_store::{EntityStore, IndexedEntityStore};
use kalamdb_vector::VectorHotOp;

use crate::{
    error::KalamDbError,
    manifest::manifest_helpers::ensure_manifest_ready,
    shared_tables::shared_table_authorization::TableAuthorization,
    utils::{
        base::{self, BaseTableProvider, TableProviderCore},
        row_utils::ScanRow,
    },
    versioned::pk_index::VersionedPkIndex,
};

use super::scope::{MutationGuard, SharedScope, TableScope, UserScope};

#[derive(Clone)]
pub(crate) struct VersionedTable<S: TableScope> {
    pub(crate) core: Arc<TableProviderCore>,
    pub(crate) store: Arc<IndexedEntityStore<S::RowId, S::Row>>,
    pub(super) pk_index: VersionedPkIndex,
    pub(super) vector_columns: Vec<(String, u32)>,
    vector_stores: HashMap<String, Arc<IndexedEntityStore<S::VectorOpId, VectorHotOp>>>,
    pub(crate) authorization: TableAuthorization,
}

pub(crate) type UserTableProvider = VersionedTable<UserScope>;
pub(crate) type SharedTableProvider = VersionedTable<SharedScope>;

const INSERT_PLAN_CHUNK: usize = 1024;

impl MutationGuard for VersionedTable<UserScope> {
    type Guard = ();

    fn begin_ordinal_guard(&self, _rows: &[Vec<ScalarValue>]) {}

    fn begin_update_guard<'a>(&self, _pairs: impl IntoIterator<Item = (&'a Row, &'a Row)>) {}
    fn begin_guard<'a>(&self, _rows: impl IntoIterator<Item = &'a Row>) {}
}

impl MutationGuard for VersionedTable<SharedScope> {
    type Guard = kalamdb_rls::AuthorizationMutationGuard;

    fn begin_ordinal_guard(&self, rows: &[Vec<ScalarValue>]) -> Self::Guard {
        let storage = self.core.storage_schema();
        self.authorization.begin_ordinal_mutation(rows, |column| {
            storage.fields.iter().position(|field| field.name == column)
        })
    }

    fn begin_update_guard<'a>(
        &self,
        pairs: impl IntoIterator<Item = (&'a Row, &'a Row)>,
    ) -> Self::Guard {
        self.authorization.begin_update(pairs)
    }

    fn begin_guard<'a>(&self, rows: impl IntoIterator<Item = &'a Row>) -> Self::Guard {
        self.authorization.begin_mutation(rows)
    }
}

impl<S: TableScope> VersionedTable<S>
where
    Self: MutationGuard,
{
    pub fn new(
        core: Arc<TableProviderCore>,
        store: Arc<IndexedEntityStore<S::RowId, S::Row>>,
    ) -> Self {
        let pk_index = S::new_pk_index(core.table_id(), core.primary_key_field_name());
        let vector_columns = base::embedding_columns(core.table_def());
        let vector_stores = crate::utils::vector_staging::build_vector_store_map(
            store.backend().clone(),
            core.table_id(),
            &vector_columns,
            S::new_vector_store,
        );
        if log::log_enabled!(log::Level::Debug) {
            let field_names: Vec<_> =
                core.schema().fields().iter().map(|field| field.name()).collect();
            log::debug!(
                "{}: Created for {} with schema fields: {:?}",
                S::PROVIDER_NAME,
                core.table_id(),
                field_names
            );
        }
        let membership = core.table_type() == TableType::Shared
            && core
                .services
                .table_policies
                .as_ref()
                .is_some_and(|policies| policies.is_membership_relation(core.table_id()));
        Self {
            core,
            store,
            pk_index,
            vector_columns,
            vector_stores,
            authorization: TableAuthorization::with_membership(membership),
        }
    }

    pub fn primary_key_field_name(&self) -> &str {
        self.core.primary_key_field_name()
    }

    pub fn store(&self) -> Arc<IndexedEntityStore<S::RowId, S::Row>> {
        Arc::clone(&self.store)
    }

    pub(crate) fn is_auto_increment_pk(&self) -> bool {
        self.core.is_auto_increment_pk()
    }

    pub(crate) fn has_vector_columns(&self) -> bool {
        !self.vector_columns.is_empty()
    }

    pub(super) fn notification_row(entity: &S::Row) -> Row {
        base::build_notification_row(
            S::row_fields(entity),
            S::row_version(entity),
            S::row_deleted(entity),
        )
    }

    pub(super) fn storage_user<'a>(
        &self,
        actor: Option<&'a UserId>,
    ) -> Result<Option<&'a UserId>, KalamDbError> {
        S::storage_user(actor)
    }

    pub(super) async fn stage_vector_upsert(
        &self,
        actor: Option<&UserId>,
        version: VersionId,
        row: &Row,
    ) -> Result<(), KalamDbError> {
        if self.vector_columns.is_empty() {
            return Ok(());
        }
        let seq = SeqId::from_i64(version.as_i64());
        let ops_by_column = crate::utils::vector_staging::build_vector_upsert_batch_ops(
            self.core.table_id(),
            self.primary_key_field_name(),
            &self.vector_columns,
            std::iter::once((seq, row)),
            |(_, row)| row,
            |(seq, _), pk| S::vector_op_id(actor, *seq, pk.to_string()),
        )?;
        crate::utils::vector_staging::stage_vector_ops_by_column(
            &self.vector_stores,
            ops_by_column,
            "stage vector upsert",
        )
        .await
    }

    pub(super) async fn stage_vector_upsert_batch(
        &self,
        actor: Option<&UserId>,
        entries: &[(S::RowId, S::Row)],
    ) -> Result<(), KalamDbError> {
        if self.vector_columns.is_empty() || entries.is_empty() {
            return Ok(());
        }
        let ops_by_column = crate::utils::vector_staging::build_vector_upsert_batch_ops(
            self.core.table_id(),
            self.primary_key_field_name(),
            &self.vector_columns,
            entries.iter(),
            |(_, entity)| S::row_fields(entity),
            |(row_key, _), pk| {
                S::vector_op_id(
                    actor,
                    SeqId::from_i64(S::row_id_version(row_key).as_i64()),
                    pk.to_string(),
                )
            },
        )?;
        crate::utils::vector_staging::stage_vector_ops_by_column(
            &self.vector_stores,
            ops_by_column,
            "batch stage vector upsert",
        )
        .await
    }

    pub(super) async fn stage_vector_delete(
        &self,
        actor: Option<&UserId>,
        version: VersionId,
        pk: &str,
    ) -> Result<(), KalamDbError> {
        if self.vector_columns.is_empty() {
            return Ok(());
        }
        let seq = SeqId::from_i64(version.as_i64());
        let ops_by_column = crate::utils::vector_staging::build_vector_delete_ops(
            self.core.table_id(),
            &self.vector_columns,
            pk,
            |primary_key| S::vector_op_id(actor, seq, primary_key.to_string()),
        );
        crate::utils::vector_staging::stage_vector_ops_by_column(
            &self.vector_stores,
            ops_by_column,
            "stage vector delete",
        )
        .await
    }

    pub(crate) async fn finish_planned_insert(
        &self,
        actor: Option<&UserId>,
        entries: &[(S::RowId, S::Row)],
    ) {
        if entries.is_empty() {
            return;
        }
        let Ok(scope) = self.storage_user(actor) else {
            return;
        };
        if let Err(error) = self.stage_vector_upsert_batch(scope, entries).await {
            crate::versioned::warn_vector_upsert_batch(self.core.table_id(), scope, &error);
        }
        crate::versioned::mark_table_pending_write(&self.core, scope);
    }

    pub(crate) async fn finish_planned_scope(
        &self,
        actor: Option<&UserId>,
        ops: &[crate::versioned::PlannedScopeFinish],
    ) {
        let Ok(scope) = self.storage_user(actor) else {
            return;
        };
        if !self.vector_columns.is_empty() {
            for op in ops {
                match op {
                    crate::versioned::PlannedScopeFinish::Upsert { version, row } => {
                        if let Err(error) = self.stage_vector_upsert(scope, *version, row).await {
                            crate::versioned::warn_vector_upsert(
                                self.core.table_id(),
                                scope,
                                *version,
                                &error,
                            );
                        }
                    },
                    crate::versioned::PlannedScopeFinish::Delete { version, pk } => {
                        if let Err(error) = self.stage_vector_delete(scope, *version, pk).await {
                            crate::versioned::warn_vector_delete(
                                self.core.table_id(),
                                scope,
                                *version,
                                pk,
                                &error,
                            );
                        }
                    },
                }
            }
        }
        crate::versioned::mark_table_pending_write(&self.core, scope);
    }

    pub(super) async fn latest_hot_pk_entry(
        &self,
        actor: Option<&UserId>,
        pk_value: &ScalarValue,
    ) -> Result<Option<(S::RowId, S::Row)>, KalamDbError> {
        self.latest_hot_pk_entry_maybe_selected(actor, pk_value, None).await
    }

    pub(super) async fn latest_hot_pk_entry_maybe_selected(
        &self,
        actor: Option<&UserId>,
        pk_value: &ScalarValue,
        storage_ordinals: Option<&[usize]>,
    ) -> Result<Option<(S::RowId, S::Row)>, KalamDbError> {
        let scope = self.storage_user(actor)?;
        let prefix = S::pk_prefix(&self.pk_index, scope, pk_value);
        crate::versioned::latest_hot_by_prefix(&self.store, prefix, storage_ordinals).await
    }

    pub(super) async fn hot_pk_lookup(
        &self,
        actor: Option<&UserId>,
        pk_value: &ScalarValue,
    ) -> Result<crate::versioned::HotPkLookup<S::RowId, S::Row>, KalamDbError> {
        Ok(crate::versioned::classify_hot_pk(
            self.latest_hot_pk_entry(actor, pk_value).await?,
            S::row_deleted,
        ))
    }

    pub(crate) async fn load_mutation_target(
        &self,
        actor: Option<&UserId>,
        pk_value: &str,
    ) -> Result<crate::versioned::MutationTarget<S::RowId, S::Row>, KalamDbError>
    where
        Self: super::scan::ScopeScan<RowId = S::RowId, Row = S::Row, Context = S::ScanContext>
            + BaseTableProvider<S::RowId, S::Row>,
    {
        let pk_scalar = crate::versioned::pk_text_to_scalar(
            &self.core.schema_ref(),
            self.primary_key_field_name(),
            pk_value,
        )?;
        let lookup = self.hot_pk_lookup(actor, &pk_scalar).await?;
        // A hot tombstone already answers the lookup, even if an older
        // version of the same key is still present in Parquet.
        let cold = if matches!(lookup, crate::versioned::HotPkLookup::Missing) {
            base::find_row_by_pk(self, self.storage_user(actor)?, pk_value)
                .await?
                .map(|(_, row)| row)
        } else {
            None
        };
        kalamdb_observability::dml_stage::record_baseline_decode();
        Ok(crate::versioned::mutation_target_from_hot(lookup, cold))
    }

    /// Hot prefix seeks for `pk_values`, then one multi-get, then one cold scan
    /// for the keys hot storage missed.
    pub(crate) async fn load_mutation_targets(
        &self,
        actor: Option<&UserId>,
        pk_values: &[impl AsRef<str> + Sync],
    ) -> Result<Vec<crate::versioned::MutationTarget<S::RowId, S::Row>>, KalamDbError>
    where
        Self: super::scan::ScopeScan<RowId = S::RowId, Row = S::Row, Context = S::ScanContext>
            + BaseTableProvider<S::RowId, S::Row>,
    {
        if pk_values.is_empty() {
            return Ok(Vec::new());
        }
        if let [pk] = pk_values {
            return Ok(vec![self.load_mutation_target(actor, pk.as_ref()).await?]);
        }
        let scope = self.storage_user(actor)?;
        let pk_name = self.primary_key_field_name();
        let schema = self.core.schema_ref();
        let mut prefixes = Vec::with_capacity(pk_values.len());
        for pk_value in pk_values {
            let pk_scalar =
                crate::versioned::pk_text_to_scalar(&schema, pk_name, pk_value.as_ref())?;
            prefixes.push(S::pk_prefix(&self.pk_index, scope, &pk_scalar));
        }
        let store = Arc::clone(&self.store);
        let hot = tokio::task::spawn_blocking(move || {
            store.get_latest_many_by_index_prefixes(0, &prefixes)
        })
        .await
        .map_err(|error| KalamDbError::InvalidOperation(format!("PK index scan failed: {error}")))?
        .map_err(|error| {
            KalamDbError::InvalidOperation(format!("PK index scan failed: {error}"))
        })?;
        let missing: Vec<&str> = pk_values
            .iter()
            .zip(&hot)
            .filter_map(|(pk, entry)| entry.is_none().then_some(pk.as_ref()))
            .collect();
        let mut cold = if missing.is_empty() {
            HashMap::new()
        } else {
            base::find_rows_by_pks(self, scope, &missing).await?
        };
        let mut targets = Vec::with_capacity(hot.len());
        for (entry, pk_value) in hot.into_iter().zip(pk_values) {
            let cold_row = if entry.is_none() {
                cold.remove(pk_value.as_ref()).map(|(_, row)| row)
            } else {
                None
            };
            let lookup = crate::versioned::classify_hot_pk(entry, S::row_deleted);
            kalamdb_observability::dml_stage::record_baseline_decode();
            targets.push(crate::versioned::mutation_target_from_hot(lookup, cold_row));
        }
        Ok(targets)
    }

    pub async fn find_by_pk(
        &self,
        actor: Option<&UserId>,
        pk_value: &ScalarValue,
    ) -> Result<Option<(S::RowId, S::Row)>, KalamDbError>
    where
        Self: super::scan::ScopeScan<RowId = S::RowId, Row = S::Row, Context = S::ScanContext>
            + BaseTableProvider<S::RowId, S::Row>,
    {
        // ON CONFLICT must see a flushed row. A hot tombstone, however,
        // shadows older Parquet versions and is a definitive miss.
        let hot = self.latest_hot_pk_entry(actor, pk_value).await?;
        if hot.is_some() {
            return Ok(crate::versioned::live_indexed_row(hot, S::row_deleted));
        }
        let key = scalar_to_pk_string(pk_value).map_err(KalamDbError::InvalidOperation)?;
        base::find_row_by_pk(self, self.storage_user(actor)?, &key).await
    }

    pub(super) async fn insert_predecessor(
        &self,
        actor: Option<&UserId>,
        row_data: &Row,
    ) -> Result<Option<(S::RowId, S::Row)>, KalamDbError>
    where
        Self: super::scan::ScopeScan<RowId = S::RowId, Row = S::Row, Context = S::ScanContext>
            + BaseTableProvider<S::RowId, S::Row>,
    {
        let scope = self.storage_user(actor)?;
        let pk_name = self.primary_key_field_name();
        let Some((pk_value, pk_str)) =
            crate::versioned::insert_pk_parts(self.core.is_auto_increment_pk(), row_data, pk_name)?
        else {
            return Ok(None);
        };
        let prefix = S::pk_prefix(&self.pk_index, scope, pk_value);
        match crate::versioned::hot_insert_predecessor(&self.store, &prefix, &pk_str, pk_name)? {
            crate::versioned::InsertPredecessor::Tombstone(key, row) => Ok(Some((key, row))),
            crate::versioned::InsertPredecessor::Missing => {
                base::ensure_pk_absent_in_cold(self, scope, &pk_str).await?;
                Ok(None)
            },
        }
    }

    pub(super) fn remember_replacement(
        &self,
        scope: Option<&UserId>,
        prior: &S::Row,
        next: &S::Row,
    ) {
        self.core.commit_sequence_source().remember_replacement(
            self.core.table_def(),
            scope,
            S::row_version(prior),
            S::row_version(next),
            S::row_deleted(prior),
            S::row_fields(prior),
        );
    }

    pub(super) fn write_replaced_row(
        &self,
        previous: Option<(&S::RowId, &S::Row)>,
        row_key: &S::RowId,
        entity: &S::Row,
        error_context: &str,
    ) -> Result<(), KalamDbError> {
        crate::versioned::write_replaced_row(&self.store, previous, row_key, entity, error_context)
    }

    pub async fn validate_insert_batch_rows<'a, I>(
        &self,
        actor: Option<&UserId>,
        rows: I,
    ) -> Result<HashMap<String, (S::RowId, S::Row)>, KalamDbError>
    where
        I: IntoIterator<Item = &'a Row>,
    {
        let scope = self.storage_user(actor)?;
        let pk_name = self.primary_key_field_name();
        crate::versioned::validate_insert_keys(
            &self.store,
            &self.core,
            scope,
            rows.into_iter().filter_map(|row| row.get(pk_name)),
            |pk| S::pk_prefix(&self.pk_index, scope, pk),
        )
        .await
    }

    pub(crate) async fn collect_insert_batch_rows(
        &self,
        actor: Option<&UserId>,
        rows: Vec<Row>,
        versions: &[VersionId],
        validate_unique_pk: bool,
        retain_rows: bool,
    ) -> Result<(Vec<S::RowId>, Vec<(S::RowId, S::Row)>, Vec<kalamdb_store::Operation>), KalamDbError>
    {
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new(), Vec::new()));
        }
        let scope = self.storage_user(actor)?;
        ensure_manifest_ready(&self.core, scope, S::PROVIDER_NAME)?;
        let mut coerced_rows = crate::versioned::coerce_row_batch(rows, &self.core.schema_ref())?;
        self.core
            .table_def()
            .materialize_composite_keys(&mut coerced_rows)
            .map_err(KalamDbError::InvalidOperation)?;
        crate::utils::datafusion_dml::validate_not_null_with_set(
            self.core.non_null_columns(),
            &coerced_rows,
        )?;
        let row_count = coerced_rows.len();
        let mut replaced_tombstones = if validate_unique_pk {
            self.validate_insert_batch_rows(actor, coerced_rows.iter()).await?
        } else {
            HashMap::new()
        };
        crate::versioned::require_version_count(versions.len(), row_count)?;
        let mut row_ids = Vec::with_capacity(row_count);
        let mut retained = Vec::new();
        let mut operations = Vec::new();
        // Drain from the iterator, not the front of a Vec. Each row
        // moves once even when an import spans many planning chunks.
        let mut input = coerced_rows.into_iter().zip(versions.iter().copied());
        let mut entries = Vec::with_capacity(INSERT_PLAN_CHUNK.min(row_count));
        while input.len() != 0 {
            for (row_data, version) in input.by_ref().take(INSERT_PLAN_CHUNK) {
                let row_id = S::make_row_id(scope, version);
                row_ids.push(row_id.clone());
                entries.push((row_id, S::make_row(scope, version, false, row_data)));
            }
            crate::versioned::append_insert_batch_ops(
                &self.store,
                &entries,
                &mut replaced_tombstones,
                self.primary_key_field_name(),
                S::row_fields,
                &mut operations,
            )?;
            if retain_rows {
                retained.append(&mut entries);
            } else {
                entries.clear();
            }
        }
        Ok((row_ids, retained, operations))
    }

    pub(super) async fn persist_insert_batch_rows(
        &self,
        actor: Option<&UserId>,
        rows: Vec<Row>,
        versions: &[VersionId],
        validate_unique_pk: bool,
        keep_rows: bool,
    ) -> Result<(Vec<S::RowId>, Vec<(S::RowId, S::Row)>), KalamDbError> {
        let scope = self.storage_user(actor)?;
        let _guard = self.begin_guard(&rows);
        let retain_rows = keep_rows
            || self.has_vector_columns()
            || crate::versioned::table_watch(&self.core, scope).any();
        let (row_ids, retained, operations) = self
            .collect_insert_batch_rows(actor, rows, versions, validate_unique_pk, retain_rows)
            .await?;
        if row_ids.is_empty() {
            return Ok((row_ids, retained));
        }
        self.store.commit_operations(operations).map_err(|error| {
            KalamDbError::InvalidOperation(format!("Failed to batch insert table rows: {error}"))
        })?;
        if retain_rows {
            self.finish_planned_insert(actor, &retained).await;
        } else {
            crate::versioned::mark_table_pending_write(&self.core, scope);
        }
        if S::USER_SCOPED_ROWS {
            log::debug!(
                "Batch inserted {} {} table rows for user {} with _seq range [{}, {}]",
                row_ids.len(),
                S::LABEL,
                scope.map(|user| user.as_str()).unwrap_or(""),
                row_ids.first().map(|key| S::row_id_version(key).as_i64()).unwrap_or(0),
                row_ids.last().map(|key| S::row_id_version(key).as_i64()).unwrap_or(0)
            );
        }
        Ok((row_ids, retained))
    }

    pub async fn insert_encoded_fields_with_versions(
        &self,
        actor: Option<&UserId>,
        payloads: &[Vec<u8>],
        versions: &[VersionId],
    ) -> Result<usize, KalamDbError>
    where
        Self: super::scan::ScopeScan<RowId = S::RowId, Row = S::Row, Context = S::ScanContext>
            + BaseTableProvider<S::RowId, S::Row>,
    {
        if payloads.is_empty() {
            return Ok(0);
        }
        if self.core.table_def().has_composite_key()
            || crate::versioned::table_has_file_columns(self.core.table_def())
        {
            let rows = crate::versioned::rows_from_field_payloads(
                payloads,
                self.core.storage_schema().as_ref(),
            )?;
            return Ok(self.insert_batch_with_versions(actor, rows, versions).await?.len());
        }
        let entries = self.persist_encoded_field_rows(actor, payloads, versions).await?;
        if entries.is_empty() {
            // An unwatched single insert only materializes its index and body.
            return Ok(payloads.len());
        }
        let row_count = entries.len();
        let scope = self.storage_user(actor)?;
        crate::versioned::fanout_insert_notifications(&self.core, scope, actor, || {
            entries.iter().map(|(_, entity)| Self::notification_row(entity)).collect()
        })
        .await;
        Ok(row_count)
    }

    async fn persist_encoded_field_rows(
        &self,
        actor: Option<&UserId>,
        payloads: &[Vec<u8>],
        versions: &[VersionId],
    ) -> Result<Vec<(S::RowId, S::Row)>, KalamDbError> {
        let scope = self.storage_user(actor)?;
        ensure_manifest_ready(&self.core, scope, S::PROVIDER_NAME)?;
        let storage = Arc::clone(self.core.storage_schema());
        let arrow = self.core.schema_ref();
        let decoded = crate::versioned::decode_ordinal_insert(
            payloads,
            storage.as_ref(),
            &arrow,
            self.core.non_null_columns(),
            versions,
        )?;
        let decoded_columns = decoded.columns;
        let pk_name = self.primary_key_field_name();
        let pk_ordinal = storage.fields.iter().position(|field| field.name == pk_name);
        let mut replaced_tombstones = crate::versioned::validate_insert_keys(
            &self.store,
            &self.core,
            scope,
            decoded_columns.iter().filter_map(|cols| pk_ordinal.and_then(|i| cols.get(i))),
            |pk| S::pk_prefix(&self.pk_index, scope, pk),
        )
        .await?;
        let encode = |columns: &[ScalarValue]| {
            kalamdb_serialization::encode_user_row_from_columns(false, columns, storage.as_ref())
                .map(|encoded| encoded.into_bytes())
                .map_err(|error| {
                    KalamDbError::InvalidOperation(format!("ordinal insert encode failed: {error}"))
                })
        };
        let _guard = self.begin_ordinal_guard(&decoded_columns);
        let mut encoded_values = Vec::new();
        if replaced_tombstones.is_empty() {
            if let ([columns], Some(ordinal)) = (decoded_columns.as_slice(), pk_ordinal) {
                if let Some(pk) = columns.get(ordinal).filter(|pk| !pk.is_null()) {
                    if self.store.indexes().len() == 1 && !self.has_vector_columns() {
                        let mut body = encode(columns)?;
                        let key = S::make_row_id(scope, versions[0]);
                        if self.store.try_insert_preencoded_pk(
                            &key,
                            pk_name,
                            scalar_value_to_bytes(pk),
                            &mut body,
                        )? {
                            crate::versioned::mark_table_pending_write(&self.core, scope);
                            // Check watchers after the write so a subscriber that
                            // registered before this point either sees the row in
                            // its snapshot or receives the insert notification.
                            if !crate::versioned::table_watch(&self.core, scope).any() {
                                return Ok(Vec::new());
                            }
                            let names: Vec<_> =
                                storage.fields.iter().map(|field| field.name.clone()).collect();
                            let entries = decoded_columns
                                .into_iter()
                                .zip(versions.iter().copied())
                                .map(|(columns, version)| {
                                    (
                                        S::make_row_id(scope, version),
                                        S::make_row(
                                            scope,
                                            version,
                                            false,
                                            Row::from_aligned(&names, columns),
                                        ),
                                    )
                                })
                                .collect();
                            return Ok(entries);
                        }
                        encoded_values.push(body);
                    }
                }
            }
            if encoded_values.is_empty() {
                encoded_values = decoded_columns
                    .iter()
                    .map(|columns| encode(columns))
                    .collect::<Result<_, _>>()?;
            }
        }
        let names: Vec<_> = storage.fields.iter().map(|field| field.name.clone()).collect();
        let entries: Vec<_> = decoded_columns
            .into_iter()
            .zip(versions.iter().copied())
            .map(|(columns, version)| {
                (
                    S::make_row_id(scope, version),
                    S::make_row(scope, version, false, Row::from_aligned(&names, columns)),
                )
            })
            .collect();
        if replaced_tombstones.is_empty() {
            self.store.insert_batch_preencoded(&entries, encoded_values)?;
        } else {
            // Keep the validated predecessors so old tombstone index keys and
            // their replacements are committed in the very same WriteBatch.
            let mut operations = Vec::new();
            crate::versioned::append_insert_batch_ops(
                &self.store,
                &entries,
                &mut replaced_tombstones,
                pk_name,
                S::row_fields,
                &mut operations,
            )?;
            self.store.commit_operations(operations)?;
        }
        if let Err(error) = self.stage_vector_upsert_batch(scope, &entries).await {
            crate::versioned::warn_vector_upsert_batch(self.core.table_id(), scope, &error);
        }
        crate::versioned::mark_table_pending_write(&self.core, scope);
        Ok(entries)
    }

    pub(super) fn delete_notification(
        &self,
        table_id: kalamdb_commons::TableId,
        row: Row,
    ) -> kalamdb_commons::websocket::ChangeNotification {
        let mut notification =
            kalamdb_commons::websocket::ChangeNotification::delete_soft(table_id, row);
        if !S::USER_SCOPED_ROWS || self.core.table_def().has_composite_key() {
            notification.pk_columns = self.core.notification_key_columns();
        }
        notification
    }

    pub(super) fn row_from_parquet(
        &self,
        user_id: &UserId,
        row_data: crate::utils::version_resolution::ParquetRowData,
    ) -> Result<(S::RowId, S::Row), DataFusionError> {
        let _ = self;
        Ok(S::row_from_parquet(user_id, &row_data))
    }

    fn _scan_row(row: &S::Row) -> &Row
    where
        S::Row: ScanRow,
    {
        row.row()
    }
}
