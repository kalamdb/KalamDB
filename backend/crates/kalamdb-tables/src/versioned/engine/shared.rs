//! Shared-scope behavior: row-level security, write routing, and shared-only reads.

use datafusion::{
    error::{DataFusionError, Result as DataFusionResult},
    scalar::ScalarValue,
};
use kalamdb_commons::{
    ids::VersionId,
    models::{rows::Row, Role, UserId},
    NotLeaderError, PkBucketKey, PolicyCommand,
};
use kalamdb_datafusion_sources::exec::ParquetBatchDecoder;
use kalamdb_rls::{BoundAuthorization, BoundTablePolicies};
use kalamdb_store::EntityStore;
use kalamdb_transactions::extract_transaction_query_context;

use super::{
    provider::VersionedTable,
    scope::{SharedScanContext, SharedScope, TableScope, UserScanContext, UserScope},
};
use crate::{
    error::KalamDbError,
    utils::base::{self, BaseTableProvider},
};

impl<S: TableScope> VersionedTable<S> {
    pub(crate) async fn bind_authorization(
        &self,
        policies: &BoundTablePolicies,
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<BoundAuthorization, KalamDbError> {
        self.authorization
            .bind_authorization(&self.core, policies, snapshot_commit_seq)
            .await
    }

    pub(crate) fn bind_policies(
        &self,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
    ) -> Result<BoundTablePolicies, KalamDbError> {
        self.authorization
            .bind_policies(self.core.as_ref(), user_id, role, command, check)
    }

    pub(super) async fn ensure_rows_authorized(
        &self,
        policies: &BoundTablePolicies,
        rows: &[Row],
        snapshot_commit_seq: Option<VersionId>,
        operation: &str,
    ) -> DataFusionResult<()> {
        self.authorization
            .ensure_rows_authorized(&self.core, policies, rows, snapshot_commit_seq, operation)
            .await
    }

    pub async fn check_rows_authorized(
        &self,
        user_id: &UserId,
        role: Role,
        command: PolicyCommand,
        check: bool,
        rows: &[Row],
        snapshot_commit_seq: Option<VersionId>,
    ) -> Result<(), KalamDbError> {
        self.authorization
            .check_rows_authorized(
                &self.core,
                user_id,
                role,
                command,
                check,
                rows,
                snapshot_commit_seq,
            )
            .await
    }
}

impl VersionedTable<SharedScope> {
    pub fn authorization_cache_metrics(&self) -> kalamdb_rls::AuthorizationCacheMetrics {
        self.authorization.cache_metrics()
    }

    pub(super) async fn ensure_shared_write_leader(&self) -> Result<(), KalamDbError> {
        if self.core.services.cluster_coordinator.is_cluster_mode().await {
            let is_leader = self
                .core
                .services
                .cluster_coordinator
                .is_leader_for_shared(self.table_id())
                .await;
            if !is_leader {
                let leader_addr = self
                    .core
                    .services
                    .cluster_coordinator
                    .leader_addr_for_shared(self.table_id())
                    .await;
                return Err(KalamDbError::NotLeader { leader_addr });
            }
        }
        Ok(())
    }

    pub(super) async fn ensure_shared_write_route(
        &self,
        state: &dyn datafusion::catalog::Session,
    ) -> DataFusionResult<()> {
        if extract_transaction_query_context(state).is_some() {
            self.validate_transaction_table_access(state)?;
            return Ok(());
        }
        self.ensure_shared_write_leader().await.map_err(|error| match error {
            KalamDbError::NotLeader { leader_addr } => {
                DataFusionError::External(Box::new(NotLeaderError::new(leader_addr)))
            },
            other => crate::error::into_datafusion(other),
        })
    }

    /// A conservative emptiness proof for destructive cleanup only. A live
    /// hot version or an unmasked cold candidate ends the probe immediately.
    /// Cold-only tombstones may postpone reclamation until compaction.
    pub(crate) async fn can_reclaim_archive(
        &self,
        expected_rows: u64,
        expected_files: usize,
    ) -> Result<bool, KalamDbError> {
        let store = self.store.clone();
        let all_deleted = tokio::task::spawn_blocking(move || -> Result<bool, KalamDbError> {
            let partition = store.partition();
            for item in store.backend().scan(&partition, None, None, None)? {
                let (_, bytes) = item?;
                if store.row_deleted_flag(&bytes)? != Some(true) {
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .await
        .map_err(|err| KalamDbError::Other(err.to_string()))??;
        if !all_deleted {
            return Ok(false);
        }

        let pk = self.primary_key_field_name();
        let columns = base::compute_metadata_only_cold_columns(pk);
        let mut read =
            base::scan_provider_parquet_result(&self.core, None, None, Some(&columns)).await?;
        let mut seen = 0;
        while let Some(batch) = read.next_batch().await {
            let batch = batch?;
            seen += batch.num_rows() as u64;
            let store = self.store.clone();
            let index = self.pk_index.clone();
            let name = pk.to_owned();
            let masked = tokio::task::spawn_blocking(move || -> Result<bool, KalamDbError> {
                let Some(keys) = batch.column_by_name(&name) else {
                    return Ok(false);
                };
                let decoder = ParquetBatchDecoder::new(&batch, Some(&name))
                    .map_err(|err| KalamDbError::DataFusion(err.to_string()))?;
                for i in 0..batch.num_rows() {
                    let row = decoder
                        .metadata_at(i)
                        .map_err(|err| KalamDbError::DataFusion(err.to_string()))?;
                    if row.deleted {
                        continue;
                    }
                    if matches!(row.pk_bucket, PkBucketKey::Version(_)) {
                        return Ok(false);
                    }
                    let key = ScalarValue::try_from_array(keys, i)
                        .map_err(|err| KalamDbError::DataFusion(err.to_string()))?;
                    let prefix = SharedScope::pk_prefix(&index, None, &key);
                    if !matches!(store.get_latest_deleted_flag_by_index_prefix(0, &prefix)?,
                        Some((version, true)) if version > row.version)
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            })
            .await
            .map_err(|err| KalamDbError::Other(err.to_string()))??;
            if !masked {
                return Ok(false);
            }
        }
        let stats = read.stats().await;
        Ok(seen == expected_rows
            && stats.scanned_files == expected_files
            && stats.skipped_files == 0)
    }

    pub async fn row_by_pk_value(&self, pk_value: &str) -> Result<Option<Row>, KalamDbError> {
        let pk_name = self.primary_key_field_name();
        let pk_scalar = crate::versioned::pk_column_scalar(&self.schema_ref(), pk_name, pk_value)?;
        match self.hot_pk_lookup(None, &pk_scalar).await? {
            crate::versioned::HotPkLookup::Live(_, row) => return Ok(Some(row.fields)),
            crate::versioned::HotPkLookup::Tombstoned(_, _) => return Ok(None),
            crate::versioned::HotPkLookup::Missing => {},
        }
        Ok(base::find_row_by_pk(self, None, pk_value).await?.map(|(_, row)| row.fields))
    }

    pub async fn patch_commit_seq_for_row_key(
        &self,
        row_key: &kalamdb_commons::ids::SharedTableRowId,
        version: VersionId,
    ) -> Result<(), KalamDbError> {
        let _ = version;
        crate::versioned::patch_stored_row(&self.store, row_key, row_key.as_i64()).await
    }

    pub async fn patch_latest_commit_seq_by_pk(
        &self,
        pk_value: &str,
        version: VersionId,
    ) -> Result<bool, KalamDbError> {
        let pk_scalar = crate::versioned::pk_column_scalar(
            &self.schema_ref(),
            self.primary_key_field_name(),
            pk_value,
        )?;
        let Some((row_key, _)) = self.latest_hot_pk_entry(None, &pk_scalar).await? else {
            return Ok(false);
        };
        self.patch_commit_seq_for_row_key(&row_key, version).await?;
        Ok(true)
    }

    pub async fn select_authorizes_file_path(
        &self,
        user_id: &UserId,
        role: Role,
        subfolder: &str,
        stored_name: &str,
    ) -> Result<bool, KalamDbError> {
        let policies = self.bind_policies(user_id, role, PolicyCommand::Select, false)?;
        if policies.bypasses_rls() {
            return Ok(true);
        }
        if policies.is_default_deny() {
            return Ok(false);
        }
        let file_columns = file_column_names(self.core.table_def());
        if file_columns.is_empty() {
            return Ok(false);
        }
        let scan_context = SharedScanContext {
            snapshot_commit_seq: None,
            policies,
        };
        if !self.authorization.pre_authorize_scan(&self.core, &scan_context, None).await? {
            return Ok(false);
        }
        let rows = <Self as base::DeferredMvccScanProvider<_, _>>::scan_kvs_with_context(
            self,
            &scan_context,
            None,
            None,
            None,
            false,
            Some(file_columns.as_slice()),
        )
        .await?;
        for (row_id, row) in rows {
            if !row_contains_file_path(&row.fields, &file_columns, subfolder, stored_name) {
                continue;
            }
            let authorized = self
                .authorization
                .authorize_resolved_rows(&self.core, &scan_context, vec![(row_id, row)])
                .await?;
            if !authorized.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn replicates_shared_writes(&self) -> bool {
        self.core.services.cluster_coordinator.replicates_shared_writes()
    }
}

impl VersionedTable<UserScope> {
    pub async fn select_authorizes_file_path(
        &self,
        user_id: &UserId,
        role: Role,
        subfolder: &str,
        stored_name: &str,
    ) -> Result<bool, KalamDbError> {
        let policies = self.bind_policies(user_id, role, PolicyCommand::Select, false)?;
        if policies.bypasses_rls() {
            return Ok(true);
        }
        let columns = file_column_names(self.core.table_def());
        if policies.is_default_deny() || columns.is_empty() {
            return Ok(false);
        }
        let auth = self.bind_authorization(&policies, None).await?;
        let context = UserScanContext {
            user_id: user_id.clone(),
            allow_all_users: false,
            snapshot_commit_seq: None,
            policies,
        };
        let rows = <Self as base::DeferredMvccScanProvider<_, _>>::scan_kvs_with_context(
            self, &context, None, None, None, false, None,
        )
        .await?;
        Ok(rows.into_iter().any(|(_, row)| {
            row_contains_file_path(&row.fields, &columns, subfolder, stored_name)
                && auth.authorizes(&row.fields)
        }))
    }
}

fn file_column_names(table_def: &kalamdb_commons::models::schemas::TableDefinition) -> Vec<String> {
    table_def
        .columns
        .iter()
        .filter(|column| column.data_type() == kalamdb_commons::KalamDataType::File)
        .map(|column| column.column_name.clone())
        .collect()
}

fn row_contains_file_path(
    row: &Row,
    file_columns: &[String],
    subfolder: &str,
    stored_name: &str,
) -> bool {
    file_columns.iter().any(|column| {
        let Some(value) = row.values.get(column) else {
            return false;
        };
        let json = match value {
            ScalarValue::Utf8(Some(json)) | ScalarValue::LargeUtf8(Some(json)) => json.as_str(),
            _ => return false,
        };
        kalamdb_commons::FileRef::try_from_json(json).is_ok_and(|file_ref| {
            file_ref.sub == subfolder && file_ref.stored_name() == stored_name
        })
    })
}
