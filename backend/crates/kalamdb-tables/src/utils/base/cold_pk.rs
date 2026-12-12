//! Cold-storage primary-key lookup and uniqueness checks.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use datafusion::{
    arrow::datatypes::DataType, logical_expr::Expr, prelude::col, scalar::ScalarValue,
};
use kalamdb_commons::{
    conversions::parse_string_as_scalar, models::rows::Row, try_pk_bucket_key_from_array,
    PkBucketKey, StorageKey, UserId,
};
use kalamdb_datafusion_sources::exec::{prefers_version, ParquetBatchDecoder, ParquetRowData};
use kalamdb_filestore::registry::{ListResult, StorageCached};
use kalamdb_system::Manifest;

use super::provider::BaseTableProvider;
use crate::{
    error::KalamDbError,
    manifest::ManifestAccessPlanner,
    utils::{
        core::TableProviderCore, parquet::scan_provider_parquet_result,
        row_utils::resolve_user_scope, unified_dml,
    },
};

/// Locate the latest non-deleted row matching the provided primary-key value (async).
///
/// This function scans cold storage (Parquet files) to find a row by its primary key.
/// For UPDATE/DELETE operations on cold storage data, this is needed to:
/// 1. Get the current row data to merge with updates
/// 2. Verify the row exists before creating a tombstone (delete)
///
/// Uses async I/O to avoid blocking the tokio runtime.
/// For hot storage lookups, providers should use their own O(1) PK index first.
pub(crate) async fn find_row_by_pk<P, K, V>(
    provider: &P,
    scope: Option<&UserId>,
    pk_value: &str,
) -> Result<Option<(K, V)>, KalamDbError>
where
    P: BaseTableProvider<K, V>,
    K: StorageKey,
{
    let mut found = find_rows_by_pks(provider, scope, &[pk_value]).await?;
    Ok(found.remove(pk_value))
}

/// Latest cold row for each primary key.
///
/// The winning version is chosen across every matching segment, including
/// tombstones. Decode fields only for live matches that improve the best
/// version seen so far, without retaining whole Arrow batches.
pub(crate) async fn find_rows_by_pks<P, K, V>(
    provider: &P,
    scope: Option<&UserId>,
    pk_values: &[&str],
) -> Result<HashMap<String, (K, V)>, KalamDbError>
where
    P: BaseTableProvider<K, V>,
    K: StorageKey,
{
    if pk_values.is_empty() {
        return Ok(HashMap::new());
    }

    let pk_name = provider.primary_key_field_name();
    let user_scope = resolve_user_scope(scope);
    let core = provider.core();
    let schema = provider.schema_ref();
    let pk_type = schema
        .field_with_name(pk_name)
        .map(|field| field.data_type().clone())
        .unwrap_or(DataType::Utf8);
    let mut literals = Vec::with_capacity(pk_values.len());
    for &pk_value in pk_values {
        let pk_scalar = parse_string_as_scalar(pk_value, &pk_type)
            .unwrap_or_else(|_| ScalarValue::Utf8(Some(pk_value.to_owned())));
        literals.push(Expr::Literal(pk_scalar, None));
    }
    let filter = if literals.len() == 1 {
        col(pk_name).eq(literals.pop().expect("one primary key literal"))
    } else {
        col(pk_name).in_list(literals, false)
    };

    let wanted: HashSet<&str> = pk_values.iter().copied().collect();
    let mut read = scan_provider_parquet_result(core, scope, Some(&filter), None).await?;
    let mut latest: HashMap<String, ParquetRowData> = HashMap::with_capacity(pk_values.len());
    while let Some(batch) = read.next_batch().await {
        let batch = batch?;
        if batch.num_rows() == 0 {
            continue;
        }
        let decoder = ParquetBatchDecoder::new(&batch, None)
            .map_err(|error| KalamDbError::Other(error.to_string()))?;
        let pk_column = batch.column_by_name(pk_name);
        for index in 0..batch.num_rows() {
            let metadata = decoder
                .metadata_at(index)
                .map_err(|error| KalamDbError::Other(error.to_string()))?;
            let Some(pk) =
                pk_column.and_then(|array| try_pk_bucket_key_from_array(array.as_ref(), index))
            else {
                continue;
            };
            let display = match pk {
                PkBucketKey::Text(text) => text,
                other => other.to_string(),
            };
            if !wanted.contains(display.as_str())
                || latest
                    .get(&display)
                    .is_some_and(|current| !prefers_version(metadata.version, current.version))
            {
                continue;
            }
            let candidate = if metadata.deleted {
                ParquetRowData {
                    version: metadata.version,
                    deleted: true,
                    fields: Row::new(Default::default()),
                }
            } else {
                decoder.row_at(index).map_err(|error| KalamDbError::Other(error.to_string()))?
            };
            latest.insert(display, candidate);
        }
    }
    let _stats = read.stats().await;

    let mut found = HashMap::with_capacity(latest.len());
    for (pk_value, row_data) in latest {
        if row_data.deleted {
            continue;
        }
        if let Some(row) = provider.construct_row_from_parquet_data(user_scope, &row_data)? {
            found.insert(pk_value, row);
        }
    }
    Ok(found)
}

fn resolve_storage_cached_for_pk(
    core: &TableProviderCore,
) -> Result<Option<Arc<StorageCached>>, KalamDbError> {
    let table_id = core.table_id();
    let storage_id = match core.services.schema_registry.get_storage_id(table_id) {
        Ok(id) => id,
        Err(_) => return Ok(None),
    };

    let storage_registry = core.services.storage_registry.as_ref().ok_or_else(|| {
        KalamDbError::InvalidOperation("Storage registry not configured".to_string())
    })?;
    storage_registry.get_cached(&storage_id).map_err(KalamDbError::from)
}

fn collect_parquet_files_from_list(list_result: &ListResult) -> Vec<String> {
    let prefix = list_result.prefix.trim_end_matches('/');
    list_result
        .paths
        .iter()
        .filter_map(|path| {
            let stripped = strip_list_prefix(path, prefix).unwrap_or(path);
            if stripped.ends_with(".parquet") {
                Some(stripped.to_string())
            } else {
                None
            }
        })
        .collect()
}

fn strip_list_prefix<'a>(path: &'a str, prefix: &str) -> Option<&'a str> {
    let trimmed_prefix = prefix.trim_end_matches('/');
    if trimmed_prefix.is_empty() {
        return Some(path.trim_start_matches('/'));
    }
    if path == trimmed_prefix {
        return None;
    }
    path.strip_prefix(trimmed_prefix)
        .map(|stripped| stripped.trim_start_matches('/'))
}

enum ColdPkQuery<'a> {
    Single { pk_value: &'a str },
    Batch { pk_values: &'a [String] },
}

struct ColdPkTargets {
    storage: Arc<StorageCached>,
    files: Vec<String>,
    scope_label: String,
}

/// Shared manifest load, segment prune, and storage listing for cold PK checks.
///
/// The single-PK path does not trace candidate selection. The batch path keeps
/// its pruning and listing traces.
async fn resolve_cold_pk_files(
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    query: ColdPkQuery<'_>,
) -> Result<Option<ColdPkTargets>, KalamDbError> {
    let table_id = core.table_id();
    let table_type = core.table_type();
    let pk_column_id = core.primary_key_column_id();
    let namespace = table_id.namespace_id();
    let table = table_id.table_name();
    let scope_label = user_id
        .map(|uid| format!("user={}", uid.as_str()))
        .unwrap_or_else(|| format!("scope={}", table_type.as_str()));
    let label = match &query {
        ColdPkQuery::Single { .. } => "pk_exists_in_cold",
        ColdPkQuery::Batch { .. } => "pk_exists_batch_in_cold",
    };

    let manifest_service = core.services.manifest_service.clone();
    let cache_result = kalamdb_observability::kdb_await_in_info_span!(
        manifest_service.get_or_load_async(table_id, user_id),
        "table.pk_cold_exists"
    );

    let manifest: Option<&Manifest> = match &cache_result {
        Ok(Some(entry)) => Some(&entry.manifest),
        Ok(None) => None,
        Err(kalamdb_store::StorageError::SerializationError(e)) => {
            return Err(KalamDbError::InvalidOperation(format!(
                "Failed to load manifest for {} {}: {}",
                table_id, scope_label, e
            )));
        },
        Err(e) => {
            log::warn!(
                "[{label}] Manifest cache error for {}.{} {}: {}",
                namespace.as_str(),
                table.as_str(),
                scope_label,
                e
            );
            None
        },
    };

    // Fast path: manifest loaded and has no cold segments.
    // Avoid storage listing on hot-only write paths.
    if let Some(manifest) = manifest {
        if manifest.segments.is_empty() {
            return Ok(None);
        }
    }

    let planner = ManifestAccessPlanner::new();
    let mut storage_cached_for_scan: Option<Arc<StorageCached>> = None;
    let files_to_scan: Vec<String> = if let Some(manifest) = manifest {
        let pruned_paths = match &query {
            ColdPkQuery::Single { pk_value } => {
                planner.plan_by_pk_value(manifest, pk_column_id, pk_value)
            },
            ColdPkQuery::Batch { pk_values } => {
                planner.plan_by_pk_values(manifest, pk_column_id, pk_values)
            },
        };
        if pruned_paths.is_empty() {
            if let ColdPkQuery::Batch { .. } = &query {
                log::trace!(
                    "[pk_exists_batch_in_cold] Manifest pruning returned no candidate segments \
                     for {}.{} {} - PKs not in cold",
                    namespace.as_str(),
                    table.as_str(),
                    scope_label
                );
            }
            return Ok(None);
        }
        if let ColdPkQuery::Batch { pk_values } = &query {
            log::trace!(
                "[pk_exists_batch_in_cold] Manifest pruning: {} of {} segments may contain {} PKs \
                 for {}.{} {}",
                pruned_paths.len(),
                manifest.segments.len(),
                pk_values.len(),
                namespace.as_str(),
                table.as_str(),
                scope_label
            );
        }
        pruned_paths
    } else {
        let Some(storage_cached) = resolve_storage_cached_for_pk(core)? else {
            if let ColdPkQuery::Batch { .. } = &query {
                log::trace!(
                    "[pk_exists_batch_in_cold] No storage id for {}.{} {} - PK not in cold",
                    namespace.as_str(),
                    table.as_str(),
                    scope_label
                );
            }
            return Ok(None);
        };
        let list_result = match storage_cached.list(table_type, table_id, user_id).await {
            Ok(result) => result,
            Err(_) => {
                if let ColdPkQuery::Batch { .. } = &query {
                    log::trace!(
                        "[pk_exists_batch_in_cold] No storage dir for {}.{} {} - PK not in cold",
                        namespace.as_str(),
                        table.as_str(),
                        scope_label
                    );
                }
                return Ok(None);
            },
        };
        if list_result.is_empty() {
            if let ColdPkQuery::Batch { .. } = &query {
                log::trace!(
                    "[pk_exists_batch_in_cold] No files in storage for {}.{} {} - PK not in cold",
                    namespace.as_str(),
                    table.as_str(),
                    scope_label
                );
            }
            return Ok(None);
        }
        storage_cached_for_scan = Some(storage_cached);
        collect_parquet_files_from_list(&list_result)
    };

    if files_to_scan.is_empty() {
        return Ok(None);
    }

    let storage = match storage_cached_for_scan {
        Some(cached) => cached,
        None => match resolve_storage_cached_for_pk(core)? {
            Some(cached) => cached,
            None => return Ok(None),
        },
    };

    Ok(Some(ColdPkTargets {
        storage,
        files: files_to_scan,
        scope_label,
    }))
}

/// Check if a PK value exists in cold storage (Parquet files) using manifest-based pruning (async).
///
/// **Optimized for PK existence checks during INSERT**:
/// 1. Load manifest from cache (no disk I/O if cached)
/// 2. Use column_stats min/max to prune segments that definitely don't contain the PK
/// 3. Only scan relevant Parquet files (if any)
/// 4. Scan with version resolution to handle MVCC (latest non-deleted wins)
///
/// This is much faster than `find_row_by_pk` which scans ALL cold storage rows.
///
/// # Arguments
/// * `core` - Table identity, primary key, and manifest access
/// * `user_id` - Optional user ID for scoping (User tables)
/// * `pk_value` - The PK value to check for
///
/// # Returns
/// * `Ok(Some(path))` - PK exists in this cold segment (non-deleted)
/// * `Ok(None)` - PK does not exist in cold storage
pub async fn pk_exists_in_cold(
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    pk_value: &str,
) -> Result<Option<String>, KalamDbError> {
    let table_id = core.table_id();
    let table_type = core.table_type();
    let pk_column = core.primary_key_field_name();
    let Some(ColdPkTargets {
        storage,
        files,
        scope_label,
    }) = resolve_cold_pk_files(core, user_id, ColdPkQuery::Single { pk_value }).await?
    else {
        return Ok(None);
    };

    let namespace = table_id.namespace_id();
    let table = table_id.table_name();
    // The newest version across every candidate segment decides existence.
    // A tombstone in a later file hides a live row in an earlier file.
    let mut best: Option<(i64, bool, String)> = None;
    let mut wanted = HashSet::with_capacity(1);
    wanted.insert(pk_value);
    for file_name in files {
        let versions = crate::utils::pk::pk_versions_in_parquet_file(
            storage.as_ref(),
            table_type,
            table_id,
            user_id,
            &file_name,
            pk_column,
            &wanted,
        )
        .await?;
        for (seq, deleted) in versions.into_values() {
            let replace = best.as_ref().is_none_or(|(current_seq, _, _)| seq > *current_seq);
            if replace {
                best = Some((seq, deleted, file_name.clone()));
            }
        }
    }
    match best {
        Some((_, false, file_name)) => {
            log::trace!(
                "[pk_exists_in_cold] Found PK {} in {} for {}.{} {}",
                pk_value,
                file_name,
                namespace.as_str(),
                table.as_str(),
                scope_label
            );
            Ok(Some(file_name))
        },
        _ => Ok(None),
    }
}

/// Batch check if any PK values exist in cold storage (Parquet files) (async).
///
/// For disjoint batches, checking the incoming keys against the cached bounds
/// takes O(keys) regardless of file count. Overlap falls back to segment pruning
/// and version resolution across candidate files.
///
/// # Arguments
/// * `core` - Table identity, primary key, and manifest access
/// * `user_id` - Optional user ID for scoping (User tables)
/// * `pk_values` - The PK values to check for
///
/// # Returns
/// * `Ok(Some(pk))` - First PK that exists in cold storage (non-deleted)
/// * `Ok(None)` - None of the PKs exist in cold storage
pub async fn pk_exists_batch_in_cold(
    core: &TableProviderCore,
    user_id: Option<&UserId>,
    pk_values: &[String],
) -> Result<Option<String>, KalamDbError> {
    if pk_values.is_empty() {
        return Ok(None);
    }

    let table_id = core.table_id();
    let table_type = core.table_type();
    let pk_column = core.primary_key_field_name();
    let Some(ColdPkTargets {
        storage,
        files,
        scope_label,
    }) = resolve_cold_pk_files(core, user_id, ColdPkQuery::Batch { pk_values }).await?
    else {
        return Ok(None);
    };

    let namespace = table_id.namespace_id();
    let table = table_id.table_name();
    let pk_set: HashSet<&str> = pk_values.iter().map(|value| value.as_str()).collect();
    let mut best: HashMap<String, (i64, bool)> = HashMap::new();
    for file_name in files {
        let versions = crate::utils::pk::pk_versions_in_parquet_file(
            storage.as_ref(),
            table_type,
            table_id,
            user_id,
            &file_name,
            pk_column,
            &pk_set,
        )
        .await?;
        for (pk, (seq, deleted)) in versions {
            match best.get_mut(&pk) {
                Some((current_seq, current_deleted)) if seq > *current_seq => {
                    *current_seq = seq;
                    *current_deleted = deleted;
                },
                None => {
                    best.insert(pk, (seq, deleted));
                },
                _ => {},
            }
        }
    }
    for pk_value in pk_values {
        if best.get(pk_value).is_some_and(|(_, deleted)| !deleted) {
            log::trace!(
                "[pk_exists_batch_in_cold] Found PK {} for {}.{} {}",
                pk_value,
                namespace.as_str(),
                table.as_str(),
                scope_label
            );
            return Ok(Some(pk_value.clone()));
        }
    }

    Ok(None)
}

/// Reject a primary key that already exists in a cold segment.
///
/// Call this after a hot lookup has already shown the key is absent from
/// RocksDB, so the insert path does not scan the primary-key index twice.
pub(crate) async fn ensure_pk_absent_in_cold<P, K, V>(
    provider: &P,
    scope: Option<&UserId>,
    pk_str: &str,
) -> Result<(), KalamDbError>
where
    P: BaseTableProvider<K, V>,
    K: StorageKey,
{
    let core = provider.core();
    if core.services.storage_registry.is_none() {
        return Ok(());
    }

    let Some(segment_path) = pk_exists_in_cold(core, scope, pk_str).await? else {
        return Ok(());
    };
    Err(KalamDbError::AlreadyExists(format!(
        "Primary key violation: value '{}' already exists in column '{}' (cold storage: {})",
        pk_str,
        provider.primary_key_field_name(),
        segment_path
    )))
}

/// Validate that an UPDATE operation doesn't change the PK to an existing value
///
/// This is called when an UPDATE includes the PK column in the SET clause.
/// If the new PK value already exists (for a different row), returns an error.
///
/// **Skip conditions**:
/// - PK value is not being changed (new value == old value)
/// - PK column is not in the updates
/// - PK column has AUTO_INCREMENT (not allowed to be updated)
///
/// # Arguments
/// * `provider` - The table provider to check against
/// * `scope` - Optional user ID for scoping (User tables)
/// * `updates` - The Row containing update values
/// * `current_pk_value` - The current PK value of the row being updated
///
/// # Returns
/// * `Ok(())` if the update is valid
/// * `Err(AlreadyExists)` if the new PK value already exists
/// * `Err(InvalidOperation)` if trying to change an auto-increment PK
pub(crate) async fn validate_pk_update<P, K, V>(
    provider: &P,
    scope: Option<&UserId>,
    updates: &Row,
    current_pk_value: &ScalarValue,
) -> Result<(), KalamDbError>
where
    P: BaseTableProvider<K, V>,
    K: StorageKey,
{
    let table_id = provider.table_id();
    let pk_name = provider.primary_key_field_name();

    // Check if PK is in the update values
    let new_pk_value = match updates.get(pk_name) {
        Some(v) if !matches!(v, ScalarValue::Null) => v,
        _ => return Ok(()), // PK not being updated, nothing to validate
    };

    // Check if the value is actually changing
    if new_pk_value == current_pk_value {
        return Ok(()); // Same value, no change
    }

    // Fast path: Reject PK modification if it's auto-increment (O(1) cached value)
    if provider.core().is_auto_increment_pk() {
        return Err(KalamDbError::InvalidOperation(format!(
            "Cannot modify auto-increment primary key column '{}' in table {}",
            pk_name, table_id
        )));
    }

    // Check if the new PK value already exists
    let new_pk_str = unified_dml::extract_user_pk_value(updates, pk_name)?;
    let user_scope = resolve_user_scope(scope);

    if provider.find_row_key_by_id_field(user_scope, &new_pk_str).await?.is_some() {
        return Err(KalamDbError::AlreadyExists(format!(
            "Primary key violation: value '{}' already exists in column '{}' (UPDATE would create \
             duplicate)",
            new_pk_str, pk_name
        )));
    }

    log::trace!(
        "[validate_pk_update] PK change validated: {} -> {} for {}",
        current_pk_value,
        new_pk_str,
        table_id
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, fs, path::Path, sync::Arc};

    use async_trait::async_trait;
    use datafusion::arrow::datatypes::SchemaRef;
    use kalamdb_commons::{
        ids::SeqId,
        models::{
            datatypes::KalamDataType,
            rows::StoredScalarValue,
            schemas::{ColumnDefault, ColumnDefinition, TableDefinition, TableType},
        },
        websocket::ChangeNotification,
        SchemaId, StorageId, TableId, TableName, UserId,
    };
    use kalamdb_filestore::StorageRegistry;
    use kalamdb_sharding::GroupId;
    use kalamdb_store::{test_utils::InMemoryBackend, StorageBackend, StorageError};
    use kalamdb_system::{
        ClusterCoordinator, Manifest, ManifestCacheEntry, ManifestService, NotificationService,
        SchemaRegistry as SchemaRegistryTrait, SegmentMetadata, Storage, StorageType,
        StoragesTableProvider, SyncState, SystemColumnsService,
    };
    use kalamdb_transactions::CommitSequenceSource;
    use tempfile::TempDir;

    use super::*;
    use crate::utils::core::{TableProviderCore, TableServices};

    #[derive(Debug, Clone)]
    struct TestSchemaRegistry {
        table_id: TableId,
        table_def: Arc<TableDefinition>,
        schema: SchemaRef,
        storage_id: StorageId,
    }

    impl SchemaRegistryTrait for TestSchemaRegistry {
        type Error = KalamDbError;

        fn get_arrow_schema(&self, table_id: &TableId) -> Result<SchemaRef, Self::Error> {
            if &self.table_id == table_id {
                Ok(Arc::clone(&self.schema))
            } else {
                Err(KalamDbError::TableNotFound(table_id.to_string()))
            }
        }

        fn get_table_if_exists(
            &self,
            table_id: &TableId,
        ) -> Result<Option<Arc<TableDefinition>>, Self::Error> {
            if &self.table_id == table_id {
                Ok(Some(Arc::clone(&self.table_def)))
            } else {
                Ok(None)
            }
        }

        fn get_arrow_schema_for_version(
            &self,
            table_id: &TableId,
            _schema_version: u32,
        ) -> Result<SchemaRef, Self::Error> {
            self.get_arrow_schema(table_id)
        }

        fn get_storage_id(&self, table_id: &TableId) -> Result<StorageId, Self::Error> {
            if &self.table_id == table_id {
                Ok(self.storage_id.clone())
            } else {
                Err(KalamDbError::TableNotFound(table_id.to_string()))
            }
        }
    }

    #[derive(Debug)]
    struct FixedManifestService {
        entry: Arc<ManifestCacheEntry>,
    }

    #[async_trait]
    impl ManifestService for FixedManifestService {
        fn get_or_load(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
        ) -> Result<Option<Arc<ManifestCacheEntry>>, StorageError> {
            Ok(Some(Arc::clone(&self.entry)))
        }

        async fn get_or_load_async(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
        ) -> Result<Option<Arc<ManifestCacheEntry>>, StorageError> {
            Ok(Some(Arc::clone(&self.entry)))
        }

        fn validate_manifest(&self, _manifest: &Manifest) -> Result<(), StorageError> {
            Ok(())
        }

        fn mark_as_stale(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
        ) -> Result<(), StorageError> {
            Ok(())
        }

        fn rebuild_manifest(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
        ) -> Result<Manifest, StorageError> {
            panic!("rebuild_manifest is unused in PK pruning tests")
        }

        fn mark_pending_write(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
        ) -> Result<(), StorageError> {
            Ok(())
        }

        fn ensure_manifest_initialized(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
        ) -> Result<Manifest, StorageError> {
            panic!("ensure_manifest_initialized is unused in PK pruning tests")
        }

        fn stage_before_flush(
            &self,
            _table_id: &TableId,
            _user_id: Option<&UserId>,
            _manifest: &Manifest,
        ) -> Result<(), StorageError> {
            panic!("stage_before_flush is unused in PK pruning tests")
        }

        fn get_manifest_user_ids(&self, _table_id: &TableId) -> Result<Vec<UserId>, StorageError> {
            Ok(Vec::new())
        }
    }

    #[derive(Debug, Default)]
    struct NoopNotificationService;

    impl NotificationService for NoopNotificationService {
        type Notification = ChangeNotification;

        fn has_subscribers(&self, _user_id: Option<&UserId>, _table_id: &TableId) -> bool {
            false
        }

        fn notify_table_change(
            &self,
            _user_id: Option<UserId>,
            _table_id: TableId,
            _notification: Self::Notification,
        ) {
        }
    }

    #[derive(Debug, Default)]
    struct NoopClusterCoordinator;

    #[async_trait]
    impl ClusterCoordinator for NoopClusterCoordinator {
        async fn is_cluster_mode(&self) -> bool {
            false
        }

        async fn is_meta_leader(&self) -> bool {
            true
        }

        async fn meta_leader_addr(&self) -> Option<String> {
            None
        }

        async fn is_leader_for_user(&self, _user_id: &UserId) -> bool {
            true
        }

        async fn is_leader_for_shared(&self, _table_id: &TableId) -> bool {
            true
        }

        async fn leader_addr_for_user(&self, _user_id: &UserId) -> Option<String> {
            None
        }

        async fn leader_addr_for_shared(&self, _table_id: &TableId) -> Option<String> {
            None
        }
    }

    #[derive(Debug, Default)]
    struct TestCommitSequence;

    impl CommitSequenceSource for TestCommitSequence {
        fn frontier(&self, _group_id: GroupId) -> u64 {
            0
        }

        fn current_committed(&self) -> u64 {
            0
        }

        fn allocate_next(&self) -> u64 {
            1
        }
    }

    fn build_storage_registry(temp_dir: &TempDir) -> Arc<StorageRegistry> {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let storages_provider = Arc::new(StoragesTableProvider::new(backend));
        let base_directory = temp_dir.path().to_string_lossy().into_owned();

        storages_provider
            .create_storage(Storage {
                storage_id: StorageId::local(),
                storage_name: "Local Storage".to_string(),
                description: Some("PK pruning test storage".to_string()),
                storage_type: StorageType::Filesystem,
                base_directory: base_directory.clone(),
                credentials: None,
                config_json: None,
                shared_tables_template: "shared/{namespace}/{tableName}".to_string(),
                user_tables_template: "user/{namespace}/{tableName}/{userId}".to_string(),
                created_at: 1_000,
                updated_at: 1_000,
            })
            .expect("seed local storage");

        Arc::new(StorageRegistry::new(
            storages_provider,
            base_directory,
            Default::default(),
            Default::default(),
        ))
    }

    fn numeric_stats(min: i64, max: i64) -> kalamdb_system::ColumnStats {
        kalamdb_system::ColumnStats::new(
            Some(StoredScalarValue::Int64(Some(min.to_string()))),
            Some(StoredScalarValue::Int64(Some(max.to_string()))),
            Some(0),
        )
    }

    fn create_test_table_def() -> TableDefinition {
        TableDefinition {
            namespace_id: SchemaId::new("test"),
            table_name: TableName::new("users"),
            table_type: TableType::User,
            table_options: kalamdb_commons::schemas::TableOptions::User(Default::default()),
            columns: vec![
                ColumnDefinition::new(
                    1,
                    "id",
                    1,
                    KalamDataType::BigInt,
                    false,
                    true,
                    false,
                    ColumnDefault::None,
                    None,
                ),
                ColumnDefinition::new(
                    2,
                    "name",
                    2,
                    KalamDataType::Text,
                    true,
                    false,
                    false,
                    ColumnDefault::None,
                    None,
                ),
            ],
            next_column_id: 3,
            schema_version: 1,
            table_comment: None,
            scalar_indexes: Vec::new(),
            foreign_keys: Vec::new(),
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        }
    }

    #[tokio::test]
    #[ntest::timeout(2000)]
    async fn manifest_prune_returns_without_opening_parquet() {
        let table_def = Arc::new(create_test_table_def());
        let table_id = TableId::new(table_def.namespace_id.clone(), table_def.table_name.clone());
        let user_id = UserId::from("u_123");
        let schema = table_def.to_arrow_schema().expect("build arrow schema");
        let temp_dir = tempfile::tempdir().expect("create temp dir");
        let storage_registry = build_storage_registry(&temp_dir);
        let storage_cached = storage_registry
            .get_cached(&StorageId::local())
            .expect("lookup storage")
            .expect("local storage exists");

        let parquet_path = storage_cached.get_file_path(
            TableType::User,
            &table_id,
            Some(&user_id),
            "batch-0.parquet",
        );
        fs::create_dir_all(
            Path::new(&parquet_path.full_path).parent().expect("parquet parent exists"),
        )
        .expect("create parquet dir");
        fs::write(&parquet_path.full_path, b"not a parquet file")
            .expect("seed invalid parquet file");

        let mut manifest = Manifest::new(table_id.clone(), Some(user_id.clone()));
        let mut column_stats = HashMap::new();
        column_stats.insert(1, numeric_stats(1, 10));
        manifest.add_segment(SegmentMetadata::with_schema_version(
            "batch-0.parquet".to_string(),
            "batch-0.parquet".to_string(),
            column_stats,
            SeqId::from(1i64),
            SeqId::from(10i64),
            1,
            16,
            1,
        ));

        let manifest_service: Arc<dyn ManifestService> = Arc::new(FixedManifestService {
            entry: Arc::new(ManifestCacheEntry::new(
                manifest,
                None,
                chrono::Utc::now().timestamp_millis(),
                SyncState::InSync,
            )),
        });
        let schema_registry: Arc<dyn SchemaRegistryTrait<Error = KalamDbError>> =
            Arc::new(TestSchemaRegistry {
                table_id: table_id.clone(),
                table_def: Arc::clone(&table_def),
                schema: Arc::clone(&schema),
                storage_id: StorageId::local(),
            });
        let core = TableProviderCore::new(
            table_def,
            Arc::new(TableServices::new(
                schema_registry,
                Arc::new(SystemColumnsService::new(1)),
                Some(storage_registry),
                manifest_service,
                Arc::new(NoopNotificationService),
                Arc::new(NoopClusterCoordinator),
                Arc::new(TestCommitSequence),
                None,
            )),
            "id".to_string(),
            schema,
            HashMap::new(),
        );

        let found = pk_exists_in_cold(&core, Some(&user_id), "999")
            .await
            .expect("manifest-pruned lookup should not open parquet");

        assert!(found.is_none());
    }
}
