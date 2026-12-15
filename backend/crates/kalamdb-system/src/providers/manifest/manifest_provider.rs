//! System.manifest table provider
//!
//! This module provides a DataFusion TableProvider implementation for the system.manifest table.
//! Exposes manifest cache entries as a queryable system table.

use std::sync::{Arc, RwLock};

use datafusion::{arrow::array::RecordBatch, logical_expr::Expr, scalar::ScalarValue};
use kalamdb_commons::{
    models::rows::{Row, SystemTableRow},
    ManifestId, StorageKey, SystemTable, TableId,
};
use kalamdb_store::{entity_store::EntityStore, IndexedEntityStore, StorageBackend, StorageError};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    create_manifest_indexes, manifest_arrow_schema, manifest_table_definition, Manifest, SyncState,
};
use crate::{
    error::{SystemError, SystemResultExt},
    providers::{
        base::extract_filter_value, keyed_provider::KeyedTableProvider,
        manifest::ManifestCacheEntry,
    },
    system_row_mapper::{model_to_system_row, system_row_to_model},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ManifestStorageRow {
    cache_key: String,
    namespace_id: String,
    table_name: String,
    scope: String,
    etag: Option<String>,
    last_refreshed: i64,
    last_accessed: i64,
    in_memory: bool,
    sync_state: String,
    manifest_json: Value,
}

/// Callback type for checking if a cache key is in process memory.
pub type InMemoryChecker = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// System.manifest table provider using IndexedEntityStore architecture
pub struct ManifestTableProvider {
    sql: KeyedTableProvider<ManifestId, SystemTableRow>,
    /// Optional callback to check if a cache key is in process memory (injected from kalamdb-core)
    in_memory_checker: Arc<RwLock<Option<InMemoryChecker>>>,
}

impl Clone for ManifestTableProvider {
    fn clone(&self) -> Self {
        Self {
            sql: self.sql.clone(),
            in_memory_checker: Arc::clone(&self.in_memory_checker),
        }
    }
}

impl std::fmt::Debug for ManifestTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManifestTableProvider").finish_non_exhaustive()
    }
}

impl ManifestTableProvider {
    /// Create a new manifest table provider with indexes
    ///
    /// # Arguments
    /// * `backend` - Storage backend (RocksDB or mock)
    ///
    /// # Returns
    /// A new ManifestTableProvider instance
    pub fn new(backend: Arc<dyn StorageBackend>) -> Self {
        let store = IndexedEntityStore::new(
            backend,
            crate::SystemTable::Manifest.column_family_name().expect("Manifest is a table"),
            create_manifest_indexes(),
        );

        let in_memory_checker = Arc::new(RwLock::new(None));
        let checker = Arc::clone(&in_memory_checker);
        let mut sql = KeyedTableProvider::from_stored_rows(
            store,
            manifest_table_definition(),
            SystemTable::Manifest.table_id(),
            SystemTable::Manifest.table_name(),
            "cache_key",
            |value| Some(ManifestId::from(value)),
        );
        sql.set_custom_scan(Arc::new(move |store, filters, limit| {
            manifest_filtered_scan(store, checker.as_ref(), filters, limit)
        }));

        Self {
            sql,
            in_memory_checker,
        }
    }

    /// Get a typed manifest cache entry by key.
    pub fn get_cache_entry(
        &self,
        manifest_id: &ManifestId,
    ) -> Result<Option<ManifestCacheEntry>, StorageError> {
        let row = self.sql.store().get(manifest_id)?;
        row.map(|value| Self::decode_manifest_row(&value).map_err(Self::to_storage_error))
            .transpose()
    }

    /// Async typed get by key.
    pub async fn get_cache_entry_async(
        &self,
        manifest_id: &ManifestId,
    ) -> Result<Option<ManifestCacheEntry>, StorageError> {
        let row = self.sql.store().get_async(manifest_id.clone()).await?;
        row.map(|value| Self::decode_manifest_row(&value).map_err(Self::to_storage_error))
            .transpose()
    }

    /// Set the in-memory checker callback.
    ///
    /// This callback is injected from kalamdb-core to check if a cache key
    /// is currently in the ManifestService process memory cache.
    pub fn set_in_memory_checker(&self, checker: InMemoryChecker) {
        if let Ok(mut guard) = self.in_memory_checker.write() {
            *guard = Some(checker);
        }
    }

    /// Insert/replace a typed manifest cache entry.
    pub fn put_cache_entry(
        &self,
        manifest_id: &ManifestId,
        entry: &ManifestCacheEntry,
    ) -> Result<(), StorageError> {
        let row = Self::encode_manifest_row(entry).map_err(Self::to_storage_error)?;
        self.sql.store().insert(manifest_id, &row)
    }

    /// Update with old and new typed entries (for index maintenance correctness).
    pub fn update_cache_entry_with_old(
        &self,
        manifest_id: &ManifestId,
        old_entry: &ManifestCacheEntry,
        new_entry: &ManifestCacheEntry,
    ) -> Result<(), StorageError> {
        // The pending-write index only reads sync_state. update_with_old uses
        // this row exclusively to extract old index keys, never for storage.
        let old_row = SystemTableRow {
            fields: Row::from_vec(vec![(
                "sync_state".to_owned(),
                ScalarValue::Utf8(Some(old_entry.sync_state.to_string())),
            )]),
        };
        let new_row = Self::encode_manifest_row(new_entry).map_err(Self::to_storage_error)?;
        self.sql.store().update_with_old(manifest_id, Some(&old_row), &new_row)
    }

    pub fn delete_cache_entry(&self, manifest_id: &ManifestId) -> Result<(), StorageError> {
        self.sql.store().delete(manifest_id)
    }

    pub async fn delete_cache_entry_async(
        &self,
        manifest_id: &ManifestId,
    ) -> Result<(), StorageError> {
        self.sql.store().delete_async(manifest_id.clone()).await
    }

    pub fn count_entries(&self) -> Result<usize, StorageError> {
        self.sql.store().count_all()
    }

    pub fn scan_manifest_entries(
        &self,
        limit: usize,
    ) -> Result<Vec<(ManifestId, ManifestCacheEntry)>, StorageError> {
        let rows = self.sql.store().scan_all_typed(Some(limit), None, None)?;
        rows.into_iter()
            .map(|(key, row)| {
                Self::decode_manifest_row(&row)
                    .map(|entry| (key, entry))
                    .map_err(Self::to_storage_error)
            })
            .collect()
    }

    pub fn scan_manifest_ids_with_raw_prefix(
        &self,
        prefix: &[u8],
        start_key: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<ManifestId>, StorageError> {
        self.sql.store().scan_keys_with_raw_prefix(prefix, start_key, limit)
    }

    pub fn delete_manifest_ids_batch(&self, ids: &[ManifestId]) -> Result<(), StorageError> {
        self.sql.store().delete_batch(ids)
    }

    /// Scan all manifest cache entries and return as RecordBatch.
    pub fn scan_to_record_batch(&self) -> Result<RecordBatch, SystemError> {
        manifest_filtered_scan(self.sql.store(), self.in_memory_checker.as_ref(), &[], None)
    }

    /// Iterator over pending manifest IDs (from the pending-write index).
    pub fn pending_manifest_ids_iter(
        &self,
        prefix: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Box<dyn Iterator<Item = Result<ManifestId, SystemError>> + Send + '_>, SystemError>
    {
        let iter = self
            .sql
            .store()
            .scan_index_keys_iter(0, prefix, limit)
            .map_err(|e| SystemError::Storage(e.to_string()))?;

        let mapped = iter.map(|res| res.map_err(|e| SystemError::Storage(e.to_string())));
        Ok(Box::new(mapped))
    }

    /// Return all pending manifest IDs (collected).
    pub fn pending_manifest_ids(&self) -> Result<Vec<ManifestId>, SystemError> {
        let iter = self.pending_manifest_ids_iter(None, None)?;
        let mut results = Vec::new();
        for item in iter {
            results.push(item?);
        }

        Ok(results)
    }

    /// Return pending manifest IDs for a specific table.
    pub fn pending_manifest_ids_for_table(
        &self,
        table_id: &TableId,
    ) -> Result<Vec<ManifestId>, SystemError> {
        let prefix_bytes = ManifestId::table_prefix(table_id);
        let iter = self.pending_manifest_ids_iter(Some(&prefix_bytes), None)?;
        let mut results = Vec::new();
        for item in iter {
            results.push(item?);
        }

        Ok(results)
    }

    /// Check if a specific manifest is pending (by key).
    pub fn pending_exists(&self, manifest_id: &ManifestId) -> Result<bool, SystemError> {
        let prefix_bytes = manifest_id.storage_key();
        self.sql
            .store()
            .exists_by_index(0, &prefix_bytes)
            .map_err(|e| SystemError::Storage(e.to_string()))
    }

    /// Count pending manifests via index scan.
    pub fn pending_count(&self) -> Result<usize, SystemError> {
        let iter = self.pending_manifest_ids_iter(None, None)?;
        let mut count = 0usize;
        for item in iter {
            item?;
            count += 1;
        }

        Ok(count)
    }

    fn encode_manifest_row(entry: &ManifestCacheEntry) -> Result<SystemTableRow, SystemError> {
        let manifest_id =
            ManifestId::new(entry.manifest.table_id.clone(), entry.manifest.user_id.clone());
        let last_refreshed = entry.last_refreshed_millis();
        let storage_row = ManifestStorageRow {
            cache_key: manifest_id.as_str().to_string(),
            namespace_id: entry.manifest.table_id.namespace_id().as_str().to_string(),
            table_name: entry.manifest.table_id.table_name().as_str().to_string(),
            scope: manifest_id.scope_str().to_string(),
            etag: entry.etag.clone(),
            last_refreshed,
            last_accessed: last_refreshed,
            in_memory: false,
            sync_state: entry.sync_state.to_string(),
            manifest_json: serde_json::to_value(&entry.manifest).map_err(|error| {
                SystemError::SerializationError(format!("manifest serialize failed: {error}"))
            })?,
        };

        model_to_system_row(&storage_row, &manifest_table_definition())
    }

    fn decode_manifest_row(row: &SystemTableRow) -> Result<ManifestCacheEntry, SystemError> {
        let storage_row: ManifestStorageRow =
            system_row_to_model(row, &manifest_table_definition())?;

        let manifest: Manifest =
            serde_json::from_value(storage_row.manifest_json).map_err(|error| {
                SystemError::SerializationError(format!("manifest deserialize failed: {error}"))
            })?;

        let sync_state = match storage_row.sync_state.as_str() {
            "in_sync" => SyncState::InSync,
            "pending_write" => SyncState::PendingWrite,
            "syncing" => SyncState::Syncing,
            "stale" => SyncState::Stale,
            "error" => SyncState::Error,
            value => {
                return Err(SystemError::SerializationError(format!(
                    "invalid sync_state value: {value}"
                )));
            },
        };

        Ok(ManifestCacheEntry::new(
            manifest,
            storage_row.etag,
            storage_row.last_refreshed,
            sync_state,
        ))
    }

    fn to_storage_error(err: SystemError) -> StorageError {
        StorageError::SerializationError(err.to_string())
    }
}

fn manifest_in_memory(checker: &RwLock<Option<InMemoryChecker>>, cache_key: &str) -> bool {
    if let Ok(guard) = checker.read() {
        if let Some(check) = guard.as_ref() {
            return check(cache_key);
        }
    }
    false
}

fn scan_manifest_entries(
    store: &IndexedEntityStore<ManifestId, SystemTableRow>,
    limit: Option<usize>,
) -> Result<Vec<(ManifestId, ManifestCacheEntry)>, SystemError> {
    let iter = store
        .scan_iterator(None, None)
        .map_err(|e| SystemError::Storage(e.to_string()))?;

    let mut entries = Vec::with_capacity(limit.unwrap_or(256));
    for (count, row) in iter.enumerate() {
        if limit.is_some_and(|lim| count >= lim) {
            break;
        }
        let (key, raw_row) = row.map_err(|e| SystemError::Storage(e.to_string()))?;
        let entry = ManifestTableProvider::decode_manifest_row(&raw_row)?;
        entries.push((key, entry));
    }
    Ok(entries)
}

fn build_manifest_batch(
    checker: &RwLock<Option<InMemoryChecker>>,
    entries: Vec<(ManifestId, ManifestCacheEntry)>,
) -> Result<RecordBatch, SystemError> {
    crate::build_record_batch!(
        schema: manifest_arrow_schema(),
        entries: entries,
        columns: [
            cache_keys => OptionalString(|entry| Some(entry.0.as_str())),
            namespace_ids => OptionalString(|entry| Some(entry.0.table_id().namespace_id().as_str())),
            table_names => OptionalString(|entry| Some(entry.0.table_id().table_name().as_str())),
            scopes => OptionalString(|entry| Some(entry.0.scope_str())),
            etags => OptionalString(|entry| entry.1.etag.as_deref()),
            last_refreshed_vals => Timestamp(|entry| Some(entry.1.last_refreshed_millis())),
            // last_accessed currently follows last_refreshed; the memory layer does not persist access timestamps.
            last_accessed_vals => Timestamp(|entry| Some(entry.1.last_refreshed_millis())),
            in_memory_vals => OptionalBoolean(|entry| Some(manifest_in_memory(checker, &entry.0.as_str()))),
            sync_states => OptionalString(|entry| Some(entry.1.sync_state.to_string())),
            manifest_jsons => OptionalString(|entry| Some(entry.1.manifest_json()))
        ]
    )
    .into_arrow_error("Failed to create RecordBatch")
}

fn manifest_filtered_scan(
    store: &IndexedEntityStore<ManifestId, SystemTableRow>,
    checker: &RwLock<Option<InMemoryChecker>>,
    filters: &[Expr],
    limit: Option<usize>,
) -> Result<RecordBatch, SystemError> {
    if let Some(cache_key_str) = extract_filter_value(filters, "cache_key") {
        let manifest_id = ManifestId::from(cache_key_str.as_str());
        if let Some(row) = store.get(&manifest_id)? {
            let entry = ManifestTableProvider::decode_manifest_row(&row)?;
            return build_manifest_batch(checker, vec![(manifest_id, entry)]);
        }
        return Ok(RecordBatch::new_empty(manifest_arrow_schema()));
    }

    let entries = scan_manifest_entries(store, limit)?;
    build_manifest_batch(checker, entries)
}

crate::impl_keyed_table_provider!(ManifestTableProvider);

#[cfg(test)]
mod tests {
    use kalamdb_commons::{datatypes::KalamDataType, SchemaId, TableId, TableName};
    use kalamdb_store::{entity_store::EntityStore, test_utils::InMemoryBackend};

    use super::*;
    use crate::providers::manifest::{Manifest, ManifestCacheEntry, SyncState};

    #[test]
    fn test_manifest_json_column_remains_json_typed() {
        let table_definition = manifest_table_definition();
        let manifest_json = table_definition
            .columns
            .iter()
            .find(|column| column.column_name == "manifest_json")
            .expect("manifest_json column exists");

        assert_eq!(manifest_json.data_type(), KalamDataType::Json);
    }

    #[tokio::test]
    async fn test_empty_manifest_table() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let provider = ManifestTableProvider::new(backend);

        let batch = provider.scan_to_record_batch().unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.num_columns(), 10); // Updated column count
    }

    #[tokio::test]
    async fn test_manifest_table_with_entries() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let provider = ManifestTableProvider::new(backend.clone());

        // Insert test entries directly via store
        let table_id = TableId::new(SchemaId::new("ns1"), TableName::new("tbl1"));
        let manifest = Manifest::new(table_id, None);
        let entry =
            ManifestCacheEntry::new(manifest, Some("etag123".to_string()), 1000, SyncState::InSync);

        let key = ManifestId::from("ns1:tbl1:shared");
        let row = ManifestTableProvider::encode_manifest_row(&entry).unwrap();
        provider.sql.store().put(&key, &row).unwrap();

        let batch = provider.scan_to_record_batch().unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 10);

        // Verify column names match schema
        let schema = batch.schema();
        assert_eq!(schema.field(0).name(), "cache_key");
        assert_eq!(schema.field(1).name(), "namespace_id");
        assert_eq!(schema.field(2).name(), "table_name");
        assert_eq!(schema.field(3).name(), "scope");
        assert_eq!(schema.field(4).name(), "etag");
        assert_eq!(schema.field(7).name(), "in_memory");
        assert_eq!(schema.field(9).name(), "manifest_json");
    }
}
