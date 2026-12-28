//! Shared table flush implementation
//!
//! Flushes shared table data from RocksDB to a single Parquet file.
//! All rows are written to one file per flush operation.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use kalamdb_commons::{ids::SharedTableRowId, models::TableId, StorageKey};
use kalamdb_filestore::StorageCached;
use kalamdb_store::EntityStore;
use kalamdb_tables::SharedTableIndexedStore;

use super::super::{
    base::{
        helpers, FlushDedupStats, FlushJobResult, FlushMetadata, FlushScopeHint, FlushScopeHook,
        FlushTableMetadata, TableFlush,
    },
    scope_writer::FlushScopeWriter,
};
use super::window::FlushWindow;
use crate::{FlushError, FlushManifestHelper, ManifestService};

/// Shared table flush job
///
/// Flushes shared table data to Parquet files. All rows are written to a single
/// Parquet file per flush operation (no user partitioning like user tables).
pub struct SharedTableFlushJob {
    store: Arc<SharedTableIndexedStore>,
    table_id: Arc<TableId>,
    schema: SchemaRef,
    storage_cached: Arc<StorageCached>,
    manifest_helper: FlushManifestHelper,
    metadata: FlushTableMetadata,
    scan_batch_size: usize,
    scope_hook: Arc<dyn FlushScopeHook>,
    retain_latest_hot: bool,
}

impl SharedTableFlushJob {
    /// Create a new shared table flush job
    pub fn new(
        table_id: Arc<TableId>,
        store: Arc<SharedTableIndexedStore>,
        schema: SchemaRef,
        storage_cached: Arc<StorageCached>,
        manifest_service: Arc<ManifestService>,
        metadata: FlushTableMetadata,
        scan_batch_size: usize,
        scope_hook: Arc<dyn FlushScopeHook>,
    ) -> Self {
        let manifest_helper = FlushManifestHelper::new(manifest_service);

        log::debug!(
            "🌸 [SharedTableFlushJob] Bloom filter columns: {:?}, indexed columns: {} entries",
            metadata.bloom_filter_columns,
            metadata.indexed_columns.len()
        );

        Self {
            store,
            table_id,
            schema,
            storage_cached,
            manifest_helper,
            metadata,
            scan_batch_size: helpers::normalize_scan_batch_size(scan_batch_size),
            scope_hook,
            retain_latest_hot: false,
        }
    }

    /// Keep the current row of each primary key in hot storage.
    pub fn retain_latest_hot(mut self, retain: bool) -> Self {
        self.retain_latest_hot = retain;
        self
    }

    fn scope_writer(&self) -> FlushScopeWriter<'_> {
        FlushScopeWriter::new(
            &self.table_id,
            kalamdb_commons::schemas::TableType::Shared,
            &self.schema,
            &self.storage_cached,
            &self.manifest_helper,
            &self.metadata,
            self.scope_hook.as_ref(),
        )
    }
}

impl TableFlush for SharedTableFlushJob {
    fn execute(&self) -> Result<FlushJobResult, FlushError> {
        let pk = helpers::extract_pk_field_name(&self.schema);
        let mut stats = FlushDedupStats::default();
        let mut window = FlushWindow::default();
        let partition = self.store.partition();
        for item in self.store.backend().scan(&partition, None, None, None)? {
            let (key, bytes) = item?;
            let version =
                SharedTableRowId::from_storage_key(&key).map_err(FlushError::SerializationError)?;
            window.push(&self.store, &version, version, &bytes, &pk, &mut stats)?;
        }
        let result = window.finish(
            &self.store,
            std::convert::identity,
            &self.scope_writer(),
            None,
            &pk,
            self.retain_latest_hot,
            self.scan_batch_size,
            &mut stats,
        )?;
        stats.log_summary(&self.table_id.to_string());
        Ok(FlushJobResult {
            rows_flushed: result.as_ref().map_or(0, |file| file.rows_count),
            scope_hints: result.iter().map(|_| FlushScopeHint::Shared).collect(),
            parquet_files: result.into_iter().map(|file| file.destination_path).collect(),
            metadata: FlushMetadata::shared_table(),
        })
    }

    fn table_identifier(&self) -> String {
        self.table_id.full_name()
    }
}
