//! User table flush implementation
//!
//! Flushes user table data from RocksDB to Parquet files, grouping by UserId.
//! Each user's data is written to a separate Parquet file for RLS isolation.

use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use kalamdb_commons::{
    ids::UserTableRowId,
    models::{TableId, UserId},
    schemas::TableType,
    StorageKey,
};
use kalamdb_filestore::StorageCached;
use kalamdb_store::entity_store::EntityStore;
use kalamdb_tables::UserTableIndexedStore;

use super::super::{
    base::{
        helpers, FlushDedupStats, FlushJobResult, FlushMetadata, FlushScopeHint, FlushScopeHook,
        FlushTableMetadata, TableFlush,
    },
    scope_writer::FlushScopeWriter,
};
use super::window::FlushWindow;
use crate::{FlushError, FlushManifestHelper, ManifestService};

/// User table flush job
///
/// Flushes user table data to Parquet files. Each user's data is written to a
/// separate Parquet file for RLS isolation. Uses Bloom filters on primary key columns
/// columns for efficient query pruning.
pub struct UserTableFlushJob {
    store: Arc<UserTableIndexedStore>,
    table_id: Arc<TableId>,
    schema: SchemaRef,
    storage_cached: Arc<StorageCached>,
    manifest_helper: FlushManifestHelper,
    metadata: FlushTableMetadata,
    scan_batch_size: usize,
    scope_hook: Arc<dyn FlushScopeHook>,
    retain_latest_hot: bool,
}

impl UserTableFlushJob {
    /// Create a new user table flush job
    pub fn new(
        table_id: Arc<TableId>,
        store: Arc<UserTableIndexedStore>,
        schema: SchemaRef,
        storage_cached: Arc<StorageCached>,
        manifest_service: Arc<ManifestService>,
        metadata: FlushTableMetadata,
        scan_batch_size: usize,
        scope_hook: Arc<dyn FlushScopeHook>,
    ) -> Self {
        let manifest_helper = FlushManifestHelper::new(manifest_service);

        log::debug!("🌸 Bloom filters enabled for columns: {:?}", metadata.bloom_filter_columns);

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
            TableType::User,
            &self.schema,
            &self.storage_cached,
            &self.manifest_helper,
            &self.metadata,
            self.scope_hook.as_ref(),
        )
    }
}

impl TableFlush for UserTableFlushJob {
    fn execute(&self) -> Result<FlushJobResult, FlushError> {
        let pk = helpers::extract_pk_field_name(&self.schema);
        let mut stats = FlushDedupStats::default();
        let mut parquet_files = Vec::new();
        let mut scope_hints = Vec::new();
        let mut total_rows_flushed = 0;
        let mut error_messages = Vec::new();
        let mut staging_errors = Vec::new();
        let writer = self.scope_writer();
        let mut finish_user =
            |user: UserId, window: FlushWindow, stats: &mut FlushDedupStats| match window.finish(
                &self.store,
                |version| UserTableRowId::new(user.clone(), version),
                &writer,
                Some(&user),
                &pk,
                self.retain_latest_hot,
                self.scan_batch_size,
                stats,
            ) {
                Ok(Some(file)) => {
                    total_rows_flushed += file.rows_count;
                    parquet_files.push(file.destination_path);
                    scope_hints.push(FlushScopeHint::User(user));
                },
                Ok(None) => {},
                Err(err) => {
                    error_messages.push(format!("Failed to flush user {}: {err}", user.as_str()))
                },
            };

        // The snapshot is ordered by (user, version). Finish each user's file
        // and release its winner map before staging the next user's payloads.
        let partition = self.store.partition();
        let mut current: Option<UserId> = None;
        let mut window = FlushWindow::default();
        let mut skip_user = false;
        for item in self.store.backend().scan(&partition, None, None, None)? {
            let (key, bytes) = item?;
            let id =
                UserTableRowId::from_storage_key(&key).map_err(FlushError::SerializationError)?;
            if current.as_ref() != Some(id.user_id()) {
                if let Some(user) = current.replace(id.user_id().clone()) {
                    if skip_user {
                        window = FlushWindow::default();
                    } else {
                        finish_user(user, std::mem::take(&mut window), &mut stats);
                    }
                }
                skip_user = false;
            }
            if skip_user {
                continue;
            }
            if let Err(err) = window.push(&self.store, &id, id.version(), &bytes, &pk, &mut stats) {
                let user = id.user_id().clone();
                staging_errors.push(format!("Failed to flush user {}: {err}", user.as_str()));
                if let Err(mark_err) = writer.mark_pending(Some(&user)) {
                    log::error!(
                        "Could not requeue failed flush for user {}: {mark_err}",
                        user.as_str()
                    );
                }
                window = FlushWindow::default();
                skip_user = true;
            }
        }
        if let Some(user) = current {
            if !skip_user {
                finish_user(user, window, &mut stats);
            }
        }
        error_messages.extend(staging_errors);
        let users_count = scope_hints.len();
        stats.log_summary(&self.table_id.to_string());
        if total_rows_flushed == 0 && error_messages.is_empty() {
            log::debug!(
                "⚠️  No rows to flush for user table={} (empty table or all deleted)",
                self.table_id
            );
            return Ok(FlushJobResult {
                rows_flushed: 0,
                parquet_files: vec![],
                scope_hints: vec![],
                metadata: FlushMetadata::user_table(0, vec![]),
            });
        }

        // If any user flush failed, treat entire job as failed
        if !error_messages.is_empty() {
            let summary = format!(
                "One or more user partitions failed to flush ({} errors). Rows flushed before \
                 failure: {}. First error: {}",
                error_messages.len(),
                total_rows_flushed,
                error_messages.first().cloned().unwrap_or_else(|| "unknown error".to_string())
            );
            log::error!("❌ User table flush failed: table={} — {}", self.table_id, summary);
            return Err(FlushError::Other(summary));
        }

        log::debug!(
            "✅ User table flush completed: table={}, rows_flushed={}, users_count={}, \
             parquet_files={}",
            self.table_id,
            total_rows_flushed,
            users_count,
            parquet_files.len()
        );

        Ok(FlushJobResult {
            rows_flushed: total_rows_flushed,
            parquet_files,
            scope_hints,
            metadata: FlushMetadata::user_table(users_count, error_messages),
        })
    }

    fn table_identifier(&self) -> String {
        self.table_id.full_name()
    }
}
