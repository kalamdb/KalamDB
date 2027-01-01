use std::sync::Arc;

use datafusion::arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use kalamdb_commons::{ids::VersionId, schemas::TableType, TableId, UserId};
use kalamdb_filestore::StorageCached;

use super::base::{helpers, FlushScopeHook, FlushTableMetadata};
use crate::{
    compaction::merge_column_stats, error::FlushResultExt, flush_helper::TombstoneColdMask,
    FlushError, FlushManifestHelper, Result,
};

pub(crate) struct FlushScopeWriteResult {
    pub rows_count: usize,
    pub destination_path: String,
}

pub(crate) struct FlushScopeWriter<'a> {
    table_id: &'a TableId,
    table_type: TableType,
    schema: &'a SchemaRef,
    storage_cached: &'a Arc<StorageCached>,
    manifest_helper: &'a FlushManifestHelper,
    metadata: &'a FlushTableMetadata,
    scope_hook: &'a dyn FlushScopeHook,
}

impl<'a> FlushScopeWriter<'a> {
    pub(crate) fn new(
        table_id: &'a TableId,
        table_type: TableType,
        schema: &'a SchemaRef,
        storage_cached: &'a Arc<StorageCached>,
        manifest_helper: &'a FlushManifestHelper,
        metadata: &'a FlushTableMetadata,
        scope_hook: &'a dyn FlushScopeHook,
    ) -> Self {
        Self {
            table_id,
            table_type,
            schema,
            storage_cached,
            manifest_helper,
            metadata,
            scope_hook,
        }
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        self.schema
    }

    pub(crate) fn cold_mask(&self, user_id: Option<&UserId>, pk: &str) -> TombstoneColdMask {
        let column = TombstoneColdMask::pk_column_id(&self.metadata.indexed_columns, pk);
        self.manifest_helper.cold_mask(self.table_id, user_id, column)
    }

    pub(crate) fn note_retained_hot(&self, user_id: Option<&UserId>) {
        if let Err(err) = self.manifest_helper.note_retained_hot(self.table_id, user_id) {
            log::warn!("Failed to restart flush interval for {}: {err}", self.table_id);
        }
    }

    pub(crate) fn mark_pending(&self, user_id: Option<&UserId>) -> Result<()> {
        self.manifest_helper.mark_pending(self.table_id, user_id)
    }

    pub(crate) fn write_scope(
        &self,
        user_id: Option<&UserId>,
        rows_count: usize,
        min_version: VersionId,
        max_version: VersionId,
        batches: impl Iterator<Item = Result<RecordBatch>>,
        before_publish: impl FnOnce() -> Result<()>,
    ) -> Result<FlushScopeWriteResult> {
        if let Some(user_id) = user_id {
            let storage_path = self
                .storage_cached
                .get_relative_path(self.table_type, self.table_id, Some(user_id))
                .full_path;

            if !storage_path.contains(user_id.as_str()) {
                log::error!(
                    "🚨 RLS VIOLATION: Flush storage path does NOT contain user_id! user={}, \
                     path={}",
                    user_id.as_str(),
                    storage_path
                );
                return Err(FlushError::Other(format!(
                    "RLS violation: flush path missing user_id isolation for user {}",
                    user_id.as_str()
                )));
            }
        }

        let mut column_stats = Default::default();
        let batches = batches.inspect(|result| {
            if let Ok(batch) = result {
                merge_column_stats(
                    &mut column_stats,
                    FlushManifestHelper::extract_column_stats(
                        batch,
                        &self.metadata.indexed_columns,
                    ),
                );
            }
        });
        let mut row_count = rows_count as u64;
        let planted_drop =
            kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::DROP_ROW_ON_FLUSH);
        let mut batches = Some(batches);
        let mut dropped_batches = Vec::new();
        if planted_drop {
            let mut collected = Vec::new();
            for batch in batches.take().expect("flush batches iterator") {
                collected.push(batch?);
            }
            let (kept, kept_rows) = drop_last_flush_row(collected, rows_count);
            row_count = kept_rows as u64;
            dropped_batches = kept;
        }
        let schema_version = helpers::get_schema_version(self.metadata, self.table_id);

        let (batch_filename, temp_filename) =
            self.manifest_helper.with_flush_scope_lock(self.table_id, user_id, || {
                self.manifest_helper.mark_syncing(self.table_id, user_id)?;
                self.manifest_helper.reserve_flush_batch(
                    self.table_id,
                    user_id,
                    min_version,
                    max_version,
                    schema_version,
                )
            })?;

        let temp_path = self
            .storage_cached
            .get_file_path(self.table_type, self.table_id, user_id, &temp_filename)
            .full_path;
        let destination_path = self
            .storage_cached
            .get_file_path(self.table_type, self.table_id, user_id, &batch_filename)
            .full_path;

        log::debug!("📝 [ATOMIC] Writing Parquet to temp path: {}, rows={}", temp_path, rows_count);
        let parquet_write = if planted_drop {
            self.storage_cached.write_ordered_parquet_sync(
                self.table_type,
                self.table_id,
                user_id,
                &temp_filename,
                self.schema.clone(),
                dropped_batches.into_iter().map(Ok),
                row_count,
                Some(self.metadata.bloom_filter_columns.clone()),
                self.metadata.compression,
            )
        } else {
            self.storage_cached.write_ordered_parquet_sync(
                self.table_type,
                self.table_id,
                user_id,
                &temp_filename,
                self.schema.clone(),
                batches.take().expect("flush batches iterator"),
                row_count,
                Some(self.metadata.bloom_filter_columns.clone()),
                self.metadata.compression,
            )
        };
        let result = match parquet_write {
            Ok(result) => result,
            Err(error) => {
                self.abandon_failed_upload(
                    user_id,
                    &temp_filename,
                    &batch_filename,
                    min_version,
                    max_version,
                    schema_version,
                );
                return Err(error);
            },
        };

        if let Err(error) = before_publish() {
            self.abandon_failed_upload(
                user_id,
                &temp_filename,
                &batch_filename,
                min_version,
                max_version,
                schema_version,
            );
            return Err(error);
        }

        log::debug!("📝 [ATOMIC] Renaming {} -> {}", temp_path, destination_path);
        if let Err(error) = self
            .storage_cached
            .publish_parquet_sync(
                self.table_type,
                self.table_id,
                user_id,
                &temp_filename,
                &batch_filename,
            )
            .into_flush_error("Failed to rename Parquet file to final location")
        {
            self.abandon_failed_upload(
                user_id,
                &temp_filename,
                &batch_filename,
                min_version,
                max_version,
                schema_version,
            );
            return Err(error);
        }

        self.manifest_helper.with_flush_scope_lock(self.table_id, user_id, || {
            self.manifest_helper.update_manifest_after_flush_with_stats_in_locked_scope(
                self.table_id,
                user_id,
                batch_filename,
                min_version,
                max_version,
                column_stats,
                row_count,
                result.size_bytes,
                schema_version,
            )
        })?;

        match (self.table_type, user_id) {
            (TableType::User, Some(_)) | (TableType::Shared, None) => {},
            (table_type, user_id) => {
                return Err(FlushError::InvalidOperation(format!(
                    "invalid flush scope: table_type={:?}, user_id={:?}",
                    table_type,
                    user_id.map(UserId::as_str)
                )));
            },
        }

        // Vector publication and other scope hooks can touch cold storage. They run after the
        // manifest publication lock is released so ordinary pending-write registration does not
        // wait on that work.
        self.scope_hook.after_scope_write(
            self.table_type,
            self.table_id,
            user_id,
            self.schema,
            self.storage_cached,
        )?;

        Ok(FlushScopeWriteResult {
            rows_count,
            destination_path,
        })
    }

    fn abandon_failed_upload(
        &self,
        user_id: Option<&UserId>,
        temp_filename: &str,
        batch_filename: &str,
        min_version: VersionId,
        max_version: VersionId,
        schema_version: u32,
    ) {
        if let Err(error) =
            self.storage_cached
                .delete_sync(self.table_type, self.table_id, user_id, temp_filename)
        {
            log::warn!("failed to delete flush temp file {temp_filename}: {error}");
        }
        if let Err(error) =
            self.manifest_helper.with_flush_scope_lock(self.table_id, user_id, || {
                self.manifest_helper.abandon_reserved_batch(
                    self.table_id,
                    user_id,
                    batch_filename,
                    min_version,
                    max_version,
                    schema_version,
                );
                Ok(())
            })
        {
            log::warn!("failed to abandon reserved flush segment {batch_filename}: {error}");
        }
    }
}

fn drop_last_flush_row(
    mut batches: Vec<RecordBatch>,
    rows_count: usize,
) -> (Vec<RecordBatch>, usize) {
    while let Some(last) = batches.last() {
        if last.num_rows() == 0 {
            batches.pop();
            continue;
        }
        let sliced = last.slice(0, last.num_rows() - 1);
        if sliced.num_rows() == 0 {
            batches.pop();
        } else {
            let last_index = batches.len() - 1;
            batches[last_index] = sliced;
        }
        return (batches, rows_count.saturating_sub(1));
    }
    (batches, rows_count)
}
