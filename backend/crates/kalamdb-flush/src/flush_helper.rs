//! Flush Helper for Manifest Operations
//!
//! Centralizes manifest-related logic used during flush operations to eliminate
//! code duplication between user and shared table flush implementations.

use std::{collections::HashMap, sync::Arc};

use datafusion::arrow::{array::*, compute, record_batch::RecordBatch};
use kalamdb_commons::{
    arrow_utils::compute_min_max,
    constants::SystemColumnNames,
    ids::{SeqId, VersionId},
    PkBucketKey, TableId, UserId,
};
use kalamdb_store::StorageError;
use kalamdb_system::{ColumnStats, Manifest, ManifestCacheEntry, SegmentMetadata, SegmentStatus};
use kalamdb_tables::manifest::ManifestAccessPlanner;

use super::ManifestService;
use crate::error::FlushError;

/// Helper for manifest operations during flush
pub struct FlushManifestHelper {
    manifest_service: Arc<ManifestService>,
}

impl FlushManifestHelper {
    /// Create a new FlushManifestHelper
    pub fn new(manifest_service: Arc<ManifestService>) -> Self {
        Self { manifest_service }
    }

    /// Generate temp filename for atomic writes
    ///
    /// Returns the temp filename (e.g., "batch-5.parquet.tmp")
    /// Delegates to kalamdb_filestore::PathResolver for consistency.
    #[inline]
    pub fn generate_temp_filename(batch_number: u64) -> String {
        kalamdb_filestore::StorageCached::temp_batch_filename(batch_number)
    }

    /// Generate batch filename from batch number
    /// Delegates to kalamdb_filestore::PathResolver for consistency.
    #[inline]
    pub fn generate_batch_filename(batch_number: u64) -> String {
        kalamdb_filestore::StorageCached::batch_filename(batch_number)
    }

    /// Restart the interval clock after superseded hot versions were dropped.
    pub fn note_retained_hot(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
    ) -> Result<(), FlushError> {
        self.manifest_service.note_retained_hot_window(table_id, user_id).map_err(|e| {
            FlushError::Other(format!("Failed to restart flush interval for {}: {}", table_id, e))
        })
    }

    /// Mark manifest cache entry as syncing (flush in progress)
    ///
    /// This is called BEFORE writing Parquet to temp location.
    /// If the server crashes during the write, on restart:
    /// - Manifest with Syncing state indicates incomplete flush
    /// - Temp files (.parquet.tmp) can be cleaned up
    /// - Data remains safely in RocksDB
    pub fn mark_syncing(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
    ) -> Result<(), FlushError> {
        self.manifest_service
            .mark_syncing_in_locked_scope(table_id, user_id)
            .map_err(|e| {
                FlushError::Other(format!(
                    "Failed to mark manifest as syncing for {}: {}",
                    table_id, e
                ))
            })
    }

    /// Get next batch number for a table/scope by reading manifest
    ///
    /// Returns 0 if no manifest exists (first batch)
    pub fn get_next_batch_number(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
    ) -> Result<u64, FlushError> {
        let Some(entry) = self.manifest_service.get_or_load(table_id, user_id)? else {
            return Ok(0);
        };
        if entry.manifest.segments.is_empty() {
            return Ok(0);
        }
        entry.manifest.last_sequence_number.checked_add(1).ok_or_else(|| {
            FlushError::InvalidOperation(format!("batch number exhausted for {table_id}"))
        })
    }

    pub(crate) fn mark_pending(&self, table: &TableId, user: Option<&UserId>) -> crate::Result<()> {
        self.manifest_service.mark_pending_write(table, user)?;
        Ok(())
    }

    /// Decide which hot tombstones still mask a cold segment.
    ///
    /// A load failure keeps every tombstone. An empty or missing manifest means nothing
    /// cold exists, so every tombstone can leave hot storage.
    pub fn cold_mask(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
        pk_column_id: Option<u64>,
    ) -> TombstoneColdMask {
        let Some(pk_column_id) = pk_column_id else {
            return TombstoneColdMask::preserve_all();
        };
        match self.manifest_service.get_or_load(table_id, user_id) {
            Ok(Some(entry)) => TombstoneColdMask::from_manifest(pk_column_id, entry),
            Ok(None) => TombstoneColdMask::drop_all(),
            Err(_) => TombstoneColdMask::preserve_all(),
        }
    }

    pub fn with_flush_scope_lock<T, F>(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
        f: F,
    ) -> Result<T, FlushError>
    where
        F: FnOnce() -> Result<T, FlushError>,
    {
        self.manifest_service
            .with_flush_scope_lock(table_id, user_id, || {
                f().map_err(|err| StorageError::Other(err.to_string()))
            })
            .map_err(|e| {
                FlushError::Other(format!(
                    "Failed to run locked flush scope for {} (user_id={:?}): {}",
                    table_id,
                    user_id.map(UserId::as_str),
                    e
                ))
            })
    }

    /// Extract min/max `_version` values from RecordBatch.
    ///
    /// Returns `(min_version, max_version)`. Empty or missing column yields zero
    /// placeholders for SegmentMetadata until that type migrates off SeqId.
    pub fn extract_version_range(batch: &RecordBatch) -> (VersionId, VersionId) {
        let version_column = batch
            .column_by_name(SystemColumnNames::VERSION)
            .and_then(|col| col.as_any().downcast_ref::<Int64Array>());

        if let Some(version_arr) = version_column {
            let min = compute::min(version_arr).unwrap_or(0);
            let max = compute::max(version_arr).unwrap_or(0);
            (
                VersionId::try_from_i64(min)
                    .unwrap_or_else(|_| VersionId::try_from_local_sequence(1).expect("1")),
                VersionId::try_from_i64(max)
                    .unwrap_or_else(|_| VersionId::try_from_local_sequence(1).expect("1")),
            )
        } else {
            // Placeholder for empty batches; SegmentMetadata still accepts SeqId(0).
            (
                VersionId::try_from_local_sequence(1).expect("1"),
                VersionId::try_from_local_sequence(1).expect("1"),
            )
        }
    }

    /// Compatibility wrapper — prefer [`Self::extract_version_range`].
    pub fn extract_seq_range(batch: &RecordBatch) -> (SeqId, SeqId) {
        let (min, max) = Self::extract_version_range(batch);
        (SeqId::from(min.as_i64()), SeqId::from(max.as_i64()))
    }

    /// Extract column statistics (min/max/nulls) from RecordBatch
    /// Returns HashMap keyed by column_id for stable column identification
    pub fn extract_column_stats(
        batch: &RecordBatch,
        indexed_columns: &[(u64, String)],
    ) -> HashMap<u64, ColumnStats> {
        let mut stats = HashMap::new();

        for (column_id, column_name) in indexed_columns {
            // Skip _version system column (handled separately as the version range)
            if column_name == SystemColumnNames::VERSION {
                continue;
            }

            if let Some(col) = batch.column_by_name(column_name) {
                let null_count = col.null_count() as i64;
                let (min, max) = compute_min_max(col);

                stats.insert(
                    *column_id,
                    ColumnStats {
                        min,
                        max,
                        null_count: Some(null_count),
                    },
                );
            }
        }
        stats
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_manifest_after_flush_with_stats_in_locked_scope(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
        batch_filename: String,
        min_version: VersionId,
        max_version: VersionId,
        column_stats: HashMap<u64, ColumnStats>,
        row_count: u64,
        file_size_bytes: u64,
        schema_version: u32,
    ) -> Result<Manifest, FlushError> {
        let segment_id = batch_filename.clone();
        let relative_path = batch_filename;

        // SegmentMetadata still stores SeqId fields until kalamdb-system migrates.
        let segment = SegmentMetadata::with_schema_version(
            segment_id,
            relative_path,
            column_stats,
            SeqId::from(min_version.as_i64()),
            SeqId::from(max_version.as_i64()),
            row_count,
            file_size_bytes,
            schema_version,
        );

        let updated_manifest = self
            .manifest_service
            .persist_flushed_segment_in_locked_scope(table_id, user_id, segment)
            .map_err(|e| {
                FlushError::Other(format!(
                    "Failed to persist flushed manifest for {} (user_id={:?}): {}",
                    table_id,
                    user_id.map(|u| u.as_str()),
                    e
                ))
            })?;

        log::debug!(
            "[MANIFEST] ✅ Updated manifest and cache: {} (user_id={:?}, rows={}, size={} bytes)",
            table_id,
            user_id.map(|u| u.as_str()),
            row_count,
            file_size_bytes
        );

        Ok(updated_manifest)
    }

    /// Reserve a batch filename by publishing an unreadable in-progress segment.
    ///
    /// Caller holds the flush scope lock. The Parquet upload happens after the lock
    /// is released; `update_manifest_after_flush_with_stats_in_locked_scope` replaces
    /// this segment by id once the file is durable.
    pub fn reserve_flush_batch(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
        min_version: VersionId,
        max_version: VersionId,
        schema_version: u32,
    ) -> Result<(String, String), FlushError> {
        let batch_number = self.get_next_batch_number(table_id, user_id)?;
        let batch_filename = Self::generate_batch_filename(batch_number);
        let temp_filename = Self::generate_temp_filename(batch_number);
        let segment = SegmentMetadata::in_progress(
            batch_filename.clone(),
            batch_filename.clone(),
            SeqId::from(min_version.as_i64()),
            SeqId::from(max_version.as_i64()),
            schema_version,
        );
        self.manifest_service
            .persist_flushed_segment_in_locked_scope(table_id, user_id, segment)
            .map_err(|error| {
                FlushError::Other(format!(
                    "Failed to reserve flush segment for {table_id} (user_id={:?}): {error}",
                    user_id.map(UserId::as_str)
                ))
            })?;
        Ok((batch_filename, temp_filename))
    }

    /// Mark a reserved segment unreadable after the upload fails.
    ///
    /// Caller holds the flush scope lock.
    pub fn abandon_reserved_batch(
        &self,
        table_id: &TableId,
        user_id: Option<&UserId>,
        batch_filename: &str,
        min_version: VersionId,
        max_version: VersionId,
        schema_version: u32,
    ) {
        let mut segment = SegmentMetadata::in_progress(
            batch_filename.to_string(),
            batch_filename.to_string(),
            SeqId::from(min_version.as_i64()),
            SeqId::from(max_version.as_i64()),
            schema_version,
        );
        segment.mark_tombstone();
        if let Err(error) = self
            .manifest_service
            .persist_flushed_segment_in_locked_scope(table_id, user_id, segment)
        {
            log::warn!(
                "failed to tombstone reserved flush segment {batch_filename} for {table_id}: {error}"
            );
        }
    }
}

/// Hot tombstones kept only while a cold segment can still contain the primary key.
pub struct TombstoneColdMask {
    column_id: Option<u64>,
    manifest: Option<Arc<ManifestCacheEntry>>,
    drop_all: bool,
}

impl TombstoneColdMask {
    fn preserve_all() -> Self {
        Self {
            column_id: None,
            manifest: None,
            drop_all: false,
        }
    }

    fn drop_all() -> Self {
        Self {
            column_id: None,
            manifest: None,
            drop_all: true,
        }
    }

    fn from_manifest(column_id: u64, entry: Arc<ManifestCacheEntry>) -> Self {
        // A concurrent upload has no trustworthy PK bounds yet.
        if entry.manifest.segments.iter().any(|s| s.status == SegmentStatus::InProgress) {
            return Self::preserve_all();
        }
        Self {
            column_id: Some(column_id),
            manifest: Some(entry),
            drop_all: false,
        }
    }

    pub fn pk_column_id(indexed_columns: &[(u64, String)], pk_field: &str) -> Option<u64> {
        indexed_columns
            .iter()
            .find(|(_, name)| name == pk_field)
            .map(|(column_id, _)| *column_id)
    }

    /// True when this tombstone must stay in hot storage.
    pub fn preserves(&self, pk: &PkBucketKey) -> bool {
        if self.drop_all {
            return false;
        }
        let (Some(column_id), Some(entry)) = (self.column_id, self.manifest.as_ref()) else {
            return true;
        };
        if entry.manifest.segments.is_empty() {
            return false;
        }
        !ManifestAccessPlanner::new()
            .plan_by_pk_value(&entry.manifest, column_id, &pk.to_string())
            .is_empty()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc as StdArc;

    use datafusion::arrow::{
        array::{Int64Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };

    use super::*;

    #[test]
    fn test_generate_batch_filename() {
        assert_eq!(FlushManifestHelper::generate_batch_filename(0), "batch-0.parquet");
        assert_eq!(FlushManifestHelper::generate_batch_filename(42), "batch-42.parquet");
        assert_eq!(FlushManifestHelper::generate_batch_filename(999), "batch-999.parquet");
    }

    #[test]
    fn test_extract_version_range() {
        let schema = StdArc::new(Schema::new(vec![
            Field::new(SystemColumnNames::VERSION, DataType::Int64, false),
            Field::new("data", DataType::Utf8, true),
        ]));

        let seq_array = Int64Array::from(vec![100, 200, 150, 175]);
        let data_array = StringArray::from(vec!["a", "b", "c", "d"]);

        let batch =
            RecordBatch::try_new(schema, vec![StdArc::new(seq_array), StdArc::new(data_array)])
                .unwrap();

        let (min, max) = FlushManifestHelper::extract_version_range(&batch);
        assert_eq!(min, VersionId::try_from_i64(100).unwrap());
        assert_eq!(max, VersionId::try_from_i64(200).unwrap());
    }

    #[test]
    fn test_extract_version_range_empty() {
        let schema = StdArc::new(Schema::new(vec![Field::new(
            SystemColumnNames::VERSION,
            DataType::Int64,
            false,
        )]));
        let seq_array = Int64Array::from(vec![] as Vec<i64>);
        let batch = RecordBatch::try_new(schema, vec![StdArc::new(seq_array)]).unwrap();

        let (min_version, max_version) = FlushManifestHelper::extract_version_range(&batch);
        assert_eq!(min_version, VersionId::try_from_local_sequence(1).unwrap());
        assert_eq!(max_version, VersionId::try_from_local_sequence(1).unwrap());
    }

    #[test]
    fn test_extract_version_range_missing_column() {
        let schema =
            StdArc::new(Schema::new(vec![Field::new("other_column", DataType::Int64, false)]));
        let col_array = Int64Array::from(vec![1, 2, 3]);
        let batch = RecordBatch::try_new(schema, vec![StdArc::new(col_array)]).unwrap();

        let (min_version, max_version) = FlushManifestHelper::extract_version_range(&batch);
        assert_eq!(min_version, VersionId::try_from_local_sequence(1).unwrap());
        assert_eq!(max_version, VersionId::try_from_local_sequence(1).unwrap());
    }

    #[test]
    fn test_extract_column_stats_int_types() {
        use datafusion::arrow::array::{Int32Array, Int64Array};
        use kalamdb_commons::models::rows::StoredScalarValue;

        let schema = StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("timestamp", DataType::Int64, false),
            Field::new(SystemColumnNames::VERSION, DataType::Int64, false),
        ]));
        let id_array = Int32Array::from(vec![Some(5), Some(10), None, Some(1), Some(8)]);
        let ts_array = Int64Array::from(vec![1000000, 2000000, 1500000, 1800000, 1200000]);
        let seq_array = Int64Array::from(vec![1, 2, 3, 4, 5]);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                StdArc::new(id_array),
                StdArc::new(ts_array),
                StdArc::new(seq_array),
            ],
        )
        .unwrap();

        let indexed_columns = vec![(1u64, "id".to_string()), (2u64, "timestamp".to_string())];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        assert_eq!(stats.len(), 2);
        let id_stats = stats.get(&1u64).unwrap();
        assert_eq!(id_stats.min, Some(StoredScalarValue::Int32(Some(1))));
        assert_eq!(id_stats.max, Some(StoredScalarValue::Int32(Some(10))));
        assert_eq!(id_stats.null_count, Some(1));

        let ts_stats = stats.get(&2u64).unwrap();
        assert_eq!(ts_stats.min, Some(StoredScalarValue::Int64(Some("1000000".to_string()))));
        assert_eq!(ts_stats.max, Some(StoredScalarValue::Int64(Some("2000000".to_string()))));
        assert_eq!(ts_stats.null_count, Some(0));
    }

    #[test]
    fn test_extract_column_stats_string() {
        use kalamdb_commons::models::rows::StoredScalarValue;

        let schema = StdArc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]));
        let array = StringArray::from(vec![Some("alice"), Some("bob"), None, Some("charlie")]);
        let batch = RecordBatch::try_new(schema, vec![StdArc::new(array)]).unwrap();

        let indexed_columns = vec![(1u64, "name".to_string())];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        let name_stats = stats.get(&1u64).unwrap();
        assert_eq!(name_stats.min, Some(StoredScalarValue::Utf8(Some("alice".to_string()))));
        assert_eq!(name_stats.max, Some(StoredScalarValue::Utf8(Some("charlie".to_string()))));
        assert_eq!(name_stats.null_count, Some(1));
    }

    #[test]
    fn test_extract_column_stats_skips_version_column() {
        use datafusion::arrow::array::Int32Array;

        let schema = StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(SystemColumnNames::VERSION, DataType::Int64, false),
        ]));
        let id_array = Int32Array::from(vec![1, 2, 3]);
        let seq_array = Int64Array::from(vec![10, 20, 30]);
        let batch =
            RecordBatch::try_new(schema, vec![StdArc::new(id_array), StdArc::new(seq_array)])
                .unwrap();

        let indexed_columns = vec![
            (1u64, "id".to_string()),
            (2u64, SystemColumnNames::VERSION.to_string()),
        ];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        // Should only have stats for "id", not "_version"
        assert_eq!(stats.len(), 1);
        assert!(stats.contains_key(&1u64));
        assert!(!stats.contains_key(&2u64));
    }

    #[test]
    fn test_extract_column_stats_only_indexed_columns() {
        use datafusion::arrow::array::Int32Array;

        let schema = StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int32, true),
        ]));
        let id_array = Int32Array::from(vec![1, 2, 3]);
        let name_array = StringArray::from(vec![Some("alice"), Some("bob"), Some("charlie")]);
        let age_array = Int32Array::from(vec![Some(30), Some(25), Some(35)]);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                StdArc::new(id_array),
                StdArc::new(name_array),
                StdArc::new(age_array),
            ],
        )
        .unwrap();

        // Only index "id" and "age", not "name"
        let indexed_columns = vec![(1u64, "id".to_string()), (3u64, "age".to_string())];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        assert_eq!(stats.len(), 2);
        assert!(stats.contains_key(&1u64));
        assert!(stats.contains_key(&3u64));
        assert!(!stats.contains_key(&2u64));
    }

    #[test]
    fn test_extract_column_stats_empty_batch() {
        use datafusion::arrow::array::Int32Array;

        let schema = StdArc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let id_array = Int32Array::from(vec![] as Vec<i32>);
        let batch = RecordBatch::try_new(schema, vec![StdArc::new(id_array)]).unwrap();

        let indexed_columns = vec![(1u64, "id".to_string())];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        // Empty batch should still produce stats entry but with None min/max
        assert_eq!(stats.len(), 1);
        let id_stats = stats.get(&1u64).unwrap();
        assert_eq!(id_stats.min, None);
        assert_eq!(id_stats.max, None);
        assert_eq!(id_stats.null_count, Some(0));
    }

    #[test]
    fn test_extract_column_stats_all_nulls() {
        use datafusion::arrow::array::Int32Array;

        let schema = StdArc::new(Schema::new(vec![Field::new("value", DataType::Int32, true)]));
        let array = Int32Array::from(vec![None, None, None]);
        let batch = RecordBatch::try_new(schema, vec![StdArc::new(array)]).unwrap();

        let indexed_columns = vec![(1u64, "value".to_string())];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        let value_stats = stats.get(&1u64).unwrap();
        assert_eq!(value_stats.min, None);
        assert_eq!(value_stats.max, None);
        assert_eq!(value_stats.null_count, Some(3));
    }

    #[test]
    fn test_extract_column_stats_float_types() {
        use datafusion::arrow::array::{Float32Array, Float64Array};

        let schema = StdArc::new(Schema::new(vec![
            Field::new("f32_col", DataType::Float32, true),
            Field::new("f64_col", DataType::Float64, true),
        ]));
        let f32_array = Float32Array::from(vec![Some(1.5), Some(2.5), Some(0.5)]);
        let f64_array = Float64Array::from(vec![Some(10.5), Some(20.5), Some(5.5)]);
        let batch =
            RecordBatch::try_new(schema, vec![StdArc::new(f32_array), StdArc::new(f64_array)])
                .unwrap();

        let indexed_columns = vec![(1u64, "f32_col".to_string()), (2u64, "f64_col".to_string())];
        let stats = FlushManifestHelper::extract_column_stats(&batch, &indexed_columns);

        assert_eq!(stats.len(), 2);
        assert!(stats.get(&1u64).unwrap().min.is_some());
        assert!(stats.get(&1u64).unwrap().max.is_some());
        assert!(stats.get(&2u64).unwrap().min.is_some());
        assert!(stats.get(&2u64).unwrap().max.is_some());
    }

    #[test]
    fn test_generate_temp_filename() {
        // Test temp filename generation for atomic flush pattern
        assert_eq!(FlushManifestHelper::generate_temp_filename(0), "batch-0.parquet.tmp");
        assert_eq!(FlushManifestHelper::generate_temp_filename(1), "batch-1.parquet.tmp");
        assert_eq!(FlushManifestHelper::generate_temp_filename(42), "batch-42.parquet.tmp");
        assert_eq!(FlushManifestHelper::generate_temp_filename(999), "batch-999.parquet.tmp");
    }

    #[test]
    fn test_temp_and_final_filename_consistency() {
        // Ensure temp and final filenames are consistent (same batch number)
        for batch_num in [0, 1, 5, 10, 100, 999] {
            let temp = FlushManifestHelper::generate_temp_filename(batch_num);
            let final_name = FlushManifestHelper::generate_batch_filename(batch_num);

            // Temp should be final + ".tmp"
            assert!(temp.ends_with(".tmp"), "Temp filename should end with .tmp");
            assert_eq!(
                temp,
                format!("{}.tmp", final_name),
                "Temp filename should be final filename + .tmp"
            );

            // Both should contain the same batch number
            let temp_num: u64 = temp
                .strip_prefix("batch-")
                .and_then(|s| s.strip_suffix(".parquet.tmp"))
                .and_then(|s| s.parse().ok())
                .expect("Should parse batch number from temp");
            let final_num: u64 = final_name
                .strip_prefix("batch-")
                .and_then(|s| s.strip_suffix(".parquet"))
                .and_then(|s| s.parse().ok())
                .expect("Should parse batch number from final");

            assert_eq!(temp_num, final_num);
            assert_eq!(temp_num, batch_num);
        }
    }

    #[test]
    fn test_atomic_flush_filename_pattern() {
        // Test the complete filename pattern for atomic flush
        let batch_number = 5u64;

        let temp_filename = FlushManifestHelper::generate_temp_filename(batch_number);
        let final_filename = FlushManifestHelper::generate_batch_filename(batch_number);

        // Verify temp filename pattern
        assert_eq!(temp_filename, "batch-5.parquet.tmp");

        // Verify final filename pattern
        assert_eq!(final_filename, "batch-5.parquet");

        // Verify the rename path: temp -> final
        let temp_path = format!("myns/mytable/{}", temp_filename);
        let final_path = format!("myns/mytable/{}", final_filename);

        assert_eq!(temp_path, "myns/mytable/batch-5.parquet.tmp");
        assert_eq!(final_path, "myns/mytable/batch-5.parquet");
    }
}
