//! Indexed Entity Store - Automatic secondary index management.
//!
//! This module provides `IndexedEntityStore<K, V>` which extends `EntityStore`
//! with automatic secondary index maintenance using RocksDB's atomic WriteBatch.
//!
//! ## Features
//!
//! - **Automatic Index Management**: Indexes are updated automatically on insert/update/delete
//! - **Atomic Operations**: Entity + all indexes updated in single WriteBatch
//! - **Async Support**: spawn_blocking wrappers for async contexts
//! - **DataFusion Integration**: Filter pushdown support via `IndexDefinition` trait
//!
//! ## Architecture
//!
//! ```text
//! IndexedEntityStore<K, V>
//!     │
//!     ├── insert(key, entity)
//!     │       │
//!     │       ▼
//!     │   backend.batch([
//!     │       Put { entity },
//!     │       Put { index1 },
//!     │       Put { index2 },
//!     │   ])
//!     │
//!     ├── update(key, entity)
//!     │       │
//!     │       ▼
//!     │   1. Fetch old entity
//!     │   2. backend.batch([
//!     │       Delete { old_index1 },  // if changed
//!     │       Delete { old_index2 },  // if changed
//!     │       Put { entity },
//!     │       Put { new_index1 },
//!     │       Put { new_index2 },
//!     │   ])
//!     │
//!     └── delete(key)
//!             │
//!             ▼
//!         1. Fetch entity
//!         2. backend.batch([
//!             Delete { entity },
//!             Delete { index1 },
//!             Delete { index2 },
//!         ])
//! ```
//!
//! ## Example Usage
//!
//! ```rust,ignore
//! use kalamdb_store::{IndexedEntityStore, IndexDefinition};
//! use kalamdb_commons::JobId;
//! use kalamdb_system::{Job, JobStatus};
//!
//! // Define an index
//! struct JobStatusIndex;
//!
//! impl IndexDefinition<JobId, Job> for JobStatusIndex {
//!     fn partition(&self) -> Partition {
//!         Partition::new("system_jobs_status_idx")
//!     }
//!
//!     fn indexed_columns(&self) -> Vec<&str> {
//!         vec!["status"]
//!     }
//!
//!     fn extract_key(&self, _pk: &JobId, job: &Job) -> Option<Vec<u8>> {
//!         let mut key = Vec::new();
//!         key.push(job.status as u8);
//!         key.extend_from_slice(&job.created_at.to_be_bytes());
//!         key.extend_from_slice(job.job_id.as_bytes());
//!         Some(key)
//!     }
//! }
//!
//! // Create store with indexes
//! let store = IndexedEntityStore::new(
//!     backend,
//!     "system_jobs",
//!     vec![Arc::new(JobStatusIndex)],
//! );
//!
//! // Insert - automatically updates indexes
//! store.insert(&job.job_id, &job)?;
//!
//! // Update - automatically removes old index entries, adds new ones
//! job.status = JobStatus::Completed;
//! store.update(&job.job_id, &job)?;
//!
//! // Delete - automatically removes all index entries
//! store.delete(&job.job_id)?;
//!
//! // Query by index
//! let running_jobs = store.scan_by_index(0, Some(&[JobStatus::Running as u8]), Some(10))?;
//! ```

use std::sync::Arc;

#[cfg(feature = "datafusion")]
use datafusion::logical_expr::{Expr, Operator};
#[cfg(feature = "datafusion")]
use datafusion::scalar::ScalarValue;
use kalamdb_commons::{ids::VersionId, models::UserId, KSerializable, StorageKey};

use crate::{
    async_utils::run_blocking_result,
    entity_store::{EntityIterator, EntityStore},
    index::IndexRole,
    persist::{object_entity_codec, EntityCodec},
    storage_trait::{Operation, Partition, Result, StorageBackend, StorageError},
};

/// Snapshot window for a hot replace. The previous row stays while a reader
/// can still see it: `old_version <= snapshot < new_version`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PinnedHotVersion {
    pub old_version: VersionId,
    pub new_version: VersionId,
    pub snapshot: VersionId,
}

impl PinnedHotVersion {
    /// Keep the previous hot row when a pinned snapshot still includes it.
    pub fn retains_previous(self) -> bool {
        self.old_version <= self.snapshot && self.snapshot < self.new_version
    }
}

// ============================================================================
// IndexDefinition Trait
// ============================================================================

/// Defines how to extract index keys from an entity.
///
/// Each index is defined by:
/// - A partition name where index entries are stored
/// - Column names covered by the index (for DataFusion filter pushdown)
/// - A function to extract the index key from the entity
/// - Optional: Custom index value (default is primary key for reverse lookup)
/// - Optional: Filter-to-prefix conversion for DataFusion
///
/// ## Index Key Design Guidelines
///
/// For range queries, design composite keys with most selective field first:
/// ```text
/// [status][created_at_be][job_id]
///    1B       8B          var
/// ```
///
/// - Use big-endian for numeric fields (ensures lexicographic = numeric order)
/// - Append primary key to ensure uniqueness
/// - Return `None` from `extract_key()` to skip indexing (e.g., conditional indexes)
pub trait IndexDefinition<K, V>: Send + Sync
where
    K: StorageKey,
    V: KSerializable,
{
    /// Returns the partition for this index.
    ///
    /// This should be unique across all indexes in the system.
    /// Convention: `{main_partition}_idx_{columns}` e.g., `system_jobs_idx_status`
    fn partition(&self) -> Partition;

    /// Returns the column names this index covers.
    ///
    /// Used by DataFusion to determine if a filter can use this index.
    /// Should match the order of fields in the index key.
    fn indexed_columns(&self) -> Vec<&str>;

    /// Primary-key indexes keep tombstones. Secondary indexes default to live rows only.
    fn role(&self) -> IndexRole {
        IndexRole::SecondaryScalar
    }

    /// Extracts the index key from the entity.
    ///
    /// Returns `None` if this entity should not be indexed (e.g., conditional index).
    ///
    /// ## Key Design
    ///
    /// The returned bytes should be designed for efficient prefix scanning:
    /// - Put the most frequently filtered field first
    /// - Use big-endian encoding for numbers (preserves sort order)
    /// - Append primary key to ensure uniqueness
    fn extract_key(&self, primary_key: &K, entity: &V) -> Option<Vec<u8>>;

    /// Returns the value to store in the index.
    ///
    /// Default: Store the primary key bytes for reverse lookup.
    /// Override for covering indexes that include additional data.
    fn index_value(&self, primary_key: &K, _entity: &V) -> Vec<u8> {
        primary_key.storage_key()
    }

    /// Converts a DataFusion filter expression to an index scan prefix.
    ///
    /// Returns `Some(prefix)` if this index can satisfy the filter.
    /// Returns `None` if the filter cannot use this index.
    ///
    /// ## Example
    ///
    /// For a status index, convert `status = 'Running'` to prefix `[2]` (Running = 2).
    #[cfg(feature = "datafusion")]
    fn filter_to_prefix(&self, _filter: &Expr) -> Option<Vec<u8>> {
        None
    }

    /// Like [`filter_to_prefix`], with an optional USER-table `user_id` scope.
    ///
    /// Default ignores `user_id` and delegates to [`filter_to_prefix`].
    #[cfg(feature = "datafusion")]
    fn filter_to_prefix_with_scope(
        &self,
        user_id: Option<&UserId>,
        filter: &Expr,
    ) -> Option<Vec<u8>> {
        let _ = user_id;
        self.filter_to_prefix(filter)
    }

    /// Plan a prefix seek from all AND conjuncts together.
    ///
    /// Default uses the first conjunct that [`filter_to_prefix_with_scope`]
    /// understands. Prefix indexes override this to consume composite
    /// equalities and a trailing range.
    #[cfg(feature = "datafusion")]
    fn plan_scan(
        &self,
        user_id: Option<&UserId>,
        conjuncts: &[Expr],
    ) -> Option<crate::index::seek::IndexScanPlan> {
        for filter in conjuncts {
            if let Some(prefix) = self.filter_to_prefix_with_scope(user_id, filter) {
                return Some(crate::index::seek::IndexScanPlan::equality_prefix(prefix));
            }
        }
        None
    }

    /// Checks if this index can satisfy the given filter.
    ///
    /// Used by DataFusion's `supports_filters_pushdown()`.
    #[cfg(feature = "datafusion")]
    fn supports_filter(&self, filter: &Expr) -> bool {
        self.filter_to_prefix(filter).is_some()
    }
}

pub type IndexKeyIterator<'a, K> = Box<dyn Iterator<Item = Result<K>> + Send + 'a>;
pub type IndexRawTypedIterator<'a, K> = Box<dyn Iterator<Item = Result<(Vec<u8>, K)>> + Send + 'a>;

// ============================================================================
// IndexedEntityStore
// ============================================================================

/// An EntityStore that automatically manages secondary indexes.
///
/// All write operations (insert/update/delete) atomically update the entity
/// and all defined indexes using RocksDB's WriteBatch.
///
/// ## Type Parameters
///
/// - `K`: Primary key type (implements `StorageKey`)
/// - `V`: Entity value type (implements `KSerializable`)
///
/// ## Thread Safety
///
/// This struct is `Send + Sync` and can be safely shared across threads.
/// One replace-batch entry: optional previous `(key, entity)`, then new key and entity.
type ReplaceBatchItem<K, V> = (Option<(K, V)>, K, V);

/// Latest indexed payload lookup result.
type IndexedPayload<K> = Option<(K, Vec<u8>)>;

/// The underlying `StorageBackend` handles concurrent access.
pub struct IndexedEntityStore<K, V>
where
    K: StorageKey,
    V: KSerializable + 'static,
{
    backend: Arc<dyn StorageBackend>,
    partition: String,
    main_partition: Partition,
    indexes: Vec<Arc<dyn IndexDefinition<K, V>>>,
    index_partitions: Vec<Partition>,
    codec: Arc<dyn EntityCodec<K, V>>,
    _marker: std::marker::PhantomData<(K, V)>,
}

/// Visible rows in one integer index range.
#[cfg(feature = "datafusion")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexRangeSum {
    pub count: u64,
    pub sum: i128,
}

#[cfg(feature = "datafusion")]
const INDEX_SUM_BATCH: usize = 64;

impl<K, V> IndexedEntityStore<K, V>
where
    K: StorageKey,
    V: KSerializable + 'static,
{
    /// Creates a new IndexedEntityStore.
    ///
    /// # Arguments
    ///
    /// * `backend` - Storage backend (RocksDB or mock)
    /// * `partition` - Partition name for the main entity table
    /// * `indexes` - List of index definitions
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let store = IndexedEntityStore::new(
    ///     backend,
    ///     "system_jobs",
    ///     vec![Arc::new(JobStatusIndex)],
    /// );
    /// ```
    pub fn new(
        backend: Arc<dyn StorageBackend>,
        partition: impl Into<String>,
        indexes: Vec<Arc<dyn IndexDefinition<K, V>>>,
    ) -> Self {
        Self::try_new(backend, partition, indexes)
            .expect("failed to initialize main or index storage partition")
    }

    /// Fallible construction for server startup and table creation paths.
    /// Partition creation is idempotent: an actual storage failure must never
    /// leave an apparently usable IndexedEntityStore.
    pub fn try_new(
        backend: Arc<dyn StorageBackend>,
        partition: impl Into<String>,
        indexes: Vec<Arc<dyn IndexDefinition<K, V>>>,
    ) -> Result<Self> {
        Self::try_with_codec(backend, partition, indexes, object_entity_codec())
    }

    /// Create a store with a custom entity codec (used by ordinal row stores).
    /// Existing infallible call sites fail loudly instead of ignoring I/O errors.
    pub fn with_codec(
        backend: Arc<dyn StorageBackend>,
        partition: impl Into<String>,
        indexes: Vec<Arc<dyn IndexDefinition<K, V>>>,
        codec: Arc<dyn EntityCodec<K, V>>,
    ) -> Self {
        Self::try_with_codec(backend, partition, indexes, codec)
            .expect("failed to initialize main or index storage partition")
    }

    pub fn try_with_codec(
        backend: Arc<dyn StorageBackend>,
        partition: impl Into<String>,
        indexes: Vec<Arc<dyn IndexDefinition<K, V>>>,
        codec: Arc<dyn EntityCodec<K, V>>,
    ) -> Result<Self> {
        let partition_str = partition.into();
        let main_partition = Partition::new(&partition_str);
        backend.create_partition(&main_partition)?;

        let mut index_partitions = Vec::with_capacity(indexes.len());
        for index in &indexes {
            let index_partition = index.partition();
            backend.create_partition(&index_partition)?;
            index_partitions.push(index_partition);
        }

        Ok(Self {
            backend,
            partition: partition_str,
            main_partition,
            indexes,
            index_partitions,
            codec,
            _marker: std::marker::PhantomData,
        })
    }

    /// Returns the index definitions.
    ///
    /// Useful for DataFusion integration to check which filters can be pushed down.
    pub fn indexes(&self) -> &[Arc<dyn IndexDefinition<K, V>>] {
        &self.indexes
    }

    /// Drops all partitions owned by this store: index partitions first (best-effort),
    /// then the main partition (hard error on failure, "not found" is silently OK).
    ///
    /// Use this in DROP TABLE cleanup so every CF that belongs to the store is removed
    /// in one call, derived directly from the store's own partition list rather than
    /// re-constructing names by hand.
    pub fn drop_all_partitions(&self) -> kalamdb_commons::storage::Result<()> {
        // Index partitions: best-effort (missing == already clean)
        for partition in &self.index_partitions {
            if let Err(e) = self.backend.drop_partition(partition) {
                if !e.to_string().to_lowercase().contains("not found") {
                    log::warn!(
                        "[IndexedEntityStore] Failed to drop index partition '{}': {}",
                        partition.name(),
                        e
                    );
                }
            }
        }
        // Main partition: propagate errors except "not found" (already clean)
        match self.backend.drop_partition(&self.main_partition) {
            Ok(()) => Ok(()),
            Err(e) if e.to_string().to_lowercase().contains("not found") => {
                log::warn!(
                    "[IndexedEntityStore] Partition '{}' not found during drop (already clean)",
                    self.main_partition.name()
                );
                Ok(())
            },
            Err(e) => Err(e),
        }
    }

    /// Rebuild one index CF from every row currently in the main partition.
    ///
    /// Used by `CREATE INDEX` backfill. Empty tables succeed with zero writes.
    /// Keys include MVCC `seq`. A secondary scalar index omits tombstone keys;
    /// a primary-key index keeps them, matching live inserts.
    pub fn backfill_index(&self, index_idx: usize) -> Result<usize> {
        let index = self.indexes.get(index_idx).ok_or_else(|| {
            StorageError::Other(format!("index {} does not exist on this store", index_idx))
        })?;
        let index_partition = self.index_partitions.get(index_idx).cloned().ok_or_else(|| {
            StorageError::Other(format!("index partition {} does not exist", index_idx))
        })?;
        self.backend.create_partition(&index_partition)?;

        // Larger bounded batches amortize RocksDB WriteBatch submission during
        // CREATE INDEX without retaining an unbounded backfill in memory.
        const BATCH_SIZE: usize = 2048;
        let mut operations = Vec::with_capacity(BATCH_SIZE);
        let mut count = 0usize;
        for item in self.scan_iterator(None, None)? {
            let (key, entity) = item?;
            if let Some(index_key) = index.extract_key(&key, &entity) {
                operations.push(Operation::Put {
                    partition: index_partition.clone(),
                    key: index_key,
                    value: index.index_value(&key, &entity),
                });
                count += 1;
                if operations.len() >= BATCH_SIZE {
                    self.backend.batch(std::mem::take(&mut operations))?;
                }
            }
        }
        if !operations.is_empty() {
            self.backend.batch(operations)?;
        }
        Ok(count)
    }

    /// Drop one index CF without touching the main partition.
    pub fn drop_index_partition(&self, index_idx: usize) -> Result<()> {
        let partition = self.index_partitions.get(index_idx).ok_or_else(|| {
            StorageError::Other(format!("index partition {} does not exist", index_idx))
        })?;
        match self.backend.drop_partition(partition) {
            Ok(()) => Ok(()),
            Err(e) if e.to_string().to_lowercase().contains("not found") => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Pick the index with the most constrained leading equality columns.
    ///
    /// A full PK equality outranks a single secondary equality. A trailing
    /// range is a tie-breaker after that, not encoded prefix length.
    #[cfg(feature = "datafusion")]
    pub fn plan_index_scan(
        &self,
        user_id: Option<&UserId>,
        filter: &Expr,
    ) -> Option<crate::index::seek::IndexScanPlan> {
        let mut conjuncts = Vec::new();
        crate::index::seek::flatten_conjuncts(filter, &mut conjuncts);
        self.plan_index_scan_from_conjuncts(user_id, &conjuncts)
    }

    #[cfg(feature = "datafusion")]
    pub fn plan_index_scan_from_conjuncts(
        &self,
        user_id: Option<&UserId>,
        conjuncts: &[Expr],
    ) -> Option<crate::index::seek::IndexScanPlan> {
        let mut best: Option<crate::index::seek::IndexScanPlan> = None;
        let mut best_score = (0u8, 0u8, 0u8);
        for (idx, index) in self.indexes.iter().enumerate() {
            let Some(mut plan) = index.plan_scan(user_id, conjuncts) else {
                continue;
            };
            plan.index_idx = idx;
            let score = plan.score(index.role() == IndexRole::PrimaryKey);
            if score > best_score {
                best_score = score;
                best = Some(plan);
            }
        }
        best
    }

    /// Finds the "best" index for a set of DataFusion filters.
    #[cfg(feature = "datafusion")]
    pub fn find_best_index_for_filters(&self, filters: &[Expr]) -> Option<(usize, Vec<u8>)> {
        self.find_best_index_for_filters_scoped(None, filters)
    }

    /// Like [`find_best_index_for_filters`], scoping USER indexes by `user_id`.
    #[cfg(feature = "datafusion")]
    pub fn find_best_index_for_filters_scoped(
        &self,
        user_id: Option<&UserId>,
        filters: &[Expr],
    ) -> Option<(usize, Vec<u8>)> {
        self.plan_index_scan_from_conjuncts(user_id, filters)
            .map(|plan| (plan.index_idx, plan.prefix))
    }

    /// Flatten `AND` trees then pick the most selective matching index.
    #[cfg(feature = "datafusion")]
    pub fn find_best_index_for_filter_expr(
        &self,
        user_id: Option<&UserId>,
        filter: &Expr,
    ) -> Option<(usize, Vec<u8>)> {
        self.plan_index_scan(user_id, filter).map(|plan| (plan.index_idx, plan.prefix))
    }

    // ========================================================================
    // Sync Write Operations (Atomic with Indexes)
    // ========================================================================

    /// Inserts a new entity with all indexes atomically.
    ///
    /// Uses RocksDB WriteBatch - all operations succeed or none are applied.
    ///
    /// # Arguments
    ///
    /// * `key` - Primary key for the entity
    /// * `entity` - Entity to insert
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - Serialization fails
    /// - Storage backend fails
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// store.insert(&job.job_id, &job)?;
    /// // Entity and all indexes are now written atomically
    /// ```
    pub fn insert(&self, key: &K, entity: &V) -> Result<()> {
        let mut operations = Vec::with_capacity(1 + self.indexes.len());

        // 1. Main entity write
        let partition = self.main_partition.clone();
        let value = self.codec.encode(key, entity)?;
        operations.push(Operation::Put {
            partition,
            key: key.storage_key(),
            value,
        });

        // 2. Index writes
        for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
            if let Some(index_key) = index.extract_key(key, entity) {
                let index_value = index.index_value(key, entity);
                operations.push(Operation::Put {
                    partition: index_partition.clone(),
                    key: index_key,
                    value: index_value,
                });
            }
        }

        // Atomic batch write
        self.backend.batch(operations)
    }

    /// Inserts multiple entities with all indexes atomically in a single WriteBatch.
    ///
    /// This is significantly more efficient than calling `insert()` N times,
    /// as it performs a single disk write instead of N writes.
    ///
    /// # Arguments
    ///
    /// * `entries` - Vector of (key, entity) pairs to insert
    ///
    /// # Returns
    ///
    /// `Ok(())` if all entities were inserted successfully.
    ///
    /// # Errors
    ///
    /// Returns error if:
    /// - Serialization fails for any entity
    /// - Storage backend fails
    /// - The entire batch is rolled back on any failure (atomic)
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let entries = vec![
    ///     (row_id1, entity1),
    ///     (row_id2, entity2),
    ///     (row_id3, entity3),
    /// ];
    /// store.insert_batch(&entries)?;  // Single atomic write for all
    /// ```
    pub fn insert_batch(&self, entries: &[(K, V)]) -> Result<()> {
        let _span = kalamdb_observability::kdb_debug_span_entered!(
            "store.insert_batch",
            count = entries.len()
        );
        if entries.is_empty() {
            return Ok(());
        }

        let mut operations = Vec::new();
        self.append_insert_ops(entries, &mut operations)?;
        self.commit_operations(operations)
    }

    /// Append main-row and index puts for `entries` without writing.
    pub fn append_insert_ops(
        &self,
        entries: &[(K, V)],
        operations: &mut Vec<Operation>,
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let ops_per_entry = 1 + self.indexes.len();
        operations.reserve(entries.len() * ops_per_entry);
        let partition = self.main_partition.clone();
        for (key, entity) in entries {
            let value = self.codec.encode(key, entity)?;
            operations.push(Operation::Put {
                partition: partition.clone(),
                key: key.storage_key(),
                value,
            });
            for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
                if let Some(index_key) = index.extract_key(key, entity) {
                    let index_value = index.index_value(key, entity);
                    operations.push(Operation::Put {
                        partition: index_partition.clone(),
                        key: index_key,
                        value: index_value,
                    });
                }
            }
        }
        Ok(())
    }

    /// Append one hot replacement without writing.
    pub fn append_replace_ops(
        &self,
        operations: &mut Vec<Operation>,
        previous: Option<(&K, &V)>,
        new_key: &K,
        new_entity: &V,
        retention: Option<PinnedHotVersion>,
    ) -> Result<()> {
        self.push_replace(operations, previous, new_key, new_entity, retention)
    }

    /// Submit `operations` in one backend batch. An empty list does not call the backend.
    pub fn commit_operations(&self, operations: Vec<Operation>) -> Result<()> {
        if operations.is_empty() {
            return Ok(());
        }
        self.backend.batch(operations)
    }

    /// Batch insert with pre-encoded entity bytes.
    ///
    /// Unlike [`insert_batch`] which encodes each entity at the storage boundary,
    /// this method accepts pre-encoded bytes produced by `encode_user_row`
    /// (or the matching shared/stream helpers).
    ///
    /// The caller is responsible for ensuring that `encoded_values[i]`
    /// corresponds to `entries[i]`. The entries are still needed for index
    /// key extraction.
    ///
    /// ## Performance
    ///
    /// - Reuses the encoder's buffers across rows
    pub fn insert_batch_preencoded(
        &self,
        entries: &[(K, V)],
        encoded_values: Vec<Vec<u8>>,
    ) -> Result<()> {
        let _span = kalamdb_observability::kdb_debug_span_entered!(
            "store.insert_batch_preencoded",
            count = entries.len()
        );
        if entries.is_empty() {
            return Ok(());
        }
        debug_assert_eq!(entries.len(), encoded_values.len());

        let ops_per_entry = 1 + self.indexes.len();
        let mut operations = Vec::with_capacity(entries.len() * ops_per_entry);
        let partition = self.main_partition.clone();

        for ((key, entity), value) in entries.iter().zip(encoded_values) {
            // 1. Main entity write (pre-encoded)
            operations.push(Operation::Put {
                partition: partition.clone(),
                key: key.storage_key(),
                value,
            });

            // 2. Index writes for this entity
            for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
                if let Some(index_key) = index.extract_key(key, entity) {
                    let index_value = index.index_value(key, entity);
                    operations.push(Operation::Put {
                        partition: index_partition.clone(),
                        key: index_key,
                        value: index_value,
                    });
                }
            }
        }

        self.backend.batch(operations)
    }

    /// Updates an entity and its indexes atomically.
    ///
    /// 1. Fetches old entity to determine stale index entries
    /// 2. Deletes old index entries (if keys changed)
    /// 3. Writes new entity
    /// 4. Writes new index entries
    ///
    /// All in a single atomic WriteBatch.
    ///
    /// # Arguments
    ///
    /// * `key` - Primary key for the entity
    /// * `new_entity` - Updated entity
    ///
    /// # Note
    ///
    /// This method fetches the old entity first to determine which index
    /// entries need to be deleted. If you already have the old entity,
    /// use `update_with_old()` for better performance.
    pub fn update(&self, key: &K, new_entity: &V) -> Result<()> {
        // Fetch old entity to determine which index entries to remove
        let old_entity = self.get(key)?;
        self.update_internal(key, old_entity.as_ref(), new_entity)
    }

    /// Updates an entity when you already have the old entity.
    ///
    /// More efficient than `update()` when you've already fetched the entity.
    pub fn update_with_old(&self, key: &K, old_entity: Option<&V>, new_entity: &V) -> Result<()> {
        self.update_internal(key, old_entity, new_entity)
    }

    fn update_internal(&self, key: &K, old_entity: Option<&V>, new_entity: &V) -> Result<()> {
        let mut operations = Vec::with_capacity(1 + self.indexes.len() * 2);

        // 1. Delete stale index entries (if entity existed and index key changed)
        // 2. Write new entity
        let partition = self.main_partition.clone();
        let value = self.codec.encode(key, new_entity)?;
        operations.push(Operation::Put {
            partition,
            key: key.storage_key(),
            value,
        });

        // 3. Write new index entries (only if changed or new entity)
        for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
            let old_index_key = old_entity.and_then(|old| index.extract_key(key, old));
            let new_index_key = index.extract_key(key, new_entity);

            if old_index_key != new_index_key {
                if let Some(old_key) = old_index_key {
                    operations.push(Operation::Delete {
                        partition: index_partition.clone(),
                        key: old_key,
                    });
                }

                if let Some(idx_key) = new_index_key {
                    let index_value = index.index_value(key, new_entity);
                    operations.push(Operation::Put {
                        partition: index_partition.clone(),
                        key: idx_key,
                        value: index_value,
                    });
                }
            }
        }

        // Atomic batch write
        self.backend.batch(operations)
    }

    /// Deletes an entity and all its index entries atomically.
    ///
    /// # Note
    ///
    /// This method fetches the entity first to determine which index
    /// entries need to be deleted.
    pub fn delete(&self, key: &K) -> Result<()> {
        // Fetch entity to determine which index entries to remove
        let entity = match self.get(key)? {
            Some(e) => e,
            None => return Ok(()), // Already deleted
        };

        self.delete_with_entity(key, &entity)
    }

    /// Deletes an entity when the caller already has its current value.
    fn delete_with_entity(&self, key: &K, entity: &V) -> Result<()> {
        let mut operations = Vec::with_capacity(1 + self.indexes.len());

        // 1. Delete main entity
        let partition = self.main_partition.clone();
        operations.push(Operation::Delete {
            partition,
            key: key.storage_key(),
        });

        // 2. Delete all index entries
        for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
            if let Some(index_key) = index.extract_key(key, entity) {
                operations.push(Operation::Delete {
                    partition: index_partition.clone(),
                    key: index_key,
                });
            }
        }

        // Atomic batch write
        self.backend.batch(operations)
    }

    /// Batch-delete multiple entities, removing both main entries and all
    /// associated index entries in a single RocksDB batch write.
    ///
    /// Each key is fetched once to determine its index entries, then all
    /// deletions (main + indexes) are collected into one atomic batch.
    /// Keys that don't exist are silently skipped.
    ///
    /// For large key sets this is orders of magnitude faster than calling
    /// `delete()` in a loop (one RocksDB batch vs N×(get+batch)).
    pub fn delete_batch(&self, keys: &[K]) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }

        let mut operations = Vec::with_capacity(keys.len() * (1 + self.indexes.len()));

        // Plain keyed system tables need no old-row reads for deletion.
        if self.indexes.is_empty() {
            for key in keys {
                operations.push(Operation::Delete {
                    partition: self.main_partition.clone(),
                    key: key.storage_key(),
                });
            }
            return self.backend.batch(operations);
        }

        // Batch old-row reads instead of performing N individual RocksDB gets.
        // Build one atomic WriteBatch for the entire delete operation.
        const READ_BATCH_SIZE: usize = 128;
        for chunk in keys.chunks(READ_BATCH_SIZE) {
            let storage_keys: Vec<Vec<u8>> = chunk.iter().map(K::storage_key).collect();
            let old_rows = self.backend.get_many(&self.main_partition, &storage_keys)?;
            if old_rows.len() != chunk.len() {
                return Err(StorageError::Other(
                    "batch delete received an incomplete get_many response".into(),
                ));
            }

            for ((key, storage_key), old_bytes) in chunk.iter().zip(storage_keys).zip(old_rows) {
                operations.push(Operation::Delete {
                    partition: self.main_partition.clone(),
                    key: storage_key,
                });
                if let Some(bytes) = old_bytes {
                    let entity = self.codec.decode(key, &bytes)?;
                    for (index, index_partition) in
                        self.indexes.iter().zip(self.index_partitions.iter())
                    {
                        if let Some(index_key) = index.extract_key(key, &entity) {
                            operations.push(Operation::Delete {
                                partition: index_partition.clone(),
                                key: index_key,
                            });
                        }
                    }
                }
            }
        }

        self.backend.batch(operations)
    }

    /// Replace one hot key with another in a single `WriteBatch`.
    ///
    /// `previous` is the row already loaded by the caller. Index deletes are
    /// built from that value, so this does not read RocksDB again. When
    /// `previous` is `None`, this is an insert. When the keys match, stale
    /// index entries are dropped and the entity is overwritten.
    pub fn replace(&self, previous: Option<(&K, &V)>, new_key: &K, new_entity: &V) -> Result<()> {
        let mut operations = Vec::with_capacity(2 + self.indexes.len() * 2);
        self.push_replace(&mut operations, previous, new_key, new_entity, None)?;
        self.backend.batch(operations)
    }

    /// Replace one hot key, keeping the previous row when `retention` says a
    /// pinned snapshot can still read it.
    pub fn replace_pinned(
        &self,
        previous: Option<(&K, &V)>,
        new_key: &K,
        new_entity: &V,
        retention: PinnedHotVersion,
    ) -> Result<()> {
        let mut operations = Vec::with_capacity(2 + self.indexes.len() * 2);
        self.push_replace(&mut operations, previous, new_key, new_entity, Some(retention))?;
        self.backend.batch(operations)
    }

    /// Replace many hot keys in one `WriteBatch`.
    ///
    /// Each item is `(previous row, new key, new entity)`. `previous` is
    /// `None` when the primary key has no hot row to delete.
    pub fn replace_batch(&self, items: &[ReplaceBatchItem<K, V>]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        if items.len() == 1 {
            let (previous, new_key, new_entity) = &items[0];
            return self.replace(
                previous.as_ref().map(|(key, entity)| (key, entity)),
                new_key,
                new_entity,
            );
        }

        let ops_per_item = 2 + self.indexes.len() * 2;
        let mut operations = Vec::with_capacity(items.len() * ops_per_item);
        for (previous, new_key, new_entity) in items {
            self.push_replace(
                &mut operations,
                previous.as_ref().map(|(key, entity)| (key, entity)),
                new_key,
                new_entity,
                None,
            )?;
        }
        self.backend.batch(operations)
    }

    fn push_replace(
        &self,
        operations: &mut Vec<Operation>,
        previous: Option<(&K, &V)>,
        new_key: &K,
        new_entity: &V,
        retention: Option<PinnedHotVersion>,
    ) -> Result<()> {
        let new_storage = new_key.storage_key();
        let retain_previous = retention.is_some_and(PinnedHotVersion::retains_previous);
        if let Some((old_key, old_entity)) = previous {
            let old_storage = old_key.storage_key();
            let same_key = old_storage == new_storage;
            if !same_key && !retain_previous {
                operations.push(Operation::Delete {
                    partition: self.main_partition.clone(),
                    key: old_storage,
                });
            }
            for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
                let old_index_key = index.extract_key(old_key, old_entity);
                let new_index_key = index.extract_key(new_key, new_entity);
                let unchanged = match (&old_index_key, &new_index_key) {
                    (Some(old_key_bytes), Some(new_key_bytes)) => {
                        same_key
                            && old_key_bytes == new_key_bytes
                            && index.index_value(old_key, old_entity)
                                == index.index_value(new_key, new_entity)
                    },
                    (None, None) => same_key,
                    _ => false,
                };
                if unchanged {
                    continue;
                }
                let drop_old = if same_key {
                    old_index_key != new_index_key
                } else {
                    true
                };
                // A pinned snapshot keeps the previous key for every role.
                // PrimaryKey still writes the new tombstone; SecondaryScalar
                // omits that put because `extract_key` returns None.
                if drop_old && !retain_previous {
                    if let Some(index_key) = old_index_key {
                        operations.push(Operation::Delete {
                            partition: index_partition.clone(),
                            key: index_key,
                        });
                    }
                }
                if let Some(index_key) = new_index_key {
                    operations.push(Operation::Put {
                        partition: index_partition.clone(),
                        key: index_key,
                        value: index.index_value(new_key, new_entity),
                    });
                }
            }
        }

        let value = self.codec.encode(new_key, new_entity)?;
        operations.push(Operation::Put {
            partition: self.main_partition.clone(),
            key: new_storage,
            value,
        });
        if previous.is_none() {
            for (index, index_partition) in self.indexes.iter().zip(self.index_partitions.iter()) {
                if let Some(index_key) = index.extract_key(new_key, new_entity) {
                    operations.push(Operation::Put {
                        partition: index_partition.clone(),
                        key: index_key,
                        value: index.index_value(new_key, new_entity),
                    });
                }
            }
        }
        Ok(())
    }

    // ========================================================================
    // Sync Read/Scan Operations
    // ========================================================================

    /// Scans an index by prefix and returns matching entities.
    ///
    /// # Arguments
    ///
    /// * `index_idx` - Index number (0-based)
    /// * `prefix` - Optional prefix to filter by
    /// * `limit` - Optional limit on number of results
    ///
    /// # Returns
    ///
    /// Vector of (primary_key, entity) tuples.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// // Get all Running jobs (assuming status=Running is encoded as byte 2)
    /// let running_jobs = store.scan_by_index(0, Some(&[2]), Some(100))?;
    /// ```
    pub fn scan_by_index(
        &self,
        index_idx: usize,
        prefix: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(K, V)>> {
        // Reuse the iterator's bounded MultiGet batches instead of fetching
        // every index hit with an independent RocksDB point lookup.
        self.scan_by_index_iter(index_idx, prefix, limit)?.collect()
    }

    /// Scans an index by prefix and returns matching entities as an iterator.
    ///
    /// This avoids loading all results into memory at once.
    pub fn scan_by_index_iter(
        &self,
        index_idx: usize,
        prefix: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<EntityIterator<'_, K, V>> {
        self.scan_by_index_iter_selected(index_idx, prefix, limit, None)
    }

    /// Index scan that decodes only `ordinals` from each entity payload.
    pub fn scan_by_index_iter_selected(
        &self,
        index_idx: usize,
        prefix: Option<&[u8]>,
        limit: Option<usize>,
        ordinals: Option<Vec<usize>>,
    ) -> Result<EntityIterator<'_, K, V>> {
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let mut iter = self.backend.scan(&index_partition, prefix, None, limit)?;
        let mut remaining = limit.unwrap_or(usize::MAX);

        let mut pending = std::collections::VecDeque::new();
        let mapped = std::iter::from_fn(move || {
            if let Some(next) = pending.pop_front() {
                return Some(next);
            }
            if remaining == 0 {
                return None;
            }
            let mut keys = Vec::new();
            while keys.len() < 32 && remaining > keys.len() {
                let Some((_index_key, primary_key_bytes)) = (match iter.next().transpose() {
                    Ok(pair) => pair,
                    Err(error) => return Some(Err(error)),
                }) else {
                    break;
                };
                match K::from_storage_key(&primary_key_bytes) {
                    Ok(key) => keys.push(key),
                    Err(error) => {
                        return Some(Err(StorageError::SerializationError(error)));
                    },
                }
            }
            if keys.is_empty() {
                return None;
            }
            let fetched = match self.fetch_entities_in_index_order(keys, ordinals.as_deref()) {
                Ok(rows) => rows,
                Err(error) => return Some(Err(error)),
            };
            for row in fetched {
                if remaining == 0 {
                    break;
                }
                remaining -= 1;
                pending.push_back(Ok(row));
            }
            pending.pop_front()
        });

        Ok(Box::new(mapped))
    }

    /// Load entities for index hits in that order, skipping missing keys.
    fn fetch_entities_in_index_order(
        &self,
        keys: Vec<K>,
        ordinals: Option<&[usize]>,
    ) -> Result<Vec<(K, V)>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let storage_keys: Vec<Vec<u8>> = keys.iter().map(K::storage_key).collect();
        let values = self.backend.get_many(&self.main_partition, &storage_keys)?;
        let mut rows = Vec::with_capacity(keys.len());
        for (key, value) in keys.into_iter().zip(values) {
            let Some(bytes) = value else {
                continue;
            };
            let entity = match ordinals {
                Some(ordinals) if !ordinals.is_empty() => {
                    self.codec.decode_selected(&key, &bytes, ordinals)?
                },
                _ => self.codec.decode(&key, &bytes)?,
            };
            rows.push((key.clone(), entity));
        }
        Ok(rows)
    }

    /// Newest index hit's tombstone flag, without decoding user columns when the codec can say.
    pub fn get_latest_deleted_flag_by_index_prefix(
        &self,
        index_idx: usize,
        prefix: &[u8],
    ) -> Result<Option<(K, bool)>> {
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let mut iter =
            match self.backend.scan_reverse(&index_partition, Some(prefix), None, Some(1)) {
                Ok(iter) => iter,
                Err(StorageError::PartitionNotFound(_)) => return Ok(None),
                Err(error) => return Err(error),
            };
        let Some((_index_key, primary_key_bytes)) = iter.next().transpose()? else {
            return Ok(None);
        };
        let primary_key =
            K::from_storage_key(&primary_key_bytes).map_err(StorageError::SerializationError)?;
        let Some(bytes) = self.backend.get(&self.main_partition, &primary_key.storage_key())?
        else {
            return Ok(None);
        };
        if let Some(deleted) = self.codec.row_deleted_flag(&bytes)? {
            return Ok(Some((primary_key, deleted)));
        }
        let entity = self.codec.decode(&primary_key, &bytes)?;
        let _ = entity;
        Err(StorageError::Other(
            "row codec cannot report a tombstone without a full decode".to_string(),
        ))
    }

    /// Scan an index using a planned prefix, optional UTF-8 bounds, and residual key filters.
    #[cfg(feature = "datafusion")]
    pub fn scan_by_index_plan_iter(
        &self,
        plan: &crate::index::seek::IndexScanPlan,
        limit: Option<usize>,
    ) -> Result<EntityIterator<'_, K, V>> {
        self.scan_by_index_plan_iter_selected(plan, limit, None)
    }

    /// Planned index scan that decodes only `ordinals` from each entity payload.
    #[cfg(feature = "datafusion")]
    pub fn scan_by_index_plan_iter_selected(
        &self,
        plan: &crate::index::seek::IndexScanPlan,
        limit: Option<usize>,
        ordinals: Option<Vec<usize>>,
    ) -> Result<EntityIterator<'_, K, V>> {
        let index_partition = self
            .index_partitions
            .get(plan.index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", plan.index_idx)))?
            .clone();
        let prefix = plan.prefix.clone();
        let start_key = plan.start_key.clone();
        let backend_limit = if plan.key_predicates().is_empty() {
            limit
        } else {
            None
        };
        let mut iter = self.backend.scan(
            &index_partition,
            Some(&prefix),
            start_key.as_deref(),
            backend_limit,
        )?;
        let plan = plan.clone();
        let mut remaining = limit.unwrap_or(usize::MAX);

        let mut pending = std::collections::VecDeque::new();
        let mapped = std::iter::from_fn(move || {
            if let Some(next) = pending.pop_front() {
                return Some(next);
            }
            if remaining == 0 {
                return None;
            }
            let mut keys = Vec::new();
            while keys.len() < 32 && remaining > keys.len() {
                let Some((index_key, primary_key_bytes)) = (match iter.next().transpose() {
                    Ok(pair) => pair,
                    Err(error) => return Some(Err(error)),
                }) else {
                    break;
                };
                if plan.is_past_end(&index_key) {
                    break;
                }
                if !plan.matches_key_predicates(&index_key) {
                    continue;
                }
                match K::from_storage_key(&primary_key_bytes) {
                    Ok(key) => keys.push(key),
                    Err(error) => {
                        return Some(Err(StorageError::SerializationError(error)));
                    },
                }
            }
            if keys.is_empty() {
                return None;
            }
            let fetched = match self.fetch_entities_in_index_order(keys, ordinals.as_deref()) {
                Ok(rows) => rows,
                Err(error) => return Some(Err(error)),
            };
            for row in fetched {
                if remaining == 0 {
                    break;
                }
                remaining -= 1;
                pending.push_back(Ok(row));
            }
            pending.pop_front()
        });

        Ok(Box::new(mapped))
    }

    /// Count and sum of one integer index column, skipping tombstones.
    ///
    /// `Ok(None)` means the keys are not integers, the sum overflowed, or the
    /// row codec cannot report a tombstone. Callers must fall back. A missing
    /// index partition is an empty sum. Deleted rows stay in the secondary
    /// index, so each hit still reads the row header and skips `_deleted`.
    #[cfg(feature = "datafusion")]
    pub fn sum_visible_index_integers(
        &self,
        plan: &crate::index::seek::IndexScanPlan,
    ) -> Result<Option<IndexRangeSum>> {
        if plan.value_column_index().is_none() {
            return Ok(None);
        }
        let Some(index_partition) = self.index_partitions.get(plan.index_idx).cloned() else {
            return Ok(None);
        };
        let mut iter = match self.backend.scan(
            &index_partition,
            Some(plan.prefix.as_slice()),
            plan.start_key.as_deref(),
            None,
        ) {
            Ok(iter) => iter,
            Err(StorageError::PartitionNotFound(_)) => {
                return Ok(Some(IndexRangeSum { count: 0, sum: 0 }));
            },
            Err(error) => return Err(error),
        };

        let mut count = 0u64;
        let mut sum = 0i128;
        let mut keys = Vec::new();
        let mut values = Vec::new();
        while let Some((index_key, primary_key_bytes)) = iter.next().transpose()? {
            if plan.is_past_end(&index_key) {
                break;
            }
            if !plan.matches_key_predicates(&index_key) {
                continue;
            }
            let Some(value) = plan.range_column_integer(&index_key) else {
                return Ok(None);
            };
            let key = K::from_storage_key(&primary_key_bytes)
                .map_err(StorageError::SerializationError)?;
            keys.push(key);
            values.push(value);
            if keys.len() == INDEX_SUM_BATCH
                && self
                    .accumulate_visible_integers(&mut keys, &mut values, &mut count, &mut sum)?
                    .is_none()
            {
                return Ok(None);
            }
        }
        if self
            .accumulate_visible_integers(&mut keys, &mut values, &mut count, &mut sum)?
            .is_none()
        {
            return Ok(None);
        }
        Ok(Some(IndexRangeSum { count, sum }))
    }

    #[cfg(feature = "datafusion")]
    fn accumulate_visible_integers(
        &self,
        keys: &mut Vec<K>,
        values: &mut Vec<i128>,
        count: &mut u64,
        sum: &mut i128,
    ) -> Result<Option<()>> {
        if keys.is_empty() {
            return Ok(Some(()));
        }
        let storage_keys: Vec<Vec<u8>> = keys.iter().map(K::storage_key).collect();
        let loaded = self.backend.get_many(&self.main_partition, &storage_keys)?;
        if loaded.len() != values.len() {
            return Ok(None);
        }
        for (bytes, value) in loaded.into_iter().zip(values.iter()) {
            let Some(bytes) = bytes else {
                continue;
            };
            match self.codec.row_deleted_flag(&bytes)? {
                Some(true) => {},
                Some(false) => {
                    let Some(next) = sum.checked_add(*value) else {
                        return Ok(None);
                    };
                    *sum = next;
                    *count += 1;
                },
                None => return Ok(None),
            }
        }
        keys.clear();
        values.clear();
        Ok(Some(()))
    }

    /// Returns the newest entity matching an index prefix.
    ///
    /// This uses reverse index iteration so hot-path PK lookups can fetch the
    /// latest MVCC version without walking every historical version.
    pub fn get_latest_by_index_prefix(
        &self,
        index_idx: usize,
        prefix: &[u8],
    ) -> Result<Option<(K, V)>> {
        let _span = kalamdb_observability::kdb_info_span_entered!("store.pk_get");
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let mut iter =
            match self.backend.scan_reverse(&index_partition, Some(prefix), None, Some(1)) {
                Ok(iter) => iter,
                Err(StorageError::PartitionNotFound(_)) => return Ok(None),
                Err(error) => return Err(error),
            };

        while let Some((_index_key, primary_key_bytes)) = iter.next().transpose()? {
            let primary_key = K::from_storage_key(&primary_key_bytes)
                .map_err(StorageError::SerializationError)?;

            if let Some(bytes) =
                self.backend.get(&self.main_partition, &primary_key.storage_key())?
            {
                let entity = self.codec.decode(&primary_key, &bytes)?;
                return Ok(Some((primary_key, entity)));
            }
        }

        Ok(None)
    }

    /// Newest index hit's raw payload for each prefix, in `prefixes` order.
    ///
    /// Prefix seeks stay inside this call. The row bodies are one `get_many`.
    /// A missing index partition, or a hit whose body is gone, is `None`.
    pub fn get_latest_payloads_by_index_prefixes(
        &self,
        index_idx: usize,
        prefixes: &[&[u8]],
    ) -> Result<Vec<IndexedPayload<K>>> {
        if prefixes.is_empty() {
            return Ok(Vec::new());
        }
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let mut row_keys = Vec::with_capacity(prefixes.len());
        for prefix in prefixes {
            let mut iter =
                match self.backend.scan_reverse(&index_partition, Some(prefix), None, Some(1)) {
                    Ok(iter) => iter,
                    Err(StorageError::PartitionNotFound(_)) => {
                        row_keys.push(None);
                        continue;
                    },
                    Err(error) => return Err(error),
                };
            let key = match iter.next().transpose()? {
                Some((_index_key, primary_key_bytes)) => Some(
                    K::from_storage_key(&primary_key_bytes)
                        .map_err(StorageError::SerializationError)?,
                ),
                None => None,
            };
            row_keys.push(key);
        }
        let encoded: Vec<Vec<u8>> =
            row_keys.iter().filter_map(|key| key.as_ref().map(K::storage_key)).collect();
        let fetched = if encoded.is_empty() {
            Vec::new()
        } else {
            match self.backend.get_many(&self.main_partition, &encoded) {
                Ok(fetched) => fetched,
                Err(StorageError::PartitionNotFound(_)) => {
                    return Ok((0..prefixes.len()).map(|_| None).collect());
                },
                Err(error) => return Err(error),
            }
        };
        let mut fetched = fetched.into_iter();
        let mut rows = Vec::with_capacity(prefixes.len());
        for key in row_keys {
            let Some(key) = key else {
                rows.push(None);
                continue;
            };
            match fetched.next() {
                Some(Some(bytes)) => rows.push(Some((key, bytes))),
                _ => rows.push(None),
            }
        }
        Ok(rows)
    }

    /// Tombstone bit from bytes this store already loaded.
    pub fn row_deleted_flag(&self, bytes: &[u8]) -> Result<Option<bool>> {
        self.codec.row_deleted_flag(bytes)
    }

    /// Decode a payload already returned by [`Self::get_latest_payloads_by_index_prefixes`].
    pub fn decode_entity(&self, key: &K, bytes: &[u8]) -> Result<V> {
        self.codec.decode(key, bytes)
    }

    /// Newest row for each index prefix.
    ///
    /// Prefix seeks stay inside this call. The row bodies are one `get_many`.
    /// A missing index partition is a miss for that prefix, not a failed batch.
    pub fn get_latest_many_by_index_prefixes(
        &self,
        index_idx: usize,
        prefixes: &[Vec<u8>],
    ) -> Result<Vec<Option<(K, V)>>> {
        let refs: Vec<&[u8]> = prefixes.iter().map(Vec::as_slice).collect();
        self.get_latest_payloads_by_index_prefixes(index_idx, &refs)?
            .into_iter()
            .map(|payload| {
                let Some((key, bytes)) = payload else {
                    return Ok(None);
                };
                let entity = self.codec.decode(&key, &bytes)?;
                Ok(Some((key, entity)))
            })
            .collect()
    }

    /// Load `keys` with one multi-get. Missing keys are `None` in order.
    pub fn get_many_entities(&self, keys: &[K]) -> Result<Vec<Option<V>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let encoded: Vec<Vec<u8>> = keys.iter().map(K::storage_key).collect();
        let fetched = match self.backend.get_many(&self.main_partition, &encoded) {
            Ok(fetched) => fetched,
            Err(StorageError::PartitionNotFound(_)) => {
                return Ok((0..keys.len()).map(|_| None).collect());
            },
            Err(error) => return Err(error),
        };
        fetched
            .into_iter()
            .zip(keys)
            .map(|(bytes, key)| match bytes {
                Some(bytes) => self.codec.decode(key, &bytes).map(Some),
                None => Ok(None),
            })
            .collect()
    }

    /// Like [`Self::get_latest_by_index_prefix`], decoding only `ordinals`.
    pub fn get_latest_by_index_prefix_selected(
        &self,
        index_idx: usize,
        prefix: &[u8],
        ordinals: &[usize],
    ) -> Result<Option<(K, V)>> {
        let _span = kalamdb_observability::kdb_info_span_entered!("store.pk_get");
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let mut iter =
            match self.backend.scan_reverse(&index_partition, Some(prefix), None, Some(1)) {
                Ok(iter) => iter,
                Err(StorageError::PartitionNotFound(_)) => return Ok(None),
                Err(error) => return Err(error),
            };

        while let Some((_index_key, primary_key_bytes)) = iter.next().transpose()? {
            let primary_key = K::from_storage_key(&primary_key_bytes)
                .map_err(StorageError::SerializationError)?;

            if let Some(bytes) =
                self.backend.get(&self.main_partition, &primary_key.storage_key())?
            {
                let entity = self.codec.decode_selected(&primary_key, &bytes, ordinals)?;
                return Ok(Some((primary_key, entity)));
            }
        }

        Ok(None)
    }

    /// Checks if any entry exists in an index with the given prefix.
    ///
    /// This is the most efficient check - only scans index, no entity fetch,
    /// stops at first match. Use this for PK uniqueness validation.
    ///
    /// # Arguments
    ///
    /// * `index_idx` - Index number (0-based, typically 0 for PK index)
    /// * `prefix` - Prefix to search for
    ///
    /// # Returns
    ///
    /// `true` if at least one entry exists with this prefix
    pub fn exists_by_index(&self, index_idx: usize, prefix: &[u8]) -> Result<bool> {
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        // Only fetch 1 result - we just need to know if anything exists
        let mut iter = self.backend.scan(&index_partition, Some(prefix), None, Some(1))?;

        // If we got any result, the prefix exists
        Ok(iter.next().transpose()?.is_some())
    }

    /// Scans an index returning (index_key, primary_key) pairs with typed primary key.
    pub fn scan_index_raw_typed_iter(
        &self,
        index_idx: usize,
        prefix: Option<&[u8]>,
        start_key: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<IndexRawTypedIterator<'_, K>> {
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let iter = self.backend.scan(&index_partition, prefix, start_key, limit)?;

        let trace_index = kalamdb_observability::dml_stage::tracing_enabled();
        let mapped = iter.map(move |item| {
            let (index_key, primary_key_bytes) = item?;
            if trace_index {
                kalamdb_observability::dml_stage::add_count(
                    kalamdb_observability::dml_stage::DmlCount::IndexEntries,
                    1,
                );
            }
            let primary_key = K::from_storage_key(&primary_key_bytes)
                .map_err(StorageError::SerializationError)?;
            Ok((index_key, primary_key))
        });

        Ok(Box::new(mapped))
    }

    /// Scans an index and returns only the primary keys as an iterator.
    ///
    /// More efficient for large scans since it avoids collecting into memory.
    pub fn scan_index_keys_iter(
        &self,
        index_idx: usize,
        prefix: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<IndexKeyIterator<'_, K>> {
        let index_partition = self
            .index_partitions
            .get(index_idx)
            .ok_or_else(|| StorageError::Other(format!("Index {} not found", index_idx)))?
            .clone();
        let iter = self.backend.scan(&index_partition, prefix, None, limit)?;

        let trace_index = kalamdb_observability::dml_stage::tracing_enabled();
        let mapped = iter.map(move |item| {
            let (_index_key, primary_key_bytes) = item?;
            if trace_index {
                kalamdb_observability::dml_stage::add_count(
                    kalamdb_observability::dml_stage::DmlCount::IndexEntries,
                    1,
                );
            }
            K::from_storage_key(&primary_key_bytes).map_err(StorageError::SerializationError)
        });

        Ok(Box::new(mapped))
    }
}

// ============================================================================
// EntityStore Implementation
// ============================================================================

impl<K, V> EntityStore<K, V> for IndexedEntityStore<K, V>
where
    K: StorageKey,
    V: KSerializable + 'static,
{
    fn backend(&self) -> &Arc<dyn StorageBackend> {
        &self.backend
    }

    fn partition(&self) -> Partition {
        self.main_partition.clone()
    }

    fn serialize(&self, key: &K, entity: &V) -> Result<Vec<u8>> {
        self.codec.encode(key, entity)
    }

    fn deserialize(&self, key: &K, bytes: &[u8]) -> Result<V> {
        self.codec.decode(key, bytes)
    }

    fn deserialize_selected(&self, key: &K, bytes: &[u8], ordinals: Option<&[usize]>) -> Result<V> {
        match ordinals {
            Some(ordinals) if !ordinals.is_empty() => {
                self.codec.decode_selected(key, bytes, ordinals)
            },
            _ => self.codec.decode(key, bytes),
        }
    }

    fn scan_iterator(
        &self,
        prefix: Option<&K>,
        start_key: Option<&K>,
    ) -> Result<EntityIterator<'_, K, V>> {
        let partition = self.partition();
        let prefix_bytes = prefix.map(|k| k.storage_key());
        let start_key_bytes = start_key.map(|k| k.storage_key());

        let iter = self.backend().scan(
            &partition,
            prefix_bytes.as_deref(),
            start_key_bytes.as_deref(),
            None,
        )?;

        let codec = Arc::clone(&self.codec);
        let mapped = iter.map(move |item| {
            let (key_bytes, value_bytes) = item?;
            let key = K::from_storage_key(&key_bytes).map_err(StorageError::SerializationError)?;
            let value = codec.decode(&key, &value_bytes)?;
            Ok((key, value))
        });

        Ok(Box::new(mapped))
    }
}

// ============================================================================
// Clone Implementation
// ============================================================================

impl<K, V> Clone for IndexedEntityStore<K, V>
where
    K: StorageKey,
    V: KSerializable + 'static,
{
    fn clone(&self) -> Self {
        Self {
            backend: Arc::clone(&self.backend),
            partition: self.partition.clone(),
            main_partition: self.main_partition.clone(),
            indexes: self.indexes.clone(),
            index_partitions: self.index_partitions.clone(),
            codec: Arc::clone(&self.codec),
            _marker: std::marker::PhantomData,
        }
    }
}

// ============================================================================
// Async Support
// ============================================================================

impl<K, V> IndexedEntityStore<K, V>
where
    K: StorageKey + Clone + Send + Sync + 'static,
    V: KSerializable + Clone + Send + Sync + 'static,
{
    /// Async version of `insert()`.
    ///
    /// Runs inline. One memtable write is cheaper than cloning this store
    /// onto the blocking pool.
    #[allow(clippy::unused_async)]
    pub async fn insert_async(&self, key: K, entity: V) -> Result<()> {
        self.insert(&key, &entity)
    }

    /// Async version of [`Self::replace`]. Runs inline for the same reason as
    /// [`Self::insert_async`].
    #[allow(clippy::unused_async)]
    pub async fn replace_async(
        &self,
        previous: Option<(K, V)>,
        new_key: K,
        new_entity: V,
    ) -> Result<()> {
        self.replace(previous.as_ref().map(|(key, entity)| (key, entity)), &new_key, &new_entity)
    }

    /// Async version of [`Self::replace_batch`].
    ///
    /// One replacement runs inline. Larger batches go to the blocking pool.
    pub async fn replace_batch_async(&self, items: Vec<ReplaceBatchItem<K, V>>) -> Result<()> {
        if items.len() <= 1 {
            return self.replace_batch(&items);
        }
        let store = self.clone();
        run_blocking_result(move || store.replace_batch(&items)).await
    }

    /// Async version of `insert_batch()`.
    ///
    /// Single-row inserts run inline. Offloading one RocksDB put to
    /// `spawn_blocking` costs more than the put itself.
    pub async fn insert_batch_async(&self, entries: Vec<(K, V)>) -> Result<()> {
        if entries.len() <= 1 {
            return self.insert_batch(&entries);
        }
        let store = self.clone();
        run_blocking_result(move || store.insert_batch(&entries)).await
    }

    /// Async version of `delete()`.
    ///
    /// Uses `spawn_blocking` to avoid blocking the async runtime.
    pub async fn delete_async(&self, key: K) -> Result<()> {
        let store = self.clone();
        run_blocking_result(move || store.delete(&key)).await
    }

    /// Async version of `scan_by_index()`.
    ///
    /// Uses `spawn_blocking` to avoid blocking the async runtime.
    pub async fn scan_by_index_async(
        &self,
        index_idx: usize,
        prefix: Option<Vec<u8>>,
        limit: Option<usize>,
    ) -> Result<Vec<(K, V)>> {
        let store = self.clone();
        run_blocking_result(move || store.scan_by_index(index_idx, prefix.as_deref(), limit)).await
    }

    /// Async version of `get_latest_by_index_prefix()`.
    ///
    /// Runs inline on the caller. This lookup is a reverse iterator with
    /// `limit=1` plus one entity get (microseconds on a cache hit). Offloading
    /// that to `spawn_blocking` costs more than the RocksDB work on the PK
    /// point-read path: a 2026-09-11 A/B on the comparison 1M-read phase went
    /// 16.88s / p50 245µs (inline) → 17.83s / p50 253µs (`spawn_blocking`).
    #[allow(clippy::unused_async)]
    pub async fn get_latest_by_index_prefix_async(
        &self,
        index_idx: usize,
        prefix: Vec<u8>,
    ) -> Result<Option<(K, V)>> {
        self.get_latest_by_index_prefix(index_idx, &prefix)
    }

    /// Async version of [`Self::get_latest_by_index_prefix_selected`].
    ///
    /// Inline for the same reason as [`Self::get_latest_by_index_prefix_async`]:
    /// `spawn_blocking` on this one-row lookup is a measured regression.
    #[allow(clippy::unused_async)]
    pub async fn get_latest_by_index_prefix_selected_async(
        &self,
        index_idx: usize,
        prefix: Vec<u8>,
        ordinals: Vec<usize>,
    ) -> Result<Option<(K, V)>> {
        self.get_latest_by_index_prefix_selected(index_idx, &prefix, &ordinals)
    }

    /// Async version of `get()` from EntityStore.
    ///
    /// Uses `spawn_blocking` to avoid blocking the async runtime.
    pub async fn get_async(&self, key: K) -> Result<Option<V>> {
        let store = self.clone();
        run_blocking_result(move || store.get(&key)).await
    }

    /// Async version of `scan_all()` from EntityStore.
    ///
    /// Uses `spawn_blocking` to avoid blocking the async runtime.
    pub async fn scan_all_async(
        &self,
        limit: Option<usize>,
        prefix: Option<K>,
        start_key: Option<K>,
    ) -> Result<Vec<(Vec<u8>, V)>> {
        let store = self.clone();
        run_blocking_result(move || {
            let typed_results = store.scan_all_typed(limit, prefix.as_ref(), start_key.as_ref())?;
            Ok(typed_results.into_iter().map(|(k, v)| (k.storage_key(), v)).collect())
        })
        .await
    }
}

// ============================================================================
// Helper: Extract equality filters for DataFusion integration
// ============================================================================

/// Helper function to extract column equality from a DataFusion Expr.
///
/// Returns `Some((column_name, string_value))` for expressions like `col = 'value'`.
#[cfg(feature = "datafusion")]
pub fn extract_string_equality(filter: &Expr) -> Option<(&str, &str)> {
    match filter {
        Expr::BinaryExpr(binary) => {
            if binary.op != Operator::Eq {
                return None;
            }

            match (binary.left.as_ref(), binary.right.as_ref()) {
                (Expr::Column(col), Expr::Literal(ScalarValue::Utf8(Some(val)), _)) => {
                    return Some((col.name.as_str(), val.as_str()));
                },
                (Expr::Literal(ScalarValue::Utf8(Some(val)), _), Expr::Column(col)) => {
                    return Some((col.name.as_str(), val.as_str()));
                },
                _ => {},
            }
            None
        },
        _ => None,
    }
}

/// Helper function to extract column equality with i64 from a DataFusion Expr.
#[cfg(feature = "datafusion")]
pub fn extract_i64_equality(filter: &Expr) -> Option<(&str, i64)> {
    match filter {
        Expr::BinaryExpr(binary) => {
            if binary.op != Operator::Eq {
                return None;
            }

            match (binary.left.as_ref(), binary.right.as_ref()) {
                (Expr::Column(col), Expr::Literal(ScalarValue::Int64(Some(val)), _)) => {
                    return Some((col.name.as_str(), *val));
                },
                (Expr::Literal(ScalarValue::Int64(Some(val)), _), Expr::Column(col)) => {
                    return Some((col.name.as_str(), *val));
                },
                _ => {},
            }
            None
        },
        _ => None,
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use kalamdb_commons::{ids::VersionId, JobId, KSerializable, NodeId};
    use kalamdb_system::{providers::jobs::models::Job, JobStatus, JobType};

    use super::*;
    use crate::{
        index::{IndexRole, PrefixIndex, PrefixIndexedValue},
        test_utils::InMemoryBackend,
        StorageBackend,
    };

    // Test index: Jobs by status
    struct TestStatusIndex;

    impl IndexDefinition<JobId, Job> for TestStatusIndex {
        fn partition(&self) -> Partition {
            Partition::new("test_jobs_status_idx")
        }

        fn indexed_columns(&self) -> Vec<&str> {
            vec!["status"]
        }

        fn extract_key(&self, _pk: &JobId, job: &Job) -> Option<Vec<u8>> {
            let status_byte = match job.status {
                JobStatus::New => 0u8,
                JobStatus::Queued => 1,
                JobStatus::Running => 2,
                JobStatus::Retrying => 3,
                JobStatus::Completed => 4,
                JobStatus::Failed => 5,
                JobStatus::Cancelled => 6,
                JobStatus::Skipped => 7,
            };
            let mut key = Vec::with_capacity(1 + 8 + job.job_id.as_bytes().len());
            key.push(status_byte);
            key.extend_from_slice(&job.created_at.to_be_bytes());
            key.extend_from_slice(job.job_id.as_bytes());
            Some(key)
        }
    }

    fn create_test_job(id: &str, status: JobStatus) -> Job {
        let now = chrono::Utc::now().timestamp_millis();
        Job {
            job_id: JobId::new(id),
            job_type: JobType::Flush,
            status,
            parameters: None,
            message: None,
            exception_trace: None,
            idempotency_key: None,
            retry_count: 0,
            max_retries: 3,
            memory_used: None,
            cpu_used: None,
            created_at: now,
            updated_at: now,
            started_at: if status != JobStatus::New && status != JobStatus::Queued {
                Some(now)
            } else {
                None
            },
            finished_at: if status == JobStatus::Completed
                || status == JobStatus::Failed
                || status == JobStatus::Cancelled
                || status == JobStatus::Skipped
            {
                Some(now)
            } else {
                None
            },
            node_id: NodeId::from(1u64),
            leader_node_id: None,
            leader_status: None,
            queue: None,
            priority: None,
        }
    }

    #[derive(Clone, serde::Serialize, serde::Deserialize)]
    struct TombstoneRow {
        id: String,
        color: String,
        deleted: bool,
    }

    impl KSerializable for TombstoneRow {}

    impl PrefixIndexedValue for TombstoneRow {
        fn prefix_index_field_bytes(&self, column: &str) -> Option<Vec<u8>> {
            match column {
                "id" => Some(self.id.as_bytes().to_vec()),
                "color" => Some(self.color.as_bytes().to_vec()),
                _ => None,
            }
        }

        fn prefix_index_is_tombstone(&self) -> bool {
            self.deleted
        }
    }

    fn tombstone_row(id: &str, color: &str, deleted: bool) -> TombstoneRow {
        TombstoneRow {
            id: id.to_string(),
            color: color.to_string(),
            deleted,
        }
    }

    fn version_key(seq: i64) -> VersionId {
        VersionId::try_from_i64(seq).expect("version")
    }

    #[test]
    fn primary_key_keeps_latest_tombstone_and_secondary_omits_it() {
        let backend = Arc::new(InMemoryBackend::new());
        let pk = PrefixIndex::<VersionId, TombstoneRow>::with_role(
            "rows_pk",
            vec!["id".to_string()],
            false,
            IndexRole::PrimaryKey,
        );
        let color = PrefixIndex::<VersionId, TombstoneRow>::with_role(
            "rows_color",
            vec!["color".to_string()],
            false,
            IndexRole::SecondaryScalar,
        );
        let store = IndexedEntityStore::new(
            backend.clone(),
            "rows",
            vec![Arc::new(pk.clone()), Arc::new(color.clone())],
        );
        let live_key = version_key(1);
        let tombstone_key = version_key(2);
        let live = tombstone_row("row-1", "red", false);
        let tombstone = tombstone_row("row-1", "red", true);
        store.insert(&live_key, &live).unwrap();

        let old_pk = pk.extract_key(&live_key, &live).expect("live pk key");
        let new_pk = pk.extract_key(&tombstone_key, &tombstone).expect("tombstone pk key");
        let old_color = color.extract_key(&live_key, &live).expect("live color key");
        assert!(color.extract_key(&tombstone_key, &tombstone).is_none());

        store.replace(Some((&live_key, &live)), &tombstone_key, &tombstone).unwrap();

        assert!(backend.get(&pk.partition(), &new_pk).unwrap().is_some());
        assert!(backend.get(&pk.partition(), &old_pk).unwrap().is_none());
        assert!(backend.get(&color.partition(), &old_color).unwrap().is_none());
        assert!(store.scan_by_index(1, None, None).unwrap().is_empty());
    }

    #[test]
    fn pinned_snapshot_keeps_previous_secondary_key_without_a_tombstone_put() {
        let backend = Arc::new(InMemoryBackend::new());
        let pk = PrefixIndex::<VersionId, TombstoneRow>::with_role(
            "rows_pk",
            vec!["id".to_string()],
            false,
            IndexRole::PrimaryKey,
        );
        let color = PrefixIndex::<VersionId, TombstoneRow>::with_role(
            "rows_color",
            vec!["color".to_string()],
            false,
            IndexRole::SecondaryScalar,
        );
        let store = IndexedEntityStore::new(
            backend.clone(),
            "rows",
            vec![Arc::new(pk.clone()), Arc::new(color.clone())],
        );
        let live_key = version_key(1);
        let tombstone_key = version_key(5);
        let live = tombstone_row("row-1", "red", false);
        let tombstone = tombstone_row("row-1", "red", true);
        store.insert(&live_key, &live).unwrap();
        let old_color = color.extract_key(&live_key, &live).expect("live color key");
        let new_pk = pk.extract_key(&tombstone_key, &tombstone).expect("tombstone pk key");

        let retention = PinnedHotVersion {
            old_version: version_key(1),
            new_version: version_key(5),
            snapshot: version_key(3),
        };
        store
            .replace_pinned(Some((&live_key, &live)), &tombstone_key, &tombstone, retention)
            .unwrap();

        assert!(color.extract_key(&tombstone_key, &tombstone).is_none());
        assert!(backend.get(&color.partition(), &old_color).unwrap().is_some());
        assert!(backend.get(&pk.partition(), &new_pk).unwrap().is_some());
        assert_eq!(store.scan_by_index(1, None, None).unwrap().len(), 1);
    }

    #[test]
    fn pinned_snapshot_keeps_the_previous_hot_row_and_primary_index() {
        let backend = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);
        let old = create_test_job("job-old", JobStatus::Running);
        let new_job = create_test_job("job-new", JobStatus::Running);
        store.insert(&old.job_id, &old).unwrap();
        let old_index_key = TestStatusIndex.extract_key(&old.job_id, &old).unwrap();

        let retention = PinnedHotVersion {
            old_version: VersionId::try_from_i64(1).unwrap(),
            new_version: VersionId::try_from_i64(5).unwrap(),
            snapshot: VersionId::try_from_i64(3).unwrap(),
        };
        store
            .replace_pinned(Some((&old.job_id, &old)), &new_job.job_id, &new_job, retention)
            .unwrap();

        assert!(store.get(&old.job_id).unwrap().is_some());
        assert!(store.get(&new_job.job_id).unwrap().is_some());
        assert!(backend.get(&TestStatusIndex.partition(), &old_index_key).unwrap().is_some());
    }

    #[test]
    fn replace_without_a_pin_drops_the_previous_hot_row() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store = IndexedEntityStore::new(backend, "test_jobs", vec![Arc::new(TestStatusIndex)]);
        let old = create_test_job("job-old", JobStatus::Running);
        let new_job = create_test_job("job-new", JobStatus::Running);
        store.insert(&old.job_id, &old).unwrap();
        store.replace(Some((&old.job_id, &old)), &new_job.job_id, &new_job).unwrap();
        assert!(store.get(&old.job_id).unwrap().is_none());
        assert!(store.get(&new_job.job_id).unwrap().is_some());
    }

    #[test]
    fn test_insert_creates_entity_and_index() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        let job = create_test_job("job1", JobStatus::Running);
        store.insert(&job.job_id, &job).unwrap();

        // Verify entity exists
        let retrieved = store.get(&job.job_id).unwrap();
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().job_id, job.job_id);

        // Verify index entry exists (status=Running=2)
        let running_jobs = store.scan_by_index(0, Some(&[2]), None).unwrap();
        assert_eq!(running_jobs.len(), 1);
        assert_eq!(running_jobs[0].0, job.job_id);
    }

    #[test]
    fn test_get_latest_by_index_prefix_returns_none_when_index_partition_is_missing() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        backend.drop_partition(&Partition::new("test_jobs_status_idx")).unwrap();

        let result = store.get_latest_by_index_prefix(0, &[2]).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_update_changes_index_entry() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        // Insert with Running status
        let mut job = create_test_job("job1", JobStatus::Running);
        store.insert(&job.job_id, &job).unwrap();

        // Update to Completed
        job.status = JobStatus::Completed;
        job.finished_at = Some(job.created_at + 1000);
        job.message = Some("Done".to_string());
        store.update(&job.job_id, &job).unwrap();

        // Verify old index entry removed (Running=2)
        let running_jobs = store.scan_by_index(0, Some(&[2]), None).unwrap();
        assert_eq!(running_jobs.len(), 0);

        // Verify new index entry exists (Completed=4)
        let completed_jobs = store.scan_by_index(0, Some(&[4]), None).unwrap();
        assert_eq!(completed_jobs.len(), 1);
        assert_eq!(completed_jobs[0].0, job.job_id);
    }

    #[test]
    fn test_replace_deletes_previous_key_and_index_without_reread() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        let old_job = create_test_job("job1", JobStatus::Running);
        store.insert(&old_job.job_id, &old_job).unwrap();

        let mut new_job = create_test_job("job2", JobStatus::Completed);
        new_job.finished_at = Some(new_job.created_at + 1000);
        store
            .replace(Some((&old_job.job_id, &old_job)), &new_job.job_id, &new_job)
            .unwrap();

        assert!(store.get(&old_job.job_id).unwrap().is_none());
        assert_eq!(store.get(&new_job.job_id).unwrap().unwrap().job_id, new_job.job_id);
        assert!(store.scan_by_index(0, Some(&[2]), None).unwrap().is_empty());
        let completed = store.scan_by_index(0, Some(&[4]), None).unwrap();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0].0, new_job.job_id);
    }

    #[test]
    fn test_delete_removes_entity_and_index() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        let job = create_test_job("job1", JobStatus::Running);
        store.insert(&job.job_id, &job).unwrap();

        // Delete
        store.delete(&job.job_id).unwrap();

        // Verify entity gone
        let retrieved = store.get(&job.job_id).unwrap();
        assert!(retrieved.is_none());

        // Verify index entry gone
        let running_jobs = store.scan_by_index(0, Some(&[2]), None).unwrap();
        assert_eq!(running_jobs.len(), 0);
    }

    #[test]
    fn test_scan_by_index_with_multiple_statuses() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        // Insert jobs with different statuses
        let job1 = create_test_job("job1", JobStatus::Running);
        let job2 = create_test_job("job2", JobStatus::Running);
        let job3 = create_test_job("job3", JobStatus::Completed);

        store.insert(&job1.job_id, &job1).unwrap();
        store.insert(&job2.job_id, &job2).unwrap();
        store.insert(&job3.job_id, &job3).unwrap();

        // Query Running jobs
        let running = store.scan_by_index(0, Some(&[2]), None).unwrap();
        assert_eq!(running.len(), 2);

        // Query Completed jobs
        let completed = store.scan_by_index(0, Some(&[4]), None).unwrap();
        assert_eq!(completed.len(), 1);

        // Query New jobs (none)
        let new_jobs = store.scan_by_index(0, Some(&[0]), None).unwrap();
        assert_eq!(new_jobs.len(), 0);
    }

    #[test]
    fn test_get_latest_by_index_prefix_returns_last_matching_entry() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        let mut older = create_test_job("job-old", JobStatus::Running);
        older.created_at = 100;
        older.updated_at = 100;

        let mut newer = create_test_job("job-new", JobStatus::Running);
        newer.created_at = 200;
        newer.updated_at = 200;

        let mut completed = create_test_job("job-done", JobStatus::Completed);
        completed.created_at = 300;
        completed.updated_at = 300;

        store.insert(&older.job_id, &older).unwrap();
        store.insert(&newer.job_id, &newer).unwrap();
        store.insert(&completed.job_id, &completed).unwrap();

        let latest = store.get_latest_by_index_prefix(0, &[2]).unwrap().expect("latest running");
        assert_eq!(latest.0, newer.job_id);
        assert_eq!(latest.1.created_at, 200);
    }

    #[tokio::test]
    async fn test_async_operations() {
        let backend: Arc<dyn StorageBackend> = Arc::new(InMemoryBackend::new());
        let store =
            IndexedEntityStore::new(backend.clone(), "test_jobs", vec![Arc::new(TestStatusIndex)]);

        let job = create_test_job("job1", JobStatus::Running);
        let job_id = job.job_id.clone();

        // Async insert
        store.insert_async(job_id.clone(), job.clone()).await.unwrap();

        // Async get
        let retrieved = store.get_async(job_id.clone()).await.unwrap();
        assert!(retrieved.is_some());

        // Async scan
        let running = store.scan_by_index_async(0, Some(vec![2]), None).await.unwrap();
        assert_eq!(running.len(), 1);

        let latest = store.get_latest_by_index_prefix_async(0, vec![2]).await.unwrap();
        assert_eq!(latest.expect("latest running").0, job_id);

        let queued_job = create_test_job("job2", JobStatus::Queued);
        let completed_job = create_test_job("job3", JobStatus::Completed);
        store
            .insert_batch_async(vec![
                (queued_job.job_id.clone(), queued_job.clone()),
                (completed_job.job_id.clone(), completed_job.clone()),
            ])
            .await
            .unwrap();

        let queued = store.scan_by_index_async(0, Some(vec![1]), None).await.unwrap();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].0, queued_job.job_id);

        // Async delete
        store.delete_async(job_id.clone()).await.unwrap();

        let retrieved = store.get_async(job_id).await.unwrap();
        assert!(retrieved.is_none());
    }
}
