//! RocksDB implementation of the StorageBackend trait.
//!
//! This module provides a concrete implementation of `StorageBackend` using RocksDB
//! as the underlying storage engine. Logical partitions are encoded as key prefixes
//! inside a small fixed set of physical RocksDB column families.

use std::sync::Arc;

use kalamdb_configs::RocksDbSettings;
use rocksdb::{
    BoundColumnFamily, Cache, IteratorMode, Options, PrefixRange, WriteBatch, WriteBufferManager,
    WriteOptions, DB,
};

use super::{
    cf_tuning::{apply_cf_settings, db_write_buffer_budget_for_cfs},
    group_commit::WalGroupCommit,
    init::{create_block_options_with_cache, new_block_cache},
    keyspace::{
        decode_logical_partition_registry_key, encode_physical_key, logical_partition_registry_key,
        logical_partition_registry_prefix, next_prefix_bound, partition_key_prefix,
        partition_prefix_len, physical_cf_for_partition, physical_key, SYSTEM_META_CF,
    },
    restore::{mark_restore_staging_ready, restore_staging_path},
};
use crate::storage_trait::{
    KvIterator, Operation, Partition, Result, StorageBackend, StorageError, StorageStats,
};

const ESTIMATE_NUM_KEYS_PROPERTY: &str = "rocksdb.estimate-num-keys";
const ESTIMATE_LIVE_DATA_SIZE_PROPERTY: &str = "rocksdb.estimate-live-data-size";
const ACTIVE_MEMTABLE_ENTRIES_PROPERTY: &str = "rocksdb.num-entries-active-mem-table";
const IMM_MEMTABLE_ENTRIES_PROPERTY: &str = "rocksdb.num-entries-imm-mem-tables";
const ACTIVE_MEMTABLE_SIZE_PROPERTY: &str = "rocksdb.cur-size-active-mem-table";
const LIVE_SST_FILES_SIZE_PROPERTY: &str = "rocksdb.live-sst-files-size";
const TOTAL_SST_FILES_SIZE_PROPERTY: &str = "rocksdb.total-sst-files-size";
const ALL_MEMTABLES_SIZE_PROPERTY: &str = "rocksdb.cur-size-all-mem-tables";
const PENDING_COMPACTION_BYTES_PROPERTY: &str = "rocksdb.estimate-pending-compaction-bytes";

fn prefix_scan_readopts(prefix: Vec<u8>) -> rocksdb::ReadOptions {
    let mut readopts = rocksdb::ReadOptions::default();
    readopts.set_iterate_range(PrefixRange(prefix));
    readopts.set_async_io(true);
    readopts
}

/// Drop the partition prefix and keep RocksDB's value allocation.
///
/// `Box<[u8]>::into_vec` reuses the buffer. Copying the value again made every
/// hot scan pay a second allocation of the same row.
fn owned_logical_entry(
    partition_prefix_len: usize,
    key: Box<[u8]>,
    value: Box<[u8]>,
) -> (Vec<u8>, Vec<u8>) {
    let mut logical_key = key.into_vec();
    logical_key.drain(..partition_prefix_len);
    (logical_key, value.into_vec())
}

unsafe extern "C" {
    fn rocksdb_flushoptions_set_allow_write_stall(opt: *mut std::ffi::c_void, value: u8);
}

/// Flush options that wait for completion but do not block forever on write-stall.
///
/// rust-rocksdb 0.25 only exposes `set_wait`. With RocksDB's default
/// `allow_write_stall=false`, `FlushMemTable` calls
/// `WaitUntilFlushWouldNotStallWrites`, which can wait indefinitely on `bg_cv_`
/// when L0 / compaction pressure never clears.
///
/// The supported setter is the C API `rocksdb_flushoptions_set_allow_write_stall`.
/// The Rust wrapper is a single raw pointer to that C options object.
fn flush_options_allow_write_stall() -> rocksdb::FlushOptions {
    let mut flush_opts = rocksdb::FlushOptions::default();
    flush_opts.set_wait(true);

    debug_assert_eq!(
        std::mem::size_of::<rocksdb::FlushOptions>(),
        std::mem::size_of::<*mut ()>(),
        "FlushOptions must stay a single raw pointer so the C setter can be called"
    );
    // SAFETY: rocksdb 0.25 `FlushOptions` is `{ inner: *mut rocksdb_flushoptions_t }`.
    // The pointer is passed to the official C setter; the C++ field layout is not poked.
    unsafe {
        let inner = *(std::ptr::from_ref(&flush_opts) as *const *mut std::ffi::c_void);
        assert!(!inner.is_null(), "FlushOptions inner pointer is null");
        rocksdb_flushoptions_set_allow_write_stall(inner, 1);
    }

    flush_opts
}

/// Memtable flush is not WAL durability. Callers that shut down or take a backup
/// need the column-family flush error instead of a logged success.
fn memtable_flush_error(failures: &[(String, String)]) -> Result<()> {
    if failures.is_empty() {
        return Ok(());
    }
    let detail = failures
        .iter()
        .map(|(column_family, error)| format!("{column_family}: {error}"))
        .collect::<Vec<_>>()
        .join("; ");
    Err(StorageError::IoError(format!(
        "memtable flush failed for {} column family(s): {detail}",
        failures.len()
    )))
}

/// RocksDB implementation of the StorageBackend trait.
pub struct RocksDBBackend {
    db: Arc<DB>,
    write_opts: WriteOptions,
    settings: RocksDbSettings,
    block_cache: Cache,
    write_buffer_manager: Option<WriteBufferManager>,
    wal_group: WalGroupCommit,
    sync_writes: bool,
    // Apply batches have an explicit sync boundary even when ordinary
    // writes are asynchronous. Their WAL records must exist at that boundary.
    apply_opts: WriteOptions,
    known_cf_names: std::sync::RwLock<Vec<String>>,
    logical_partition_names: std::sync::RwLock<Vec<String>>,
}

impl RocksDBBackend {
    fn new_internal(
        db: Arc<DB>,
        sync_writes: bool,
        disable_wal: bool,
        settings: RocksDbSettings,
        block_cache: Cache,
        write_buffer_manager: Option<WriteBufferManager>,
    ) -> Self {
        let group_wal = sync_writes && !disable_wal;
        let mut write_opts = WriteOptions::default();
        write_opts.set_sync(!group_wal && sync_writes);
        write_opts.disable_wal(disable_wal);
        let backend = Self {
            db,
            write_opts,
            settings,
            block_cache,
            write_buffer_manager,
            wal_group: WalGroupCommit::new(),
            sync_writes: group_wal,
            apply_opts: WriteOptions::default(),
            known_cf_names: std::sync::RwLock::new(Vec::new()),
            logical_partition_names: std::sync::RwLock::new(Vec::new()),
        };
        backend
            .load_logical_partitions()
            .expect("failed to load persisted RocksDB logical partition registry");
        backend
    }

    /// Creates a new RocksDB backend with the given database handle.
    pub fn new(db: Arc<DB>) -> Self {
        let settings = RocksDbSettings::default();
        let block_cache = new_block_cache(settings.block_cache_size);
        Self::new_internal(db, false, false, settings, block_cache, None)
    }

    /// Creates a new backend with write options and explicit RocksDB tuning settings.
    pub fn with_options_and_settings(
        db: Arc<DB>,
        sync_writes: bool,
        disable_wal: bool,
        settings: RocksDbSettings,
    ) -> Self {
        let block_cache = new_block_cache(settings.block_cache_size);
        Self::new_internal(db, sync_writes, disable_wal, settings, block_cache, None)
    }

    /// Creates a new backend using the same block cache used to open existing column families.
    pub(crate) fn with_options_settings_and_cache(
        db: Arc<DB>,
        sync_writes: bool,
        disable_wal: bool,
        settings: RocksDbSettings,
        block_cache: Cache,
        write_buffer_manager: WriteBufferManager,
    ) -> Self {
        Self::new_internal(
            db,
            sync_writes,
            disable_wal,
            settings,
            block_cache,
            Some(write_buffer_manager),
        )
    }

    /// Set the known physical column family names.
    pub fn set_known_cf_names(&self, names: Vec<String>) {
        for name in &names {
            if name != "default" && name != physical_cf_for_partition(name) {
                self.track_logical_partition(name);
            }
        }
        *self.known_cf_names.write().unwrap() = names;
        self.sync_write_buffer_budget();
    }

    fn sync_write_buffer_budget(&self) {
        let Some(manager) = &self.write_buffer_manager else {
            return;
        };
        let budget = match self.known_cf_names.read() {
            Ok(names) => db_write_buffer_budget_for_cfs(&self.settings, &names),
            Err(_) => db_write_buffer_budget_for_cfs(&self.settings, &[]),
        };
        if manager.get_buffer_size() != budget {
            manager.set_buffer_size(budget);
        }
    }

    fn get_cf(&self, partition: &Partition) -> Result<Arc<BoundColumnFamily<'_>>> {
        // Only hot data/index partitions own dedicated physical families.
        // System metadata, system indexes, and Raft always use their canonical CFs.
        let physical = physical_cf_for_partition(partition.name());
        let cf_name =
            if matches!(physical, "hot_data" | "hot_index") && partition.name() != physical {
                partition.name()
            } else {
                physical
            };
        self.db
            .cf_handle(cf_name)
            .ok_or_else(|| StorageError::PartitionNotFound(cf_name.to_string()))
    }

    fn ensure_physical_cf(&self, cf_name: &str) -> Result<()> {
        if self.db.cf_handle(cf_name).is_some() {
            self.track_physical_cf(cf_name);
            return Ok(());
        }

        let mut opts = Options::default();
        apply_cf_settings(&mut opts, &self.settings, cf_name);
        opts.set_block_based_table_factory(&create_block_options_with_cache(&self.block_cache));

        match self.db.create_cf(cf_name, &opts) {
            Ok(()) => {
                self.track_physical_cf(cf_name);
                Ok(())
            },
            Err(e) => {
                let msg = e.to_string();
                if msg.contains("Column family already exists")
                    || msg.contains("column family already exists")
                {
                    self.track_physical_cf(cf_name);
                    return Ok(());
                }
                Err(StorageError::IoError(msg))
            },
        }
    }

    fn track_physical_cf(&self, cf_name: &str) {
        let added = if let Ok(mut names) = self.known_cf_names.write() {
            if names.iter().any(|name| name == cf_name) {
                false
            } else {
                names.push(cf_name.to_string());
                true
            }
        } else {
            false
        };
        if added {
            self.sync_write_buffer_budget();
        }
    }

    fn track_logical_partition(&self, partition_name: &str) {
        if let Ok(mut names) = self.logical_partition_names.write() {
            if !names.iter().any(|name| name == partition_name) {
                names.push(partition_name.to_string());
            }
        }
    }

    fn load_logical_partitions(&self) -> Result<()> {
        let Some(cf) = self.db.cf_handle(SYSTEM_META_CF) else {
            return Ok(());
        };
        let prefix = logical_partition_registry_prefix();
        let readopts = prefix_scan_readopts(prefix.clone());

        let mut names = Vec::new();
        for entry in self.db.iterator_cf_opt(
            &cf,
            readopts,
            IteratorMode::From(prefix.as_slice(), rocksdb::Direction::Forward),
        ) {
            let (key, _) = entry.map_err(|err| StorageError::IoError(err.to_string()))?;
            if !key.starts_with(&prefix) {
                break;
            }
            let partition = decode_logical_partition_registry_key(&key).ok_or_else(|| {
                StorageError::SerializationError(
                    "malformed persisted logical partition registry key".to_string(),
                )
            })?;
            names.push(partition.to_string());
        }

        let mut tracked = self.logical_partition_names.write().map_err(|err| {
            StorageError::Other(format!("partition registry lock poisoned: {err}"))
        })?;
        *tracked = names;
        Ok(())
    }

    fn persist_logical_partition(&self, partition_name: &str) -> Result<()> {
        let cf = self
            .db
            .cf_handle(SYSTEM_META_CF)
            .ok_or_else(|| StorageError::PartitionNotFound(SYSTEM_META_CF.to_string()))?;
        self.db
            .put_cf_opt(&cf, logical_partition_registry_key(partition_name), b"", &self.write_opts)
            .map_err(|e| StorageError::IoError(e.to_string()))?;
        self.durable_after_write()
    }

    fn remove_logical_partition(&self, partition_name: &str) -> Result<()> {
        let cf = self
            .db
            .cf_handle(SYSTEM_META_CF)
            .ok_or_else(|| StorageError::PartitionNotFound(SYSTEM_META_CF.to_string()))?;
        self.db
            .delete_cf_opt(&cf, logical_partition_registry_key(partition_name), &self.write_opts)
            .map_err(|e| StorageError::IoError(e.to_string()))?;
        self.durable_after_write()
    }

    fn durable_after_write(&self) -> Result<()> {
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::WAL_FSYNC_ERROR)
            && !kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::SKIP_WAL_FSYNC)
        {
            return Err(StorageError::IoError("injected WAL fsync failure".into()));
        }
        if self.sync_writes {
            self.wal_group.wait_durable(&self.db)?;
        }
        Ok(())
    }

    fn guard_write_failpoints(&self) -> Result<()> {
        kalamdb_commons::failpoint::guard_io("store.write")
            .map_err(|err| StorageError::IoError(err.to_string()))?;
        Ok(())
    }

    fn write_batch(&self, operations: Vec<Operation>, opts: &WriteOptions) -> Result<()> {
        self.guard_write_failpoints()?;
        let _backend = kalamdb_observability::dml_stage::stage_guard(
            kalamdb_observability::dml_stage::DmlStage::BackendSubmit,
        );
        if kalamdb_observability::dml_stage::tracing_enabled() {
            let submitted_bytes = operations
                .iter()
                .map(|op| match op {
                    Operation::Put { key, value, .. } => key.len() + value.len(),
                    Operation::Delete { key, .. } => key.len(),
                })
                .sum::<usize>() as u64;
            kalamdb_observability::dml_stage::add_units(
                kalamdb_observability::dml_stage::DmlStage::BackendSubmit,
                operations.len() as u64,
            );
            kalamdb_observability::dml_stage::add_count(
                kalamdb_observability::dml_stage::DmlCount::SubmittedBytes,
                submitted_bytes,
            );
        }
        let _span = kalamdb_observability::kdb_debug_span_entered!(
            "rocksdb.batch",
            op_count = operations.len()
        );

        if operations.is_empty() {
            return Ok(());
        }

        // Reserve a small initial buffer, capped for bulk imports.
        let mut batch = WriteBatch::with_capacity_bytes(operations.len().min(1024) * 96);
        // The common single-row put and PK put touch different families.
        // Reuse one physical key buffer instead of building a partition cache.
        if operations.len() <= 2 {
            let mut buffer = Vec::with_capacity(96);
            for operation in &operations {
                match operation {
                    Operation::Put {
                        partition,
                        key,
                        value,
                    } => {
                        encode_physical_key(&mut buffer, partition.name(), key);
                        batch.put_cf(&self.get_cf(partition)?, &buffer, value);
                    },
                    Operation::Delete { partition, key } => {
                        encode_physical_key(&mut buffer, partition.name(), key);
                        batch.delete_cf(&self.get_cf(partition)?, &buffer);
                    },
                }
            }
        } else {
            self.append_batch_operations(&mut batch, &operations)?;
        }
        self.db.write_opt(batch, opts).map_err(|e| StorageError::IoError(e.to_string()))
    }

    fn append_batch_operations(
        &self,
        batch: &mut WriteBatch,
        operations: &[Operation],
    ) -> Result<()> {
        // Most write batches touch 1-4 partitions (row, pk index, raft log);
        // linear lookup over borrowed names avoids per-batch HashMap + String allocations.
        let mut partition_cache: Vec<(&str, Arc<BoundColumnFamily<'_>>, Vec<u8>)> =
            Vec::with_capacity(operations.len().min(4));
        let mut physical_key = Vec::with_capacity(64);

        for op in operations {
            let (partition, key, value) = match op {
                Operation::Put {
                    partition,
                    key,
                    value,
                } => (partition, key.as_slice(), Some(value.as_slice())),
                Operation::Delete { partition, key } => (partition, key.as_slice(), None),
            };

            let partition_name = partition.name();
            let entry_idx =
                match partition_cache.iter().position(|(name, _, _)| *name == partition_name) {
                    Some(idx) => idx,
                    None => {
                        let cf = self.get_cf(partition)?;
                        partition_cache.push((
                            partition_name,
                            cf,
                            partition_key_prefix(partition_name),
                        ));
                        partition_cache.len() - 1
                    },
                };
            let (_, cf, prefix) = &partition_cache[entry_idx];
            physical_key.clear();
            physical_key.reserve(prefix.len() + key.len());
            physical_key.extend_from_slice(prefix);
            physical_key.extend_from_slice(key);

            match value {
                Some(value) => batch.put_cf(cf, &physical_key, value),
                None => batch.delete_cf(cf, &physical_key),
            }
        }

        Ok(())
    }

    fn tracked_cf_names(&self) -> Vec<String> {
        match self.known_cf_names.read() {
            Ok(names) if names.is_empty() => vec!["default".to_string()],
            Ok(names) => names.clone(),
            Err(_) => vec!["default".to_string()],
        }
    }

    fn tracked_partition_count(&self) -> usize {
        match self.logical_partition_names.read() {
            Ok(names) => names.iter().filter(|name| name.as_str() != "default").count(),
            Err(_) => 0,
        }
    }

    fn sum_cf_property(&self, property_name: &str) -> u64 {
        self.tracked_cf_names()
            .into_iter()
            .filter_map(|cf_name| self.db.cf_handle(&cf_name))
            .filter_map(|cf| self.db.property_int_value_cf(&cf, property_name).ok().flatten())
            .sum()
    }

    fn cf_has_unflushed_entries(&self, cf: &Arc<BoundColumnFamily<'_>>) -> bool {
        let active = self
            .db
            .property_int_value_cf(cf, ACTIVE_MEMTABLE_ENTRIES_PROPERTY)
            .ok()
            .flatten();
        let imm = self.db.property_int_value_cf(cf, IMM_MEMTABLE_ENTRIES_PROPERTY).ok().flatten();
        match (active, imm) {
            (Some(a), Some(i)) => a > 0 || i > 0,
            _ => true,
        }
    }
}

impl StorageBackend for RocksDBBackend {
    fn get(&self, partition: &Partition, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _span = kalamdb_observability::kdb_trace_span_entered!(
            "rocksdb.get",
            partition = %partition.name(),
            physical_cf = physical_cf_for_partition(partition.name())
        );
        let cf = self.get_cf(partition)?;
        kalamdb_observability::dml_stage::add_count(
            kalamdb_observability::dml_stage::DmlCount::BackendLookup,
            1,
        );
        let physical_key = physical_key(partition.name(), key);
        self.db
            .get_pinned_cf(&cf, physical_key)
            .map(|value| {
                value.map(|slice| {
                    kalamdb_observability::dml_stage::add_count(
                        kalamdb_observability::dml_stage::DmlCount::FetchedBytes,
                        slice.len() as u64,
                    );
                    slice.to_vec()
                })
            })
            .map_err(|e| StorageError::IoError(e.to_string()))
    }

    fn visit_latest_indexed(
        &self,
        index: &Partition,
        rows: &Partition,
        prefixes: &[&[u8]],
        visit: &mut crate::storage_trait::LatestIndexedVisitor<'_>,
    ) -> Result<()> {
        if prefixes.is_empty() {
            return Ok(());
        }
        let index_cf = match self.get_cf(index) {
            Ok(cf) => cf,
            Err(StorageError::PartitionNotFound(_)) => return Ok(()),
            Err(error) => return Err(error),
        };
        // Pin both reads at the same sequence. A replacement between the
        // seek and the get must not turn a live index hit into a false miss.
        let snapshot = self.db.snapshot();
        let index_options = |bound| {
            let mut opts = rocksdb::ReadOptions::default();
            opts.set_snapshot(&snapshot);
            opts.set_total_order_seek(true);
            opts.set_iterate_range(PrefixRange(bound));
            opts
        };

        if prefixes.len() > 1 {
            // Every possible hit sorts at or above the smallest encoded prefix,
            // even for unsorted input and user-scoped keys. An append-only batch
            // therefore needs just one forward seek past the old index entries.
            let minimum = prefixes.iter().copied().min().expect("nonempty batch");
            let opts = index_options(partition_key_prefix(index.name()));
            let mut probe = self.db.raw_iterator_cf_opt(&index_cf, opts);
            probe.seek(physical_key(index.name(), minimum));
            if !probe.valid() {
                // Only a clean end of range proves absence. A read error must
                // abort the caller's uniqueness check.
                return probe.status().map_err(|err| StorageError::IoError(err.to_string()));
            }
        }

        let mut row_opts = rocksdb::ReadOptions::default();
        row_opts.set_snapshot(&snapshot);
        let index_start = partition_prefix_len(index.name());
        let mut hits = Vec::new();
        for (position, &prefix) in prefixes.iter().enumerate() {
            // Bound both ends *inside* RocksDB. Checking starts_with after a
            // partition-wide reverse seek lets each miss traverse all earlier
            // deletion markers left behind by a hot-to-cold flush.
            let opts = index_options(physical_key(index.name(), prefix));
            let mut iter = self.db.raw_iterator_cf_opt(&index_cf, opts);
            iter.seek_to_last();
            let Some((entry, key)) = iter.item() else {
                iter.status().map_err(|err| StorageError::IoError(err.to_string()))?;
                continue;
            };
            if !entry.get(index_start..).is_some_and(|logical| logical.starts_with(prefix)) {
                continue;
            }
            let body_key = physical_key(rows.name(), key);
            if prefixes.len() > 1 {
                hits.push((position, body_key));
                continue;
            }
            // Keep the point lookup pinned. No copied index key or MultiGet.
            let row_cf = self.get_cf(rows)?;
            kalamdb_observability::dml_stage::add_count(
                kalamdb_observability::dml_stage::DmlCount::BackendLookup,
                1,
            );
            if let Some(body) = self
                .db
                .get_pinned_cf_opt(&row_cf, body_key, &row_opts)
                .map_err(|err| StorageError::IoError(err.to_string()))?
            {
                kalamdb_observability::dml_stage::add_count(
                    kalamdb_observability::dml_stage::DmlCount::FetchedBytes,
                    body.len() as u64,
                );
                visit(position, key, &body)?;
            }
            return Ok(());
        }
        if hits.is_empty() {
            return Ok(());
        }
        let row_cf = self.get_cf(rows)?;
        let row_start = partition_prefix_len(rows.name());
        kalamdb_observability::dml_stage::add_count(
            kalamdb_observability::dml_stage::DmlCount::BackendLookup,
            hits.len() as u64,
        );
        for chunk in hits.chunks(512) {
            let keys = chunk.iter().map(|(_, key)| key.as_slice());
            let values = self.db.batched_multi_get_cf_opt(&row_cf, keys, false, &row_opts);
            for ((position, key), value) in chunk.iter().zip(values) {
                if let Some(body) = value.map_err(|err| StorageError::IoError(err.to_string()))? {
                    kalamdb_observability::dml_stage::add_count(
                        kalamdb_observability::dml_stage::DmlCount::FetchedBytes,
                        body.len() as u64,
                    );
                    visit(*position, &key[row_start..], &body)?;
                }
            }
        }
        Ok(())
    }

    fn get_many(&self, partition: &Partition, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let cf = self.get_cf(partition)?;
        kalamdb_observability::dml_stage::add_count(
            kalamdb_observability::dml_stage::DmlCount::BackendLookup,
            keys.len() as u64,
        );
        let physical_keys: Vec<Vec<u8>> =
            keys.iter().map(|key| physical_key(partition.name(), key)).collect();
        let lookups = physical_keys.iter().map(|key| (&cf, key.as_slice()));
        self.db
            .multi_get_cf(lookups)
            .into_iter()
            .map(|value| {
                value
                    .inspect(|bytes| {
                        if let Some(bytes) = bytes.as_ref() {
                            kalamdb_observability::dml_stage::add_count(
                                kalamdb_observability::dml_stage::DmlCount::FetchedBytes,
                                bytes.len() as u64,
                            );
                        }
                    })
                    .map_err(|error| StorageError::IoError(error.to_string()))
            })
            .collect()
    }

    fn put(&self, partition: &Partition, key: &[u8], value: &[u8]) -> Result<()> {
        if crate::write_coalesce::buffer_put(self.coalesce_token(), partition, key, value) {
            return Ok(());
        }
        self.guard_write_failpoints()?;
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::DROP_ACKED_WRITE) {
            return Ok(());
        }
        let _span = kalamdb_observability::kdb_trace_span_entered!(
            "rocksdb.put",
            partition = %partition.name(),
            physical_cf = physical_cf_for_partition(partition.name()),
            value_len = value.len()
        );
        let cf = self.get_cf(partition)?;
        let physical_key = physical_key(partition.name(), key);
        self.db
            .put_cf_opt(&cf, physical_key, value, &self.write_opts)
            .map_err(|e| StorageError::IoError(e.to_string()))?;
        self.durable_after_write()
    }

    fn delete(&self, partition: &Partition, key: &[u8]) -> Result<()> {
        if crate::write_coalesce::buffer_delete(self.coalesce_token(), partition, key) {
            return Ok(());
        }
        self.guard_write_failpoints()?;
        let _span = kalamdb_observability::kdb_trace_span_entered!(
            "rocksdb.delete",
            partition = %partition.name(),
            physical_cf = physical_cf_for_partition(partition.name())
        );
        let cf = self.get_cf(partition)?;
        let physical_key = physical_key(partition.name(), key);
        self.db
            .delete_cf_opt(&cf, physical_key, &self.write_opts)
            .map_err(|e| StorageError::IoError(e.to_string()))?;
        self.durable_after_write()
    }

    fn batch(&self, operations: Vec<Operation>) -> Result<()> {
        let Some(operations) =
            crate::write_coalesce::buffer_operations(self.coalesce_token(), operations)
        else {
            return Ok(());
        };
        if operations.is_empty() {
            return Ok(());
        }
        self.guard_write_failpoints()?;
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::DROP_ACKED_WRITE) {
            return Ok(());
        }
        self.write_batch(operations, &self.write_opts)?;
        self.durable_after_write()
    }

    fn batch_unsynced(&self, operations: Vec<Operation>) -> Result<()> {
        self.guard_write_failpoints()?;
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::DROP_ACKED_WRITE) {
            return Ok(());
        }
        self.write_batch(operations, &self.apply_opts)
    }

    fn sync_wal(&self) -> Result<()> {
        // Raft calls this once per group, before effects and acknowledgements.
        // An explicit sync cannot depend on the ordinary write policy.
        kalamdb_commons::failpoint::guard_io("store.wal")
            .map_err(|err| StorageError::IoError(err.to_string()))?;
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::SKIP_WAL_FSYNC) {
            return Ok(());
        }
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::WAL_FSYNC_ERROR) {
            return Err(StorageError::IoError("injected WAL fsync failure".into()));
        }
        self.wal_group.wait_durable(&self.db)
    }

    fn scan(
        &self,
        partition: &Partition,
        prefix: Option<&[u8]>,
        start_key: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<KvIterator<'_>> {
        let _span = kalamdb_observability::kdb_trace_span_entered!(
            "rocksdb.scan",
            partition = %partition.name(),
            physical_cf = physical_cf_for_partition(partition.name()),
            has_prefix = prefix.is_some(),
            limit = ?limit
        );
        use rocksdb::Direction;

        let cf = self.get_cf(partition)?;
        let snapshot = self.db.snapshot();
        let partition_prefix = partition_key_prefix(partition.name());
        let user_prefix = prefix.map(|p| p.to_vec());
        let physical_prefix = user_prefix.as_ref().map_or_else(
            || partition_prefix.clone(),
            |prefix| {
                let mut physical_prefix = partition_prefix.clone();
                physical_prefix.extend_from_slice(prefix);
                physical_prefix
            },
        );
        let physical_start = start_key.map(|start| {
            let mut physical_start = partition_prefix.clone();
            physical_start.extend_from_slice(start);
            physical_start
        });

        let iter_mode = if let Some(start) = &physical_start {
            IteratorMode::From(start.as_slice(), Direction::Forward)
        } else {
            IteratorMode::From(physical_prefix.as_slice(), Direction::Forward)
        };

        let mut readopts = prefix_scan_readopts(physical_prefix.clone());
        readopts.set_snapshot(&snapshot);
        let inner = self.db.iterator_cf_opt(&cf, readopts, iter_mode);

        struct SnapshotScanIter<'a, D: rocksdb::DBAccess> {
            _snapshot: rocksdb::SnapshotWithThreadMode<'a, D>,
            inner: rocksdb::DBIteratorWithThreadMode<'a, D>,
            partition_prefix: Vec<u8>,
            user_prefix: Option<Vec<u8>>,
            remaining: Option<usize>,
            trace: bool,
            started: Option<std::time::Instant>,
        }

        impl<'a, D: rocksdb::DBAccess> Iterator for SnapshotScanIter<'a, D> {
            type Item = Result<(Vec<u8>, Vec<u8>)>;

            fn next(&mut self) -> Option<Self::Item> {
                if self.trace && self.started.is_none() {
                    self.started = Some(std::time::Instant::now());
                }
                if let Some(0) = self.remaining {
                    return None;
                }

                match self.inner.next()? {
                    Ok((k, v)) => {
                        if !k.starts_with(&self.partition_prefix) {
                            return None;
                        }
                        let logical_key = &k[self.partition_prefix.len()..];
                        if let Some(ref prefix) = self.user_prefix {
                            if !logical_key.starts_with(prefix) {
                                return None;
                            }
                        }
                        if let Some(ref mut left) = self.remaining {
                            if *left > 0 {
                                *left -= 1;
                            }
                        }
                        if self.trace {
                            kalamdb_observability::dml_stage::add_count(
                                kalamdb_observability::dml_stage::DmlCount::BackendLookup,
                                1,
                            );
                            kalamdb_observability::dml_stage::add_count(
                                kalamdb_observability::dml_stage::DmlCount::FetchedBytes,
                                v.len() as u64,
                            );
                        }
                        Some(Ok(owned_logical_entry(self.partition_prefix.len(), k, v)))
                    },
                    Err(error) => {
                        Some(Err(StorageError::IoError(format!("rocksdb scan failed: {error}"))))
                    },
                }
            }
        }

        impl<'a, D: rocksdb::DBAccess> Drop for SnapshotScanIter<'a, D> {
            fn drop(&mut self) {
                let Some(start) = self.started else {
                    return;
                };
                kalamdb_observability::dml_stage::record_elapsed(
                    kalamdb_observability::dml_stage::DmlStage::ScanFilter,
                    start.elapsed(),
                );
            }
        }

        let iter = SnapshotScanIter::<DB> {
            _snapshot: snapshot,
            inner,
            partition_prefix,
            user_prefix,
            remaining: limit,
            trace: kalamdb_observability::dml_stage::tracing_enabled(),
            started: None,
        };

        Ok(Box::new(iter))
    }

    fn scan_reverse(
        &self,
        partition: &Partition,
        prefix: Option<&[u8]>,
        start_key: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<KvIterator<'_>> {
        let _span = kalamdb_observability::kdb_trace_span_entered!(
            "rocksdb.scan_reverse",
            partition = %partition.name(),
            has_prefix = prefix.is_some(),
            limit = ?limit
        );
        use rocksdb::Direction;

        let cf = self.get_cf(partition)?;
        let snapshot = self.db.snapshot();
        let partition_prefix = partition_key_prefix(partition.name());
        let user_prefix = prefix.map(|p| p.to_vec());
        let physical_prefix = user_prefix.as_ref().map_or_else(
            || partition_prefix.clone(),
            |prefix| {
                let mut physical_prefix = partition_prefix.clone();
                physical_prefix.extend_from_slice(prefix);
                physical_prefix
            },
        );
        let physical_start = start_key.map(|start| {
            let mut physical_start = partition_prefix.clone();
            physical_start.extend_from_slice(start);
            physical_start
        });

        let mut readopts = prefix_scan_readopts(physical_prefix.clone());
        readopts.set_snapshot(&snapshot);

        let iter_mode = if let Some(start) = &physical_start {
            IteratorMode::From(start.as_slice(), Direction::Reverse)
        } else {
            IteratorMode::End
        };

        let inner = self.db.iterator_cf_opt(&cf, readopts, iter_mode);

        struct SnapshotReverseScanIter<'a, D: rocksdb::DBAccess> {
            _snapshot: rocksdb::SnapshotWithThreadMode<'a, D>,
            inner: rocksdb::DBIteratorWithThreadMode<'a, D>,
            partition_prefix: Vec<u8>,
            user_prefix: Option<Vec<u8>>,
            remaining: Option<usize>,
        }

        impl<'a, D: rocksdb::DBAccess> Iterator for SnapshotReverseScanIter<'a, D> {
            type Item = Result<(Vec<u8>, Vec<u8>)>;

            fn next(&mut self) -> Option<Self::Item> {
                if let Some(0) = self.remaining {
                    return None;
                }

                match self.inner.next()? {
                    Ok((k, v)) => {
                        if !k.starts_with(&self.partition_prefix) {
                            return None;
                        }
                        let logical_key = &k[self.partition_prefix.len()..];
                        if let Some(ref prefix) = self.user_prefix {
                            if !logical_key.starts_with(prefix) {
                                return None;
                            }
                        }
                        if let Some(ref mut left) = self.remaining {
                            if *left > 0 {
                                *left -= 1;
                            }
                        }
                        Some(Ok(owned_logical_entry(self.partition_prefix.len(), k, v)))
                    },
                    Err(error) => Some(Err(StorageError::IoError(format!(
                        "rocksdb reverse scan failed: {error}"
                    )))),
                }
            }
        }

        let iter = SnapshotReverseScanIter::<DB> {
            _snapshot: snapshot,
            inner,
            partition_prefix,
            user_prefix,
            remaining: limit,
        };

        Ok(Box::new(iter))
    }

    fn partition_exists(&self, partition: &Partition) -> bool {
        self.logical_partition_names
            .read()
            .map(|names| names.iter().any(|name| name == partition.name()))
            .unwrap_or(false)
    }

    fn create_partition(&self, partition: &Partition) -> Result<()> {
        let physical = physical_cf_for_partition(partition.name());
        let dedicated_hot =
            matches!(physical, "hot_data" | "hot_index") && partition.name() != physical;
        let target = if dedicated_hot {
            partition.name()
        } else {
            physical
        };
        if self.partition_exists(partition) {
            if self.db.cf_handle(target).is_some() {
                return Ok(());
            }
            return Err(StorageError::PartitionNotFound(target.to_string()));
        }
        self.ensure_physical_cf(target)?;
        self.persist_logical_partition(partition.name())?;
        self.track_logical_partition(partition.name());
        Ok(())
    }

    fn list_partitions(&self) -> Result<Vec<Partition>> {
        let names = self.logical_partition_names.read().unwrap();
        let partitions = names
            .iter()
            .filter(|name| *name != "default")
            .map(|name| Partition::new(name.as_str()))
            .collect();
        Ok(partitions)
    }

    fn drop_partition(&self, partition: &Partition) -> Result<()> {
        let physical = physical_cf_for_partition(partition.name());
        let dedicated_hot =
            matches!(physical, "hot_data" | "hot_index") && partition.name() != physical;
        let was_tracked = self.partition_exists(partition);

        if dedicated_hot && !was_tracked {
            return Ok(());
        }
        if dedicated_hot {
            self.db
                .drop_cf(partition.name())
                .map_err(|e| StorageError::IoError(e.to_string()))?;
            if let Ok(mut names) = self.known_cf_names.write() {
                names.retain(|name| name != partition.name());
            }
            self.sync_write_buffer_budget();
            if let Ok(mut names) = self.logical_partition_names.write() {
                names.retain(|n| n != partition.name());
            }
            if was_tracked {
                self.remove_logical_partition(partition.name())?;
            }
            return Ok(());
        }

        let cf = self.get_cf(partition)?;
        let start = partition_key_prefix(partition.name());
        if let Some(end) = next_prefix_bound(&start) {
            self.db
                .delete_range_cf_opt(&cf, start, end, &self.write_opts)
                .map_err(|e| StorageError::IoError(e.to_string()))?;
            self.durable_after_write()?;
        }

        if let Ok(mut names) = self.logical_partition_names.write() {
            names.retain(|n| n != partition.name());
        }
        if was_tracked {
            self.remove_logical_partition(partition.name())?;
        }

        Ok(())
    }

    fn compact_partition(&self, partition: &Partition) -> Result<()> {
        let cf = self.get_cf(partition)?;
        let start = partition_key_prefix(partition.name());
        if let Some(end) = next_prefix_bound(&start) {
            self.db.compact_range_cf(&cf, Some(start.as_slice()), Some(end.as_slice()));
        } else {
            self.db.compact_range_cf(&cf, Some(start.as_slice()), None::<&[u8]>);
        }
        Ok(())
    }

    fn flush_all_memtables(&self) -> Result<()> {
        // Clone names and drop the RwLock before calling into RocksDB.
        // Holding `known_cf_names` across `flush_cf` deadlocks with
        // `create_partition` / `track_physical_cf`, which need the write lock
        // while RocksDB flush can stall waiting for concurrent CF/schema work.
        let names: Vec<String> = self
            .known_cf_names
            .read()
            .map_err(|e| StorageError::Other(format!("lock poisoned: {}", e)))?
            .clone();

        let flush_opts = flush_options_allow_write_stall();
        let mut saw_default = false;
        let mut failures = Vec::new();

        for cf_name in &names {
            if cf_name == "default" {
                saw_default = true;
            }
            if let Some(cf) = self.db.cf_handle(cf_name) {
                if !self.cf_has_unflushed_entries(&cf) {
                    continue;
                }
                if let Err(error) = self.db.flush_cf_opt(&cf, &flush_opts) {
                    log::error!("flush_all_memtables: failed to flush CF '{cf_name}': {error}");
                    failures.push((cf_name.clone(), error.to_string()));
                }
            }
        }
        if !saw_default {
            if let Some(default_cf) = self.db.cf_handle("default") {
                if self.cf_has_unflushed_entries(&default_cf) {
                    if let Err(error) = self.db.flush_cf_opt(&default_cf, &flush_opts) {
                        log::error!("flush_all_memtables: failed to flush default CF: {error}");
                        failures.push(("default".to_string(), error.to_string()));
                    }
                }
            } else if let Err(error) = self.db.flush_opt(&flush_opts) {
                log::error!("flush_all_memtables: failed to flush default CF: {error}");
                failures.push(("default".to_string(), error.to_string()));
            }
        }

        memtable_flush_error(&failures)
    }

    fn backup_to(&self, backup_dir: &std::path::Path) -> crate::storage_trait::Result<()> {
        use rocksdb::{
            backup::{BackupEngine, BackupEngineOptions},
            Env,
        };

        std::fs::create_dir_all(backup_dir).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "Failed to create backup directory '{}': {}",
                backup_dir.display(),
                e
            ))
        })?;

        let opts = BackupEngineOptions::new(backup_dir).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "BackupEngineOptions::new failed: {}",
                e
            ))
        })?;
        let env = Env::new().map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "Failed to create RocksDB Env: {}",
                e
            ))
        })?;
        let mut engine = BackupEngine::open(&opts, &env).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!("Failed to open BackupEngine: {}", e))
        })?;
        engine.create_new_backup_flush(&*self.db, true).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "RocksDB create_new_backup_flush failed: {}",
                e
            ))
        })?;
        Ok(())
    }

    fn restore_from(
        &self,
        backup_dir: &std::path::Path,
        restore_token: &str,
    ) -> crate::storage_trait::Result<()> {
        use rocksdb::{
            backup::{BackupEngine, BackupEngineOptions, RestoreOptions},
            Env,
        };

        if restore_token.is_empty() {
            return Err(crate::storage_trait::StorageError::Other(
                "restore_token cannot be empty".to_string(),
            ));
        }

        let opts = BackupEngineOptions::new(backup_dir).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "BackupEngineOptions::new failed: {}",
                e
            ))
        })?;
        let env = Env::new().map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "Failed to create RocksDB Env: {}",
                e
            ))
        })?;
        let mut engine = BackupEngine::open(&opts, &env).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!("Failed to open BackupEngine: {}", e))
        })?;
        let restore_opts = RestoreOptions::default();

        let db_path = self.db.path();
        let staging_path = restore_staging_path(db_path, restore_token);

        if staging_path.exists() {
            std::fs::remove_dir_all(&staging_path).map_err(|e| {
                crate::storage_trait::StorageError::Other(format!(
                    "Failed to clear stale restore staging dir '{}': {}",
                    staging_path.display(),
                    e
                ))
            })?;
        }

        engine
            .restore_from_latest_backup(&staging_path, &staging_path, &restore_opts)
            .map_err(|e| {
                crate::storage_trait::StorageError::Other(format!(
                    "RocksDB restore_from_latest_backup failed: {}",
                    e
                ))
            })?;
        mark_restore_staging_ready(&staging_path).map_err(|e| {
            crate::storage_trait::StorageError::Other(format!(
                "failed to mark restore staging dir ready: {}",
                e
            ))
        })?;
        Ok(())
    }

    fn stats(&self) -> StorageStats {
        StorageStats::from([
            ("storage_backend".to_string(), "rocksdb".to_string()),
            (
                "storage_partition_count".to_string(),
                self.tracked_partition_count().to_string(),
            ),
            (
                "rocksdb_physical_cf_count".to_string(),
                self.tracked_cf_names().len().to_string(),
            ),
            (
                "rocksdb_estimate_num_keys".to_string(),
                self.sum_cf_property(ESTIMATE_NUM_KEYS_PROPERTY).to_string(),
            ),
            (
                "rocksdb_estimate_live_data_size_bytes".to_string(),
                self.sum_cf_property(ESTIMATE_LIVE_DATA_SIZE_PROPERTY).to_string(),
            ),
            (
                "rocksdb_active_memtable_entries".to_string(),
                self.sum_cf_property(ACTIVE_MEMTABLE_ENTRIES_PROPERTY).to_string(),
            ),
            (
                "rocksdb_immutable_memtable_entries".to_string(),
                self.sum_cf_property(IMM_MEMTABLE_ENTRIES_PROPERTY).to_string(),
            ),
            (
                "rocksdb_active_memtable_size_bytes".to_string(),
                self.sum_cf_property(ACTIVE_MEMTABLE_SIZE_PROPERTY).to_string(),
            ),
            (
                "rocksdb_live_sst_files_size_bytes".to_string(),
                self.sum_cf_property(LIVE_SST_FILES_SIZE_PROPERTY).to_string(),
            ),
            (
                "rocksdb_total_sst_files_size_bytes".to_string(),
                self.sum_cf_property(TOTAL_SST_FILES_SIZE_PROPERTY).to_string(),
            ),
            (
                "rocksdb_memtables_size_bytes".to_string(),
                self.sum_cf_property(ALL_MEMTABLES_SIZE_PROPERTY).to_string(),
            ),
            (
                "rocksdb_pending_compaction_bytes".to_string(),
                self.sum_cf_property(PENDING_COMPACTION_BYTES_PROPERTY).to_string(),
            ),
        ])
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::{encode_key, encode_prefix};
    use kalamdb_configs::RocksDbSettings;
    use tempfile::TempDir;

    use super::{super::init::RocksDbInit, *};

    fn create_test_db() -> (Arc<DB>, TempDir) {
        let temp_dir = TempDir::new().unwrap();
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);

        let db = DB::open(&opts, temp_dir.path()).unwrap();
        (Arc::new(db), temp_dir)
    }

    #[test]
    fn all_system_tables_share_one_physical_meta_cf() {
        use kalamdb_commons::system_tables::SystemTable;

        let temp = TempDir::new().unwrap();
        let init = RocksDbInit::with_defaults(temp.path().to_string_lossy());
        let db = init.open().unwrap();
        let backend = RocksDBBackend::new(Arc::clone(&db));

        for (index, table) in SystemTable::all_tables().iter().enumerate() {
            let partition = table.partition().expect("persisted system table has partition");
            backend.create_partition(partition).unwrap();
            assert_eq!(physical_cf_for_partition(partition.name()), SYSTEM_META_CF);
            assert!(
                db.cf_handle(partition.name()).is_none(),
                "dedicated system CF: {}",
                partition.name()
            );
            backend.put(partition, b"key", index.to_string().as_bytes()).unwrap();
        }

        for (index, table) in SystemTable::all_tables().iter().enumerate() {
            let partition = table.partition().unwrap();
            assert_eq!(
                backend.get(partition, b"key").unwrap(),
                Some(index.to_string().into_bytes()),
                "system partition isolation: {}",
                partition.name()
            );
        }
    }

    #[test]
    fn missing_dedicated_hot_cf_does_not_fall_back_to_shared_hot_cf() {
        let temp = TempDir::new().unwrap();
        let init = RocksDbInit::with_defaults(temp.path().to_string_lossy());
        let db = init.open().unwrap();
        let backend = RocksDBBackend::new(Arc::clone(&db));
        let partition = Partition::new("shared_gc:missing_hot");
        assert!(backend.get(&partition, b"key").is_err());
        backend.create_partition(&partition).unwrap();
        assert!(db.cf_handle(partition.name()).is_some());
    }

    #[test]
    fn hot_partitions_have_independent_column_families() {
        let temp = TempDir::new().unwrap();
        let init = RocksDbInit::with_defaults(temp.path().to_string_lossy());
        let db = init.open().unwrap();
        let backend = RocksDBBackend::new(Arc::clone(&db));
        let orders = Partition::new("shared_gc:orders");
        let inbox = Partition::new("shared_gc:inbox");
        for partition in [&orders, &inbox] {
            backend.create_partition(partition).unwrap();
            backend.put(partition, b"key", b"value").unwrap();
            assert!(db.cf_handle(partition.name()).is_some());
        }
        backend.drop_partition(&orders).unwrap();
        assert_eq!(backend.get(&inbox, b"key").unwrap(), Some(b"value".to_vec()));
    }

    #[test]
    fn test_create_and_get_partition() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        assert!(backend.partition_exists(&partition));
    }

    #[test]
    fn test_put_and_get() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        backend.put(&partition, b"key1", b"value1").unwrap();
        let value = backend.get(&partition, b"key1").unwrap();

        assert_eq!(value, Some(b"value1".to_vec()));
    }

    #[test]
    fn test_delete() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        backend.put(&partition, b"key1", b"value1").unwrap();
        backend.delete(&partition, b"key1").unwrap();

        let value = backend.get(&partition, b"key1").unwrap();
        assert_eq!(value, None);
    }

    #[test]
    fn test_batch_operations() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        let ops = vec![
            Operation::Put {
                partition: partition.clone(),
                key: b"key1".to_vec(),
                value: b"value1".to_vec(),
            },
            Operation::Put {
                partition: partition.clone(),
                key: b"key2".to_vec(),
                value: b"value2".to_vec(),
            },
            Operation::Delete {
                partition: partition.clone(),
                key: b"key1".to_vec(),
            },
        ];

        backend.batch(ops).unwrap();

        assert_eq!(backend.get(&partition, b"key1").unwrap(), None);
        assert_eq!(backend.get(&partition, b"key2").unwrap(), Some(b"value2".to_vec()));
    }

    #[test]
    fn test_scan_all() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        backend.put(&partition, b"key1", b"value1").unwrap();
        backend.put(&partition, b"key2", b"value2").unwrap();
        backend.put(&partition, b"key3", b"value3").unwrap();

        let results: Vec<_> = backend.scan(&partition, None, None, None).unwrap().collect();

        assert_eq!(results.len(), 3);
    }

    #[test]
    fn test_scan_with_prefix() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        backend.put(&partition, b"user:1", b"value1").unwrap();
        backend.put(&partition, b"user:2", b"value2").unwrap();
        backend.put(&partition, b"admin:1", b"value3").unwrap();

        let results: Vec<_> =
            backend.scan(&partition, Some(b"user:"), None, None).unwrap().collect();

        assert_eq!(results.len(), 2);
    }

    #[test]
    fn test_scan_with_limit() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        backend.put(&partition, b"key1", b"value1").unwrap();
        backend.put(&partition, b"key2", b"value2").unwrap();
        backend.put(&partition, b"key3", b"value3").unwrap();

        let results: Vec<_> = backend.scan(&partition, None, None, Some(2)).unwrap().collect();

        assert_eq!(results.len(), 2);
    }

    #[test]
    fn test_scan_reverse_with_storekey_prefix_returns_latest_match() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();

        let prefix = encode_prefix(&("user1", 42_i64));
        let older_key = encode_key(&("user1", 42_i64, 100_i64));
        let newer_key = encode_key(&("user1", 42_i64, 200_i64));
        let other_key = encode_key(&("user1", 99_i64, 300_i64));

        backend.put(&partition, &older_key, b"older").unwrap();
        backend.put(&partition, &newer_key, b"newer").unwrap();
        backend.put(&partition, &other_key, b"other").unwrap();

        let results: Vec<_> = backend
            .scan_reverse(&partition, Some(&prefix), None, Some(1))
            .unwrap()
            .collect();

        assert_eq!(results.len(), 1);
        let (key, value) = results[0].as_ref().expect("reverse scan entry");
        assert_eq!(key, &newer_key);
        assert_eq!(value.as_slice(), b"newer");
    }

    #[test]
    fn test_list_partitions() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        backend.create_partition(&Partition::new("cf1")).unwrap();
        backend.create_partition(&Partition::new("cf2")).unwrap();

        assert!(backend.partition_exists(&Partition::new("cf1")));
        assert!(backend.partition_exists(&Partition::new("cf2")));

        let partitions = backend.list_partitions().unwrap();
        let _ = partitions.len();
    }

    #[test]
    fn test_logical_partitions_survive_reopen() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().to_string_lossy().into_owned();
        let partition = Partition::new("shared_default:profiles");

        {
            let init = RocksDbInit::with_defaults(db_path.clone());
            let (db, cf_names) = init.open_with_cf_names().unwrap();
            let backend = RocksDBBackend::with_options_and_settings(
                db,
                false,
                false,
                RocksDbSettings::default(),
            );
            backend.set_known_cf_names(cf_names);

            backend.create_partition(&partition).unwrap();
            backend.put(&partition, b"key1", b"value1").unwrap();

            assert!(backend.partition_exists(&partition));
        }

        {
            let init = RocksDbInit::with_defaults(db_path);
            let (db, cf_names) = init.open_with_cf_names().unwrap();
            let backend = RocksDBBackend::with_options_and_settings(
                db,
                false,
                false,
                RocksDbSettings::default(),
            );
            backend.set_known_cf_names(cf_names);

            assert!(backend.partition_exists(&partition));
            assert_eq!(backend.get(&partition, b"key1").unwrap(), Some(b"value1".to_vec()));
            assert_eq!(backend.list_partitions().unwrap(), vec![partition]);
        }
    }

    #[test]
    fn test_drop_partition() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("test_cf");
        backend.create_partition(&partition).unwrap();
        assert!(backend.partition_exists(&partition));

        backend.drop_partition(&partition).unwrap();
        assert!(!backend.partition_exists(&partition));
    }

    #[test]
    fn memtable_flush_error_reports_column_family_failures() {
        assert!(memtable_flush_error(&[]).is_ok());
        let error = memtable_flush_error(&[
            ("raft_data".to_string(), "io error".to_string()),
            ("default".to_string(), "shutdown".to_string()),
        ])
        .expect_err("flush failures must reach shutdown and backup callers");
        let message = error.to_string();
        assert!(message.contains("raft_data"));
        assert!(message.contains("default"));
        assert!(message.contains("memtable flush"));
    }

    #[test]
    fn flush_options_allow_write_stall_uses_the_c_setter() {
        let options = flush_options_allow_write_stall();
        assert_eq!(std::mem::size_of_val(&options), std::mem::size_of::<*mut ()>());
    }

    #[test]
    fn test_stats_include_storage_and_rocksdb_metrics() {
        let (db, _temp) = create_test_db();
        let backend = RocksDBBackend::new(db);

        let partition = Partition::new("stats_cf");
        backend.create_partition(&partition).unwrap();
        backend.put(&partition, b"key1", b"value1").unwrap();
        backend.flush_all_memtables().unwrap();

        let stats = backend.stats();

        assert_eq!(stats.get("storage_backend").map(String::as_str), Some("rocksdb"));
        assert_eq!(stats.get("storage_partition_count").map(String::as_str), Some("1"));
        assert!(stats.contains_key("rocksdb_estimate_num_keys"));
        assert!(stats.contains_key("rocksdb_estimate_live_data_size_bytes"));
        assert!(stats.contains_key("rocksdb_active_memtable_entries"));
        assert!(stats.contains_key("rocksdb_immutable_memtable_entries"));
        assert!(stats.contains_key("rocksdb_active_memtable_size_bytes"));
        assert!(stats.contains_key("rocksdb_live_sst_files_size_bytes"));
        assert!(stats.contains_key("rocksdb_total_sst_files_size_bytes"));
        assert!(stats.contains_key("rocksdb_memtables_size_bytes"));
        assert!(stats.contains_key("rocksdb_pending_compaction_bytes"));
    }

    #[test]
    fn test_restore_from_is_applied_and_staging_removed_on_reopen() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("rocksdb");
        let backup_dir = temp_dir.path().join("backup");
        let partition = Partition::new("restore_cf");
        let staging = super::super::restore::restore_staging_path(&db_path, "RS-test");

        {
            let init = RocksDbInit::with_defaults(db_path.to_string_lossy().into_owned());
            let (db, cf_names) = init.open_with_cf_names().unwrap();
            let backend = RocksDBBackend::with_options_and_settings(
                db,
                false,
                false,
                RocksDbSettings::default(),
            );
            backend.set_known_cf_names(cf_names);

            backend.create_partition(&partition).unwrap();
            backend.put(&partition, b"key1", b"original").unwrap();
            backend.backup_to(&backup_dir).unwrap();
            backend.put(&partition, b"key1", b"mutated").unwrap();
            backend.restore_from(&backup_dir, "RS-test").unwrap();

            assert_eq!(backend.get(&partition, b"key1").unwrap(), Some(b"mutated".to_vec()));
            assert!(staging.exists());
        }

        {
            let init = RocksDbInit::with_defaults(db_path.to_string_lossy().into_owned());
            let (db, cf_names) = init.open_with_cf_names().unwrap();
            let backend = RocksDBBackend::with_options_and_settings(
                db,
                false,
                false,
                RocksDbSettings::default(),
            );
            backend.set_known_cf_names(cf_names);

            assert_eq!(backend.get(&partition, b"key1").unwrap(), Some(b"original".to_vec()));
            assert!(!staging.exists());
        }
    }

    #[test]
    fn grouped_wal_commit_makes_concurrent_puts_readable() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("rocksdb");
        let settings = RocksDbSettings {
            sync_writes: true,
            disable_wal: false,
            ..Default::default()
        };
        let init = RocksDbInit::new(db_path.to_string_lossy().into_owned(), settings.clone());
        let (db, cf_names, cache, write_buffer_manager) =
            init.open_with_cf_names_and_cache().unwrap();
        let backend = std::sync::Arc::new(RocksDBBackend::with_options_settings_and_cache(
            db,
            true,
            false,
            settings,
            cache,
            write_buffer_manager,
        ));
        backend.set_known_cf_names(cf_names);

        let partition = Partition::new("wal_group_cf");
        backend.create_partition(&partition).unwrap();

        let workers = 8;
        std::thread::scope(|scope| {
            for i in 0..workers {
                let backend = std::sync::Arc::clone(&backend);
                let partition = partition.clone();
                scope.spawn(move || {
                    let key = format!("k{i}");
                    let value = format!("v{i}");
                    backend.put(&partition, key.as_bytes(), value.as_bytes()).unwrap();
                });
            }
        });

        for i in 0..workers {
            let key = format!("k{i}");
            let value = format!("v{i}");
            assert_eq!(backend.get(&partition, key.as_bytes()).unwrap(), Some(value.into_bytes()));
        }
    }

    #[tokio::test]
    async fn write_coalesce_folds_puts_into_one_batch() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("rocksdb");
        let settings = RocksDbSettings::default();
        let init = RocksDbInit::new(db_path.to_string_lossy().into_owned(), settings.clone());
        let (db, cf_names, cache, write_buffer_manager) =
            init.open_with_cf_names_and_cache().unwrap();
        let backend = std::sync::Arc::new(RocksDBBackend::with_options_settings_and_cache(
            db,
            false,
            true,
            settings,
            cache,
            write_buffer_manager,
        ));
        backend.set_known_cf_names(cf_names);

        let hot = Partition::new("hot_data");
        let raft = Partition::new("raft_data");
        backend.create_partition(&hot).unwrap();
        backend.create_partition(&raft).unwrap();

        let writer = std::sync::Arc::clone(&backend);
        let hot_write = hot.clone();
        let raft_write = raft.clone();
        let (seen, batch) = crate::with_write_coalesce(async move {
            writer.put(&hot_write, b"row", b"table").unwrap();
            writer.put(&raft_write, b"log:1", b"entry").unwrap();
            writer.get(&hot_write, b"row").unwrap()
        })
        .await;

        assert_eq!(seen, None);
        assert_eq!(batch.ops.len(), 2);
        backend.batch(batch.ops).unwrap();
        assert_eq!(backend.get(&hot, b"row").unwrap(), Some(b"table".to_vec()));
        assert_eq!(backend.get(&raft, b"log:1").unwrap(), Some(b"entry".to_vec()));
    }

    #[test]
    fn many_column_families_do_not_flush_a_tiny_sst_per_write() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("rocksdb");
        let settings = RocksDbSettings::default();
        let init = RocksDbInit::new(db_path.to_string_lossy().into_owned(), settings.clone());
        let (db, cf_names, cache, write_buffer_manager) =
            init.open_with_cf_names_and_cache().unwrap();
        let backend = RocksDBBackend::with_options_settings_and_cache(
            db,
            false,
            false,
            settings.clone(),
            cache,
            write_buffer_manager,
        );
        backend.set_known_cf_names(cf_names);

        let families = 80;
        for index in 0..families {
            let partition = Partition::new(format!("user_wbm_{index}:rows"));
            backend.create_partition(&partition).unwrap();
            for write in 0..4 {
                backend.put(&partition, format!("k{write}").as_bytes(), b"v").unwrap();
            }
        }

        let open_families = backend.known_cf_names.read().unwrap().clone();
        let budget = db_write_buffer_budget_for_cfs(&settings, &open_families);
        let actual = backend.write_buffer_manager.as_ref().unwrap().get_buffer_size();
        assert_eq!(actual, budget);
        assert!(actual > 1024 * 1024, "budget {actual} still uses the 1MB profile cap");

        let sst_files = std::fs::read_dir(&db_path)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .ok()
                    .and_then(|item| {
                        item.path().extension().and_then(|ext| ext.to_str()).map(|ext| ext == "sst")
                    })
                    .unwrap_or(false)
            })
            .count();
        assert_eq!(
            sst_files, 0,
            "write-buffer pressure flushed {sst_files} SST files while memtables should still fit"
        );
    }

    #[test]
    fn repeated_drop_of_isolated_partition_does_not_pollute_shared_hot_cfs() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("rocksdb");
        let settings = RocksDbSettings::default();
        let init = RocksDbInit::new(db_path.to_string_lossy().into_owned(), settings.clone());
        let (db, cf_names, cache, write_buffer_manager) =
            init.open_with_cf_names_and_cache().unwrap();
        let backend = RocksDBBackend::with_options_settings_and_cache(
            Arc::clone(&db),
            false,
            false,
            settings,
            cache,
            write_buffer_manager,
        );
        backend.set_known_cf_names(cf_names);

        let partition = Partition::new("user_app:events");
        backend.create_partition(&partition).unwrap();
        backend.put(&partition, b"row1", b"val1").unwrap();
        assert!(db.cf_handle(partition.name()).is_some());

        // First drop removes the physical CF directly.
        backend.drop_partition(&partition).unwrap();
        assert!(db.cf_handle(partition.name()).is_none());
        assert!(!backend.partition_exists(&partition));

        // Second drop (e.g. async cleanup job after synchronous drop) is a no-op
        // and must not write range tombstones into shared `hot_data`.
        let hot_data_cf = db.cf_handle("hot_data").unwrap();
        let entries_before = db
            .property_int_value_cf(&hot_data_cf, ACTIVE_MEMTABLE_ENTRIES_PROPERTY)
            .unwrap()
            .unwrap_or(0);
        backend.drop_partition(&partition).unwrap();
        let entries_after = db
            .property_int_value_cf(&hot_data_cf, ACTIVE_MEMTABLE_ENTRIES_PROPERTY)
            .unwrap()
            .unwrap_or(0);
        assert_eq!(entries_before, entries_after);
    }

    #[test]
    fn create_partition_is_idempotent_without_extra_system_meta_writes() {
        let temp_dir = TempDir::new().unwrap();
        let db_path = temp_dir.path().join("rocksdb");
        let settings = RocksDbSettings::default();
        let init = RocksDbInit::new(db_path.to_string_lossy().into_owned(), settings.clone());
        let (db, cf_names, cache, write_buffer_manager) =
            init.open_with_cf_names_and_cache().unwrap();
        let backend = RocksDBBackend::with_options_settings_and_cache(
            Arc::clone(&db),
            false,
            false,
            settings,
            cache,
            write_buffer_manager,
        );
        backend.set_known_cf_names(cf_names);

        let partition = Partition::new("user_app:idempotent");
        backend.create_partition(&partition).unwrap();

        let system_meta_cf = db.cf_handle(SYSTEM_META_CF).unwrap();
        let entries_before = db
            .property_int_value_cf(&system_meta_cf, ACTIVE_MEMTABLE_ENTRIES_PROPERTY)
            .unwrap()
            .unwrap_or(0);

        backend.create_partition(&partition).unwrap();
        let entries_after = db
            .property_int_value_cf(&system_meta_cf, ACTIVE_MEMTABLE_ENTRIES_PROPERTY)
            .unwrap()
            .unwrap_or(0);
        assert_eq!(entries_before, entries_after);
    }
}
