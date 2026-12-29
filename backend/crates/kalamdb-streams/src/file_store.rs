use std::{
    collections::{hash_map::DefaultHasher, BTreeMap, HashMap, HashSet},
    fmt,
    fs::{self, File, OpenOptions},
    hash::{Hash, Hasher},
    io::{BufReader, BufWriter, ErrorKind, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::Instant,
};

use chrono::{Datelike, TimeZone, Timelike, Utc};
use dashmap::DashMap;
use kalamdb_commons::{
    ids::{StreamTableRowId, VersionId},
    models::{StreamTableRow, TableId, UserId},
};
use kalamdb_serialization::StorageSchema;

use crate::{
    config::StreamLogConfig,
    error::{Result, StreamLogError},
    record::StreamLogRecord,
    store_trait::StreamLogStore,
    time_bucket::StreamTimeBucket,
    utils::{cleanup_empty_dir, visit_dirs},
};

/// Write buffer capacity per segment file handle (128 KB).
///
/// This keeps per-active-segment memory bounded while still amortising small
/// append records into fewer `write()` syscalls.
const SEGMENT_BUF_CAPACITY: usize = 128 * 1024;

/// Fail closed before allocating a corrupt or untrusted oversized frame.
const MAX_STREAM_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Maximum cached segment writers per stream table.
///
/// Each cached segment owns a file descriptor and a write buffer, so this cap
/// prevents high-cardinality stream users from turning into unbounded memory and
/// open-file growth.
const MAX_OPEN_SEGMENTS: usize = 256;

/// Number of cold segment writers to close when the cache exceeds its cap.
const SEGMENT_EVICT_BATCH: usize = 32;

/// Locks that serialize deletes. Users share a lock when their hashes collide.
const DELETE_LOCKS: usize = 64;

/// Suffix for a per-user stream log file inside a window/shard directory.
const USER_LOG_FILE_SUFFIX: &str = ".log";

/// Prefix for window directories: `w<start_ms>-<duration_ms>`.
const WINDOW_DIR_PREFIX: &str = "w";

/// Cached state for an open segment file.
struct SegmentWriter {
    writer: BufWriter<File>,
    record_count: u32,
    last_write: Instant,
}

#[derive(Debug, Clone)]
struct LogFileEntry {
    window_start: u64,
    window_end: u64,
    path: PathBuf,
}

/// File-based stream log store with cached file handles and write buffering.
///
/// Optimised for high-throughput concurrent writes:
///
/// * **Cached file handles** — open segment files are kept in a sharded `DashMap`, eliminating open
///   / close syscall overhead per write.
/// * **Bounded write buffers** — each segment has its own 128 KB `BufWriter`, reducing flush
///   frequency while enabling per-user parallelism.
/// * **Bounded cache** — old segment writers are flushed and closed when too many users/windows are
///   active at once.
/// * **Batch writes** — multiple records targeting the same segment share a single lock
///   acquisition.
pub struct FileStreamLogStore {
    config: StreamLogConfig,
    schema: Arc<StorageSchema>,
    /// Cached open segment writers keyed by log-file path.
    segments: DashMap<PathBuf, Arc<Mutex<SegmentWriter>>>,
    /// A shared guard for appends, exclusive for window-retention cleanup.
    /// Prevents appending to an unlinked segment file during TTL eviction.
    window_lifecycle: RwLock<()>,
    /// Keeps "find the live event" and "write its tombstone" atomic between
    /// deletes for one user, so two deletes cannot both claim the same event.
    delete_locks: [Mutex<()>; DELETE_LOCKS],
}

impl fmt::Debug for FileStreamLogStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileStreamLogStore")
            .field("config", &self.config)
            .field("open_segments", &self.segments.len())
            .finish()
    }
}

impl FileStreamLogStore {
    pub fn new(config: StreamLogConfig, schema: Arc<StorageSchema>) -> Self {
        Self {
            config,
            schema,
            segments: DashMap::new(),
            window_lifecycle: RwLock::new(()),
            delete_locks: std::array::from_fn(|_| Mutex::new(())),
        }
    }

    pub fn table_id(&self) -> &TableId {
        &self.config.table_id
    }

    // ── Lifecycle / maintenance ──────────────────────────────────────

    /// Flush all open segment writers to the OS page cache.
    ///
    /// This does **not** call `fsync` — stream tables are ephemeral and the
    /// kernel will write-back dirty pages asynchronously.
    pub fn flush_all(&self) -> Result<()> {
        let mut last_err: Option<StreamLogError> = None;
        for entry in self.segments.iter() {
            if let Ok(mut g) = entry.value().lock() {
                if let Err(e) = g.writer.flush() {
                    last_err = Some(StreamLogError::Io(e.to_string()));
                }
            }
        }
        match last_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Close segment writers that have been idle longer than `max_idle`.
    ///
    /// Writers are flushed before being dropped so buffered data is not lost.
    pub fn close_idle_segments(&self, max_idle: std::time::Duration) {
        let now = Instant::now();
        let mut to_remove: Vec<PathBuf> = Vec::new();
        for entry in self.segments.iter() {
            if let Ok(g) = entry.value().lock() {
                if now.duration_since(g.last_write) > max_idle {
                    to_remove.push(entry.key().clone());
                }
            }
        }
        for path in to_remove {
            self.close_segment(&path);
        }
    }

    /// Number of currently cached segment file handles.
    pub fn open_segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Append a delete into the window of the original put.
    ///
    /// `timestamp_millis` must be the original record's `_timestamp`, not the
    /// delete's wall-clock time.
    pub fn append_delete(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        row_id: &StreamTableRowId,
        timestamp_millis: i64,
    ) -> Result<()> {
        self.ensure_table(table_id)?;
        let ts = timestamp_millis.max(0) as u64;
        let window_start = self.window_start_ms(ts);
        let path = self.log_path(user_id, window_start);
        let encoded = self.encode_delete_frame(row_id, timestamp_millis)?;
        self.append_encoded_bytes(&path, &encoded, 1)
    }

    /// Remove the live events in `versions` and push each removed event to `removed`.
    ///
    /// One pass over the user's windows finds the original records. Tombstones are
    /// then written to the window that holds each event, one append per window.
    /// Events that are missing, already deleted, or older than `not_before` are
    /// left out of `removed` and get no tombstone.
    ///
    /// Even on a partial write, `removed` holds every event with a complete
    /// tombstone, so the caller can publish those deletes and retry the rest.
    pub fn remove_events(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        versions: &HashSet<VersionId>,
        not_before: u64,
        removed: &mut Vec<(StreamTableRowId, StreamTableRow)>,
    ) -> Result<()> {
        self.ensure_table(table_id)?;
        if versions.is_empty() {
            return Ok(());
        }
        let _deleting = self.delete_locks[Self::delete_lock_index(user_id)]
            .lock()
            .map_err(|err| StreamLogError::Io(format!("stream delete lock: {err}")))?;

        let entries = self.list_log_files_for_user_in_range(user_id, not_before, u64::MAX)?;
        let mut live: HashMap<VersionId, (usize, StreamTableRowId, StreamTableRow)> =
            HashMap::new();
        let mut gone: HashSet<VersionId> = HashSet::new();
        for (window, entry) in entries.iter().enumerate() {
            self.flush_segment(&entry.path)?;
            let visited = self.visit_frames(&entry.path, |payload| {
                if !Self::frame_version(payload)?.is_some_and(|version| versions.contains(&version))
                {
                    return Ok(true);
                }
                match self.decode_frame_payload(payload)? {
                    StreamLogRecord::Put { row_id, row } => {
                        if row._timestamp.max(0) as u64 >= not_before {
                            live.insert(row_id.version(), (window, row_id, row));
                        }
                    },
                    StreamLogRecord::Delete { row_id, .. } => {
                        gone.insert(row_id.version());
                    },
                }
                Ok(true)
            });
            match visited {
                Ok(_) => {},
                // TTL cleanup removed the window, so none of its events are left.
                Err(_) if !entry.path.is_file() => {},
                Err(err) => return Err(err),
            }
        }

        let mut by_window: BTreeMap<usize, Vec<(StreamTableRowId, StreamTableRow)>> =
            BTreeMap::new();
        for (version, (window, row_id, row)) in live {
            if !gone.contains(&version) {
                by_window.entry(window).or_default().push((row_id, row));
            }
        }
        for (window, mut events) in by_window {
            events.sort_unstable_by_key(|(row_id, row)| (row._timestamp, row_id.version()));
            let mut encoded = Vec::with_capacity(events.len() * 64);
            for (row_id, row) in &events {
                Self::append_delete_frame(&mut encoded, row_id, row._timestamp)?;
            }
            match self.append_tombstones(&entries[window].path, &encoded, events.len() as u32) {
                Ok(true) => removed.append(&mut events),
                Ok(false) => {}, // TTL cleanup removed the window first.
                Err((complete, error)) => {
                    removed.extend(events.into_iter().take(complete));
                    return Err(error);
                },
            }
        }
        Ok(())
    }

    fn delete_lock_index(user_id: &UserId) -> usize {
        let mut hash = DefaultHasher::new();
        user_id.hash(&mut hash);
        (hash.finish() as usize) % DELETE_LOCKS
    }

    pub fn append_row(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        row_id: &StreamTableRowId,
        row: &StreamTableRow,
    ) -> Result<()> {
        self.ensure_table(table_id)?;
        let ts = row._timestamp.max(0) as u64;
        let window_start = self.window_start_ms(ts);
        let path = self.log_path(user_id, window_start);
        let encoded = self.encode_put_frame(row_id, row)?;
        self.append_encoded_bytes(&path, &encoded, 1)
    }

    /// Append many puts, encoding frames outside the segment lock.
    pub fn append_puts(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        rows: &[(StreamTableRowId, StreamTableRow)],
    ) -> Result<()> {
        self.ensure_table(table_id)?;
        if rows.is_empty() {
            return Ok(());
        }

        let mut by_segment: HashMap<PathBuf, Vec<usize>> = HashMap::new();
        for (i, (_, row)) in rows.iter().enumerate() {
            let ts = row._timestamp.max(0) as u64;
            let window_start = self.window_start_ms(ts);
            let path = self.log_path(user_id, window_start);
            by_segment.entry(path).or_default().push(i);
        }

        for (path, mut indices) in by_segment {
            indices.sort_by_key(|&i| rows[i].0.version().as_i64());
            let mut encoded = Vec::with_capacity(indices.len() * 128);
            for &i in &indices {
                self.append_put_frame(&mut encoded, &rows[i].0, &rows[i].1)?;
            }
            self.append_encoded_bytes(&path, &encoded, indices.len() as u32)?;
        }

        Ok(())
    }

    pub fn delete_old_logs_with_count(&self, before_time: u64) -> Result<usize> {
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(0);
        }

        let deleted = self.delete_expired_windows(before_time)?;
        cleanup_empty_dir(base_dir);

        Ok(deleted)
    }

    fn delete_expired_windows(&self, before_time: u64) -> Result<usize> {
        let _lifecycle = self
            .window_lifecycle
            .write()
            .map_err(|err| StreamLogError::Io(format!("stream cleanup lock: {err}")))?;
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(0);
        }

        let mut expired_dirs = Vec::new();
        visit_dirs(base_dir, |window_dir| {
            if let Some((_window_start, window_end)) = Self::parse_window_dir(&window_dir) {
                if window_end <= before_time {
                    expired_dirs.push(window_dir);
                }
            }
            Ok(true)
        })?;

        let mut deleted = 0usize;
        for window_dir in expired_dirs {
            self.close_segments_under(&window_dir);
            match fs::remove_dir_all(&window_dir) {
                Ok(()) => {
                    deleted += 1;
                    self.close_segments_under(&window_dir);
                },
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {},
                Err(err) => return Err(StreamLogError::Io(err.to_string())),
            }
        }

        cleanup_empty_dir(base_dir);
        Ok(deleted)
    }

    pub fn has_logs_before(&self, before_time: u64) -> Result<bool> {
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(false);
        }

        self.has_expired_window(before_time)
    }

    fn has_expired_window(&self, before_time: u64) -> Result<bool> {
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(false);
        }

        let mut found = false;
        visit_dirs(base_dir, |window_dir| {
            if let Some((_window_start, window_end)) = Self::parse_window_dir(&window_dir) {
                if window_end <= before_time {
                    found = true;
                    return Ok(false);
                }
            }
            Ok(true)
        })?;
        Ok(found)
    }

    pub fn list_user_ids(&self) -> Result<Vec<UserId>> {
        let mut users = HashSet::new();
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(Vec::new());
        }

        self.collect_user_ids(&mut users)?;

        Ok(users.into_iter().collect())
    }

    fn close_segment(&self, path: &Path) -> bool {
        // Keep the cache entry pinned while a writer is in use. Opening a
        // second writer during a short append would make tail repair unsafe.
        self.segments
            .remove_if(path, |_, writer| {
                Arc::strong_count(writer) == 1
                    && writer.lock().is_ok_and(|mut g| g.writer.flush().is_ok())
            })
            .is_some()
    }

    fn close_segments_under(&self, dir: &Path) -> usize {
        let paths: Vec<PathBuf> = self
            .segments
            .iter()
            .filter(|entry| entry.key().starts_with(dir))
            .map(|entry| entry.key().clone())
            .collect();
        let mut closed = 0usize;
        for path in paths {
            if self.close_segment(&path) {
                closed += 1;
            }
        }
        closed
    }

    fn prune_open_segments_if_needed(&self) {
        let current_len = self.segments.len();
        if current_len <= MAX_OPEN_SEGMENTS {
            return;
        }

        let over_limit = current_len.saturating_sub(MAX_OPEN_SEGMENTS);
        let remove_count = over_limit.saturating_add(SEGMENT_EVICT_BATCH).min(current_len);
        let mut candidates = Vec::with_capacity(current_len.min(remove_count * 2));

        for entry in self.segments.iter() {
            if let Ok(g) = entry.value().try_lock() {
                candidates.push((g.last_write, entry.key().clone()));
            }
        }

        candidates.sort_by_key(|(last_write, _)| *last_write);
        for (_, path) in candidates.into_iter().take(remove_count) {
            self.close_segment(&path);
        }
    }

    fn ensure_table(&self, table_id: &TableId) -> Result<()> {
        if table_id != &self.config.table_id {
            return Err(StreamLogError::InvalidInput(format!(
                "Stream log store configured for {} but got {}",
                self.config.table_id, table_id
            )));
        }
        Ok(())
    }

    fn window_start_ms(&self, ts_ms: u64) -> u64 {
        let dt = Utc.timestamp_millis_opt(ts_ms as i64).single();
        let dt = match dt {
            Some(val) => val,
            None => return ts_ms,
        };

        match self.config.bucket {
            StreamTimeBucket::Minute => {
                let truncated = dt.with_second(0).and_then(|v| v.with_nanosecond(0));
                truncated.map(|v| v.timestamp_millis() as u64).unwrap_or(ts_ms)
            },
            StreamTimeBucket::Hour => {
                let truncated = dt
                    .with_minute(0)
                    .and_then(|v| v.with_second(0))
                    .and_then(|v| v.with_nanosecond(0));
                truncated.map(|v| v.timestamp_millis() as u64).unwrap_or(ts_ms)
            },
            StreamTimeBucket::Day => {
                let truncated =
                    dt.date_naive().and_hms_opt(0, 0, 0).map(|naive| Utc.from_utc_datetime(&naive));
                truncated.map(|v| v.timestamp_millis() as u64).unwrap_or(ts_ms)
            },
            StreamTimeBucket::Week => {
                let weekday = dt.weekday().num_days_from_monday() as i64;
                let date = dt.date_naive() - chrono::Duration::days(weekday);
                let naive = date.and_hms_opt(0, 0, 0);
                naive
                    .map(|v| Utc.from_utc_datetime(&v).timestamp_millis() as u64)
                    .unwrap_or(ts_ms)
            },
            StreamTimeBucket::Month => {
                let naive = chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)
                    .and_then(|d| d.and_hms_opt(0, 0, 0));
                naive
                    .map(|v| Utc.from_utc_datetime(&v).timestamp_millis() as u64)
                    .unwrap_or(ts_ms)
            },
        }
    }

    fn window_dir(&self, window_start_ms: u64) -> PathBuf {
        let duration = match self.config.bucket {
            StreamTimeBucket::Month => {
                // Month windows are calendar-aligned. A fixed 31-day span
                // overlaps February/March and delays stream TTL cleanup.
                Utc.timestamp_millis_opt(window_start_ms as i64)
                    .single()
                    .and_then(|dt| {
                        let (year, month) = if dt.month() == 12 {
                            (dt.year() + 1, 1)
                        } else {
                            (dt.year(), dt.month() + 1)
                        };
                        chrono::NaiveDate::from_ymd_opt(year, month, 1)
                    })
                    .and_then(|date| date.and_hms_opt(0, 0, 0))
                    .map(|date| {
                        (Utc.from_utc_datetime(&date).timestamp_millis() as u64)
                            .saturating_sub(window_start_ms)
                    })
                    .unwrap_or(self.config.bucket.duration_ms())
            },
            _ => self.config.bucket.duration_ms(),
        };
        self.config
            .base_dir
            .join(format!("{}{}-{}", WINDOW_DIR_PREFIX, window_start_ms, duration))
    }

    fn parse_window_dir(path: &Path) -> Option<(u64, u64)> {
        let name = path.file_name()?.to_str()?;
        let body = name.strip_prefix(WINDOW_DIR_PREFIX)?;
        let (start, duration) = body.split_once('-')?;
        let window_start = start.parse::<u64>().ok()?;
        let duration_ms = duration.parse::<u64>().ok()?;
        Some((window_start, window_start.saturating_add(duration_ms)))
    }

    fn user_log_file_name(user_id: &UserId) -> String {
        format!("{}{}", user_id.as_str(), USER_LOG_FILE_SUFFIX)
    }

    fn parse_user_id_from_log_path(path: &Path) -> Option<UserId> {
        let name = path.file_name()?.to_str()?;
        let user_id = name.strip_suffix(USER_LOG_FILE_SUFFIX)?;
        UserId::try_new(user_id.to_string()).ok()
    }

    fn log_path(&self, user_id: &UserId, window_start_ms: u64) -> PathBuf {
        let shard = self.config.shard_router.route_stream_user(user_id).folder_name();
        self.window_dir(window_start_ms)
            .join(shard)
            .join(Self::user_log_file_name(user_id))
    }

    /// Ensure the parent directory of `path` exists, using the dir cache to
    /// skip redundant `create_dir_all` calls.
    fn ensure_parent_dir(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| StreamLogError::Io(e.to_string()))?;
        }
        Ok(())
    }

    /// Return a cached writer for `path`, creating it (and its parent dirs) on
    /// first access.
    fn get_or_create_writer(&self, path: &Path) -> Result<Arc<Mutex<SegmentWriter>>> {
        // Fast path: already cached.
        if let Some(entry) = self.segments.get(path) {
            return Ok(Arc::clone(entry.value()));
        }

        // Slow path: open the file and insert into the cache.
        self.ensure_parent_dir(path)?;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| StreamLogError::Io(e.to_string()))?;
        let writer = Arc::new(Mutex::new(SegmentWriter {
            writer: BufWriter::with_capacity(SEGMENT_BUF_CAPACITY, file),
            record_count: 0,
            last_write: Instant::now(),
        }));

        // Use `entry` API so a concurrent creation by another thread is
        // handled correctly — whichever was inserted first wins.
        let segment = self.segments.entry(path.to_path_buf()).or_insert(writer).value().clone();
        self.prune_open_segments_if_needed();
        Ok(segment)
    }

    fn encode_put_frame(&self, row_id: &StreamTableRowId, row: &StreamTableRow) -> Result<Vec<u8>> {
        let mut encoded = Vec::with_capacity(128);
        self.append_put_frame(&mut encoded, row_id, row)?;
        Ok(encoded)
    }

    fn append_put_frame(
        &self,
        out: &mut Vec<u8>,
        row_id: &StreamTableRowId,
        row: &StreamTableRow,
    ) -> Result<()> {
        let payload = kalamdb_serialization::encode_stream_row(row, &self.schema)
            .map_err(|e| StreamLogError::Serialization(e.to_string()))?;
        kalamdb_serialization::append_stream_put_frame(
            out,
            row_id.user_id.as_str(),
            row_id.version().as_i64(),
            row._timestamp,
            payload.as_slice(),
        )
        .map_err(|e| StreamLogError::Serialization(e.to_string()))
    }

    fn encode_delete_frame(
        &self,
        row_id: &StreamTableRowId,
        timestamp_millis: i64,
    ) -> Result<Vec<u8>> {
        let mut encoded = Vec::with_capacity(64);
        Self::append_delete_frame(&mut encoded, row_id, timestamp_millis)?;
        Ok(encoded)
    }

    fn append_delete_frame(
        out: &mut Vec<u8>,
        row_id: &StreamTableRowId,
        timestamp_millis: i64,
    ) -> Result<()> {
        kalamdb_serialization::append_stream_delete_frame(
            out,
            row_id.user_id.as_str(),
            row_id.version().as_i64(),
            timestamp_millis,
        )
        .map_err(|e| StreamLogError::Serialization(e.to_string()))
    }

    /// Version of a frame without decoding its row. `None` when the version is invalid.
    fn frame_version(payload: &[u8]) -> Result<Option<VersionId>> {
        let version = match kalamdb_serialization::decode_raw_stream_record(payload)
            .map_err(|e| StreamLogError::Serialization(e.to_string()))?
        {
            kalamdb_serialization::RawStreamRecord::Put { version, .. }
            | kalamdb_serialization::RawStreamRecord::Delete { version, .. } => version,
        };
        Ok(VersionId::try_from_i64(version).ok())
    }

    fn decode_frame_payload(&self, payload: &[u8]) -> Result<StreamLogRecord> {
        match kalamdb_serialization::decode_raw_stream_record(payload)
            .map_err(|e| StreamLogError::Serialization(e.to_string()))?
        {
            kalamdb_serialization::RawStreamRecord::Put {
                user_id,
                version,
                timestamp,
                row_payload,
            } => {
                let uid = UserId::new(user_id);
                let ver = VersionId::try_from_i64(version)
                    .map_err(|e| StreamLogError::Serialization(e.to_string()))?;
                let row = kalamdb_serialization::decode_stream_row(
                    row_payload,
                    &self.schema,
                    uid.clone(),
                    ver,
                    timestamp,
                )
                .map_err(|e| StreamLogError::Serialization(e.to_string()))?;
                Ok(StreamLogRecord::Put {
                    row_id: StreamTableRowId::new(uid, ver),
                    row,
                })
            },
            kalamdb_serialization::RawStreamRecord::Delete {
                user_id,
                version,
                timestamp,
            } => {
                let ver = VersionId::try_from_i64(version)
                    .map_err(|e| StreamLogError::Serialization(e.to_string()))?;
                Ok(StreamLogRecord::Delete {
                    row_id: StreamTableRowId::new(UserId::new(user_id), ver),
                    timestamp,
                })
            },
        }
    }

    /// Write already-encoded length-prefixed frames under the segment lock.
    fn append_encoded_bytes(&self, path: &Path, encoded: &[u8], record_count: u32) -> Result<()> {
        if encoded.is_empty() || record_count == 0 {
            return Ok(());
        }
        let _lifecycle = self
            .window_lifecycle
            .read()
            .map_err(|err| StreamLogError::Io(format!("stream append lock: {err}")))?;
        let seg = self.get_or_create_writer(path)?;
        let mut guard = seg
            .lock()
            .map_err(|e| StreamLogError::Io(format!("segment lock poisoned: {}", e)))?;
        guard.writer.write_all(encoded).map_err(|e| StreamLogError::Io(e.to_string()))?;
        guard.record_count += record_count;
        guard.last_write = Instant::now();
        Ok(())
    }

    /// Append tombstones to a window that still exists.
    ///
    /// Flush previous puts first, then write directly to the file. A buffered
    /// suffix must never be flushed later without its delete notifications.
    /// On failure, report how many complete frames made it to the file.
    fn append_tombstones(
        &self,
        path: &Path,
        encoded: &[u8],
        record_count: u32,
    ) -> std::result::Result<bool, (usize, StreamLogError)> {
        let _lifecycle = self
            .window_lifecycle
            .read()
            .map_err(|err| (0, StreamLogError::Io(format!("stream append lock: {err}"))))?;
        if !path.try_exists().map_err(|e| (0, StreamLogError::Io(e.to_string())))? {
            return Ok(false);
        }
        let seg = self.get_or_create_writer(path).map_err(|e| (0, e))?;
        let mut guard = seg
            .lock()
            .map_err(|e| (0, StreamLogError::Io(format!("segment lock poisoned: {e}"))))?;
        guard.writer.flush().map_err(|e| (0, StreamLogError::Io(e.to_string())))?;
        guard.last_write = Instant::now();
        let mut written = 0;
        while written < encoded.len() {
            let error = match guard.writer.get_mut().write(&encoded[written..]) {
                Ok(0) => ErrorKind::WriteZero.into(),
                Ok(n) => {
                    written += n;
                    continue;
                },
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => e,
            };

            let (complete, partial_bytes) = Self::tombstone_prefix(&encoded[..written]);
            guard.record_count += complete as u32;
            if partial_bytes > 0 {
                let file = guard.writer.get_ref();
                let repair = file.metadata().and_then(|meta| {
                    let end = meta
                        .len()
                        .checked_sub(partial_bytes as u64)
                        .ok_or(ErrorKind::InvalidData)?;
                    file.set_len(end)
                });
                if let Err(repair) = repair {
                    let message = format!(
                        "stream delete failed: {error}; could not truncate partial frame: {repair}"
                    );
                    return Err((complete, StreamLogError::Io(message)));
                }
            }
            return Err((complete, StreamLogError::Io(error.to_string())));
        }
        guard.record_count += record_count;
        Ok(true)
    }

    /// Count complete length-prefixed frames and the trailing bytes to discard.
    /// Called only on write failure, avoiding a per-record offset array.
    fn tombstone_prefix(mut bytes: &[u8]) -> (usize, usize) {
        let mut complete = 0;
        while let Some(header) = bytes.first_chunk::<4>() {
            let size = 4 + u32::from_le_bytes(*header) as usize;
            let Some(rest) = bytes.get(size..) else { break };
            bytes = rest;
            complete += 1;
        }
        (complete, bytes.len())
    }

    /// Flush the writer for a specific segment path (if cached) so that
    /// subsequent disk reads see all buffered data.
    fn flush_segment(&self, path: &Path) -> Result<()> {
        if let Some(entry) = self.segments.get(path) {
            let mut guard = entry
                .value()
                .lock()
                .map_err(|e| StreamLogError::Io(format!("segment lock poisoned: {}", e)))?;
            guard.writer.flush().map_err(|e| StreamLogError::Io(e.to_string()))?;
        }
        Ok(())
    }

    fn visit_records<F>(&self, path: &Path, mut visitor: F) -> Result<bool>
    where
        F: FnMut(StreamLogRecord) -> Result<bool>,
    {
        self.visit_frames(path, |payload| visitor(self.decode_frame_payload(payload)?))
    }

    fn visit_frames<F>(&self, path: &Path, mut visitor: F) -> Result<bool>
    where
        F: FnMut(&[u8]) -> Result<bool>,
    {
        let file = File::open(path).map_err(|e| StreamLogError::Io(e.to_string()))?;
        let mut reader = BufReader::new(file);
        let mut payload = Vec::new();
        loop {
            let mut len_buf = [0u8; 4];
            match reader.read_exact(&mut len_buf) {
                Ok(_) => {},
                Err(err) => {
                    if err.kind() == std::io::ErrorKind::UnexpectedEof {
                        break;
                    }
                    return Err(StreamLogError::Io(err.to_string()));
                },
            }
            let len = u32::from_le_bytes(len_buf) as usize;
            if len > MAX_STREAM_FRAME_BYTES {
                return Err(StreamLogError::Serialization(format!(
                    "stream frame length {len} exceeds {MAX_STREAM_FRAME_BYTES} byte safety limit"
                )));
            }
            payload.resize(len, 0);
            match reader.read_exact(&mut payload) {
                Ok(_) => {},
                Err(err) => {
                    if err.kind() == std::io::ErrorKind::UnexpectedEof {
                        break;
                    }
                    return Err(StreamLogError::Io(err.to_string()));
                },
            }
            if !visitor(&payload)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn collect_user_ids(&self, users: &mut HashSet<UserId>) -> Result<()> {
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(());
        }

        visit_dirs(base_dir, |window_dir| {
            if Self::parse_window_dir(&window_dir).is_none() {
                return Ok(true);
            }
            visit_dirs(&window_dir, |shard_dir| {
                for entry in
                    fs::read_dir(&shard_dir).map_err(|e| StreamLogError::Io(e.to_string()))?
                {
                    let entry = entry.map_err(|e| StreamLogError::Io(e.to_string()))?;
                    let path = entry.path();
                    if !path.is_file() {
                        continue;
                    }
                    if let Some(user_id) = Self::parse_user_id_from_log_path(&path) {
                        users.insert(user_id);
                    }
                }
                Ok(true)
            })
        })?;

        Ok(())
    }

    fn list_log_files_for_user(&self, user_id: &UserId) -> Result<Vec<LogFileEntry>> {
        let mut entries = Vec::new();
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(entries);
        }

        self.collect_log_files_for_user(user_id, &mut entries)?;

        Ok(entries)
    }

    fn collect_log_files_for_user(
        &self,
        user_id: &UserId,
        entries: &mut Vec<LogFileEntry>,
    ) -> Result<()> {
        let base_dir = &self.config.base_dir;
        if !base_dir.exists() {
            return Ok(());
        }

        let shard = self.config.shard_router.route_stream_user(user_id).folder_name();
        visit_dirs(base_dir, |window_dir| {
            let Some((window_start, window_end)) = Self::parse_window_dir(&window_dir) else {
                return Ok(true);
            };
            let log_file = window_dir.join(&shard).join(Self::user_log_file_name(user_id));
            if log_file.is_file() {
                entries.push(LogFileEntry {
                    window_start,
                    window_end,
                    path: log_file,
                });
            }
            Ok(true)
        })?;

        Ok(())
    }

    fn list_log_files_for_user_in_range(
        &self,
        user_id: &UserId,
        start_time: u64,
        end_time: u64,
    ) -> Result<Vec<LogFileEntry>> {
        let mut entries = self.list_log_files_for_user(user_id)?;
        entries.retain(|entry| entry.window_start <= end_time && entry.window_end > start_time);
        entries.sort_by_key(|entry| entry.window_start);
        Ok(entries)
    }

    fn list_log_files_for_user_latest(&self, user_id: &UserId) -> Result<Vec<LogFileEntry>> {
        let mut entries = self.list_log_files_for_user(user_id)?;
        entries.sort_by_key(|a| std::cmp::Reverse(a.window_start));
        Ok(entries)
    }

    fn collect_range_from_entries(
        &self,
        entries: &[LogFileEntry],
        start_time: u64,
        end_time: u64,
        limit: usize,
    ) -> Result<Vec<(StreamTableRowId, StreamTableRow)>> {
        // Replay all selected windows before applying LIMIT. Stopping at the
        // first N puts could resurrect a row deleted later in the same window.
        // Keep the latest visibility state by version, rather than O(N) retain
        // scans for each DELETE frame.
        let mut live: HashMap<i64, (StreamTableRowId, StreamTableRow)> = HashMap::new();

        for entry in entries {
            self.flush_segment(&entry.path)?;
            self.visit_records(&entry.path, |record| {
                match record {
                    StreamLogRecord::Put { row_id, row } => {
                        live.insert(row_id.version().as_i64(), (row_id, row));
                    },
                    StreamLogRecord::Delete { row_id, .. } => {
                        live.remove(&row_id.version().as_i64());
                    },
                }
                Ok(true)
            })?;
        }

        let mut rows: Vec<_> = live
            .into_values()
            .filter(|(_, row)| {
                let timestamp = row._timestamp;
                timestamp >= 0 && (timestamp as u64) >= start_time && (timestamp as u64) <= end_time
            })
            .collect();
        // Retain the original chronological semantics, independent of
        // HashMap iteration order or append order inside a segment.
        rows.sort_unstable_by_key(|(row_id, row)| (row._timestamp, row_id.version().as_i64()));
        rows.truncate(limit);
        Ok(rows)
    }

    /// Walk matching segments once. Cursor, TTL, and the page size are applied
    /// before a row is counted, and each page is handed off before the next.
    pub fn walk_ordered(
        &self,
        params: crate::WalkOrderedParams<'_>,
        mut on_page: impl FnMut(Vec<(StreamTableRowId, StreamTableRow)>) -> Result<bool>,
    ) -> Result<()> {
        let crate::WalkOrderedParams {
            user_id,
            start_time,
            end_time,
            start_seq,
            ttl_ms,
            now_ms,
            page_rows,
            max_rows,
        } = params;
        if page_rows == 0 {
            return Ok(());
        }
        let entries = self.list_log_files_for_user_in_range(user_id, start_time, end_time)?;
        let mut deleted: HashSet<i64> = HashSet::new();
        for entry in &entries {
            self.flush_segment(&entry.path)?;
            self.visit_records(&entry.path, |record| {
                if let StreamLogRecord::Delete { row_id, .. } = record {
                    deleted.insert(row_id.version().as_i64());
                }
                Ok(true)
            })?;
        }
        let mut page = Vec::with_capacity(page_rows.min(1024));
        let mut emitted = 0usize;
        let mut failed = None;
        for entry in &entries {
            if failed.is_some() {
                break;
            }
            self.flush_segment(&entry.path)?;
            let should_continue = self.visit_records(&entry.path, |record| {
                match record {
                    StreamLogRecord::Put { row_id, row } => {
                        let version = row_id.version().as_i64();
                        if deleted.contains(&version) {
                            return Ok(true);
                        }
                        if start_seq.is_some_and(|seq| version < seq) {
                            return Ok(true);
                        }
                        if ttl_ms.is_some_and(|ttl| {
                            (row._timestamp as u64).saturating_add(ttl) <= now_ms
                        }) {
                            return Ok(true);
                        }
                        page.push((row_id, row));
                        emitted += 1;
                        if page.len() >= page_rows {
                            match on_page(std::mem::take(&mut page)) {
                                Ok(true) => {},
                                Ok(false) => return Ok(false),
                                Err(error) => {
                                    failed = Some(error);
                                    return Ok(false);
                                },
                            }
                        }
                        if max_rows.is_some_and(|max| emitted >= max) {
                            return Ok(false);
                        }
                    },
                    StreamLogRecord::Delete { .. } => {},
                }
                Ok(true)
            })?;
            if !should_continue {
                break;
            }
        }
        if let Some(error) = failed {
            return Err(error);
        }
        if !page.is_empty() {
            on_page(page)?;
        }
        Ok(())
    }

    fn read_range_internal(
        &self,
        user_id: &UserId,
        start_time: u64,
        end_time: u64,
        limit: usize,
    ) -> Result<Vec<(StreamTableRowId, StreamTableRow)>> {
        if limit == 0 || start_time > end_time {
            return Ok(Vec::new());
        }

        let entries = self.list_log_files_for_user_in_range(user_id, start_time, end_time)?;
        if entries.is_empty() {
            return Ok(Vec::new());
        }

        self.collect_range_from_entries(&entries, start_time, end_time, limit)
    }

    fn read_latest_internal(
        &self,
        user_id: &UserId,
        limit: usize,
    ) -> Result<Vec<(StreamTableRowId, StreamTableRow)>> {
        let entries = self.list_log_files_for_user_latest(user_id)?;
        if entries.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }

        let mut results: Vec<(StreamTableRowId, StreamTableRow)> =
            Vec::with_capacity(limit.min(1024));
        let mut deleted: HashSet<i64> = HashSet::new();

        for entry in &entries {
            self.flush_segment(&entry.path)?;
            // Scan frame headers without reading payloads. A LIMIT 1 query
            // decodes only the tail frame(s), rather than allocating the
            // entire history file with fs::read.
            let file = File::open(&entry.path).map_err(|e| StreamLogError::Io(e.to_string()))?;
            let file_len = file.metadata().map_err(|e| StreamLogError::Io(e.to_string()))?.len();
            let mut reader = BufReader::new(file);
            let mut frame_offsets: Vec<(u64, usize)> = Vec::new();
            let mut cursor = 0u64;
            while cursor.saturating_add(4) <= file_len {
                let mut len_buf = [0u8; 4];
                reader.read_exact(&mut len_buf).map_err(|e| StreamLogError::Io(e.to_string()))?;
                let len = u32::from_le_bytes(len_buf) as usize;
                if len > MAX_STREAM_FRAME_BYTES {
                    return Err(StreamLogError::Serialization(format!(
                        "stream frame length {len} exceeds {MAX_STREAM_FRAME_BYTES} byte safety limit"
                    )));
                }
                let payload_start = cursor + 4;
                let Some(next) = payload_start.checked_add(len as u64) else {
                    return Err(StreamLogError::Serialization(
                        "stream frame offset overflow".to_string(),
                    ));
                };
                if next > file_len {
                    // The last partial frame is ignored like the forward
                    // reader. No earlier complete frames are discarded.
                    break;
                }
                frame_offsets.push((payload_start, len));
                reader
                    .seek(SeekFrom::Start(next))
                    .map_err(|e| StreamLogError::Io(e.to_string()))?;
                cursor = next;
            }

            for (payload_start, len) in frame_offsets.into_iter().rev() {
                reader
                    .seek(SeekFrom::Start(payload_start))
                    .map_err(|e| StreamLogError::Io(e.to_string()))?;
                let mut frame = vec![0u8; len];
                reader.read_exact(&mut frame).map_err(|e| StreamLogError::Io(e.to_string()))?;
                match kalamdb_serialization::decode_raw_stream_record(&frame)
                    .map_err(|e| StreamLogError::Serialization(e.to_string()))?
                {
                    kalamdb_serialization::RawStreamRecord::Put {
                        user_id,
                        version,
                        timestamp,
                        row_payload,
                    } => {
                        if deleted.contains(&version) {
                            continue;
                        }
                        let uid = UserId::new(user_id);
                        let ver = VersionId::try_from_i64(version)
                            .map_err(|e| StreamLogError::Serialization(e.to_string()))?;
                        let row = kalamdb_serialization::decode_stream_row(
                            row_payload,
                            &self.schema,
                            uid.clone(),
                            ver,
                            timestamp,
                        )
                        .map_err(|e| StreamLogError::Serialization(e.to_string()))?;
                        results.push((StreamTableRowId::new(uid, ver), row));
                        if results.len() >= limit {
                            return Ok(results);
                        }
                    },
                    kalamdb_serialization::RawStreamRecord::Delete { version, .. } => {
                        deleted.insert(version);
                    },
                }
            }
        }

        Ok(results)
    }
}

impl StreamLogStore for FileStreamLogStore {
    fn append_rows(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        rows: HashMap<StreamTableRowId, StreamTableRow>,
    ) -> Result<()> {
        let mut ordered: Vec<(StreamTableRowId, StreamTableRow)> = rows.into_iter().collect();
        ordered.sort_by_key(|(row_id, _)| row_id.version().as_i64());
        self.append_puts(table_id, user_id, &ordered)
    }

    fn read_with_limit(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        limit: usize,
    ) -> Result<HashMap<StreamTableRowId, StreamTableRow>> {
        self.ensure_table(table_id)?;
        let rows = self.read_latest_internal(user_id, limit)?;
        Ok(rows.into_iter().collect())
    }

    fn read_in_time_range(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        start_time: u64,
        end_time: u64,
        limit: usize,
    ) -> Result<HashMap<StreamTableRowId, StreamTableRow>> {
        self.ensure_table(table_id)?;
        let rows = self.read_range_internal(user_id, start_time, end_time, limit)?;
        Ok(rows.into_iter().collect())
    }

    fn delete_old_logs(&self, before_time: u64) -> Result<()> {
        let _ = self.delete_old_logs_with_count(before_time)?;
        Ok(())
    }
}

impl Drop for FileStreamLogStore {
    fn drop(&mut self) {
        // Best-effort flush of all open segment writers on shutdown.
        let _ = self.flush_all();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, HashMap, HashSet},
        fs,
        path::PathBuf,
        sync::Arc,
    };

    use chrono::{Datelike, TimeZone, Timelike};
    use datafusion::scalar::ScalarValue;
    use kalamdb_commons::{
        ids::{StreamTableRowId, VersionId},
        models::{rows::Row, SchemaId, StreamTableRow, TableId, TableName, UserId},
    };
    use kalamdb_serialization::StorageSchema;
    use kalamdb_sharding::ShardRouter;

    use super::{FileStreamLogStore, MAX_OPEN_SEGMENTS};
    use crate::{
        config::StreamLogConfig, record::StreamLogRecord, store_trait::StreamLogStore,
        time_bucket::StreamTimeBucket,
    };

    fn temp_base_dir(prefix: &str) -> PathBuf {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let mut path = std::env::temp_dir();
        path.push(format!("{}_{}_{}", prefix, std::process::id(), now));
        fs::create_dir_all(&path).unwrap();
        path
    }

    fn version_from_local(sequence: u64) -> VersionId {
        VersionId::try_from_local_sequence(sequence).expect("local version")
    }

    fn window_start_ms(bucket: StreamTimeBucket, ts_ms: u64) -> u64 {
        let dt = chrono::Utc
            .timestamp_millis_opt(ts_ms as i64)
            .single()
            .unwrap_or_else(|| chrono::Utc.timestamp_millis_opt(0).single().unwrap());

        match bucket {
            StreamTimeBucket::Minute => dt
                .with_second(0)
                .and_then(|v| v.with_nanosecond(0))
                .map(|v| v.timestamp_millis() as u64)
                .unwrap_or(ts_ms),
            StreamTimeBucket::Hour => dt
                .with_minute(0)
                .and_then(|v| v.with_second(0))
                .and_then(|v| v.with_nanosecond(0))
                .map(|v| v.timestamp_millis() as u64)
                .unwrap_or(ts_ms),
            StreamTimeBucket::Day => dt
                .date_naive()
                .and_hms_opt(0, 0, 0)
                .map(|naive| chrono::Utc.from_utc_datetime(&naive))
                .map(|v| v.timestamp_millis() as u64)
                .unwrap_or(ts_ms),
            StreamTimeBucket::Week => {
                let weekday = dt.weekday().num_days_from_monday() as i64;
                let date = dt.date_naive() - chrono::Duration::days(weekday);
                let naive = date.and_hms_opt(0, 0, 0);
                naive
                    .map(|v| chrono::Utc.from_utc_datetime(&v).timestamp_millis() as u64)
                    .unwrap_or(ts_ms)
            },
            StreamTimeBucket::Month => chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)
                .and_then(|d| d.and_hms_opt(0, 0, 0))
                .map(|v| chrono::Utc.from_utc_datetime(&v).timestamp_millis() as u64)
                .unwrap_or(ts_ms),
        }
    }

    fn build_row(user_id: &UserId, version: VersionId, timestamp: i64) -> StreamTableRow {
        let values: BTreeMap<String, ScalarValue> = BTreeMap::new();
        StreamTableRow {
            user_id: user_id.clone(),
            _version: version,
            _timestamp: timestamp,
            fields: Row::new(values),
        }
    }

    fn create_store(
        base_dir: PathBuf,
        table_id: TableId,
        shard_router: ShardRouter,
        bucket: StreamTimeBucket,
    ) -> FileStreamLogStore {
        FileStreamLogStore::new(
            StreamLogConfig {
                base_dir,
                shard_router,
                bucket,
                table_id,
            },
            Arc::new(StorageSchema::new(1, Vec::new())),
        )
    }

    #[test]
    fn test_delete_old_logs_cleans_files_and_folders() {
        let base_dir = temp_base_dir("kalamdb_streams_delete_old");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let shard_router = ShardRouter::new(4, 1);
        let bucket = StreamTimeBucket::Hour;

        let store = create_store(base_dir.clone(), table_id.clone(), shard_router.clone(), bucket);

        let user_id = UserId::new("user-1");
        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        let old_ts = now_ms.saturating_sub(3 * 60 * 60 * 1000);
        let new_ts = now_ms.saturating_sub(10 * 60 * 1000);

        let old_version = version_from_local(1);
        let new_version = version_from_local(2);
        let old_id = StreamTableRowId::new(user_id.clone(), old_version);
        let new_id = StreamTableRowId::new(user_id.clone(), new_version);

        let mut rows = HashMap::new();
        rows.insert(old_id.clone(), build_row(&user_id, old_version, old_ts as i64));
        rows.insert(new_id.clone(), build_row(&user_id, new_version, new_ts as i64));

        store.append_rows(&table_id, &user_id, rows).expect("append_rows failed");

        let old_window = window_start_ms(bucket, old_ts);
        let new_window = window_start_ms(bucket, new_ts);
        let old_path = store.log_path(&user_id, old_window);
        let new_path = store.log_path(&user_id, new_window);
        let old_window_dir = store.window_dir(old_window);

        assert!(old_path.exists(), "expected old log file to exist");
        assert!(new_path.exists(), "expected new log file to exist");
        assert_eq!(
            old_path.file_name().and_then(|name| name.to_str()),
            Some("user-1.log"),
            "expected stream rows to be stored directly as <user_id>.log"
        );
        assert_ne!(
            old_path
                .parent()
                .and_then(|parent| parent.file_name())
                .and_then(|name| name.to_str()),
            Some(user_id.as_str()),
            "expected no per-user directory in the stream file layout"
        );
        assert_eq!(store.open_segment_count(), 2);
        assert!(
            store
                .has_logs_before(now_ms.saturating_sub(60 * 60 * 1000))
                .expect("has_logs_before failed"),
            "expected logs before cutoff"
        );

        let deleted = store
            .delete_old_logs_with_count(now_ms.saturating_sub(60 * 60 * 1000))
            .expect("delete_old_logs_with_count failed");
        assert!(deleted >= 1, "expected at least one log file deleted");

        assert!(!old_path.exists(), "expected old log file to be deleted");
        assert!(new_path.exists(), "expected new log file to remain");
        assert_eq!(store.open_segment_count(), 1);

        assert!(!old_window_dir.exists(), "expected old window directory to be removed");
        assert!(base_dir.exists(), "expected base dir to remain");

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_concurrent_writes_from_multiple_users() {
        let base_dir = temp_base_dir("kalamdb_streams_concurrent");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = std::sync::Arc::new(create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        ));

        let num_users: usize = 50;
        let writes_per_user: usize = 100;
        let mut handles = Vec::new();

        for i in 0..num_users {
            let store = std::sync::Arc::clone(&store);
            let tid = table_id.clone();
            handles.push(std::thread::spawn(move || {
                let user_id = UserId::new(format!("user-{}", i));
                let now_ms = chrono::Utc::now().timestamp_millis();
                for j in 0..writes_per_user {
                    let version = version_from_local((i * 10000 + j + 1) as u64);
                    let row_id = StreamTableRowId::new(user_id.clone(), version);
                    let row = build_row(&user_id, version, now_ms);
                    store.append_row(&tid, &user_id, &row_id, &row).unwrap();
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // Flush before reading so buffered data is visible on disk.
        store.flush_all().unwrap();

        for i in 0..num_users {
            let user_id = UserId::new(format!("user-{}", i));
            let rows = store.read_with_limit(&table_id, &user_id, writes_per_user + 1).unwrap();
            assert_eq!(
                rows.len(),
                writes_per_user,
                "user-{} should have {} rows, got {}",
                i,
                writes_per_user,
                rows.len()
            );
        }

        assert!(store.open_segment_count() > 0);
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_calendar_month_window_ends_at_next_month_boundary() {
        let base_dir = temp_base_dir("kalamdb_streams_month_windows");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id,
            ShardRouter::new(4, 1),
            StreamTimeBucket::Month,
        );
        let start = chrono::Utc
            .with_ymd_and_hms(2024, 2, 1, 0, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis() as u64;
        let path = store.window_dir(start);
        let (parsed_start, end) = FileStreamLogStore::parse_window_dir(&path).unwrap();
        let march = chrono::Utc
            .with_ymd_and_hms(2024, 3, 1, 0, 0, 0)
            .single()
            .unwrap()
            .timestamp_millis() as u64;
        assert_eq!(parsed_start, start);
        assert_eq!(end, march);
        assert_eq!(end - start, 29 * 24 * 60 * 60 * 1000);
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_rejects_oversized_stream_frame_without_allocating_payload() {
        let base_dir = temp_base_dir("kalamdb_streams_oversized_frame");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );
        let user_id = UserId::new("user-corrupt");
        let now = chrono::Utc::now().timestamp_millis() as u64;
        let window = store.window_start_ms(now);
        let path = store.log_path(&user_id, window);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, u32::MAX.to_le_bytes()).unwrap();

        assert!(
            store.read_in_time_range(&table_id, &user_id, 0, u64::MAX, 1).is_err(),
            "corrupt frame sizes must return an error rather than allocate gigabytes"
        );
        assert!(
            store.read_with_limit(&table_id, &user_id, 1).is_err(),
            "the reverse reader must reject oversized frame lengths too"
        );
        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_open_segment_cache_is_bounded() {
        let base_dir = temp_base_dir("kalamdb_streams_segment_cap");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );

        let user_count = MAX_OPEN_SEGMENTS + 64;
        let now_ms = chrono::Utc::now().timestamp_millis();
        for i in 0..user_count {
            let user_id = UserId::new(format!("user-{}", i));
            let version = version_from_local((i + 1) as u64);
            let row_id = StreamTableRowId::new(user_id.clone(), version);
            let row = build_row(&user_id, version, now_ms);
            store.append_row(&table_id, &user_id, &row_id, &row).unwrap();
        }

        assert!(
            store.open_segment_count() <= MAX_OPEN_SEGMENTS,
            "open segment cache exceeded cap: {} > {}",
            store.open_segment_count(),
            MAX_OPEN_SEGMENTS
        );

        let first_user = UserId::new("user-0");
        let read = store.read_with_limit(&table_id, &first_user, 10).unwrap();
        assert_eq!(read.len(), 1, "evicted segment should remain readable");

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_flush_all_and_close_idle() {
        let base_dir = temp_base_dir("kalamdb_streams_flush");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );

        let user_id = UserId::new("user-flush");
        let version = version_from_local(42);
        let row_id = StreamTableRowId::new(user_id.clone(), version);
        let row = build_row(&user_id, version, chrono::Utc::now().timestamp_millis());
        store.append_row(&table_id, &user_id, &row_id, &row).unwrap();

        assert_eq!(store.open_segment_count(), 1);
        store.flush_all().unwrap();

        // After flush, segment is still open (not idle yet).
        assert_eq!(store.open_segment_count(), 1);

        // Closing with zero idle time should close all segments.
        store.close_idle_segments(std::time::Duration::ZERO);
        assert_eq!(store.open_segment_count(), 0);

        // Data should still be readable from disk.
        let read = store.read_with_limit(&table_id, &user_id, 10).unwrap();
        assert_eq!(read.len(), 1);

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_range_limit_does_not_resurrect_deleted_rows() {
        let base_dir = temp_base_dir("kalamdb_streams_range_delete_limit");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );

        let user_id = UserId::new("user-range");
        let timestamp = chrono::Utc::now().timestamp_millis();
        let first_version = version_from_local(1);
        let second_version = version_from_local(2);
        let first_id = StreamTableRowId::new(user_id.clone(), first_version);
        let second_id = StreamTableRowId::new(user_id.clone(), second_version);

        store
            .append_row(
                &table_id,
                &user_id,
                &first_id,
                &build_row(&user_id, first_version, timestamp),
            )
            .unwrap();
        store
            .append_row(
                &table_id,
                &user_id,
                &second_id,
                &build_row(&user_id, second_version, timestamp),
            )
            .unwrap();
        store.append_delete(&table_id, &user_id, &first_id, timestamp).unwrap();

        let rows = store
            .read_in_time_range(
                &table_id,
                &user_id,
                (timestamp - 1000) as u64,
                (timestamp + 1000) as u64,
                1,
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows.contains_key(&second_id));
        assert!(!rows.contains_key(&first_id));

        let excluded = store
            .read_in_time_range(
                &table_id,
                &user_id,
                (timestamp + 1) as u64,
                (timestamp + 2000) as u64,
                10,
            )
            .unwrap();
        assert!(excluded.is_empty(), "partial-window timestamp filtering must be exact");

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn test_append_puts_roundtrips_in_seq_order() {
        let base_dir = temp_base_dir("kalamdb_streams_append_puts");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );

        let user_id = UserId::new("user-batch");
        let now_ms = chrono::Utc::now().timestamp_millis() as u64;
        let timestamps = [
            now_ms.saturating_sub(2_000),
            now_ms.saturating_sub(1_000),
            now_ms,
        ];
        let rows: Vec<(StreamTableRowId, StreamTableRow)> = timestamps
            .into_iter()
            .enumerate()
            .map(|(idx, ts)| {
                let version = version_from_local((idx + 1) as u64);
                let row_id = StreamTableRowId::new(user_id.clone(), version);
                let row = build_row(&user_id, version, ts as i64);
                (row_id, row)
            })
            .collect();

        store.append_puts(&table_id, &user_id, &rows).unwrap();
        store.flush_all().unwrap();

        let read = store.read_in_time_range(&table_id, &user_id, 0, u64::MAX, 10).unwrap();
        assert_eq!(read.len(), 3);
        for (row_id, row) in &rows {
            assert_eq!(read.get(row_id).expect("row present"), row);
        }

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn remove_events_tombstones_each_event_in_its_own_window() {
        let base_dir = temp_base_dir("kalamdb_streams_remove_events");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );
        let user_id = UserId::new("user-remove");
        let hour = 60 * 60 * 1000_i64;
        let later = 1_700_000_000_000_i64;
        let earlier = later - 3 * hour;
        let rows: Vec<_> = [(1, earlier), (2, earlier), (3, later), (4, later)]
            .into_iter()
            .map(|(sequence, timestamp)| {
                let version = version_from_local(sequence);
                (
                    StreamTableRowId::new(user_id.clone(), version),
                    build_row(&user_id, version, timestamp),
                )
            })
            .collect();
        store.append_puts(&table_id, &user_id, &rows).unwrap();

        // Version 99 does not exist. It must not be counted or get a tombstone.
        let targets = HashSet::from([
            version_from_local(1),
            version_from_local(3),
            version_from_local(99),
        ]);
        let mut removed = Vec::new();
        store.remove_events(&table_id, &user_id, &targets, 0, &mut removed).unwrap();
        let removed: Vec<_> =
            removed.iter().map(|(id, row)| (id.version(), row._timestamp)).collect();
        assert_eq!(
            removed,
            [
                (version_from_local(1), earlier),
                (version_from_local(3), later)
            ]
        );

        let mut repeated = Vec::new();
        store.remove_events(&table_id, &user_id, &targets, 0, &mut repeated).unwrap();
        assert!(repeated.is_empty(), "a repeated delete removes nothing");

        for (timestamp, version) in [(earlier, 1), (later, 3)] {
            let path = store.log_path(&user_id, store.window_start_ms(timestamp as u64));
            let mut tombstones = Vec::new();
            store
                .visit_records(&path, |record| {
                    if let StreamLogRecord::Delete { row_id, timestamp } = record {
                        tombstones.push((row_id.version(), timestamp));
                    }
                    Ok(true)
                })
                .unwrap();
            assert_eq!(tombstones, [(version_from_local(version), timestamp)]);
        }
        assert_eq!(
            store.list_log_files_for_user(&user_id).unwrap().len(),
            2,
            "the missing event must not create a window"
        );

        let _ = fs::remove_dir_all(&base_dir);
    }

    #[test]
    fn remove_events_leaves_expired_windows_alone() {
        let base_dir = temp_base_dir("kalamdb_streams_remove_expired");
        let table_id = TableId::new(SchemaId::new("test_ns"), TableName::new("events"));
        let store = create_store(
            base_dir.clone(),
            table_id.clone(),
            ShardRouter::new(4, 1),
            StreamTimeBucket::Hour,
        );
        let user_id = UserId::new("user-expired");
        let timestamp = 1_700_000_000_000_i64;
        let version = version_from_local(1);
        let row_id = StreamTableRowId::new(user_id.clone(), version);
        store
            .append_row(&table_id, &user_id, &row_id, &build_row(&user_id, version, timestamp))
            .unwrap();
        let targets = HashSet::from([version]);

        let mut removed = Vec::new();
        store
            .remove_events(&table_id, &user_id, &targets, timestamp as u64 + 1, &mut removed)
            .unwrap();
        assert!(removed.is_empty(), "an expired event is not removed by DELETE");

        // Cleanup can win between the lookup and the tombstone write.
        let path = store.log_path(&user_id, store.window_start_ms(timestamp as u64));
        store.delete_old_logs_with_count(u64::MAX).unwrap();
        let tombstone = store.encode_delete_frame(&row_id, timestamp).unwrap();
        assert!(!store.append_tombstones(&path, &tombstone, 1).unwrap());
        assert!(!path.exists(), "a delete must not recreate an expired window");

        let _ = fs::remove_dir_all(&base_dir);
    }
}
