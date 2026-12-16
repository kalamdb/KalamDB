//! Bounded per-scope change log for live-query resume.
//!
//! One log is shared by every subscriber of a user table or a shared table.
//! The cache retains recent changes. A second, constant-size watermark tracks
//! the append-only suffix that can also be read from the table itself.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use datafusion_common::ScalarValue;
use kalamdb_commons::{
    constants::SystemColumnNames,
    conversions::estimate_scalar_value_size,
    ids::{VersionDomain, VersionId},
    models::{rows::Row, TableId, UserId},
    websocket::{ChangeNotification, ChangeType},
};
use parking_lot::Mutex;

/// Changes retained for one table scope. Shared by all of its subscribers.
const MAX_EVENTS_PER_SCOPE: usize = 16_384;

/// Table scopes that keep a resume log. Idle scopes are evicted first.
const MAX_SCOPES: usize = 64;

/// Bound the allocations made for a replay delivery, even for a large request.
const MAX_REPLAY_PAGE_EVENTS: usize = 128;
const MAX_REPLAY_PAGE_BYTES: usize = 2 * 1024 * 1024;
const MAX_RETAINED_SCOPE_BYTES: usize = 8 * 1024 * 1024;

static NEXT_SCOPE_GENERATION: AtomicU64 = AtomicU64::new(1);

/// Storage only needs the missing prefix. Resume from memory once caught up.
pub(crate) struct InsertWindow {
    pub(crate) generation: u64,
    pub(crate) through: VersionId,
    pub(crate) read_until: VersionId,
    pub(crate) limit: usize,
    pub(crate) domain: Option<VersionDomain>,
}

pub(crate) struct ReplayPage {
    pub(crate) generation: u64,
    pub(crate) through: VersionId,
    pub(crate) next_after: VersionId,
    pub(crate) has_more: bool,
    pub(crate) events: Vec<Arc<ChangeNotification>>,
}

impl ReplayPage {
    /// Storage supplies up to one page plus a lookahead (reported by has_more).
    /// Leave any byte-budget overflow for the next exclusive keyset read.
    pub(crate) fn from_inserts(
        table_id: &TableId,
        window: &InsertWindow,
        from: VersionId,
        rows: Vec<Row>,
        mut has_more: bool,
    ) -> Option<Self> {
        let through = window.through;
        let generation = window.generation;
        let mut events = Vec::with_capacity(rows.len());
        let mut bytes = 0usize;
        let mut next_after = from;
        for row in rows {
            let event = ChangeNotification::insert(table_id.clone(), row);
            let version = version_of(&event)?;
            if version <= next_after || version > window.read_until {
                return None;
            }
            bytes = bytes.saturating_add(estimated_event_bytes(&event));
            if !events.is_empty() && bytes > MAX_REPLAY_PAGE_BYTES {
                has_more = true;
                break;
            }
            events.push(Arc::new(event));
            next_after = version;
        }
        if has_more && (events.is_empty() || next_after == window.read_until) {
            return None;
        }
        // RLS may hide the tail or the entire range.
        if !has_more {
            next_after = window.read_until;
            has_more = next_after < through;
        }
        Some(Self {
            generation,
            through,
            next_after,
            has_more,
            events,
        })
    }
}

fn estimated_row_bytes(row: &Row) -> usize {
    row.values.iter().fold(0usize, |bytes, (column, value)| {
        bytes
            .saturating_add(column.len())
            .saturating_add(estimate_scalar_value_size(value))
            .saturating_add(64)
    })
}

fn estimated_event_bytes(event: &ChangeNotification) -> usize {
    estimated_row_bytes(&event.row_data)
        .saturating_add(event.old_data.as_ref().map_or(0, estimated_row_bytes))
        .saturating_add(128)
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct ScopeKey {
    user_id: Option<UserId>,
    table_id: TableId,
}

struct ReplayEvent {
    version: VersionId,
    notification: Arc<ChangeNotification>,
    estimated_bytes: usize,
}

struct ScopeLog {
    generation: u64,
    retained_bytes: usize,
    domain: Option<VersionDomain>,
    /// Exclusive resume floor. A cursor `from` is covered when `from >= covered_from`
    /// and every later commit is still queued.
    covered_from: Option<VersionId>,
    /// Exclusive lower bound of the continuously observed insert-only suffix.
    /// Unlike covered_from, evicting a cached row does not advance this floor.
    insert_floor: Option<VersionId>,
    /// Front of the log has been dropped, or an event arrived without a version.
    discarded: bool,
    /// Snapshot saw no row, so the first recorded version is a valid floor.
    empty_snapshot: bool,
    events: VecDeque<ReplayEvent>,
}

impl ScopeLog {
    fn new() -> Self {
        Self {
            generation: NEXT_SCOPE_GENERATION.fetch_add(1, Ordering::Relaxed),
            retained_bytes: 0,
            domain: None,
            covered_from: None,
            insert_floor: None,
            discarded: false,
            empty_snapshot: false,
            events: VecDeque::new(),
        }
    }

    fn note_snapshot(&mut self, snapshot: VersionId) {
        if self.discarded {
            return;
        }
        self.empty_snapshot = false;
        // A later, more restrictive query may see an older maximum.
        // Never claim coverage of an earlier prefix we did not retain.
        if self.covered_from.is_none() {
            self.covered_from = Some(snapshot);
            self.insert_floor = Some(self.insert_floor.map_or(snapshot, |v| v.max(snapshot)));
        }
    }

    fn note_empty(&mut self) {
        if self.discarded {
            return;
        }
        self.empty_snapshot = true;
    }

    fn covers(&self, from: VersionId) -> bool {
        self.covered_from.is_some_and(|floor| from >= floor)
    }

    fn invalidate(&mut self) {
        self.events.clear();
        self.retained_bytes = 0;
        self.generation = NEXT_SCOPE_GENERATION.fetch_add(1, Ordering::Relaxed);
        self.covered_from = None;
        self.insert_floor = None;
        self.discarded = true;
        self.empty_snapshot = false;
    }

    fn push(&mut self, version: VersionId, notification: Arc<ChangeNotification>) {
        if self.covered_from.is_none() && self.empty_snapshot && !self.discarded {
            self.covered_from = Some(version);
            self.insert_floor = Some(version);
        }
        // A decreasing version invalidates the ordered replay prefix.
        if self.events.back().is_some_and(|last| last.version >= version) {
            self.invalidate();
            return;
        }
        let estimated_bytes = estimated_event_bytes(notification.as_ref());
        if estimated_bytes > MAX_RETAINED_SCOPE_BYTES {
            self.invalidate();
            return;
        }
        // An edit can erase an earlier version from a current-row scan, even
        // if the edit is newer than the fence of a replay already in flight.
        if !matches!(notification.change_type, ChangeType::Insert)
            || notification.old_data.is_some()
        {
            self.insert_floor = Some(self.insert_floor.map_or(version, |floor| floor.max(version)));
        }
        self.retained_bytes = self.retained_bytes.saturating_add(estimated_bytes);
        self.events.push_back(ReplayEvent {
            version,
            notification,
            estimated_bytes,
        });
        while self.events.len() > MAX_EVENTS_PER_SCOPE
            || self.retained_bytes > MAX_RETAINED_SCOPE_BYTES
        {
            if let Some(dropped) = self.events.pop_front() {
                self.retained_bytes = self.retained_bytes.saturating_sub(dropped.estimated_bytes);
                self.discarded = true;
                self.empty_snapshot = false;
                self.covered_from = Some(dropped.version);
            }
        }
    }

    fn page_after(
        &self,
        from: VersionId,
        through: Option<VersionId>,
        limit: usize,
    ) -> Option<ReplayPage> {
        if !self.covers(from) {
            return None;
        }
        let latest = self.events.back().map_or(from, |event| event.version.max(from));
        let through = through.unwrap_or(latest);
        if from > through || through > latest {
            return None;
        }

        // Later writes belong to live delivery, never to an indefinitely
        // growing background replay.
        let start = self.events.partition_point(|event| event.version <= from);
        let end = self.events.partition_point(|event| event.version <= through);
        let limit = limit.clamp(1, MAX_REPLAY_PAGE_EVENTS);
        let mut events = Vec::with_capacity(limit.min(end.saturating_sub(start)));
        let mut bytes = 0usize;
        let mut next_after = from;
        for event in self.events.iter().skip(start).take(end.saturating_sub(start)) {
            let next_bytes = bytes.saturating_add(event.estimated_bytes);
            if events.len() >= limit || (!events.is_empty() && next_bytes > MAX_REPLAY_PAGE_BYTES) {
                break;
            }
            events.push(Arc::clone(&event.notification));
            bytes = next_bytes;
            next_after = event.version;
        }
        let has_more = events.len() < end.saturating_sub(start);
        if !has_more {
            next_after = through;
        }
        Some(ReplayPage {
            generation: self.generation,
            through,
            next_after,
            has_more,
            events,
        })
    }

    fn changes_after(&self, from: VersionId) -> Vec<Arc<ChangeNotification>> {
        self.events
            .iter()
            .filter(|event| event.version > from)
            .map(|event| Arc::clone(&event.notification))
            .collect()
    }
}

struct ReplayState {
    scopes: HashMap<ScopeKey, ScopeLog>,
    lru: VecDeque<ScopeKey>,
}

impl ReplayState {
    fn new() -> Self {
        Self {
            scopes: HashMap::new(),
            lru: VecDeque::new(),
        }
    }

    fn touch(&mut self, key: &ScopeKey) {
        if let Some(position) = self.lru.iter().position(|existing| existing == key) {
            if let Some(existing) = self.lru.remove(position) {
                self.lru.push_back(existing);
            }
        }
    }

    fn begin(&mut self, key: ScopeKey) {
        if self.scopes.contains_key(&key) {
            self.touch(&key);
            return;
        }
        while self.scopes.len() >= MAX_SCOPES {
            let Some(evicted) = self.lru.pop_front() else {
                break;
            };
            self.scopes.remove(&evicted);
        }
        self.scopes.insert(key.clone(), ScopeLog::new());
        self.lru.push_back(key);
    }
}

/// Process-local resume log. Memory is capped per table and across tables.
pub(crate) struct ReplayLog {
    inner: Mutex<ReplayState>,
}

impl ReplayLog {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(ReplayState::new()),
        }
    }

    /// A recreated or moved table must never inherit an earlier replay buffer.
    pub(crate) fn bind_domain(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        domain: Option<&VersionDomain>,
    ) {
        let mut inner = self.inner.lock();
        let key = ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        };
        inner.begin(key.clone());
        let scope = inner.scopes.get_mut(&key).expect("scope initialized");
        if scope.domain.as_ref() != domain {
            *scope = ScopeLog::new();
            scope.domain = domain.cloned();
        }
    }

    pub(crate) fn tracking(&self, user_id: Option<&UserId>, table_id: &TableId) -> bool {
        let inner = self.inner.lock();
        inner.scopes.contains_key(&ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        })
    }

    pub(crate) fn note_snapshot(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        snapshot: VersionId,
    ) {
        let mut inner = self.inner.lock();
        let key = ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        };
        inner.begin(key.clone());
        if let Some(scope) = inner.scopes.get_mut(&key) {
            scope.note_snapshot(snapshot);
        }
    }

    pub(crate) fn note_empty(&self, user_id: Option<&UserId>, table_id: &TableId) {
        let mut inner = self.inner.lock();
        let key = ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        };
        inner.begin(key.clone());
        if let Some(scope) = inner.scopes.get_mut(&key) {
            scope.note_empty();
        }
    }

    pub(crate) fn record(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        notification: Arc<ChangeNotification>,
    ) {
        let mut inner = self.inner.lock();
        let key = ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        };
        let Some(scope) = inner.scopes.get_mut(&key) else {
            return;
        };
        let Some(version) = version_of(notification.as_ref()) else {
            scope.invalidate();
            return;
        };
        scope.push(version, notification);
        inner.touch(&key);
    }

    #[cfg(test)]
    pub(crate) fn covers(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        from: VersionId,
    ) -> bool {
        let inner = self.inner.lock();
        inner
            .scopes
            .get(&ScopeKey {
                user_id: user_id.cloned(),
                table_id: table_id.clone(),
            })
            .is_some_and(|scope| scope.covers(from))
    }

    pub(crate) fn page_after(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        from: VersionId,
        through: Option<VersionId>,
        limit: usize,
    ) -> Option<ReplayPage> {
        let inner = self.inner.lock();
        inner
            .scopes
            .get(&ScopeKey {
                user_id: user_id.cloned(),
                table_id: table_id.clone(),
            })?
            .page_after(from, through, limit)
    }

    /// Only valid for an uninterrupted scope. Never infer coverage from the
    /// presence of a row in storage or from a cursor supplied by the client.
    pub(crate) fn insert_window(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        from: VersionId,
        through: Option<VersionId>,
    ) -> Option<InsertWindow> {
        let inner = self.inner.lock();
        let scope = inner.scopes.get(&ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        })?;
        // A mutation can arrive during the initial snapshot. Do not enable
        // storage reads until this scope actually has a snapshot boundary.
        let floor = scope.covered_from?;
        let latest = scope.events.back()?.version;
        let through = through.unwrap_or(latest);
        let read_until = floor.min(through);
        if from < scope.insert_floor? || from >= read_until || through > latest {
            return None;
        }
        // Estimate a suitable SQL limit for wide rows. The page builder
        // enforces the actual delivery budget even if older rows are wider.
        let mean = scope.retained_bytes / scope.events.len();
        Some(InsertWindow {
            generation: scope.generation,
            through,
            read_until,
            limit: (MAX_REPLAY_PAGE_BYTES / mean.max(1)).clamp(1, MAX_REPLAY_PAGE_EVENTS),
            domain: scope.domain.clone(),
        })
    }

    pub(crate) fn changes_after(
        &self,
        user_id: Option<&UserId>,
        table_id: &TableId,
        from: VersionId,
    ) -> Option<Vec<Arc<ChangeNotification>>> {
        // Return `None` for an expired prefix, distinct from a valid empty
        // replay. Validate coverage while capturing the events under this lock.
        let inner = self.inner.lock();
        let scope = inner.scopes.get(&ScopeKey {
            user_id: user_id.cloned(),
            table_id: table_id.clone(),
        })?;
        if !scope.covers(from) {
            return None;
        }
        Some(scope.changes_after(from))
    }
}

fn version_of(notification: &ChangeNotification) -> Option<VersionId> {
    notification
        .row_data
        .values
        .get(SystemColumnNames::VERSION)
        .and_then(|value| match value {
            ScalarValue::Int64(Some(version)) => VersionId::try_from_i64(*version).ok(),
            ScalarValue::UInt64(Some(version)) => VersionId::try_from_i64(*version as i64).ok(),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use datafusion_common::ScalarValue;
    use kalamdb_commons::{
        constants::SystemColumnNames,
        ids::{VersionDomain, VersionId},
        models::{rows::Row, SchemaId, TableId, TableName, UserId},
        websocket::ChangeNotification,
    };

    use super::*;

    fn table() -> TableId {
        TableId::new(SchemaId::from("app"), TableName::from("items"))
    }

    fn change(version: i64) -> Arc<ChangeNotification> {
        let mut values = BTreeMap::new();
        values.insert("id".to_string(), ScalarValue::Int64(Some(version)));
        values.insert(SystemColumnNames::VERSION.to_string(), ScalarValue::Int64(Some(version)));
        Arc::new(ChangeNotification::insert(table(), Row::new(values)))
    }

    #[test]
    fn changing_history_discards_replay_floor() {
        let log = ReplayLog::new();
        let table = TableId::new("app".into(), "events".into());
        let domain = VersionDomain::new("first", table.clone(), 0);
        let version = VersionId::try_from_raw(65536).unwrap();
        log.bind_domain(None, &table, Some(&domain));
        log.note_snapshot(None, &table, version);
        assert!(log.changes_after(None, &table, version).is_some());
        let changed = VersionDomain::new("second", table.clone(), 0);
        log.bind_domain(None, &table, Some(&changed));
        assert!(log.changes_after(None, &table, version).is_none());
    }

    #[test]
    fn resume_replays_only_versions_after_the_snapshot_floor() {
        let log = ReplayLog::new();
        let user = UserId::new("user-a");
        log.note_snapshot(Some(&user), &table(), VersionId::try_from_i64(10).unwrap());
        log.record(Some(&user), &table(), change(11));
        log.record(Some(&user), &table(), change(12));

        let from = VersionId::try_from_i64(10).unwrap();
        let replayed = log.changes_after(Some(&user), &table(), from).expect("covered");
        assert_eq!(replayed.len(), 2);
        assert!(log.covers(Some(&user), &table(), from));
        assert!(!log.covers(Some(&user), &table(), VersionId::try_from_i64(9).unwrap()));
    }

    #[test]
    fn discarded_prefix_rejects_an_older_cursor() {
        let log = ReplayLog::new();
        let user = UserId::new("user-a");
        log.note_snapshot(Some(&user), &table(), VersionId::try_from_i64(1).unwrap());
        for version in 2..=(MAX_EVENTS_PER_SCOPE as i64 + 3) {
            log.record(Some(&user), &table(), change(version));
        }

        assert!(!log.covers(Some(&user), &table(), VersionId::try_from_i64(1).unwrap()));
        let covered = VersionId::try_from_i64((MAX_EVENTS_PER_SCOPE as i64) + 3).unwrap();
        assert!(log.covers(Some(&user), &table(), covered));
        assert!(log.changes_after(Some(&user), &table(), covered).unwrap().is_empty());
    }

    #[test]
    fn replay_lookup_rechecks_coverage_after_an_earlier_successful_lookup() {
        let log = ReplayLog::new();
        let original_table = table();
        let from = VersionId::try_from_i64(10).unwrap();
        log.note_snapshot(None, &original_table, from);
        log.record(None, &original_table, change(11));
        assert!(log.changes_after(None, &original_table, from).is_some());

        // Another subscription can evict the scope between a cursor check
        // and capture. That must produce an explicit gap, never an empty replay.
        for index in 0..MAX_SCOPES {
            let other = TableId::new("app".into(), format!("other_{index}").into());
            log.note_snapshot(None, &other, from);
        }
        assert!(log.changes_after(None, &original_table, from).is_none());
    }

    #[test]
    fn captured_replay_remains_available_after_scope_eviction() {
        let log = ReplayLog::new();
        let original_table = table();
        let from = VersionId::try_from_i64(10).unwrap();
        log.note_snapshot(None, &original_table, from);
        log.record(None, &original_table, change(11));
        let captured = log.changes_after(None, &original_table, from).unwrap();

        for index in 0..MAX_SCOPES {
            let other = TableId::new("app".into(), format!("other_{index}").into());
            log.note_snapshot(None, &other, from);
        }
        assert!(log.changes_after(None, &original_table, from).is_none());
        assert_eq!(captured.len(), 1);
        assert_eq!(version_of(&captured[0]), Some(VersionId::try_from_i64(11).unwrap()));
    }

    #[test]
    fn partial_snapshot_cursor_does_not_authorize_a_latest_state_resume() {
        let log = ReplayLog::new();
        let table = table();
        let snapshot_end = VersionId::try_from_i64(1_000).unwrap();
        let partial_page = VersionId::try_from_i64(10).unwrap();
        log.note_snapshot(None, &table, snapshot_end);
        log.record(None, &table, change(1_001));

        // A client that committed only a snapshot page cannot safely claim
        // event coverage. Require explicit recovery, even with an intact log.
        assert!(log.changes_after(None, &table, partial_page).is_none());
        assert_eq!(log.changes_after(None, &table, snapshot_end).unwrap().len(), 1);
    }

    #[test]
    fn paged_replay_is_bounded_and_uses_a_fixed_fence() {
        let log = ReplayLog::new();
        let table = table();
        let from = VersionId::from(1);
        log.note_snapshot(None, &table, from);
        for version in 2..=2_050 {
            log.record(None, &table, change(version));
        }
        let mut page = log.page_after(None, &table, from, None, 50).unwrap();
        let through = page.through;
        assert_eq!(through, VersionId::from(2_050));
        assert_eq!(page.events.len(), 50);
        log.record(None, &table, change(2_051));

        let mut versions = Vec::new();
        loop {
            assert!(page.events.len() <= 50);
            versions.extend(page.events.iter().map(|event| version_of(event).unwrap()));
            if !page.has_more {
                break;
            }
            page = log.page_after(None, &table, page.next_after, Some(through), 50).unwrap();
        }
        assert_eq!(versions, (2_i64..=2_050).map(VersionId::from).collect::<Vec<_>>());
        assert_eq!(page.next_after, through);
        assert!(!page.has_more);
    }

    #[test]
    fn replay_pages_fail_when_retained_prefix_expires() {
        let log = ReplayLog::new();
        let table = table();
        let from = VersionId::from(1);
        log.note_snapshot(None, &table, from);
        for version in 2..=100 {
            log.record(None, &table, change(version));
        }
        let first = log.page_after(None, &table, from, None, 10).unwrap();
        for version in 101..=(MAX_EVENTS_PER_SCOPE as i64 + 101) {
            log.record(None, &table, change(version));
        }
        assert!(log
            .page_after(None, &table, first.next_after, Some(first.through), 10)
            .is_none());
    }

    #[test]
    fn insert_replay_crosses_cache_capacity_and_returns_to_memory_in_order() {
        let log = ReplayLog::new();
        let table = table();
        let start = VersionId::from(1);
        let end = VersionId::from(50_001);
        log.note_snapshot(None, &table, start);
        for version in 2..=50_001 {
            log.record(None, &table, change(version));
        }
        assert!(log.page_after(None, &table, start, None, 128).is_none());
        let window = log.insert_window(None, &table, start, None).unwrap();
        assert_eq!(window.through, end);
        log.record(None, &table, change(50_002));
        let mut cursor = start;
        let mut storage_pages = 0;
        let mut memory_pages = 0;
        loop {
            let page = if let Some(page) = log.page_after(None, &table, cursor, Some(end), 128) {
                memory_pages += 1;
                page
            } else {
                storage_pages += 1;
                let range = log.insert_window(None, &table, cursor, Some(end)).unwrap();
                assert_eq!(range.generation, window.generation);
                assert_eq!(range.through, end);
                // Model the scoped reader's exclusive version predicate and lookahead.
                let last = (cursor.as_i64() + range.limit as i64).min(range.read_until.as_i64());
                let rows = (cursor.as_i64() + 1..=last)
                    .map(|id| change(id).row_data.clone())
                    .collect();
                let more = last < range.read_until.as_i64();
                ReplayPage::from_inserts(&table, &range, cursor, rows, more).unwrap()
            };
            assert!(page.events.len() <= 128);
            for event in &page.events {
                cursor = VersionId::from(cursor.as_i64() + 1);
                assert_eq!(version_of(event), Some(cursor));
            }
            assert_eq!(page.next_after, cursor);
            if !page.has_more {
                break;
            }
        }
        assert_eq!(cursor, end);
        assert!(storage_pages > 0 && memory_pages > 0);
    }

    #[test]
    fn inserts_cannot_reconstruct_an_edit_or_delete_even_beyond_the_fence() {
        let table = table();
        for kind in [ChangeType::Update, ChangeType::Delete] {
            let log = ReplayLog::new();
            let from = VersionId::from(5);
            log.note_snapshot(None, &table, from);
            for id in 6..=16_400 {
                log.record(None, &table, change(id));
            }
            let end = log.insert_window(None, &table, from, None).unwrap().through;
            let mut event = change(16_401);
            Arc::get_mut(&mut event).unwrap().change_type = kind;
            log.record(None, &table, event);
            assert!(log.insert_window(None, &table, from, Some(end)).is_none());
            assert!(log.page_after(None, &table, end, None, 10).is_some());
            for id in 16_402..=33_000 {
                log.record(None, &table, change(id));
            }
            assert!(log.insert_window(None, &table, from, None).is_none());
            assert!(log.insert_window(None, &table, VersionId::from(16_401), None).is_some());
        }
    }

    #[test]
    fn storage_pages_obey_byte_budget_and_reject_invalid_versions() {
        let table = table();
        let from = VersionId::from(1);
        let end = VersionId::from(4);
        let window = InsertWindow {
            generation: 1,
            through: end,
            read_until: end,
            limit: 128,
            domain: None,
        };
        let page = |rows| ReplayPage::from_inserts(&table, &window, from, rows, false);
        let mut wide = change(2).row_data.clone();
        wide.values.insert(
            "body".into(),
            ScalarValue::Utf8(Some("x".repeat(MAX_REPLAY_PAGE_BYTES))),
        );
        let first = page(vec![wide, change(3).row_data.clone()]).unwrap();
        assert!(first.has_more);
        assert_eq!(first.next_after, VersionId::from(2));
        assert!(page(vec![change(2).row_data.clone(), change(2).row_data.clone()]).is_none());
        assert!(page(vec![change(1).row_data.clone()]).is_none());
        assert!(page(vec![change(5).row_data.clone()]).is_none());
        assert_eq!(page(vec![]).unwrap().next_after, end);
    }

    #[test]
    fn restrictive_snapshot_does_not_expand_history_coverage_backwards() {
        let log = ReplayLog::new();
        let table = table();
        let floor = VersionId::from(100);
        log.note_snapshot(None, &table, floor);
        log.note_snapshot(None, &table, VersionId::from(10));
        assert!(log.page_after(None, &table, VersionId::from(50), None, 10).is_none());
        log.record(None, &table, change(101));
        assert!(log.insert_window(None, &table, VersionId::from(50), None).is_none());
        assert!(log.page_after(None, &table, floor, None, 10).is_some());
    }

    #[test]
    fn recreated_scope_has_a_new_generation() {
        let log = ReplayLog::new();
        let table = table();
        let from = VersionId::from(1);
        log.note_snapshot(None, &table, from);
        log.record(None, &table, change(2));
        let page = log.page_after(None, &table, from, None, 1).unwrap();
        for index in 0..MAX_SCOPES {
            let other = TableId::new("app".into(), format!("other_{index}").into());
            log.note_snapshot(None, &other, from);
        }
        log.note_snapshot(None, &table, from);
        let recreated = log.page_after(None, &table, from, None, 1).unwrap();
        assert_ne!(page.generation, recreated.generation);
    }

    #[test]
    fn nonmonotonic_history_fails_closed() {
        let log = ReplayLog::new();
        let table = table();
        let from = VersionId::from(1);
        log.note_snapshot(None, &table, from);
        log.record(None, &table, change(3));
        log.record(None, &table, change(2));
        assert!(log.page_after(None, &table, from, None, 10).is_none());
    }

    #[test]
    fn missing_version_invalidates_resume() {
        let log = ReplayLog::new();
        log.note_snapshot(None, &table(), VersionId::try_from_i64(4).unwrap());
        let bare = Arc::new(ChangeNotification::insert(
            table(),
            Row::new(BTreeMap::from([("id".to_string(), ScalarValue::Int64(Some(1)))])),
        ));
        log.record(None, &table(), bare);
        assert!(!log.covers(None, &table(), VersionId::try_from_i64(4).unwrap()));
    }
}
