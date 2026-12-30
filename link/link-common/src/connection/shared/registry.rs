use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tokio::{
    sync::{mpsc, oneshot},
    time::Instant as TokioInstant,
};

pub(super) use super::pending_next_batch::PendingNextBatch;
use super::{JoinRebind, SubscriptionStart};

use crate::{
    connection::FAR_FUTURE,
    error::{KalamLinkError, Result},
    models::{
        ServerMessage, SubscriptionAckMode, SubscriptionInfo, SubscriptionOptions,
        SubscriptionRequest,
    },
    realtime::resume_timeout,
    seq_tracking,
    subscription::{final_resume_seq, SubscriptionDelivery},
    timeouts::KalamLinkTimeouts,
};

/// Sequence cursor plus the version domain required to resume a shared table.
#[derive(Clone, Debug, Default)]
pub(crate) struct CachedResume {
    pub seq: Option<crate::VersionId>,
    pub version_domain: Option<kalamdb_commons::ids::VersionDomain>,
    /// Cursor stored for this subscription id. A different id for the same SQL
    /// is a new snapshot unless the caller passes `from`.
    owner_sql: Option<Arc<str>>,
}

// Only a positive protocol capability, never a credential or admission
// decision. One bounded entry per client slot, with a non-sliding lifetime.
pub(super) type VerifiedBinding = (String, String, String);

#[derive(Default)]
struct ResumeMaps {
    replay_pages: Option<(VerifiedBinding, TokioInstant)>,
    by_id: HashMap<Arc<str>, CachedResume>,
    by_sql: HashMap<Arc<str>, CachedResume>,
}

/// Resume cursors that outlive one socket. Capped so subscription churn cannot grow without bound.
#[derive(Default)]
pub(crate) struct ResumeCache {
    maps: std::sync::Mutex<ResumeMaps>,
}

impl ResumeCache {
    fn lock(&self) -> std::sync::MutexGuard<'_, ResumeMaps> {
        self.maps.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn supports_replay_pages(&self, verified: Option<&VerifiedBinding>) -> bool {
        let mut maps = self.lock();
        if let Some((binding, expires)) = &maps.replay_pages {
            if Some(binding) == verified && TokioInstant::now() < *expires {
                return true;
            }
            maps.replay_pages = None;
        }
        false
    }

    pub(super) fn remember_replay_pages(&self, binding: Option<&VerifiedBinding>) {
        self.lock().replay_pages =
            binding.map(|key| (key.clone(), TokioInstant::now() + Duration::from_secs(300)));
    }

    pub(super) fn closed_cursors(&self) -> Vec<(String, crate::VersionId)> {
        self.lock()
            .by_id
            .iter()
            .filter_map(|(id, cursor)| cursor.seq.map(|seq| (id.to_string(), seq)))
            .collect()
    }

    pub(super) fn peek(&self, id: &str, sql: &str) -> Option<CachedResume> {
        let maps = self.lock();
        Self::lookup(&maps, id, sql)
    }

    /// Drop the id cursor so a closed subscription leaves the snapshot, and keep the SQL
    /// domain so a later subscription of the same query can still resume.
    pub(super) fn take_for_subscribe(&self, id: &str, sql: &str) -> Option<CachedResume> {
        let mut maps = self.lock();
        let cursor = Self::lookup(&maps, id, sql);
        maps.by_id.remove(id);
        cursor
    }

    pub(super) fn forget(&self, id: &str, sql: &str) {
        let mut maps = self.lock();
        maps.by_id.remove(id);
        maps.by_sql.remove(sql);
    }

    pub(super) fn remember_domain(&self, sql: &str, domain: kalamdb_commons::ids::VersionDomain) {
        let mut maps = self.lock();
        Self::upsert(&mut maps.by_sql, sql, None, Some(domain), None);
    }

    pub(super) fn remember_closed(
        &self,
        id: &str,
        sql: &str,
        seq: crate::VersionId,
        domain: Option<kalamdb_commons::ids::VersionDomain>,
    ) {
        let mut maps = self.lock();
        let query = Self::upsert(&mut maps.by_sql, sql, Some(seq), domain.clone(), None);
        Self::upsert(&mut maps.by_id, id, Some(seq), domain, Some(query));
    }

    fn lookup(maps: &ResumeMaps, id: &str, sql: &str) -> Option<CachedResume> {
        if let Some(mut cursor) =
            maps.by_id.get(id).filter(|c| c.owner_sql.as_deref() == Some(sql)).cloned()
        {
            if cursor.version_domain.is_none() {
                cursor.version_domain =
                    maps.by_sql.get(sql).and_then(|cached| cached.version_domain.clone());
            }
            return Some(cursor);
        }
        maps.by_sql.get(sql).cloned()
    }

    fn upsert(
        map: &mut HashMap<Arc<str>, CachedResume>,
        key: &str,
        seq: Option<crate::VersionId>,
        domain: Option<kalamdb_commons::ids::VersionDomain>,
        owner_sql: Option<Arc<str>>,
    ) -> Arc<str> {
        // Both indexes share one SQL allocation, even for many IDs.
        let key = if let Some((stored, _)) = map.get_key_value(key) {
            stored.clone()
        } else {
            if map.len() >= MAX_CACHED_SUBSCRIPTION_CURSORS {
                if let Some(evicted) = map.keys().next().cloned() {
                    map.remove(&evicted);
                }
            }
            Arc::<str>::from(key)
        };
        let existing = map.entry(key.clone()).or_default();
        if seq.is_some() {
            existing.seq = seq;
        }
        if domain.is_some() || owner_sql.is_some() {
            existing.version_domain = domain;
        }
        existing.owner_sql = owner_sql;
        key
    }
}

pub(super) type SubscriptionReady = Result<SubscriptionStart>;
type SubscriptionReadySender = oneshot::Sender<SubscriptionReady>;

/// Retain enough recently closed cursors for intentional ID reuse without allowing
/// unique subscription churn to grow the shared connection forever.
const MAX_CACHED_SUBSCRIPTION_CURSORS: usize = 1_024;

#[inline]
pub(super) fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

pub(super) fn snapshot_subscriptions(
    subs: &HashMap<String, SubEntry>,
    resume_cache: &ResumeCache,
) -> Vec<SubscriptionInfo> {
    let mut out: Vec<SubscriptionInfo> = subs
        .iter()
        .map(|(id, entry)| SubscriptionInfo {
            id: id.clone(),
            query: entry.sql.clone(),
            last_seq_id: effective_entry_seq(entry),
            last_event_time_ms: entry.last_event_time_ms,
            created_at_ms: entry.created_at_ms,
            closed: false,
        })
        .collect();

    for (id, seq) in resume_cache.closed_cursors() {
        if !subs.contains_key(&id) {
            out.push(SubscriptionInfo {
                id: id.clone(),
                query: String::new(),
                last_seq_id: Some(seq),
                last_event_time_ms: None,
                created_at_ms: 0,
                closed: true,
            });
        }
    }

    out
}

pub(super) fn effective_entry_seq(entry: &SubEntry) -> Option<crate::VersionId> {
    final_resume_seq(entry.last_seq_id, entry.consumed_seq_id)
}

/// Clear the wire resume token while keeping the local consumed cursor for
/// client-side dedupe of a restarted snapshot.
pub(super) fn clear_wire_resume_token(entry: &mut SubEntry, resume_cache: &ResumeCache, id: &str) {
    entry.options.from = None;
    entry.options.version_domain = None;
    resume_cache.forget(id, &entry.sql);
}

pub(super) fn cache_entry_seq(resume_cache: &ResumeCache, id: &str, entry: &SubEntry) {
    if let Some(seq) = effective_entry_seq(entry) {
        resume_cache.remember_closed(id, &entry.sql, seq, entry.options.version_domain.clone());
    }
}

pub(super) fn merge_resume_from(
    options: &mut SubscriptionOptions,
    inherited: Option<&CachedResume>,
) -> Option<crate::VersionId> {
    // Omitting `from` resumes only the same subscription id. A new id for the
    // same SQL is a fresh snapshot, so rows written while disconnected stay visible.
    let inherited_seq = inherited.and_then(|cursor| cursor.seq);
    let effective_from = match options.from {
        // A caller's durable checkpoint is authoritative. Another consumer of
        // the same SQL (or a previous in-memory session) can be further ahead
        // without having committed any work to this consumer's local store.
        Some(explicit) => Some(explicit),
        None if inherited.is_some_and(|cursor| cursor.owner_sql.is_some()) => inherited_seq,
        None => None,
    };
    options.from = effective_from;
    if effective_from.is_some() && options.version_domain.is_none() {
        if let Some(domain) = inherited.and_then(|cursor| cursor.version_domain.clone()) {
            options.version_domain = Some(domain);
        }
    }
    effective_from
}

pub(super) fn should_send_subscription_options(
    request_initial_data: bool,
    options: &SubscriptionOptions,
) -> bool {
    request_initial_data
        || options.batch_size.is_some()
        || options.last_rows.is_some()
        || options.from.is_some()
        || options.version_domain.is_some()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn register_subscription_entry(
    subs: &mut HashMap<String, SubEntry>,
    resume_cache: &ResumeCache,
    next_generation: &mut u64,
    timeouts: &KalamLinkTimeouts,
    id: String,
    sql: String,
    mut options: SubscriptionOptions,
    request_initial_data: bool,
    ack_mode: SubscriptionAckMode,
    event_tx: mpsc::Sender<SubscriptionDelivery>,
    result_tx: SubscriptionReadySender,
    client_join: bool,
) -> (u64, Option<crate::VersionId>) {
    let inherited = resume_cache.take_for_subscribe(&id, &sql);
    let effective_from = merge_resume_from(&mut options, inherited.as_ref());
    let generation = *next_generation;
    *next_generation += 1;

    subs.insert(
        id,
        SubEntry {
            sql,
            options,
            request_initial_data,
            event_tx,
            last_seq_id: effective_from,
            consumed_seq_id: effective_from,
            batch_seq_id: None,
            replaying: false,
            replay_page_last_seq: None,
            ack_mode,
            pending_next_batch: None,
            is_loading: true,
            generation,
            snapshot_epoch: 0,
            snapshot_reset_pending: false,
            created_at_ms: now_ms(),
            last_event_time_ms: None,
            client_join,
            pending_result_tx: Some(result_tx),
            ready_deadline: startup_deadline(timeouts),
            reconnect_resubscribe_pending: false,
        },
    );

    (generation, effective_from)
}

pub(super) fn remove_subscription_entry(
    subs: &mut HashMap<String, SubEntry>,
    resume_cache: &ResumeCache,
    id: &str,
    generation: Option<u64>,
) -> bool {
    if let Some(expected) = generation {
        if subs.get(id).is_none_or(|entry| entry.generation != expected) {
            return false;
        }
    }
    let Some(entry) = subs.remove(id) else {
        return false;
    };
    cache_entry_seq(resume_cache, id, &entry);
    if let Some(tx) = entry.pending_result_tx {
        let _ = tx.send(Err(KalamLinkError::Cancelled));
    }
    true
}

pub(super) fn advance_entry_progress(
    entry: &mut SubEntry,
    generation: u64,
    snapshot_epoch: u64,
    seq_id: crate::VersionId,
    advance_resume: bool,
) {
    if entry.generation != generation || entry.snapshot_epoch != snapshot_epoch {
        return;
    }

    seq_tracking::advance_seq(&mut entry.consumed_seq_id, seq_id);
    if advance_resume {
        seq_tracking::advance_seq(&mut entry.last_seq_id, seq_id);
    }
    entry.last_event_time_ms = Some(now_ms());
}

pub(super) fn take_acknowledged_next_batch(
    entry: &mut SubEntry,
    generation: u64,
    snapshot_epoch: u64,
    seq_id: crate::VersionId,
) -> Option<PendingNextBatch> {
    if entry.generation != generation || entry.snapshot_epoch != snapshot_epoch {
        return None;
    }
    if entry
        .pending_next_batch
        .as_ref()
        .is_some_and(|pending| pending.acknowledge_seq == seq_id)
    {
        entry.pending_next_batch.take()
    } else {
        None
    }
}

pub(super) fn startup_deadline(timeouts: &KalamLinkTimeouts) -> Option<TokioInstant> {
    if KalamLinkTimeouts::is_no_timeout(timeouts.initial_data_timeout) {
        None
    } else {
        Some(TokioInstant::now() + timeouts.initial_data_timeout)
    }
}

pub(super) fn resume_startup_deadline(timeouts: &KalamLinkTimeouts) -> Option<TokioInstant> {
    resume_timeout(timeouts).map(|timeout| TokioInstant::now() + timeout)
}

pub(super) fn reset_startup_deadline(
    entry: &mut SubEntry,
    timeouts: &KalamLinkTimeouts,
    is_resume: bool,
) {
    entry.ready_deadline = if is_resume {
        resume_startup_deadline(timeouts)
    } else {
        startup_deadline(timeouts)
    };
    entry.reconnect_resubscribe_pending = is_resume;
}

pub(super) fn refresh_startup_deadline(entry: &mut SubEntry, timeouts: &KalamLinkTimeouts) {
    if entry.ready_deadline.is_some() && !entry.reconnect_resubscribe_pending {
        entry.ready_deadline = startup_deadline(timeouts);
    }
}

pub(super) fn clear_startup_deadline(entry: &mut SubEntry) {
    entry.ready_deadline = None;
    entry.reconnect_resubscribe_pending = false;
}

pub(super) fn next_startup_deadline(subs: &HashMap<String, SubEntry>) -> TokioInstant {
    subs.values()
        .filter_map(|entry| entry.ready_deadline)
        .min()
        .unwrap_or_else(|| TokioInstant::now() + FAR_FUTURE)
}

pub(super) enum ConnCmd {
    StartSync {
        subscription: SubscriptionRequest,
        sync_token: Option<String>,
        events: mpsc::Sender<ServerMessage>,
        started: oneshot::Sender<Result<u64>>,
    },
    RebindJoin {
        generation: u64,
        change: Box<JoinRebind>,
    },
    NextSyncPage {
        id: String,
        generation: u64,
        cursor: crate::VersionId,
    },
    Subscribe {
        recovering: Option<u64>,
        client_join: bool,
        id: String,
        sql: String,
        options: SubscriptionOptions,
        request_initial_data: bool,
        ack_mode: SubscriptionAckMode,
        event_tx: mpsc::Sender<SubscriptionDelivery>,
        result_tx: SubscriptionReadySender,
    },
    Unsubscribe {
        acknowledged: Option<oneshot::Sender<()>>,
        id: String,
        generation: Option<u64>,
    },
    Progress {
        id: String,
        generation: u64,
        snapshot_epoch: u64,
        seq_id: crate::VersionId,
        advance_resume: bool,
    },
    ListSubscriptions {
        result_tx: oneshot::Sender<Vec<SubscriptionInfo>>,
    },
    Shutdown {
        completed: Option<oneshot::Sender<()>>,
    },
}

pub(super) struct SubEntry {
    pub(super) sql: String,
    pub(super) options: SubscriptionOptions,
    pub(super) request_initial_data: bool,
    pub(super) event_tx: mpsc::Sender<SubscriptionDelivery>,
    pub(super) last_seq_id: Option<crate::VersionId>,
    pub(super) consumed_seq_id: Option<crate::VersionId>,
    pub(super) batch_seq_id: Option<crate::VersionId>,
    pub(super) replaying: bool,
    pub(super) replay_page_last_seq: Option<crate::VersionId>,
    pub(super) ack_mode: SubscriptionAckMode,
    pub(super) pending_next_batch: Option<PendingNextBatch>,
    pub(super) is_loading: bool,
    pub(super) generation: u64,
    pub(super) snapshot_epoch: u64,
    pub(super) snapshot_reset_pending: bool,
    pub(super) created_at_ms: u64,
    pub(super) last_event_time_ms: Option<u64>,
    pub(super) client_join: bool,
    pub(super) pending_result_tx: Option<SubscriptionReadySender>,
    pub(super) ready_deadline: Option<TokioInstant>,
    pub(super) reconnect_resubscribe_pending: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_hint_needs_the_same_verified_binding_and_does_not_slide() {
        let cache = ResumeCache::default();
        let binding = ("a".into(), "user".into(), "one".into());
        assert!(!cache.supports_replay_pages(Some(&binding)));
        for other in [
            None,
            Some(("b".into(), "user".into(), "one".into())),
            Some(("a".into(), "guest".into(), "one".into())),
            Some(("a".into(), "user".into(), "two".into())),
        ] {
            cache.remember_replay_pages(Some(&binding));
            assert!(cache.supports_replay_pages(Some(&binding)));
            assert!(!cache.supports_replay_pages(other.as_ref()));
            assert!(!cache.supports_replay_pages(Some(&binding)));
        }
        cache.lock().replay_pages = Some((binding.clone(), TokioInstant::now()));
        assert!(!cache.supports_replay_pages(Some(&binding)));
    }
}
