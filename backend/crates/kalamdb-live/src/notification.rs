//! Notification service for live queries
//!
//! Handles dispatching change notifications to subscribed live query clients,
//! including filtering based on WHERE clauses stored in SubscriptionState.
//!
//! Topic pub/sub publishing is now handled synchronously in table providers
//! via the TopicPublisher trait — see kalamdb-publisher crate.
//!
//! Used by:
//! - WebSocket live query subscribers

use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    sync::Arc,
};

use kalamdb_commons::{
    constants::SystemColumnNames,
    conversions::arrow_json_conversion::scalar_value_to_json,
    ids::VersionId,
    models::{rows::Row, TableId, UserId},
    websocket::{RowData, SharedChangePayload, WireNotification},
    TableType,
};
use kalamdb_system::NotificationService as NotificationServiceTrait;
use tokio::sync::mpsc;

#[cfg(test)]
use super::models::LiveRoute;
use super::{
    manager::ConnectionsManager,
    models::{
        epoch_millis, Accept, ChangeNotification, ChangeType, ConnectionEvent, SubscriptionHandle,
    },
};
use crate::{
    error::LiveError,
    fanout::{CommitSideEffectPlan, FanoutOwnerScope},
    replay_log::version_of,
};

/// Number of sharded notification workers.
/// Deterministic routing by owner scope preserves ordering for a shared table
/// or for one user's slice of a user-scoped table, while parallelizing
/// fanout across different tables and different users.
///
/// Scales with available CPUs (up to a hard cap) so multi-core deployments
/// can fan out across more tables in parallel. Falls back to 4 on the
/// (rare) platforms where `available_parallelism` is unavailable.
fn num_notify_workers() -> usize {
    // Cap at 16 to bound DashMap contention and worker overhead.
    // Minimum of 4 preserves previous baseline behavior on small machines.
    let cpus = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(4);
    cpus.clamp(4, 16)
}

/// Per-worker queue capacity. Total capacity = workers × this value.
const NOTIFY_QUEUE_PER_WORKER: usize = 4_096;

/// Subscriber count above which we break fan-out into spawned chunks.
/// For single-table fan-out at high subscriber counts (e.g. 100K on one
/// table all hashing to one worker), spawning per-chunk lets the tokio
/// runtime parallelise delivery across its thread pool.
const SHARED_NOTIFY_CHUNK_SIZE: usize = 2_048;

struct NotificationTask {
    user_id: Option<UserId>,
    table_id: TableId,
    notification: Arc<ChangeNotification>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum PayloadCacheKey {
    AllColumns,
    Projection(Arc<Vec<String>>),
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum VisibleChange {
    Insert,
    Update,
    Delete,
    /// RLS visibility lost on UPDATE: wire DELETE with identity-only old_values.
    Revoke,
}

impl PayloadCacheKey {
    #[inline]
    fn from_projections(projections: &Option<Arc<Vec<String>>>) -> Self {
        match projections {
            Some(columns) => Self::Projection(Arc::clone(columns)),
            None => Self::AllColumns,
        }
    }
}

#[inline]
fn projection_includes_column(projections: &Option<Arc<Vec<String>>>, column: &str) -> bool {
    match projections {
        None => true,
        Some(proj) => {
            column == SystemColumnNames::VERSION
                || proj.iter().any(|candidate| candidate.eq_ignore_ascii_case(column))
        },
    }
}

/// Convert a Row to a projected RowData map (`HashMap<String, KalamCellValue>`).
/// Includes `_seq` always. When `projections` is `None`, includes all columns.
fn project_row(row: &Row, projections: &Option<Arc<Vec<String>>>) -> Result<RowData, LiveError> {
    let mut map = HashMap::new();
    for (col, sv) in &row.values {
        if projection_includes_column(projections, col) {
            let cell = scalar_value_to_json(sv)
                .map_err(|e| LiveError::SerializationError(e.to_string()))?;
            map.insert(col.clone(), cell);
        }
    }
    Ok(map)
}

fn project_delete_identity(row: &Row, pk_columns: &[String]) -> Result<RowData, LiveError> {
    let mut map = HashMap::new();
    for (column, value) in &row.values {
        if !column.starts_with('_') && !pk_columns.iter().any(|pk| pk.eq_ignore_ascii_case(column))
        {
            continue;
        }
        map.insert(
            column.clone(),
            scalar_value_to_json(value)
                .map_err(|error| LiveError::SerializationError(error.to_string()))?,
        );
    }
    Ok(map)
}

/// Compute UPDATE delta rows from old/new Row data.
/// `new_map` contains all projected columns + PK + `_version`, including nulls.
/// `old_map` contains only changed columns + PK + `_version`.
fn project_update_delta(
    old_row: &Row,
    new_row: &Row,
    pk_columns: &[String],
    projections: &Option<Arc<Vec<String>>>,
) -> Result<(RowData, RowData), LiveError> {
    let mut new_map = HashMap::new();
    let mut old_map = HashMap::new();

    // Always include _seq and PK columns
    for key in
        std::iter::once(SystemColumnNames::VERSION).chain(pk_columns.iter().map(String::as_str))
    {
        if let Some(sv) = new_row.values.get(key) {
            new_map.insert(
                key.to_string(),
                scalar_value_to_json(sv)
                    .map_err(|e| LiveError::SerializationError(e.to_string()))?,
            );
        }
        if let Some(sv) = old_row.values.get(key) {
            old_map.insert(
                key.to_string(),
                scalar_value_to_json(sv)
                    .map_err(|e| LiveError::SerializationError(e.to_string()))?,
            );
        }
    }

    for (col, new_sv) in &new_row.values {
        if !projection_includes_column(projections, col)
            || col.starts_with('_')
            || pk_columns.iter().any(|pk| pk == col)
        {
            continue;
        }
        let old_sv = old_row.values.get(col);
        // An explicit NULL is a value change, not an omitted delta field.
        new_map.insert(
            col.clone(),
            scalar_value_to_json(new_sv)
                .map_err(|error| LiveError::SerializationError(error.to_string()))?,
        );
        let changed = old_sv != Some(new_sv);
        if changed {
            if let Some(ov) = old_sv {
                old_map.insert(
                    col.clone(),
                    scalar_value_to_json(ov)
                        .map_err(|e| LiveError::SerializationError(e.to_string()))?,
                );
            }
        }
    }

    Ok((new_map, old_map))
}

/// Build the `SharedChangePayload` for a notification.
/// Converts Row data to `RowData` (`HashMap<String, KalamCellValue>`) once per
/// projection group; the result is shared via `Arc` across all subscribers.
/// JSON and domain row bytes are then cached lazily inside `SharedChangePayload`,
/// so notification fanout only needs to group by projection requirements here.
fn build_shared_payload(
    change: VisibleChange,
    new_row: &Row,
    old_row: Option<&Row>,
    pk_columns: &[String],
    projections: &Option<Arc<Vec<String>>>,
) -> Result<SharedChangePayload, LiveError> {
    match change {
        VisibleChange::Insert => Ok(SharedChangePayload::new(
            kalamdb_commons::websocket::ChangeType::Insert,
            Some(vec![project_row(new_row, projections)?]),
            None,
        )),
        VisibleChange::Update => {
            let (new_rd, old_rd) =
                project_update_delta(old_row.unwrap_or(new_row), new_row, pk_columns, projections)?;
            Ok(SharedChangePayload::new(
                kalamdb_commons::websocket::ChangeType::Update,
                Some(vec![new_rd]),
                Some(vec![old_rd]),
            ))
        },
        VisibleChange::Delete => {
            let mut deleted = project_row(new_row, projections)?;
            // A stream event delete carries the removed row. Its identity must reach
            // the subscriber even when the projection leaves it out.
            if old_row.is_some() {
                if let Some(identity) = new_row.values.get(SystemColumnNames::ROW_ID) {
                    deleted.insert(
                        SystemColumnNames::ROW_ID.to_string(),
                        scalar_value_to_json(identity)
                            .map_err(|error| LiveError::SerializationError(error.to_string()))?,
                    );
                }
            }
            Ok(SharedChangePayload::new(
                kalamdb_commons::websocket::ChangeType::Delete,
                None,
                Some(vec![deleted]),
            ))
        },
        VisibleChange::Revoke => {
            // Remove the identity the subscriber previously saw, but stamp the
            // triggering update version. An old version would be filtered as
            // already consumed by resumed and durable subscription clients.
            let mut identity = project_delete_identity(old_row.unwrap_or(new_row), pk_columns)?;
            let version = new_row.values.get(SystemColumnNames::VERSION).ok_or_else(|| {
                LiveError::SerializationError("Visibility change is missing its version".into())
            })?;
            identity.insert(
                SystemColumnNames::VERSION.to_string(),
                scalar_value_to_json(version)
                    .map_err(|error| LiveError::SerializationError(error.to_string()))?,
            );
            Ok(SharedChangePayload::new(
                kalamdb_commons::websocket::ChangeType::Delete,
                None,
                Some(vec![identity]),
            ))
        },
    }
}

fn row_is_visible(handle: &SubscriptionHandle, row: &Row) -> bool {
    if let Some(authorization) = &handle.authorization {
        if !authorization.authorizes(row) {
            if !authorization.is_current() {
                signal_lapse(handle);
            }
            return false;
        }
    }
    if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::LIVE_SKIP_FILTER) {
        return true;
    }
    match &handle.filter_expr {
        Some(filter) => filter.matches(row).unwrap_or_else(|error| {
            log::error!("Filter error for subscription_id={}: {}", handle.subscription_id, error);
            false
        }),
        None => true,
    }
}

fn visible_change<'a>(
    handle: &SubscriptionHandle,
    change_type: &ChangeType,
    new_row: &'a Row,
    old_row: Option<&'a Row>,
) -> Option<(VisibleChange, &'a Row, Option<&'a Row>)> {
    match change_type {
        ChangeType::Insert => {
            row_is_visible(handle, new_row).then_some((VisibleChange::Insert, new_row, None))
        },
        ChangeType::Delete => row_is_visible(handle, old_row.unwrap_or(new_row)).then_some((
            VisibleChange::Delete,
            new_row,
            old_row,
        )),
        ChangeType::Update => {
            let old_row = old_row.unwrap_or(new_row);
            match (row_is_visible(handle, old_row), row_is_visible(handle, new_row)) {
                (false, false) => None,
                (false, true) => Some((VisibleChange::Insert, new_row, None)),
                (true, true) => Some((wire_change(handle, change_type), new_row, Some(old_row))),
                (true, false) => Some((VisibleChange::Revoke, new_row, Some(old_row))),
            }
        },
    }
}

/// A sync can miss the previous row if a write replaces it while its page is
/// in flight. Deliver a complete upsert for that update, even on the fast path.
fn wire_change(handle: &SubscriptionHandle, change_type: &ChangeType) -> VisibleChange {
    match change_type {
        ChangeType::Insert => VisibleChange::Insert,
        ChangeType::Update if handle.runtime_metadata.storage_sync => VisibleChange::Insert,
        ChangeType::Update => VisibleChange::Update,
        ChangeType::Delete => VisibleChange::Delete,
    }
}

/// Try to deliver a notification to a subscriber, handling flow control.
/// Returns `true` if the notification was sent to the channel.
#[inline]
fn signal_lapse(handle: &SubscriptionHandle) {
    if !handle.runtime_metadata.claim_gap() {
        return;
    }
    let _ = handle.event_tx.try_send(ConnectionEvent::SubscriptionLapsed {
        subscription_id: Arc::clone(&handle.subscription_id),
    });
    log::warn!(
        "Subscription {} missed a live change; client resumes from its last cursor",
        handle.subscription_id
    );
}

fn try_deliver(
    handle: &SubscriptionHandle,
    notification: Arc<WireNotification>,
    seq_value: Option<VersionId>,
    delivery_timestamp_ms: u64,
) -> bool {
    if handle.runtime_metadata.is_gapped() {
        return false;
    }

    if let Some(flow_control) = handle.flow_control.as_ref() {
        return match flow_control.accept(notification, seq_value, &handle.notification_tx) {
            Accept::Stored | Accept::Covered => false,
            Accept::Sent => {
                handle.runtime_metadata.record_delivery_at(delivery_timestamp_ms);
                true
            },
            Accept::Closed => false,
            Accept::Failed => {
                signal_lapse(handle);
                false
            },
        };
    }

    match handle.notification_tx.try_send(notification) {
        Ok(()) => {
            handle.runtime_metadata.record_delivery_at(delivery_timestamp_ms);
            true
        },
        Err(mpsc::error::TrySendError::Closed(_)) => {
            log::debug!(
                "Notification channel closed for subscription_id={}, connection likely \
                 disconnected",
                handle.subscription_id
            );
            false
        },
        Err(mpsc::error::TrySendError::Full(_)) => {
            signal_lapse(handle);
            false
        },
    }
}

/// Service for notifying subscribers of changes
///
/// Uses Arc<ConnectionsManager> directly since ConnectionsManager internally
/// uses DashMap for lock-free concurrent access - no RwLock wrapper needed.
///
/// Also handles topic pub/sub routing via TopicPublisherService.
///
/// Notifications are delivered from the local table-apply path only.
/// In cluster mode, each node dispatches to its own locally-connected
/// subscribers when the committed Raft entry is applied on that node.
pub struct NotificationService {
    /// Manager uses DashMap internally for lock-free access
    registry: Arc<ConnectionsManager>,
    /// Sharded notification channels — deterministic routing by table_id hash
    /// preserves per-table ordering while achieving parallelism across tables.
    worker_txs: Vec<mpsc::Sender<NotificationTask>>,
}

impl NotificationService {
    /// Check if there are any subscribers for a given user and table
    pub fn has_subscribers(&self, user_id: &UserId, table_id: &TableId) -> bool {
        self.registry.has_subscriptions(user_id, table_id)
            || self.registry.replay().tracking(Some(user_id), table_id)
    }

    pub fn new(registry: Arc<ConnectionsManager>) -> Arc<Self> {
        let worker_count = num_notify_workers();
        let mut worker_txs = Vec::with_capacity(worker_count);
        let mut worker_rxs = Vec::with_capacity(worker_count);

        for _ in 0..worker_count {
            let (tx, rx) = mpsc::channel(NOTIFY_QUEUE_PER_WORKER);
            worker_txs.push(tx);
            worker_rxs.push(rx);
        }

        let service = Arc::new(Self {
            registry,
            worker_txs,
        });

        // Spawn sharded notification workers
        for (idx, rx) in worker_rxs.into_iter().enumerate() {
            let notify_service = Arc::clone(&service);
            tokio::spawn(Self::run_worker(notify_service, rx, idx));
        }

        service
    }

    /// Route a notification to a deterministic worker index.
    ///
    /// Shared-table notifications stay keyed by table to preserve global order.
    /// User-scoped notifications include the owner user_id so one hot user table
    /// does not serialize all subscribers for every user through a single worker.
    #[inline]
    fn worker_index(&self, user_id: Option<&UserId>, table_id: &TableId) -> usize {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        table_id.namespace_id().as_str().hash(&mut hasher);
        table_id.table_name().as_str().hash(&mut hasher);
        if let Some(user_id) = user_id {
            user_id.as_str().hash(&mut hasher);
        }
        hasher.finish() as usize % self.worker_txs.len()
    }

    /// Single notification worker loop.
    async fn run_worker(
        service: Arc<Self>,
        mut rx: mpsc::Receiver<NotificationTask>,
        worker_idx: usize,
    ) {
        while let Some(task) = rx.recv().await {
            service.process_notification(task, worker_idx).await;
        }
        log::debug!("Notification worker {} shutting down", worker_idx);
    }

    /// Process a single notification task by dispatching it to local subscribers.
    ///
    /// In cluster mode, this method is called only after the local Raft state
    /// machine has applied the committed mutation on this node.
    async fn process_notification(&self, task: NotificationTask, worker_idx: usize) {
        // Route to subscriptions
        let handles = if let Some(ref user_id) = task.user_id {
            self.registry.get_subscriptions_for_table(user_id, &task.table_id)
        } else {
            self.registry.get_shared_subscription_candidates(
                &task.table_id,
                &task.notification.row_data,
                task.notification.old_data.as_ref(),
            )
        };

        if handles.is_empty() {
            return;
        }

        match Self::dispatch_to_subscribers(&task.table_id, task.notification, handles).await {
            Ok(_) => {},
            Err(e) => {
                log::warn!(
                    "[worker-{}] Failed to notify subscribers for table {}: {}",
                    worker_idx,
                    task.table_id,
                    e
                );
            },
        }
    }

    /// Notify subscribers about a table change (fire-and-forget async)
    ///
    /// In cluster mode, this is called from the local apply path on every node,
    /// so each replica notifies only its own local subscribers.
    pub fn notify_async(
        &self,
        user_id: Option<UserId>,
        table_id: TableId,
        notification: ChangeNotification,
    ) {
        if kalamdb_commons::failpoint::hit(kalamdb_commons::failpoint::LIVE_DROP_EVENT) {
            return;
        }
        let notification = Arc::new(notification);
        self.registry
            .replay()
            .record(user_id.as_ref(), &table_id, Arc::clone(&notification));
        // A disconnected device may still need replay invalidation. Once recorded,
        // there is no reason to queue a fanout task for an empty routing index.
        let has_receivers = match &user_id {
            Some(user) => self.registry.has_subscriptions(user, &table_id),
            None => self.registry.has_shared_subscriptions(&table_id),
        };
        if !has_receivers {
            return;
        }
        let worker_idx = self.worker_index(user_id.as_ref(), &table_id);
        let task = NotificationTask {
            user_id,
            table_id,
            notification,
        };
        if let Err(mpsc::error::TrySendError::Full(task)) =
            self.worker_txs[worker_idx].try_send(task)
        {
            let owner_scope = match &task.user_id {
                Some(user_id) => format!("user:{}", user_id.as_str()),
                None => "shared".to_string(),
            };
            log::warn!(
                "Notification worker {} queue full for table={} owner_scope={}; lapsing \
                 subscribers",
                worker_idx,
                task.table_id,
                owner_scope
            );
            self.lapse_scope(task.user_id.as_ref(), &task.table_id);
        }
    }

    fn lapse_scope(&self, user_id: Option<&UserId>, table_id: &TableId) {
        let handles = if let Some(user_id) = user_id {
            self.registry.get_subscriptions_for_table(user_id, table_id)
        } else {
            self.registry.shared_handles_for_table(table_id)
        };
        for handle in handles {
            signal_lapse(&handle);
        }
    }

    /// Release a grouped explicit-transaction fanout plan after durable commit.
    pub fn dispatch_commit_plan(&self, plan: &CommitSideEffectPlan) -> usize {
        let mut dispatched = 0;

        for dispatch in &plan.notifications {
            let user_id = match &dispatch.owner_scope {
                FanoutOwnerScope::Shared => None,
                FanoutOwnerScope::User(user_id) => Some(user_id.clone()),
            };

            let table_type = match &dispatch.owner_scope {
                FanoutOwnerScope::Shared => TableType::Shared,
                FanoutOwnerScope::User(_) => TableType::User,
            };
            for notification in &dispatch.notifications {
                kalamdb_system::publish_live_table_change(
                    Some(self),
                    table_type,
                    user_id.as_ref(),
                    &dispatch.table_id,
                    notification.clone(),
                );
                dispatched += 1;
            }
        }

        dispatched
    }

    /// Unified dispatch: filters, builds notifications, and delivers to subscribers.
    ///
    /// Groups subscribers by projection requirements so equivalent projections
    /// share a single `Arc<SharedChangePayload>` even when they come from different
    /// subscription objects. Serialization reuse stays inside `SharedChangePayload`,
    /// which lazily caches JSON and domain row bytes for the shared row payload.
    /// For large subscriber counts (>SHARED_NOTIFY_CHUNK_SIZE), uses parallel chunked
    /// fan-out via `tokio::spawn`.
    async fn dispatch_to_subscribers(
        table_id: &TableId,
        change: Arc<ChangeNotification>,
        mut all_handles: Vec<SubscriptionHandle>,
    ) -> Result<usize, LiveError> {
        let handle_count = all_handles.len();
        if handle_count == 0 {
            return Ok(0);
        }

        let seq_value = version_of(change.as_ref());
        let delivery_timestamp_ms = epoch_millis();

        if handle_count == 1 {
            let Some(handle) = all_handles.pop() else {
                return Ok(0);
            };
            return dispatch_change(handle, change.as_ref(), seq_value, delivery_timestamp_ms);
        }

        if handle_count <= SHARED_NOTIFY_CHUNK_SIZE {
            return dispatch_change_chunk(
                all_handles,
                change.as_ref(),
                seq_value,
                delivery_timestamp_ms,
            );
        }

        // One worker owns a table. Chunks run in parallel so a large fan-out
        // uses more than that worker's thread. Each chunk shares the same row.
        let mut tasks = Vec::new();
        let mut chunk_handles = Vec::with_capacity(SHARED_NOTIFY_CHUNK_SIZE);
        for handle in all_handles {
            chunk_handles.push(handle);
            if chunk_handles.len() < SHARED_NOTIFY_CHUNK_SIZE {
                continue;
            }
            let ready_handles =
                std::mem::replace(&mut chunk_handles, Vec::with_capacity(SHARED_NOTIFY_CHUNK_SIZE));
            tasks.push(spawn_dispatch_chunk(
                ready_handles,
                Arc::clone(&change),
                table_id.clone(),
                seq_value,
                delivery_timestamp_ms,
            ));
        }
        if !chunk_handles.is_empty() {
            tasks.push(spawn_dispatch_chunk(
                chunk_handles,
                change,
                table_id.clone(),
                seq_value,
                delivery_timestamp_ms,
            ));
        }

        let mut total = 0usize;
        for task in tasks {
            if let Ok(count) = task.await {
                total += count;
            }
        }
        Ok(total)
    }
}

fn spawn_dispatch_chunk(
    handles: Vec<SubscriptionHandle>,
    change: Arc<ChangeNotification>,
    table_id: TableId,
    seq_value: Option<VersionId>,
    delivery_timestamp_ms: u64,
) -> tokio::task::JoinHandle<usize> {
    tokio::spawn(async move {
        match dispatch_change_chunk(handles, change.as_ref(), seq_value, delivery_timestamp_ms) {
            Ok(count) => count,
            Err(e) => {
                log::error!("Notification dispatch error for table {}: {}", table_id, e);
                0
            },
        }
    })
}

fn dispatch_change(
    handle: SubscriptionHandle,
    change: &ChangeNotification,
    seq_value: Option<VersionId>,
    delivery_timestamp_ms: u64,
) -> Result<usize, LiveError> {
    dispatch_one(
        handle,
        &change.row_data,
        change.old_data.as_ref(),
        &change.change_type,
        &change.pk_columns,
        seq_value,
        delivery_timestamp_ms,
    )
}

fn dispatch_change_chunk(
    handles: Vec<SubscriptionHandle>,
    change: &ChangeNotification,
    seq_value: Option<VersionId>,
    delivery_timestamp_ms: u64,
) -> Result<usize, LiveError> {
    dispatch_chunk(
        handles,
        &change.row_data,
        change.old_data.as_ref(),
        &change.change_type,
        &change.pk_columns,
        seq_value,
        delivery_timestamp_ms,
    )
}

/// Dispatch notifications to a slice of subscribers.
///
/// Groups subscribers by projection requirements so that subscribers with
/// identical projections share a single `Arc<SharedChangePayload>`, avoiding
/// redundant Row→RowData conversion. The shared payload then reuses cached JSON
/// and domain row bytes across subscribers that serialize the same change.
fn dispatch_chunk(
    handles: Vec<SubscriptionHandle>,
    new_row: &Row,
    old_row: Option<&Row>,
    change_type: &ChangeType,
    pk_columns: &[String],
    seq_value: Option<VersionId>,
    delivery_timestamp_ms: u64,
) -> Result<usize, LiveError> {
    let Some(first) = handles.first() else {
        return Ok(0);
    };
    let common = wire_change(first, change_type);
    if handles.iter().all(|handle| {
        wire_change(handle, change_type) == common
            && handle.authorization.is_none()
            && handle.filter_expr.is_none()
            && handle.projections.is_none()
    }) {
        let payload = Arc::new(build_shared_payload(common, new_row, old_row, pk_columns, &None)?);
        let mut count = 0usize;

        for handle in handles {
            let notification = Arc::new(WireNotification {
                subscription_id: Arc::clone(&handle.subscription_id),
                payload: Arc::clone(&payload),
            });

            if try_deliver(&handle, notification, seq_value, delivery_timestamp_ms) {
                count += 1;
            }
        }

        return Ok(count);
    }

    // Cache: projection requirements → shared payload (built once per projection group).
    let mut cache: HashMap<(PayloadCacheKey, VisibleChange), Arc<SharedChangePayload>> =
        HashMap::new();
    let mut count = 0usize;

    for handle in handles {
        let Some((visible_change, payload_row, payload_old_row)) =
            visible_change(&handle, change_type, new_row, old_row)
        else {
            continue;
        };

        let proj_key = PayloadCacheKey::from_projections(&handle.projections);
        let cache_key = (proj_key, visible_change);

        let payload = if let Some(cached) = cache.get(&cache_key) {
            Arc::clone(cached)
        } else {
            let p = Arc::new(build_shared_payload(
                visible_change,
                payload_row,
                payload_old_row,
                pk_columns,
                &handle.projections,
            )?);
            cache.insert(cache_key, Arc::clone(&p));
            p
        };

        // Per-subscriber: only allocate the subscription_id string + Arc clone of payload
        let notification = Arc::new(WireNotification {
            subscription_id: Arc::clone(&handle.subscription_id),
            payload,
        });

        if try_deliver(&handle, notification, seq_value, delivery_timestamp_ms) {
            count += 1;
        }
    }

    Ok(count)
}

fn project_notification(
    handle: &SubscriptionHandle,
    new_row: &Row,
    old_row: Option<&Row>,
    change_type: &ChangeType,
    pk_columns: &[String],
) -> Result<Option<Arc<WireNotification>>, LiveError> {
    let Some((visible_change, payload_row, payload_old_row)) =
        visible_change(handle, change_type, new_row, old_row)
    else {
        return Ok(None);
    };

    let payload = Arc::new(build_shared_payload(
        visible_change,
        payload_row,
        payload_old_row,
        pk_columns,
        &handle.projections,
    )?);
    Ok(Some(Arc::new(WireNotification {
        subscription_id: Arc::clone(&handle.subscription_id),
        payload,
    })))
}

fn dispatch_one(
    handle: SubscriptionHandle,
    new_row: &Row,
    old_row: Option<&Row>,
    change_type: &ChangeType,
    pk_columns: &[String],
    seq_value: Option<VersionId>,
    delivery_timestamp_ms: u64,
) -> Result<usize, LiveError> {
    let Some(notification) =
        project_notification(&handle, new_row, old_row, change_type, pk_columns)?
    else {
        return Ok(0);
    };

    Ok(usize::from(try_deliver(
        &handle,
        notification,
        seq_value,
        delivery_timestamp_ms,
    )))
}

/// Project a bounded replay page with the same authorization, filter and
/// delta implementation used by live delivery.
pub(crate) fn project_resume_page(
    handle: &SubscriptionHandle,
    events: &[Arc<ChangeNotification>],
) -> Result<Vec<Arc<WireNotification>>, LiveError> {
    if handle.runtime_metadata.is_gapped() {
        return Err(LiveError::InvalidOperation("live delivery gap during replay page".into()));
    }
    let mut notifications = Vec::with_capacity(events.len());
    for event in events {
        if handle.runtime_metadata.is_gapped() || version_of(event).is_none() {
            return Err(LiveError::InvalidOperation("live delivery gap during replay page".into()));
        }
        if let Some(notification) = project_notification(
            handle,
            &event.row_data,
            event.old_data.as_ref(),
            &event.change_type,
            &event.pk_columns,
        )? {
            notifications.push(notification);
        }
    }
    if handle.runtime_metadata.is_gapped() {
        return Err(LiveError::InvalidOperation("live delivery gap during replay page".into()));
    }
    Ok(notifications)
}

/// Replay retained changes into a subscription that is still loading its snapshot.
pub(crate) fn deliver_resume_events(
    handle: SubscriptionHandle,
    events: &[Arc<ChangeNotification>],
) -> Result<(), LiveError> {
    let delivery_timestamp_ms = epoch_millis();
    for event in events {
        if handle.runtime_metadata.is_gapped() {
            break;
        }
        let version = version_of(event).ok_or_else(|| {
            signal_lapse(&handle);
            LiveError::InvalidOperation("Replay change is missing its version".into())
        })?;
        if let Err(error) = dispatch_one(
            handle.clone(),
            &event.row_data,
            event.old_data.as_ref(),
            &event.change_type,
            &event.pk_columns,
            Some(version),
            delivery_timestamp_ms,
        ) {
            signal_lapse(&handle);
            return Err(error);
        }
    }
    if handle.runtime_metadata.is_gapped() {
        return Err(LiveError::InvalidOperation(
            "live delivery gap; replay could not fit the subscription buffer".into(),
        ));
    }
    Ok(())
}

impl NotificationServiceTrait for NotificationService {
    type Notification = ChangeNotification;

    fn has_subscribers(&self, user_id: Option<&UserId>, table_id: &TableId) -> bool {
        if let Some(uid) = user_id {
            if self.registry.has_subscriptions(uid, table_id) {
                return true;
            }
        }
        if self.registry.has_shared_subscriptions(table_id) {
            return true;
        }
        self.registry.replay().tracking(user_id, table_id)
    }

    fn notify_table_change(
        &self,
        user_id: Option<UserId>,
        table_id: TableId,
        notification: ChangeNotification,
    ) {
        self.notify_async(user_id, table_id, notification);
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, time::Duration};

    use datafusion_common::ScalarValue;
    use kalamdb_commons::{
        models::{rows::Row, ConnectionId, LiveQueryId, SchemaId, TableName},
        NodeId,
    };
    use kalamdb_row_filter::parse_where_clause;

    use super::*;
    use crate::models::{
        SubscriptionFlowControl, SubscriptionHandle, SubscriptionRuntimeMetadata,
        MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION, MAX_SUBSCRIPTIONS_PER_CONNECTION,
        NOTIFICATION_CHANNEL_CAPACITY,
    };

    #[derive(Debug)]
    struct BodyAuthorization(&'static str);

    impl crate::traits::LiveAuthorization for BodyAuthorization {
        fn authorizes(&self, row: &Row) -> bool {
            matches!(
                row.values.get("body"),
                Some(ScalarValue::Utf8(Some(value))) if value == self.0
            )
        }
    }

    fn make_table_id(ns: &str, table: &str) -> TableId {
        TableId::new(SchemaId::from(ns), TableName::from(table))
    }

    fn make_row(id: i64, body: &str, seq: i64) -> Row {
        let mut values = BTreeMap::new();
        values.insert("id".to_string(), ScalarValue::Int64(Some(id)));
        values.insert("body".to_string(), ScalarValue::Utf8(Some(body.to_string())));
        values.insert(SystemColumnNames::VERSION.to_string(), ScalarValue::Int64(Some(seq)));
        Row::new(values)
    }

    fn make_shared_handle(
        subscription_id: &str,
        tx: crate::models::NotificationSender,
        flow_control: Arc<SubscriptionFlowControl>,
        filter_expr: Option<&str>,
        projections: Option<Vec<&str>>,
    ) -> SubscriptionHandle {
        SubscriptionHandle {
            subscription_id: Arc::from(subscription_id),
            filter_expr: filter_expr
                .map(|sql| parse_where_clause(sql).expect("filter should parse"))
                .map(Arc::new),
            authorization: None,
            projections: projections.map(|cols| {
                Arc::new(cols.into_iter().map(std::string::ToString::to_string).collect())
            }),
            notification_tx: tx,
            event_tx: tokio::sync::mpsc::channel(1).0,
            flow_control: Some(flow_control),
            runtime_metadata: Arc::new(SubscriptionRuntimeMetadata::new(
                "SELECT * FROM shared.events",
                None,
                1,
            )),
        }
    }

    #[test]
    fn mixed_subscriptions_share_inserts_and_keep_distinct_update_shapes() {
        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();
        let ordinary = make_shared_handle("events", tx.clone(), Arc::clone(&flow), None, None);
        let mut sync = make_shared_handle("sync", tx, flow, None, None);
        Arc::get_mut(&mut sync.runtime_metadata).unwrap().storage_sync = true;

        let old = make_row(7, "original", 9);
        let new = make_row(7, "edited", 11);
        let keys = vec!["id".to_owned()];
        let handles = vec![sync.clone(), ordinary];
        dispatch_chunk(handles.clone(), &old, None, &ChangeType::Insert, &keys, None, 0).unwrap();
        let a = rx.try_recv().unwrap();
        let b = rx.try_recv().unwrap();
        assert!(Arc::ptr_eq(&a.payload, &b.payload));

        dispatch_chunk(handles, &new, Some(&old), &ChangeType::Update, &keys, None, 0).unwrap();
        let upsert = rx.try_recv().unwrap();
        let delta = rx.try_recv().unwrap();
        assert_eq!(upsert.payload.change_type, ChangeType::Insert);
        assert!(upsert.payload.old_values.is_none());
        assert_eq!(delta.payload.change_type, ChangeType::Update);
        assert!(delta.payload.old_values.is_some());
    }

    #[test]
    fn sync_handoff_uses_full_upserts_and_preserves_visibility_removals() {
        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        let mut handle = make_shared_handle("sync", tx, Arc::clone(&flow), None, None);
        let meta = Arc::get_mut(&mut handle.runtime_metadata).unwrap();
        meta.storage_sync = true;
        flow.set_snapshot_end_seq(Some(VersionId::try_from_i64(10).unwrap()));
        let old = make_row(7, "original", 9);
        let new = make_row(7, "edited", 11);
        let keys = vec!["id".to_string()];
        let update = ChangeNotification::update(
            make_table_id("app", "chat"),
            old.clone(),
            new.clone(),
            keys.clone(),
        );
        dispatch_change_chunk(
            vec![handle.clone()],
            &update,
            Some(VersionId::try_from_i64(11).unwrap()),
            0,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert_eq!(flow.finish(&handle.notification_tx).unwrap(), 1);
        let upsert = rx.try_recv().unwrap();
        assert_eq!(upsert.payload.change_type, ChangeType::Insert);
        let row = &upsert.payload.rows.as_ref().unwrap()[0];
        assert!(row.contains_key("id") && row.contains_key("body"));
        assert!(!try_deliver(&handle, upsert, Some(VersionId::try_from_i64(10).unwrap()), 0));
        assert!(rx.try_recv().is_err());

        handle.authorization = Some(Arc::new(BodyAuthorization("original")));
        let removal = project_notification(&handle, &new, Some(&old), &ChangeType::Update, &keys)
            .unwrap()
            .unwrap();
        assert_eq!(removal.payload.change_type, ChangeType::Delete);
        let deleted = &removal.payload.old_values.as_ref().unwrap()[0];
        assert!(deleted.contains_key("id") && !deleted.contains_key("body"));
        assert!(removal.payload.rows.is_none());
    }

    #[tokio::test]
    async fn test_notify_async_shared_applies_filter_and_projection() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        let service = NotificationService::new(Arc::clone(&registry));

        let table_id = make_table_id("shared", "events");
        let conn_id = ConnectionId::new("c1");

        let (tx_ok, mut rx_ok) = mpsc::channel(8);
        let flow_ok = Arc::new(SubscriptionFlowControl::new());
        flow_ok.mark_initial_complete();
        registry.index_shared_subscription(
            LiveQueryId::new(UserId::new("u1"), conn_id.clone(), "sub_ok".to_string()),
            table_id.clone(),
            &LiveRoute::Broadcast,
            make_shared_handle(
                "sub_ok",
                tx_ok,
                Arc::clone(&flow_ok),
                Some("id >= 10"),
                Some(vec!["id"]),
            ),
        );

        let (tx_skip, mut rx_skip) = mpsc::channel(8);
        let flow_skip = Arc::new(SubscriptionFlowControl::new());
        flow_skip.mark_initial_complete();
        registry.index_shared_subscription(
            LiveQueryId::new(UserId::new("u2"), conn_id.clone(), "sub_skip".to_string()),
            table_id.clone(),
            &LiveRoute::Broadcast,
            make_shared_handle(
                "sub_skip",
                tx_skip,
                Arc::clone(&flow_skip),
                Some("id >= 100"),
                None,
            ),
        );

        let change = ChangeNotification::insert(table_id.clone(), make_row(42, "hello", 42));
        service.notify_async(None, table_id, change);

        let delivered = tokio::time::timeout(Duration::from_secs(1), rx_ok.recv())
            .await
            .expect("matching subscriber gets message within timeout")
            .expect("matching subscriber gets message");
        let wire = delivered.as_ref();
        assert_eq!(wire.subscription_id.as_ref(), "sub_ok");
        assert_eq!(wire.payload.change_type, kalamdb_commons::websocket::ChangeType::Insert);
        assert!(wire.payload.old_values.is_none());
        assert!(wire.payload.rows.is_some());
        // Verify projected columns via JSON serialization
        let json: serde_json::Value = serde_json::from_slice(&wire.to_json()).unwrap();
        let rows = json["rows"].as_array().expect("rows array");
        assert_eq!(rows.len(), 1);
        assert!(rows[0].get("id").is_some());
        assert!(rows[0].get("body").is_none());
        assert!(rows[0].get(SystemColumnNames::VERSION).is_some());

        assert!(rx_skip.try_recv().is_err(), "filtered subscriber should not receive");
    }

    const _: () = assert!(NOTIFICATION_CHANNEL_CAPACITY >= MAX_SUBSCRIPTIONS_PER_CONNECTION);

    #[tokio::test]
    #[ntest::timeout(1000)]
    async fn saturated_shared_connection_fanout_fits_notification_channel() {
        let table_id = make_table_id("shared", "scale_sub");
        let mut subscriptions = Vec::new();
        let (tx, mut rx) = mpsc::channel(NOTIFICATION_CHANNEL_CAPACITY);

        for index in 0..MAX_SUBSCRIPTIONS_PER_CONNECTION {
            let subscription_id = format!("scale_{}", index);
            let flow = Arc::new(SubscriptionFlowControl::new());
            flow.mark_initial_complete();

            subscriptions.push(make_shared_handle(&subscription_id, tx.clone(), flow, None, None));
        }

        let change = ChangeNotification::insert(table_id.clone(), make_row(1, "probe", 1));
        let delivered = NotificationService::dispatch_to_subscribers(
            &table_id,
            Arc::new(change),
            subscriptions,
        )
        .await
        .expect("fanout should succeed");

        assert_eq!(delivered, MAX_SUBSCRIPTIONS_PER_CONNECTION);

        let mut received = 0usize;
        while rx.try_recv().is_ok() {
            received += 1;
        }

        assert_eq!(received, MAX_SUBSCRIPTIONS_PER_CONNECTION);
    }

    #[tokio::test]
    async fn test_notify_async_user_table_projection_keeps_seq() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        let service = NotificationService::new(Arc::clone(&registry));

        let user_id = UserId::new("user-proj");
        let table_id = make_table_id("default", "events");
        let conn_id = ConnectionId::new("c-user-1");
        let live_id = LiveQueryId::new(user_id.clone(), conn_id.clone(), "sub_user".to_string());

        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();

        registry.index_subscription(
            &user_id,
            &conn_id,
            live_id,
            table_id.clone(),
            make_shared_handle("sub_user", tx, flow, None, Some(vec!["id"])),
        );

        let change = ChangeNotification::insert(table_id.clone(), make_row(42, "hello", 42));
        service.notify_async(Some(user_id), table_id, change);

        let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("projected subscriber gets message within timeout")
            .expect("projected subscriber gets message");
        let wire = delivered.as_ref();
        assert_eq!(wire.subscription_id.as_ref(), "sub_user");
        assert_eq!(wire.payload.change_type, kalamdb_commons::websocket::ChangeType::Insert);
        assert!(wire.payload.old_values.is_none());
        assert!(wire.payload.rows.is_some());
        let json: serde_json::Value = serde_json::from_slice(&wire.to_json()).unwrap();
        let rows = json["rows"].as_array().expect("rows array");
        assert_eq!(rows.len(), 1);
        assert!(rows[0].get("id").is_some());
        assert!(rows[0].get("body").is_none());
        assert!(rows[0].get(SystemColumnNames::VERSION).is_some());
    }

    #[tokio::test]
    async fn test_notify_async_projection_matches_case_insensitively() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        let service = NotificationService::new(Arc::clone(&registry));

        let user_id = UserId::new("user-proj-upper");
        let table_id = make_table_id("default", "events");
        let conn_id = ConnectionId::new("c-user-upper");
        let live_id = LiveQueryId::new(user_id.clone(), conn_id.clone(), "sub_upper".to_string());

        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();

        registry.index_subscription(
            &user_id,
            &conn_id,
            live_id,
            table_id.clone(),
            make_shared_handle("sub_upper", tx, flow, None, Some(vec!["ID"])),
        );

        let change = ChangeNotification::insert(table_id.clone(), make_row(42, "hello", 42));
        service.notify_async(Some(user_id), table_id, change);

        let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("projected subscriber gets message within timeout")
            .expect("projected subscriber gets message");
        let json: serde_json::Value = serde_json::from_slice(&delivered.to_json()).unwrap();
        let rows = json["rows"].as_array().expect("rows array");

        assert_eq!(rows.len(), 1);
        assert!(rows[0].get("id").is_some());
        assert!(rows[0].get("body").is_none());
        assert!(rows[0].get(SystemColumnNames::VERSION).is_some());
    }

    #[tokio::test]
    async fn test_notify_async_shared_buffers_when_initial_load_incomplete() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        let service = NotificationService::new(Arc::clone(&registry));

        let table_id = make_table_id("shared", "logs");
        let conn_id = ConnectionId::new("c2");

        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.set_snapshot_end_seq(Some(VersionId::try_from_i64(10).unwrap()));

        registry.index_shared_subscription(
            LiveQueryId::new(UserId::new("u3"), conn_id.clone(), "sub_buffer".to_string()),
            table_id.clone(),
            &LiveRoute::Broadcast,
            make_shared_handle("sub_buffer", tx, Arc::clone(&flow), None, None),
        );

        // seq=11 is newer than snapshot end seq=10, should be buffered (not sent yet)
        let change = ChangeNotification::insert(table_id, make_row(7, "buffer-me", 11));
        service.notify_async(None, make_table_id("shared", "logs"), change);

        tokio::time::sleep(Duration::from_millis(50)).await;

        assert!(rx.try_recv().is_err(), "should not send while initial load incomplete");
        let buffered = flow.drain_buffered_notifications();
        assert_eq!(buffered.len(), 1, "notification should be buffered");
    }

    #[tokio::test]
    async fn test_notify_async_shared_worker_dispatches() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        let service = NotificationService::new(Arc::clone(&registry));

        let table_id = make_table_id("shared", "alerts");
        let conn_id = ConnectionId::new("c3");

        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();

        registry.index_shared_subscription(
            LiveQueryId::new(UserId::new("u4"), conn_id.clone(), "sub_async".to_string()),
            table_id.clone(),
            &LiveRoute::Broadcast,
            make_shared_handle("sub_async", tx, flow, None, None),
        );

        let change = ChangeNotification::insert(table_id.clone(), make_row(1, "async", 1));
        service.notify_async(None, table_id.clone(), change);

        let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("worker should dispatch within timeout")
            .expect("message should be present");

        assert_eq!(delivered.subscription_id.as_ref(), "sub_async");

        assert!(NotificationServiceTrait::has_subscribers(&*service, None, &table_id));
    }

    #[test]
    fn dispatch_chunk_reuses_payload_for_equivalent_projection_values() {
        let (tx_a, mut rx_a) = mpsc::channel(8);
        let flow_a = Arc::new(SubscriptionFlowControl::new());
        flow_a.mark_initial_complete();
        let handle_a =
            make_shared_handle("sub_proj_a", tx_a, Arc::clone(&flow_a), None, Some(vec!["id"]));

        let (tx_b, mut rx_b) = mpsc::channel(8);
        let flow_b = Arc::new(SubscriptionFlowControl::new());
        flow_b.mark_initial_complete();
        let handle_b =
            make_shared_handle("sub_proj_b", tx_b, Arc::clone(&flow_b), None, Some(vec!["id"]));

        let row = make_row(9, "shared", 9);
        let delivered = dispatch_chunk(
            vec![handle_a, handle_b],
            &row,
            None,
            &ChangeType::Insert,
            &[],
            Some(VersionId::try_from_i64(9).unwrap()),
            epoch_millis(),
        )
        .expect("dispatch succeeds");
        assert_eq!(delivered, 2);

        let first = rx_a.try_recv().expect("first subscriber receives notification");
        let second = rx_b.try_recv().expect("second subscriber receives notification");

        assert!(Arc::ptr_eq(&first.payload, &second.payload));

        let first_json: serde_json::Value =
            serde_json::from_slice(&first.to_json()).expect("json payload");
        assert!(first_json["rows"][0].get("id").is_some());
        assert!(first_json["rows"][0].get("body").is_none());

        let second_json: serde_json::Value =
            serde_json::from_slice(&second.to_json()).expect("shared json payload");
        assert!(second_json["rows"][0].get("id").is_some());
    }

    #[test]
    fn rls_update_visibility_loss_emits_identity_only_delete() {
        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();
        let mut handle =
            make_shared_handle("sub_rls_transition", tx, flow, None, Some(vec!["id", "body"]));
        handle.authorization = Some(Arc::new(BodyAuthorization("allowed")));

        let old_row = make_row(7, "allowed", 10);
        let new_row = make_row(7, "denied", 11);
        let delivered = dispatch_one(
            handle,
            &new_row,
            Some(&old_row),
            &ChangeType::Update,
            &["id".to_string()],
            Some(VersionId::try_from_i64(11).unwrap()),
            epoch_millis(),
        )
        .unwrap();
        assert_eq!(delivered, 1);

        let notification = rx.try_recv().unwrap();
        let json: serde_json::Value = serde_json::from_slice(&notification.to_json()).unwrap();
        assert_eq!(json["change_type"], "delete");
        let old_values = json["old_values"].as_array().unwrap();
        assert_eq!(old_values.len(), 1);
        assert!(old_values[0].get("id").is_some());
        assert_eq!(old_values[0][SystemColumnNames::VERSION], "11");
        assert!(old_values[0].get("body").is_none());
    }

    #[test]
    fn update_payload_preserves_explicit_null_assignments() {
        let old_row = make_row(7, "previous", 10);
        let mut new_row = make_row(7, "unused", 11);
        new_row.values.insert("body".to_string(), ScalarValue::Utf8(None));

        let (new_values, old_values) = project_update_delta(
            &old_row,
            &new_row,
            &["id".to_string()],
            &Some(Arc::new(vec!["id".to_string(), "body".to_string()])),
        )
        .unwrap();
        let new_json = serde_json::to_value(new_values).unwrap();
        let old_json = serde_json::to_value(old_values).unwrap();
        assert!(new_json.get("body").is_some());
        assert!(new_json["body"].is_null());
        assert_eq!(new_json[SystemColumnNames::VERSION], "11");
        assert_eq!(old_json["body"], "previous");
    }

    #[test]
    fn replay_buffer_overflow_returns_an_error_instead_of_snapshot_readiness() {
        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        let handle = make_shared_handle("bounded-replay", tx, Arc::clone(&flow), None, None);
        let events = (1..=MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION + 1)
            .map(|version| {
                Arc::new(ChangeNotification::insert(
                    make_table_id("app", "messages"),
                    make_row(version as i64, "body", version as i64),
                ))
            })
            .collect::<Vec<_>>();

        let result = deliver_resume_events(handle, &events);
        assert!(
            matches!(result, Err(LiveError::InvalidOperation(message)) if message.contains("live delivery gap"))
        );
        assert!(flow.is_gapped());
        assert!(flow.drain_buffered_notifications().is_empty());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn replay_missing_a_version_is_an_error() {
        let (tx, _rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        let handle = make_shared_handle("invalid-replay", tx, flow, None, None);
        let mut row = make_row(1, "body", 1);
        row.values.remove(SystemColumnNames::VERSION);
        let events = vec![Arc::new(ChangeNotification::insert(
            make_table_id("app", "messages"),
            row,
        ))];
        assert!(deliver_resume_events(handle, &events).is_err());
    }

    #[test]
    fn filtered_update_removal_keeps_old_identity_and_new_version() {
        let old_row = make_row(7, "old", 10);
        let new_row = make_row(8, "new", 11);
        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();
        let handle = make_shared_handle(
            "sub_filter_transition",
            tx,
            flow,
            Some("id = 7"),
            Some(vec!["id", "body"]),
        );

        assert_eq!(
            dispatch_one(
                handle,
                &new_row,
                Some(&old_row),
                &ChangeType::Update,
                &["id".to_string()],
                Some(VersionId::try_from_i64(11).unwrap()),
                epoch_millis(),
            )
            .unwrap(),
            1,
        );

        let notification = rx.try_recv().unwrap();
        let json: serde_json::Value = serde_json::from_slice(&notification.to_json()).unwrap();
        assert_eq!(json["change_type"], "delete");
        assert_eq!(json["old_values"][0]["id"], "7");
        assert_eq!(json["old_values"][0][SystemColumnNames::VERSION], "11");
        assert!(json["old_values"][0].get("body").is_none());
    }

    #[test]
    fn sql_delete_includes_projected_row_columns() {
        let (tx, mut rx) = mpsc::channel(8);
        let flow = Arc::new(SubscriptionFlowControl::new());
        flow.mark_initial_complete();
        let handle = make_shared_handle("sub_sql_delete", tx, flow, None, None);

        let deleted = make_row(2, "item_2", 20);
        let delivered = dispatch_one(
            handle,
            &deleted,
            None,
            &ChangeType::Delete,
            &["id".to_string()],
            Some(VersionId::try_from_i64(20).unwrap()),
            epoch_millis(),
        )
        .unwrap();
        assert_eq!(delivered, 1);

        let notification = rx.try_recv().unwrap();
        let json: serde_json::Value = serde_json::from_slice(&notification.to_json()).unwrap();
        assert_eq!(json["change_type"], "delete");
        let old_values = json["old_values"].as_array().unwrap();
        assert_eq!(old_values.len(), 1);
        assert_eq!(old_values[0]["body"], "item_2");
        assert!(old_values[0].get("id").is_some());
    }

    #[test]
    fn dispatch_chunk_separates_distinct_projection_groups() {
        let (tx_id, mut rx_id) = mpsc::channel(8);
        let flow_id = Arc::new(SubscriptionFlowControl::new());
        flow_id.mark_initial_complete();
        let handle_id =
            make_shared_handle("sub_only_id", tx_id, Arc::clone(&flow_id), None, Some(vec!["id"]));

        let (tx_body, mut rx_body) = mpsc::channel(8);
        let flow_body = Arc::new(SubscriptionFlowControl::new());
        flow_body.mark_initial_complete();
        let handle_body = make_shared_handle(
            "sub_only_body",
            tx_body,
            Arc::clone(&flow_body),
            None,
            Some(vec!["body"]),
        );

        let row = make_row(17, "separate", 17);
        let delivered = dispatch_chunk(
            vec![handle_id, handle_body],
            &row,
            None,
            &ChangeType::Insert,
            &[],
            Some(VersionId::try_from_i64(17).unwrap()),
            epoch_millis(),
        )
        .expect("dispatch succeeds");
        assert_eq!(delivered, 2);

        let first = rx_id.try_recv().expect("id projection receives notification");
        let second = rx_body.try_recv().expect("body projection receives notification");

        assert!(!Arc::ptr_eq(&first.payload, &second.payload));

        let first_json: serde_json::Value =
            serde_json::from_slice(&first.to_json()).expect("first json payload");
        let second_json: serde_json::Value =
            serde_json::from_slice(&second.to_json()).expect("second json payload");

        assert!(first_json["rows"][0].get("id").is_some());
        assert!(first_json["rows"][0].get("body").is_none());
        assert!(second_json["rows"][0].get("body").is_some());
        assert!(second_json["rows"][0].get("id").is_none());
    }

    #[tokio::test]
    async fn stream_event_delete_is_filtered_by_the_removed_row() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(30),
            Duration::from_secs(10),
            Duration::from_secs(5),
        );
        let service = NotificationService::new(Arc::clone(&registry));
        let table_id = make_table_id("app", "events");
        let conn_id = ConnectionId::new("c1");

        let subscribe = |name: &str, filter: &str, snapshot_end: Option<i64>| {
            let (tx, rx) = mpsc::channel(8);
            let flow = Arc::new(SubscriptionFlowControl::new());
            match snapshot_end {
                Some(end) => flow.set_snapshot_end_seq(Some(VersionId::try_from_i64(end).unwrap())),
                None => flow.mark_initial_complete(),
            }
            registry.index_shared_subscription(
                LiveQueryId::new(UserId::new("u1"), conn_id.clone(), name.to_string()),
                table_id.clone(),
                &LiveRoute::Broadcast,
                make_shared_handle(
                    name,
                    tx.clone(),
                    Arc::clone(&flow),
                    Some(filter),
                    Some(vec!["id"]),
                ),
            );
            (tx, rx, flow)
        };
        let (_, mut matching, _) = subscribe("match", "body = 'hello' AND _version = 42", None);
        let (_, mut skipped, _) = subscribe("skip", "body = 'other'", None);
        // This snapshot already covers version 42, so only the delete can tell
        // the subscriber that the event is gone.
        let (loading_tx, mut loading, loading_flow) = subscribe("loading", "id = 7", Some(100));

        service.notify_async(
            None,
            table_id.clone(),
            ChangeNotification::delete_event(
                table_id,
                make_row(7, "hello", 42),
                "u1:42".to_string(),
            ),
        );

        let delivered = tokio::time::timeout(Duration::from_secs(1), matching.recv())
            .await
            .expect("delete arrives within timeout")
            .expect("matching subscriber gets the delete");
        let json: serde_json::Value = serde_json::from_slice(&delivered.to_json()).unwrap();
        let old = &json["old_values"][0];
        assert!(old.get("id").is_some());
        assert!(old.get("body").is_none(), "projection still applies");
        assert!(old[SystemColumnNames::ROW_ID].to_string().contains("u1:42"));
        assert!(
            old.get(SystemColumnNames::VERSION).is_none(),
            "the insert version must not look like the delete's cursor"
        );
        assert!(skipped.try_recv().is_err());

        assert_eq!(loading_flow.finish(&loading_tx).unwrap(), 1);
        assert_eq!(loading.try_recv().unwrap().subscription_id.as_ref(), "loading");
    }
}
