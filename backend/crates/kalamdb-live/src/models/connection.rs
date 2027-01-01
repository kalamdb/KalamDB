//! Connection-related models for WebSocket and consumer connections
//!
//! These models support both live query WebSocket subscriptions and topic consumer connections.

use std::{
    collections::{hash_map::Entry, HashMap},
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, AtomicU8, Ordering},
        Arc, OnceLock,
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use kalamdb_commons::{
    ids::VersionId,
    models::{ConnectionId, ConnectionInfo, LiveQueryId, TableId, UserId},
    websocket::{CompressionType, ProtocolOptions, SerializationType, WireNotification},
    Role,
};
use kalamdb_row_filter::RowFilter;
use parking_lot::{Mutex, RwLock};
use tokio::sync::mpsc;

/// Get current epoch time in milliseconds (for lock-free heartbeat and metadata tracking)
#[inline]
pub(crate) fn epoch_millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// Maximum live-query subscriptions allowed on a single WebSocket connection.
pub const MAX_SUBSCRIPTIONS_PER_CONNECTION: usize = 100;

/// Maximum pending notifications per connection before a subscriber must resume.
///
/// One connection may fan out to 100 subscriptions, and a single live query can
/// also burst. The replay log holds a larger window than this buffer, so a full
/// channel resumes from the last cursor instead of scanning the table again.
/// Idle connections do not allocate the slots.
pub const NOTIFICATION_CHANNEL_CAPACITY: usize = 8_192;

/// Maximum pending control events per connection.
///
/// Auth timeout, heartbeat timeout, shutdown, and per-subscription lapse events
/// each need a slot so a full data channel can notify every subscription on the
/// connection to resubscribe without dropping control events.
pub const EVENT_CHANNEL_CAPACITY: usize = MAX_SUBSCRIPTIONS_PER_CONNECTION + 8;

/// Maximum buffered notifications per subscription while initial snapshot loading is in progress.
///
/// Without this bound, a slow initial snapshot can accumulate unbounded change events and
/// exhaust memory under high write volume or many concurrent subscribers.
pub const MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION: usize = 1_024;

/// Type alias for sending notifications to WebSocket or consumer clients
pub type NotificationSender = mpsc::Sender<Arc<WireNotification>>;

/// Type alias for receiving notifications
pub type NotificationReceiver = mpsc::Receiver<Arc<WireNotification>>;

/// Type alias for sending control events to connections
pub type EventSender = mpsc::Sender<ConnectionEvent>;

/// Type alias for receiving control events
pub type EventReceiver = mpsc::Receiver<ConnectionEvent>;

/// Shared connection state — lock-free, held by handlers for direct access.
///
/// All fields are either immutable after construction, set-once (OnceLock/AtomicBool),
/// or interior-mutable (DashMap/AtomicU64), so no outer RwLock is needed.
pub type SharedConnectionState = Arc<ConnectionState>;

/// Events sent to connection tasks from the heartbeat checker
#[derive(Debug, Clone)]
pub enum ConnectionEvent {
    /// Authentication timeout - close connection
    AuthTimeout,
    /// Heartbeat timeout - close connection
    HeartbeatTimeout,
    /// Server is shutting down - close connection gracefully
    Shutdown,
    /// This subscription missed a change. The client must resubscribe
    /// without a resume cursor and replace its local snapshot.
    SubscriptionLapsed { subscription_id: Arc<str> },
}

/// Routing handle stored in subscription indices.
///
/// Cloning a handle shares the compiled filter, authorization and queue.
#[derive(Debug, Clone)]
pub struct SubscriptionHandle {
    /// Stable subscription identifier shared across all notifications for this subscriber.
    pub subscription_id: Arc<str>,
    /// Shared compiled filter expression (Arc for zero-copy across indices)
    pub filter_expr: Option<Arc<RowFilter>>,
    /// Shared-table RLS evaluator bound to this subscription's principal.
    pub authorization: Option<Arc<dyn crate::traits::LiveAuthorization>>,
    /// Column projections for filtering notification payload (None = all columns)
    pub projections: Option<Arc<Vec<String>>>,
    /// Shared notification channel
    pub notification_tx: NotificationSender,
    /// Control channel used to report a delivery gap for this subscription.
    pub event_tx: EventSender,
    /// Flow control for initial load buffering and snapshot gating.
    /// None means the subscription was created without initial data.
    pub flow_control: Option<Arc<SubscriptionFlowControl>>,
    /// Runtime metadata shared with the full subscription state.
    pub runtime_metadata: Arc<SubscriptionRuntimeMetadata>,
}

/// In-memory metadata tracked for active subscriptions only.
#[derive(Debug)]
pub struct SubscriptionRuntimeMetadata {
    query: Arc<str>,
    options_json: Option<Arc<str>>,
    created_at_ms: i64,
    last_update_ms: AtomicI64,
    changes: AtomicI64,
    delivery_gapped: AtomicBool,
    subscription_counter: OnceLock<Arc<AtomicU32>>,
    pub(crate) storage_sync: bool,
    /// Keep the existing authorization guard even for an empty route. A new
    /// membership cannot generate a notification through an old key index.
    pub(crate) shared_authorization: Option<Arc<dyn crate::traits::LiveAuthorization>>,
}

impl SubscriptionRuntimeMetadata {
    pub fn new(query: &str, options_json: Option<&str>, created_at_ms: i64) -> Self {
        Self {
            query: Arc::from(query),
            options_json: options_json.map(Arc::from),
            created_at_ms,
            last_update_ms: AtomicI64::new(created_at_ms),
            changes: AtomicI64::new(0),
            delivery_gapped: AtomicBool::new(false),
            subscription_counter: OnceLock::new(),
            storage_sync: false,
            shared_authorization: None,
        }
    }

    /// Returns true the first time delivery for this subscription becomes incomplete.
    #[inline]
    pub fn claim_gap(&self) -> bool {
        self.delivery_gapped
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    #[inline]
    pub fn is_gapped(&self) -> bool {
        self.delivery_gapped.load(Ordering::Acquire)
    }

    #[inline]
    pub fn query(&self) -> &str {
        &self.query
    }

    #[inline]
    pub fn options_json(&self) -> Option<&str> {
        self.options_json.as_deref()
    }

    #[inline]
    pub fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    #[inline]
    pub fn last_update_ms(&self) -> i64 {
        self.last_update_ms.load(Ordering::Acquire)
    }

    #[inline]
    pub fn changes(&self) -> i64 {
        self.changes.load(Ordering::Acquire)
    }

    #[inline]
    pub fn record_delivery(&self) {
        self.record_delivery_at(epoch_millis());
    }

    #[inline]
    pub fn record_delivery_at(&self, epoch_millis: u64) {
        self.last_update_ms.store(epoch_millis as i64, Ordering::Release);
        self.changes.fetch_add(1, Ordering::AcqRel);
    }
}

/// One change held until the snapshot has been handed to the client.
#[derive(Debug, Clone)]
pub struct BufferedNotification {
    pub seq: Option<VersionId>,
    pub notification: Arc<WireNotification>,
}

/// Result of offering one change to a subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Accept {
    /// Kept until the snapshot handoff.
    Stored,
    /// Already inside the snapshot.
    Covered,
    /// Written to the live channel.
    Sent,
    /// The subscriber is gone.
    Closed,
    /// A change cannot be delivered. The client must take a fresh snapshot.
    Failed,
}

const PHASE_CATCHUP: u8 = 0;
const PHASE_LIVE: u8 = 1;
const PHASE_FAILED: u8 = 2;

/// Catch-up buffer for one subscription.
///
/// After the snapshot prefix is queued, `phase` is live and later sends only
/// touch the channel. The mutex stays on the catch-up path so that prefix
/// cannot be overtaken.
#[derive(Debug)]
pub struct SubscriptionFlowControl {
    phase: AtomicU8,
    // Valid row versions are positive. Zero covers no committed row.
    snapshot_end: AtomicI64,
    pending: Mutex<Vec<BufferedNotification>>,
}

/// Catch-up handoff failed; the subscription must lapse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlowControlFailed;

impl Default for SubscriptionFlowControl {
    fn default() -> Self {
        Self::new()
    }
}

impl SubscriptionFlowControl {
    pub fn new() -> Self {
        Self {
            phase: AtomicU8::new(PHASE_CATCHUP),
            snapshot_end: AtomicI64::new(0),
            pending: Mutex::new(Vec::new()),
        }
    }

    pub fn set_snapshot_end_seq(&self, snapshot_end_seq: Option<VersionId>) {
        let mut pending = self.pending.lock();
        let end = snapshot_end_seq.map_or(0, |version| version.as_i64());
        self.snapshot_end.store(end, Ordering::Release);
        pending.retain(|item| item.seq.is_none_or(|version| version.as_i64() > end));
    }

    #[inline]
    fn covered(&self, seq: Option<VersionId>) -> bool {
        seq.is_some_and(|version| version.as_i64() <= self.snapshot_end.load(Ordering::Acquire))
    }

    /// Offer a change. Once live, this does not take the catch-up mutex.
    pub fn accept(
        &self,
        notification: Arc<WireNotification>,
        seq: Option<VersionId>,
        tx: &NotificationSender,
    ) -> Accept {
        // Delayed notification workers can arrive after the handoff. The same
        // boundary applies on both sides of that transition.
        let phase = self.phase.load(Ordering::Acquire);
        if phase == PHASE_FAILED {
            return Accept::Failed;
        }
        if self.covered(seq) {
            return Accept::Covered;
        }
        if phase == PHASE_LIVE {
            return send_live(&self.phase, notification, tx);
        }

        let mut pending = self.pending.lock();
        match self.phase.load(Ordering::Acquire) {
            PHASE_FAILED => Accept::Failed,
            _ if self.covered(seq) => Accept::Covered,
            PHASE_LIVE => send_live(&self.phase, notification, tx),
            _ => self.queue_change(&mut pending, notification, seq),
        }
    }

    fn queue_change(
        &self,
        pending: &mut Vec<BufferedNotification>,
        notification: Arc<WireNotification>,
        seq: Option<VersionId>,
    ) -> Accept {
        // Ordered fanout appends in O(1). Only an overlap with replay or
        // out-of-order arrival needs a search. Unversioned changes stay FIFO.
        let mut index = pending.len();
        if let Some(version) = seq {
            if pending.last().is_some_and(|item| item.seq.is_none_or(|v| v >= version)) {
                index = pending.partition_point(|item| item.seq.is_some_and(|v| v < version));
                if pending.get(index).is_some_and(|item| item.seq == seq) {
                    return Accept::Stored;
                }
            }
        }
        if pending.len() >= MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION {
            *pending = Vec::new();
            self.phase.store(PHASE_FAILED, Ordering::Release);
            return Accept::Failed;
        }
        pending.insert(index, BufferedNotification { seq, notification });
        Accept::Stored
    }

    /// Move the catch-up prefix onto the live channel, then accept live sends.
    pub fn finish(&self, tx: &NotificationSender) -> Result<usize, FlowControlFailed> {
        let mut pending = self.pending.lock();
        if self.phase.load(Ordering::Acquire) == PHASE_FAILED {
            return Err(FlowControlFailed);
        }
        let items = std::mem::take(&mut *pending);
        let mut sent = 0usize;
        for item in items {
            match send_live(&self.phase, item.notification, tx) {
                Accept::Sent => sent += 1,
                Accept::Failed => return Err(FlowControlFailed),
                Accept::Closed => {
                    self.phase.store(PHASE_FAILED, Ordering::Release);
                    return Ok(sent);
                },
                Accept::Stored | Accept::Covered => {},
            }
        }
        self.phase.store(PHASE_LIVE, Ordering::Release);
        Ok(sent)
    }

    /// Test and pre-completed subscriptions skip catch-up.
    pub fn mark_initial_complete(&self) {
        let mut pending = self.pending.lock();
        *pending = Vec::new();
        self.phase.store(PHASE_LIVE, Ordering::Release);
    }

    pub fn is_gapped(&self) -> bool {
        self.phase.load(Ordering::Acquire) == PHASE_FAILED
    }

    pub fn buffer_notification(&self, notification: Arc<WireNotification>, seq: Option<VersionId>) {
        let mut pending = self.pending.lock();
        if !self.is_gapped() && !self.covered(seq) {
            self.queue_change(&mut pending, notification, seq);
        }
    }

    pub fn drain_buffered_notifications(&self) -> Vec<BufferedNotification> {
        std::mem::take(&mut *self.pending.lock())
    }

    pub fn release_buffer(&self) {
        *self.pending.lock() = Vec::new();
    }
}

fn send_live(
    phase: &AtomicU8,
    notification: Arc<WireNotification>,
    tx: &NotificationSender,
) -> Accept {
    match tx.try_send(notification) {
        Ok(()) => Accept::Sent,
        Err(mpsc::error::TrySendError::Full(_)) => {
            phase.store(PHASE_FAILED, Ordering::Release);
            Accept::Failed
        },
        Err(mpsc::error::TrySendError::Closed(_)) => Accept::Closed,
    }
}

/// A subscription has exactly one continuation while it is loading.
#[derive(Debug, Clone)]
pub(crate) enum LoadCursor {
    Snapshot {
        through: Option<VersionId>,
        predicate: Option<Arc<str>>,
    },
    Replay {
        generation: u64,
        through: VersionId,
        next_after: Option<VersionId>,
    },
    Sync(super::StorageSync),
}

#[derive(Debug, Clone)]
pub struct InitialLoadState {
    pub(crate) cursor: LoadCursor,
    pub(crate) projections: Option<Arc<Vec<String>>>,
    pub batch_size: usize,
    pub current_batch_num: u32,
    pub flow_control: Arc<SubscriptionFlowControl>,
}

/// The routing index owns the compiled filter and live projections.
/// Loading data occupies one pointer in the connection map, even for live-only queries.
#[derive(Debug, Clone)]
pub struct SubscriptionState {
    pub live_id: LiveQueryId,
    pub table_id: TableId,
    pub initial_load: Option<Box<InitialLoadState>>,
    /// Whether this subscription is for a shared table (affects index cleanup)
    pub is_shared: bool,
    /// Runtime metadata exposed by the in-memory live views.
    pub runtime_metadata: Arc<SubscriptionRuntimeMetadata>,
}

/// Per-socket connection state.
///
/// Identity and channel fields are immutable after construction.
/// Auth fields use set-once primitives (OnceLock + AtomicBool).
/// Subscriptions use a compact per-connection map.
/// Notification fanout reads from manager-level indices, so connection-local
/// subscription access is low-contention and does not need a sharded map.
/// Heartbeat uses AtomicU64 for zero-contention updates.
///
/// Used for both WebSocket live query connections and topic consumer connections.
pub struct ConnectionState {
    // === Identity (immutable) ===
    connection_id: ConnectionId,
    client_ip: ConnectionInfo,
    connected_at: Instant,

    // === Authentication (set-once) ===
    is_authenticated: AtomicBool,
    auth_started: AtomicBool,
    bearer_lease: OnceLock<(Arc<AtomicU64>, u64, usize)>,
    user_id: OnceLock<UserId>,
    user_role: OnceLock<Role>,

    // === Protocol negotiation (set-once at auth time) ===
    protocol: OnceLock<ProtocolOptions>,

    // === Heartbeat (atomic) ===
    last_heartbeat_ms: AtomicU64,

    // === Subscriptions (concurrent interior-mutable) ===
    subscriptions: RwLock<HashMap<Arc<str>, SubscriptionState>>,

    // === Channels (immutable after construction) ===
    pub notification_tx: NotificationSender,
    pub event_tx: EventSender,
}

impl ConnectionState {
    /// Create a new connection state with the given identity and channels.
    pub fn new(
        connection_id: ConnectionId,
        client_ip: ConnectionInfo,
        notification_tx: NotificationSender,
        event_tx: EventSender,
    ) -> Self {
        Self {
            connection_id,
            client_ip,
            connected_at: Instant::now(),
            is_authenticated: AtomicBool::new(false),
            auth_started: AtomicBool::new(false),
            bearer_lease: OnceLock::new(),
            user_id: OnceLock::new(),
            user_role: OnceLock::new(),
            protocol: OnceLock::new(),
            last_heartbeat_ms: AtomicU64::new(epoch_millis()),
            subscriptions: RwLock::new(HashMap::new()),
            notification_tx,
            event_tx,
        }
    }

    // === Identity accessors ===

    #[inline]
    pub fn connection_id(&self) -> &ConnectionId {
        &self.connection_id
    }

    #[inline]
    pub fn client_ip(&self) -> Option<&ConnectionInfo> {
        Some(&self.client_ip)
    }

    #[inline]
    pub fn connected_at(&self) -> Instant {
        self.connected_at
    }

    // === Authentication ===

    /// Mark that authentication has started (for timeout logic). Lock-free.
    #[inline]
    pub fn mark_auth_started(&self) {
        self.auth_started.store(true, Ordering::Release);
    }

    /// Whether auth attempt has started.
    #[inline]
    pub fn auth_started(&self) -> bool {
        self.auth_started.load(Ordering::Acquire)
    }

    pub fn set_bearer_lease(&self, lease: (Arc<AtomicU64>, u64, usize)) {
        let _ = self.bearer_lease.set(lease);
    }

    pub fn has_bearer_lease(&self) -> bool {
        self.bearer_lease.get().is_some()
    }

    pub fn bearer_revoked(&self) -> bool {
        self.bearer_lease.get().is_some_and(|(slot, epoch, exp)| {
            slot.load(Ordering::Acquire) != *epoch || epoch_millis() / 1000 >= *exp as u64
        })
    }

    /// Mark connection as authenticated with user identity. Lock-free (set-once).
    #[inline]
    pub fn mark_authenticated(&self, user_id: UserId, user_role: Role) {
        let _ = self.user_id.set(user_id);
        let _ = self.user_role.set(user_role);
        self.is_authenticated.store(true, Ordering::Release);
    }

    #[inline]
    pub fn is_authenticated(&self) -> bool {
        self.is_authenticated.load(Ordering::Acquire)
    }

    #[inline]
    pub fn user_id(&self) -> Option<&UserId> {
        self.user_id.get()
    }

    #[inline]
    pub fn user_role(&self) -> Option<Role> {
        self.user_role.get().copied()
    }

    // === Protocol ===

    /// Store negotiated protocol options (set-once at auth time).
    #[inline]
    pub fn set_protocol(&self, opts: ProtocolOptions) {
        let _ = self.protocol.set(opts);
    }

    /// Negotiated serialization type (defaults to Json if not yet set).
    #[inline]
    pub fn serialization_type(&self) -> SerializationType {
        self.protocol.get().map_or(SerializationType::Json, |p| p.serialization)
    }

    /// Negotiated compression type (defaults to Gzip if not yet set).
    #[inline]
    pub fn compression_type(&self) -> CompressionType {
        self.protocol.get().map_or(CompressionType::Gzip, |p| p.compression)
    }

    /// Negotiated protocol options (defaults if not yet set).
    #[inline]
    pub fn protocol(&self) -> ProtocolOptions {
        self.protocol.get().copied().unwrap_or_default()
    }

    // === Heartbeat ===

    /// Update heartbeat timestamp — lock-free atomic store.
    #[inline]
    pub fn update_heartbeat(&self) {
        self.last_heartbeat_ms.store(epoch_millis(), Ordering::Release);
    }

    /// Milliseconds elapsed since last heartbeat activity.
    #[inline]
    pub fn millis_since_heartbeat(&self) -> u64 {
        epoch_millis().saturating_sub(self.last_heartbeat_ms.load(Ordering::Acquire))
    }

    /// Last observed heartbeat epoch timestamp in milliseconds.
    #[inline]
    pub fn last_heartbeat_ms(&self) -> u64 {
        self.last_heartbeat_ms.load(Ordering::Acquire)
    }

    // === Subscription management ===

    /// Check guard generations off the row delivery path. A membership or
    /// policy change can make a previously empty SHARED feed visible, or
    /// invalidate cached rows without a write to the subscribed table.
    pub fn collect_authorization_gaps(&self, pending: &mut Vec<Arc<str>>) {
        let subscriptions = self.subscriptions.read();
        for (id, state) in subscriptions.iter() {
            let metadata = &state.runtime_metadata;
            if metadata.shared_authorization.as_ref().is_some_and(|auth| !auth.is_current())
                && metadata.claim_gap()
            {
                pending.push(Arc::clone(id));
            }
        }
    }

    /// Number of active subscriptions.
    pub fn subscription_count(&self) -> usize {
        self.subscriptions.read().len()
    }

    /// Insert a subscription into the connection's map.
    ///
    /// Returns `false` when the ID is already active so malformed or racing clients
    /// cannot replace state while incrementing registry and rate-limit counters again.
    pub fn insert_subscription(&self, key: Arc<str>, state: SubscriptionState) -> bool {
        let mut subscriptions = self.subscriptions.write();
        match subscriptions.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(state);
                true
            },
            Entry::Occupied(_) => false,
        }
    }

    /// Transfer quota ownership under the same lock used by administrative
    /// removal. A route killed during registration cannot acquire a slot.
    pub fn attach_subscription_counter(&self, id: &str, counter: Arc<AtomicU32>) -> bool {
        self.subscriptions
            .read()
            .get(id)
            .is_some_and(|state| state.runtime_metadata.subscription_counter.set(counter).is_ok())
    }

    /// Remove a subscription by key, returning the removed value.
    pub fn remove_subscription(&self, key: &str) -> Option<(Arc<str>, SubscriptionState)> {
        let mut subscriptions = self.subscriptions.write();
        let removed = subscriptions.remove_entry(key);
        if let Some((_, state)) = &removed {
            release_subscription_resources(state);
        }
        shrink_subscription_map(&mut subscriptions);
        removed
    }

    /// Remove a subscription by primary key, falling back to a secondary key
    /// produced by `fallback_fn` if the primary is not found.
    pub fn remove_subscription_with_fallback<F>(
        &self,
        primary_key: &str,
        fallback_fn: F,
    ) -> Option<(Arc<str>, SubscriptionState)>
    where
        F: FnOnce() -> Option<String>,
    {
        let mut subscriptions = self.subscriptions.write();
        let removed = subscriptions
            .remove_entry(primary_key)
            .or_else(|| fallback_fn().and_then(|key| subscriptions.remove_entry(key.as_str())));
        if let Some((_, state)) = &removed {
            release_subscription_resources(state);
        }
        shrink_subscription_map(&mut subscriptions);
        removed
    }

    /// Get a subscription by ID (cloned out of the connection map).
    pub fn get_subscription(&self, subscription_id: &str) -> Option<SubscriptionState> {
        self.subscriptions.read().get(subscription_id).cloned()
    }

    /// Share the active query with its checkpoint without cloning the load state.
    pub(crate) fn subscription_query(&self, id: &str) -> Option<Arc<str>> {
        self.subscriptions
            .read()
            .get(id)
            .map(|sub| Arc::clone(&sub.runtime_metadata.query))
    }

    /// Iterate all subscriptions, calling `f` for each.
    pub fn for_each_subscription<F>(&self, mut f: F)
    where
        F: FnMut(&str, &SubscriptionState),
    {
        let subscriptions = self.subscriptions.read();
        for (key, value) in subscriptions.iter() {
            f(key.as_ref(), value);
        }
    }

    /// Collect info from all subscriptions, removing them in the process.
    /// Returns the collected values.
    pub fn collect_subscription_info<F, T>(&self, mut f: F) -> Vec<T>
    where
        F: FnMut(&SubscriptionState) -> T,
    {
        let mut subscriptions = self.subscriptions.write();
        let mut result = Vec::with_capacity(subscriptions.len());
        for (_, value) in subscriptions.drain() {
            release_subscription_resources(&value);
            result.push(f(&value));
        }
        subscriptions.shrink_to_fit();
        result
    }

    pub(crate) fn set_snapshot_end(&self, id: &str, through: Option<VersionId>) {
        let subscriptions = self.subscriptions.read();
        if let Some(load) = subscriptions.get(id).and_then(|s| s.initial_load.as_ref()) {
            load.flow_control.set_snapshot_end_seq(through);
        }
    }

    pub(crate) fn set_cursor(&self, id: &str, cursor: LoadCursor) {
        let mut subscriptions = self.subscriptions.write();
        if let Some(load) = subscriptions.get_mut(id).and_then(|s| s.initial_load.as_mut()) {
            load.cursor = cursor;
        }
    }

    /// A deny-all route has no fanout handle, but it still owns a loading
    /// subscription and must be able to finish an empty replacement.
    pub(crate) fn is_loading(&self, id: &str) -> bool {
        self.subscriptions.read().get(id).is_some_and(|sub| {
            !sub.runtime_metadata.is_gapped()
                && sub.initial_load.as_ref().is_some_and(|load| !load.flow_control.is_gapped())
        })
    }

    /// Detach the cursor exactly once, then hand off the queue outside the map lock.
    pub fn complete_initial_load(&self, subscription_id: &str) -> usize {
        let (flow_control, runtime_metadata) = {
            let mut subscriptions = self.subscriptions.write();
            let Some(sub) = subscriptions.get_mut(subscription_id) else {
                return 0;
            };
            let Some(load) = sub.initial_load.take() else {
                return 0;
            };
            (load.flow_control, Arc::clone(&sub.runtime_metadata))
        };

        let delivery_timestamp_ms = epoch_millis();
        match flow_control.finish(&self.notification_tx) {
            Ok(sent) => {
                if sent != 0 {
                    runtime_metadata
                        .last_update_ms
                        .store(delivery_timestamp_ms as i64, Ordering::Release);
                    runtime_metadata.changes.fetch_add(sent as i64, Ordering::AcqRel);
                }
                sent
            },
            Err(FlowControlFailed) => {
                self.signal_subscription_lapse(subscription_id, &runtime_metadata);
                0
            },
        }
    }

    fn signal_subscription_lapse(
        &self,
        subscription_id: &str,
        runtime_metadata: &SubscriptionRuntimeMetadata,
    ) {
        if !runtime_metadata.claim_gap() {
            return;
        }
        let _ = self.event_tx.try_send(ConnectionEvent::SubscriptionLapsed {
            subscription_id: Arc::from(subscription_id),
        });
    }

    /// Increment current batch number for a subscription and return the new value.
    pub fn increment_batch_num(&self, subscription_id: &str) -> Option<u32> {
        if let Some(sub) = self.subscriptions.write().get_mut(subscription_id) {
            if let Some(initial_load) = sub.initial_load.as_mut() {
                initial_load.current_batch_num += 1;
                Some(initial_load.current_batch_num)
            } else {
                None
            }
        } else {
            None
        }
    }
}

fn release_subscription_resources(state: &SubscriptionState) {
    if let Some(counter) = state.runtime_metadata.subscription_counter.get() {
        counter.fetch_sub(1, Ordering::Relaxed);
    }
    if let Some(initial_load) = state.initial_load.as_ref() {
        initial_load.flow_control.release_buffer();
    }
}

fn shrink_subscription_map(subscriptions: &mut HashMap<Arc<str>, SubscriptionState>) {
    if subscriptions.capacity() > subscriptions.len().saturating_mul(4).max(8) {
        subscriptions.shrink_to_fit();
    }
}

/// Registration info returned when a connection is registered
pub struct ConnectionRegistration {
    pub connection_id: ConnectionId,
    pub state: SharedConnectionState,
    pub notification_rx: NotificationReceiver,
    pub event_rx: EventReceiver,
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::websocket::{ChangeType, SharedChangePayload};

    use super::*;

    fn make_notification(subscription_id: &str) -> Arc<WireNotification> {
        Arc::new(WireNotification {
            subscription_id: Arc::from(subscription_id),
            payload: Arc::new(SharedChangePayload::new(ChangeType::Insert, Some(Vec::new()), None)),
        })
    }

    #[test]
    fn subscription_slot_is_released_once_on_admin_removal_or_disconnect() {
        let id = ConnectionId::new("quota");
        let state = ConnectionState::new(
            id.clone(),
            ConnectionInfo::new(None),
            mpsc::channel(1).0,
            mpsc::channel(1).0,
        );
        let slots = Arc::new(AtomicU32::new(2));
        for name in ["killed", "remaining"] {
            assert!(state.insert_subscription(
                name.into(),
                SubscriptionState {
                    live_id: LiveQueryId::new(UserId::new("alice"), id.clone(), name.to_owned()),
                    table_id: TableId::from_strings("app", "rooms"),
                    initial_load: None,
                    is_shared: true,
                    runtime_metadata: Arc::new(SubscriptionRuntimeMetadata::new("query", None, 0)),
                }
            ));
            assert!(state.attach_subscription_counter(name, slots.clone()));
        }
        let _held_clone = state.get_subscription("killed").unwrap();
        state.remove_subscription_with_fallback("killed", || None).unwrap();
        assert!(state.remove_subscription("killed").is_none());
        assert!(!state.attach_subscription_counter("killed", slots.clone()));
        assert_eq!(slots.load(Ordering::Relaxed), 1);
        state.collect_subscription_info(|_| ());
        assert_eq!(slots.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn handoff_merges_overlaps_and_releases_the_buffer() {
        let (tx, mut rx) = mpsc::channel(8);
        let flow = SubscriptionFlowControl::new();
        let version = |v| Some(VersionId::try_from_i64(v).unwrap());
        for (id, seq) in [
            ("covered", version(5)),
            ("tail-1", None),
            ("seven", version(7)),
            ("six", version(6)),
            ("duplicate", version(7)),
            ("tail-2", None),
        ] {
            assert_eq!(flow.accept(make_notification(id), seq, &tx), Accept::Stored);
        }
        flow.set_snapshot_end_seq(version(5));
        assert_eq!(flow.finish(&tx).unwrap(), 4);
        assert_eq!(flow.pending.lock().capacity(), 0);
        assert_eq!(flow.accept(make_notification("late"), version(5), &tx), Accept::Covered);
        assert_eq!(flow.accept(make_notification("live"), version(8), &tx), Accept::Sent);
        for expected in ["six", "seven", "tail-1", "tail-2", "live"] {
            assert_eq!(rx.try_recv().unwrap().subscription_id.as_ref(), expected);
        }
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn test_subscription_flow_control_limits_buffer_growth() {
        let flow_control = SubscriptionFlowControl::new();

        for seq in 1..=(MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION as i64) {
            flow_control.buffer_notification(
                make_notification("sub-1"),
                Some(VersionId::try_from_i64(seq).unwrap()),
            );
        }
        // A replay overlap at capacity does not create a gap.
        flow_control.buffer_notification(
            make_notification("sub-1"),
            Some(VersionId::try_from_i64(1).unwrap()),
        );
        assert!(!flow_control.is_gapped());
        flow_control.buffer_notification(
            make_notification("sub-1"),
            Some(
                VersionId::try_from_i64(MAX_BUFFERED_NOTIFICATIONS_PER_SUBSCRIPTION as i64 + 1)
                    .unwrap(),
            ),
        );

        assert!(
            flow_control.is_gapped(),
            "overflow must not keep a prefix that skips older changes"
        );
        assert!(
            flow_control.drain_buffered_notifications().is_empty(),
            "a gapped buffer is dropped instead of delivered with a hole"
        );
    }

    #[test]
    fn test_finish_sends_catchup_before_later_live_changes() {
        let flow_control = SubscriptionFlowControl::new();
        let (tx, mut rx) = mpsc::channel(4);
        flow_control.buffer_notification(
            make_notification("sub-ordered"),
            Some(VersionId::try_from_i64(3).unwrap()),
        );
        assert_eq!(flow_control.finish(&tx).expect("handoff"), 1);
        assert_eq!(
            flow_control.accept(
                make_notification("sub-ordered"),
                Some(VersionId::try_from_i64(4).unwrap()),
                &tx,
            ),
            Accept::Sent
        );
        assert_eq!(rx.try_recv().expect("prefix").subscription_id.as_ref(), "sub-ordered");
        assert!(rx.try_recv().is_ok(), "live change follows the prefix");
    }

    #[test]
    fn test_subscription_flow_control_drains_in_seq_order() {
        let flow_control = SubscriptionFlowControl::new();

        flow_control.buffer_notification(
            make_notification("sub-ordered"),
            Some(VersionId::try_from_i64(9).unwrap()),
        );
        flow_control.buffer_notification(
            make_notification("sub-ordered"),
            Some(VersionId::try_from_i64(3).unwrap()),
        );
        flow_control.buffer_notification(
            make_notification("sub-ordered"),
            Some(VersionId::try_from_i64(6).unwrap()),
        );

        let buffered = flow_control.drain_buffered_notifications();
        let seqs: Vec<_> = buffered
            .into_iter()
            .map(|item| item.seq.expect("seq should be present").as_i64())
            .collect();

        assert_eq!(seqs, vec![3, 6, 9]);
    }

    #[test]
    fn test_subscription_flow_control_release_buffer_drops_capacity() {
        let flow_control = SubscriptionFlowControl::new();
        for seq in 1..=32 {
            flow_control.buffer_notification(
                make_notification("sub-release"),
                Some(VersionId::try_from_i64(seq).unwrap()),
            );
        }

        flow_control.release_buffer();
        assert!(flow_control.drain_buffered_notifications().is_empty());
    }

    #[test]
    fn test_subscription_runtime_metadata_owns_query_and_options() {
        let first = SubscriptionRuntimeMetadata::new(
            "SELECT * FROM shared.events",
            Some(r#"{"batch_size":100}"#),
            1,
        );
        let second = SubscriptionRuntimeMetadata::new(
            "SELECT * FROM shared.events",
            Some(r#"{"batch_size":100}"#),
            2,
        );

        assert_eq!(first.query(), second.query());
        assert_eq!(first.options_json(), second.options_json());
        assert!(!Arc::ptr_eq(&first.query, &second.query));
        assert!(!Arc::ptr_eq(
            first.options_json.as_ref().expect("options should exist"),
            second.options_json.as_ref().expect("options should exist")
        ));
    }
}
