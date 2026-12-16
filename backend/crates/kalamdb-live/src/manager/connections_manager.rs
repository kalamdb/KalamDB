//! Connections Manager
//!
//! Unified manager for both WebSocket and consumer connections:
//! - Connection lifecycle (connected, authenticated, subscriptions)
//! - Heartbeat tracking (last activity, auth timeout)
//! - Subscription management
//! - Notification delivery
//! - Graceful shutdown coordination
//!
//! ## Heartbeat Design
//!
//! Liveness is driven by the **client SDK**, not the server:
//! - the KalamDB SDK sends a WebSocket `Ping` frame every `keepalive_interval` seconds
//! - The server handler calls `update_heartbeat()` on every incoming frame (Ping, Pong, Text)
//! - The background checker only scans for *timed-out* connections — it never initiates pings
//!
//! Benefits over server-driven pings:
//! - No thundering-herd: each client pings on its own schedule, naturally staggered
//! - Dead TCP detected at the client (write failure) rather than waiting for timeout
//! - O(N) atomic reads per tick — no mpsc events, no synchronised wakeups

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

use dashmap::{mapref::entry::Entry, DashMap};
#[cfg(any(test, feature = "test-helpers"))]
use kalamdb_commons::WireNotification;
use kalamdb_commons::{
    models::{rows::Row, ConnectionId, ConnectionInfo, LiveQueryId, TableId, UserId},
    NodeId,
};
use kalamdb_system::{LiveQuery, LiveQueryStatus};
use log::{debug, info, warn};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::super::models::{
    ConnectionEvent, ConnectionRegistration, ConnectionState, LiveRoute, SharedConnectionState,
    SubscriptionHandle, EVENT_CHANNEL_CAPACITY, NOTIFICATION_CHANNEL_CAPACITY,
};
use crate::{replay_log::ReplayLog, IndexedSubscriberRelation};

/// Connections Manager
///
/// Responsibilities:
/// - Connection lifecycle (register, unregister, heartbeat check)
/// - Authentication state management
/// - Maintaining indices for efficient lookups
/// - Background heartbeat checker
///
/// Used by both:
/// - WebSocket handlers for live queries
/// - HTTP handlers for topic consumer long polling
///
/// NOTE: Subscription management is delegated to LiveQueryManager and TopicConsumerManager.
/// The manager only maintains indices for notification routing.
pub struct ConnectionsManager {
    // === Primary Storage ===
    /// All active connections: ConnectionId → SharedConnectionState
    connections: DashMap<ConnectionId, SharedConnectionState>,
    /// Active non-loopback connections grouped by their securely extracted client IP.
    connections_by_ip: DashMap<ConnectionInfo, usize>,

    // === Secondary Indices (for efficient lookups) ===
    /// The outer shard protects the small set of devices for each user/table.
    /// Avoid allocating another per-CPU shard array for every pair.
    user_table_subscriptions: DashMap<(UserId, TableId), HashMap<LiveQueryId, SubscriptionHandle>>,
    /// RLS-derived exact-key index for shared-table subscriptions.
    shared_subscribers: IndexedSubscriberRelation,

    // === Configuration ===
    /// Node identifier for this server
    pub node_id: NodeId,
    /// Client heartbeat timeout
    client_timeout: Duration,
    /// Authentication timeout
    auth_timeout: Duration,
    /// Heartbeat check interval
    heartbeat_interval: Duration,
    /// Maximum concurrent connections allowed (DoS protection)
    max_connections: usize,
    /// Maximum concurrent connections from one IP; None disables the per-IP limit.
    max_connections_per_ip: Option<usize>,

    // === Shutdown Coordination ===
    shutdown_token: CancellationToken,
    is_shutting_down: AtomicBool,

    // === Metrics ===
    total_connections: AtomicUsize,
    peak_connections: AtomicUsize,
    total_subscriptions: AtomicUsize,
    peak_subscriptions: AtomicUsize,

    /// Shared resume log for tables that have had a live subscriber.
    replay: ReplayLog,
}

impl ConnectionsManager {
    /// Release retained DashMap bucket capacity when the registry is idle, or
    /// when live maps have grown far past their current occupancy.
    pub fn trim_idle_capacity(&self) {
        if self.connection_count() == 0 && self.subscription_count() == 0 {
            self.connections.shrink_to_fit();
            self.connections_by_ip.shrink_to_fit();
            self.user_table_subscriptions.shrink_to_fit();
            self.shared_subscribers.shrink_to_fit();
            return;
        }

        shrink_dashmap_if_sparse(&self.connections);
        shrink_dashmap_if_sparse(&self.connections_by_ip);
        shrink_dashmap_if_sparse(&self.user_table_subscriptions);
        self.shared_subscribers.shrink_if_sparse();
    }

    /// Default maximum connections (100,000 concurrent connections)
    pub const DEFAULT_MAX_CONNECTIONS: usize = 100_000;

    /// Create a new connections manager and start the background heartbeat checker
    pub fn new(
        node_id: NodeId,
        client_timeout: Duration,
        auth_timeout: Duration,
        heartbeat_interval: Duration,
    ) -> Arc<Self> {
        Self::with_max_connections(
            node_id,
            client_timeout,
            auth_timeout,
            heartbeat_interval,
            Self::DEFAULT_MAX_CONNECTIONS,
        )
    }

    /// Create a new connections manager with a custom max connections limit
    pub fn with_max_connections(
        node_id: NodeId,
        client_timeout: Duration,
        auth_timeout: Duration,
        heartbeat_interval: Duration,
        max_connections: usize,
    ) -> Arc<Self> {
        Self::with_connection_limits(
            node_id,
            client_timeout,
            auth_timeout,
            heartbeat_interval,
            max_connections,
            None,
        )
    }

    /// Create a new connections manager with global and optional per-IP limits.
    pub fn with_connection_limits(
        node_id: NodeId,
        client_timeout: Duration,
        auth_timeout: Duration,
        heartbeat_interval: Duration,
        max_connections: usize,
        max_connections_per_ip: Option<usize>,
    ) -> Arc<Self> {
        let shutdown_token = CancellationToken::new();

        let registry = Arc::new(Self {
            connections: DashMap::new(),
            connections_by_ip: DashMap::new(),
            user_table_subscriptions: DashMap::new(),
            shared_subscribers: IndexedSubscriberRelation::default(),
            node_id,
            client_timeout,
            auth_timeout,
            heartbeat_interval,
            max_connections,
            max_connections_per_ip,
            shutdown_token,
            is_shutting_down: AtomicBool::new(false),
            total_connections: AtomicUsize::new(0),
            peak_connections: AtomicUsize::new(0),
            total_subscriptions: AtomicUsize::new(0),
            peak_subscriptions: AtomicUsize::new(0),
            replay: ReplayLog::new(),
        });

        // Start background heartbeat checker
        let registry_clone = registry.clone();
        tokio::spawn(async move {
            registry_clone.run_heartbeat_checker().await;
        });

        debug!(
            "ConnectionsManager initialized (node={}, client_timeout={}s, auth_timeout={}s)",
            registry.node_id,
            client_timeout.as_secs(),
            auth_timeout.as_secs()
        );

        registry
    }

    // ==================== Connection Lifecycle ====================

    /// Register a new connection (called immediately when WebSocket opens)
    ///
    /// Returns `ConnectionRegistration` containing:
    /// - `SharedConnectionState` - hold this for direct access to connection state
    /// - `event_rx` - control events (ping, timeout, shutdown)
    /// - `notification_rx` - live query notifications
    ///
    /// Returns None if server is shutting down or max connections reached.
    pub fn register_connection(
        &self,
        connection_id: ConnectionId,
        client_ip: ConnectionInfo,
    ) -> Option<ConnectionRegistration> {
        if self.is_shutting_down.load(Ordering::Acquire) {
            warn!("Rejecting new connection during shutdown: {}", connection_id);
            return None;
        }

        if !self.try_reserve_connection_slot() {
            warn!(
                "Rejecting connection {}: max connections ({}) reached",
                connection_id, self.max_connections
            );
            return None;
        }

        if !self.try_reserve_ip_slot(&client_ip) {
            self.release_connection_slot();
            warn!(
                "Rejecting connection {}: max connections per IP ({}) reached",
                connection_id,
                self.max_connections_per_ip.unwrap_or_default()
            );
            return None;
        }

        // Use bounded channels for backpressure and memory control
        let (event_tx, event_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let (notification_tx, notification_rx) = mpsc::channel(NOTIFICATION_CHANNEL_CAPACITY);

        let state = ConnectionState::new(
            connection_id.clone(),
            client_ip.clone(),
            notification_tx,
            event_tx,
        );

        let shared_state = Arc::new(state);
        match self.connections.entry(connection_id.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(Arc::clone(&shared_state));
            },
            Entry::Occupied(_) => {
                self.release_ip_slot(&client_ip);
                self.release_connection_slot();
                warn!("Rejecting duplicate connection id: {}", connection_id);
                return None;
            },
        }

        Some(ConnectionRegistration {
            connection_id,
            state: shared_state,
            notification_rx,
            event_rx,
        })
    }

    fn try_reserve_connection_slot(&self) -> bool {
        let mut current = self.total_connections.load(Ordering::Acquire);
        loop {
            if current >= self.max_connections {
                return false;
            }

            match self.total_connections.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    self.peak_connections.fetch_max(current + 1, Ordering::AcqRel);
                    return true;
                },
                Err(observed) => current = observed,
            }
        }
    }

    fn release_connection_slot(&self) {
        #[allow(deprecated)]
        if self
            .total_connections
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| current.checked_sub(1))
            .is_err()
        {
            warn!("Connection count release requested while count was already zero");
        }
    }

    fn try_reserve_ip_slot(&self, client_ip: &ConnectionInfo) -> bool {
        let Some(max_connections) = self.max_connections_per_ip else {
            return true;
        };
        if client_ip.is_localhost() {
            return true;
        }

        match self.connections_by_ip.entry(client_ip.clone()) {
            Entry::Vacant(entry) => {
                if max_connections == 0 {
                    false
                } else {
                    entry.insert(1);
                    true
                }
            },
            Entry::Occupied(mut entry) => {
                if *entry.get() >= max_connections {
                    false
                } else {
                    *entry.get_mut() += 1;
                    true
                }
            },
        }
    }

    fn release_ip_slot(&self, client_ip: &ConnectionInfo) {
        if self.max_connections_per_ip.is_none() || client_ip.is_localhost() {
            return;
        }

        if let Entry::Occupied(mut entry) = self.connections_by_ip.entry(client_ip.clone()) {
            if *entry.get() <= 1 {
                entry.remove();
            } else {
                *entry.get_mut() -= 1;
            }
        }
    }

    /// Unregister a connection and all its subscriptions
    ///
    /// Returns the list of removed LiveQueryIds for cleanup.
    pub fn unregister_connection(&self, connection_id: &ConnectionId) -> Vec<LiveQueryId> {
        debug!("unregister_connection: starting cleanup for connection {}", connection_id);
        let removed_live_ids =
            if let Some((_, shared_state)) = self.connections.remove(connection_id) {
                self.release_connection_slot();
                if let Some(client_ip) = shared_state.client_ip() {
                    self.release_ip_slot(client_ip);
                }

                // Drain once, then touch only the index that owns each subscription.
                // This avoids a read pass plus a write pass and removes two needless
                // DashMap lookups per subscription during reconnect cleanup.
                let subscriptions = shared_state.collect_subscription_info(|sub| {
                    (sub.live_id.clone(), sub.table_id.clone(), sub.is_shared)
                });

                for (live_id, table_id, is_shared) in &subscriptions {
                    if *is_shared {
                        self.shared_subscribers.unindex(live_id);
                    } else if let Some(user_id) = shared_state.user_id() {
                        self.remove_user_handle(user_id, live_id, table_id);
                    }
                }

                let sub_count = subscriptions.len();
                if sub_count > 0 {
                    self.total_subscriptions.fetch_sub(sub_count, Ordering::AcqRel);
                }

                subscriptions.into_iter().map(|(live_id, _, _)| live_id).collect()
            } else {
                Vec::new()
            };

        if !removed_live_ids.is_empty() {
            debug!(
                "Connection unregistered: {} (removed {} subscriptions)",
                connection_id,
                removed_live_ids.len()
            );
        }

        removed_live_ids
    }

    // ==================== Subscription Index Management ====================
    // NOTE: Actual subscription storage is in ConnectionState.subscriptions
    // These methods maintain secondary indices for efficient notification routing

    /// Add subscription to user_table_subscriptions index (called by LiveQueryManager after adding
    /// to ConnectionState)
    ///
    /// Uses lightweight SubscriptionHandle for the index instead of cloning full state.
    pub fn index_subscription(
        &self,
        user_id: &UserId,
        _connection_id: &ConnectionId,
        live_id: LiveQueryId,
        table_id: TableId,
        handle: SubscriptionHandle,
    ) {
        log::debug!(
            "ConnectionsManager::index_subscription: user={}, table={}, live_id={}",
            user_id,
            table_id,
            live_id
        );
        let previous = self
            .user_table_subscriptions
            .entry((user_id.clone(), table_id))
            .or_default()
            .insert(live_id, handle);
        if previous.is_none() {
            let count = self.total_subscriptions.fetch_add(1, Ordering::AcqRel) + 1;
            self.peak_subscriptions.fetch_max(count, Ordering::AcqRel);
        }
    }

    /// Index a shared-table subscription by its bound live route.
    ///
    /// Broadcast routes see every change on the table. Keyed routes are looked up by
    /// the changed row's equality columns. Deny routes are not stored in the lookup
    /// index and never become candidates.
    pub fn index_shared_subscription(
        &self,
        live_id: LiveQueryId,
        table_id: TableId,
        route: &LiveRoute,
        handle: SubscriptionHandle,
    ) {
        log::debug!(
            "ConnectionsManager::index_shared_subscription: table={}, live_id={}",
            table_id,
            live_id
        );
        self.shared_subscribers.index(table_id, live_id, route, handle);

        let count = self.total_subscriptions.fetch_add(1, Ordering::AcqRel) + 1;
        self.peak_subscriptions.fetch_max(count, Ordering::AcqRel);
    }

    /// Remove subscription from indices (called by LiveQueryManager after removing from
    /// ConnectionState)
    pub fn unindex_subscription(
        &self,
        user_id: &UserId,
        live_id: &LiveQueryId,
        table_id: &TableId,
    ) {
        if let Some(handle) = self.remove_user_handle(user_id, live_id, table_id) {
            if let Some(flow) = handle.flow_control {
                flow.release_buffer();
            }
            self.total_subscriptions.fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn remove_user_handle(
        &self,
        user_id: &UserId,
        live_id: &LiveQueryId,
        table_id: &TableId,
    ) -> Option<SubscriptionHandle> {
        // Registration cannot race the empty check and lose a newly added device.
        let key = (user_id.clone(), table_id.clone());
        let Entry::Occupied(mut bucket) = self.user_table_subscriptions.entry(key) else {
            return None;
        };
        let removed = bucket.get_mut().remove(live_id);
        if bucket.get().is_empty() {
            bucket.remove();
        }
        removed
    }

    /// Remove shared table subscription from indices
    pub fn unindex_shared_subscription(&self, live_id: &LiveQueryId) {
        self.shared_subscribers.unindex(live_id);

        self.total_subscriptions.fetch_sub(1, Ordering::AcqRel);
    }

    // ==================== Query Methods ====================

    /// Get shared connection state by ID (rarely needed - handlers should hold their own reference)
    pub fn get_connection(&self, connection_id: &ConnectionId) -> Option<SharedConnectionState> {
        self.connections.get(connection_id).map(|c| c.clone())
    }

    /// Check if any subscriptions exist for a (user, table) pair
    pub fn has_subscriptions(&self, user_id: &UserId, table_id: &TableId) -> bool {
        self.user_table_subscriptions.contains_key(&(user_id.clone(), table_id.clone()))
    }

    /// Check if any shared table subscriptions exist for a table
    pub(crate) fn replay(&self) -> &ReplayLog {
        &self.replay
    }

    pub fn user_subscription_handle(
        &self,
        user_id: &UserId,
        table_id: &TableId,
        live_id: &LiveQueryId,
    ) -> Option<SubscriptionHandle> {
        // Client subscription ids are reused across devices and connections.
        // The full live id keeps replay on the socket that requested it.
        self.user_table_subscriptions
            .get(&(user_id.clone(), table_id.clone()))?
            .value()
            .get(live_id)
            .cloned()
    }

    pub fn shared_subscription_handle(
        &self,
        table_id: &TableId,
        live_id: &LiveQueryId,
    ) -> Option<SubscriptionHandle> {
        self.shared_subscribers.handle_for_subscription(table_id, live_id)
    }

    pub fn shared_handles_for_table(&self, table_id: &TableId) -> Vec<SubscriptionHandle> {
        self.shared_subscribers.handles_for_table(table_id)
    }

    pub fn has_shared_subscriptions(&self, table_id: &TableId) -> bool {
        self.shared_subscribers.has_subscriptions(table_id)
    }

    #[cfg(test)]
    pub(crate) fn shared_index_is_empty(&self) -> bool {
        self.shared_subscribers.is_empty()
    }

    /// Snapshot the handles under the shard guard, then release it before fanout.
    pub(crate) fn get_subscriptions_for_table(
        &self,
        user_id: &UserId,
        table_id: &TableId,
    ) -> Vec<SubscriptionHandle> {
        self.user_table_subscriptions
            .get(&(user_id.clone(), table_id.clone()))
            .map(|handles| handles.value().values().cloned().collect())
            .unwrap_or_default()
    }

    /// Get RLS-indexed shared-table candidates for a changed row.
    #[inline]
    pub fn get_shared_subscription_candidates(
        &self,
        table_id: &TableId,
        new_row: &Row,
        old_row: Option<&Row>,
    ) -> Vec<SubscriptionHandle> {
        self.shared_subscribers.candidates(table_id, new_row, old_row)
    }

    /// Send a notification directly to all authenticated connections for a user.
    ///
    /// This bypasses subscription indexing and is intended only for transport-layer
    /// tests that need to exercise the connection notification channel itself.
    #[cfg(any(test, feature = "test-helpers"))]
    pub fn notify_connections_for_user(
        &self,
        user_id: &UserId,
        notification: WireNotification,
    ) -> bool {
        let notification = Arc::new(notification);
        let mut sent = false;

        for state in self.connections.iter() {
            if state.user_id() == Some(user_id)
                && state.notification_tx.try_send(Arc::clone(&notification)).is_ok()
            {
                sent = true;
            }
        }

        sent
    }

    // ==================== Shutdown ====================

    /// Initiate graceful shutdown of all connections
    pub async fn shutdown(&self, timeout: Duration) {
        let count = self.total_connections.load(Ordering::Acquire);
        info!("Initiating WebSocket shutdown with {} active connections", count);

        self.is_shutting_down.store(true, Ordering::Release);

        // Send shutdown event to all connections
        let mut force_unregister = Vec::new();
        for entry in self.connections.iter() {
            let conn_id = entry.key().clone();
            let state = entry.value();
            match state.event_tx.try_send(ConnectionEvent::Shutdown) {
                Ok(_) => {},
                Err(mpsc::error::TrySendError::Full(_))
                | Err(mpsc::error::TrySendError::Closed(_)) => {
                    // Handler is likely stalled or gone; unregister immediately so shutdown doesn't
                    // wait forever.
                    force_unregister.push(conn_id);
                },
            }
        }

        for conn_id in force_unregister {
            self.unregister_connection(&conn_id);
        }

        if timeout.is_zero() {
            let remaining = self.total_connections.load(Ordering::Acquire);
            if remaining > 0 {
                warn!("Force closing {} connections without graceful wait", remaining);
                self.connections.clear();
                self.connections_by_ip.clear();
                self.user_table_subscriptions.clear();
                self.shared_subscribers.clear();
                self.total_connections.store(0, Ordering::Release);
                self.total_subscriptions.store(0, Ordering::Release);
            }

            self.shutdown_token.cancel();
            info!("WebSocket shutdown complete");
            return;
        }

        // Wait for connections to close with timeout
        let deadline = Instant::now() + timeout;
        while self.total_connections.load(Ordering::Acquire) > 0 && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let remaining = self.total_connections.load(Ordering::Acquire);
        if remaining > 0 {
            warn!("Force closing {} connections after timeout", remaining);
            self.connections.clear();
            self.connections_by_ip.clear();
            self.user_table_subscriptions.clear();
            self.shared_subscribers.clear();
            self.total_connections.store(0, Ordering::Release);
            self.total_subscriptions.store(0, Ordering::Release);
        }

        self.shutdown_token.cancel();
        info!("WebSocket shutdown complete");
    }

    /// Check if shutdown is in progress
    pub fn is_shutting_down(&self) -> bool {
        self.is_shutting_down.load(Ordering::Acquire)
    }

    // ==================== Metrics ====================

    pub fn connection_count(&self) -> usize {
        self.total_connections.load(Ordering::Acquire)
    }

    pub fn peak_connection_count(&self) -> usize {
        self.peak_connections.load(Ordering::Acquire)
    }

    pub fn subscription_count(&self) -> usize {
        self.total_subscriptions.load(Ordering::Acquire)
    }

    pub fn peak_subscription_count(&self) -> usize {
        self.peak_subscriptions.load(Ordering::Acquire)
    }

    pub fn max_connection_limit(&self) -> usize {
        self.max_connections
    }

    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// Snapshot active subscriptions into live-query rows backed by in-memory state.
    pub fn snapshot_live_queries(&self, node_id: NodeId) -> Vec<LiveQuery> {
        let mut live_queries = Vec::with_capacity(self.subscription_count());

        for entry in self.connections.iter() {
            let state = entry.value();
            let Some(user_id) = state.user_id().cloned() else {
                continue;
            };

            let connection_id = state.connection_id().as_str().to_string();
            let last_ping_at = state.last_heartbeat_ms() as i64;

            state.for_each_subscription(|subscription_id, subscription| {
                let runtime_metadata = &subscription.runtime_metadata;
                live_queries.push(LiveQuery {
                    live_id: subscription.live_id.clone(),
                    connection_id: connection_id.clone(),
                    subscription_id: subscription_id.to_string(),
                    namespace_id: subscription.table_id.namespace_id().clone(),
                    table_name: subscription.table_id.table_name().clone(),
                    user_id: user_id.clone(),
                    query: runtime_metadata.query().to_string(),
                    options: runtime_metadata
                        .options_json()
                        .and_then(|s| serde_json::from_str(s).ok()),
                    status: LiveQueryStatus::Active,
                    created_at: runtime_metadata.created_at_ms(),
                    last_update: runtime_metadata.last_update_ms(),
                    last_ping_at,
                    changes: runtime_metadata.changes(),
                    node_id,
                });
            });
        }

        live_queries.sort_by_key(|left| left.live_id.to_string());
        live_queries
    }

    // ==================== Background Tasks ====================

    async fn run_heartbeat_checker(self: Arc<Self>) {
        let mut interval = tokio::time::interval(self.heartbeat_interval);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;
                _ = self.shutdown_token.cancelled() => {
                    debug!("Heartbeat checker shutting down");
                    break;
                }
                _ = interval.tick() => {
                    self.check_all_connections();
                }
            }
        }
    }

    fn check_all_connections(&self) {
        let now = Instant::now();
        let client_timeout_ms = self.client_timeout.as_millis() as u64;
        let mut force_unregister = Vec::new();

        for entry in self.connections.iter() {
            let conn_id = entry.key();
            let state = entry.value();

            // Check auth timeout (only if auth hasn't started)
            if !state.is_authenticated()
                && !state.auth_started()
                && now.duration_since(state.connected_at()) > self.auth_timeout
            {
                debug!("Auth timeout for connection: {}", conn_id);
                match state.event_tx.try_send(ConnectionEvent::AuthTimeout) {
                    Ok(_) => {},
                    Err(mpsc::error::TrySendError::Full(_))
                    | Err(mpsc::error::TrySendError::Closed(_)) => {
                        force_unregister.push(conn_id.clone());
                    },
                }
                continue;
            }

            // Check heartbeat timeout using lock-free atomic read.
            // Clients send their own Ping frames periodically which
            // reset this timestamp, so the server never needs to initiate pings.
            // This check is the last line of defence for crashed / misbehaving clients.
            let ms_since = state.millis_since_heartbeat();
            if ms_since > client_timeout_ms {
                debug!(
                    "Heartbeat timeout for connection: {} ({}ms since last activity)",
                    conn_id, ms_since
                );
                match state.event_tx.try_send(ConnectionEvent::HeartbeatTimeout) {
                    Ok(_) => {},
                    Err(mpsc::error::TrySendError::Full(_))
                    | Err(mpsc::error::TrySendError::Closed(_)) => {
                        force_unregister.push(conn_id.clone());
                    },
                }
            }
        }

        for conn_id in force_unregister {
            self.unregister_connection(&conn_id);
        }

        self.trim_idle_capacity();
    }
}

fn shrink_dashmap_if_sparse<K, V>(map: &DashMap<K, V>)
where
    K: Eq + std::hash::Hash,
{
    let len = map.len();
    if map.capacity() > len.saturating_mul(4).max(64) {
        map.shrink_to_fit();
    }
}

impl Drop for ConnectionsManager {
    fn drop(&mut self) {
        self.shutdown_token.cancel();
        debug!("ConnectionsManager dropped");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notify_shared_table_for_test(
        registry: &ConnectionsManager,
        table_id: &TableId,
        notification: WireNotification,
    ) {
        let row = Row::new(Default::default());
        let handles = registry.get_shared_subscription_candidates(table_id, &row, None);
        let notification = Arc::new(notification);
        for handle in handles {
            if let Err(e) = handle.notification_tx.try_send(Arc::clone(&notification)) {
                if matches!(e, mpsc::error::TrySendError::Full(_)) {
                    warn!("Notification channel full, dropping");
                }
            }
        }
    }

    fn notify_table_for_user_for_test(
        registry: &ConnectionsManager,
        user_id: &UserId,
        table_id: &TableId,
        notification: WireNotification,
    ) {
        let handles = registry.get_subscriptions_for_table(user_id, table_id);
        let notification = Arc::new(notification);
        for handle in handles {
            if let Err(e) = handle.notification_tx.try_send(Arc::clone(&notification)) {
                if matches!(e, mpsc::error::TrySendError::Full(_)) {
                    warn!("Notification channel full for {}, dropping", handle.subscription_id);
                }
            }
        }
    }

    fn create_test_registry() -> Arc<ConnectionsManager> {
        ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(10),
            Duration::from_secs(3),
            Duration::from_secs(5),
        )
    }

    #[tokio::test]
    async fn test_register_unregister_connection() {
        let registry = create_test_registry();
        let conn_id = ConnectionId::new("conn1");

        let reg = registry.register_connection(
            conn_id.clone(),
            ConnectionInfo::new(Some("127.0.0.1".to_string())),
        );
        assert!(reg.is_some());
        assert_eq!(registry.connection_count(), 1);
        assert_eq!(registry.peak_connection_count(), 1);

        registry.unregister_connection(&conn_id);
        assert_eq!(registry.connection_count(), 0);
        assert_eq!(registry.peak_connection_count(), 1);
    }

    #[tokio::test]
    async fn test_trim_idle_capacity_after_last_connection_removed() {
        let registry = create_test_registry();
        let conn_id = ConnectionId::new("trim_idle_conn");

        registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .unwrap();
        registry.unregister_connection(&conn_id);

        registry.trim_idle_capacity();

        assert_eq!(registry.connection_count(), 0);
        assert_eq!(registry.subscription_count(), 0);
    }

    #[tokio::test]
    async fn test_authentication_flow() {
        let registry = create_test_registry();
        let conn_id = ConnectionId::new("conn1");
        let user_id = UserId::new("user1");

        let reg = registry.register_connection(conn_id.clone(), ConnectionInfo::new(None));
        assert!(reg.is_some());
        let reg = reg.unwrap();

        {
            let state = &reg.state;
            assert!(!state.is_authenticated());
            state.mark_auth_started();
            state.mark_authenticated(user_id.clone(), kalamdb_commons::Role::User);
        }

        let state = &reg.state;
        assert!(state.is_authenticated());
        assert_eq!(state.user_id(), Some(&user_id));
    }

    #[tokio::test]
    async fn test_reject_during_shutdown() {
        let registry = create_test_registry();

        registry.is_shutting_down.store(true, Ordering::Release);

        let reg =
            registry.register_connection(ConnectionId::new("conn1"), ConnectionInfo::new(None));
        assert!(reg.is_none());
    }

    #[tokio::test]
    async fn test_heartbeat_timeout_sends_event() {
        // Use a very short client timeout so we don't have to sleep long
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_millis(50), // client_timeout
            Duration::from_secs(60),   // auth_timeout (long, not under test)
            Duration::from_secs(5),    // heartbeat_interval (unused – we call check manually)
        );

        let conn_id = ConnectionId::new("timeout_conn");
        let mut reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .expect("should register");

        // Mark authenticated so auth-timeout path is skipped
        {
            reg.state.mark_auth_started();
            reg.state.mark_authenticated(UserId::new("u1"), kalamdb_commons::Role::User);
        }

        // Wait longer than client_timeout
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Run the checker – should detect the stale connection
        registry.check_all_connections();

        // The event channel should contain a HeartbeatTimeout
        let event = reg.event_rx.try_recv();
        assert!(
            matches!(event, Ok(ConnectionEvent::HeartbeatTimeout)),
            "expected HeartbeatTimeout, got {:?}",
            event
        );
    }

    #[tokio::test]
    async fn test_heartbeat_refresh_prevents_timeout() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_millis(100), // client_timeout
            Duration::from_secs(60),
            Duration::from_secs(5),
        );

        let conn_id = ConnectionId::new("alive_conn");
        let mut reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .expect("should register");

        // Mark authenticated
        {
            reg.state.mark_auth_started();
            reg.state.mark_authenticated(UserId::new("u2"), kalamdb_commons::Role::User);
        }

        // Simulate client activity before the timeout fires
        tokio::time::sleep(Duration::from_millis(60)).await;
        reg.state.update_heartbeat();

        // Wait a bit more (total elapsed > 100ms from registration but < 100ms from refresh)
        tokio::time::sleep(Duration::from_millis(60)).await;

        registry.check_all_connections();

        // Channel should be empty — heartbeat was refreshed
        let event = reg.event_rx.try_recv();
        assert!(
            event.is_err(),
            "expected no timeout event after heartbeat refresh, got {:?}",
            event
        );
    }

    #[tokio::test]
    async fn test_auth_timeout_for_unauthenticated() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(60),   // client_timeout (long)
            Duration::from_millis(50), // auth_timeout (short)
            Duration::from_secs(5),
        );

        let conn_id = ConnectionId::new("noauth");
        let mut reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .expect("should register");
        // Don't mark auth_started or authenticated

        tokio::time::sleep(Duration::from_millis(80)).await;

        registry.check_all_connections();

        let event = reg.event_rx.try_recv();
        assert!(
            matches!(event, Ok(ConnectionEvent::AuthTimeout)),
            "expected AuthTimeout, got {:?}",
            event
        );
    }

    #[tokio::test]
    async fn test_force_unregister_on_full_channel() {
        // Create manager with very short timeout
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_millis(50),
            Duration::from_secs(60),
            Duration::from_secs(5),
        );

        let conn_id = ConnectionId::new("full_chan");
        let reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .expect("should register");

        // Mark authenticated
        {
            reg.state.mark_auth_started();
            reg.state.mark_authenticated(UserId::new("u3"), kalamdb_commons::Role::User);
        }

        // Fill the event channel to capacity
        for _ in 0..EVENT_CHANNEL_CAPACITY {
            let _ = reg.state.event_tx.try_send(ConnectionEvent::Shutdown);
        }

        // Wait for heartbeat timeout
        tokio::time::sleep(Duration::from_millis(80)).await;

        assert_eq!(registry.connection_count(), 1);
        registry.check_all_connections();

        // Connection should be force-unregistered since the channel was full
        assert_eq!(
            registry.connection_count(),
            0,
            "connection should be force-unregistered when event channel is full"
        );
    }

    #[tokio::test]
    async fn test_shutdown_zero_timeout_force_closes_connections() {
        let registry = ConnectionsManager::new(
            NodeId::new(1),
            Duration::from_secs(60),
            Duration::from_secs(60),
            Duration::from_secs(5),
        );

        let conn_id = ConnectionId::new("shutdown_now");
        let reg = registry
            .register_connection(conn_id, ConnectionInfo::new(None))
            .expect("should register");

        reg.state.mark_auth_started();
        reg.state
            .mark_authenticated(UserId::new("shutdown-user"), kalamdb_commons::Role::User);

        assert_eq!(registry.connection_count(), 1);

        registry.shutdown(Duration::ZERO).await;

        assert_eq!(registry.connection_count(), 0);
        assert!(registry.is_shutting_down());
    }

    // ==================== Shared Table Subscription Tests ====================

    use kalamdb_commons::models::{SchemaId, TableName};

    use super::super::super::models::{SubscriptionFlowControl, SubscriptionRuntimeMetadata};

    /// Helper: create a SubscriptionHandle with pre-completed flow control
    fn create_test_handle(
        notification_tx: tokio::sync::mpsc::Sender<Arc<WireNotification>>,
    ) -> SubscriptionHandle {
        let flow_control = Arc::new(SubscriptionFlowControl::new());
        flow_control.mark_initial_complete();
        let runtime_metadata =
            Arc::new(SubscriptionRuntimeMetadata::new("SELECT * FROM shared.test", None, 1));
        SubscriptionHandle {
            subscription_id: Arc::from("test-subscription"),
            filter_expr: None,
            authorization: None,
            projections: None,
            notification_tx,
            event_tx: tokio::sync::mpsc::channel(1).0,
            flow_control: Some(flow_control),
            runtime_metadata,
        }
    }

    fn make_table_id(ns: &str, table: &str) -> TableId {
        TableId::new(SchemaId::from(ns), TableName::from(table))
    }

    fn make_wire_notification(sub_id: &str) -> WireNotification {
        use kalamdb_commons::websocket::SharedChangePayload;
        WireNotification {
            subscription_id: Arc::from(sub_id),
            payload: Arc::new(SharedChangePayload::new(
                kalamdb_commons::websocket::ChangeType::Insert,
                Some(vec![]),
                None,
            )),
        }
    }

    #[tokio::test]
    async fn replay_handle_lookup_is_scoped_to_the_requesting_connection() {
        let registry = create_test_registry();
        let user = UserId::new("same-user");
        let table = make_table_id("app", "messages");
        let connection_a = ConnectionId::new("foreground");
        let connection_b = ConnectionId::new("background");
        let live_a = LiveQueryId::new(user.clone(), connection_a.clone(), "messages");
        let live_b = LiveQueryId::new(user.clone(), connection_b.clone(), "messages");
        let (tx_a, _rx_a) = mpsc::channel(8);
        let (tx_b, _rx_b) = mpsc::channel(8);
        let mut handle_a = create_test_handle(tx_a.clone());
        let mut handle_b = create_test_handle(tx_b.clone());
        handle_a.subscription_id = Arc::from("messages");
        handle_b.subscription_id = Arc::from("messages");
        registry.index_subscription(&user, &connection_a, live_a.clone(), table.clone(), handle_a);
        registry.index_subscription(&user, &connection_b, live_b.clone(), table.clone(), handle_b);

        assert!(registry
            .user_subscription_handle(&user, &table, &live_a)
            .unwrap()
            .notification_tx
            .same_channel(&tx_a));
        assert!(registry
            .user_subscription_handle(&user, &table, &live_b)
            .unwrap()
            .notification_tx
            .same_channel(&tx_b));
        let other = LiveQueryId::new(user.clone(), ConnectionId::new("absent"), "messages");
        assert!(registry.user_subscription_handle(&user, &table, &other).is_none());
        registry.unindex_subscription(&user, &live_a, &table);
        let remaining = registry.get_subscriptions_for_table(&user, &table);
        assert_eq!(remaining.len(), 1);
        assert!(remaining[0].notification_tx.same_channel(&tx_b));
        registry.unindex_subscription(&user, &live_b, &table);
        assert!(!registry.has_subscriptions(&user, &table));
        assert_eq!(registry.subscription_count(), 0);
    }

    #[tokio::test]
    async fn concurrent_device_churn_preserves_the_remaining_user_route() {
        let registry = create_test_registry();
        let user = UserId::new("alice");
        let table = make_table_id("app", "notes");
        let (tx, _rx) = mpsc::channel(1);
        let handle = create_test_handle(tx);
        // Race last-device removal against another device joining the same scope.
        std::thread::scope(|scope| {
            for device in 0..8 {
                let registry = Arc::clone(&registry);
                let user = user.clone();
                let table = table.clone();
                let handle = handle.clone();
                scope.spawn(move || {
                    let conn = ConnectionId::new(format!("device-{device}"));
                    let id = LiveQueryId::new(user.clone(), conn.clone(), "notes");
                    for _ in 0..256 {
                        registry.index_subscription(
                            &user,
                            &conn,
                            id.clone(),
                            table.clone(),
                            handle.clone(),
                        );
                        assert!(registry.user_subscription_handle(&user, &table, &id).is_some());
                        registry.unindex_subscription(&user, &id, &table);
                    }
                    if device == 0 {
                        registry.index_subscription(&user, &conn, id, table, handle);
                    }
                });
            }
        });
        assert_eq!(registry.subscription_count(), 1);
        let id = LiveQueryId::new(user.clone(), ConnectionId::new("device-0"), "notes");
        assert!(registry.user_subscription_handle(&user, &table, &id).is_some());
        registry.unindex_subscription(&user, &id, &table);
        assert!(!registry.has_subscriptions(&user, &table));
        assert_eq!(registry.subscription_count(), 0);
    }

    #[tokio::test]
    async fn test_shared_subscription_index_and_unindex() {
        let registry = create_test_registry();
        let conn_id = ConnectionId::new("sc1");
        let table_id = make_table_id("shared", "products");
        let live_id = LiveQueryId::new(UserId::new("u1"), conn_id.clone(), "sub1".to_string());

        let reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .unwrap();
        let (tx, _rx) = mpsc::channel(64);
        let handle = create_test_handle(tx);

        // Index a shared subscription
        registry.index_shared_subscription(
            live_id.clone(),
            table_id.clone(),
            &LiveRoute::Broadcast,
            handle,
        );

        assert_eq!(registry.subscription_count(), 1);
        assert_eq!(registry.peak_subscription_count(), 1);
        assert!(registry.has_shared_subscriptions(&table_id));
        assert!(!registry.has_subscriptions(&UserId::new("u1"), &table_id));

        let row = Row::new(Default::default());
        let subs = registry.get_shared_subscription_candidates(&table_id, &row, None);
        assert_eq!(subs.len(), 1);

        // Unindex
        registry.unindex_shared_subscription(&live_id);
        assert_eq!(registry.subscription_count(), 0);
        assert_eq!(registry.peak_subscription_count(), 1);
        assert!(!registry.has_shared_subscriptions(&table_id));
        assert!(
            registry.shared_index_is_empty(),
            "unsubscribe must drop shared routing DashMaps, not leave empty table buckets"
        );

        let subs_after = registry.get_shared_subscription_candidates(&table_id, &row, None);
        assert!(subs_after.is_empty());

        drop(reg);
    }

    #[tokio::test]
    async fn keyed_shared_unsubscribe_drops_conversation_lookup_buckets() {
        use std::collections::HashSet;

        use datafusion_common::ScalarValue;

        let registry = create_test_registry();
        let conn_id = ConnectionId::new("keyed-unsub");
        let table_id = make_table_id("chat", "messages");
        let alice =
            LiveQueryId::new(UserId::new("alice"), conn_id.clone(), "alice-sub".to_string());
        let bob = LiveQueryId::new(UserId::new("bob"), conn_id.clone(), "bob-sub".to_string());
        let _reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .unwrap();
        let (tx_alice, _rx_alice) = mpsc::channel(8);
        let (tx_bob, _rx_bob) = mpsc::channel(8);
        let keyed = |conversation_id: &str| {
            LiveRoute::Keyed(Arc::new(HashSet::from([(
                Arc::from("conversation_id"),
                ScalarValue::Utf8(Some(conversation_id.to_string())),
            )])))
        };

        registry.index_shared_subscription(
            alice.clone(),
            table_id.clone(),
            &keyed("conv-123"),
            create_test_handle(tx_alice),
        );
        registry.index_shared_subscription(
            bob.clone(),
            table_id.clone(),
            &keyed("conv-456"),
            create_test_handle(tx_bob),
        );

        let alice_row = Row::new(std::collections::BTreeMap::from([(
            "conversation_id".to_string(),
            ScalarValue::Utf8(Some("conv-123".to_string())),
        )]));
        assert_eq!(
            registry.get_shared_subscription_candidates(&table_id, &alice_row, None).len(),
            1
        );

        registry.unindex_shared_subscription(&alice);
        assert!(
            registry
                .get_shared_subscription_candidates(&table_id, &alice_row, None)
                .is_empty(),
            "alice's conversation bucket must be gone after unsubscribe"
        );
        assert!(registry.has_shared_subscriptions(&table_id));
        assert!(!registry.shared_index_is_empty());

        registry.unindex_shared_subscription(&bob);
        assert!(!registry.has_shared_subscriptions(&table_id));
        assert!(registry.shared_index_is_empty());
        assert_eq!(registry.subscription_count(), 0);
    }

    #[tokio::test]
    async fn last_user_table_unsubscribe_drops_user_table_dashmap_entry() {
        let registry = create_test_registry();
        let conn_id = ConnectionId::new("user-unsub");
        let user_id = UserId::new("alice");
        let table_id = make_table_id("app", "notes");
        let live_id = LiveQueryId::new(user_id.clone(), conn_id.clone(), "notes-sub".to_string());
        let _reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .unwrap();
        let (tx, _rx) = mpsc::channel(8);
        registry.index_subscription(
            &user_id,
            &conn_id,
            live_id.clone(),
            table_id.clone(),
            create_test_handle(tx),
        );
        assert!(registry.has_subscriptions(&user_id, &table_id));

        registry.unindex_subscription(&user_id, &live_id, &table_id);
        registry.unindex_subscription(&user_id, &live_id, &table_id);

        assert!(!registry.has_subscriptions(&user_id, &table_id));
        assert!(registry.get_subscriptions_for_table(&user_id, &table_id).is_empty());
        assert_eq!(registry.subscription_count(), 0);
    }

    #[tokio::test]
    async fn test_shared_subscription_cleanup_on_disconnect() {
        let registry = create_test_registry();
        let conn_id = ConnectionId::new("sc2");
        let user_id = UserId::new("u2");
        let table_id = make_table_id("shared", "orders");
        let live_id = LiveQueryId::new(user_id.clone(), conn_id.clone(), "sub1".to_string());

        let reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .unwrap();

        // Authenticate connection
        {
            reg.state.mark_auth_started();
            reg.state.mark_authenticated(user_id.clone(), kalamdb_commons::Role::User);
        }

        // Add a shared subscription to ConnectionState.subscriptions.
        let subscription_state = super::super::super::models::SubscriptionState {
            live_id: live_id.clone(),
            table_id: table_id.clone(),
            initial_load: Some(Box::new(super::super::super::models::InitialLoadState {
                cursor: super::super::super::models::LoadCursor::Snapshot {
                    through: None,
                    predicate: None,
                },
                projections: None,
                batch_size: 100,
                current_batch_num: 0,
                flow_control: Arc::new(SubscriptionFlowControl::new()),
            })),
            is_shared: true,
            runtime_metadata: Arc::new(SubscriptionRuntimeMetadata::new(
                "SELECT * FROM shared.orders",
                None,
                1,
            )),
        };
        assert!(reg.state.insert_subscription(Arc::from("sub1"), subscription_state.clone()));
        assert!(
            !reg.state.insert_subscription(Arc::from("sub1"), subscription_state),
            "duplicate subscription IDs must not replace active state or leak counters"
        );
        assert_eq!(reg.state.subscription_count(), 1);

        // A deny-all route has no indexed handle. Its empty result still completes.
        assert!(reg.state.is_loading("sub1"));
        assert_eq!(reg.state.increment_batch_num("sub1"), Some(1));
        assert_eq!(reg.state.complete_initial_load("sub1"), 0);
        assert!(!reg.state.is_loading("sub1"));
        assert!(reg.state.get_subscription("sub1").unwrap().initial_load.is_none());
        assert_eq!(reg.state.increment_batch_num("sub1"), None);
        assert_eq!(reg.state.subscription_count(), 1);

        let (tx, _rx) = mpsc::channel(64);
        registry.index_shared_subscription(
            live_id.clone(),
            table_id.clone(),
            &LiveRoute::Broadcast,
            create_test_handle(tx),
        );

        assert_eq!(registry.subscription_count(), 1);
        assert!(registry.has_shared_subscriptions(&table_id));

        // Unregister connection — should clean up shared subscriptions
        let removed = registry.unregister_connection(&conn_id);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0], live_id);
        assert!(!registry.has_shared_subscriptions(&table_id));
        assert_eq!(registry.subscription_count(), 0);
    }

    #[tokio::test]
    async fn test_shared_subscription_notification_delivery() {
        let registry = create_test_registry();
        let table_id = make_table_id("shared", "chat");
        let subscriber_count = 5;

        let mut receivers = Vec::new();

        for i in 0..subscriber_count {
            let conn_id = ConnectionId::new(format!("conn_{}", i));
            let user_id = UserId::new(format!("user_{}", i));
            let live_id = LiveQueryId::new(user_id, conn_id.clone(), format!("sub_{}", i));

            let _reg = registry
                .register_connection(conn_id.clone(), ConnectionInfo::new(None))
                .unwrap();

            let (tx, rx) = mpsc::channel(64);
            let handle = create_test_handle(tx);

            registry.index_shared_subscription(
                live_id,
                table_id.clone(),
                &LiveRoute::Broadcast,
                handle,
            );

            receivers.push(rx);
        }

        assert_eq!(registry.subscription_count(), subscriber_count);

        // Send a notification to all shared table subscribers
        let notification = make_wire_notification("test");
        notify_shared_table_for_test(&registry, &table_id, notification);

        // All subscribers should receive it
        for rx in &mut receivers {
            let msg = rx.try_recv();
            assert!(msg.is_ok(), "subscriber should have received notification");
        }
    }

    #[tokio::test]
    async fn test_shared_subscription_many_subscribers_performance() {
        // Performance test: verify streaming handles 1000+ subscribers efficiently
        let registry = create_test_registry();
        let table_id = make_table_id("shared", "perf_table");
        let subscriber_count = 1_000;

        let mut receivers = Vec::with_capacity(subscriber_count);

        for i in 0..subscriber_count {
            let conn_id = ConnectionId::new(format!("perf_conn_{}", i));
            let user_id = UserId::new(format!("perf_user_{}", i));
            let live_id = LiveQueryId::new(user_id, conn_id.clone(), format!("perf_sub_{}", i));

            let _reg = registry
                .register_connection(conn_id.clone(), ConnectionInfo::new(None))
                .unwrap();

            let (tx, rx) = mpsc::channel(64);
            let handle = create_test_handle(tx);

            registry.index_shared_subscription(
                live_id,
                table_id.clone(),
                &LiveRoute::Broadcast,
                handle,
            );

            receivers.push(rx);
        }

        assert_eq!(registry.subscription_count(), subscriber_count);

        // Time the notification fan-out
        let row = Row::new(Default::default());
        let handles = registry.get_shared_subscription_candidates(&table_id, &row, None);
        assert_eq!(handles.len(), subscriber_count);

        let notification = make_wire_notification("perf");

        let start = std::time::Instant::now();
        notify_shared_table_for_test(&registry, &table_id, notification);
        let elapsed = start.elapsed();

        // Should complete in well under 100ms for 1000 subscribers
        assert!(
            elapsed < Duration::from_millis(100),
            "Notification fan-out to {} subscribers took {:?}, expected <100ms",
            subscriber_count,
            elapsed
        );

        // Verify all subscribers received the notification
        let mut received = 0;
        for rx in &mut receivers {
            if rx.try_recv().is_ok() {
                received += 1;
            }
        }
        assert_eq!(
            received, subscriber_count,
            "all {} subscribers should receive notification, got {}",
            subscriber_count, received
        );
    }

    #[tokio::test]
    async fn test_shared_subscription_parallel_registration_and_notification() {
        let registry = create_test_registry();
        let table_id = make_table_id("shared", "parallel_changes");
        let subscriber_count = 16;

        let handles: Vec<_> = (0..subscriber_count)
            .map(|i| {
                let registry = Arc::clone(&registry);
                let table_id = table_id.clone();
                tokio::spawn(async move {
                    let conn_id = ConnectionId::new(format!("parallel_conn_{}", i));
                    let user_id = UserId::new(format!("parallel_user_{}", i));
                    registry
                        .register_connection(conn_id.clone(), ConnectionInfo::new(None))
                        .unwrap();
                    let live_id =
                        LiveQueryId::new(user_id, conn_id.clone(), format!("parallel_sub_{}", i));
                    let (tx, rx) = mpsc::channel(64);
                    registry.index_shared_subscription(
                        live_id,
                        table_id,
                        &LiveRoute::Broadcast,
                        create_test_handle(tx),
                    );
                    rx
                })
            })
            .collect();

        let mut receivers = Vec::with_capacity(subscriber_count);
        for handle in handles {
            receivers.push(handle.await.expect("registration task panicked"));
        }

        assert_eq!(
            registry.subscription_count(),
            subscriber_count,
            "expected all parallel subscriptions to register"
        );

        let notification = make_wire_notification("parallel");
        notify_shared_table_for_test(&registry, &table_id, notification);

        for mut rx in receivers {
            let msg = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await;
            assert!(msg.is_ok(), "subscriber should receive notification within timeout");
            assert!(msg.unwrap().is_some(), "subscriber channel closed");
        }
    }

    #[tokio::test]
    async fn test_shared_subscription_mixed_with_user_subscriptions() {
        let registry = create_test_registry();
        let user_id = UserId::new("mixed_user");
        let shared_table = make_table_id("shared", "config");
        let user_table = make_table_id("app", "notes");

        let conn_id = ConnectionId::new("mixed_conn");
        let _reg = registry
            .register_connection(conn_id.clone(), ConnectionInfo::new(None))
            .unwrap();

        // Add a shared subscription
        let shared_live_id =
            LiveQueryId::new(user_id.clone(), conn_id.clone(), "shared_sub".to_string());
        let (tx1, mut rx1) = mpsc::channel(64);
        registry.index_shared_subscription(
            shared_live_id,
            shared_table.clone(),
            &LiveRoute::Broadcast,
            create_test_handle(tx1),
        );

        // Add a user subscription
        let user_live_id =
            LiveQueryId::new(user_id.clone(), conn_id.clone(), "user_sub".to_string());
        let (tx2, mut rx2) = mpsc::channel(64);
        registry.index_subscription(
            &user_id,
            &conn_id,
            user_live_id,
            user_table.clone(),
            create_test_handle(tx2),
        );

        assert_eq!(registry.subscription_count(), 2);

        // Shared table notification should only go to shared subscriber
        let shared_notif = make_wire_notification("shared");
        notify_shared_table_for_test(&registry, &shared_table, shared_notif);
        assert!(rx1.try_recv().is_ok(), "shared subscriber should receive");
        assert!(
            rx2.try_recv().is_err(),
            "user subscriber should NOT receive shared notification"
        );

        // User table notification should only go to user subscriber
        let user_notif = make_wire_notification("user");
        notify_table_for_user_for_test(&registry, &user_id, &user_table, user_notif);
        assert!(
            rx1.try_recv().is_err(),
            "shared subscriber should NOT receive user notification"
        );
        assert!(rx2.try_recv().is_ok(), "user subscriber should receive");
    }

    #[tokio::test]
    async fn test_shared_subscription_empty_table_returns_empty() {
        let registry = create_test_registry();
        let table_id = make_table_id("shared", "nonexistent");

        let row = Row::new(Default::default());
        let subs = registry.get_shared_subscription_candidates(&table_id, &row, None);
        assert!(subs.is_empty());
        assert!(!registry.has_shared_subscriptions(&table_id));
    }
}
