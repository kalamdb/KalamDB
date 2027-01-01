//! Shared WebSocket connection manager for real-time subscriptions.
//!
//! Provides a single WebSocket connection multiplexed across multiple
//! subscriptions. Handles a shared connection handle, subscription registry,
//! event routing, and reconnect behavior.

use std::{
    sync::{Arc, RwLock},
    time::Duration,
};

use tokio::{
    runtime::Handle,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    auth::ResolvedAuth,
    client::network::Network,
    error::{KalamLinkError, Result},
    event_handlers::EventHandlers,
    models::{
        ConnectionOptions, ServerMessage, SubscriptionAckMode, SubscriptionInfo,
        SubscriptionOptions, SubscriptionRequest,
    },
    subscription::SubscriptionDelivery,
    timeouts::KalamLinkTimeouts,
};

mod authenticated_socket;
mod join_feeds;
mod join_routes;
pub(crate) use crate::subscription::JoinRebind;
pub(crate) use join_feeds::JoinFeeds;
mod pending_next_batch;
mod reconnect;
mod registry;
mod routing;
mod subscription_start;
mod sync_entry;
pub(crate) use subscription_start::SubscriptionStart;

use reconnect::connection_task;
pub(crate) use registry::ResumeCache as SharedResumeCache;
use registry::{ConnCmd, ResumeCache, SubscriptionReady};

const DISCONNECT_TIMEOUT: Duration = Duration::from_millis(500);

pub(crate) struct SharedConnection {
    cmd_tx: mpsc::Sender<ConnCmd>,
    connected: watch::Receiver<bool>,
    _task: JoinHandle<()>,
    sync_budget: tokio::sync::Mutex<(tokio::time::Instant, u32)>,
}

#[derive(Clone)]
pub(crate) struct SharedSubscriptionControl {
    runtime: Option<Handle>,
    cmd_tx: mpsc::Sender<ConnCmd>,
}

impl SharedSubscriptionControl {
    fn new(cmd_tx: mpsc::Sender<ConnCmd>) -> Self {
        // Handles can be dropped from a different thread than the socket.
        Self {
            cmd_tx,
            runtime: Handle::try_current().ok(),
        }
    }

    fn release(id: String, generation: u64) -> ConnCmd {
        ConnCmd::Unsubscribe {
            acknowledged: None,
            id,
            generation: Some(generation),
        }
    }

    pub(crate) async fn unsubscribe(&self, id: String, generation: u64) {
        let _ = self.cmd_tx.send(Self::release(id, generation)).await;
    }

    pub(crate) fn try_unsubscribe(&self, id: String, generation: u64) {
        // Drop cannot await capacity. Preserve the generation so delayed
        // cleanup can never close a newer stream that reused this public ID.
        if let Err(mpsc::error::TrySendError::Full(command)) =
            self.cmd_tx.try_send(Self::release(id, generation))
        {
            if let Some(runtime) = &self.runtime {
                let tx = self.cmd_tx.clone();
                runtime.spawn(async move {
                    let _ = tx.send(command).await;
                });
            }
        }
    }

    pub(crate) async fn progress(
        &self,
        id: String,
        generation: u64,
        snapshot_epoch: u64,
        seq_id: crate::VersionId,
        advance_resume: bool,
    ) {
        let _ = self
            .cmd_tx
            .send(ConnCmd::Progress {
                id,
                generation,
                snapshot_epoch,
                seq_id,
                advance_resume,
            })
            .await;
    }

    #[cfg(test)]
    pub(crate) fn test_control() -> Self {
        let (cmd_tx, _cmd_rx) = mpsc::channel::<ConnCmd>(1);
        Self::new(cmd_tx)
    }
}

impl SharedConnection {
    pub async fn connect(
        base_url: String,
        network: Network,
        resolved_auth: Arc<RwLock<ResolvedAuth>>,
        timeouts: KalamLinkTimeouts,
        connection_options: ConnectionOptions,
        event_handlers: EventHandlers,
        resume_cache: Arc<ResumeCache>,
    ) -> Result<Self> {
        let (cmd_tx, cmd_rx) = mpsc::channel::<ConnCmd>(256);
        let (connected_tx, connected) = watch::channel(false);
        let resume_cache_for_task = Arc::clone(&resume_cache);
        let auto_reconnect = connection_options.auto_reconnect;
        // A caller waiting for verified admission must see the first dial's
        // outcome, so it can distinguish denial from a refreshable rejection.
        let verify_first = matches!(&*resolved_auth.read().unwrap(),
            ResolvedAuth::Dynamic(provider) if provider.request_binding());
        let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();

        let join_control = cmd_tx.downgrade();
        let task = tokio::spawn(async move {
            connection_task(
                join_control,
                cmd_rx,
                base_url,
                network,
                resolved_auth,
                timeouts,
                connection_options,
                event_handlers,
                connected_tx,
                ready_tx,
                resume_cache_for_task,
            )
            .await;
        });

        match ready_rx.await {
            Ok(Ok(())) => {},
            Ok(Err(error)) => {
                if !auto_reconnect || verify_first {
                    task.abort();
                    return Err(error);
                }
            },
            Err(_) => {
                task.abort();
                return Err(KalamLinkError::WebSocketError(
                    "Connection task exited before signalling readiness".to_string(),
                ));
            },
        }

        Ok(Self {
            cmd_tx,
            connected,
            _task: task,
            sync_budget: tokio::sync::Mutex::new((tokio::time::Instant::now(), 0)),
        })
    }

    // The server charges all subscriptions against a single 50-frame
    // window. Leave headroom for ordinary traffic. Only sync callers wait,
    // never the reader, heartbeat or unsubscribe loop.
    async fn reserve_sync_frame(&self) {
        let mut budget = self.sync_budget.lock().await;
        let window = Duration::from_secs(1);
        if budget.1 >= 36 {
            tokio::time::sleep_until(budget.0 + window).await;
        }
        if budget.0.elapsed() >= window {
            *budget = (tokio::time::Instant::now(), 0);
        }
        budget.1 += 1;
    }

    pub(crate) async fn start_sync(
        &self,
        subscription: SubscriptionRequest,
        sync_token: Option<String>,
    ) -> Result<(u64, mpsc::Receiver<ServerMessage>)> {
        self.reserve_sync_frame().await;
        let (events, rx) = mpsc::channel(32);
        let (started, result) = oneshot::channel();
        self.cmd_tx
            .send(ConnCmd::StartSync {
                subscription,
                sync_token,
                events,
                started,
            })
            .await
            .map_err(|_| KalamLinkError::Cancelled)?;
        let generation = result.await.map_err(|_| KalamLinkError::Cancelled)??;
        Ok((generation, rx))
    }

    pub(crate) async fn rebind_join(&self, generation: u64, change: JoinRebind) -> Result<()> {
        for _ in 0..change.frame_count() {
            self.reserve_sync_frame().await;
        }
        self.cmd_tx
            .send(ConnCmd::RebindJoin {
                generation,
                change: Box::new(change),
            })
            .await
            .map_err(|_| KalamLinkError::Cancelled)
    }

    pub(crate) async fn next_sync_page(
        &self,
        id: String,
        generation: u64,
        cursor: crate::VersionId,
    ) -> Result<()> {
        self.reserve_sync_frame().await;
        self.cmd_tx
            .send(ConnCmd::NextSyncPage {
                id,
                generation,
                cursor,
            })
            .await
            .map_err(|_| KalamLinkError::Cancelled)
    }

    /// Send a subscribe command without waiting for the server Ready ack.
    ///
    /// Returns the event receiver and a oneshot that resolves when the server
    /// confirms the subscription is ready. Callers can drop their lock on the
    /// connection before awaiting the oneshot, allowing other subscribes to
    /// pipeline through the same shared connection concurrently.
    pub async fn subscribe_send(
        &self,
        id: String,
        sql: String,
        options: Option<SubscriptionOptions>,
        ack_mode: SubscriptionAckMode,
        client_join: bool,
        recovering: Option<u64>,
    ) -> Result<(mpsc::Receiver<SubscriptionDelivery>, oneshot::Receiver<SubscriptionReady>)> {
        let (event_tx, event_rx) = mpsc::channel(crate::connection::DEFAULT_EVENT_CHANNEL_CAPACITY);
        let (result_tx, result_rx) = oneshot::channel();
        let request_initial_data = options.is_some();
        let options = options.unwrap_or_default();

        self.cmd_tx
            .send(ConnCmd::Subscribe {
                recovering,
                client_join,
                id,
                sql,
                options,
                request_initial_data,
                ack_mode,
                event_tx,
                result_tx,
            })
            .await
            .map_err(|_| {
                KalamLinkError::WebSocketError("Connection task is not running".to_string())
            })?;

        Ok((event_rx, result_rx))
    }

    pub async fn unsubscribe(&self, id: &str) -> Result<()> {
        // Await the actor's local cancellation signal. Otherwise a buffered
        // snapshot could still be returned after cancel_subscription resolves.
        let (done, ack) = oneshot::channel();
        self.cmd_tx
            .send(ConnCmd::Unsubscribe {
                acknowledged: Some(done),
                id: id.to_string(),
                generation: None,
            })
            .await
            .map_err(|_| KalamLinkError::Cancelled)?;
        ack.await.map_err(|_| KalamLinkError::Cancelled)
    }

    pub async fn disconnect(&self) {
        let (completed_tx, completed_rx) = oneshot::channel();
        let shutdown = async {
            self.cmd_tx
                .send(ConnCmd::Shutdown {
                    completed: Some(completed_tx),
                })
                .await
                .ok()?;
            completed_rx.await.ok()
        };
        if !matches!(tokio::time::timeout(DISCONNECT_TIMEOUT, shutdown).await, Ok(Some(()))) {
            self._task.abort();
            self.cmd_tx.closed().await;
        }
    }

    pub async fn list_subscriptions(&self) -> Vec<SubscriptionInfo> {
        let (result_tx, result_rx) = oneshot::channel();
        if self.cmd_tx.send(ConnCmd::ListSubscriptions { result_tx }).await.is_err() {
            return Vec::new();
        }
        result_rx.await.unwrap_or_default()
    }

    pub fn is_connected(&self) -> bool {
        *self.connected.borrow() && self.is_active()
    }

    pub fn is_active(&self) -> bool {
        !self.cmd_tx.is_closed()
    }

    pub async fn wait_until_ready(&self, timeout: Duration) -> Result<()> {
        let mut connected = self.connected.clone();
        let ready =
            async {
                connected.wait_for(|ready| *ready).await.map(|_| ()).map_err(|_| {
                    KalamLinkError::WebSocketError("WebSocket reconnect stopped".into())
                })
            };
        if KalamLinkTimeouts::is_no_timeout(timeout) {
            return ready.await;
        }
        tokio::time::timeout(timeout, ready)
            .await
            .map_err(|_| KalamLinkError::TimeoutError("WebSocket did not become ready".into()))?
    }

    pub(crate) fn subscription_control(&self) -> SharedSubscriptionControl {
        SharedSubscriptionControl::new(self.cmd_tx.clone())
    }
}

impl Drop for SharedConnection {
    fn drop(&mut self) {
        let _ = self.cmd_tx.try_send(ConnCmd::Shutdown { completed: None });
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use futures_util::{SinkExt, StreamExt};
    use serde_json::json;
    use tokio::{
        net::{TcpListener, TcpStream},
        sync::{mpsc, oneshot, watch},
        time::Instant as TokioInstant,
    };

    use tokio_tungstenite::{
        accept_async,
        tungstenite::{protocol::Role, Message},
        MaybeTlsStream,
    };

    use crate::{
        connection::WebSocketStream,
        models::{ChangeEvent, SerializationType, SubscriptionConfig},
        KalamLinkClient,
    };

    use super::{
        registry::{
            clear_startup_deadline, reset_startup_deadline, resume_startup_deadline,
            startup_deadline, SubEntry,
        },
        *,
    };

    #[test]
    fn startup_deadline_disabled_when_initial_timeout_is_zero() {
        let timeouts = KalamLinkTimeouts {
            initial_data_timeout: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(startup_deadline(&timeouts), None);
    }

    #[test]
    fn startup_deadline_helpers_toggle_resume_state() {
        let (event_tx, _event_rx) = mpsc::channel(1);
        let (result_tx, _result_rx) = oneshot::channel();
        let mut entry = SubEntry {
            sql: "SELECT 1".to_string(),
            options: SubscriptionOptions::default(),
            request_initial_data: true,
            event_tx,
            last_seq_id: None,
            consumed_seq_id: None,
            batch_seq_id: None,
            replaying: false,
            replay_page_last_seq: None,
            ack_mode: SubscriptionAckMode::Automatic,
            pending_next_batch: None,
            is_loading: true,
            generation: 1,
            snapshot_epoch: 0,
            snapshot_reset_pending: false,
            created_at_ms: 0,
            last_event_time_ms: None,
            client_join: false,
            pending_result_tx: Some(result_tx),
            ready_deadline: None,
            reconnect_resubscribe_pending: false,
        };

        reset_startup_deadline(&mut entry, &KalamLinkTimeouts::default(), true);
        assert!(entry.ready_deadline.is_some());
        assert!(entry.reconnect_resubscribe_pending);

        clear_startup_deadline(&mut entry);
        assert!(entry.ready_deadline.is_none());
        assert!(!entry.reconnect_resubscribe_pending);
    }

    #[test]
    fn resume_startup_deadline_uses_subscribe_timeout_window() {
        let timeouts = KalamLinkTimeouts {
            subscribe_timeout: Duration::from_secs(5),
            initial_data_timeout: Duration::from_secs(30),
            ..KalamLinkTimeouts::default()
        };

        let deadline = resume_startup_deadline(&timeouts).expect("resume deadline should exist");
        let remaining = deadline.saturating_duration_since(TokioInstant::now());

        assert!(remaining <= Duration::from_millis(5_100));
        assert!(remaining > Duration::from_secs(4));
    }

    #[tokio::test]
    async fn late_sync_frame_cannot_match_a_live_subscription_by_suffix() {
        let (mut ws, _peer) = test_socket().await;
        let (tx, mut rx) = mpsc::channel(1);
        let mut entry = make_test_entry("SELECT 1");
        entry.event_tx = tx;
        entry.pending_result_tx = None;
        let mut subs = HashMap::from([("notes".to_owned(), entry)]);
        for id in ["sync-notes", "notes"] {
            routing::route_event(
                ChangeEvent::Insert {
                    subscription_id: id.to_owned(),
                    rows: vec![HashMap::new()],
                },
                &mut ws,
                &mut subs,
                &ResumeCache::default(),
                &KalamLinkTimeouts::default(),
                SerializationType::Json,
                false,
            )
            .await
            .unwrap();
            assert_eq!(rx.try_recv().is_ok(), id == "notes");
        }
    }

    fn make_test_entry(sql: &str) -> SubEntry {
        SubEntry {
            sql: sql.to_string(),
            options: SubscriptionOptions::default(),
            request_initial_data: true,
            event_tx: mpsc::channel(1).0,
            last_seq_id: None,
            consumed_seq_id: None,
            batch_seq_id: None,
            replaying: false,
            replay_page_last_seq: None,
            ack_mode: SubscriptionAckMode::Automatic,
            pending_next_batch: None,
            is_loading: true,
            generation: 1,
            snapshot_epoch: 0,
            snapshot_reset_pending: false,
            created_at_ms: 0,
            last_event_time_ms: None,
            client_join: false,
            pending_result_tx: Some(oneshot::channel().0),
            ready_deadline: None,
            reconnect_resubscribe_pending: false,
        }
    }

    #[tokio::test]
    async fn dropped_join_queues_cleanup_when_socket_commands_are_full() {
        let (tx, mut rx) = mpsc::channel(1);
        let control = SharedSubscriptionControl::new(tx);
        control.try_unsubscribe("first".into(), 1);
        std::thread::spawn(move || control.try_unsubscribe("join".into(), 2))
            .join()
            .unwrap();
        for (expected, epoch) in [("first", 1), ("join", 2)] {
            let command = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await.unwrap();
            assert!(matches!(command, Some(ConnCmd::Unsubscribe {id, generation: Some(g), ..})
                if id == expected && g == epoch));
        }
    }

    #[tokio::test]
    async fn disconnect_waits_for_connection_task_shutdown_ack() {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ConnCmd>(1);
        let (task_connected, connected) = watch::channel(true);
        let task = tokio::spawn(async move {
            match cmd_rx.recv().await {
                Some(ConnCmd::Shutdown { completed }) => {
                    task_connected.send_replace(false);
                    if let Some(completed) = completed {
                        let _ = completed.send(());
                    }
                },
                _ => panic!("expected shutdown command"),
            }
        });

        let connection = SharedConnection {
            cmd_tx,
            connected,
            _task: task,
            sync_budget: tokio::sync::Mutex::new((tokio::time::Instant::now(), 0)),
        };

        tokio::time::timeout(Duration::from_secs(1), connection.disconnect())
            .await
            .expect("disconnect should complete after the connection task acknowledges shutdown");
    }

    #[tokio::test]
    async fn disconnect_marks_connection_closed_when_shutdown_ack_is_dropped() {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ConnCmd>(1);
        let (_task_connected, connected) = watch::channel(true);
        let task = tokio::spawn(async move {
            match cmd_rx.recv().await {
                Some(ConnCmd::Shutdown { completed }) => drop(completed),
                _ => panic!("expected shutdown command"),
            }
        });

        let connection = SharedConnection {
            cmd_tx,
            connected,
            _task: task,
            sync_budget: tokio::sync::Mutex::new((tokio::time::Instant::now(), 0)),
        };

        connection.disconnect().await;
        assert!(!connection.is_connected());
    }

    #[test]
    fn explicit_batch_progress_releases_only_the_matching_page_once() {
        let mut entry = make_test_entry("SELECT 1");
        entry.ack_mode = SubscriptionAckMode::Explicit;
        entry.pending_next_batch = Some(registry::PendingNextBatch {
            wire_id: "wire-sub".to_string(),
            acknowledge_seq: crate::VersionId::from(20),
            last_seq: Some(crate::VersionId::from(20)),
        });
        assert!(registry::take_acknowledged_next_batch(
            &mut entry,
            2,
            0,
            crate::VersionId::from(20)
        )
        .is_none());
        assert!(registry::take_acknowledged_next_batch(
            &mut entry,
            1,
            1,
            crate::VersionId::from(20)
        )
        .is_none());
        assert!(registry::take_acknowledged_next_batch(
            &mut entry,
            1,
            0,
            crate::VersionId::from(19)
        )
        .is_none());
        let page =
            registry::take_acknowledged_next_batch(&mut entry, 1, 0, crate::VersionId::from(20))
                .expect("committed page");
        assert_eq!(page.wire_id, "wire-sub");
        assert_eq!(page.last_seq, Some(crate::VersionId::from(20)));
        assert!(registry::take_acknowledged_next_batch(
            &mut entry,
            1,
            0,
            crate::VersionId::from(20)
        )
        .is_none());
    }

    #[test]
    fn closed_subscription_cursor_cache_is_bounded() {
        let cache = registry::ResumeCache::default();

        for index in 0..1_100 {
            let mut entry = make_test_entry("SELECT 1");
            entry.last_seq_id = Some(crate::VersionId::from((index as i64) + 1));
            let id = format!("sub-{index}");
            registry::cache_entry_seq(&cache, &id, &entry);
        }

        assert!(
            cache.closed_cursors().len() <= 1_024,
            "closed subscription cursor history must not grow without bound"
        );
    }

    #[test]
    fn fresh_subscribe_does_not_inherit_closed_cursor() {
        let sql = "SELECT * FROM ns.items";
        let cache = registry::ResumeCache::default();
        let domain = kalamdb_commons::ids::VersionDomain::new(
            "hist",
            kalamdb_commons::TableId::new(
                kalamdb_commons::SchemaId::new("ns"),
                kalamdb_commons::models::TableName::new("items"),
            ),
            0,
        );
        let mut entry = make_test_entry(sql);
        entry.last_seq_id = Some(crate::VersionId::from(10));
        entry.options.version_domain = Some(domain.clone());
        registry::cache_entry_seq(&cache, "sub-old", &entry);

        let inherited = cache.peek("sub-new", sql);
        let mut fresh = SubscriptionOptions::default();
        assert!(registry::merge_resume_from(&mut fresh, inherited.as_ref()).is_none());
        assert!(fresh.from.is_none());
        assert!(fresh.version_domain.is_none());

        let same_id = cache.peek("sub-old", sql);
        let mut reused = SubscriptionOptions::default();
        assert_eq!(
            registry::merge_resume_from(&mut reused, same_id.as_ref()),
            Some(crate::VersionId::from(10))
        );
        assert_eq!(reused.version_domain.as_ref(), Some(&domain));

        let mut resume = SubscriptionOptions::default().with_from(crate::VersionId::from(4));
        assert_eq!(
            registry::merge_resume_from(&mut resume, inherited.as_ref()),
            Some(crate::VersionId::from(4))
        );
        assert_eq!(resume.version_domain.as_ref(), Some(&domain));

        let mut reused_durable =
            SubscriptionOptions::default().with_from(crate::VersionId::from(3));
        assert_eq!(
            registry::merge_resume_from(&mut reused_durable, same_id.as_ref()),
            Some(crate::VersionId::from(3)),
            "a durable cursor must not be advanced by an earlier in-memory session",
        );
    }
    async fn test_socket() -> (WebSocketStream, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind loopback");
        let client = TcpStream::connect(listener.local_addr().unwrap()).await.expect("connect");
        let (server, _) = listener.accept().await.expect("accept");
        (
            WebSocketStream::from_raw_socket(MaybeTlsStream::Plain(client), Role::Client, None)
                .await,
            server,
        )
    }

    #[tokio::test]
    async fn replay_page_waits_for_last_visible_commit_not_raw_scan_cursor() {
        use crate::models::{BatchControl, BatchStatus};

        let (mut ws, _peer) = test_socket().await;
        let (event_tx, _event_rx) = mpsc::channel(8);
        let mut entry = make_test_entry("SELECT * FROM messages");
        entry.event_tx = event_tx;
        entry.pending_result_tx = None;
        entry.ack_mode = SubscriptionAckMode::Explicit;
        entry.last_seq_id = Some(crate::VersionId::from(5));
        entry.consumed_seq_id = entry.last_seq_id;
        let generation = entry.generation;
        let mut subs = HashMap::from([("sub".to_string(), entry)]);
        let cache = ResumeCache::default();
        let timeouts = KalamLinkTimeouts::default();
        let mut marker = BatchControl::new(0, true, Some(crate::VersionId::from(10)));
        marker.status = BatchStatus::ReplayLoading;

        for event in [
            ChangeEvent::Ack {
                subscription_id: "sub".into(),
                total_rows: 0,
                batch_control: marker.clone(),
                schema: vec![],
            },
            ChangeEvent::Insert {
                subscription_id: "sub".into(),
                rows: vec![HashMap::from([(
                    "_version".to_string(),
                    crate::models::KalamCellValue::text("7"),
                )])],
            },
            ChangeEvent::InitialDataBatch {
                subscription_id: "sub".into(),
                rows: Vec::new(),
                batch_control: marker,
            },
        ] {
            routing::route_event(
                event,
                &mut ws,
                &mut subs,
                &cache,
                &timeouts,
                SerializationType::Json,
                false,
            )
            .await
            .unwrap();
        }

        let entry = subs.get_mut("sub").unwrap();
        assert_eq!(registry::effective_entry_seq(entry), Some(crate::VersionId::from(5)));
        let pending = entry.pending_next_batch.as_ref().expect("must wait for commit");
        assert_eq!(pending.acknowledge_seq, crate::VersionId::from(7));
        assert_eq!(pending.last_seq, Some(crate::VersionId::from(10)));
        assert!(registry::take_acknowledged_next_batch(
            entry,
            generation,
            0,
            crate::VersionId::from(5),
        )
        .is_none());
        assert!(registry::take_acknowledged_next_batch(
            entry,
            generation,
            0,
            crate::VersionId::from(7),
        )
        .is_some());
    }

    #[tokio::test]
    async fn full_delivery_buffer_returns_without_blocking_socket_actor() {
        let (mut ws, _peer) = test_socket().await;
        let (event_tx, _event_rx) = mpsc::channel(1);
        let mut entry = make_test_entry("SELECT 1");
        entry.event_tx = event_tx;
        entry.pending_result_tx = None;
        entry.last_seq_id = Some(crate::VersionId::from(5));
        entry.consumed_seq_id = Some(crate::VersionId::from(5));
        assert!(entry
            .event_tx
            .try_send(SubscriptionDelivery::ResetSnapshot { epoch: 0 })
            .is_ok());
        let mut subs = HashMap::from([("sub".to_string(), entry)]);
        let event = ChangeEvent::Insert {
            subscription_id: "sub".into(),
            rows: vec![HashMap::from([(
                "_version".to_string(),
                crate::models::KalamCellValue::text("6"),
            )])],
        };
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            routing::route_event(
                event,
                &mut ws,
                &mut subs,
                &ResumeCache::default(),
                &KalamLinkTimeouts::default(),
                SerializationType::Json,
                false,
            ),
        )
        .await
        .expect("socket actor must remain responsive");
        assert!(result.is_err());
        assert_eq!(
            registry::effective_entry_seq(&subs["sub"]),
            Some(crate::VersionId::from(5)),
            "an undelivered change must not advance the resume cursor"
        );
    }

    #[tokio::test]
    async fn automatic_snapshot_expiry_keeps_consumed_cursor_for_client_dedupe() {
        use tokio::io::AsyncReadExt;

        let (mut ws, mut peer) = test_socket().await;
        let drain = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            while peer.read(&mut buf).await.unwrap_or(0) > 0 {}
        });
        let (event_tx, mut event_rx) = mpsc::channel(8);
        let mut entry = make_test_entry("SELECT * FROM messages");
        entry.event_tx = event_tx;
        entry.pending_result_tx = None;
        entry.ack_mode = SubscriptionAckMode::Automatic;
        entry.consumed_seq_id = Some(crate::VersionId::from(12));
        entry.options.from = Some(crate::VersionId::from(12));
        let mut subs = HashMap::from([("sub".to_string(), entry)]);
        routing::route_event(
            ChangeEvent::Error {
                subscription_id: "sub".into(),
                code: "CURSOR_EXPIRED".into(),
                message: "stale resume cursor: complete-event history expired".into(),
            },
            &mut ws,
            &mut subs,
            &ResumeCache::default(),
            &KalamLinkTimeouts::default(),
            SerializationType::Json,
            false,
        )
        .await
        .expect("snapshot recovery");

        assert_eq!(
            registry::effective_entry_seq(&subs["sub"]),
            Some(crate::VersionId::from(12)),
            "automatic snapshot restart must keep the local filter cursor"
        );
        assert!(subs["sub"].options.from.is_none(), "wire from must be cleared");
        assert!(matches!(
            event_rx.recv().await,
            Some(SubscriptionDelivery::ResetSnapshot { .. })
        ));

        let stale = ChangeEvent::InitialDataBatch {
            subscription_id: "sub".into(),
            rows: vec![HashMap::from([
                ("id".to_string(), crate::models::KalamCellValue::text("seed-0")),
                ("_version".to_string(), crate::models::KalamCellValue::text("3")),
            ])],
            batch_control: crate::models::BatchControl::new(
                0,
                true,
                Some(crate::VersionId::from(3)),
            ),
        };
        routing::route_event(
            stale,
            &mut ws,
            &mut subs,
            &ResumeCache::default(),
            &KalamLinkTimeouts::default(),
            SerializationType::Json,
            false,
        )
        .await
        .expect("filtered snapshot page");

        match event_rx.recv().await {
            Some(SubscriptionDelivery::Event(Ok(ChangeEvent::InitialDataBatch {
                rows, ..
            }))) => {
                assert!(rows.is_empty(), "already-consumed snapshot rows must be filtered");
            },
            _ => panic!("expected filtered initial batch"),
        }
        drop(ws);
        let _ = drain.await;
    }

    #[tokio::test]
    async fn explicit_cursor_expiry_is_delivered_without_replacing_it_with_snapshot() {
        let (mut ws, _peer) = test_socket().await;
        let (event_tx, mut event_rx) = mpsc::channel(2);
        let mut entry = make_test_entry("SELECT 1");
        entry.event_tx = event_tx;
        entry.pending_result_tx = None;
        entry.ack_mode = SubscriptionAckMode::Explicit;
        entry.last_seq_id = Some(crate::VersionId::from(5));
        let mut subs = HashMap::from([("sub".to_string(), entry)]);
        routing::route_event(
            ChangeEvent::Error {
                subscription_id: "sub".into(),
                code: "CURSOR_EXPIRED".into(),
                message: "complete-event history expired".into(),
            },
            &mut ws,
            &mut subs,
            &ResumeCache::default(),
            &KalamLinkTimeouts::default(),
            SerializationType::Json,
            false,
        )
        .await
        .expect("expiry delivered");
        assert!(!subs.contains_key("sub"), "durable consumer must stop for reconciliation");
        assert!(matches!(
            event_rx.recv().await,
            Some(SubscriptionDelivery::Event(Ok(ChangeEvent::Error { .. })))
        ));
        assert!(event_rx.recv().await.is_none(), "no reset/snapshot may follow the error");
    }

    #[tokio::test]
    async fn full_queue_expiry_preserves_explicit_resume_cursor() {
        let (mut ws, _peer) = test_socket().await;
        let (event_tx, _event_rx) = mpsc::channel(1);
        let mut entry = make_test_entry("SELECT 1");
        entry.event_tx = event_tx;
        entry.pending_result_tx = None;
        entry.ack_mode = SubscriptionAckMode::Explicit;
        entry.options.from = Some(crate::VersionId::from(5));
        entry.last_seq_id = entry.options.from;
        entry.consumed_seq_id = entry.options.from;
        assert!(entry
            .event_tx
            .try_send(SubscriptionDelivery::ResetSnapshot { epoch: 0 })
            .is_ok());
        let mut subs = HashMap::from([("sub".to_string(), entry)]);
        let result = routing::route_event(
            ChangeEvent::Error {
                subscription_id: "sub".into(),
                code: "CURSOR_EXPIRED".into(),
                message: "complete-event history expired".into(),
            },
            &mut ws,
            &mut subs,
            &ResumeCache::default(),
            &KalamLinkTimeouts::default(),
            SerializationType::Json,
            false,
        )
        .await;
        assert!(result.is_err(), "full queue reconnects to deliver the error");
        assert_eq!(subs["sub"].options.from, Some(crate::VersionId::from(5)));
        assert_eq!(
            registry::effective_entry_seq(&subs["sub"]),
            Some(crate::VersionId::from(5)),
            "a full queue must not turn history expiry into a fresh snapshot"
        );
    }

    #[tokio::test]
    async fn socket_pagination_waits_for_commit_and_replays_unacknowledged_page() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (before_ack_tx, before_ack_rx) = oneshot::channel();
        let (second_delivered_tx, second_delivered_rx) = oneshot::channel();
        let (reconnected_tx, reconnected_rx) = oneshot::channel();
        let deadline = Duration::from_secs(5);
        let server = tokio::spawn(async move {
            let auth = json!({
                "type": "auth_success", "user": "fixture", "role": "user",
                "protocol": {"serialization": "json", "compression": "none"}
            });
            let ack = json!({
                "type": "subscription_ack", "subscription_id": "messages", "total_rows": 0,
                "schema": [], "batch_control": {
                    "status": "loading", "batch_num": 0, "has_more": true
                }
            });
            let first_page = json!({
                "type": "initial_data_batch", "subscription_id": "messages",
                "rows": [{"id": "six", "_version": "6"}, {"id": "ten", "_version": "10"}],
                "batch_control": {"status": "loading", "batch_num": 0,
                    "has_more": true, "last_seq_id": "10"}
            });
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(socket).await.unwrap();
            socket.send(Message::Text(auth.to_string().into())).await.unwrap();
            let subscribe = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let subscribe: serde_json::Value = serde_json::from_str(&subscribe).unwrap();
            assert_eq!(subscribe["type"], "subscribe");
            assert_eq!(subscribe["subscription"]["options"]["from"], "5");
            socket.send(Message::Text(ack.to_string().into())).await.unwrap();
            // Delayed first data models a slow network after subscription ACK.
            tokio::time::sleep(Duration::from_millis(40)).await;
            socket.send(Message::Text(first_page.to_string().into())).await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(80), socket.next()).await.is_err(),
                "the next page must wait until the first page commits"
            );
            before_ack_tx.send(()).unwrap();
            let request = tokio::time::timeout(deadline, socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .into_text()
                .unwrap();
            let request: serde_json::Value = serde_json::from_str(&request).unwrap();
            assert_eq!(request["type"], "next_batch");
            assert_eq!(request["last_seq_id"], "10");
            let second_page = json!({
                "type": "initial_data_batch", "subscription_id": "messages",
                "rows": [{"id": "eleven", "_version": "11"}, {"id": "twenty", "_version": "20"}],
                "batch_control": {"status": "loading", "batch_num": 1,
                    "has_more": true, "last_seq_id": "20"}
            });
            socket.send(Message::Text(second_page.to_string().into())).await.unwrap();
            second_delivered_rx.await.unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(80), socket.next()).await.is_err(),
                "duplicate ACK of page one must not fetch after uncommitted page two"
            );
            socket.close(None).await.unwrap();
            drop(socket);

            let (resumed, _) = listener.accept().await.unwrap();
            let mut resumed = accept_async(resumed).await.unwrap();
            resumed.send(Message::Text(auth.to_string().into())).await.unwrap();
            let subscribe = resumed.next().await.unwrap().unwrap().into_text().unwrap();
            let subscribe: serde_json::Value = serde_json::from_str(&subscribe).unwrap();
            assert_eq!(
                subscribe["subscription"]["options"]["from"], "10",
                "received page 20 is not durable; reconnect must resume committed page 10"
            );
            let ready = json!({
                "type": "subscription_ack", "subscription_id": "messages", "total_rows": 0,
                "schema": [], "batch_control": {"status": "ready", "batch_num": 0, "has_more": false}
            });
            resumed.send(Message::Text(ready.to_string().into())).await.unwrap();
            resumed.send(Message::Text(json!({
                "type": "change", "change_type": "insert", "subscription_id": "messages",
                "rows": [{"id": "eleven", "_version": "11"}, {"id": "twenty", "_version": "20"}]
            }).to_string().into())).await.unwrap();
            reconnected_tx.send(()).unwrap();
            while resumed.next().await.is_some() {}
        });

        let timeouts = KalamLinkTimeouts {
            keepalive_interval: Duration::ZERO,
            ..KalamLinkTimeouts::default()
        };
        let client = KalamLinkClient::builder()
            .base_url(url)
            .jwt_token("fixture")
            .timeouts(timeouts)
            .connection_options(ConnectionOptions::default().with_reconnect_delay_ms(10))
            .build()
            .unwrap();
        let mut config =
            SubscriptionConfig::new("messages", "SELECT * FROM messages").with_explicit_ack();
        config.options.as_mut().unwrap().from = Some(crate::VersionId::from(5));
        config.options.as_mut().unwrap().batch_size = Some(10);
        let mut subscription =
            tokio::time::timeout(deadline, client.live_events_with_config(config))
                .await
                .unwrap()
                .unwrap();
        assert!(matches!(subscription.next().await, Some(Ok(ChangeEvent::Ack { .. }))));
        let page = tokio::time::timeout(deadline, subscription.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(page, ChangeEvent::InitialDataBatch { .. }));
        tokio::time::timeout(deadline, before_ack_rx).await.unwrap().unwrap();
        subscription.acknowledge(crate::VersionId::from(10)).await.unwrap();
        let page = tokio::time::timeout(deadline, subscription.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(page, ChangeEvent::InitialDataBatch { .. }));
        subscription.acknowledge(crate::VersionId::from(10)).await.unwrap();
        second_delivered_tx.send(()).unwrap();
        tokio::time::timeout(deadline, reconnected_rx).await.unwrap().unwrap();
        assert!(matches!(subscription.next().await, Some(Ok(ChangeEvent::Ack { .. }))));
        let replayed = tokio::time::timeout(deadline, subscription.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let ChangeEvent::Insert { rows, .. } = replayed else {
            panic!("uncommitted rows must replay")
        };
        assert_eq!(rows.len(), 2);
        assert_eq!(crate::seq_tracking::extract_max_seq(&rows), Some(crate::VersionId::from(20)));
        subscription.close().await.unwrap();
        client.disconnect().await;
        server.abort();
    }

    #[tokio::test]
    async fn snapshot_reset_remains_pending_when_the_delivery_queue_is_full() {
        let (event_tx, mut event_rx) = mpsc::channel(1);
        let mut entry = make_test_entry("SELECT 1");
        entry.event_tx = event_tx;
        entry.snapshot_epoch = 2;
        entry.snapshot_reset_pending = true;
        assert!(entry
            .event_tx
            .try_send(SubscriptionDelivery::ResetSnapshot { epoch: 1 })
            .is_ok());

        assert!(routing::deliver_snapshot_reset(&mut entry).is_err());
        assert!(entry.snapshot_reset_pending, "reconnect must retry the missing reset");
        assert!(matches!(
            event_rx.recv().await,
            Some(SubscriptionDelivery::ResetSnapshot { epoch: 1 })
        ));
        assert!(routing::deliver_snapshot_reset(&mut entry).expect("reset retried"));
        assert!(!entry.snapshot_reset_pending);
        assert!(matches!(
            event_rx.recv().await,
            Some(SubscriptionDelivery::ResetSnapshot { epoch: 2 })
        ));
    }
}

#[cfg(test)]
mod reliability_tests;
