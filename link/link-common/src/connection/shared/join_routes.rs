//! Control frames for materialized subscriptions. Source data uses the
//! existing socket codec, paging commands and ordered feed queues.
use std::{collections::HashMap, sync::Arc};

use futures_util::SinkExt;
use kalamdb_commons::websocket_messages::{InnerJoinAck, JoinLookup};
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

use super::{
    registry::{ConnCmd, SubEntry},
    routing::send_unsubscribe,
    sync_entry::SyncEntry,
    JoinFeeds, JoinRebind, SharedSubscriptionControl, SubscriptionStart,
};
use crate::{
    connection::WebSocketStream,
    error::{KalamLinkError, Result},
    models::{ClientMessage, SerializationType, SubscriptionRequest},
    subscription::JoinSession,
};

type Feeds = HashMap<String, SyncEntry>;

pub(super) fn materialized_frame(
    message: ClientMessage,
    join_lookup: Option<JoinLookup>,
) -> Result<Message> {
    JoinSession::frame(message, join_lookup).map(|s| Message::Text(s.into()))
}

/// Keep cancellation independent of feed senders. On socket loss the feeds
/// disappear, but cancel_subscription(id) must still end the logical stream.
pub(super) struct JoinRoutes {
    control: mpsc::WeakSender<ConnCmd>,
    cancellations: HashMap<Arc<str>, (u64, watch::Sender<bool>)>,
}

impl JoinRoutes {
    pub fn new(control: mpsc::WeakSender<ConnCmd>) -> Self {
        Self {
            control,
            cancellations: HashMap::new(),
        }
    }

    /// Logical ownership spans socket generations. Only the requesting
    /// handle may replace its own feeds after a disconnect.
    pub fn owner(&self, id: &str) -> Option<u64> {
        self.cancellations
            .get(id)
            .filter(|(_, signal)| !signal.is_closed())
            .map(|(generation, _)| *generation)
    }

    pub fn cancel_all(&mut self) {
        for (_, (_, signal)) in self.cancellations.drain() {
            signal.send_replace(true);
        }
    }

    pub fn cancel(&mut self, feeds: &Feeds, id: &str, generation: Option<u64>) {
        let root = feeds.get(id).and_then(|e| e.join_id.as_deref()).unwrap_or(id);
        if self
            .cancellations
            .get(root)
            .is_some_and(|(active, _)| generation.is_none_or(|g| g == *active))
        {
            if let Some((_, signal)) = self.cancellations.remove(root) {
                if generation.is_none() {
                    signal.send_replace(true);
                }
            }
        }
    }

    pub async fn register(
        &mut self,
        ack: InnerJoinAck,
        subs: &mut HashMap<String, SubEntry>,
        feeds: &mut Feeds,
        ws: &mut WebSocketStream,
        encoding: SerializationType,
    ) -> Result<()> {
        let session = JoinSession::new(ack.inner_join_v1)?;
        let id = &session.ids()[0];
        let invalid = || KalamLinkError::WebSocketError("Invalid live JOIN plan".into());
        if session
            .ids()
            .iter()
            .enumerate()
            .any(|(i, route)| feeds.contains_key(route) || (i > 0 && subs.contains_key(route)))
        {
            return Err(invalid());
        }
        // A cancellation can race a plan already on the wire.
        let Some(entry) = subs.get(id) else {
            for source in session.ids() {
                send_unsubscribe(ws, source, encoding).await?;
            }
            return Ok(());
        };
        if !entry.client_join || entry.pending_result_tx.is_none() {
            return Err(invalid());
        }
        let mut entry = subs.remove(id).ok_or_else(invalid)?;
        let sender = entry.pending_result_tx.take().ok_or_else(invalid)?;
        let generation = entry.generation;
        let (events, receiver) = mpsc::channel(64);
        let (cancel, cancelled) = watch::channel(false);
        let root: Arc<str> = Arc::from(id.as_str());
        self.cancellations.retain(|_, (_, signal)| !signal.is_closed());
        if let Some((_, previous)) = self.cancellations.insert(root.clone(), (generation, cancel)) {
            previous.send_replace(true);
        }
        for source in session.ids() {
            feeds.insert(
                source.clone(),
                SyncEntry::new(generation, source, &entry.sql, events.clone(), Some(root.clone())),
            );
        }
        let joined = JoinFeeds {
            generation,
            request: SubscriptionRequest {
                id: id.clone(),
                sql: entry.sql,
                options: Some(entry.options),
            },
            control: self.control.upgrade().map(SharedSubscriptionControl::new),
            session,
            receiver,
            cancelled,
        };
        if sender.send(Ok(SubscriptionStart::Joined(Box::new(joined)))).is_err() {
            self.cancel(feeds, &root, Some(generation));
            close_feed(ws, feeds, &root, encoding).await;
        }
        Ok(())
    }
}

pub(super) async fn close_feed(
    ws: &mut WebSocketStream,
    feeds: &mut Feeds,
    id: &str,
    encoding: SerializationType,
) {
    if let Some(entry) = feeds.remove(id) {
        let _ = send_unsubscribe(ws, id, encoding).await;
        if entry.join_id.is_some() {
            // A generation is allocated once per group, never per lookup refresh.
            let peers: Vec<_> = feeds
                .extract_if(|_, peer| peer.generation == entry.generation)
                .map(|(id, _)| id)
                .collect();
            for peer in peers {
                let _ = send_unsubscribe(ws, &peer, encoding).await;
            }
        }
    }
}

/// A live-only replacement takes over before the existing feed is retired.
/// Only the missing keys get a snapshot. Both serve the same ordered queue.
pub(super) async fn rebind(
    ws: &mut WebSocketStream,
    feeds: &mut Feeds,
    change: JoinRebind,
    encoding: SerializationType,
) -> Result<()> {
    let Some(previous) = feeds.get(&change.previous).filter(|e| e.join_id.is_some()) else {
        return Ok(());
    };
    let generation = previous.generation;
    let events = previous.events.clone();
    let join_id = previous.join_id.clone();
    if feeds.contains_key(&change.subscription.id)
        || change.live.as_ref().is_some_and(|(id, _)| feeds.contains_key(id))
    {
        return Err(KalamLinkError::ConfigurationError("Duplicate JOIN route".into()));
    }
    let overlap = change.live.is_some();
    let previous = change.previous.clone();
    let snapshot = change.subscription.id.clone();
    for (message, lookup) in change.commands() {
        if let ClientMessage::Subscribe { subscription } = &message {
            let mut entry = SyncEntry::new(
                generation,
                &subscription.id,
                &subscription.sql,
                events.clone(),
                join_id.clone(),
            );
            if overlap && subscription.id == snapshot {
                entry.replaces = Some(previous.clone());
            }
            let frame = materialized_frame(message, lookup)?;
            feeds.insert(entry.info.id.clone(), entry);
            ws.send(frame)
                .await
                .map_err(|e| KalamLinkError::WebSocketError(e.to_string()))?;
        } else {
            send_unsubscribe(ws, &previous, encoding).await?;
        }
    }
    if !overlap {
        feeds.remove(&previous);
    }
    Ok(())
}

/// Retire just the temporary snapshot and its predecessor. A failed
/// unsubscribe invalidates the group, just like a failed page request.
pub(super) async fn finish_lookup(
    ws: &mut WebSocketStream,
    feeds: &mut Feeds,
    snapshot: &str,
    previous: &str,
    encoding: SerializationType,
) {
    if send_unsubscribe(ws, snapshot, encoding).await.is_err() {
        close_feed(ws, feeds, snapshot, encoding).await;
    } else {
        feeds.remove(previous);
        feeds.remove(snapshot);
    }
}
