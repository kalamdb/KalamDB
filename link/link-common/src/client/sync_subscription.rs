use std::{sync::Arc, time::Duration};

use serde_json::Value;
use tokio::sync::mpsc;

use super::{KalamLinkClient, SyncCheckpoint};
use crate::{
    connection::SharedConnection,
    error::{KalamLinkError, Result},
    models::{ServerMessage, SubscriptionOptions, SubscriptionRequest},
    realtime::{SyncCursor, SyncFrame},
    timeouts::KalamLinkTimeouts,
};

/// Pull-based result stream on the client socket. Drop unsubscribes only this query.
/// A failed stream must be reopened from the last *committed* checkpoint.
pub struct SyncSubscription {
    connection: Arc<SharedConnection>,
    events: mpsc::Receiver<ServerMessage>,
    generation: u64,
    closed: bool,
    page_timeout: Duration,
    id: String,
    cursor: SyncCursor,
    failed: bool,
}

fn invalid(message: &str) -> KalamLinkError {
    KalamLinkError::WebSocketError(message.to_owned())
}

impl KalamLinkClient {
    /// Synchronize the current result of a primary-key projection, then follow live changes.
    /// Stage from empty on a replace ack. Publish only on the final ready page.
    pub async fn sync(
        &self,
        id: &str,
        sql: &str,
        batch_size: usize,
        checkpoint: Option<SyncCheckpoint>,
    ) -> Result<SyncSubscription> {
        if batch_size == 0 || id.is_empty() {
            return Err(KalamLinkError::ConfigurationError(
                "Expected a sync id and positive batch size".into(),
            ));
        }
        let connection = self.ensure_connection().await?;
        connection
            .wait_until_ready(self.timeouts.connection_timeout)
            .await
            .map_err(|error| invalid(&format!("DELIVERY_GAP: {error}")))?;
        let mut options = SubscriptionOptions::new().with_batch_size(batch_size);
        let sync_token = checkpoint.map(|saved| {
            options.from = saved.from;
            if saved.from.is_some() {
                options.version_domain = saved.version_domain;
            }
            saved.sync_token
        });
        let cursor = SyncCursor::AwaitingAck {
            resuming: sync_token.is_some(),
            from: options.from,
        };
        let request = SubscriptionRequest {
            id: id.into(),
            sql: sql.into(),
            options: Some(options),
        };
        let (generation, events) = connection.start_sync(request, sync_token).await?;
        Ok(SyncSubscription {
            connection,
            generation,
            events,
            closed: false,
            id: id.into(),
            page_timeout: self.timeouts.initial_data_timeout,
            cursor,
            failed: false,
        })
    }
}

impl SyncSubscription {
    /// Available after ready. Copy it only when committing the staged result.
    pub fn checkpoint(&self) -> Option<&SyncCheckpoint> {
        self.cursor.checkpoint()
    }

    /// Read an ack, initial_data_batch or change. Pulling after a partial page
    /// requests exactly one more page, so staging controls backpressure.
    pub async fn next(&mut self) -> Result<Value> {
        serde_json::to_value(self.next_frame().await?).map_err(|error| invalid(&error.to_string()))
    }

    /// Read directly into SDK cells. Bridges can serialize this once without
    /// allocating a second JSON tree for the entire page.
    pub async fn next_frame(&mut self) -> Result<SyncFrame<ServerMessage>> {
        if self.failed {
            return Err(invalid("Sync stream ended"));
        }
        self.failed = true;
        if let Some(cursor) = self.cursor.next_after() {
            self.connection.next_sync_page(self.id.clone(), self.generation, cursor).await?;
        }
        let message =
            if self.checkpoint().is_some() || KalamLinkTimeouts::is_no_timeout(self.page_timeout) {
                self.events.recv().await
            } else {
                tokio::time::timeout(self.page_timeout, self.events.recv())
                    .await
                    .map_err(|_| invalid("DELIVERY_GAP: sync page timed out"))?
            }
            .ok_or_else(|| invalid("DELIVERY_GAP: sync disconnected or consumer fell behind"))?;
        let frame = self.cursor.accept(message)?;
        self.failed = false;
        Ok(frame)
    }

    pub async fn close(mut self) -> Result<()> {
        self.connection
            .subscription_control()
            .unsubscribe(self.id.clone(), self.generation)
            .await;
        self.closed = true;
        Ok(())
    }
}

impl Drop for SyncSubscription {
    fn drop(&mut self) {
        if !self.closed {
            self.connection
                .subscription_control()
                .try_unsubscribe(self.id.clone(), self.generation);
        }
    }
}
