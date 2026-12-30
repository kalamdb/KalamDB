use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use tokio::time::timeout;

use super::{JoinDelta, JoinStep, LiveRowsEvent, SubscriptionAckMode};
use crate::{
    connection::{
        shared::{JoinFeeds, SubscriptionStart},
        SharedConnection,
    },
    error::{KalamLinkError, Result},
    timeouts::KalamLinkTimeouts,
    VersionId,
};

type Recovery = Pin<Box<dyn Future<Output = Result<Box<JoinFeeds>>> + Send + Sync>>;

pub(crate) struct JoinedSubscription {
    connection: Arc<SharedConnection>,
    feeds: JoinFeeds,
    initial_data_timeout: Duration,
    closed: bool,
    delta_active: bool,
    pending_page: Option<(String, VersionId)>,
    recovery: Option<Recovery>,
}

impl JoinedSubscription {
    pub(crate) fn new(
        connection: Arc<SharedConnection>,
        feeds: Box<JoinFeeds>,
        timeouts: &KalamLinkTimeouts,
    ) -> Self {
        Self {
            connection,
            pending_page: None,
            recovery: None,
            feeds: *feeds,
            initial_data_timeout: timeouts.initial_data_timeout,
            closed: false,
            delta_active: false,
        }
    }

    pub(super) fn id(&self) -> &str {
        &self.feeds.request.id
    }

    pub(super) async fn next(&mut self) -> Option<Result<LiveRowsEvent>> {
        let result = self.advance(None).await?;
        self.delta_active = false;
        Some(result.map(|_| self.feeds.session.snapshot()))
    }

    pub(super) async fn next_delta(&mut self) -> Option<Result<JoinDelta>> {
        loop {
            let mut delta = JoinDelta::default();
            if let Err(error) = self.advance(Some(&mut delta)).await? {
                return Some(Err(error));
            }
            if !self.delta_active && !delta.reset {
                delta = self.feeds.session.reset_delta();
            }
            self.delta_active = true;
            if delta.reset || !delta.upserts.is_empty() || !delta.removed.is_empty() {
                return Some(Ok(delta));
            }
        }
    }

    async fn advance(&mut self, delta: Option<&mut JoinDelta>) -> Option<Result<()>> {
        if self.closed {
            return None;
        }
        let result = self.receive(delta).await;
        let cancelled = *self.feeds.cancelled.borrow();
        if result.is_err() || cancelled {
            self.close().await;
        }
        if cancelled {
            None
        } else {
            Some(result)
        }
    }

    async fn receive(&mut self, mut delta: Option<&mut JoinDelta>) -> Result<()> {
        loop {
            if *self.feeds.cancelled.borrow() {
                return Err(KalamLinkError::Cancelled);
            }
            // A dead or overflowing feed may still have buffered frames. Its
            // materialized state is obsolete, including an unread initial page.
            if self.recovery.is_none() && self.feeds.receiver.is_closed() {
                self.begin_recovery();
            }
            self.flush_pending().await?;
            if self.feeds.receiver.is_closed() {
                continue;
            }
            let read = self.feeds.receiver.recv();
            let limit = self.initial_data_timeout;
            let message =
                if self.feeds.session.loading() && !KalamLinkTimeouts::is_no_timeout(limit) {
                    timeout(limit, read).await.map_err(|_| {
                        KalamLinkError::TimeoutError("JOIN snapshot timed out".into())
                    })?
                } else {
                    read.await
                };
            let Some(message) = message else {
                // Source cursors cannot be combined into one replay point.
                self.begin_recovery();
                continue;
            };
            match self.feeds.session.receive(message, delta.as_deref_mut())? {
                JoinStep::Recover => self.begin_recovery(),
                JoinStep::NextPage(id, cursor) => self.pending_page = Some((id, cursor)),
                JoinStep::Ready => return Ok(()),
                JoinStep::Waiting => {},
            }
        }
    }

    // Keep outstanding work on the handle. Callers may drop next() in a
    // select! while waiting for a page, a rate-limit window, or reconnection.
    async fn flush_pending(&mut self) -> Result<()> {
        if let Some(recovery) = self.recovery.as_mut() {
            let feeds = recovery.await?;
            self.feeds = *feeds;
            self.recovery = None;
        }
        if let Some((id, cursor)) = &self.pending_page {
            self.connection
                .next_sync_page(id.clone(), self.feeds.generation, *cursor)
                .await?;
            self.pending_page = None;
        }
        let request = &self.feeds.request;
        if let Some(change) = self.feeds.session.pending(&request.sql, request.options.as_ref()) {
            let routes = change.ids();
            self.connection.rebind_join(self.feeds.generation, change).await?;
            self.feeds.session.sent(routes);
        }
        Ok(())
    }

    fn begin_recovery(&mut self) {
        let connection = self.connection.clone();
        let config = self.feeds.request.clone();
        let generation = self.feeds.generation;
        let mut cancelled = self.feeds.cancelled.clone();
        self.feeds.session.discard();
        self.pending_page = None;
        self.recovery = Some(Box::pin(async move {
            if *cancelled.borrow() {
                return Err(KalamLinkError::Cancelled);
            }
            tokio::select! {
                biased;
                _ = cancelled.changed() => return Err(KalamLinkError::Cancelled),
                // The connection actor owns handshake timeouts and the retry
                // budget. An explicitly offline device may pause indefinitely.
                result = connection.wait_until_ready(Duration::ZERO) => result?,
            }
            let (_, result) = connection
                .subscribe_send(
                    config.id,
                    config.sql,
                    config.options,
                    SubscriptionAckMode::Automatic,
                    true,
                    Some(generation),
                )
                .await?;
            match result.await.map_err(|_| KalamLinkError::Cancelled)?? {
                SubscriptionStart::Joined(feeds) => Ok(feeds),
                SubscriptionStart::Single { .. } => {
                    Err(KalamLinkError::WebSocketError("Missing JOIN plan after reconnect".into()))
                },
            }
        }));
    }

    pub(super) async fn close(&mut self) {
        if !self.closed {
            self.feeds.close().await;
            self.closed = true;
            self.recovery = None;
            self.pending_page = None;
            self.feeds.session.discard();
        }
    }
}
