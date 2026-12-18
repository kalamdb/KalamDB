//! `SubscriptionManager` – consumer handle for a single subscription.
//!
//! Receives events routed by the shared
//! [`SharedConnection`](crate::connection::SharedConnection).

use std::collections::VecDeque;

use tokio::sync::mpsc;

use crate::{
    connection::SharedSubscriptionControl,
    error::{KalamLinkError, Result},
    models::{BatchStatus, ChangeEvent},
    seq_tracking,
    subscription::{buffer_event, event_progress, SubscriptionAckMode, SubscriptionDelivery},
    timeouts::KalamLinkTimeouts,
    VersionId,
};

/// Changes arriving while a snapshot is loading must not grow a second,
/// unbounded queue behind the already bounded socket delivery channel.
const MAX_BUFFERED_SNAPSHOT_EVENTS: usize = 256;

/// Manages WebSocket subscriptions for real-time change notifications.
///
/// # Examples
///
/// ```rust,no_run
/// use kalam_client::KalamLinkClient;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let client = KalamLinkClient::builder().base_url("http://localhost:3000").build()?;
///
/// let mut subscription = client.live_events("SELECT * FROM messages").await?;
///
/// while let Some(event) = subscription.next().await {
///     match event {
///         Ok(change) => println!("Change detected: {:?}", change),
///         Err(e) => eprintln!("Error: {}", e),
///     }
/// }
/// # Ok(())
/// # }
/// ```
pub struct SubscriptionManager {
    subscription_id: String,
    /// Receives parsed events from the shared connection task.
    event_rx: mpsc::Receiver<SubscriptionDelivery>,
    /// Sends unsubscribe and checkpoint progress back to the shared connection.
    shared_control: Option<SharedSubscriptionControl>,
    /// Generation tag assigned by the shared `connection_task`.
    generation: u64,
    /// Local event buffer for yielding batched events from a single WS message.
    event_queue: VecDeque<ChangeEvent>,
    /// Changes received while initial data is still loading.
    buffered_changes: Vec<ChangeEvent>,
    /// Whether initial data is still loading.
    is_loading: bool,
    /// Original `from` cursor used to open this subscription, if any.
    resume_from: Option<VersionId>,
    /// Highest progress delivered to the consumer, acknowledged or not.
    delivered_seq_id: Option<crate::VersionId>,
    ack_mode: SubscriptionAckMode,
    snapshot_epoch: u64,
    snapshot_reset: bool,
    timeouts: KalamLinkTimeouts,
    closed: bool,
}

impl SubscriptionManager {
    /// Create a `SubscriptionManager` that receives events from a
    /// [`SharedConnection`](crate::connection::SharedConnection) rather than
    /// owning its own WebSocket.
    pub(crate) fn from_shared(
        subscription_id: String,
        event_rx: mpsc::Receiver<SubscriptionDelivery>,
        shared_control: SharedSubscriptionControl,
        generation: u64,
        resume_from: Option<VersionId>,
        ack_mode: SubscriptionAckMode,
        timeouts: &KalamLinkTimeouts,
    ) -> Self {
        Self {
            subscription_id,
            event_rx,
            shared_control: Some(shared_control),
            generation,
            event_queue: VecDeque::new(),
            buffered_changes: Vec::new(),
            is_loading: true,
            resume_from,
            delivered_seq_id: resume_from,
            ack_mode,
            snapshot_epoch: 0,
            snapshot_reset: false,
            timeouts: timeouts.clone(),
            closed: false,
        }
    }

    async fn report_shared_progress(&mut self, event: &ChangeEvent) {
        let Some(progress) = event_progress(event) else {
            return;
        };

        seq_tracking::advance_seq(&mut self.resume_from, progress.seq_id);

        let Some(shared_control) = self.shared_control.as_ref() else {
            return;
        };

        shared_control
            .progress(
                self.subscription_id.clone(),
                self.generation,
                self.snapshot_epoch,
                progress.seq_id,
                progress.advance_resume,
            )
            .await;
    }

    fn record_delivery(&mut self, event: &ChangeEvent) {
        // A filtered replay can finish beyond the last matching row. The server
        // sends this empty barrier after all changes in socket order. Permit
        // explicit ACK only once it has actually reached the consumer. Keep
        // intermediate scan cursors out of automatic and durable progress.
        if self.ack_mode == SubscriptionAckMode::Explicit {
            if let ChangeEvent::InitialDataBatch {
                rows,
                batch_control,
                ..
            } = event
            {
                if batch_control.status == BatchStatus::ReplayReady
                    && !batch_control.has_more
                    && rows.is_empty()
                {
                    if let Some(seq) = batch_control.last_seq_id {
                        seq_tracking::advance_seq(&mut self.delivered_seq_id, seq);
                    }
                }
            }
        }
        if let Some(progress) = event_progress(event) {
            seq_tracking::advance_seq(&mut self.delivered_seq_id, progress.seq_id);
        }
    }

    /// Buffer incoming events: hold live changes while initial data is loading,
    /// then flush them in order once the snapshot is complete.
    fn apply_buffering(&mut self, event: ChangeEvent) -> Result<()> {
        buffer_event(
            &mut self.event_queue,
            &mut self.buffered_changes,
            &mut self.is_loading,
            self.resume_from,
            event,
        );
        if self.buffered_changes.len() > MAX_BUFFERED_SNAPSHOT_EVENTS {
            return Err(KalamLinkError::WebSocketError(
                "Live changes exceeded the snapshot buffer limit; resume from committed progress"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Receive the next change event from the subscription.
    ///
    /// Returns `None` when the connection is closed.
    pub async fn next(&mut self) -> Option<Result<ChangeEvent>> {
        loop {
            // 1. Drain local event queue first
            if let Some(event) = self.event_queue.pop_front() {
                self.record_delivery(&event);
                if self.ack_mode == SubscriptionAckMode::Automatic {
                    self.report_shared_progress(&event).await;
                }
                return Some(Ok(event));
            }

            // 2. If already closed, signal end-of-stream
            if self.closed {
                return None;
            }

            // 3. Read next parsed event from the shared connection task
            match self.event_rx.recv().await {
                Some(SubscriptionDelivery::Event(Ok(event))) => {
                    if let Err(error) = self.apply_buffering(event) {
                        let _ = self.close().await;
                        return Some(Err(error));
                    }
                    // Loop back to drain event_queue
                },
                Some(SubscriptionDelivery::Event(Err(error))) => return Some(Err(error)),
                Some(SubscriptionDelivery::ResetSnapshot { epoch }) => {
                    self.snapshot_epoch = epoch;
                    self.snapshot_reset = true;
                    self.resume_from = None;
                    self.delivered_seq_id = None;
                    self.buffered_changes.clear();
                    self.is_loading = true;
                },
                None => {
                    self.closed = true;
                    if !self.buffered_changes.is_empty() {
                        self.buffered_changes.clear();
                        return Some(Err(KalamLinkError::WebSocketError(
                            "Subscription ended before the snapshot completed; resume from committed progress".into(),
                        )));
                    }
                    return None;
                },
            }
        }
    }

    /// Advance explicit subscription progress after durable consumer work commits.
    pub async fn acknowledge(&mut self, seq_id: VersionId) -> Result<()> {
        if self.closed {
            return Err(KalamLinkError::Cancelled);
        }
        if self.ack_mode != SubscriptionAckMode::Explicit {
            return Err(crate::error::KalamLinkError::ConfigurationError(
                "explicit acknowledgement is not enabled for this subscription".to_string(),
            ));
        }
        if self.delivered_seq_id.is_none_or(|delivered| seq_id > delivered) {
            return Err(crate::error::KalamLinkError::ConfigurationError(format!(
                "sequence {seq_id} was not delivered to this subscription"
            )));
        }

        seq_tracking::advance_seq(&mut self.resume_from, seq_id);
        if let Some(shared_control) = self.shared_control.as_ref() {
            shared_control
                .progress(
                    self.subscription_id.clone(),
                    self.generation,
                    self.snapshot_epoch,
                    seq_id,
                    true,
                )
                .await;
        }
        Ok(())
    }

    pub(crate) fn take_snapshot_reset(&mut self) -> bool {
        std::mem::take(&mut self.snapshot_reset)
    }

    /// Get the subscription ID assigned by the server
    pub fn subscription_id(&self) -> &str {
        &self.subscription_id
    }

    /// Get the configured timeouts
    pub fn timeouts(&self) -> &KalamLinkTimeouts {
        &self.timeouts
    }

    /// Close the subscription gracefully.
    ///
    /// Safe to call multiple times — subsequent calls are no-ops.
    pub async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        self.event_rx.close();
        while self.event_rx.try_recv().is_ok() {}
        self.event_queue.clear();
        self.buffered_changes.clear();

        if let Some(shared_control) = self.shared_control.take() {
            shared_control.unsubscribe(self.subscription_id.clone(), self.generation).await;
        }

        Ok(())
    }

    /// Returns `true` if `close()` has been called or `Drop` has run.
    pub fn is_closed(&self) -> bool {
        self.closed
    }
}

impl Drop for SubscriptionManager {
    fn drop(&mut self) {
        if let Some(shared_control) = self.shared_control.take() {
            shared_control.try_unsubscribe(self.subscription_id.clone(), self.generation);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::subscription::SubscriptionAckMode;

    /// Create a minimal `SubscriptionManager` with no live shared connection
    /// for testing state-flag logic without a network dependency.
    fn make_test_sub() -> SubscriptionManager {
        let (event_tx, event_rx) = mpsc::channel(1);
        drop(event_tx);

        let mut subscription = SubscriptionManager::from_shared(
            "unit-test-id".to_string(),
            event_rx,
            SharedSubscriptionControl::test_control(),
            0,
            None,
            SubscriptionAckMode::Automatic,
            &KalamLinkTimeouts::default(),
        );
        subscription.is_loading = false;
        subscription
    }

    #[tokio::test]
    async fn test_is_not_closed_initially() {
        let sub = make_test_sub();
        assert!(!sub.is_closed(), "subscription should start as open");
    }

    #[tokio::test]
    async fn test_close_marks_subscription_as_closed() {
        let mut sub = make_test_sub();
        assert!(!sub.is_closed());
        sub.close().await.expect("close should succeed on a stream-less sub");
        assert!(sub.is_closed(), "subscription should be closed after close()");
    }

    #[tokio::test]
    async fn test_close_is_idempotent() {
        let mut sub = make_test_sub();
        sub.close().await.expect("first close should succeed");
        sub.close().await.expect("second close should also succeed (no-op)");
        assert!(sub.is_closed());
    }

    #[tokio::test]
    async fn test_next_returns_none_when_stream_is_none() {
        let mut sub = make_test_sub();
        let result = tokio::time::timeout(std::time::Duration::from_millis(100), sub.next())
            .await
            .expect("next() should complete quickly when stream is None");
        assert!(result.is_none(), "next() should return None when stream is None");
    }

    #[tokio::test]
    async fn test_next_returns_none_after_close() {
        let mut sub = make_test_sub();
        sub.close().await.unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_millis(100), sub.next())
            .await
            .expect("next() should complete quickly after close");
        assert!(result.is_none());
    }

    #[test]
    fn test_drop_without_runtime_does_not_panic() {
        let sub = make_test_sub();
        drop(sub);
    }

    #[tokio::test]
    async fn test_consumed_initial_batch_advances_local_replay_filter() {
        let mut sub = make_test_sub();
        let event = ChangeEvent::InitialDataBatch {
            subscription_id: "unit-test-id".to_string(),
            rows: vec![{
                let mut row = std::collections::HashMap::new();
                row.insert("id".to_string(), crate::models::KalamCellValue::text("seed"));
                row.insert("_version".to_string(), crate::models::KalamCellValue::text("10"));
                row
            }],
            batch_control: crate::models::BatchControl {
                version_domain: None,
                batch_num: 0,
                has_more: true,
                status: crate::models::BatchStatus::Loading,
                last_seq_id: Some(VersionId::from(10)),
            },
        };

        sub.report_shared_progress(&event).await;
        sub.apply_buffering(ChangeEvent::Insert {
            subscription_id: "unit-test-id".to_string(),
            rows: vec![{
                let mut row = std::collections::HashMap::new();
                row.insert("id".to_string(), crate::models::KalamCellValue::text("seed"));
                row.insert("_version".to_string(), crate::models::KalamCellValue::text("10"));
                row
            }],
        })
        .expect("buffering stale event");

        assert!(sub.event_queue.is_empty());
        assert!(sub.buffered_changes.is_empty());
    }

    #[tokio::test]
    async fn test_explicit_ack_does_not_advance_resume_before_acknowledgement() {
        let mut sub = make_test_sub();
        sub.ack_mode = SubscriptionAckMode::Explicit;
        sub.event_queue.push_back(ChangeEvent::Insert {
            subscription_id: "unit-test-id".to_string(),
            rows: vec![{
                let mut row = std::collections::HashMap::new();
                row.insert("id".to_string(), crate::models::KalamCellValue::text("one"));
                row.insert("_version".to_string(), crate::models::KalamCellValue::text("10"));
                row
            }],
        });

        let event = sub.next().await.expect("event").expect("valid event");
        assert!(matches!(event, ChangeEvent::Insert { .. }));
        assert_eq!(sub.resume_from, None, "delivery must not acknowledge progress");

        sub.acknowledge(VersionId::from(10)).await.expect("acknowledge");
        assert_eq!(sub.resume_from, Some(VersionId::from(10)));
    }

    #[tokio::test]
    async fn test_explicit_ack_rejects_sequence_that_was_not_delivered() {
        let mut sub = make_test_sub();
        sub.ack_mode = SubscriptionAckMode::Explicit;

        let error = sub
            .acknowledge(VersionId::from(11))
            .await
            .expect_err("undelivered sequence must fail");

        assert!(error.to_string().contains("not delivered"));
        assert_eq!(sub.resume_from, None);
    }

    #[tokio::test]
    async fn test_drop_inside_runtime_does_not_panic() {
        let sub = make_test_sub();
        drop(sub);
        tokio::task::yield_now().await;
    }
    fn live_insert(seq: i64) -> ChangeEvent {
        ChangeEvent::Insert {
            subscription_id: "unit-test-id".to_string(),
            rows: vec![std::collections::HashMap::from([(
                "_version".to_string(),
                crate::models::KalamCellValue::text(seq.to_string()),
            )])],
        }
    }

    #[tokio::test]
    async fn snapshot_live_buffer_is_bounded_and_overflow_never_advances_progress() {
        let (event_tx, event_rx) = mpsc::channel(MAX_BUFFERED_SNAPSHOT_EVENTS + 1);
        let mut sub = make_test_sub();
        sub.event_rx = event_rx;
        sub.is_loading = true;
        sub.ack_mode = SubscriptionAckMode::Explicit;
        for seq in 1..=MAX_BUFFERED_SNAPSHOT_EVENTS + 1 {
            assert!(event_tx
                .send(SubscriptionDelivery::Event(Ok(live_insert(seq as i64))))
                .await
                .is_ok());
        }
        let error = sub
            .next()
            .await
            .expect("visible overflow")
            .expect_err("snapshot cannot keep buffering");
        assert!(error.to_string().contains("buffer limit"));
        assert!(sub.closed);
        assert!(sub.buffered_changes.is_empty());
        assert!(sub.event_queue.is_empty());
        assert_eq!(sub.resume_from, None, "overflow never acknowledges unseen changes");
    }

    #[tokio::test]
    async fn explicit_ack_accepts_only_the_delivered_final_replay_barrier() {
        let mut sub = make_test_sub();
        sub.ack_mode = SubscriptionAckMode::Explicit;
        let cursor = VersionId::from(42);
        for (status, has_more) in [
            (BatchStatus::ReplayLoading, true),
            (BatchStatus::ReplayReady, true),
            (BatchStatus::ReplayReady, false),
        ] {
            sub.event_queue.push_back(ChangeEvent::InitialDataBatch {
                subscription_id: "unit-test-id".to_owned(),
                rows: Vec::new(),
                batch_control: crate::models::BatchControl {
                    version_domain: None,
                    batch_num: 1,
                    has_more,
                    status,
                    last_seq_id: Some(cursor),
                },
            });
            assert!(sub.acknowledge(cursor).await.is_err());
            sub.next().await.unwrap().unwrap();
            assert_eq!(sub.resume_from, None);
            if has_more {
                assert!(sub.acknowledge(cursor).await.is_err());
            }
        }
        assert!(sub.acknowledge(VersionId::from(43)).await.is_err());
        sub.acknowledge(cursor).await.unwrap();
        assert_eq!(sub.resume_from, Some(cursor));
    }

    #[tokio::test]
    async fn close_discards_buffers_and_prevents_late_acknowledgements() {
        let mut sub = make_test_sub();
        sub.ack_mode = SubscriptionAckMode::Explicit;
        sub.delivered_seq_id = Some(VersionId::from(10));
        sub.event_queue.push_back(live_insert(10));
        sub.buffered_changes.push(live_insert(11));
        sub.close().await.unwrap();
        assert!(sub.event_queue.is_empty());
        assert!(sub.buffered_changes.is_empty());
        assert!(sub.next().await.is_none());
        assert!(sub.acknowledge(VersionId::from(10)).await.is_err());
        assert_eq!(sub.resume_from, None);
    }

    #[tokio::test]
    async fn stream_end_with_buffered_snapshot_changes_is_not_success() {
        let mut sub = make_test_sub();
        sub.is_loading = true;
        sub.buffered_changes.push(live_insert(10));
        let error = sub
            .next()
            .await
            .expect("incomplete snapshot error")
            .expect_err("snapshot was interrupted");
        assert!(error.to_string().contains("before the snapshot completed"));
        assert_eq!(sub.resume_from, None);
    }
}
