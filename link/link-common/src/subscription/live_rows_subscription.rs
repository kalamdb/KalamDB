use super::{JoinDelta, LiveRowsConfig, LiveRowsEvent, LiveRowsMaterializer, LiveStream};
use crate::error::{KalamLinkError, Result};

/// High-level subscription that yields materialized live-query row snapshots.
pub struct LiveRowsSubscription {
    inner: LiveStream,
    materializer: LiveRowsMaterializer,
}

impl LiveRowsSubscription {
    pub(crate) fn new(inner: LiveStream, config: LiveRowsConfig) -> Self {
        Self {
            inner,
            materializer: LiveRowsMaterializer::new(config),
        }
    }

    /// Receive the next materialized live-query event.
    pub async fn next(&mut self) -> Option<Result<LiveRowsEvent>> {
        let inner = match &mut self.inner {
            LiveStream::Single(inner) => inner,
            LiveStream::Joined(joined) => return joined.next().await,
        };
        loop {
            let event = inner.next().await?;
            if inner.take_snapshot_reset() {
                self.materializer.reset_snapshot();
            }
            match event {
                Ok(change) => {
                    if let Some(update) = self.materializer.apply(change) {
                        return Some(Ok(update));
                    }
                },
                Err(error) => return Some(Err(error)),
            }
        }
    }

    /// Receive only changed INNER JOIN rows. The first result, a recovery
    /// snapshot, and the first change after using next() reset the caller's
    /// view. A reset can be empty. Unchanged results are skipped.
    ///
    /// Calling this on a single-table subscription returns a configuration
    /// error without consuming any events.
    pub async fn next_join_delta(&mut self) -> Option<Result<JoinDelta>> {
        match &mut self.inner {
            LiveStream::Joined(joined) => joined.next_delta().await,
            LiveStream::Single(_) => Some(Err(KalamLinkError::ConfigurationError(
                "next_join_delta requires a live INNER JOIN".into(),
            ))),
        }
    }

    /// Close the underlying subscription.
    pub async fn close(&mut self) -> Result<()> {
        match &mut self.inner {
            LiveStream::Single(inner) => inner.close().await,
            LiveStream::Joined(joined) => {
                joined.close().await;
                Ok(())
            },
        }
    }

    /// Get the server-assigned subscription ID.
    pub fn subscription_id(&self) -> &str {
        match &self.inner {
            LiveStream::Single(inner) => inner.subscription_id(),
            LiveStream::Joined(joined) => joined.id(),
        }
    }
}
