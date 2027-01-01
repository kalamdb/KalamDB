use crate::subscription::JoinSession;
use tokio::sync::{mpsc, watch};

use super::SharedSubscriptionControl;
use crate::models::{ServerMessage, SubscriptionRequest};

/// The whole group shares one ordered queue and one lifetime. Ownership
/// starts at registration, even while the acknowledgement is in transit.
pub(crate) struct JoinFeeds {
    pub generation: u64,
    pub request: SubscriptionRequest,
    pub session: JoinSession,
    pub receiver: mpsc::Receiver<ServerMessage>,
    pub cancelled: watch::Receiver<bool>,
    pub(super) control: Option<SharedSubscriptionControl>,
}

impl JoinFeeds {
    pub async fn close(&mut self) {
        if let Some(control) = &self.control {
            control.unsubscribe(self.request.id.clone(), self.generation).await;
        }
        self.control = None;
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
    }
}

impl Drop for JoinFeeds {
    fn drop(&mut self) {
        if let Some(control) = &self.control {
            control.try_unsubscribe(self.request.id.clone(), self.generation);
        }
    }
}
