use tokio::sync::mpsc;

use crate::models::{ServerMessage, SubscriptionInfo};

/// Routed by the same socket actor as live queries. A sync cursor is valid
/// only with the receipt persisted by the caller, never the live resume cache.
pub(super) struct SyncEntry {
    pub generation: u64,
    pub info: SubscriptionInfo,
    pub events: mpsc::Sender<ServerMessage>,
}
