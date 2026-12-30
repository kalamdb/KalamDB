use std::sync::Arc;
use tokio::sync::mpsc;

use super::registry::now_ms;
use crate::models::{ServerMessage, SubscriptionInfo};

/// Routed by the same socket actor as live queries. A sync cursor is valid
/// only with the receipt persisted by the caller, never the live resume cache.
pub(super) struct SyncEntry {
    pub generation: u64,
    pub join_id: Option<Arc<str>>,
    pub info: SubscriptionInfo,
    /// A temporary JOIN snapshot keeps the prior route addressable until
    /// the final batch. The permanent replacement is already live.
    pub replaces: Option<String>,
    pub events: mpsc::Sender<ServerMessage>,
}

impl SyncEntry {
    pub fn new(
        generation: u64,
        id: &str,
        query: &str,
        events: mpsc::Sender<ServerMessage>,
        join_id: Option<Arc<str>>,
    ) -> Self {
        Self {
            generation,
            events,
            join_id,
            replaces: None,
            info: SubscriptionInfo {
                id: id.to_owned(),
                query: query.to_owned(),
                last_seq_id: None,
                last_event_time_ms: None,
                created_at_ms: now_ms(),
                closed: false,
            },
        }
    }
}
