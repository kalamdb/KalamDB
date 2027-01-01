//! WebSocket connection cleanup handler
//!
//! Handles cleanup when a WebSocket connection is closed.

use std::sync::Arc;

use kalamdb_live::{ConnectionsManager, LiveQueryManager, SharedConnectionState};
use log::debug;

use crate::limiter::RateLimiter;

/// Cleanup connection on close
///
/// ConnectionsManager.unregister_connection handles all subscription cleanup.
///
/// Uses connection_id from SharedConnectionState, no separate parameter needed.
pub async fn cleanup_connection(
    connection_state: &SharedConnectionState,
    registry: &Arc<ConnectionsManager>,
    rate_limiter: &Arc<RateLimiter>,
    live_query_manager: &Arc<LiveQueryManager>,
) {
    let connection_id = connection_state.connection_id().clone();
    let user_id = connection_state.user_id().cloned();

    let removed_live_ids = if let Some(ref uid) = user_id {
        match live_query_manager.unregister_connection(uid, &connection_id).await {
            Ok(live_ids) => live_ids,
            Err(e) => {
                log::warn!(
                    "Failed to cleanup live queries for connection {}: {}",
                    connection_id,
                    e
                );
                registry.unregister_connection(&connection_id)
            },
        }
    } else {
        registry.unregister_connection(&connection_id)
    };

    rate_limiter.cleanup_connection(&connection_id);

    debug!(
        "Connection cleanup complete: {} (removed {} subscriptions)",
        connection_id,
        removed_live_ids.len()
    );
}
