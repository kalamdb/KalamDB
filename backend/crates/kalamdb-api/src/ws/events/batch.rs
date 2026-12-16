//! WebSocket batch handler
//!
//! Handles the NextBatch message for paginated initial data fetching.

use std::sync::Arc;

use actix_ws::Session;
use kalamdb_commons::{ids::VersionId, websocket::BatchControl, ServerMessage};
use kalamdb_core::providers::arrow_json_conversion::row_into_json_map;
use kalamdb_live::{InitialDataResult, LiveQueryManager, SharedConnectionState};
use kalamdb_observability::record_subscription_delivery;
use tracing::debug;

use super::{
    estimate_rows_payload_bytes, send_error, send_message, send_replay_page,
    unsubscribe::handle_unsubscribe,
};
use crate::{limiter::RateLimiter, ws::models::WsErrorCode};

/// Handle next batch request
///
/// Uses subscription metadata from ConnectionState for batch fetching.
/// Tracks batch_num in subscription state and increments it after each batch.
pub async fn handle_next_batch(
    connection_state: &SharedConnectionState,
    subscription_id: &str,
    last_seq_id: Option<VersionId>,
    session: &mut Session,
    rate_limiter: &Arc<RateLimiter>,
    live_query_manager: &Arc<LiveQueryManager>,
    compression_enabled: bool,
) -> Result<(), String> {
    // Increment batch number and get the new value
    // This is done BEFORE fetching to get the correct batch_num for this request
    let batch_num = connection_state.increment_batch_num(subscription_id).unwrap_or(0);

    debug!(
        "Processing NextBatch request: subscription_id={}, batch_num={}, last_seq_id={:?}",
        subscription_id, batch_num, last_seq_id
    );

    match live_query_manager
        .fetch_initial_data_batch(connection_state, subscription_id, last_seq_id)
        .await
    {
        Ok(result) => {
            let control = BatchControl::new(batch_num, result.has_more, result.last_seq);
            deliver_page(
                connection_state,
                subscription_id,
                result,
                control,
                session,
                rate_limiter,
                live_query_manager,
                compression_enabled,
            )
            .await
        },
        Err(e) => {
            let code = match &e {
                kalamdb_live::error::LiveError::InvalidOperation(message)
                    if message.contains("stale resume cursor") =>
                {
                    // This page cannot be retried against a different visibility boundary.
                    handle_unsubscribe(
                        connection_state,
                        subscription_id,
                        rate_limiter,
                        live_query_manager,
                    )
                    .await?;
                    WsErrorCode::CursorExpired
                },
                _ => WsErrorCode::BatchFetchFailed,
            };
            let _ = send_error(session, subscription_id, code, &e.to_string(), compression_enabled)
                .await;
            Ok(())
        },
    }
}

/// Both the first page and every continuation use the same delivery barrier.
/// A failed conversion or write must never open the live queue.
#[allow(clippy::too_many_arguments)]
pub(super) async fn deliver_page(
    connection: &SharedConnectionState,
    id: &str,
    page: InitialDataResult,
    control: BatchControl,
    session: &mut Session,
    limiter: &Arc<RateLimiter>,
    manager: &Arc<LiveQueryManager>,
    compress: bool,
) -> Result<(), String> {
    let serialization = connection.serialization_type();
    if let Some(notifications) = page.replay_notifications {
        send_replay_page(session, id, &notifications, control, serialization, compress).await?;
    } else {
        let mut rows = Vec::with_capacity(page.rows.len());
        for row in page.rows {
            match row_into_json_map(row) {
                Ok(data) => rows.push(data),
                Err(error) => {
                    handle_unsubscribe(connection, id, limiter, manager).await?;
                    return send_error(
                        session,
                        id,
                        WsErrorCode::ConversionError,
                        &format!("Failed to convert row data: {error}"),
                        compress,
                    )
                    .await
                    .map_err(|_| "Failed to send conversion error".to_string());
                },
            }
        }
        let count = rows.len() as u64;
        let bytes = estimate_rows_payload_bytes(&rows);
        let message = ServerMessage::InitialDataBatch {
            subscription_id: id.to_owned(),
            rows,
            batch_control: control,
        };
        send_message(session, &message, serialization, compress)
            .await
            .map_err(|_| "Failed to deliver subscription batch".to_string())?;
        record_subscription_delivery(count, bytes);
    }
    if !page.has_more {
        connection.complete_initial_load(id);
    }
    Ok(())
}
