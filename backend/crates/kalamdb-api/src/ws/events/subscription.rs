//! WebSocket subscription handler
//!
//! Handles the Subscribe message for live query subscriptions.

use std::sync::Arc;

use actix_ws::Session;
use kalamdb_commons::{
    websocket::{
        BatchControl, BatchStatus, SubscriptionOptions, SubscriptionRequest, MAX_ROWS_PER_BATCH,
    },
    WebSocketMessage,
};
use kalamdb_core::providers::arrow_json_conversion::row_into_json_map;
use kalamdb_live::{InitialDataOptions, LiveQueryManager, SharedConnectionState};
use kalamdb_observability::record_subscription_delivery;
use log::{debug, error, warn};

use super::{estimate_rows_payload_bytes, send_error, send_json, send_message, send_replay_page};
use crate::{limiter::RateLimiter, ws::models::WsErrorCode};

/// Handle subscription request
///
/// Validates subscription ID and rate limits, then delegates to LiveQueryManager
/// which handles all SQL parsing, permission checks, and registration.
///
/// Uses connection_id from SharedConnectionState, no separate parameter needed.
pub async fn handle_subscribe(
    connection_state: &SharedConnectionState,
    subscription: SubscriptionRequest,
    session: &mut Session,
    rate_limiter: &Arc<RateLimiter>,
    live_query_manager: &Arc<LiveQueryManager>,
    compression_enabled: bool,
) -> Result<(), String> {
    subscribe(
        connection_state,
        subscription,
        session,
        rate_limiter,
        live_query_manager,
        compression_enabled,
        None,
    )
    .await
}

pub(crate) async fn handle_storage_sync(
    connection_state: &SharedConnectionState,
    subscription: SubscriptionRequest,
    previous: Option<&str>,
    session: &mut Session,
    rate_limiter: &Arc<RateLimiter>,
    live_query_manager: &Arc<LiveQueryManager>,
    compression_enabled: bool,
) -> Result<(), String> {
    subscribe(
        connection_state,
        subscription,
        session,
        rate_limiter,
        live_query_manager,
        compression_enabled,
        Some((uuid::Uuid::new_v4().simple().to_string(), previous)),
    )
    .await
}

async fn subscribe(
    connection_state: &SharedConnectionState,
    subscription: SubscriptionRequest,
    session: &mut Session,
    rate_limiter: &Arc<RateLimiter>,
    live_query_manager: &Arc<LiveQueryManager>,
    compression_enabled: bool,
    sync: Option<(String, Option<&str>)>,
) -> Result<(), String> {
    let user_id = connection_state.user_id().cloned().ok_or("Not authenticated")?;

    // Validate subscription ID
    if !crate::http::input_limits::valid_external_id(
        &subscription.id,
        crate::http::input_limits::MAX_EXTERNAL_ID_BYTES,
    ) {
        let _ = send_error(
            session,
            "invalid_subscription",
            WsErrorCode::InvalidSubscriptionId,
            "Subscription ID is empty, too long, or contains control characters",
            compression_enabled,
        )
        .await;
        return Ok(());
    }

    if subscription.sql.len() > kalamdb_commons::constants::MAX_SQL_QUERY_LENGTH {
        let _ = send_error(
            session,
            &subscription.id,
            WsErrorCode::Unsupported,
            "Subscription SQL exceeds maximum length",
            compression_enabled,
        )
        .await;
        return Ok(());
    }

    // Rate limit check
    if !rate_limiter.check_subscription_limit(&user_id) {
        let _ = send_error(
            session,
            &subscription.id,
            WsErrorCode::SubscriptionLimitExceeded,
            "Maximum subscriptions reached",
            compression_enabled,
        )
        .await;
        return Ok(());
    }

    let subscription_id = subscription.id.clone();
    let subscription_options = subscription.options.clone();

    let batch_size = subscription_batch_size(subscription_options.as_ref());

    if let Err(message) = validate_subscription_options(subscription_options.as_ref(), batch_size) {
        let _ = send_error(
            session,
            &subscription_id,
            WsErrorCode::Unsupported,
            &message,
            compression_enabled,
        )
        .await;
        return Ok(());
    }

    // Create initial data options respecting all three options:
    // - from: Resume from a specific sequence ID
    // - last_rows: Fetch the last N rows
    // - batch_size: Hint for server-side batch sizing
    let initial_opts = subscription_options.map(|options| {
        if let Some(from_seq) = options.from {
            InitialDataOptions::batch(Some(from_seq), None, batch_size)
        } else if let Some(n) = options.last_rows {
            InitialDataOptions::last(n as usize)
        } else {
            InitialDataOptions::batch(None, None, batch_size)
        }
    });

    // Register subscription with initial data fetch
    // LiveQueryManager handles all SQL parsing, permission checks, and registration internally
    let registration = if let Some((token, previous)) = &sync {
        live_query_manager
            .register_storage_sync(connection_state, &subscription, token, *previous)
            .await
    } else {
        live_query_manager
            .register_subscription_with_initial_data(connection_state, &subscription, initial_opts)
            .await
    };
    match registration {
        Ok(result) => {
            if let Some(ref initial) = result.initial_data {
                debug!("Initial data: {} rows, has_more={}", initial.rows.len(), initial.has_more);
            }

            // Update rate limiter
            rate_limiter.increment_subscription(&user_id);

            // Send response
            // Use BatchControl::new() which handles status based on batch_num and has_more
            let mut batch_control = if let Some(ref initial) = result.initial_data {
                BatchControl::new(
                    0, // batch_num
                    initial.has_more,
                    initial.last_seq,
                )
            } else {
                // No initial data - empty result, ready immediately
                BatchControl::new(0, false, None)
            };

            batch_control.version_domain = result.version_domain.clone();
            if result
                .initial_data
                .as_ref()
                .is_some_and(|initial| initial.replay_notifications.is_some())
            {
                batch_control.status = BatchStatus::ReplayLoading;
            }
            let ack = WebSocketMessage::subscription_ack(
                subscription_id.clone(),
                0,
                batch_control.clone(),
                result.schema.clone(),
            );
            let ser = connection_state.serialization_type();
            if let Some((token, _)) = sync {
                let mut ack = serde_json::to_value(&ack)
                    .map_err(|_| "Failed to encode sync acknowledgement".to_string())?;
                ack["sync_token"] = token.into();
                ack["sync_mode"] = serde_json::Value::from(if result.replace {
                    "replace"
                } else {
                    "merge"
                });
                send_json(session, &ack, compression_enabled).await
            } else {
                send_message(session, &ack, ser, compression_enabled).await
            }
            .map_err(|_| "Failed to send subscription acknowledgement".to_string())?;

            if let Some(initial) = result.initial_data {
                if let Some(notifications) = initial.replay_notifications {
                    send_replay_page(
                        session,
                        &subscription_id,
                        &notifications,
                        batch_control,
                        ser,
                        compression_enabled,
                    )
                    .await?;
                    if !initial.has_more {
                        connection_state.complete_initial_load(&subscription_id);
                    }
                    return Ok(());
                }
                // Convert Row objects to HashMap (always using simple JSON format)
                let mut rows_json = Vec::with_capacity(initial.rows.len());
                for row in initial.rows {
                    match row_into_json_map(row) {
                        Ok(json) => rows_json.push(json),
                        Err(e) => {
                            error!("Failed to convert row to JSON: {}", e);
                            // Cleanup: unregister the subscription since we can't
                            // deliver initial data and the client will get an error
                            if let Err(cleanup_err) = live_query_manager
                                .unregister_subscription(
                                    connection_state,
                                    &subscription_id,
                                    &result.live_id,
                                )
                                .await
                            {
                                error!(
                                    "Failed to cleanup subscription {} after conversion error: {}",
                                    subscription_id, cleanup_err
                                );
                            }
                            rate_limiter.decrement_subscription(&user_id);
                            return send_error(
                                session,
                                &subscription_id,
                                WsErrorCode::ConversionError,
                                &format!("Failed to convert row data: {}", e),
                                compression_enabled,
                            )
                            .await
                            .map_err(|_| "Failed to send error message".to_string());
                        },
                    }
                }

                let batch_msg = WebSocketMessage::initial_data_batch(
                    subscription_id.clone(),
                    rows_json,
                    batch_control,
                );
                let delivered_rows = match &batch_msg {
                    WebSocketMessage::InitialDataBatch { rows, .. } => rows.len() as u64,
                    _ => 0,
                };
                if send_message(session, &batch_msg, ser, compression_enabled).await.is_err() {
                    return Err("Failed to deliver initial data batch".into());
                } else {
                    let delivered_bytes = match &batch_msg {
                        WebSocketMessage::InitialDataBatch { rows, .. } => {
                            estimate_rows_payload_bytes(rows)
                        },
                        _ => 0,
                    };
                    record_subscription_delivery(delivered_rows, delivered_bytes);
                }

                if !initial.has_more {
                    let flushed = connection_state.complete_initial_load(&subscription_id);
                    if flushed > 0 {
                        debug!(
                            "Flushed {} buffered notifications after initial load for {}",
                            flushed, subscription_id
                        );
                    }
                }
            } else {
                let flushed = connection_state.complete_initial_load(&subscription_id.clone());
                if flushed > 0 {
                    debug!(
                        "Flushed {} buffered notifications after initial load for {}",
                        flushed, subscription_id
                    );
                }
            }

            Ok(())
        },
        Err(e) => {
            // Map error types to appropriate WebSocket error codes
            let code = match &e {
                kalamdb_live::error::LiveError::PermissionDenied(_) => WsErrorCode::Unauthorized,
                kalamdb_live::error::LiveError::NotFound(_) => WsErrorCode::NotFound,
                kalamdb_live::error::LiveError::InvalidSql(_) => WsErrorCode::InvalidSql,
                kalamdb_live::error::LiveError::InvalidOperation(message)
                    if message.contains("stale resume cursor") =>
                {
                    WsErrorCode::CursorExpired
                },
                kalamdb_live::error::LiveError::InvalidOperation(_) => WsErrorCode::Unsupported,
                _ => WsErrorCode::SubscriptionFailed,
            };
            let message = e.user_message();
            // Use warn for "expected" client errors (table gone, bad SQL) to avoid
            // flooding logs during benchmark teardown; keep error for server-side issues.
            match &code {
                WsErrorCode::NotFound | WsErrorCode::InvalidSql | WsErrorCode::Unauthorized => {
                    warn!(
                        "Failed to register subscription {}: {} (sql: '{}')",
                        subscription_id, e, subscription.sql
                    );
                },
                _ => {
                    error!(
                        "Failed to register subscription {}: {} (sql: '{}')",
                        subscription_id, e, subscription.sql
                    );
                },
            }
            let _ =
                send_error(session, &subscription_id, code, message.as_ref(), compression_enabled)
                    .await;
            Ok(())
        },
    }
}

fn subscription_batch_size(options: Option<&SubscriptionOptions>) -> usize {
    options
        .and_then(|options| options.batch_size)
        .unwrap_or(MAX_ROWS_PER_BATCH)
        .clamp(1, MAX_ROWS_PER_BATCH)
}

fn validate_subscription_options(
    options: Option<&SubscriptionOptions>,
    batch_size: usize,
) -> Result<(), String> {
    let Some(options) = options else {
        return Ok(());
    };

    if let Some(last_rows) = options.last_rows {
        let last_rows = last_rows as usize;
        if last_rows > batch_size {
            return Err(format!(
                "last_rows ({last_rows}) cannot exceed batch_size ({batch_size}); paginated \
                 last_rows replay is not supported"
            ));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::websocket::SubscriptionOptions;

    use super::{subscription_batch_size, validate_subscription_options, MAX_ROWS_PER_BATCH};

    #[test]
    fn validate_subscription_options_allows_last_rows_within_batch_size() {
        let options = SubscriptionOptions {
            version_domain: None,
            batch_size: Some(50),
            last_rows: Some(50),
            from: None,
            auto_fetch_batches: None,
            replay_pages: None,
        };

        let batch_size = subscription_batch_size(Some(&options));

        assert_eq!(batch_size, 50);
        assert!(validate_subscription_options(Some(&options), batch_size).is_ok());
    }

    #[test]
    fn validate_subscription_options_rejects_last_rows_above_batch_size() {
        let options = SubscriptionOptions {
            version_domain: None,
            batch_size: Some(50),
            last_rows: Some(51),
            from: None,
            auto_fetch_batches: None,
            replay_pages: None,
        };

        let batch_size = subscription_batch_size(Some(&options));
        let error = validate_subscription_options(Some(&options), batch_size)
            .expect_err("last_rows above batch_size should be rejected");

        assert!(error.contains("last_rows (51) cannot exceed batch_size (50)"));
    }

    #[test]
    fn validate_subscription_options_uses_default_batch_size_when_unspecified() {
        let options = SubscriptionOptions {
            version_domain: None,
            batch_size: None,
            last_rows: Some(MAX_ROWS_PER_BATCH as u32 + 1),
            from: None,
            auto_fetch_batches: None,
            replay_pages: None,
        };

        let batch_size = subscription_batch_size(Some(&options));

        assert_eq!(batch_size, MAX_ROWS_PER_BATCH);
        assert!(validate_subscription_options(Some(&options), batch_size).is_err());
    }

    #[test]
    fn subscription_batch_size_clamps_oversized_client_hint() {
        let options = SubscriptionOptions {
            version_domain: None,
            batch_size: Some(MAX_ROWS_PER_BATCH.saturating_mul(10)),
            last_rows: None,
            from: None,
            auto_fetch_batches: None,
            replay_pages: None,
        };

        assert_eq!(subscription_batch_size(Some(&options)), MAX_ROWS_PER_BATCH);
    }
}
