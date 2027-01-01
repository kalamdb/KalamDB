//! WebSocket subscription handler
//!
//! Handles the Subscribe message for live query subscriptions.

use std::sync::Arc;

use actix_ws::Session;
use kalamdb_commons::{
    websocket::{
        BatchControl, BatchStatus, SubscriptionOptions, SubscriptionRequest, MAX_ROWS_PER_BATCH,
    },
    websocket_messages::JoinLookup,
    ServerMessage,
};
use kalamdb_core::app_context::AppContext;
use kalamdb_live::{
    error::LiveError, InitialDataOptions, LiveQueryManager, SharedConnectionState,
    SubscriptionResult,
};
use kalamdb_sql::parser::inner_join::{lookup_query, plan_inner_join};
use log::{debug, error, warn};
use uuid::Uuid;

use super::{batch::deliver_page, inner_join::register_group, send_error, send_message};
use crate::{
    limiter::RateLimiter,
    ws::{models::WsErrorCode, pending_sync::PendingSync},
};

/// Handle subscription request
///
/// Validates subscription ID and rate limits, then delegates to LiveQueryManager
/// which handles all SQL parsing, permission checks, and registration.
///
/// Uses connection_id from SharedConnectionState, no separate parameter needed.
#[allow(clippy::too_many_arguments)]
pub(in crate::ws) async fn handle_subscribe(
    connection_state: &SharedConnectionState,
    mut subscription: SubscriptionRequest,
    session: &mut Session,
    rate_limiter: &Arc<RateLimiter>,
    live_query_manager: &Arc<LiveQueryManager>,
    compression_enabled: bool,
    join_context: Option<&Arc<AppContext>>,
    lookup: Option<JoinLookup>,
    sync: Option<PendingSync>,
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

    let subscription_id = subscription.id.clone();
    let subscription_options = subscription.options.as_ref();

    let batch_size = subscription_batch_size(subscription_options);

    if let Err(message) = validate_subscription_options(subscription_options, batch_size) {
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

    if let Some(keys) = lookup.as_ref() {
        let bound = join_context
            .filter(|_| sync.is_none())
            .ok_or_else(|| "Invalid JOIN lookup".to_owned())
            .and_then(|ctx| {
                lookup_query(&subscription.sql, keys, |id| {
                    ctx.schema_registry().get(id).map(|cached| Arc::clone(&cached.table))
                })
            });
        match bound {
            Ok(None) => {
                return send_error(
                    session,
                    &subscription.id,
                    WsErrorCode::DeliveryGap,
                    "JOIN source primary key changed; refresh the subscription",
                    compression_enabled,
                )
                .await
                .map_err(|_| "Failed to deliver JOIN error".to_string())
            },
            Ok(Some(sql)) if sql.len() <= kalamdb_commons::constants::MAX_SQL_QUERY_LENGTH => {
                subscription.sql = sql
            },
            _ => {
                return send_error(
                    session,
                    &subscription.id,
                    WsErrorCode::InvalidSql,
                    "Invalid or oversized JOIN lookup",
                    compression_enabled,
                )
                .await
                .map_err(|_| "Failed to deliver JOIN error".to_string())
            },
        }
    }
    // Rate limit check
    let Some(mut slots) = rate_limiter.reserve_subscriptions(&user_id, 1) else {
        let _ = send_error(
            session,
            &subscription.id,
            WsErrorCode::SubscriptionLimitExceeded,
            "Maximum subscriptions reached",
            compression_enabled,
        )
        .await;
        return Ok(());
    };

    let registration = if let Some(pending) = &sync {
        live_query_manager
            .register_storage_sync(
                connection_state,
                &subscription,
                &pending.token,
                pending.previous.as_deref(),
            )
            .await
    } else {
        let initial_opts =
            subscription_options.map(|options| match (options.from, options.last_rows) {
                (None, Some(n)) => InitialDataOptions::last(n as usize),
                (from, _) => InitialDataOptions::batch(from, None, batch_size),
            });
        live_query_manager
            .register_subscription_with_initial_data(connection_state, &subscription, initial_opts)
            .await
    };
    match registration {
        Ok(result) => {
            if !slots.attach(connection_state, &subscription_id) {
                return Err("Subscription closed during registration".into());
            }
            if let Some(ref initial) = result.initial_data {
                debug!("Initial data: {} rows, has_more={}", initial.rows.len(), initial.has_more);
            }

            send_registered(
                connection_state,
                &subscription_id,
                result,
                session,
                live_query_manager,
                compression_enabled,
                sync,
            )
            .await
        },
        Err(e) => {
            drop(slots);
            // Ordinary subscriptions keep the existing single parse and registration.
            if let Some(ctx) = join_context.filter(|_| {
                lookup.is_none() && sync.is_none() && matches!(e, LiveError::InvalidSql(_))
            }) {
                match plan_inner_join(
                    &subscription.sql,
                    &subscription_id,
                    || Uuid::new_v4().to_string(),
                    |id| ctx.schema_registry().get(id).map(|cached| Arc::clone(&cached.table)),
                ) {
                    Ok(Some((plan, sources))) => {
                        return register_group(
                            connection_state,
                            &subscription,
                            plan,
                            sources,
                            session,
                            rate_limiter,
                            live_query_manager,
                            compression_enabled,
                            batch_size,
                        )
                        .await
                    },
                    Err(reason) => {
                        return send_error(
                            session,
                            &subscription_id,
                            WsErrorCode::InvalidSql,
                            &reason,
                            compression_enabled,
                        )
                        .await
                        .map_err(|_| "Failed to deliver JOIN error".to_string())
                    },
                    Ok(None) => {},
                }
            }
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn send_registered(
    connection_state: &SharedConnectionState,
    subscription_id: &str,
    result: SubscriptionResult,
    session: &mut Session,
    live_query_manager: &Arc<LiveQueryManager>,
    compression_enabled: bool,
    sync: Option<PendingSync>,
) -> Result<(), String> {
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

    batch_control.version_domain = result.version_domain;
    if result
        .initial_data
        .as_ref()
        .is_some_and(|initial| initial.replay_notifications.is_some())
    {
        batch_control.status = BatchStatus::ReplayLoading;
    }
    // A legacy JSON sync on a domain socket needs a text ack. Binary
    // frames on that connection are reserved for the negotiated codec.
    let codec = connection_state.serialization_type();
    let ack_codec = sync.as_ref().map_or(codec, |pending| pending.encoding);
    let ack = ServerMessage::SubscriptionAck {
        subscription_id: subscription_id.to_owned(),
        total_rows: 0,
        batch_control: batch_control.clone(),
        schema: result.schema,
        sync: sync.map(|pending| pending.acknowledge(result.replace)),
    };
    send_message(session, &ack, ack_codec, compression_enabled && ack_codec == codec)
        .await
        .map_err(|_| "Failed to send subscription acknowledgement".to_string())?;

    if let Some(initial) = result.initial_data {
        deliver_page(
            connection_state,
            subscription_id,
            initial,
            batch_control,
            session,
            live_query_manager,
            compression_enabled,
        )
        .await?;
    }

    Ok(())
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
