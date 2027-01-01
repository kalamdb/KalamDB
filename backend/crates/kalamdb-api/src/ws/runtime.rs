use actix_ws::{AggregatedMessage, CloseCode, CloseReason, Session};
use futures_util::StreamExt;
use kalamdb_commons::{websocket::SerializationType, WebSocketMessage};
use kalamdb_jobs::health_monitor::{
    decrement_websocket_sessions, increment_websocket_sessions, record_activity_now,
};
use kalamdb_live::{ConnectionEvent, ConnectionRegistration};
use log::{debug, error, warn};

mod pending_gaps;
use pending_gaps::PendingGaps;

use super::{
    context::{PendingUpgradeAuth, WsHandlerContext},
    events::{
        auth::apply_pending_upgrade_auth, cleanup::cleanup_connection, send_error, send_json,
        send_wire_prefix,
    },
    messages::{handle_binary_message, handle_text_message},
    models::WsErrorCode,
    protocol::{is_expected_ws_disconnect, is_ws_message_too_large},
};

pub(super) async fn run_websocket(
    client_ip: kalamdb_commons::models::ConnectionInfo,
    session: Session,
    msg_stream: actix_ws::MessageStream,
    registration: ConnectionRegistration,
    handler_context: WsHandlerContext,
    pending_auth: Option<PendingUpgradeAuth>,
) {
    record_activity_now();
    increment_websocket_sessions();

    let mut event_rx = registration.event_rx;
    let mut notification_rx = registration.notification_rx;
    let mut outbound = Vec::new();
    let connection_state = registration.state;
    let connection_id = connection_state.connection_id().clone();

    {
        let mut session = session;
        let max_message_size = handler_context.max_message_size;
        let mut msg_stream = msg_stream
            .max_frame_size(max_message_size)
            .aggregate_continuations()
            .max_continuation_size(max_message_size);

        if let Some(pending) = pending_auth {
            connection_state.mark_auth_started();
            if apply_pending_upgrade_auth(
                &connection_state,
                &mut session,
                pending,
                handler_context.compression_enabled,
            )
            .await
            .is_err()
            {
                let _ = session
                    .close(Some(CloseReason {
                        code: CloseCode::Policy,
                        description: Some("Authentication failed".into()),
                    }))
                    .await;
                cleanup_connection(
                    &connection_state,
                    &handler_context.connection_registry,
                    &handler_context.rate_limiter,
                    &handler_context.live_query_manager,
                )
                .await;
                decrement_websocket_sessions();
                return;
            }
            debug!("WebSocket authenticated from upgrade header: {}", connection_id);
        }

        let mut lease_check = tokio::time::interval(std::time::Duration::from_secs(1));
        lease_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut pending_gaps = PendingGaps::default();
        let mut auth_gaps = Vec::new();
        let mut poll_inbound = false;
        loop {
            if connection_state.bearer_revoked() {
                let _ = session
                    .close(Some(CloseReason {
                        code: CloseCode::Policy,
                        description: Some("Authorization expired".into()),
                    }))
                    .await;
                break;
            }
            // Wait only for the prefix queued at the time of each gap.
            while let Some(subscription_id) = pending_gaps.pop_ready() {
                if !connection_state
                    .get_subscription(&subscription_id)
                    .is_some_and(|s| s.runtime_metadata.is_gapped())
                {
                    continue;
                }
                warn!(
                    "Live subscription {} lapsed on connection {}",
                    subscription_id, connection_id
                );
                let _ = send_error(
                    &mut session,
                    &subscription_id,
                    WsErrorCode::DeliveryGap,
                    "live delivery gap; resubscribe from the last cursor",
                    handler_context.compression_enabled,
                )
                .await;
            }
            // Biased order keeps lease/event handling first, then prefers
            // outbound subscription notifications over inbound frames so a
            // sustained Ping/message flood cannot starve live delivery.
            tokio::select! {
                biased;
                _ = lease_check.tick(), if connection_state.is_authenticated() || connection_state.has_bearer_lease() => {
                    connection_state.collect_authorization_gaps(&mut auth_gaps);
                    for id in auth_gaps.drain(..) {
                        pending_gaps.push(id, notification_rx.len());
                    }
                    continue;
                },

                event = event_rx.recv() => {
                    match event {
                        Some(ConnectionEvent::AuthTimeout) => {
                            error!("WebSocket auth timeout: {}", connection_id);
                            let msg = WebSocketMessage::AuthError {
                                message: "Authentication timeout - no auth message received within 3 seconds".to_string(),
                            };
                            let _ = send_json(&mut session, &msg, handler_context.compression_enabled).await;
                            let _ = session.close(Some(CloseReason {
                                code: CloseCode::Policy,
                                description: Some("Authentication timeout".into()),
                            })).await;
                            break;
                        }
                        Some(ConnectionEvent::HeartbeatTimeout) => {
                            debug!("WebSocket heartbeat timeout: {}", connection_id);
                            let _ = session.close(Some(CloseReason {
                                code: CloseCode::Normal,
                                description: Some("Heartbeat timeout".into()),
                            })).await;
                            break;
                        }
                        Some(ConnectionEvent::Shutdown) => {
                            debug!("WebSocket shutdown requested: {}", connection_id);
                            let _ = session.close(Some(CloseReason {
                                code: CloseCode::Away,
                                description: Some("Server shutting down".into()),
                            })).await;
                            break;
                        }
                        Some(ConnectionEvent::SubscriptionLapsed { subscription_id }) => {
                            pending_gaps.push(subscription_id, notification_rx.len());
                        }
                        None => break,
                    }
                }

                // recv_many returns on the first ready item. Limit the drain to
                // one turn's previous budget so pings and leases still progress.
                count = notification_rx.recv_many(&mut outbound, 128), if !poll_inbound => {
                    if count == 0 { break; }
                    let ser = connection_state.serialization_type();
                    let mut queued = outbound.as_slice();
                    let mut disconnected = false;
                    while let Some((first, following)) = queued.split_first() {
                        if connection_state.bearer_revoked() { break; }
                        match send_wire_prefix(
                            &mut session, first, following, ser,
                            handler_context.compression_enabled,
                            max_message_size.min(64 * 1024),
                        ).await {
                            Ok(used) => queued = &queued[used..],
                            Err(_) => {
                                disconnected = true;
                                break;
                            }
                        }
                    }
                    outbound.clear();
                    if disconnected { break; }
                    pending_gaps.advance(count);
                    // A full drain gets one nonblocking inbound turn so a
                    // resubscribe request can make progress under sustained load.
                    poll_inbound = count == 128;
                }

                msg = msg_stream.next() => {
                    poll_inbound = false;
                    if connection_state.bearer_revoked() { continue; }
                    // Both wire formats share the same connection budget.
                    // Charge before decompression, decoding or dispatch.
                    if matches!(&msg, Some(Ok(AggregatedMessage::Text(_) | AggregatedMessage::Binary(_))))
                        && !handler_context.rate_limiter.check_message_rate(&connection_id)
                    {
                        warn!("Message rate limit exceeded: {}", connection_id);
                        let _ = send_error(
                            &mut session,
                            "rate_limit",
                            WsErrorCode::RateLimitExceeded,
                            "Too many messages",
                            handler_context.compression_enabled,
                        ).await;
                        continue;
                    }
                    match msg {
                        Some(Ok(AggregatedMessage::Ping(bytes))) => {
                            if !handler_context.rate_limiter.check_control_frame_rate(&connection_id) {
                                debug!("Control-frame rate limit exceeded: {}", connection_id);
                                continue;
                            }
                            connection_state.update_heartbeat();
                            if session.pong(&bytes).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(AggregatedMessage::Pong(_))) => {
                            if !handler_context.rate_limiter.check_control_frame_rate(&connection_id) {
                                debug!("Control-frame rate limit exceeded: {}", connection_id);
                                continue;
                            }
                            connection_state.update_heartbeat();
                        }
                        Some(Ok(AggregatedMessage::Text(text))) => {
                            record_activity_now();
                            connection_state.update_heartbeat();

                            if text.len() > max_message_size {
                                warn!(
                                    "Message too large from {}: {} bytes (max {})",
                                    connection_id,
                                    text.len(),
                                    max_message_size
                                );
                                let _ = send_error(
                                    &mut session,
                                    "protocol",
                                    WsErrorCode::MessageTooLarge,
                                    &format!(
                                        "Message exceeds maximum size of {} bytes",
                                        max_message_size
                                    ),
                                    handler_context.compression_enabled,
                                )
                                .await;
                                continue;
                            }

                            if let Err(err) = handle_text_message(
                                &connection_state,
                                &client_ip,
                                &text,
                                &mut session,
                                &handler_context.app_context,
                                &handler_context.rate_limiter,
                                &handler_context.live_query_manager,
                                &handler_context.user_repo,
                                handler_context.compression_enabled,
                            )
                            .await
                            {
                                warn!("Error handling message: {}", err);
                                let _ = session.close(Some(CloseReason {
                                    code: CloseCode::Error,
                                    description: Some(err),
                                })).await;
                                break;
                            }
                        }
                        Some(Ok(AggregatedMessage::Binary(data))) => {
                            record_activity_now();
                            connection_state.update_heartbeat();

                            if data.len() > max_message_size {
                                warn!(
                                    "Binary message too large from {}: {} bytes (max {})",
                                    connection_id,
                                    data.len(),
                                    max_message_size
                                );
                                let _ = send_error(
                                    &mut session,
                                    "protocol",
                                    WsErrorCode::MessageTooLarge,
                                    &format!(
                                        "Message exceeds maximum size of {} bytes",
                                        max_message_size
                                    ),
                                    handler_context.compression_enabled,
                                )
                                .await;
                                continue;
                            }

                            if let Err(err) = handle_binary_message(
                                &connection_state,
                                &client_ip,
                                data,
                                &mut session,
                                &handler_context.app_context,
                                &handler_context.rate_limiter,
                                &handler_context.live_query_manager,
                                &handler_context.user_repo,
                                handler_context.compression_enabled,
                                max_message_size,
                            )
                            .await
                            {
                                if connection_state.serialization_type() == SerializationType::Domain {
                                    warn!("Invalid domain frame from {}: {}", connection_id, err);
                                    let _ = send_error(
                                        &mut session,
                                        "protocol",
                                        WsErrorCode::UnsupportedData,
                                        &err,
                                        handler_context.compression_enabled,
                                    )
                                    .await;
                                    continue;
                                }

                                warn!("Error handling binary message: {}", err);
                                let _ = session.close(Some(CloseReason {
                                    code: CloseCode::Error,
                                    description: Some(err),
                                })).await;
                                break;
                            }
                        }
                        Some(Ok(AggregatedMessage::Close(reason))) => {
                            debug!("Client requested close: {:?}", reason);
                            let _ = session.close(reason).await;
                            break;
                        }
                        Some(Err(err)) => {
                            if is_ws_message_too_large(&err) {
                                warn!(
                                    "WebSocket message exceeded {} bytes ({})",
                                    max_message_size, connection_id
                                );
                                let _ = send_error(
                                    &mut session,
                                    "protocol",
                                    WsErrorCode::MessageTooLarge,
                                    &format!(
                                        "Message exceeds maximum size of {} bytes",
                                        max_message_size
                                    ),
                                    handler_context.compression_enabled,
                                )
                                .await;
                                let _ = session
                                    .close(Some(CloseReason {
                                        code: CloseCode::Size,
                                        description: Some("Message too large".into()),
                                    }))
                                    .await;
                                break;
                            }
                            if is_expected_ws_disconnect(&err) {
                                debug!("WebSocket client disconnected ({}): {}", connection_id, err);
                            } else {
                                warn!("WebSocket error ({}): {}", connection_id, err);
                            }
                            break;
                        }
                        None => {
                            debug!("WebSocket stream ended: {}", connection_id);
                            break;
                        }
                    }
                }
                _ = std::future::ready(()), if poll_inbound => {
                    poll_inbound = false;
                }
            }
        }
    }

    cleanup_connection(
        &connection_state,
        &handler_context.connection_registry,
        &handler_context.rate_limiter,
        &handler_context.live_query_manager,
    )
    .await;

    decrement_websocket_sessions();
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use kalamdb_configs::RateLimitSettings;
    use kalamdb_live::ConnectionId;
    use tokio::sync::mpsc;

    use crate::limiter::RateLimiter;

    /// Ready work for the WebSocket event loop when both inbound and outbound
    /// channels are simultaneously ready.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum ReadyWork {
        Inbound,
        Outbound,
    }

    /// Prefer outbound subscription delivery when both sides are ready.
    ///
    /// Biased inbound-first selection lets a control-frame or message flood starve
    /// live notifications; outbound-first keeps delivery fair under that load.
    #[inline]
    fn prefer_outbound_when_both_ready(
        inbound_ready: bool,
        outbound_ready: bool,
    ) -> Option<ReadyWork> {
        match (inbound_ready, outbound_ready) {
            (_, true) => Some(ReadyWork::Outbound),
            (true, false) => Some(ReadyWork::Inbound),
            (false, false) => None,
        }
    }

    #[test]
    fn outbound_notifications_win_when_inbound_also_ready() {
        assert_eq!(prefer_outbound_when_both_ready(true, true), Some(ReadyWork::Outbound));
        assert_eq!(prefer_outbound_when_both_ready(true, false), Some(ReadyWork::Inbound));
        assert_eq!(prefer_outbound_when_both_ready(false, true), Some(ReadyWork::Outbound));
        assert_eq!(prefer_outbound_when_both_ready(false, false), None);
    }

    #[tokio::test]
    async fn control_frame_flood_cannot_starve_queued_notifications() {
        let limiter = Arc::new(RateLimiter::with_config(&RateLimitSettings {
            max_control_frames_per_sec: 8,
            ..Default::default()
        }));
        let conn_id = ConnectionId::new("conn-fairness");
        let (notify_tx, mut notify_rx) = mpsc::channel::<u32>(64);
        let (inbound_tx, mut inbound_rx) = mpsc::channel::<()>(256);

        for id in 0..32u32 {
            notify_tx.try_send(id).unwrap();
        }
        for _ in 0..200 {
            inbound_tx.try_send(()).unwrap();
        }
        drop(notify_tx);
        drop(inbound_tx);

        let mut delivered = Vec::new();
        let mut accepted_control = 0u32;
        let mut rejected_control = 0u32;

        while delivered.len() < 32 || !inbound_rx.is_empty() {
            let outbound_ready = !notify_rx.is_empty();
            let inbound_ready = !inbound_rx.is_empty();
            match prefer_outbound_when_both_ready(inbound_ready, outbound_ready) {
                Some(ReadyWork::Outbound) => {
                    delivered.push(notify_rx.try_recv().expect("outbound marked ready"));
                },
                Some(ReadyWork::Inbound) => {
                    inbound_rx.try_recv().expect("inbound marked ready");
                    if limiter.check_control_frame_rate(&conn_id) {
                        accepted_control += 1;
                    } else {
                        rejected_control += 1;
                    }
                },
                None => break,
            }
        }

        assert_eq!(delivered, (0..32).collect::<Vec<_>>());
        assert!(accepted_control <= 8, "accepted_control={accepted_control}");
        assert!(rejected_control > 0, "expected excess control frames to be rejected");
    }
}
