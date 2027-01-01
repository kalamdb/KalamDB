//! Register the entire group before publishing a plan or a single source row.
//! After startup they are ordinary independently paged live subscriptions.
use std::sync::Arc;

use actix_ws::Session;
use kalamdb_commons::{
    websocket::SubscriptionRequest,
    websocket_messages::{InnerJoinAck, InnerJoinPlan},
};
use kalamdb_live::{
    InitialDataOptions, LiveQueryManager, SharedConnectionState, SubscriptionResult,
};

use super::{
    send_error, send_json, subscription::send_registered, unsubscribe::handle_unsubscribe,
};
use crate::{limiter::RateLimiter, ws::models::WsErrorCode};

#[allow(clippy::too_many_arguments)]
pub(super) async fn register_group(
    connection: &SharedConnectionState,
    request: &SubscriptionRequest,
    plan: InnerJoinPlan,
    sources: Vec<String>,
    session: &mut Session,
    limiter: &Arc<RateLimiter>,
    manager: &Arc<LiveQueryManager>,
    compress: bool,
    batch_size: usize,
) -> Result<(), String> {
    let user = connection.user_id().ok_or("Not authenticated")?;
    if request.options.as_ref().is_none_or(|options| {
        options.from.is_some()
            || options.last_rows.is_some()
            || options.version_domain.is_some()
            || options.replay_pages == Some(true)
            || options.auto_fetch_batches == Some(false)
    }) {
        return send_error(
            session,
            &request.id,
            WsErrorCode::Unsupported,
            "Live JOIN requires a fresh snapshot of all sources",
            compress,
        )
        .await
        .map_err(|_| "JOIN error delivery failed".into());
    }
    let count = plan.sources.len();
    let Some(mut slots) = limiter.reserve_subscriptions(user, count as u32) else {
        return send_error(
            session,
            &request.id,
            WsErrorCode::SubscriptionLimitExceeded,
            "Live JOIN requires an available subscription per source",
            compress,
        )
        .await
        .map_err(|_| "JOIN error delivery failed".into());
    };
    let ids: Vec<_> = plan.sources.iter().map(|source| source.id.clone()).collect();
    let mut registered: Vec<SubscriptionResult> = Vec::with_capacity(count);
    for (id, sql) in ids.iter().zip(sources) {
        let source = SubscriptionRequest {
            id: id.clone(),
            sql,
            options: request.options.clone(),
        };
        let initial = InitialDataOptions::batch(None, None, batch_size);
        match manager
            .register_subscription_with_initial_data(connection, &source, Some(initial))
            .await
        {
            Ok(result) if slots.attach(connection, id) => registered.push(result),
            Ok(_) => {
                for result in &registered {
                    handle_unsubscribe(connection, result.live_id.subscription_id(), manager)
                        .await?;
                }
                return Err("JOIN source closed during registration".into());
            },
            Err(error) => {
                for result in &registered {
                    let _ = manager
                        .unregister_subscription(
                            connection,
                            result.live_id.subscription_id(),
                            &result.live_id,
                        )
                        .await;
                }
                drop(slots);
                return send_error(
                    session,
                    &request.id,
                    WsErrorCode::SubscriptionFailed,
                    error.user_message().as_ref(),
                    compress,
                )
                .await
                .map_err(|_| "JOIN error delivery failed".into());
            },
        }
    }
    let delivery = async {
        send_json(
            session,
            &InnerJoinAck {
                inner_join_v1: plan,
            },
            false,
        )
        .await
        .map_err(|_| "Failed to deliver JOIN plan".to_string())?;
        for (id, result) in ids.iter().zip(registered) {
            send_registered(connection, id, result, session, manager, compress, None).await?;
            if connection.get_subscription(id).is_none() {
                return Err("JOIN source closed during snapshot".to_string());
            }
        }
        Ok(())
    }
    .await;
    if delivery.is_err() {
        for id in &ids {
            if connection.get_subscription(id).is_some() {
                handle_unsubscribe(connection, id, manager).await?;
            }
        }
    }
    delivery
}
