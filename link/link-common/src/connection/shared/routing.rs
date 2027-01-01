use std::collections::HashMap;

use tokio::sync::mpsc::{error::TrySendError, Sender};

use super::registry::{
    cache_entry_seq, clear_startup_deadline, clear_wire_resume_token, effective_entry_seq, now_ms,
    refresh_startup_deadline, reset_startup_deadline, should_send_subscription_options,
    PendingNextBatch, ResumeCache, SubEntry,
};
use super::SubscriptionStart;
use crate::{
    connection::{send_client_message, send_next_batch_request_with_format, WebSocketStream},
    error::{KalamLinkError, Result},
    models::{
        ChangeEvent, ClientMessage, SerializationType, SubscriptionAckMode, SubscriptionOptions,
        SubscriptionRequest,
    },
    realtime::{resume_acknowledged, SubscriptionRecovery},
    subscription::{
        batch_envelope, event_progress, filter_replayed_event, subscription_start_ready,
        SubscriptionDelivery,
    },
    timeouts::KalamLinkTimeouts,
};

/// Never wait for a consumer inside the socket actor: the consumer may itself
/// be waiting to enqueue an ACK or unsubscribe command. Overflow forces replay
/// from committed progress rather than dropping an event and reading past it.
fn try_deliver(
    sender: &Sender<SubscriptionDelivery>,
    delivery: SubscriptionDelivery,
) -> Result<bool> {
    match sender.try_send(delivery) {
        Ok(()) => Ok(true),
        Err(TrySendError::Closed(_)) => Ok(false),
        Err(TrySendError::Full(_)) => Err(KalamLinkError::WebSocketError(
            "Subscription delivery buffer is full; reconnect from committed progress".into(),
        )),
    }
}

/// A reset must remain ordered behind old deliveries even when the channel is
/// full. Keep it pending across reconnect instead of opening a new snapshot
/// that the consumer would still filter with its old cursor.
pub(super) fn deliver_snapshot_reset(entry: &mut SubEntry) -> Result<bool> {
    if !entry.snapshot_reset_pending {
        return Ok(true);
    }
    let delivered = try_deliver(
        &entry.event_tx,
        SubscriptionDelivery::ResetSnapshot {
            epoch: entry.snapshot_epoch,
        },
    )?;
    if delivered {
        entry.snapshot_reset_pending = false;
    }
    Ok(delivered)
}

async fn recover_lapsed_subscription(
    ws: &mut WebSocketStream,
    subs: &mut HashMap<String, SubEntry>,
    id: &str,
    timeouts: &KalamLinkTimeouts,
    serialization: SerializationType,
    recovery: SubscriptionRecovery,
    awaiting_resume: bool,
    replay_pages_supported: bool,
) -> Result<()> {
    send_unsubscribe(ws, id, serialization).await?;
    let Some(entry) = subs.get_mut(id) else {
        return Ok(());
    };
    let mut consumed = effective_entry_seq(entry);
    recovery.apply(&mut entry.options, &mut consumed);
    if recovery == SubscriptionRecovery::Snapshot {
        entry.snapshot_epoch = entry.snapshot_epoch.wrapping_add(1);
        entry.snapshot_reset_pending = true;
        if !deliver_snapshot_reset(entry)? {
            subs.remove(id);
            return Ok(());
        }
    }
    entry.batch_seq_id = None;
    entry.replaying = false;
    entry.replay_page_last_seq = None;
    entry.pending_next_batch = None;
    entry.is_loading = true;
    reset_startup_deadline(entry, timeouts, awaiting_resume);
    let sql = entry.sql.clone();
    let request_initial_data = entry.request_initial_data;
    let options = entry.options.clone();
    let send_options =
        should_send_subscription_options(request_initial_data, &options).then_some(options);
    log::info!("[kalam-sdk] Resubscribing '{id}' after a live delivery gap");
    send_subscribe(ws, id, &sql, send_options, serialization, replay_pages_supported).await
}

pub(super) async fn send_subscribe(
    ws: &mut WebSocketStream,
    id: &str,
    sql: &str,
    options: Option<SubscriptionOptions>,
    serialization: SerializationType,
    replay_pages_supported: bool,
) -> Result<()> {
    let message = subscribe_message(id, sql, options, replay_pages_supported);
    send_client_message(ws, &message, serialization).await
}

pub(super) fn subscribe_message(
    id: &str,
    sql: &str,
    options: Option<SubscriptionOptions>,
    replay_pages_supported: bool,
) -> ClientMessage {
    let options = options.map(|mut options| {
        if !replay_pages_supported {
            options.replay_pages = None;
        }
        options
    });
    ClientMessage::Subscribe {
        subscription: SubscriptionRequest {
            id: id.to_string(),
            sql: sql.to_string(),
            options,
        },
    }
}

pub(super) async fn send_unsubscribe(
    ws: &mut WebSocketStream,
    id: &str,
    serialization: SerializationType,
) -> Result<()> {
    let message = ClientMessage::Unsubscribe {
        subscription_id: id.to_string(),
    };
    send_client_message(ws, &message, serialization).await
}

pub(super) async fn route_event(
    event: ChangeEvent,
    ws: &mut WebSocketStream,
    subs: &mut HashMap<String, SubEntry>,
    resume_cache: &ResumeCache,
    timeouts: &KalamLinkTimeouts,
    serialization: SerializationType,
    replay_pages_supported: bool,
) -> Result<()> {
    // The server echoes the exact client id. A late frame for a cancelled
    // sync must never be delivered to another query with a matching suffix.
    let Some(id) = event.subscription_id() else {
        return Ok(());
    };
    let Some(entry) = subs.get_mut(id) else {
        return Ok(());
    };
    let incoming_sub_id = id.to_owned();
    let resume_from = effective_entry_seq(entry).or(entry.options.from);
    let Some(event) = filter_replayed_event(event, resume_from) else {
        return Ok(());
    };
    entry.last_event_time_ms = Some(now_ms());
    let is_page = matches!(event, ChangeEvent::InitialDataBatch { .. });
    let auto_request_next_batch = is_page && entry.options.auto_fetch_batches.unwrap_or(true);
    let mut next_batch_last_seq = None;
    let mut should_request_next_batch = false;
    if let Some(batch) = batch_envelope(&event) {
        if let ChangeEvent::Ack { batch_control, .. } = &event {
            if let Some(domain) = batch_control.version_domain.clone() {
                entry.options.version_domain = Some(domain.clone());
                resume_cache.remember_domain(&entry.sql, domain);
            }
        }
        if let Some(seq_id) = batch.last_seq_id {
            entry.batch_seq_id = Some(seq_id);
        }
        let page_ack_seq = if batch.status.is_replay() {
            entry.replaying = !batch.status.is_ready();
            if is_page {
                entry
                    .replay_page_last_seq
                    .take()
                    .filter(|seq| entry.consumed_seq_id.is_none_or(|committed| committed < *seq))
            } else {
                None
            }
        } else {
            entry.replaying = false;
            entry.replay_page_last_seq = None;
            match &event {
                ChangeEvent::InitialDataBatch { rows, .. }
                    if auto_request_next_batch
                        && batch.has_more
                        && entry.ack_mode == SubscriptionAckMode::Explicit =>
                {
                    crate::seq_tracking::extract_max_seq(rows)
                },
                _ => None,
            }
        };
        entry.is_loading = !batch.status.is_ready();
        if entry.is_loading {
            refresh_startup_deadline(entry, timeouts);
        }
        if auto_request_next_batch && batch.has_more {
            next_batch_last_seq = entry.batch_seq_id.or(entry.last_seq_id);
            if let (SubscriptionAckMode::Explicit, Some(seq)) = (entry.ack_mode, page_ack_seq) {
                // Explicit-ack consumers commit before requesting another page.
                // Empty/fully filtered pages have no row acknowledgement.
                // Replay markers are gated by the final visible change of
                // their page, not by the server's raw scan cursor.
                entry.pending_next_batch = Some(PendingNextBatch {
                    wire_id: incoming_sub_id.clone(),
                    acknowledge_seq: seq,
                    last_seq: next_batch_last_seq,
                });
            } else {
                should_request_next_batch = true;
            }
        }
    } else if entry.replaying {
        if let Some(progress) = event_progress(&event) {
            crate::seq_tracking::advance_seq(&mut entry.replay_page_last_seq, progress.seq_id);
        }
    }

    let mut remove_after_send = false;
    let mut rejected = false;
    let mut delivered_event = false;
    let mut recovery = None;
    let mut awaiting_resume = false;
    let mut failed_resume = false;
    let key_str = incoming_sub_id.as_str();
    let is_ack = matches!(event, ChangeEvent::Ack { .. });
    let is_start_ready = subscription_start_ready(&event);
    if resume_acknowledged(&event) {
        entry.reconnect_resubscribe_pending = false;
    }

    if is_ack || is_start_ready {
        if let Some(result_tx) = entry.pending_result_tx.take() {
            let _ = result_tx.send(Ok(SubscriptionStart::Single {
                generation: entry.generation,
                from: entry.options.from,
            }));
        }
    }
    match &event {
        ChangeEvent::Ack { .. } => {
            if is_start_ready {
                clear_startup_deadline(entry);
            } else if entry.is_loading {
                refresh_startup_deadline(entry, timeouts);
            }
        },
        _ if is_start_ready => {
            clear_startup_deadline(entry);
        },
        ChangeEvent::Error { code, message, .. } => {
            let action = SubscriptionRecovery::from_error(code, message);
            if action == Some(SubscriptionRecovery::Snapshot)
                && entry.ack_mode == SubscriptionAckMode::Automatic
            {
                // Drop the wire resume token so the server restarts a
                // snapshot, but keep the local consumed cursor so
                // already-delivered rows are filtered client-side.
                clear_wire_resume_token(entry, resume_cache, key_str);
            }
            awaiting_resume = entry.reconnect_resubscribe_pending;
            clear_startup_deadline(entry);
            if let Some(result_tx) = entry.pending_result_tx.take() {
                let _ = result_tx.send(Err(KalamLinkError::WebSocketError(format!(
                    "Subscription failed ({}): {}",
                    code, message
                ))));
                rejected = true;
                remove_after_send = true;
            } else {
                // Durable consumers cannot reconstruct deletes or
                // intermediate changes from a fresh snapshot. Surface
                // history expiry and let the store reconcile explicitly.
                let requires_reconciliation = entry.ack_mode == SubscriptionAckMode::Explicit
                    && action == Some(SubscriptionRecovery::Snapshot);
                recovery = if requires_reconciliation {
                    None
                } else {
                    action
                };
                failed_resume = requires_reconciliation || (awaiting_resume && recovery.is_none());
            }
        },
        _ => {},
    }

    if !is_ack && !is_start_ready {
        if entry.is_loading {
            refresh_startup_deadline(entry, timeouts);
        } else if entry.reconnect_resubscribe_pending {
            clear_startup_deadline(entry);
        }
    }

    if !remove_after_send && recovery.is_none() {
        // Automatic subscriptions advance the reconnect cursor as soon as
        // delivery is queued. Waiting for the consumer Progress command
        // races a mid-snapshot disconnect and restarts from an empty from.
        let auto_progress = (entry.ack_mode == SubscriptionAckMode::Automatic)
            .then(|| event_progress(&event))
            .flatten();
        if !try_deliver(&entry.event_tx, SubscriptionDelivery::Event(Ok(event)))? {
            log::debug!("Subscription {} receiver dropped", incoming_sub_id);
            remove_after_send = true;
        } else {
            delivered_event = true;
            if let Some(progress) = auto_progress {
                crate::seq_tracking::advance_seq(&mut entry.consumed_seq_id, progress.seq_id);
                if progress.advance_resume {
                    crate::seq_tracking::advance_seq(&mut entry.last_seq_id, progress.seq_id);
                }
            }
        }
    }

    if remove_after_send || failed_resume {
        if let Some(entry) = subs.remove(key_str) {
            if !rejected {
                cache_entry_seq(resume_cache, key_str, &entry);
            }
            send_unsubscribe(ws, key_str, serialization).await?;
        }
    }

    if let Some(recovery) = recovery {
        recover_lapsed_subscription(
            ws,
            subs,
            key_str,
            timeouts,
            serialization,
            recovery,
            awaiting_resume,
            replay_pages_supported,
        )
        .await?;
    }

    if delivered_event && should_request_next_batch {
        send_next_batch_request_with_format(
            ws,
            &incoming_sub_id,
            next_batch_last_seq,
            serialization,
        )
        .await?;
    }
    Ok(())
}
