//! WebSocket event handlers
//!
//! This module provides handlers for different WebSocket message types:
//! - Authentication (auth.rs)
//! - Subscription management (subscription.rs, unsubscribe.rs)
//! - Batch fetching (batch.rs)
//! - Connection cleanup (cleanup.rs)
//!
//! All handlers use SharedConnectionState which contains the connection_id,
//! eliminating the need to pass connection_id as a separate parameter.
//!
//! Messages are compressed with gzip when they exceed 512 bytes.
//! Binary frames use the current-epoch domain codec. JSON remains the text representation.

pub mod auth;
pub mod batch;
pub mod cleanup;
mod inner_join;
pub mod subscription;
pub mod unsubscribe;

use std::sync::Arc;

use actix_ws::{CloseCode, CloseReason, Session};
use kalamdb_commons::{
    websocket::{ChangeType, RowData, SerializationType, WireNotification},
    ServerMessage,
};
use kalamdb_observability::record_subscription_delivery;
use serde_json::Value as JsonValue;

use crate::ws::{
    compression::{is_gzip, maybe_compress},
    models::{Notification, WsErrorCode},
};

#[derive(Debug, Clone, Copy)]
pub struct WsSendError;

/// Send auth error and close (takes ownership of session to close it)
pub async fn send_auth_error(mut session: Session, message: &str) -> Result<(), WsSendError> {
    let msg = ServerMessage::AuthError {
        message: message.to_string(),
    };
    if let Ok(json) = serde_json::to_vec(&msg) {
        let _ = send_data(&mut session, json, false).await;
    }
    session
        .close(Some(CloseReason {
            code: CloseCode::Policy,
            description: Some("Authentication failed".into()),
        }))
        .await
        .map_err(|_| WsSendError)
}

/// Send error notification
pub async fn send_error(
    session: &mut Session,
    id: &str,
    code: WsErrorCode,
    message: &str,
    compress: bool,
) -> Result<(), WsSendError> {
    let msg = Notification::error(id.to_string(), code.to_string(), message.to_string());
    send_json(session, &msg, compress).await
}

/// Send JSON message with optional compression for large payloads.
///
/// When `compress` is `false` the payload is always sent as a text frame
/// regardless of size, which is useful during development.
pub async fn send_json<T: serde::Serialize>(
    session: &mut Session,
    msg: &T,
    compress: bool,
) -> Result<(), WsSendError> {
    if let Ok(json) = serde_json::to_vec(msg) {
        send_data(session, json, compress).await
    } else {
        Err(WsSendError)
    }
}

/// Protocol-aware message sender for `WireNotification`.
///
/// Uses pre-serialised and cached bytes from `WireNotification::to_json()`
/// and `SharedChangePayload::domain_row_bytes` so row data is encoded exactly **once** regardless of how many
/// subscribers share the same `Arc<SharedChangePayload>`.
pub async fn send_wire_notification(
    session: &mut Session,
    notif: &WireNotification,
    serialization: SerializationType,
    compress: bool,
) -> Result<(), WsSendError> {
    send_wire_prefix(session, notif, &[], serialization, compress, 0)
        .await
        .map(|_| ())
}

fn domain_frame(
    notif: &WireNotification,
    following: &[Arc<WireNotification>],
    max_bytes: usize,
) -> kalamdb_serialization::Result<(Vec<u8>, usize)> {
    let cached = notif.payload.domain_row_bytes(encode_domain_rows)?;
    let mut inserts = notif.following_inserts(following).peekable();
    if let (Some(first), Some(_)) = (cached.0.as_deref(), inserts.peek()) {
        return kalamdb_serialization::encode_insert_batch(
            &notif.subscription_id,
            first,
            inserts.map(|next| {
                next.payload.domain_row_bytes(encode_domain_rows)?.0.as_deref().ok_or_else(|| {
                    kalamdb_serialization::SerializationError::Encode("missing insert row".into())
                })
            }),
            max_bytes,
        );
    }
    let bytes = kalamdb_serialization::encode_change_frame(
        &notif.subscription_id,
        notif.payload.change_type.as_str(),
        cached.0.as_deref(),
        cached.1.as_deref(),
    )?;
    Ok((bytes, 1))
}

fn encode_domain_rows(
    rows: Option<&Vec<RowData>>,
    old_values: Option<&Vec<RowData>>,
) -> kalamdb_serialization::Result<(Option<Vec<u8>>, Option<Vec<u8>>)> {
    let encode = |values: &Vec<RowData>| kalamdb_serialization::encode_named_rows(values);
    Ok((rows.map(encode).transpose()?, old_values.map(encode).transpose()?))
}

/// Drain only the immediately available insert prefix. Replay always sends one frame.
pub(super) async fn send_wire_prefix(
    session: &mut Session,
    notif: &WireNotification,
    following: &[Arc<WireNotification>],
    serialization: SerializationType,
    compress: bool,
    max_bytes: usize,
) -> Result<usize, WsSendError> {
    let (bytes, used) = match serialization {
        SerializationType::Domain => {
            let (bytes, count) =
                domain_frame(notif, following, max_bytes).map_err(|_| WsSendError)?;
            let len = bytes.len();
            send_data_binary(session, bytes, compress).await?;
            (len, count)
        },
        SerializationType::Json => {
            let (bytes, count) = notif.to_json_batch(following, max_bytes);
            let len = bytes.len();
            send_data(session, bytes, compress).await?;
            (len, count)
        },
    };

    let change_count = match notif.payload.change_type {
        ChangeType::Insert | ChangeType::Update => {
            notif.payload.rows.as_ref().map_or(0, |rows| rows.len() as u64)
        },
        ChangeType::Delete => notif.payload.old_values.as_ref().map_or(0, |rows| rows.len() as u64),
    };
    record_subscription_delivery(change_count + (used - 1) as u64, bytes as u64);
    Ok(used)
}

/// Write the page's changes and its barrier in socket order. Reusing the live
/// notification codec preserves update/delete and visibility semantics.
pub async fn send_replay_page(
    session: &mut Session,
    subscription_id: &str,
    notifications: &[Arc<WireNotification>],
    mut control: kalamdb_commons::websocket::BatchControl,
    serialization: SerializationType,
    compress: bool,
) -> Result<(), String> {
    use kalamdb_commons::websocket::BatchStatus;

    for notification in notifications {
        send_wire_notification(session, notification.as_ref(), serialization, compress)
            .await
            .map_err(|_| "Failed to send replay change".to_string())?;
    }
    control.status = if control.has_more {
        BatchStatus::ReplayLoading
    } else {
        BatchStatus::ReplayReady
    };
    let marker = ServerMessage::InitialDataBatch {
        subscription_id: subscription_id.to_owned(),
        rows: Vec::new(),
        batch_control: control,
    };
    send_message(session, &marker, serialization, compress)
        .await
        .map_err(|_| "Failed to send replay page marker".to_string())
}

pub fn estimate_rows_payload_bytes(rows: &[RowData]) -> u64 {
    rows.iter().map(estimate_row_payload_bytes).sum::<usize>() as u64
}

fn estimate_row_payload_bytes(row: &RowData) -> usize {
    let mut total = 2usize;
    let mut first = true;

    for (key, value) in row {
        if !first {
            total = total.saturating_add(1);
        }
        first = false;

        total = total
            .saturating_add(key.len().saturating_add(2))
            .saturating_add(1)
            .saturating_add(estimate_json_value_bytes(value.inner()));
    }

    total
}

fn json_number_len(number: &serde_json::Number) -> usize {
    use std::fmt::{self, Write};

    struct Counter(usize);

    impl Write for Counter {
        fn write_str(&mut self, text: &str) -> fmt::Result {
            self.0 = self.0.saturating_add(text.len());
            Ok(())
        }
    }

    let mut counter = Counter(0);
    write!(counter, "{number}").expect("counting formatter does not fail");
    counter.0
}

fn estimate_json_value_bytes(value: &JsonValue) -> usize {
    match value {
        JsonValue::Null => 4,
        JsonValue::Bool(true) => 4,
        JsonValue::Bool(false) => 5,
        JsonValue::Number(number) => json_number_len(number),
        JsonValue::String(text) => text.len().saturating_add(2),
        JsonValue::Array(values) => {
            let mut total = 2usize;
            for (index, entry) in values.iter().enumerate() {
                if index > 0 {
                    total = total.saturating_add(1);
                }
                total = total.saturating_add(estimate_json_value_bytes(entry));
            }
            total
        },
        JsonValue::Object(map) => {
            let mut total = 2usize;
            for (index, (key, entry)) in map.iter().enumerate() {
                if index > 0 {
                    total = total.saturating_add(1);
                }
                total = total
                    .saturating_add(key.len().saturating_add(2))
                    .saturating_add(1)
                    .saturating_add(estimate_json_value_bytes(entry));
            }
            total
        },
    }
}

/// Protocol-aware message sender.
///
/// Serializes `msg` using the connection's negotiated serialization type:
/// - **Json**: serialized to JSON text, optionally gzip-compressed.
/// - **Domain**: serialized to a current-epoch domain frame, optionally gzip-compressed.
///
/// The `compress` flag respects the `?compress=false` query-parameter override
/// and the negotiated `CompressionType`.
pub async fn send_message(
    session: &mut Session,
    msg: &ServerMessage,
    serialization: SerializationType,
    compress: bool,
) -> Result<(), WsSendError> {
    match serialization {
        SerializationType::Json => send_json(session, msg, compress).await,
        SerializationType::Domain => {
            let bytes =
                kalamdb_serialization::encode_server_message(msg).map_err(|_| WsSendError)?;
            send_data_binary(session, bytes, compress).await
        },
    }
}

/// Send raw data with optional compression.
///
/// When `compress` is `true`, messages over 512 bytes are gzip compressed and
/// sent as binary frames.  When `false`, the raw payload is always sent as a
/// text frame, which is easier to inspect during development.
async fn send_data(
    session: &mut Session,
    data: Vec<u8>,
    compress: bool,
) -> Result<(), WsSendError> {
    // Fast path: no compression — reuse the encoded buffer as the text frame.
    // `String::from_utf8` keeps the allocation when the bytes are valid UTF-8.
    if !compress {
        let owned = match String::from_utf8(data) {
            Ok(text) => text,
            Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
        };
        return session.text(owned).await.map_err(|_| WsSendError);
    }

    let (payload, compressed) = maybe_compress(data);

    if compressed && is_gzip(&payload) {
        // Send compressed data as binary frame
        session.binary(payload).await.map_err(|_| WsSendError)
    } else {
        let owned = match String::from_utf8(payload) {
            Ok(text) => text,
            Err(error) => String::from_utf8_lossy(error.as_bytes()).into_owned(),
        };
        session.text(owned).await.map_err(|_| WsSendError)
    }
}

/// Send binary data (msgpack or already-binary) with optional gzip compression.
///
/// Always sends as a binary WebSocket frame (never text).
async fn send_data_binary(
    session: &mut Session,
    data: Vec<u8>,
    compress: bool,
) -> Result<(), WsSendError> {
    if !compress {
        return session.binary(data).await.map_err(|_| WsSendError);
    }

    let (payload, _compressed) = maybe_compress(data);
    session.binary(payload).await.map_err(|_| WsSendError)
}
