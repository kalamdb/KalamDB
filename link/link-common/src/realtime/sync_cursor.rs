use std::borrow::Borrow;

use kalamdb_commons::websocket_messages::SyncMode;

use super::{SyncCheckpoint, SyncFrame};
use crate::{
    error::{KalamLinkError, Result},
    models::{BatchStatus, ServerMessage},
    seq_tracking::SEQ_COLUMN,
    VersionId,
};

/// Shared by native and WASM. The cursor represents a complete result, so
/// a live change never advances it and a replacement ignores the old version.
#[derive(Clone)]
pub enum SyncCursor {
    AwaitingAck {
        resuming: bool,
        from: Option<VersionId>,
    },
    Loading {
        receipt: SyncCheckpoint,
        more: bool,
    },
    Ready(SyncCheckpoint),
}

fn invalid(message: &str) -> KalamLinkError {
    KalamLinkError::WebSocketError(message.into())
}

impl SyncCursor {
    pub fn checkpoint(&self) -> Option<&SyncCheckpoint> {
        match self {
            Self::Ready(receipt) => Some(receipt),
            _ => None,
        }
    }

    pub fn next_after(&self) -> Option<VersionId> {
        match self {
            Self::Loading {
                receipt,
                more: true,
            } => receipt.from,
            _ => None,
        }
    }

    pub fn accept<M: Borrow<ServerMessage>>(&mut self, message: M) -> Result<SyncFrame<M>> {
        let mut checkpoint = None;
        match (&mut *self, message.borrow()) {
            (_, ServerMessage::Error { code, message, .. }) => {
                return Err(invalid(&format!("{code} {message}")));
            },
            (
                Self::AwaitingAck { resuming, from },
                ServerMessage::SubscriptionAck {
                    sync: Some(sync),
                    batch_control,
                    ..
                },
            ) if !sync.sync_token.is_empty() => {
                let from = match sync.sync_mode {
                    SyncMode::Replace => None,
                    SyncMode::Merge if *resuming => *from,
                    SyncMode::Merge => return Err(invalid("Merge requires a previous receipt")),
                };
                *self = Self::Loading {
                    receipt: SyncCheckpoint {
                        sync_token: sync.sync_token.clone(),
                        from,
                        version_domain: batch_control.version_domain.clone(),
                    },
                    more: false,
                };
            },
            (
                Self::Loading { receipt, more },
                ServerMessage::InitialDataBatch {
                    rows,
                    batch_control,
                    ..
                },
            ) => {
                let mut cursor = receipt.from;
                for row in rows {
                    let next = row
                        .get(SEQ_COLUMN)
                        .and_then(|cell| cell.as_text())
                        .and_then(|s| VersionId::from_decimal_str(s).ok())
                        .ok_or_else(|| invalid("Invalid sync version"))?;
                    if cursor.is_some_and(|prev| prev >= next) {
                        return Err(invalid("Unordered sync rows"));
                    }
                    cursor = Some(next);
                }
                let valid = if batch_control.has_more {
                    !rows.is_empty() && batch_control.status.is_snapshot_loading()
                } else {
                    batch_control.status == BatchStatus::Ready
                };
                if !valid || batch_control.last_seq_id != cursor {
                    return Err(invalid("Invalid sync page boundary"));
                }
                receipt.from = cursor;
                *more = batch_control.has_more;
                if !*more {
                    checkpoint = Some(receipt.clone());
                    *self = Self::Ready(receipt.clone());
                }
            },
            (Self::Ready(_), ServerMessage::Change { .. }) => {},
            _ => return Err(invalid("Unexpected sync event")),
        }
        Ok(SyncFrame {
            message,
            checkpoint,
        })
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::websocket_messages::SyncAck;
    use serde_json::json;

    use super::*;
    use crate::models::{BatchControl, ChangeTypeRaw};

    fn ack(mode: SyncMode) -> ServerMessage {
        ServerMessage::SubscriptionAck {
            subscription_id: "notes".into(),
            total_rows: 0,
            batch_control: BatchControl::first(true),
            schema: vec![],
            sync: Some(SyncAck {
                sync_token: "next".into(),
                sync_mode: mode,
            }),
        }
    }

    fn page(versions: &[&str], last: Option<u64>, more: bool) -> ServerMessage {
        serde_json::from_value(json!({
            "type": "initial_data_batch",
            "subscription_id": "notes",
            "rows": versions.iter().map(|v| json!({"_version": v})).collect::<Vec<_>>(),
            "batch_control": {
                "batch_num": 0, "has_more": more,
                "status": if more { "loading" } else { "ready" },
                "last_seq_id": last.map(|v| v.to_string()),
            }
        }))
        .unwrap()
    }

    #[test]
    fn replacement_resets_cursor_and_publishes_only_at_ready() {
        let mut cursor = SyncCursor::AwaitingAck {
            resuming: true,
            from: Some(VersionId::from(100)),
        };
        let start = cursor.accept(ack(SyncMode::Replace)).unwrap();
        let json = serde_json::to_value(start).unwrap();
        assert_eq!(json["sync_mode"], "replace");
        assert!(json.get("checkpoint").is_none());
        let partial = page(&["1", "2"], Some(2), true);
        assert!(cursor.accept(&partial).unwrap().checkpoint.is_none());
        assert_eq!(cursor.next_after(), Some(VersionId::from(2)));
        assert!(cursor.checkpoint().is_none());

        let ready = cursor.accept(page(&["3"], Some(3), false)).unwrap();
        assert_eq!(serde_json::to_value(ready).unwrap()["checkpoint"]["from"], "3");
        let change = cursor
            .accept(ServerMessage::Change {
                subscription_id: "notes".into(),
                change_type: ChangeTypeRaw::Delete,
                rows: None,
                old_values: Some(Vec::new()),
            })
            .unwrap();
        assert!(change.checkpoint.is_none());
        assert_eq!(cursor.checkpoint().unwrap().from, Some(VersionId::from(3)));
        assert!(cursor.next_after().is_none());
    }

    #[test]
    fn invalid_pages_never_publish_a_receipt() {
        let mut cursor = SyncCursor::AwaitingAck {
            resuming: false,
            from: None,
        };
        assert!(cursor.accept(ack(SyncMode::Merge)).is_err());
        assert!(cursor.accept(page(&[], None, false)).is_err());
        cursor.accept(ack(SyncMode::Replace)).unwrap();
        for invalid in [
            page(&[], None, true),
            page(&["3", "2"], Some(2), false),
            page(&["2", "2"], Some(2), false),
            page(&["1"], Some(2), false),
            page(&["invalid"], None, false),
        ] {
            assert!(cursor.accept(invalid).is_err());
            assert!(cursor.checkpoint().is_none());
        }
    }

    #[test]
    fn empty_merge_preserves_the_committed_version() {
        let mut cursor = SyncCursor::AwaitingAck {
            resuming: true,
            from: Some(VersionId::from(7)),
        };
        cursor.accept(ack(SyncMode::Merge)).unwrap();
        assert!(cursor.accept(page(&["7"], Some(7), false)).is_err());
        let ready = cursor.accept(page(&[], Some(7), false)).unwrap();
        assert_eq!(ready.checkpoint.unwrap().from, Some(VersionId::from(7)));
    }
}
