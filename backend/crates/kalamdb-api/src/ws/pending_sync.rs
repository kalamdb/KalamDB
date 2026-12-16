use kalamdb_commons::{
    websocket_messages::{SyncAck, SyncMode},
    SerializationType,
};
use uuid::Uuid;

/// Registration holds the previous receipt only until storage chooses the load mode.
pub(super) struct PendingSync {
    pub encoding: SerializationType,
    pub token: String,
    pub previous: Option<String>,
}

impl PendingSync {
    pub fn new(previous: Option<String>, encoding: SerializationType) -> Self {
        Self {
            encoding,
            token: Uuid::new_v4().simple().to_string(),
            previous,
        }
    }

    pub fn acknowledge(self, replace: bool) -> SyncAck {
        SyncAck {
            sync_token: self.token,
            sync_mode: if replace {
                SyncMode::Replace
            } else {
                SyncMode::Merge
            },
        }
    }
}
