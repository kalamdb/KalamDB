use serde::Serialize;

use super::SyncCheckpoint;

/// WASM borrows the decoded message, native callers can take ownership.
/// Only the final page carries a checkpoint safe to commit.
#[derive(Serialize)]
pub struct SyncFrame<M> {
    #[serde(flatten)]
    pub message: M,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<SyncCheckpoint>,
}
