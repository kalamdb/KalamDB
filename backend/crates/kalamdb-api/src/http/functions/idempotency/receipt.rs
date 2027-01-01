use super::{replay_scope::ReplayScope, stored_response::StoredResponse};

pub(super) struct Receipt {
    pub digest: [u8; 32],
    // An overlapping policy mutation allows execution, but never a replay.
    pub scope: Option<ReplayScope>,
    // Pending, cancelled, oversized and invalidated calls must never become a fresh write.
    pub response: Option<StoredResponse>,
}
