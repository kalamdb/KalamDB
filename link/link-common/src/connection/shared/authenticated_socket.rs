use super::registry::VerifiedBinding;
use crate::{connection::WebSocketStream, models::SerializationType};

/// Capabilities apply to this authenticated upgrade, including after failover.
pub(super) struct AuthenticatedSocket {
    pub stream: WebSocketStream,
    pub serialization: SerializationType,
    pub sync_codec: SerializationType,
    pub binding: Option<VerifiedBinding>,
    pub replay_pages: bool,
}
