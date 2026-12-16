//! Decode shared WebSocket frames directly into Link cells.

use crate::{
    error::{KalamLinkError, Result},
    models::ServerMessage,
};

pub fn decode_server_message(bytes: &[u8]) -> Result<ServerMessage> {
    kalamdb_serialization::decode_server_message_as(bytes)
        .map_err(|error| KalamLinkError::SerializationError(error.to_string()))
}
