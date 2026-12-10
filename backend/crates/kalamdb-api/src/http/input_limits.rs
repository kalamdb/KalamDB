//! Shared transport-side validation. Parser allocation limits live in
//! kalamdb-serialization; this module bounds the bytes and identifiers that
//! reach those parsers.

use std::collections::HashSet;

use actix_web::web;
use bytes::BytesMut;
use futures_util::StreamExt;
use kalamdb_serialization::{decode_bounded_json_as, DomainDecodeBudget};
use serde::de::DeserializeOwned;

pub(crate) const MAX_EXTERNAL_ID_BYTES: usize = 128;
pub(crate) const MAX_MULTIPART_FIELDS: usize = 64;
pub(crate) const MAX_MULTIPART_FIELD_NAME_BYTES: usize = 256;
pub(crate) const MAX_IDEMPOTENCY_KEY_BYTES: usize = 256;

pub(crate) fn valid_external_id(value: &str, max_bytes: usize) -> bool {
    !value.trim().is_empty()
        && value.len() <= max_bytes
        && !value.chars().any(char::is_control)
}

/// Reject duplicates, invalid names, and excessive parts before reading
/// their contents. Unknown fields must also be rejected by the caller.
#[derive(Default)]
pub(crate) struct MultipartFields {
    seen: HashSet<String>,
}

impl MultipartFields {
    pub(crate) fn accept(&mut self, name: &str) -> Result<(), &'static str> {
        if !valid_external_id(name, MAX_MULTIPART_FIELD_NAME_BYTES) {
            return Err("Invalid multipart field name");
        }
        if self.seen.len() >= MAX_MULTIPART_FIELDS {
            return Err("Too many multipart fields");
        }
        if !self.seen.insert(name.to_owned()) {
            return Err("Duplicate multipart field");
        }
        Ok(())
    }
}

/// Accumulate only a bounded HTTP payload, then decode directly into T.
/// This is also safe for chunked requests with no Content-Length.
pub(crate) async fn read_bounded_json<T: DeserializeOwned>(
    mut payload: web::Payload,
    max_bytes: usize,
) -> Result<T, String> {
    let mut data = BytesMut::new();
    while let Some(chunk) = payload.next().await {
        let chunk = chunk.map_err(|_| "Failed to read JSON request body".to_string())?;
        if chunk.len() > max_bytes.saturating_sub(data.len()) {
            return Err("JSON request body exceeds maximum size".to_string());
        }
        data.extend_from_slice(&chunk);
    }
    decode_bounded_json_as(
        &data,
        DomainDecodeBudget {
            max_wire_bytes: max_bytes,
            ..DomainDecodeBudget::default()
        },
    )
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identifiers_are_bounded_by_utf8_bytes_and_reject_controls() {
        assert!(valid_external_id("messages-1", MAX_EXTERNAL_ID_BYTES));
        assert!(!valid_external_id("", MAX_EXTERNAL_ID_BYTES));
        assert!(!valid_external_id("  ", MAX_EXTERNAL_ID_BYTES));
        assert!(!valid_external_id("hello\nworld", MAX_EXTERNAL_ID_BYTES));
        assert!(valid_external_id(&"a".repeat(MAX_EXTERNAL_ID_BYTES), MAX_EXTERNAL_ID_BYTES));
        assert!(!valid_external_id(&"é".repeat(MAX_EXTERNAL_ID_BYTES), MAX_EXTERNAL_ID_BYTES));
    }

    #[test]
    fn multipart_fields_reject_duplicates_and_stop_at_the_limit() {
        let mut fields = MultipartFields::default();
        assert!(fields.accept("sql").is_ok());
        assert!(fields.accept("sql").is_err());
        assert!(fields.accept("").is_err());
        for index in 1..MAX_MULTIPART_FIELDS {
            assert!(fields.accept(&format!("file:{index}")).is_ok());
        }
        assert!(fields.accept("extra").is_err());
    }
}
