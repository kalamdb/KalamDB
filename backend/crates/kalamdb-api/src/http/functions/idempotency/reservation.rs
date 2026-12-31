use bytes::Bytes;
use std::sync::Arc;

use super::{receipt_key::ReceiptKey, stored_response::StoredResponse, RECEIPTS};

/// RAII keeps a duplicate marker even if execution is cancelled or encoding fails.
pub(in crate::http::functions) struct Reservation {
    pub(super) key: Arc<ReceiptKey>,
    pub(super) response: Option<StoredResponse>,
}

impl Reservation {
    pub(in crate::http::functions) fn remember(
        &mut self,
        status: u16,
        content_type: &'static str,
        body: &Bytes,
    ) {
        self.response = Some(StoredResponse {
            status,
            content_type,
            body: body.clone(),
        });
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        RECEIPTS.lock().complete(self.key.clone(), self.response.take());
    }
}
