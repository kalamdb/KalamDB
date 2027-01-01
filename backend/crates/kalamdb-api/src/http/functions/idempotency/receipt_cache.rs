use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Instant,
};

use kalamdb_commons::UserId;

use super::{
    receipt::Receipt, receipt_key::ReceiptKey, replay_scope::ReplayScope,
    stored_response::StoredResponse, RECEIPT_TTL,
};

const MAX_RESPONSES: usize = 1_024;
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;
const MAX_USER_BYTES: usize = 4 * MAX_RESPONSE_BYTES;
const MAX_TOTAL_BYTES: usize = 32 * MAX_RESPONSE_BYTES;
// Separately bound small duplicate markers. Never evict an unexpired marker to
// admit a new write. Callers can back off before any side effects take place.
const MAX_KEYS: usize = 65_536;
pub(super) const MAX_USER_KEYS: usize = 4096;

#[derive(Default)]
pub(super) struct ReceiptCache {
    pub entries: HashMap<Arc<ReceiptKey>, Receipt>,
    expires: VecDeque<(Instant, Arc<ReceiptKey>)>,
    responses: VecDeque<(Arc<ReceiptKey>, usize)>,
    bytes: usize,
    user_bytes: HashMap<UserId, usize>,
    user_keys: HashMap<UserId, usize>,
}

impl ReceiptCache {
    pub fn expire(&mut self, now: Instant) {
        while let Some((deadline, key)) = self.expires.front() {
            if *deadline > now {
                break;
            }
            let key = key.clone();
            self.expires.pop_front();
            let Some(entry) = self.entries.remove(&key) else {
                continue;
            };
            if let Some(count) = self.user_keys.get_mut(&key.user) {
                *count -= 1;
                if *count == 0 {
                    self.user_keys.remove(&key.user);
                }
            }
            if entry.response.is_some() {
                // Completions and expirations have the same FIFO order.
                let (_, len) = self.responses.pop_front().expect("retained response");
                self.release_bytes(&key.user, len);
            }
        }
    }

    fn release_bytes(&mut self, user: &UserId, len: usize) {
        self.bytes -= len;
        if let Some(size) = self.user_bytes.get_mut(user) {
            *size -= len;
            if *size == 0 {
                self.user_bytes.remove(user);
            }
        }
    }

    pub fn reserve(
        &mut self,
        key: Arc<ReceiptKey>,
        digest: [u8; 32],
        scope: Option<ReplayScope>,
    ) -> bool {
        if self.user_keys.get(&key.user).is_some_and(|n| *n >= MAX_USER_KEYS)
            || self.entries.len() >= MAX_KEYS
        {
            return false;
        }
        *self.user_keys.entry(key.user.clone()).or_default() += 1;
        self.entries.insert(
            key,
            Receipt {
                digest,
                scope,
                response: None,
            },
        );
        true
    }

    pub fn complete(&mut self, key: Arc<ReceiptKey>, response: Option<StoredResponse>) {
        if let Some(body) = response {
            let len = body.body.len();
            let current = self.user_bytes.get(&key.user).copied().unwrap_or_default();
            if len <= MAX_RESPONSE_BYTES
                && current + len <= MAX_USER_BYTES
                && self.entries.get(&key).is_some_and(|entry| entry.scope.is_some())
            {
                // Retire only the payload. A high call rate must not turn duplicate
                // writes into new operations or disable caching for the entire TTL.
                while self.responses.len() >= MAX_RESPONSES || self.bytes + len > MAX_TOTAL_BYTES {
                    let Some((oldest, size)) = self.responses.pop_front() else {
                        break;
                    };
                    if let Some(entry) = self.entries.get_mut(&oldest) {
                        entry.response = None;
                    }
                    self.release_bytes(&oldest.user, size);
                }
                if let Some(entry) = self.entries.get_mut(&key) {
                    entry.response = Some(body);
                    self.responses.push_back((key.clone(), len));
                    self.bytes += len;
                    *self.user_bytes.entry(key.user.clone()).or_default() += len;
                }
            }
        }
        self.expires.push_back((Instant::now() + RECEIPT_TTL, key));
    }
}
