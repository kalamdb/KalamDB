use std::sync::{
    atomic::{AtomicU32, Ordering},
    Arc,
};

use kalamdb_live::SharedConnectionState;

/// Unclaimed slots are returned on failed or cancelled registration. Once
/// attached, the connection map owns the slot until the route is removed.
pub(crate) struct SubscriptionSlots {
    counter: Arc<AtomicU32>,
    remaining: u32,
}

impl SubscriptionSlots {
    pub(super) fn reserve(counter: Arc<AtomicU32>, slots: u32, limit: u32) -> Option<Self> {
        counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_add(slots).filter(|n| *n <= limit)
            })
            .ok()?;
        Some(Self {
            counter,
            remaining: slots,
        })
    }

    pub(crate) fn attach(&mut self, connection: &SharedConnectionState, id: &str) -> bool {
        if self.remaining == 0 || !connection.attach_subscription_counter(id, self.counter.clone())
        {
            return false;
        }
        self.remaining -= 1;
        true
    }
}

impl Drop for SubscriptionSlots {
    fn drop(&mut self) {
        if self.remaining != 0 {
            self.counter.fetch_sub(self.remaining, Ordering::Relaxed);
        }
    }
}
