use std::{collections::VecDeque, sync::Arc};

/// Each gap waits for a fixed FIFO prefix. Replenishing another route cannot
/// move that boundary. All producers share one receiver and one read offset.
#[derive(Default)]
pub(super) struct PendingGaps {
    delivered: u64,
    notices: VecDeque<(u64, Arc<str>)>,
}

impl PendingGaps {
    pub(super) fn push(&mut self, id: Arc<str>, queued: usize) {
        self.notices.push_back((self.delivered + queued as u64, id));
    }

    pub(super) fn advance(&mut self, count: usize) {
        self.delivered += count as u64;
    }

    pub(super) fn pop_ready(&mut self) -> Option<Arc<str>> {
        self.notices.pop_front_if(|(end, _)| *end <= self.delivered).map(|(_, id)| id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authorization_gap_ignores_later_backlog_and_preserves_order() {
        let mut pending = PendingGaps::default();
        pending.push("rooms".into(), 129);
        pending.advance(128);
        assert!(pending.pop_ready().is_none());
        // Another feed replenishes the queue before the next drain.
        pending.push("posts".into(), 129);
        pending.advance(128);
        assert_eq!(pending.pop_ready().as_deref(), Some("rooms"));
        assert!(pending.pop_ready().is_none());
        pending.advance(1);
        assert_eq!(pending.pop_ready().as_deref(), Some("posts"));
    }
}
