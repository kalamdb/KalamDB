use super::{
    join_rows_materializer::{encoded_size, invalid, JoinRowsMaterializer, MAX_SOURCE_ROWS},
    JoinDelta,
};
use crate::{error::Result, models::ChangeEvent};
use kalamdb_commons::websocket_messages::InnerJoinPlan;

/// A replacement is live before the old feed is retired. Hold its changes
/// until the missing keys' snapshot is complete. Applying them last prevents
/// stale pages or late removals from overwriting a newer value.
pub(super) struct JoinHandoff {
    source: usize,
    pub(super) previous: String,
    pub(super) snapshot: String,
    live: String,
    changes: Vec<ChangeEvent>,
    bytes: usize,
}

impl JoinHandoff {
    pub fn new(source: usize, previous: String, snapshot: String, live: String) -> Box<Self> {
        Box::new(Self {
            source,
            previous,
            snapshot,
            live,
            changes: Vec::new(),
            bytes: 0,
        })
    }

    pub fn route(&self, id: &str) -> Option<usize> {
        (id == self.previous || id == self.snapshot).then_some(self.source)
    }

    /// Route overlapping frames here so the row index never needs to
    /// distinguish physical subscription IDs or reorder notifications.
    pub fn deliver(
        active: &mut Option<Box<Self>>,
        rows: &mut JoinRowsMaterializer,
        plan: &InnerJoinPlan,
        index: usize,
        event: ChangeEvent,
        delta: Option<&mut JoinDelta>,
    ) -> Result<bool> {
        let last_page = matches!(&event, ChangeEvent::InitialDataBatch {batch_control, ..}
            if !batch_control.has_more);
        if let Some(handoff) =
            active.take_if(|h| last_page && event.subscription_id() == Some(&h.snapshot))
        {
            rows.release(handoff.bytes);
            return rows.apply_events(
                plan,
                index,
                std::iter::once(event).chain(handoff.changes),
                delta,
            );
        }

        let Some(handoff) = active.as_mut().filter(|h| event.subscription_id() == Some(&h.live))
        else {
            return rows.apply_events(plan, index, [event], delta);
        };
        let bytes = match &event {
            ChangeEvent::Insert { rows, .. } => encoded_size(rows)?,
            ChangeEvent::Update { rows, old_rows, .. } => encoded_size(&(rows, old_rows))?,
            ChangeEvent::Delete { old_rows, .. } => encoded_size(old_rows)?,
            ChangeEvent::InitialDataBatch { .. } => {
                return Err(invalid("unexpected live-only snapshot"))
            },
            _ => return rows.apply_events(plan, index, [event], delta),
        };
        if handoff.changes.len() >= MAX_SOURCE_ROWS {
            return Err(invalid("too many changes during lookup"));
        }
        rows.reserve(bytes)?;
        handoff.bytes += bytes;
        handoff.changes.push(event);
        Ok(false)
    }
}
