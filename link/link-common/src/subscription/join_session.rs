//! State shared by native and WebAssembly live-row transports. Each transport
//! owns its socket, acknowledgements and cancellation, never JOIN semantics.
use std::collections::HashSet;

use super::{
    join_handoff::JoinHandoff,
    join_rows_materializer::{invalid, JoinRowsMaterializer},
    JoinDelta, JoinRebind, JoinStep, LiveRowsEvent,
};
use crate::{
    error::Result,
    models::{ChangeEvent, ClientMessage, ServerMessage, SubscriptionOptions, SubscriptionRequest},
    realtime::SubscriptionRecovery,
};
use kalamdb_commons::websocket_messages::{InnerJoinPlan, JoinLookup, MaterializedRequest};

pub struct JoinSession {
    plan: InnerJoinPlan,
    ids: Vec<String>,
    rows: JoinRowsMaterializer,
    handoff: Option<Box<JoinHandoff>>,
    revision: u64,
}

impl JoinSession {
    pub fn new(plan: InnerJoinPlan) -> Result<Self> {
        let mut ids = HashSet::new();
        let mut outputs = HashSet::new();
        if !(2..=InnerJoinPlan::MAX_SOURCES).contains(&plan.sources.len()) {
            return Err(invalid("invalid plan size"));
        }
        for (index, source) in plan.sources.iter().enumerate() {
            if source.id.is_empty()
                || !ids.insert(&source.id)
                || source.primary_key.is_empty()
                || source.key.is_empty()
                || source.columns.keys().any(|k| !outputs.insert(k))
                || match &source.parent {
                    None => index != 0,
                    Some(parent) => parent.source >= index || parent.column.is_empty(),
                }
            {
                return Err(invalid("invalid plan"));
            }
        }
        Ok(Self {
            ids: plan.sources.iter().map(|source| source.id.clone()).collect(),
            rows: JoinRowsMaterializer::new(&plan),
            handoff: None,
            revision: 0,
            plan,
        })
    }

    pub fn frame(message: ClientMessage, join_lookup: Option<JoinLookup>) -> Result<String> {
        serde_json::to_string(&MaterializedRequest {
            message,
            client_join_v1: true,
            join_lookup,
        })
        .map_err(|_| invalid("cannot encode request"))
    }

    /// A replacement plan always precedes its source data. The old root can
    /// still have pages, changes or a delivery gap in transit under the same ID.
    pub fn stale_before_plan(message: &ServerMessage) -> bool {
        match message {
            ServerMessage::Error { code, .. } => {
                matches!(code.as_str(), "DELIVERY_GAP" | "BATCH_FETCH_FAILED" | "CURSOR_EXPIRED")
            },
            _ => true,
        }
    }

    pub fn ids(&self) -> &[String] {
        &self.ids
    }

    pub fn snapshot_id(&self) -> Option<&str> {
        self.handoff.as_ref().map(|handoff| handoff.snapshot.as_str())
    }

    pub fn previous_id(&self) -> Option<&str> {
        self.handoff.as_ref().map(|handoff| handoff.previous.as_str())
    }

    pub fn loading(&self) -> bool {
        self.rows.loading()
    }

    pub fn source_index(&self, id: &str) -> Option<usize> {
        self.ids
            .iter()
            .position(|active| active == id)
            .or_else(|| self.handoff.as_ref()?.route(id))
    }

    pub fn receive(
        &mut self,
        message: ServerMessage,
        delta: Option<&mut JoinDelta>,
    ) -> Result<JoinStep> {
        let Some(side) = message.subscription_id().and_then(|id| self.source_index(id)) else {
            return Ok(JoinStep::Waiting);
        };
        let event = ChangeEvent::from_server_message(message)
            .ok_or_else(|| invalid("invalid source frame"))?;
        let next = match &event {
            ChangeEvent::Error { code, message, .. }
                if SubscriptionRecovery::from_error(code, message).is_some() =>
            {
                return Ok(JoinStep::Recover)
            },
            ChangeEvent::InitialDataBatch {
                subscription_id,
                batch_control,
                ..
            } if batch_control.has_more => JoinStep::NextPage(
                subscription_id.clone(),
                batch_control.last_seq_id.ok_or_else(|| invalid("missing page cursor"))?,
            ),
            _ => JoinStep::Waiting,
        };
        if JoinHandoff::deliver(&mut self.handoff, &mut self.rows, &self.plan, side, event, delta)?
        {
            Ok(JoinStep::Ready)
        } else {
            Ok(next)
        }
    }

    pub fn snapshot(&self) -> LiveRowsEvent {
        self.rows.snapshot(&self.plan)
    }
    pub fn reset_delta(&self) -> JoinDelta {
        self.rows.reset_delta()
    }

    /// Preparing a command is side-effect free. A cancelled send can be retried.
    pub fn pending(&self, sql: &str, options: Option<&SubscriptionOptions>) -> Option<JoinRebind> {
        let lookup = self.rows.pending.as_ref()?;
        let index = lookup.source;
        let next = format!("{}:{}", self.plan.sources[index].id, self.revision);
        Some(JoinRebind {
            previous: self.ids[index].clone(),
            subscription: SubscriptionRequest {
                id: next.clone(),
                sql: sql.to_owned(),
                options: options.cloned(),
            },
            delta: JoinLookup {
                source: index,
                primary_key: lookup.primary_key.clone(),
                keys: lookup.keys.clone(),
            },
            live: self.rows.live_filter(lookup).map(|filter| (format!("{next}:live"), filter)),
        })
    }

    pub fn sent(&mut self, (next, live): (String, Option<String>)) {
        let lookup = self.rows.pending.take().expect("pending JOIN lookup");
        let index = lookup.source;
        if let Some(id) = live {
            let previous = std::mem::replace(&mut self.ids[index], id.clone());
            self.handoff = Some(JoinHandoff::new(index, previous, next, id));
        } else {
            self.ids[index] = next;
        }
        self.revision += 1;
    }

    #[cfg(feature = "tokio-runtime")]
    pub(super) fn discard(&mut self) {
        self.rows = Default::default();
        self.handoff = None;
    }
}
