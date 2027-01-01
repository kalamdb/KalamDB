//! Apply mutations to one indexed source at a time. Publish only when every
//! source is ready and dependent filters reflect current upstream keys.
use kalamdb_commons::websocket_messages::{InnerJoinPlan, JoinLookup, JoinSource};
use serde_json::Value;
use std::{collections::HashSet, io};

use super::{
    indexed_join_row::IndexedJoinRow,
    join_index::{join_value, JoinIndex},
    join_keys::JoinKeys,
    join_output::JoinOutput,
    JoinDelta, LiveRowsEvent,
};
use crate::{
    error::{KalamLinkError, Result},
    models::{ChangeEvent, RowData},
};

pub(super) const MAX_SOURCE_ROWS: usize = 10_000;
pub(super) const MAX_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub(super) struct JoinRowsMaterializer {
    sources: Vec<JoinIndex>,
    bytes: usize,
    next_token: u64,
    output: Box<JoinOutput>,
    pub pending: Option<JoinLookup>,
}

// Count escaped bytes with the wire serializer without retaining a second
// copy of a row, a lookup filter or an entire handoff batch.
struct ByteCount(usize);

impl io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn encoded_size(value: &impl serde::Serialize) -> Result<usize> {
    let mut size = ByteCount(0);
    serde_json::to_writer(&mut size, value).map_err(|_| invalid("invalid row data"))?;
    Ok(size.0)
}

pub(super) fn invalid(reason: &str) -> KalamLinkError {
    KalamLinkError::WebSocketError(format!("Live INNER JOIN: {reason}"))
}

fn primary_key<'a>(row: &'a RowData, source: &JoinSource) -> Result<&'a Value> {
    join_value(row, &source.primary_key)?.ok_or_else(|| invalid("missing primary key"))
}

impl JoinRowsMaterializer {
    pub fn new(plan: &InnerJoinPlan) -> Self {
        let mut sources: Vec<_> = plan.sources.iter().map(|_| JoinIndex::default()).collect();
        for (index, source) in plan.sources.iter().enumerate() {
            if let Some(parent) = source.parent.as_ref().filter(|_| plan.needs_lookup(index)) {
                sources[parent.source]
                    .dependents
                    .push(JoinKeys::new(index, parent.column.clone()));
                sources[index].requested = Some(HashSet::new());
            }
        }
        Self {
            sources,
            ..Self::default()
        }
    }

    pub fn loading(&self) -> bool {
        self.sources.iter().any(|source| !source.ready)
    }

    fn remove(&mut self, source: &JoinSource, index: usize, id: &Value) -> Option<RowData> {
        let token = self.sources[index].token(id)?;
        let old = self.sources[index].remove(source, token)?;
        self.bytes -= old.source_bytes;
        Some(old.row)
    }

    fn measure(&mut self, source: &JoinSource, row: RowData) -> Result<IndexedJoinRow> {
        let source_bytes = encoded_size(&row)?;
        self.reserve(source_bytes)?;
        let mut projected_bytes = 1;
        for (alias, name) in &source.columns {
            let value = row.get(name).ok_or_else(|| invalid("missing output column"))?;
            projected_bytes += encoded_size(alias)? + encoded_size(value)? + 2;
            if projected_bytes > MAX_BYTES {
                return Err(invalid("result exceeds live JOIN limit"));
            }
        }
        Ok(IndexedJoinRow {
            row,
            source_bytes,
            projected_bytes,
        })
    }

    fn upsert(
        &mut self,
        source: &JoinSource,
        index: usize,
        mut row: RowData,
        old: Option<&RowData>,
    ) -> Result<()> {
        let id = primary_key(&row, source)?.clone();
        let old_id = match old {
            Some(previous) if previous.contains_key(&source.primary_key) => {
                primary_key(previous, source)?
            },
            _ => &id,
        };
        let existing = self.sources[index].token(&id);
        if let Some(token) = existing.filter(|&token| {
            old_id == &id && self.sources[index].same_edges(source, token, &row, old.is_some())
        }) {
            // A rename has no effect on join membership or lookup filters.
            let input = &mut self.sources[index];
            // Snapshot/live overlaps can repeat an unchanged input. Avoid
            // serializing it again or walking its entire output fan-out.
            let current = &input.rows[&token].row;
            if (old.is_some() || current.len() == row.len())
                && row.iter().all(|(key, value)| current.get(key) == Some(value))
            {
                return Ok(());
            }
            let mut prior = input.rows.remove(&token).ok_or_else(|| invalid("missing input"))?;
            self.bytes -= prior.source_bytes;
            if old.is_some() {
                prior.row.extend(row);
                row = prior.row;
            }
            let entry = self.measure(source, row)?;
            let input = &mut self.sources[index];
            input.rows.insert(token, entry);
            if !input.dirty.contains(&token) {
                input.edited.entry(token).or_insert(prior.projected_bytes);
            }
            return Ok(());
        }
        let prior = self.remove(source, index, old_id);
        if old_id != &id {
            self.remove(source, index, &id);
        }
        if let (Some(_), Some(mut prior)) = (old, prior) {
            prior.extend(row);
            row = prior;
        }
        // Old feeds can deliver buffered changes until the replacement
        // takes over. Never restore a key whose last reference was removed.
        if let Some(keys) = &self.sources[index].requested {
            if !join_value(&row, &source.key)?.is_some_and(|key| keys.contains(key)) {
                return Ok(());
            }
        }
        if self.sources[index].rows.len() >= MAX_SOURCE_ROWS {
            return Err(invalid("source data exceeds live JOIN limit"));
        }
        let entry = self.measure(source, row)?;
        let token = existing.unwrap_or_else(|| {
            self.next_token += 1;
            self.next_token
        });
        self.sources[index].insert(source, id, token, entry)
    }

    /// Refresh in dependency order. Changes while loading are coalesced, so
    /// there is at most one outstanding lookup per group. Never subscribe to
    /// unrelated keys, including NULL, or resend when a key is still referenced.
    fn refresh_lookup(&mut self, plan: &InnerJoinPlan) -> Result<bool> {
        let change = self
            .sources
            .iter_mut()
            .flat_map(|input| &mut input.dependents)
            .find_map(|edge| edge.take_changes(plan));
        let Some((delta, removed)) = change else {
            return Ok(false);
        };

        let target = &mut self.sources[delta.source];
        let source = &plan.sources[delta.source];
        for key in &removed {
            self.bytes -= target.evict(source, key);
        }
        let keys = target.requested.as_mut().ok_or_else(|| invalid("missing lookup filter"))?;
        for key in removed {
            keys.remove(&key);
        }
        keys.extend(delta.keys.iter().cloned());
        if keys.len() > JoinLookup::MAX_KEYS {
            return Err(invalid("too many dependent keys"));
        }
        if encoded_size(keys)? > JoinLookup::MAX_KEY_BYTES {
            return Err(invalid("lookup keys exceed byte limit"));
        }
        target.ready = false;
        self.pending = Some(delta);
        Ok(true)
    }

    /// A disjoint key set needs only one normal subscription.
    pub fn live_filter(&self, delta: &JoinLookup) -> Option<JoinLookup> {
        let keys = self.sources[delta.source].requested.as_ref()?;
        (keys.len() > delta.keys.len()).then(|| JoinLookup {
            source: delta.source,
            primary_key: delta.primary_key.clone(),
            keys: keys.iter().cloned().collect(),
        })
    }

    pub fn reserve(&mut self, bytes: usize) -> Result<()> {
        self.bytes += bytes;
        if self.bytes > MAX_BYTES {
            return Err(invalid("source data exceeds live JOIN limit"));
        }
        Ok(())
    }

    pub fn release(&mut self, bytes: usize) {
        self.bytes -= bytes;
    }

    /// Return true when a consistent result is ready. Snapshot callers pass
    /// None to avoid building a change map they would immediately discard.
    pub fn apply_events(
        &mut self,
        plan: &InnerJoinPlan,
        index: usize,
        events: impl IntoIterator<Item = ChangeEvent>,
        delta: Option<&mut JoinDelta>,
    ) -> Result<bool> {
        let source = &plan.sources[index];
        for event in events {
            match event {
                ChangeEvent::Ack { .. } => return Ok(false),
                ChangeEvent::InitialDataBatch {
                    rows,
                    batch_control,
                    ..
                } => {
                    for row in rows {
                        self.upsert(source, index, row, None)?;
                    }
                    self.sources[index].ready = !batch_control.has_more;
                },
                ChangeEvent::Insert { rows, .. } => {
                    for row in rows {
                        self.upsert(source, index, row, None)?;
                    }
                },
                ChangeEvent::Update { rows, old_rows, .. } => {
                    for (idx, row) in rows.into_iter().enumerate() {
                        self.upsert(source, index, row, old_rows.get(idx))?;
                    }
                },
                ChangeEvent::Delete { old_rows, .. } => {
                    for row in old_rows {
                        self.remove(source, index, primary_key(&row, source)?);
                    }
                },
                ChangeEvent::Error { code, message, .. } => {
                    return Err(invalid(&format!("{code}: {message}")))
                },
                ChangeEvent::Unknown { .. } => return Err(invalid("unknown source event")),
            }
        }
        if self.loading() || self.refresh_lookup(plan)? {
            return Ok(false);
        }
        self.output.refresh(plan, &mut self.sources, delta)?;
        Ok(true)
    }

    pub fn snapshot(&self, plan: &InnerJoinPlan) -> LiveRowsEvent {
        LiveRowsEvent::Rows {
            subscription_id: plan.sources[0].id.clone(),
            rows: self.output.snapshot(),
            last_seq_id: None,
        }
    }

    pub fn reset_delta(&self) -> JoinDelta {
        self.output.reset_delta()
    }
}

#[cfg(test)]
#[path = "join_rows_materializer_tests.rs"]
mod tests;
