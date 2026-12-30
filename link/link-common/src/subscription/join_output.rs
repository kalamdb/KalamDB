use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use kalamdb_commons::websocket_messages::{InnerJoinPlan, JoinSource};

use super::{
    join_index::JoinIndex,
    join_rows_materializer::{invalid, MAX_BYTES, MAX_SOURCE_ROWS},
    join_walk::JoinWalk,
    JoinDelta, JoinRowId,
};
use crate::{error::Result, models::RowData};

/// One cached projection per combination of source rows. A reverse index
/// finds every output affected by an input, even after that input is gone.
#[derive(Default)]
pub(super) struct JoinOutput {
    rows: HashMap<JoinRowId, (usize, Arc<RowData>)>,
    by_input: HashMap<u64, HashSet<JoinRowId>>,
    bytes: usize,
    initialized: bool,
    #[cfg(test)]
    pub projected: usize,
}

impl JoinOutput {
    pub fn snapshot(&self) -> Vec<RowData> {
        self.rows.values().map(|(_, row)| row.as_ref().clone()).collect()
    }

    pub fn reset_delta(&self) -> JoinDelta {
        JoinDelta {
            reset: true,
            upserts: self.rows.iter().map(|(id, (_, row))| (id.clone(), row.clone())).collect(),
            removed: Vec::new(),
        }
    }

    pub fn refresh(
        &mut self,
        plan: &InnerJoinPlan,
        sources: &mut [JoinIndex],
        mut delta: Option<&mut JoinDelta>,
    ) -> Result<()> {
        #[cfg(test)]
        {
            self.projected = 0;
        }
        if let Some(out) = &mut delta {
            out.reset = !self.initialized;
        }
        let mut stale = HashMap::new();
        if !self.rows.is_empty() {
            for input in sources.iter() {
                for token in &input.dirty {
                    self.invalidate(*token, delta.is_some().then_some(&mut stale));
                }
            }
            self.patch(plan, sources, delta.as_deref_mut())?;
        }
        if sources.iter().any(|input| !input.dirty.is_empty()) {
            self.rejoin(plan, sources, delta.as_deref_mut(), &mut stale)?;
            if let Some(out) = delta {
                out.removed = stale.into_keys().collect();
            }
        }
        for source in sources {
            // Avoid scanning a snapshot-sized hash table on later small edits.
            if self.initialized {
                source.dirty.clear();
            } else {
                source.dirty = HashSet::new();
            }
            source.edited.clear();
        }
        self.initialized = true;
        Ok(())
    }

    fn rejoin(
        &mut self,
        plan: &InnerJoinPlan,
        sources: &[JoinIndex],
        mut delta: Option<&mut JoinDelta>,
        stale: &mut HashMap<JoinRowId, Arc<RowData>>,
    ) -> Result<()> {
        let width = plan.sources.iter().map(|s| s.columns.len()).sum();
        JoinWalk::new(plan, sources).visit(!self.initialized, |path| {
            if self.rows.len() >= MAX_SOURCE_ROWS {
                return Err(invalid("result exceeds live JOIN row limit"));
            }
            let size = projection_bytes(path, sources);
            self.bytes += size;
            if self.bytes > MAX_BYTES {
                return Err(invalid("result exceeds live JOIN limit"));
            }

            let mut row = RowData::with_capacity(width);
            for (index, token) in path.iter().enumerate() {
                let input = &sources[index].rows[token].row;
                for (alias, name) in &plan.sources[index].columns {
                    row.insert(alias.clone(), input[name].clone());
                }
            }
            #[cfg(test)]
            {
                self.projected += 1;
            }
            let id = JoinRowId(Arc::from(path));
            for token in path {
                self.by_input.entry(*token).or_default().insert(id.clone());
            }
            let row = match stale.remove(&id) {
                Some(previous) if *previous == row => previous,
                _ => {
                    let row = Arc::new(row);
                    if let Some(out) = &mut delta {
                        out.upserts.insert(id.clone(), row.clone());
                    }
                    row
                },
            };
            self.rows.insert(id, (size, row));
            Ok(())
        })
    }

    fn invalidate(&mut self, token: u64, mut stale: Option<&mut HashMap<JoinRowId, Arc<RowData>>>) {
        let Some(matches) = self.by_input.remove(&token) else {
            return;
        };
        for id in matches {
            let Some((size, row)) = self.rows.remove(&id) else {
                continue;
            };
            self.bytes -= size;
            for other in id.0.iter() {
                if let Some(ids) = self.by_input.get_mut(other) {
                    ids.remove(&id);
                    if ids.is_empty() {
                        self.by_input.remove(other);
                    }
                }
            }
            if let Some(old) = &mut stale {
                old.insert(id, row);
            }
        }
    }

    /// Bound the entire fan-out before cloning any value. Use a wide
    /// accumulator because even a rejected patch can exceed 32 bits.
    fn patched_bytes(&self, sources: &[JoinIndex]) -> Result<usize> {
        let mut bytes = self.bytes as u64;
        for input in sources {
            for (token, &old) in &input.edited {
                if let Some(ids) = self.by_input.get(token) {
                    let count = ids.len() as u64;
                    bytes -= old as u64 * count;
                    bytes += input.rows[token].projected_bytes as u64 * count;
                }
            }
        }
        if bytes > MAX_BYTES as u64 {
            return Err(invalid("result exceeds live JOIN limit"));
        }
        Ok(bytes as usize)
    }

    /// No edge changed. Touch only the projected cells of rows that reference
    /// this input. Arc::make_mut preserves any earlier results the caller holds.
    fn patch(
        &mut self,
        plan: &InnerJoinPlan,
        sources: &[JoinIndex],
        mut delta: Option<&mut JoinDelta>,
    ) -> Result<()> {
        self.bytes = self.patched_bytes(sources)?;
        for (input, source) in sources.iter().zip(&plan.sources) {
            if source.columns.is_empty() {
                continue;
            }
            for (token, &old) in &input.edited {
                let Some(ids) = self.by_input.get(token) else {
                    continue;
                };
                let entry = &input.rows[token];
                if let Some(out) = &mut delta {
                    out.upserts.reserve(ids.len());
                }
                let mut update = |id: &JoinRowId, (size, projected): &mut (usize, Arc<RowData>)| {
                    *size = *size - old + entry.projected_bytes;
                    if patch_columns(projected, &entry.row, source) {
                        #[cfg(test)]
                        {
                            self.projected += 1;
                        }
                        if let Some(out) = &mut delta {
                            out.upserts.insert(id.clone(), projected.clone());
                        }
                    }
                };
                if ids.len() == self.rows.len() {
                    for (id, row) in &mut self.rows {
                        update(id, row);
                    }
                } else {
                    for id in ids {
                        let row =
                            self.rows.get_mut(id).ok_or_else(|| invalid("missing joined row"))?;
                        update(id, row);
                    }
                }
            }
        }
        Ok(())
    }
}

fn patch_columns(projected: &mut Arc<RowData>, row: &RowData, source: &JoinSource) -> bool {
    let mut changed = false;
    for (alias, name) in &source.columns {
        let value = &row[name];
        if &projected[alias] != value {
            // Every output already contains all planned aliases.
            Arc::make_mut(projected)
                .get_mut(alias)
                .expect("projected column")
                .clone_from(value);
            changed = true;
        }
    }
    changed
}

fn projection_bytes(path: &[u64], sources: &[JoinIndex]) -> usize {
    sources
        .iter()
        .zip(path)
        .map(|(input, token)| input.rows[token].projected_bytes)
        .sum()
}
