use kalamdb_commons::websocket_messages::InnerJoinPlan;

use super::{
    join_index::{join_value, JoinIndex},
    join_rows_materializer::{invalid, MAX_SOURCE_ROWS},
};
use crate::error::Result;

/// Grow a connected subtree from the changed row. Keep path slots in plan order
/// even when a selective sibling is visited before a high fan-out edge.
pub(super) struct JoinWalk<'a> {
    plan: &'a InnerJoinPlan,
    sources: &'a [JoinIndex],
    path: [u64; InnerJoinPlan::MAX_SOURCES],
    probes: usize,
}

impl<'a> JoinWalk<'a> {
    pub fn new(plan: &'a InnerJoinPlan, sources: &'a [JoinIndex]) -> Self {
        Self {
            plan,
            sources,
            path: [0; InnerJoinPlan::MAX_SOURCES],
            probes: 0,
        }
    }

    pub fn visit(
        &mut self,
        initial: bool,
        mut emit: impl FnMut(&[u64]) -> Result<()>,
    ) -> Result<()> {
        if self.sources.iter().any(|source| source.rows.is_empty()) {
            return Ok(());
        }
        for (anchor, source) in self.sources.iter().enumerate() {
            if source.dirty.is_empty() {
                continue;
            }
            for token in &source.dirty {
                if source.rows.contains_key(token) {
                    self.path[anchor] = *token;
                    self.extend(anchor, 1 << anchor, &mut emit)?;
                }
            }
            if initial {
                // Every input is new. The root alone covers every combination.
                break;
            }
        }
        Ok(())
    }

    fn extend(
        &mut self,
        anchor: usize,
        visited: u16,
        emit: &mut impl FnMut(&[u64]) -> Result<()>,
    ) -> Result<()> {
        if visited.count_ones() as usize == self.sources.len() {
            return emit(&self.path[..self.sources.len()]);
        }
        // At most seven edges. Compare index bucket sizes without enumerating
        // their rows. An empty bucket rules out this entire partial match.
        let mut best = None;
        let mut smallest = usize::MAX;
        for (index, child) in self.plan.sources.iter().enumerate().skip(1) {
            let parent = child.parent.as_ref().ok_or_else(|| invalid("missing JOIN edge"))?;
            let (from, target, column, lookup) =
                match (visited & (1 << parent.source) != 0, visited & (1 << index) != 0) {
                    (true, false) => (parent.source, index, &parent.column, &child.key),
                    (false, true) => (index, parent.source, &child.key, &parent.column),
                    _ => continue,
                };
            let row = &self.sources[from].rows[&self.path[from]].row;
            let Some(key) = join_value(row, column)? else {
                return Ok(());
            };
            let (count, tokens) =
                self.sources[target].matches(&self.plan.sources[target], lookup, key);
            if count == 0 {
                return Ok(());
            }
            if count < smallest {
                smallest = count;
                best = Some((target, tokens));
            }
        }
        let (target, tokens) = best.ok_or_else(|| invalid("missing JOIN edge"))?;
        let input = &self.sources[target];
        for token in tokens {
            self.probes += 1;
            if self.probes > MAX_SOURCE_ROWS * InnerJoinPlan::MAX_SOURCES {
                return Err(invalid("excessive live JOIN fan-out"));
            }
            // If several inputs changed, the first one owns this combination.
            if target < anchor && input.dirty.contains(&token) {
                continue;
            }
            self.path[target] = token;
            self.extend(anchor, visited | (1 << target), emit)?;
        }
        Ok(())
    }
}
