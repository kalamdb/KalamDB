use kalamdb_commons::websocket_messages::InnerJoinPlan;

use super::{
    join_index::{join_value, JoinIndex},
    join_rows_materializer::{invalid, MAX_SOURCE_ROWS},
};
use crate::error::Result;

/// Re-root the tree at the changed input. Walk up its ancestors first,
/// then visit the remaining branches in the planner's parent-first order.
/// The path is always indexed in original plan order, regardless of anchor.
pub(super) struct JoinWalk<'a> {
    plan: &'a InnerJoinPlan,
    sources: &'a [JoinIndex],
    order: Vec<usize>,
    path: [u64; InnerJoinPlan::MAX_SOURCES],
    probes: usize,
}

impl<'a> JoinWalk<'a> {
    pub fn new(plan: &'a InnerJoinPlan, sources: &'a [JoinIndex]) -> Self {
        Self {
            plan,
            sources,
            order: Vec::with_capacity(sources.len()),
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
            self.order.clear();
            self.order.push(anchor);
            let mut index = anchor;
            while let Some(parent) = &self.plan.sources[index].parent {
                index = parent.source;
                self.order.push(index);
            }
            for index in 0..self.sources.len() {
                if !self.order.contains(&index) {
                    self.order.push(index);
                }
            }
            for token in &source.dirty {
                if source.rows.contains_key(token) {
                    self.path[anchor] = *token;
                    self.extend(1, &mut emit)?;
                }
            }
            if initial {
                // Every input is new. The root alone covers every combination.
                break;
            }
        }
        Ok(())
    }

    fn extend(&mut self, depth: usize, emit: &mut impl FnMut(&[u64]) -> Result<()>) -> Result<()> {
        if depth == self.order.len() {
            return emit(&self.path[..depth]);
        }
        let target = self.order[depth];
        let source = &self.plan.sources[target];
        let prior = self.order[depth - 1];
        let child = &self.plan.sources[prior];
        let (from, column, lookup) = match &child.parent {
            Some(parent) if parent.source == target => (prior, &child.key, &parent.column),
            _ => {
                let parent = source.parent.as_ref().ok_or_else(|| invalid("missing JOIN edge"))?;
                (parent.source, &parent.column, &source.key)
            },
        };
        let row = &self.sources[from].rows[&self.path[from]].row;
        let Some(key) = join_value(row, column)? else {
            return Ok(());
        };
        let input = &self.sources[target];
        for token in input.matches(source, lookup, key) {
            self.probes += 1;
            if self.probes > MAX_SOURCE_ROWS * InnerJoinPlan::MAX_SOURCES {
                return Err(invalid("excessive live JOIN fan-out"));
            }
            // If several inputs changed, the first one owns this combination.
            if target < self.order[0] && input.dirty.contains(&token) {
                continue;
            }
            self.path[target] = token;
            self.extend(depth + 1, emit)?;
        }
        Ok(())
    }
}
