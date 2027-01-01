use std::collections::{HashMap, HashSet};

use kalamdb_commons::websocket_messages::{InnerJoinPlan, JoinLookup};
use serde_json::Value;

use super::join_index::join_value;
use crate::{error::Result, models::RowData};

/// One dependent edge. Multiple parent rows can reference the same key.
/// Only the first reference and the last removal change the live filter.
pub(super) struct JoinKeys {
    target: usize,
    pub column: String,
    members: HashMap<Value, HashSet<u64>>,
    changed: HashSet<Value>,
}

impl JoinKeys {
    pub fn new(target: usize, column: String) -> Self {
        Self {
            target,
            column,
            members: HashMap::new(),
            changed: HashSet::new(),
        }
    }

    pub fn insert(&mut self, row: &RowData, token: u64) -> Result<()> {
        if let Some(key) = join_value(row, &self.column)? {
            if let Some(members) = self.members.get_mut(key) {
                members.insert(token);
            } else {
                self.members.insert(key.clone(), HashSet::from([token]));
                self.toggle(key);
            }
        }
        Ok(())
    }

    pub fn remove(&mut self, row: &RowData, token: u64) {
        let key = row[&self.column].inner();
        if let Some(members) = self.members.get_mut(key) {
            members.remove(&token);
            if members.is_empty() {
                self.members.remove(key);
                self.toggle(key);
            }
        }
    }

    pub fn matches(&self, key: &Value) -> Option<&HashSet<u64>> {
        self.members.get(key)
    }

    // Removing and re-adding the same key within a batch cancels out.
    fn toggle(&mut self, key: &Value) {
        if !self.changed.remove(key) {
            self.changed.insert(key.clone());
        }
    }

    pub fn take_changes(&mut self, plan: &InnerJoinPlan) -> Option<(JoinLookup, Vec<Value>)> {
        if self.changed.is_empty() {
            return None;
        }
        let (keys, removed) = self.changed.drain().partition(|key| self.members.contains_key(key));
        Some((
            JoinLookup {
                source: self.target,
                primary_key: plan.sources[self.target].primary_key.clone(),
                keys,
            },
            removed,
        ))
    }
}
