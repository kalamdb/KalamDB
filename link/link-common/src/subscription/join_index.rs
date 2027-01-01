use std::collections::{HashMap, HashSet};

use kalamdb_commons::websocket_messages::JoinSource;
use serde_json::Value;

use super::{
    indexed_join_row::IndexedJoinRow, join_keys::JoinKeys, join_rows_materializer::invalid,
};
use crate::{error::Result, models::RowData};

/// Tokens are local to one materialization. Index entries and output identities
/// keep only these small numbers, even when the SQL primary key is long text.
#[derive(Default)]
pub(super) struct JoinIndex {
    pub rows: HashMap<u64, IndexedJoinRow>,
    by_pk: HashMap<Value, u64>,
    by_key: HashMap<Value, HashSet<u64>>,
    pub ready: bool,
    pub dependents: Vec<JoinKeys>,
    pub requested: Option<HashSet<Value>>,
    /// Rejoin these inputs. Payload-only edits can patch existing output directly.
    pub dirty: HashSet<u64>,
    /// First projected size before any coalesced edits, by input token.
    pub edited: HashMap<u64, usize>,
}

impl JoinIndex {
    pub fn token(&self, id: &Value) -> Option<u64> {
        self.by_pk.get(id).copied()
    }

    pub fn same_edges(&self, source: &JoinSource, token: u64, row: &RowData, patch: bool) -> bool {
        let prior = &self.rows[&token].row;
        let same =
            |name: &str| (patch && !row.contains_key(name)) || row.get(name) == prior.get(name);
        same(&source.key) && self.dependents.iter().all(|keys| same(&keys.column))
    }

    pub fn remove(&mut self, source: &JoinSource, token: u64) -> Option<IndexedJoinRow> {
        let entry = self.rows.remove(&token)?;
        self.by_pk.remove(entry.row[&source.primary_key].inner());
        if source.key != source.primary_key {
            let key = entry.row[&source.key].inner();
            if let Some(ids) = self.by_key.get_mut(key) {
                ids.remove(&token);
                if ids.is_empty() {
                    self.by_key.remove(key);
                }
            }
        }
        for keys in &mut self.dependents {
            keys.remove(&entry.row, token);
        }
        self.dirty.insert(token);
        self.edited.remove(&token);
        Some(entry)
    }

    pub fn insert(
        &mut self,
        source: &JoinSource,
        id: Value,
        token: u64,
        entry: IndexedJoinRow,
    ) -> Result<()> {
        if source.primary_key != source.key {
            if let Some(key) = join_value(&entry.row, &source.key)? {
                self.by_key.entry(key.clone()).or_default().insert(token);
            }
        }
        for keys in &mut self.dependents {
            keys.insert(&entry.row, token)?;
        }
        self.by_pk.insert(id, token);
        self.rows.insert(token, entry);
        self.dirty.insert(token);
        Ok(())
    }

    pub fn evict(&mut self, source: &JoinSource, key: &Value) -> usize {
        if source.primary_key == source.key {
            return self
                .token(key)
                .and_then(|id| self.remove(source, id))
                .map_or(0, |row| row.source_bytes);
        }
        self.by_key
            .remove(key)
            .into_iter()
            .flatten()
            .filter_map(|token| self.remove(source, token))
            .map(|row| row.source_bytes)
            .sum()
    }

    /// Walk edges in either direction. A reverse traversal can use the same
    /// parent membership index already used for dependent subscriptions.
    pub fn matches(
        &self,
        source: &JoinSource,
        column: &str,
        key: &Value,
    ) -> (usize, impl Iterator<Item = u64> + '_) {
        let direct = (column == source.primary_key).then(|| self.token(key)).flatten();
        let many = if column == source.key {
            self.by_key.get(key)
        } else if column != source.primary_key {
            self.dependents
                .iter()
                .find(|edge| edge.column == column)
                .and_then(|edge| edge.matches(key))
        } else {
            None
        };
        let count = usize::from(direct.is_some()) + many.map_or(0, HashSet::len);
        (count, direct.into_iter().chain(many.into_iter().flatten().copied()))
    }
}

pub(super) fn join_value<'a>(row: &'a RowData, name: &str) -> Result<Option<&'a Value>> {
    match row.get(name).map(|cell| cell.inner()) {
        Some(Value::Null) => Ok(None),
        Some(value) if value.is_string() || value.is_i64() => Ok(Some(value)),
        _ => Err(invalid("missing or invalid key column")),
    }
}
