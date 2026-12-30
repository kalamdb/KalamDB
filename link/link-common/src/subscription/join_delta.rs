use std::{collections::HashMap, sync::Arc};

use super::JoinRowId;
use crate::models::RowData;

/// A complete initial result or an incremental patch to a live INNER JOIN.
#[derive(Clone, Debug, Default)]
pub struct JoinDelta {
    /// Clear previously stored rows before applying this result.
    pub reset: bool,
    /// Insert or replace these complete projected rows by their local ID.
    pub upserts: HashMap<JoinRowId, Arc<RowData>>,
    /// Remove these IDs from the previous result.
    pub removed: Vec<JoinRowId>,
}
