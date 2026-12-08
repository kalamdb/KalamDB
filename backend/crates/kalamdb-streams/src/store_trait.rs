use std::collections::HashMap;

use kalamdb_commons::{
    ids::StreamTableRowId,
    models::{StreamTableRow, TableId, UserId},
};

use crate::error::Result;

/// Cursor, TTL, and paging controls for ordered stream log walks.
#[derive(Debug, Clone, Copy)]
pub struct WalkOrderedParams<'a> {
    pub user_id: &'a UserId,
    pub start_time: u64,
    pub end_time: u64,
    pub start_seq: Option<i64>,
    pub ttl_ms: Option<u64>,
    pub now_ms: u64,
    pub page_rows: usize,
    pub max_rows: Option<usize>,
}

/// Stream log storage trait.
pub trait StreamLogStore: Send + Sync {
    fn append_rows(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        rows: HashMap<StreamTableRowId, StreamTableRow>,
    ) -> Result<()>;
    fn read_with_limit(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        limit: usize,
    ) -> Result<HashMap<StreamTableRowId, StreamTableRow>>;
    fn read_in_time_range(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        start_time: u64,
        end_time: u64,
        limit: usize,
    ) -> Result<HashMap<StreamTableRowId, StreamTableRow>>;
    fn delete_old_logs(&self, before_time: u64) -> Result<()>;
}
