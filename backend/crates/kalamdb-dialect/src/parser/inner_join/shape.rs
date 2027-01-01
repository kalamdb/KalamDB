use kalamdb_commons::{websocket_messages::InnerJoinPlan, TableId};
use sqlparser::ast::{Query, TableFactor, Value};

/// Parallel to the ordered sources. Only the public plan goes on the wire.
pub(crate) struct InnerJoinShape<'a> {
    pub(super) query: &'a Query,
    pub(super) relations: Vec<(TableId, &'a TableFactor)>,
    pub(super) literal: Value,
    pub(super) plan: InnerJoinPlan,
}
