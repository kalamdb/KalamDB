//! Integration traits for the live query subsystem.
//!
//! These traits define the boundaries between kalamdb-live and the rest of the
//! system (schema registry, SQL executor). Implementations are provided by
//! kalamdb-core during wiring.

use std::sync::Arc;

use arrow::{datatypes::Schema as ArrowSchema, record_batch::RecordBatch};
use async_trait::async_trait;
use kalamdb_commons::{
    ids::VersionId,
    models::{rows::Row, ReadContext, TableId, UserId},
    schemas::TableDefinition,
    Role, TableType,
};

use crate::{error::LiveError, models::LiveRoute};

/// Optional cluster apply barrier used before live snapshots on follower nodes.
///
/// Implementations should wait until the local replica has applied every log
/// entry it already knows for the target table's Raft group. This keeps the
/// initial snapshot boundary aligned with local storage before notifications are
/// buffered and replayed.
#[async_trait]
pub trait LiveApplyBarrier: Send + Sync {
    async fn wait_for_table_apply_barrier(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: &UserId,
    ) -> Result<(), LiveError>;
}

/// Schema operations needed by the live subsystem.
///
/// Provides access to table definitions and Arrow schemas without
/// depending on kalamdb-core's SchemaRegistry struct directly.
#[async_trait]
pub trait LiveSchemaLookup: Send + Sync {
    /// Get table definition if it exists.
    fn get_table_definition(&self, table_id: &TableId) -> Option<Arc<TableDefinition>>;

    /// Get memoized Arrow schema for a table.
    fn get_arrow_schema(&self, table_id: &TableId) -> Result<Arc<ArrowSchema>, LiveError>;

    /// Internal storage fence or the end of a key window. Never expose
    /// either value as an authorized row cursor.
    async fn sync_version_bound(
        &self,
        _table_id: &TableId,
        _user: &UserId,
        _window: Option<(Option<VersionId>, usize)>,
    ) -> Result<Option<VersionId>, LiveError> {
        Err(LiveError::InvalidOperation("Storage sync unavailable".into()))
    }
}

/// Synchronous subscription-bound evaluator used in the fan-out hot path.
pub trait LiveAuthorization: std::fmt::Debug + Send + Sync {
    fn is_current(&self) -> bool {
        true
    }
    fn authorizes(&self, row: &Row) -> bool;
}

/// Binds shared-table RLS once when a subscription is created.
#[async_trait]
pub trait LiveAuthorizationBinder: Send + Sync {
    /// Storage sync projects current winners instead of replaying previous images.
    fn requires_storage_sync(&self, _table_id: &TableId) -> bool {
        false
    }

    async fn bind(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        role: Role,
    ) -> Result<(Arc<dyn LiveAuthorization>, LiveRoute), LiveError>;
}

/// SQL execution needed by the live subsystem (initial data, snapshot boundary).
///
/// Abstracts over kalamdb-core's SqlExecutor so kalamdb-live does not depend
/// on kalamdb-core directly.
#[async_trait]
pub trait LiveSqlExecutor: Send + Sync {
    /// Maximum rows that can be returned with an explicit LIMIT. Unknown
    /// executors keep the separate aggregate for the snapshot boundary.
    fn explicit_row_cap(&self) -> Option<usize> {
        None
    }

    /// Execute a SQL query and return record batches.
    ///
    /// The implementation should apply row-level security for the given user/role
    /// and use the specified read context.
    async fn execute_for_batches(
        &self,
        sql: &str,
        user_id: UserId,
        role: Role,
        read_context: ReadContext,
    ) -> Result<Vec<RecordBatch>, LiveError>;
}
