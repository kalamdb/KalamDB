//! Adapters that implement kalamdb-live traits using kalamdb-core types.
//!
//! These bridge the boundary between the live-query crate and the core server,
//! so kalamdb-live never depends on kalamdb-core directly.

use std::{collections::HashSet, sync::Arc};

use arrow::datatypes::Schema as ArrowSchema;
use async_trait::async_trait;
use datafusion::{arrow::record_batch::RecordBatch, prelude::SessionContext};
use kalamdb_commons::{
    ids::VersionId,
    models::{ReadContext, TableId, UserId},
    schemas::TableDefinition,
    Role, TableType,
};
use kalamdb_live::{
    error::LiveError,
    traits::{
        LiveApplyBarrier, LiveAuthorization, LiveAuthorizationBinder, LiveSchemaLookup,
        LiveSqlExecutor,
    },
    LiveRoute,
};
use kalamdb_raft::{GroupId, RaftExecutor};
use kalamdb_rls::LiveAuthorizationRoute;
use kalamdb_sharding::ShardRouter;
use kalamdb_tables::{BoundLiveAuthorization, TableError};

use crate::{
    app_context::AppContext,
    schema_registry::SchemaRegistry,
    sql::{
        context::{ExecutionContext, ExecutionResult},
        executor::SqlExecutor,
    },
};

pub use kalamdb_system::{
    classify_live_history, live_history_gap_message, live_notify_scope, publish_live_table_change,
    LiveHistoryDecision, LiveReadContract,
};

/// Adapts [`SchemaRegistry`] to the [`LiveSchemaLookup`] trait.
pub struct SchemaRegistryLookup {
    registry: Arc<SchemaRegistry>,
}

impl SchemaRegistryLookup {
    pub fn new(registry: Arc<SchemaRegistry>) -> Self {
        Self { registry }
    }
}

#[async_trait]
impl LiveSchemaLookup for SchemaRegistryLookup {
    fn get_table_definition(&self, table_id: &TableId) -> Option<Arc<TableDefinition>> {
        self.registry.get(table_id).map(|cached| Arc::clone(&cached.table))
    }

    fn get_arrow_schema(&self, table_id: &TableId) -> Result<Arc<ArrowSchema>, LiveError> {
        self.registry
            .get_arrow_schema(table_id)
            .map_err(|e| LiveError::TableNotFound(e.to_string()))
    }

    async fn sync_version_bound(
        &self,
        table_id: &TableId,
        user: &UserId,
        window: Option<(Option<VersionId>, usize)>,
    ) -> Result<Option<VersionId>, LiveError> {
        self.registry
            .get_kalam_provider(table_id)
            .ok_or_else(|| LiveError::TableNotFound(table_id.to_string()))?
            .sync_version_bound(user, window)
            .await
            .map_err(|e| LiveError::ExecutionError(e.to_string()))
    }
}

#[derive(Debug)]
struct TableLiveAuthorization {
    bound: BoundLiveAuthorization,
}

impl LiveAuthorization for TableLiveAuthorization {
    fn is_current(&self) -> bool {
        self.bound.is_current()
    }
    fn authorizes(&self, row: &kalamdb_commons::models::rows::Row) -> bool {
        self.bound.authorizes(row)
    }
}

pub struct LiveAuthorizationBinderAdapter {
    app_context: Arc<AppContext>,
}

impl LiveAuthorizationBinderAdapter {
    pub fn new(app_context: Arc<AppContext>) -> Self {
        Self { app_context }
    }
}

fn live_authorization_bind_error(error: TableError) -> LiveError {
    match error {
        TableError::NotFound(message) => LiveError::NotFound(message),
        TableError::TableNotFound(message) => LiveError::TableNotFound(message),
        TableError::InvalidOperation(message) | TableError::AlreadyExists(message) => {
            LiveError::InvalidOperation(message)
        },
        TableError::Serialization(message) => LiveError::SerializationError(message),
        error => LiveError::ExecutionError(error.to_string()),
    }
}

#[async_trait]
impl LiveAuthorizationBinder for LiveAuthorizationBinderAdapter {
    fn requires_storage_sync(&self, table_id: &TableId) -> bool {
        self.app_context
            .config()
            .security
            .sync_only
            .get(table_id.namespace_id().as_str())
            .is_some_and(|tables| tables.iter().any(|name| name == table_id.table_name().as_str()))
    }

    async fn bind(
        &self,
        table_id: &TableId,
        user_id: &UserId,
        role: Role,
    ) -> Result<(Arc<dyn LiveAuthorization>, LiveRoute), LiveError> {
        let table = self
            .app_context
            .schema_registry()
            .get(table_id)
            .map(|cached| Arc::clone(&cached.table))
            .ok_or_else(|| LiveError::TableNotFound(table_id.to_string()))?;
        let provider = self
            .app_context
            .schema_registry()
            .get_kalam_provider(table_id)
            .ok_or_else(|| LiveError::TableNotFound(table_id.to_string()))?;
        let bound = provider
            .bind_live_authorization(user_id, role)
            .await
            .map_err(live_authorization_bind_error)?;
        // USER and STREAM already route by partition. Evaluate the same
        // principal-bound row policies during replay and live delivery.
        if !provider.is_shared() {
            return Ok((Arc::new(TableLiveAuthorization { bound }), LiveRoute::Broadcast));
        }
        let live_route = match bound.live_route().map_err(LiveError::InvalidOperation)? {
            LiveAuthorizationRoute::Broadcast => LiveRoute::Broadcast,
            LiveAuthorizationRoute::Deny => LiveRoute::Deny,
            LiveAuthorizationRoute::Keyed(keys) => {
                let mut named_keys = HashSet::with_capacity(keys.len());
                for (column_id, value) in keys {
                    let column = table
                        .columns
                        .iter()
                        .find(|column| column.column_id == column_id)
                        .ok_or_else(|| {
                            LiveError::InvalidOperation(format!(
                                "Live RLS route column {column_id} does not exist on {table_id}"
                            ))
                        })?;
                    named_keys.insert((Arc::from(column.column_name.as_str()), value));
                }
                LiveRoute::Keyed(Arc::new(named_keys))
            },
        };
        Ok((Arc::new(TableLiveAuthorization { bound }), live_route))
    }
}

/// Adapts [`SqlExecutor`] to the [`LiveSqlExecutor`] trait.
pub struct SqlExecutorAdapter {
    executor: Arc<SqlExecutor>,
    base_session_context: Arc<SessionContext>,
}

impl SqlExecutorAdapter {
    pub fn new(executor: Arc<SqlExecutor>, base_session_context: Arc<SessionContext>) -> Self {
        Self {
            executor,
            base_session_context,
        }
    }
}

#[async_trait]
impl LiveSqlExecutor for SqlExecutorAdapter {
    fn explicit_row_cap(&self) -> Option<usize> {
        Some(match self.executor.max_query_limit() {
            0 => usize::MAX,
            limit => limit,
        })
    }

    async fn execute_for_batches(
        &self,
        sql: &str,
        user_id: UserId,
        role: Role,
        read_context: ReadContext,
    ) -> Result<Vec<RecordBatch>, LiveError> {
        let exec_ctx = ExecutionContext::new(user_id, role, Arc::clone(&self.base_session_context))
            .with_read_context(read_context);

        let result = self
            .executor
            .execute(sql, &exec_ctx, vec![])
            .await
            .map_err(|e| LiveError::ExecutionError(e.to_string()))?;

        let result = result.into_materialized_rows().await.map_err(LiveError::ExecutionError)?;
        let result = result.into_arrow_rows().map_err(LiveError::ExecutionError)?;

        match result {
            ExecutionResult::Rows { batches, .. } => Ok(batches),
            other => Err(LiveError::InvalidOperation(format!(
                "Expected row result from initial data query, got {:?}",
                std::mem::discriminant(&other)
            ))),
        }
    }
}

/// Adapts the cluster executor to a live snapshot apply barrier.
pub struct RaftApplyBarrierAdapter {
    app_context: Arc<AppContext>,
}

impl RaftApplyBarrierAdapter {
    pub fn new(app_context: Arc<AppContext>) -> Self {
        Self { app_context }
    }

    fn table_group(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: &UserId,
    ) -> Option<GroupId> {
        let executor = self.app_context.executor();
        let raft_executor = executor.as_any().downcast_ref::<RaftExecutor>()?;
        let manager = raft_executor.manager();
        let router = ShardRouter::new(manager.config().user_shards, manager.config().shared_shards);

        match table_type {
            TableType::User | TableType::Stream => {
                Some(GroupId::DataUserShard(router.user_shard_id(user_id)))
            },
            TableType::Shared => self.app_context.shared_group_id(table_id).ok(),
            TableType::System => Some(GroupId::Meta),
        }
    }
}

#[async_trait]
impl LiveApplyBarrier for RaftApplyBarrierAdapter {
    async fn wait_for_table_apply_barrier(
        &self,
        table_id: &TableId,
        table_type: TableType,
        user_id: &UserId,
    ) -> Result<(), LiveError> {
        if table_type == TableType::Shared {
            self.app_context
                .shared_group_id(table_id)
                .map_err(|e| LiveError::ExecutionError(e.to_string()))?;
        }
        let Some(group_id) = self.table_group(table_id, table_type, user_id) else {
            return Ok(());
        };

        let executor = self.app_context.executor();
        let Some(raft_executor) = executor.as_any().downcast_ref::<RaftExecutor>() else {
            return Ok(());
        };

        let manager = raft_executor.manager();

        manager
            .wait_for_local_apply_barrier(group_id, manager.config().replication_timeout)
            .await
            .map(|_| ())
            .map_err(|err| LiveError::ExecutionError(err.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::TableType;

    use super::*;

    #[test]
    fn complete_event_expiry_is_distinct_from_latest_state() {
        let expired = classify_live_history(LiveReadContract::CompleteEvents, true);
        let latest = classify_live_history(LiveReadContract::LatestStateSinceCursor, false);
        let latest_expired = classify_live_history(LiveReadContract::LatestStateSinceCursor, true);

        assert_eq!(
            live_history_gap_message(&expired),
            Some("complete-event history expired; resynchronize")
        );
        assert!(matches!(
            latest,
            LiveHistoryDecision::Ready(LiveReadContract::LatestStateSinceCursor)
        ));
        assert_eq!(
            live_history_gap_message(&latest_expired),
            Some("latest-state cursor expired; resynchronize")
        );
        assert_ne!(live_history_gap_message(&expired), live_history_gap_message(&latest_expired));
    }

    #[test]
    fn live_notify_scope_covers_user_shared_stream_and_system() {
        let user = UserId::new("alice");
        assert_eq!(live_notify_scope(TableType::User, Some(&user)).as_ref(), Some(&user));
        assert_eq!(live_notify_scope(TableType::Stream, Some(&user)).as_ref(), Some(&user));
        assert!(live_notify_scope(TableType::Shared, Some(&user)).is_none());
        assert!(live_notify_scope(TableType::System, None).is_none());
    }

    #[test]
    fn authorization_binding_preserves_non_permission_failures() {
        let error = super::live_authorization_bind_error(TableError::InvalidOperation(
            "RLS relation app:conversation_members is changing; authorization fails closed"
                .to_string(),
        ));

        assert!(
            matches!(error, LiveError::InvalidOperation(message) if message.contains("RLS relation"))
        );
    }
}
