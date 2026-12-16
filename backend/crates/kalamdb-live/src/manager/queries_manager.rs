//! Live query and consumer manager core implementation
//!
//! Orchestrates subscription lifecycle, initial data fetching, and notifications.
//! Uses SharedConnectionState pattern for efficient state access.
//!
//! Supports:
//! - WebSocket live query subscriptions
//! - Topic consumer sessions (long polling)
//!
//! Live query notifications are now handled through Raft-replicated data appliers.
//! When data is applied on any node (leader or follower), the provider's methods
//! fire local notifications - no need for separate HTTP cluster broadcast.

use std::sync::Arc;

use kalamdb_commons::{
    ids::{VersionDomain, VersionId},
    models::{ConnectionId, LiveQueryId, SchemaId, TableId, TableName, UserId},
    schemas::{SchemaField, TableDefinition},
    websocket::SubscriptionRequest,
    NodeId, Role, TableType,
};
use kalamdb_row_filter::{parse_where_clause, RowFilter};
use kalamdb_sql::parser::query_parser::QueryParser;
use kalamdb_system::{
    classify_live_history, live_history_gap_message, LiveQuery as SystemLiveQuery, LiveReadContract,
};
use tokio::sync::OnceCell;

use crate::{
    error::LiveError,
    helpers::initial_data::{InitialDataFetcher, InitialDataOptions, InitialDataResult},
    manager::ConnectionsManager,
    models::{LiveRoute, SharedConnectionState, SubscriptionResult},
    replay_log::ReplayPage,
    subscription::SubscriptionService,
    traits::{LiveApplyBarrier, LiveAuthorizationBinder, LiveSchemaLookup},
};

/// Live query manager
pub struct LiveQueryManager {
    /// Unified connections manager using DashMap for lock-free concurrent access
    registry: Arc<ConnectionsManager>,
    initial_data_fetcher: Arc<InitialDataFetcher>,
    schema_lookup: Arc<dyn LiveSchemaLookup>,
    apply_barrier: OnceCell<Arc<dyn LiveApplyBarrier>>,
    authorization_binder: OnceCell<Arc<dyn LiveAuthorizationBinder>>,
    node_id: NodeId,

    // Delegated services
    subscription_service: Arc<SubscriptionService>,
}

impl LiveQueryManager {
    fn validate_resume_domain(
        expected: Option<&VersionDomain>,
        supplied: Option<&VersionDomain>,
        resuming: bool,
    ) -> Result<(), LiveError> {
        if (resuming && expected.is_some() && supplied != expected)
            || (supplied.is_some() && supplied != expected)
        {
            return Err(LiveError::InvalidOperation(
                "stale resume cursor domain mismatch; resubscribe without a resume token".into(),
            ));
        }
        Ok(())
    }

    fn validate_table_subscription_permission(
        user_role: Role,
        table_def: &TableDefinition,
        table_id: &TableId,
    ) -> Result<(), LiveError> {
        let is_admin = matches!(user_role, Role::Dba | Role::System);
        match table_def.table_type {
            kalamdb_commons::TableType::User => {
                // USER tables are accessible to any authenticated user
                // Row-level security filters data to only their rows during query execution
                Ok(())
            },
            kalamdb_commons::TableType::System if !is_admin => {
                Err(LiveError::PermissionDenied(format!(
                    "Cannot subscribe to system table '{}': insufficient privileges. Only DBA and \
                     system roles can subscribe to system tables.",
                    table_id
                )))
            },
            kalamdb_commons::TableType::Shared => {
                // Shared tables are FORCE-RLS. Authentication admits the
                // subscription to policy binding; ACCESS_LEVEL is not an
                // authorization mechanism.
                if !matches!(user_role, Role::Anonymous) {
                    Ok(())
                } else {
                    Err(LiveError::PermissionDenied(format!(
                        "Cannot subscribe to shared table '{}': authentication is required.",
                        table_id
                    )))
                }
            },
            _ => Ok(()),
        }
    }

    fn parse_subscription_table_id(raw_table: &str) -> Result<TableId, LiveError> {
        let (namespace, table) = raw_table.split_once('.').ok_or_else(|| {
            LiveError::InvalidSql("Query must use namespace.table format".to_string())
        })?;

        Ok(TableId::new(SchemaId::from(namespace), TableName::from(table)))
    }

    pub(crate) fn build_subscription_schema(
        table_def: &TableDefinition,
        projections: Option<&[String]>,
    ) -> Vec<SchemaField> {
        if let Some(proj_cols) = projections {
            proj_cols
                .iter()
                .enumerate()
                .filter_map(|(idx, col_name)| {
                    table_def
                        .columns
                        .iter()
                        .find(|c| c.column_name.eq_ignore_ascii_case(col_name))
                        .map(|col| SchemaField::from_column_definition(col, idx))
                })
                .collect()
        } else {
            let mut cols: Vec<_> = table_def.columns.iter().collect();
            cols.sort_by_key(|c| c.ordinal_position);
            cols.iter()
                .enumerate()
                .map(|(idx, col)| SchemaField::from_column_definition(col, idx))
                .collect()
        }
    }

    /// Create a new live query manager with an external ConnectionsManager
    ///
    /// The ConnectionsManager is shared across all WebSocket handlers for
    /// centralized connection/subscription management.
    ///
    /// The SQL executor is wired later via `set_sql_executor` because of
    /// bootstrap ordering.
    pub fn new(
        schema_lookup: Arc<dyn LiveSchemaLookup>,
        registry: Arc<ConnectionsManager>,
    ) -> Self {
        let node_id = *registry.node_id();
        let subscription_service = Arc::new(SubscriptionService::new(registry.clone()));
        let initial_data_fetcher = Arc::new(InitialDataFetcher::new(Arc::clone(&schema_lookup)));

        Self {
            registry,
            initial_data_fetcher,
            schema_lookup,
            apply_barrier: OnceCell::new(),
            authorization_binder: OnceCell::new(),
            node_id,
            subscription_service,
        }
    }

    /// Wire the SQL executor (called once during bootstrap after SqlExecutor is created).
    pub fn set_sql_executor(&self, executor: Arc<dyn crate::traits::LiveSqlExecutor>) {
        self.initial_data_fetcher.set_sql_executor(executor);
    }

    /// Wire an optional apply barrier used before follower snapshots.
    pub fn set_apply_barrier(&self, barrier: Arc<dyn LiveApplyBarrier>) {
        if self.apply_barrier.set(barrier).is_err() {
            log::warn!("LiveApplyBarrier already initialized in LiveQueryManager");
        }
    }

    pub fn set_authorization_binder(&self, binder: Arc<dyn LiveAuthorizationBinder>) {
        if self.authorization_binder.set(binder).is_err() {
            log::warn!("LiveAuthorizationBinder already initialized in LiveQueryManager");
        }
    }

    /// Get the node_id for this manager
    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// Register a live query subscription
    ///
    /// Parameters:
    /// - connection_state: Shared reference to connection state
    /// - request: Client subscription request
    /// - table_id: Pre-validated table identifier
    pub async fn register_subscription(
        &self,
        connection_state: &SharedConnectionState,
        request: &SubscriptionRequest,
        params: crate::subscription::RegisterSubscriptionParams,
    ) -> Result<LiveQueryId, LiveError> {
        self.subscription_service
            .register_subscription(connection_state, request, params)
            .await
    }

    /// Register subscription and fetch initial data (simplified API)
    ///
    /// This method handles all SQL parsing internally:
    /// - Extracts table name from SQL
    /// - Validates table exists
    /// - Checks user permissions
    /// - Parses WHERE clause for filtering
    /// - Extracts column projections
    ///
    /// The ws_handler only needs to validate subscription ID and rate limits.
    pub async fn register_subscription_with_initial_data(
        &self,
        connection_state: &SharedConnectionState,
        request: &SubscriptionRequest,
        initial_data_options: Option<InitialDataOptions>,
    ) -> Result<SubscriptionResult, LiveError> {
        // Get user_id from connection state
        let (user_id, user_role) = {
            let user_id = connection_state.user_id().cloned().ok_or_else(|| {
                LiveError::InvalidOperation("Connection not authenticated".to_string())
            })?;
            let user_role = connection_state.user_role().ok_or_else(|| {
                LiveError::InvalidOperation(
                    "Connection authenticated without role context".to_string(),
                )
            })?;
            (user_id, user_role)
        };

        let parsed_query = QueryParser::analyze_subscription_query(&request.sql)?;

        // Parse table name from SQL
        let table_id = Self::parse_subscription_table_id(&parsed_query.table_name)?;
        let namespace_id = table_id.namespace_id().clone();

        if namespace_id.is_system_namespace() && !matches!(user_role, Role::Dba | Role::System) {
            return Err(LiveError::PermissionDenied(format!(
                "Cannot subscribe to system table '{}': insufficient privileges. Only DBA and \
                 system roles can subscribe to system tables.",
                table_id
            )));
        }

        // Look up table definition from in-memory cache.
        // Live queries require the table to be registered in the schema registry.
        let table_def = self
            .schema_lookup
            .get_table_definition(&table_id)
            .ok_or_else(|| LiveError::NotFound(format!("Table not found: {}", table_id)))?;

        // Permission check
        // - USER tables: Accessible to any authenticated user (RLS filters data to their rows)
        // - SYSTEM tables: Accessible only to DBA/System roles
        // - SHARED tables: authenticated here, then bound to FORCE-RLS below
        Self::validate_table_subscription_permission(user_role, &table_def, &table_id)?;

        if initial_data_options.is_some() {
            if let Some(barrier) = self.apply_barrier.get() {
                barrier
                    .wait_for_table_apply_barrier(&table_id, table_def.table_type, &user_id)
                    .await?;
            }
        }

        let version_domain = table_def.shared_version_domain();
        let supplied = request.options.as_ref().and_then(|options| options.version_domain.as_ref());
        let resuming =
            initial_data_options.as_ref().is_some_and(|options| options.since_seq.is_some());
        Self::validate_resume_domain(version_domain.as_ref(), supplied, resuming)?;

        // Determine batch size
        let batch_size = request
            .options
            .as_ref()
            .and_then(|options| options.batch_size)
            .unwrap_or(kalamdb_commons::websocket::MAX_ROWS_PER_BATCH)
            .clamp(1, kalamdb_commons::websocket::MAX_ROWS_PER_BATCH);

        // Compile row-local filter from WHERE clause once for live change fanout.
        let where_clause = parsed_query.where_clause.clone();
        let filter_expr = Self::compile_subscription_filter(where_clause.as_deref(), &user_id)?;
        let (authorization, live_route) = if table_def.table_type
            == kalamdb_commons::TableType::Shared
            && !matches!(user_role, Role::Dba | Role::System)
        {
            let binder = self.authorization_binder.get().ok_or_else(|| {
                LiveError::PermissionDenied(
                    "Shared-table live RLS binder is unavailable; subscription fails closed"
                        .to_string(),
                )
            })?;
            let (authorization, live_route) = binder.bind(&table_id, &user_id, user_role).await?;
            (Some(authorization), live_route.filtered(filter_expr.as_ref()))
        } else {
            (None, LiveRoute::Broadcast)
        };

        // Extract column projections from SELECT clause (None = SELECT *, all columns)
        let projections = parsed_query.projections.clone();

        let scope_user = match table_def.table_type {
            kalamdb_commons::TableType::Shared => None,
            _ => Some(user_id.clone()),
        };
        if initial_data_options.is_some() {
            self.registry.replay().bind_domain(
                scope_user.as_ref(),
                &table_id,
                version_domain.as_ref(),
            );
        }

        // Register the subscription
        let live_id = self
            .register_subscription(
                connection_state,
                request,
                crate::subscription::RegisterSubscriptionParams {
                    table_id: table_id.clone(),
                    filter_expr,
                    authorization,
                    live_route,
                    projections: projections.clone(),
                    batch_size,
                    enable_initial_load: initial_data_options.is_some(),
                    table_type: table_def.table_type,
                },
            )
            .await?;

        // Fetch initial data if requested.
        // IMPORTANT: If anything fails after register_subscription succeeded,
        // we must unregister the subscription to avoid orphaned entries in
        // system.live and the in-memory registry.
        let initial_data = if let Some(mut fetch_options) = initial_data_options {
            let fetch_result: Result<InitialDataResult, LiveError> = async {
                if let Some(from) = fetch_options.since_seq {
                    // `from` requests complete event replay. A partial snapshot
                    // cursor is not permission to substitute a current-state
                    // scan, which could omit deletes and visibility removals.
                    if request.options.as_ref().and_then(|options| options.replay_pages)
                        == Some(true)
                    {
                        return self
                            .replay_page(
                                connection_state,
                                &live_id,
                                &table_id,
                                scope_user.as_ref(),
                                from,
                                None,
                                None,
                                batch_size,
                            )
                            .await;
                    }
                    return self.resume_from_replay(
                        connection_state,
                        &live_id,
                        &table_id,
                        scope_user.as_ref(),
                        from,
                    );
                }

                // Compute snapshot boundary (MAX(_version)) before initial load unless a
                // reconnect already supplied the original boundary.
                let snapshot_version = if let Some(snapshot_version) = fetch_options.until_seq {
                    Some(snapshot_version)
                } else {
                    self.initial_data_fetcher
                        .compute_snapshot_end_seq(
                            &live_id,
                            user_role,
                            &table_id,
                            table_def.table_type,
                            &fetch_options,
                            where_clause.as_deref(),
                        )
                        .await?
                };

                if let Some(snapshot_version) = snapshot_version {
                    self.registry.replay().note_snapshot(
                        scope_user.as_ref(),
                        &table_id,
                        snapshot_version,
                    );
                } else {
                    self.registry.replay().note_empty(scope_user.as_ref(), &table_id);
                }

                fetch_options.until_seq = snapshot_version;
                fetch_options.until_commit_seq = None;
                self.subscription_service.update_snapshot_boundaries(
                    connection_state,
                    &request.id,
                    snapshot_version,
                    None,
                );

                self.initial_data_fetcher
                    .fetch_initial_data(
                        &live_id,
                        user_role,
                        &table_id,
                        table_def.table_type,
                        fetch_options,
                        where_clause.as_deref(),
                        projections.as_deref(),
                    )
                    .await
            }
            .await;

            match fetch_result {
                Ok(result) => Some(result),
                Err(e) => {
                    // Cleanup: unregister the subscription we just registered
                    log::warn!(
                        "Initial data fetch failed for subscription {}, cleaning up: {}",
                        request.id,
                        e
                    );
                    if let Err(cleanup_err) = self
                        .subscription_service
                        .unregister_subscription(connection_state, &request.id, &live_id)
                        .await
                    {
                        log::error!(
                            "Failed to cleanup subscription {} after initial data error: {}",
                            request.id,
                            cleanup_err
                        );
                    }
                    return Err(e);
                },
            }
        } else {
            None
        };

        // Build schema from table definition, respecting projections if specified
        let schema = Self::build_subscription_schema(&table_def, projections.as_deref());

        Ok(SubscriptionResult {
            version_domain,
            live_id,
            initial_data,
            schema,
        })
    }

    fn resume_from_replay(
        &self,
        connection_state: &SharedConnectionState,
        live_id: &LiveQueryId,
        table_id: &TableId,
        scope_user: Option<&UserId>,
        from: VersionId,
    ) -> Result<InitialDataResult, LiveError> {
        // Coverage validation and capture must share one replay-log lock. A
        // separate `covers` check can race eviction and turn a missing prefix
        // into an apparently successful empty replay.
        let events =
            self.registry
                .replay()
                .changes_after(scope_user, table_id, from)
                .ok_or_else(|| {
                    let decision = classify_live_history(LiveReadContract::CompleteEvents, true);
                    let reason = live_history_gap_message(&decision)
                        .unwrap_or("complete-event history expired; resynchronize");
                    LiveError::InvalidOperation(format!("stale resume cursor: {reason}"))
                })?;

        self.subscription_service.update_snapshot_boundaries(
            connection_state,
            live_id.subscription_id(),
            Some(from),
            None,
        );
        let handle = match scope_user {
            Some(user_id) => self.registry.user_subscription_handle(user_id, table_id, live_id),
            None => self.registry.shared_subscription_handle(table_id, live_id),
        }
        .ok_or_else(|| {
            LiveError::NotFound(format!("Subscription not found during replay: {}", live_id))
        })?;
        crate::notification::deliver_resume_events(handle, &events)?;

        Ok(InitialDataResult {
            replay_notifications: None,
            rows: Vec::new(),
            last_seq: Some(from),
            last_commit_seq: None,
            has_more: false,
            snapshot_end_seq: Some(from),
            snapshot_end_commit_seq: None,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn replay_page(
        &self,
        connection_state: &SharedConnectionState,
        live_id: &LiveQueryId,
        table_id: &TableId,
        scope_user: Option<&UserId>,
        from: VersionId,
        through: Option<VersionId>,
        generation: Option<u64>,
        batch_size: usize,
    ) -> Result<InitialDataResult, LiveError> {
        let log = self.registry.replay();
        let expired = || {
            LiveError::InvalidOperation(
                "stale resume cursor: complete-event history expired during replay".into(),
            )
        };
        let cached = log.page_after(scope_user, table_id, from, through, batch_size);
        let page = if let Some(page) = cached {
            page
        } else {
            // Only an observed insert-only suffix can be reconstructed from
            // current rows. A cold scope or a lost edit/delete remains a gap.
            let window = log
                .insert_window(scope_user, table_id, from, through)
                .ok_or_else(expired)?;
            if generation.is_some_and(|expected| expected != window.generation) {
                return Err(expired());
            }
            let table = self.schema_lookup.get_table_definition(table_id).ok_or_else(expired)?;
            if !matches!(table.table_type, TableType::Shared | TableType::User)
                || table.shared_version_domain() != window.domain
            {
                return Err(expired());
            }
            let role = connection_state.user_role().ok_or_else(expired)?;
            let mut options = InitialDataOptions::batch(
                Some(from),
                Some(window.read_until),
                batch_size.clamp(1, window.limit),
            );
            options.include_deleted = false;
            // The existing scoped reader uses _version > from AND _version <= end
            // ORDER BY _version ASC LIMIT n+1. Read complete rows for live RLS,
            // predicate and projection evaluation below. No log lock spans I/O.
            let result = self
                .initial_data_fetcher
                .fetch_initial_data(live_id, role, table_id, table.table_type, options, None, None)
                .await?;
            let current = log
                .insert_window(scope_user, table_id, from, Some(window.through))
                .ok_or_else(expired)?;
            if current.generation != window.generation {
                return Err(expired());
            }
            ReplayPage::from_inserts(table_id, &window, from, result.rows, result.has_more)
                .ok_or_else(expired)?
        };
        if generation.is_some_and(|expected| expected != page.generation) {
            return Err(LiveError::InvalidOperation(
                "stale resume cursor: replay scope was replaced".into(),
            ));
        }
        let handle = match scope_user {
            Some(user_id) => self.registry.user_subscription_handle(user_id, table_id, live_id),
            None => self.registry.shared_subscription_handle(table_id, live_id),
        }
        .ok_or_else(|| {
            LiveError::NotFound(format!("Subscription not found during replay: {}", live_id))
        })?;
        if handle.authorization.as_ref().is_some_and(|auth| !auth.is_current()) {
            return Err(expired());
        }
        let notifications = crate::notification::project_resume_page(&handle, &page.events)?;
        connection_state.set_replay_window(
            live_id.subscription_id(),
            page.generation,
            page.through,
            page.has_more.then_some(page.next_after),
        );
        Ok(InitialDataResult {
            replay_notifications: Some(notifications),
            rows: Vec::new(),
            last_seq: Some(page.next_after),
            last_commit_seq: None,
            has_more: page.has_more,
            snapshot_end_seq: Some(page.through),
            snapshot_end_commit_seq: None,
        })
    }

    /// Fetch a batch of initial data for an existing subscription
    ///
    /// Uses subscription metadata from ConnectionState for batch fetching.
    pub async fn fetch_initial_data_batch(
        &self,
        connection_state: &SharedConnectionState,
        subscription_id: &str,
        since_seq: Option<VersionId>,
    ) -> Result<InitialDataResult, LiveError> {
        // Get subscription state from connection
        let sub_state = connection_state.get_subscription(subscription_id).ok_or_else(|| {
            LiveError::NotFound(format!("Subscription not found: {}", subscription_id))
        })?;
        let initial_load = sub_state.initial_load.as_ref().ok_or_else(|| {
            LiveError::InvalidOperation(format!(
                "Subscription {} was created without initial data loading",
                subscription_id
            ))
        })?;

        if let Some(window) = initial_load.replay {
            let from = window
                .next_after
                .ok_or_else(|| LiveError::InvalidOperation("Replay is already complete".into()))?;
            if since_seq != Some(from) {
                return Err(LiveError::InvalidOperation(
                    "Unexpected replay page acknowledgement".into(),
                ));
            }
            let scope_user = if sub_state.is_shared {
                None
            } else {
                Some(sub_state.live_id.user_id())
            };
            return self
                .replay_page(
                    connection_state,
                    &sub_state.live_id,
                    &sub_state.table_id,
                    scope_user,
                    from,
                    Some(window.through),
                    Some(window.generation),
                    initial_load.batch_size,
                )
                .await;
        }

        let user_role = connection_state.user_role().ok_or_else(|| {
            LiveError::InvalidOperation("Connection authenticated without role context".to_string())
        })?;

        let table_def =
            self.schema_lookup.get_table_definition(&sub_state.table_id).ok_or_else(|| {
                LiveError::NotFound(format!(
                    "Table {} not found for batch fetch",
                    sub_state.table_id
                ))
            })?;

        // Extract WHERE clause from the stored query in runtime metadata
        let where_clause = QueryParser::extract_where_clause(sub_state.runtime_metadata.query());

        // Get projections from subscription state (Arc<Vec<String>> -> Option<&[String]>)
        let projections_ref = sub_state.projections.as_deref().map(|v| v.as_slice());

        // Create batch options with metadata from subscription state
        let fetch_options = InitialDataOptions::batch(
            since_seq,
            initial_load.snapshot_end_seq,
            initial_load.batch_size,
        )
        .with_commit_range(None, initial_load.snapshot_end_commit_seq);

        self.initial_data_fetcher
            .fetch_initial_data(
                &sub_state.live_id,
                user_role,
                &sub_state.table_id,
                table_def.table_type,
                fetch_options,
                where_clause?.as_deref(),
                projections_ref,
            )
            .await
    }

    /// Unregister a WebSocket connection
    pub async fn unregister_connection(
        &self,
        user_id: &UserId,
        connection_id: &ConnectionId,
    ) -> Result<Vec<LiveQueryId>, LiveError> {
        self.subscription_service.unregister_connection(user_id, connection_id).await
    }

    /// Unregister a single live query subscription using SharedConnectionState
    pub async fn unregister_subscription(
        &self,
        connection_state: &SharedConnectionState,
        subscription_id: &str,
        live_id: &LiveQueryId,
    ) -> Result<(), LiveError> {
        self.subscription_service
            .unregister_subscription(connection_state, subscription_id, live_id)
            .await
    }

    /// Unregister a live query subscription by LiveQueryId
    ///
    /// This is a convenience method that looks up the connection state
    /// from the LiveQueryId. Used by KILL LIVE QUERY command.
    pub async fn unregister_subscription_by_id(
        &self,
        live_id: &LiveQueryId,
    ) -> Result<(), LiveError> {
        // Get connection from registry
        let connection_state =
            self.registry.get_connection(&live_id.connection_id).ok_or_else(|| {
                LiveError::NotFound(format!("Connection not found for live query: {}", live_id))
            })?;

        // Extract subscription_id from live_id
        let subscription_id = live_id.subscription_id();

        self.subscription_service
            .unregister_subscription(&connection_state, subscription_id, live_id)
            .await
    }

    /// Snapshot active live queries from in-memory connection state.
    pub fn snapshot_live_queries(&self) -> Vec<SystemLiveQuery> {
        self.registry.snapshot_live_queries(self.node_id)
    }

    fn compile_subscription_filter(
        where_clause: Option<&str>,
        user_id: &UserId,
    ) -> Result<Option<RowFilter>, LiveError> {
        where_clause
            .map(|where_clause| {
                let resolved =
                    QueryParser::resolve_where_clause_placeholders(where_clause, user_id)?;
                parse_where_clause(&resolved).map_err(Into::into)
            })
            .transpose()
            .map_err(|error| {
                log::warn!("Failed to compile WHERE clause for live filter: {}", error);
                error
            })
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::{
        models::{SchemaId, TableId, TableName, UserId},
        schemas::{
            table_options::{SharedTableOptions, SystemTableOptions, TableCompression},
            TableDefinition, TableOptions,
        },
        Role, TableType,
    };

    use super::LiveQueryManager;
    use crate::error::LiveError;

    fn test_user_id() -> UserId {
        UserId::new("test-user")
    }

    fn table_id() -> TableId {
        TableId::new(SchemaId::from("shared"), TableName::from("events"))
    }

    #[test]
    fn shared_resume_rejects_missing_cross_table_cross_shard_and_old_history_domains() {
        let expected = shared_table_def().shared_version_domain().unwrap();
        assert!(LiveQueryManager::validate_resume_domain(Some(&expected), None, true).is_err());
        assert!(LiveQueryManager::validate_resume_domain(Some(&expected), None, false).is_ok());
        assert!(LiveQueryManager::validate_resume_domain(Some(&expected), Some(&expected), true)
            .is_ok());
        let mut wrong = vec![expected.clone(); 4];
        wrong[0].table_id = TableId::new("other".into(), "events".into());
        wrong[1].scope_id += 1;
        wrong[2].history_incarnation = "old".into();
        wrong[3].partition_id = Some(1);
        for supplied in wrong {
            assert!(LiveQueryManager::validate_resume_domain(
                Some(&expected),
                Some(&supplied),
                true
            )
            .is_err());
        }
        assert!(LiveQueryManager::validate_resume_domain(None, Some(&expected), true).is_err());
    }

    fn shared_table_def() -> TableDefinition {
        TableDefinition {
            namespace_id: SchemaId::from("shared"),
            table_name: TableName::from("events"),
            table_type: TableType::Shared,
            columns: vec![],
            schema_version: 1,
            next_column_id: 1,
            table_options: TableOptions::Shared(SharedTableOptions {
                shared_shard_id: 0,
                history_incarnation: String::new(),
                storage_id: kalamdb_commons::StorageId::from("default"),
                access_level: None,
                flush_policy: None,
                compression: TableCompression::Snappy,
            }),
            table_comment: None,
            scalar_indexes: Vec::new(),
            foreign_keys: Vec::new(),
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        }
    }

    fn system_table_def() -> TableDefinition {
        TableDefinition {
            namespace_id: SchemaId::system(),
            table_name: TableName::from("users"),
            table_type: TableType::System,
            columns: vec![],
            schema_version: 1,
            next_column_id: 1,
            table_options: TableOptions::System(SystemTableOptions {
                read_only: true,
                enable_cache: true,
                cache_ttl_seconds: 60,
                localhost_only: false,
            }),
            table_comment: None,
            scalar_indexes: Vec::new(),
            foreign_keys: Vec::new(),
            created_at: chrono::Utc::now(),
            updated_at: chrono::Utc::now(),
        }
    }

    #[test]
    fn test_validate_permission_allows_shared_for_user_role() {
        let def = shared_table_def();
        let result =
            LiveQueryManager::validate_table_subscription_permission(Role::User, &def, &table_id());
        assert!(
            result.is_ok(),
            "shared-table subscriptions are admitted for authenticated users; RLS filters events"
        );
    }

    #[test]
    fn test_validate_permission_allows_shared_for_dba() {
        let def = shared_table_def();
        let result =
            LiveQueryManager::validate_table_subscription_permission(Role::Dba, &def, &table_id());
        assert!(result.is_ok(), "shared table subscriptions should be allowed for DBA");
    }

    #[test]
    fn test_validate_permission_denies_system_for_user_role() {
        let def = system_table_def();
        let result =
            LiveQueryManager::validate_table_subscription_permission(Role::User, &def, &table_id());
        assert!(matches!(result, Err(LiveError::PermissionDenied(_))));
    }

    #[test]
    fn test_validate_permission_allows_system_for_dba() {
        let def = system_table_def();
        let result =
            LiveQueryManager::validate_table_subscription_permission(Role::Dba, &def, &table_id());
        assert!(result.is_ok());
    }

    #[test]
    fn compile_subscription_filter_returns_none_without_where_clause() {
        let filter = LiveQueryManager::compile_subscription_filter(None, &test_user_id())
            .expect("missing WHERE should not fail");
        assert!(filter.is_none());
    }

    #[test]
    fn compile_subscription_filter_compiles_once_for_supported_where_clause() {
        let filter = LiveQueryManager::compile_subscription_filter(
            Some("user_id = CURRENT_USER() AND status IN ('active', 'queued')"),
            &test_user_id(),
        )
        .expect("supported WHERE should compile");
        assert!(filter.is_some());
    }

    #[test]
    fn parse_subscription_table_id_accepts_qualified_table_names() {
        let table_id = LiveQueryManager::parse_subscription_table_id("test_live.items")
            .expect("qualified subscription table should parse");

        assert_eq!(table_id.namespace_id().as_str(), "test_live");
        assert_eq!(table_id.table_name().as_str(), "items");
    }

    #[test]
    fn parse_subscription_table_id_rejects_unqualified_table_names() {
        let error = LiveQueryManager::parse_subscription_table_id("items")
            .expect_err("unqualified subscription table should be rejected");

        assert!(matches!(error, LiveError::InvalidSql(_)));
        assert!(error.to_string().contains("namespace.table format"));
    }

    #[test]
    fn compile_subscription_filter_rejects_unsupported_where_clause() {
        let result = LiveQueryManager::compile_subscription_filter(
            Some("status IN (SELECT status FROM shared.allowed_statuses)"),
            &test_user_id(),
        );
        assert!(matches!(result, Err(LiveError::InvalidOperation(_))));
    }
}
