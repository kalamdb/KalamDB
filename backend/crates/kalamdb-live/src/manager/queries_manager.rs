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
    models::{
        InitialLoadState, LiveRoute, LoadCursor, SharedConnectionState, StorageSync,
        SubscriptionResult, SyncReceipt,
    },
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
        self.register_with_load(connection_state, request, initial_data_options, None)
            .await
    }

    /// Page a device's live query result from current authorized
    /// storage. This mode never looks up or populates the event replay cache.
    pub async fn register_storage_sync(
        &self,
        connection_state: &SharedConnectionState,
        request: &SubscriptionRequest,
        token: &str,
        previous_token: Option<&str>,
    ) -> Result<SubscriptionResult, LiveError> {
        let options = request.options.as_ref();
        if options.is_some_and(|o| o.last_rows.is_some() || o.replay_pages.is_some()) {
            return Err(LiveError::InvalidOperation(
                "sync does not accept last_rows or replay_pages".into(),
            ));
        }
        let max = kalamdb_commons::websocket::MAX_ROWS_PER_BATCH;
        let limit = options.and_then(|o| o.batch_size).unwrap_or(max).clamp(1, max);
        let initial = InitialDataOptions::batch(None, None, limit);
        self.register_with_load(
            connection_state,
            request,
            Some(initial),
            Some((Arc::from(token), previous_token)),
        )
        .await
    }

    async fn register_with_load(
        &self,
        connection_state: &SharedConnectionState,
        request: &SubscriptionRequest,
        initial_data_options: Option<InitialDataOptions>,
        tokens: Option<(Arc<str>, Option<&str>)>,
    ) -> Result<SubscriptionResult, LiveError> {
        let storage_sync = tokens.is_some();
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

        if storage_sync && !matches!(table_def.table_type, TableType::User | TableType::Shared) {
            return Err(LiveError::InvalidOperation("sync requires a USER or SHARED table".into()));
        }
        if initial_data_options.is_some() {
            if let Some(barrier) = self.apply_barrier.get() {
                barrier
                    .wait_for_table_apply_barrier(&table_id, table_def.table_type, &user_id)
                    .await?;
            }
        }

        let version_domain = table_def.shared_version_domain();
        let supplied = request.options.as_ref().and_then(|options| options.version_domain.as_ref());
        let previous = request.options.as_ref().and_then(|o| o.from);
        let resuming = initial_data_options.as_ref().is_some_and(|o| o.since_seq.is_some());
        if !storage_sync {
            Self::validate_resume_domain(version_domain.as_ref(), supplied, resuming)?;
        }

        // Determine batch size
        let batch_size = request
            .options
            .as_ref()
            .and_then(|options| options.batch_size)
            .unwrap_or(kalamdb_commons::websocket::MAX_ROWS_PER_BATCH)
            .clamp(1, kalamdb_commons::websocket::MAX_ROWS_PER_BATCH);

        // Compile row-local filter from WHERE clause once for live change fanout.
        let where_clause = parsed_query.where_clause;
        let filter_expr = Self::compile_subscription_filter(where_clause.as_deref(), &user_id)?;
        let (authorization, live_route) = if matches!(
            table_def.table_type,
            TableType::Shared | TableType::User | TableType::Stream
        ) && !matches!(user_role, Role::Dba | Role::System)
        {
            let binder = self.authorization_binder.get().ok_or_else(|| {
                LiveError::PermissionDenied(
                    "Live RLS binder is unavailable; subscription fails closed".to_string(),
                )
            })?;
            if !storage_sync && binder.requires_storage_sync(&table_id) {
                return Err(LiveError::PermissionDenied(
                    "Historical subscription disabled for this table; use SYNC".into(),
                ));
            }
            let (authorization, live_route) = binder.bind(&table_id, &user_id, user_role).await?;
            (Some(authorization), live_route.filtered(filter_expr.as_ref()))
        } else {
            (None, LiveRoute::Broadcast)
        };

        // Extract column projections from SELECT clause (None = SELECT *, all columns)
        let projections = parsed_query.projections;

        let scope_user = match table_def.table_type {
            kalamdb_commons::TableType::Shared => None,
            _ => Some(user_id.clone()),
        };
        if initial_data_options.is_some() && !storage_sync {
            self.registry.replay().bind_domain(
                scope_user.as_ref(),
                &table_id,
                version_domain.as_ref(),
            );
        }

        let sync_auth = authorization.clone();
        let mut replace = storage_sync;
        // Register the subscription
        let live_id = self
            .subscription_service
            .register_with_mode(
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
                storage_sync,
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
                        return self.replay_page(
                            connection_state,
                            &live_id,
                            &table_id,
                            scope_user.as_ref(),
                            from,
                            None,
                            None,
                            batch_size,
                        );
                    }
                    return self.resume_from_replay(
                        connection_state,
                        &live_id,
                        &table_id,
                        scope_user.as_ref(),
                        from,
                    );
                }

                let can_merge = if let Some((token, prior)) = &tokens {
                    let receipt = SyncReceipt {
                        token: Arc::clone(token),
                        checkpoint: None,
                        user: user_id.clone(),
                        role: user_role,
                        table: Arc::clone(&table_def),
                        query: connection_state.subscription_query(&request.id).ok_or_else(
                            || LiveError::NotFound("Subscription closed during sync".into()),
                        )?,
                        authorization: sync_auth.clone(),
                        filtered: where_clause.is_some(),
                    };
                    let matched = self.registry.replay().begin_sync(
                        scope_user.as_ref(),
                        &table_id,
                        *prior,
                        previous,
                        receipt,
                    );
                    matched && version_domain.as_ref() == supplied
                } else {
                    false
                };

                // The route is already buffering. Install the exact local snapshot
                // boundary before releasing any changes, even for a single page.
                let (snapshot_version, first_page) = if storage_sync {
                    (self.schema_lookup.sync_version_bound(&table_id, &user_id, None).await?, None)
                } else if let Some(snapshot_version) = fetch_options.until_seq {
                    (Some(snapshot_version), None)
                } else {
                    self.initial_data_fetcher
                        .start_snapshot(
                            &live_id,
                            user_role,
                            &table_id,
                            table_def.table_type,
                            &fetch_options,
                            where_clause.as_deref(),
                            projections.as_deref(),
                        )
                        .await?
                };

                connection_state.set_snapshot_end(&request.id, snapshot_version);
                if let Some((token, _)) = tokens {
                    replace = !(can_merge
                        && previous <= snapshot_version
                        && self.registry.replay().sync_current(
                            scope_user.as_ref(),
                            &table_id,
                            &token,
                        ));
                    let sync = StorageSync {
                        token,
                        authorization: sync_auth,
                        table: Arc::clone(&table_def),
                        predicate: where_clause.as_deref().map(Arc::from),
                        through: snapshot_version,
                        next_after: if replace { None } else { previous },
                    };
                    return self
                        .storage_page(
                            connection_state,
                            &live_id,
                            &table_id,
                            sync,
                            batch_size,
                            projections.as_deref(),
                        )
                        .await;
                }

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
                connection_state.set_cursor(
                    &request.id,
                    LoadCursor::Snapshot {
                        through: snapshot_version,
                        predicate: where_clause.as_deref().map(Arc::from),
                    },
                );
                if let Some(page) = first_page {
                    return Ok(page);
                }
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
            replace,
            version_domain,
            live_id,
            initial_data,
            schema,
        })
    }

    async fn storage_page(
        &self,
        connection: &SharedConnectionState,
        live_id: &LiveQueryId,
        table_id: &TableId,
        mut sync: StorageSync,
        batch_size: usize,
        projections: Option<&[String]>,
    ) -> Result<InitialDataResult, LiveError> {
        let id = live_id.subscription_id();
        let stale = || {
            LiveError::InvalidOperation(
                "stale resume cursor: visibility, schema or live delivery changed during sync"
                    .into(),
            )
        };
        let role = connection.user_role().ok_or_else(stale)?;
        // The SQL reader applies the authenticated role and RLS to each
        // storage page. Reject a changed binding even on an empty page.
        let validate = || -> Result<(), LiveError> {
            let current = self.schema_lookup.get_table_definition(table_id).ok_or_else(stale)?;
            if current.table_type != sync.table.table_type
                || current.created_at != sync.table.created_at
                || current.schema_version != sync.table.schema_version
                || current.shared_version_domain() != sync.table.shared_version_domain()
                || !connection.is_loading(id)
                || sync.authorization.as_ref().is_some_and(|auth| !auth.is_current())
            {
                return Err(stale());
            }
            Ok(())
        };
        validate()?;
        let page = self
            .initial_data_fetcher
            .fetch_sync_page(live_id, role, table_id, &sync, batch_size, projections)
            .await?;
        validate()?;
        if page.has_more {
            sync.next_after = Some(page.last_seq.ok_or_else(stale)?);
            connection.set_cursor(id, LoadCursor::Sync(sync));
        } else {
            let owner = (sync.table.table_type == TableType::User).then_some(live_id.user_id());
            self.registry
                .replay()
                .complete_sync(owner, table_id, &sync.token, page.last_seq);
        }
        Ok(page)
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

        connection_state.set_snapshot_end(live_id.subscription_id(), Some(from));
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
            has_more: false,
            snapshot_end_seq: Some(from),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn replay_page(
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
        let page = self
            .registry
            .replay()
            .page_after(scope_user, table_id, from, through, batch_size)
            .ok_or_else(|| {
                LiveError::InvalidOperation(
                    "stale resume cursor: complete-event history expired during replay".into(),
                )
            })?;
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
        connection_state.set_snapshot_end(live_id.subscription_id(), Some(page.through));
        connection_state.set_cursor(
            live_id.subscription_id(),
            LoadCursor::Replay {
                generation: page.generation,
                through: page.through,
                next_after: page.has_more.then_some(page.next_after),
            },
        );
        let notifications = crate::notification::project_resume_page(&handle, &page.events)?;
        Ok(InitialDataResult {
            replay_notifications: Some(notifications),
            rows: Vec::new(),
            last_seq: Some(page.next_after),
            has_more: page.has_more,
            snapshot_end_seq: Some(page.through),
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
        let load = sub_state
            .initial_load
            .ok_or_else(|| LiveError::InvalidOperation("No pending subscription batch".into()))?;
        let live_id = &sub_state.live_id;
        let table_id = &sub_state.table_id;
        let InitialLoadState {
            cursor,
            projections,
            batch_size,
            ..
        } = *load;
        let projections = projections.as_deref().map(Vec::as_slice);
        match cursor {
            LoadCursor::Sync(sync) => {
                if sync.next_after.is_none() || since_seq != sync.next_after {
                    return Err(LiveError::InvalidOperation(
                        "Unexpected storage sync acknowledgement".into(),
                    ));
                }
                self.storage_page(
                    connection_state,
                    live_id,
                    table_id,
                    sync,
                    batch_size,
                    projections,
                )
                .await
            },
            LoadCursor::Replay {
                generation,
                through,
                next_after,
            } => {
                let from = next_after.ok_or_else(|| {
                    LiveError::InvalidOperation("Replay is already complete".into())
                })?;
                if since_seq != Some(from) {
                    return Err(LiveError::InvalidOperation(
                        "Unexpected replay page acknowledgement".into(),
                    ));
                }
                let owner = (!sub_state.is_shared).then_some(live_id.user_id());
                self.replay_page(
                    connection_state,
                    live_id,
                    table_id,
                    owner,
                    from,
                    Some(through),
                    Some(generation),
                    batch_size,
                )
            },
            LoadCursor::Snapshot { through, predicate } => {
                let role = connection_state.user_role().ok_or_else(|| {
                    LiveError::InvalidOperation("Missing role for subscription".into())
                })?;
                let table = self.schema_lookup.get_table_definition(table_id).ok_or_else(|| {
                    LiveError::NotFound(format!("Table {} not found for batch fetch", table_id))
                })?;
                let options = InitialDataOptions::batch(since_seq, through, batch_size);
                self.initial_data_fetcher
                    .fetch_initial_data(
                        live_id,
                        role,
                        table_id,
                        table.table_type,
                        options,
                        predicate.as_deref(),
                        projections,
                    )
                    .await
            },
        }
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
    use std::{collections::BTreeMap, sync::Arc};

    use datafusion_common::ScalarValue;
    use kalamdb_commons::{
        constants::SystemColumnNames,
        ids::VersionId,
        models::{rows::Row, SchemaId, TableId, TableName, UserId},
        schemas::{
            table_options::{SharedTableOptions, SystemTableOptions, TableCompression},
            TableDefinition, TableOptions,
        },
        websocket::ChangeNotification,
        Role, TableType,
    };

    use super::LiveQueryManager;
    use crate::{error::LiveError, models::SyncReceipt, replay_log::ReplayLog};

    fn test_user_id() -> UserId {
        UserId::new("test-user")
    }

    fn table_id() -> TableId {
        TableId::new(SchemaId::from("shared"), TableName::from("events"))
    }

    #[test]
    fn sync_tracks_continuity_without_retaining_100k_changes() {
        let log = ReplayLog::new();
        let table = table_id();
        let schema = Arc::new(shared_table_def());
        let receipt = |token: &str| SyncReceipt {
            token: Arc::from(token),
            user: test_user_id(),
            role: Role::Dba,
            query: Arc::from("SELECT * FROM shared.events"),
            table: Arc::clone(&schema),
            authorization: None,
            filtered: false,
            checkpoint: None,
        };
        let from = VersionId::try_from_i64(10).unwrap();
        assert!(!log.begin_sync(None, &table, None, None, receipt("first")));
        assert!(!log.begin_sync(None, &table, Some("first"), Some(from), receipt("partial")));
        log.complete_sync(None, &table, "first", Some(from));
        let row = |version| {
            Row::new(BTreeMap::from([(
                SystemColumnNames::VERSION.to_owned(),
                ScalarValue::Int64(Some(version)),
            )]))
        };
        for version in 11..=100_010 {
            let change = ChangeNotification::insert(table.clone(), row(version));
            log.record(None, &table, Arc::new(change));
        }
        assert!(log.page_after(None, &table, from, None, 100).is_none());
        let mut other = receipt("other");
        other.user = UserId::new("other");
        assert!(!log.begin_sync(None, &table, Some("first"), Some(from), other));
        for device in 0..16 {
            let hint = receipt(&format!("device-{device}"));
            assert!(!log.begin_sync(None, &table, None, None, hint));
        }
        assert!(log.begin_sync(None, &table, Some("first"), Some(from), receipt("next")));
        let delete = ChangeNotification::delete_soft(table.clone(), row(100_011));
        log.record(None, &table, Arc::new(delete));
        log.complete_sync(None, &table, "next", Some(from));
        assert!(!log.sync_current(None, &table, "next"));
        assert!(!log.begin_sync(None, &table, Some("next"), Some(from), receipt("fresh")));
    }

    #[test]
    fn sync_evicts_by_query_bytes_and_count_across_devices() {
        let log = ReplayLog::new();
        let table = table_id();
        let schema = Arc::new(shared_table_def());
        let receipt = |token: &str, query: Arc<str>| SyncReceipt {
            token: Arc::from(token),
            user: test_user_id(),
            role: Role::Dba,
            query,
            table: Arc::clone(&schema),
            authorization: None,
            filtered: false,
            checkpoint: None,
        };
        let large: Arc<str> = Arc::from("x".repeat(3 * 1024 * 1024));
        let from = VersionId::try_from_i64(10).unwrap();
        log.begin_sync(None, &table, None, None, receipt("first", large.clone()));
        log.complete_sync(None, &table, "first", Some(from));
        log.begin_sync(None, &table, None, None, receipt("second", large.clone()));
        assert!(!log.sync_current(None, &table, "first"));
        assert!(log.sync_current(None, &table, "second"));
        assert!(!log.begin_sync(None, &table, Some("first"), Some(from), receipt("third", large)));
        for i in 0..1024 {
            log.begin_sync(None, &table, None, None, receipt(&i.to_string(), Arc::from("q")));
        }
        assert!(!log.sync_current(None, &table, "third"));
        assert!(log.sync_current(None, &table, "0"));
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
