use std::{ops::ControlFlow, sync::Arc};

use datafusion::sql::sqlparser::ast::{Query, SetExpr, Statement, TableFactor, Visit, Visitor};
use kalamdb_backend::{
    manager::{BackendSessionError, BackendSessionManager},
    session::BackendSessionState,
};
use kalamdb_commons::{
    models::{TransactionId, UserId},
    schemas::TableType,
    Role,
};
use kalamdb_core::{
    app_context::AppContext,
    sql::{
        executor::PreparedExecutionStatement, ExecutionContext, ScalarValue, SqlExecutor,
        SqlImpersonationService,
    },
};
use kalamdb_session::{
    permissions::{PARTITION_USER_REQUIRED, SYSTEM_ROLE_REQUIRED},
    session_settings::LOCAL_USER_SETTING,
};
use kalamdb_sql::{classifier::SqlStatementKind, PostgresSetting};
use pgwire::{
    api::{
        portal::Format,
        results::{Response, Tag},
    },
    error::{ErrorInfo, PgWireError, PgWireResult},
};

use crate::{
    connection::WireConnectionState,
    read_only::{allows_read_only, begin_read_only},
    row_encoder::{
        execution_result_to_responses_with_format_async,
        execution_result_to_responses_with_layout_async, CachedWireResultLayout,
    },
    tx_control::{execute_transaction_control, WireTransactionControl, WireTransactionOutcome},
};

const IN_FAILED_SQLSTATE: &str = "25P02";
const SQL_ERROR_SQLSTATE: &str = "XX000";

/// Session for one wire connection.
///
/// `SELECT *` includes storage columns unless `postgres_wire.show_system_columns`
/// is false. An explicit `SELECT _version` still resolves either way.
pub(crate) fn execution_context_for_wire(
    app_context: &AppContext,
    state: &WireConnectionState,
) -> ExecutionContext {
    let context = ExecutionContext::with_namespace(
        state.auth().user_id.clone(),
        state.auth().role,
        state.current_schema(),
        app_context.base_session_context(),
    )
    .with_missing_partition_user(state.auth().role != Role::User)
    .with_request_id(state.wire_request_id().to_owned())
    .with_session_config(state.session_config());
    // `with_postgres_star` is the plan-cache boundary. HTTP SQL leaves the flag
    // unset, so the two `SELECT *` plans stay distinct in either warmup order.
    if app_context.config().postgres_wire.show_system_columns {
        context
    } else {
        context.with_postgres_star()
    }
}

#[derive(Clone)]
pub struct WireSqlExecutor {
    app_context: Arc<AppContext>,
    sql_executor: Arc<SqlExecutor>,
    session_manager: Arc<BackendSessionManager>,
}

impl WireSqlExecutor {
    pub fn new(
        app_context: Arc<AppContext>,
        sql_executor: Arc<SqlExecutor>,
        session_manager: Arc<BackendSessionManager>,
    ) -> Self {
        Self {
            app_context,
            sql_executor,
            session_manager,
        }
    }

    pub fn session_manager(&self) -> &BackendSessionManager {
        self.session_manager.as_ref()
    }

    pub fn app_context(&self) -> Arc<AppContext> {
        self.app_context.clone()
    }

    pub fn core_sql_executor(&self) -> Arc<SqlExecutor> {
        self.sql_executor.clone()
    }

    /// Stage a bounded run of compatible INSERT statements with one table-metadata
    /// resolution and one transaction write-set batch, preserving one wire tag
    /// per original statement. Unsupported shapes fall through unchanged.
    pub async fn try_execute_insert_batch(
        &self,
        state: &WireConnectionState,
        statements: &[String],
    ) -> PgWireResult<Option<Vec<Response>>> {
        if statements.len() < 2
            || !matches!(
                self.session_manager.block_state(state.session_id()),
                Ok(BackendSessionState::InTransaction { read_only: false })
            )
        {
            return Ok(None);
        }
        let Some(transaction_id) = self
            .session_manager
            .transaction_id(state.session_id())
            .map_err(|error| pg_error(error.to_string()))?
        else {
            return Ok(None);
        };

        // Scoped statements must take the same authorization path as individual executes.
        if local_user(state, Some(&transaction_id)).is_some() {
            return Ok(None);
        }
        let context = self.execution_context(state).with_transaction_id(transaction_id.clone());
        let mut metadata = Vec::with_capacity(statements.len());
        let mut table_id = None;
        for sql in statements {
            let prepared = match self.sql_executor.prepare_statement_metadata(sql, &context) {
                Ok(prepared) => prepared,
                Err(_) => return Ok(None),
            };
            if !matches!(
                prepared.classified_statement.as_ref().map(|statement| statement.kind()),
                Some(SqlStatementKind::Insert(_))
            ) {
                return Ok(None);
            }
            let Some(current_table) = prepared.table_id.as_ref() else {
                return Ok(None);
            };
            if let Some(first_table) = table_id.as_ref() {
                if first_table != current_table {
                    return Ok(None);
                }
            } else {
                table_id = Some(current_table.clone());
            }
            metadata.push(prepared);
        }
        let refs: Vec<&PreparedExecutionStatement> = metadata.iter().collect();
        match self
            .sql_executor
            .try_batch_insert_in_transaction(&refs, &context, &transaction_id)
            .await
        {
            Ok(Some(results)) => {
                let mut responses = Vec::with_capacity(results.len());
                for result in results {
                    responses.extend(
                        execution_result_to_responses_with_format_async(result, None).await?,
                    );
                }
                Ok(Some(responses))
            },
            Ok(None) => Ok(None),
            Err(error) => {
                self.mark_statement_failed_if_in_block(state);
                Ok(Some(vec![Response::Error(Box::new(sql_error_info(&error)))]))
            },
        }
    }

    pub(crate) async fn prepare_statement(
        app_context: &Arc<AppContext>,
        executor: &SqlExecutor,
        state: &WireConnectionState,
        sql: &str,
    ) -> PgWireResult<(PreparedExecutionStatement, Option<UserId>, ExecutionContext)> {
        let mut context = execution_context_for_wire(app_context, state);
        let envelope = if kalamdb_sql::execute_as::is_execute_as(sql) {
            kalamdb_sql::execute_as::parse_execute_as(sql).map_err(|error| {
                PgWireError::UserError(Box::new(error_info("ERROR", "42601", error)))
            })?
        } else {
            None
        };
        let target = if let Some(envelope) = &envelope {
            let target = resolve_delegate(app_context, state, &envelope.username).await?;
            context = context
                .with_effective_identity(target.clone(), Role::User)
                .with_missing_partition_user(false);
            Some(target)
        } else {
            None
        };
        let statement = envelope.as_ref().map_or(sql, |envelope| envelope.inner_sql.as_str());
        let metadata =
            executor.prepare_statement_metadata(statement, &context).map_err(|error| {
                PgWireError::UserError(Box::new(error_info("ERROR", "42601", error.user_message())))
            })?;
        if target.is_some() {
            require_scoped_statement(app_context, &metadata, &context, false)?;
        }
        if target.is_none() {
            if let Some((transaction, user)) = state.session_config().authorized_local_user() {
                let active =
                    app_context.backend_session_manager().transaction_id(state.session_id());
                if matches!(active, Ok(Some(id)) if id == transaction) {
                    context = context
                        .with_effective_identity(user, Role::User)
                        .with_missing_partition_user(false);
                }
            }
        }
        Ok((metadata, target, context))
    }

    pub async fn execute_metadata(
        &self,
        state: &WireConnectionState,
        metadata: &PreparedExecutionStatement,
        params: Vec<ScalarValue>,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<Response>> {
        self.execute_metadata_with_layout(state, metadata, params, column_format, None, None)
            .await
    }

    pub(crate) async fn execute_metadata_with_layout(
        &self,
        state: &WireConnectionState,
        metadata: &PreparedExecutionStatement,
        params: Vec<ScalarValue>,
        column_format: Option<&Format>,
        cached_layout: Option<&CachedWireResultLayout>,
        delegated_user: Option<&UserId>,
    ) -> PgWireResult<Vec<Response>> {
        if let Some(mut control) = connection_transaction_control(metadata) {
            if control == WireTransactionControl::Begin {
                match begin_read_only(&metadata.sql) {
                    Ok(true) => control = WireTransactionControl::BeginReadOnly,
                    Ok(false) => {},
                    Err(message) => {
                        return self.statement_error(state, local_user_error("42601", message))
                    },
                }
            }
            return self.execute_connection_transaction(state, control).await;
        }

        let is_rollback_to_savepoint = metadata
            .classified_statement
            .as_ref()
            .is_some_and(|stmt| matches!(stmt.kind(), SqlStatementKind::RollbackToSavepoint(_)));

        let transaction_id = if is_rollback_to_savepoint {
            self.session_manager
                .transaction_id(state.session_id())
                .map_err(|error| pg_error(error.to_string()))?
        } else {
            match self.session_manager.active_transaction_with_access(state.session_id()) {
                Ok((_, true)) if !allows_read_only(metadata) => {
                    return self.statement_error(
                        state,
                        local_user_error(
                            "25006",
                            "cannot execute this statement in a read-only transaction",
                        ),
                    );
                },
                Ok((transaction_id, _)) => transaction_id,
                Err(error @ BackendSessionError::FailedBlock(_)) => {
                    return Ok(vec![Response::Error(Box::new(error_info(
                        "ERROR",
                        IN_FAILED_SQLSTATE,
                        error.to_string(),
                    )))]);
                },
                Err(error) => return Err(pg_error(error.to_string())),
            }
        };

        if let Some((value, local)) = user_setting(metadata) {
            let result = self.set_local_user(state, transaction_id.as_ref(), value, local).await;
            return match result {
                Ok(()) => Ok(vec![Response::Execution(Tag::new("SET"))]),
                Err(error) => self.statement_error(state, error),
            };
        }

        let mut exec_ctx = self.execution_context(state);
        let selected_user = local_user(state, transaction_id.as_ref());
        let scoped_metadata;
        let metadata = if let Some(user) = selected_user.filter(|_| !is_rollback_to_savepoint) {
            if delegated_user.is_some() {
                return self.statement_error(
                    state,
                    local_user_error(
                        "0A000",
                        "EXECUTE AS cannot be combined with SET LOCAL kalam.user_id",
                    ),
                );
            }
            if let Err(error) = resolve_local_user(&self.app_context, state, user.as_str()).await {
                return self.statement_error(state, error);
            }
            exec_ctx = exec_ctx
                .with_effective_identity(user, Role::User)
                .with_missing_partition_user(false);
            scoped_metadata = match self
                .sql_executor
                .prepare_statement_metadata(&metadata.sql, &exec_ctx)
            {
                Ok(metadata) => metadata,
                Err(error) => {
                    return self
                        .statement_error(state, local_user_error("42501", error.user_message()));
                },
            };
            // Re-check DML against the table resolved under the current search_path.
            if matches!(
                scoped_metadata.classified_statement.as_ref().map(|statement| statement.kind()),
                Some(
                    SqlStatementKind::Insert(_)
                        | SqlStatementKind::Update(_)
                        | SqlStatementKind::Delete(_),
                )
            ) {
                if let Err(error) =
                    require_scoped_statement(&self.app_context, &scoped_metadata, &exec_ctx, true)
                {
                    return match error {
                        PgWireError::UserError(error) => {
                            self.mark_statement_failed_if_in_block(state);
                            Ok(vec![Response::Error(error)])
                        },
                        other => Err(other),
                    };
                }
            }
            &scoped_metadata
        } else if let Some(user) = delegated_user {
            // Re-prepare under the current session search_path so unqualified DML cannot
            // keep a Parse-time USER/STREAM table_id while Execute resolves a SHARED table.
            let user_id = match resolve_delegate(&self.app_context, state, user.as_str()).await {
                Ok(user_id) => user_id,
                Err(PgWireError::UserError(error)) => {
                    self.mark_statement_failed_if_in_block(state);
                    return Ok(vec![Response::Error(error)]);
                },
                Err(error) => return Err(error),
            };
            exec_ctx = exec_ctx
                .with_effective_identity(user_id, Role::User)
                .with_missing_partition_user(false);
            scoped_metadata = match self
                .sql_executor
                .prepare_statement_metadata(&metadata.sql, &exec_ctx)
            {
                Ok(metadata) => metadata,
                Err(error) => {
                    return self
                        .statement_error(state, local_user_error("42501", error.user_message()));
                },
            };
            if let Err(error) =
                require_scoped_statement(&self.app_context, &scoped_metadata, &exec_ctx, false)
            {
                return match error {
                    PgWireError::UserError(error) => {
                        self.mark_statement_failed_if_in_block(state);
                        Ok(vec![Response::Error(error)])
                    },
                    other => Err(other),
                };
            }
            &scoped_metadata
        } else {
            metadata
        };
        if let Some(transaction_id) = transaction_id {
            exec_ctx = exec_ctx.with_transaction_id(transaction_id);
        }

        kalamdb_observability::kdb_await_in_info_span!(
            async {
                match self.sql_executor.execute_with_metadata(metadata, &exec_ctx, params).await {
                    Ok(result) => {
                        if is_rollback_to_savepoint {
                            let _ =
                                self.session_manager.recover_failed_transaction(state.session_id());
                        }
                        // `entered()` guards are !Send. Instrument the encode future so
                        // the wire handler stays Send under the traceability feature.
                        kalamdb_observability::kdb_await_in_info_span!(
                            execution_result_to_responses_with_layout_async(
                                result,
                                column_format,
                                cached_layout,
                            ),
                            "wire.encode"
                        )
                    },
                    Err(error) => {
                        self.mark_statement_failed_if_in_block(state);
                        Ok(vec![Response::Error(Box::new(sql_error_info(&error)))])
                    },
                }
            },
            "wire.execute"
        )
    }

    pub async fn execute(
        &self,
        state: &WireConnectionState,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        let prepared =
            Self::prepare_statement(&self.app_context, &self.sql_executor, state, sql).await;
        let (metadata, target, _) = match prepared {
            Ok(prepared) => prepared,
            Err(PgWireError::UserError(error)) => {
                self.mark_statement_failed_if_in_block(state);
                return Ok(vec![Response::Error(error)]);
            },
            Err(error) => return Err(error),
        };
        self.execute_metadata_with_layout(state, &metadata, Vec::new(), None, None, target.as_ref())
            .await
    }

    async fn set_local_user(
        &self,
        state: &WireConnectionState,
        transaction: Option<&TransactionId>,
        value: Option<&str>,
        local: bool,
    ) -> PgWireResult<()> {
        if !local {
            return Err(local_user_error("0A000", "kalam.user_id requires SET LOCAL"));
        }
        let transaction = transaction.ok_or_else(|| {
            local_user_error("25000", "SET LOCAL kalam.user_id requires an explicit transaction")
        })?;
        let user = match value {
            Some(value) => Some(resolve_local_user(&self.app_context, state, value).await?),
            None => None,
        };
        state.session_config().set_authorized_local_user(transaction, user);
        Ok(())
    }

    fn statement_error(
        &self,
        state: &WireConnectionState,
        error: PgWireError,
    ) -> PgWireResult<Vec<Response>> {
        match error {
            PgWireError::UserError(error) => {
                self.mark_statement_failed_if_in_block(state);
                Ok(vec![Response::Error(error)])
            },
            error => Err(error),
        }
    }

    pub(crate) fn current_local_scope(
        &self,
        state: &WireConnectionState,
    ) -> Option<(TransactionId, UserId)> {
        let (transaction, user) = state.session_config().authorized_local_user()?;
        let active = self.session_manager.transaction_id(state.session_id());
        matches!(active, Ok(Some(id)) if id == transaction).then_some((transaction, user))
    }

    pub(crate) async fn check_suspended_scope(
        &self,
        state: &WireConnectionState,
        portal: &str,
    ) -> PgWireResult<()> {
        let scope = self.current_local_scope(state);
        if scope != state.suspended_scope(portal) {
            self.mark_statement_failed_if_in_block(state);
            return Err(local_user_error("34000", "portal user context changed"));
        }
        if let Some((_, user)) = scope {
            if let Err(error) = resolve_local_user(&self.app_context, state, user.as_str()).await {
                self.mark_statement_failed_if_in_block(state);
                return Err(error);
            }
        }
        if let Err(error) = self.session_manager.ensure_block_allows_work(state.session_id()) {
            return Err(local_user_error(IN_FAILED_SQLSTATE, error.to_string()));
        }
        Ok(())
    }

    fn execution_context(&self, state: &WireConnectionState) -> ExecutionContext {
        execution_context_for_wire(&self.app_context, state)
    }

    pub(crate) fn mark_statement_failed_if_in_block(&self, state: &WireConnectionState) {
        if matches!(self.session_manager.transaction_id(state.session_id()), Ok(Some(_))) {
            let _ = self.session_manager.mark_statement_failed(state.session_id());
        }
    }

    pub fn statement_supports_implicit_batch_transaction(
        &self,
        sql: &str,
        state: &WireConnectionState,
    ) -> bool {
        let exec_ctx = self.execution_context(state);
        let Ok(metadata) = self.sql_executor.prepare_statement_metadata(sql, &exec_ctx) else {
            return true;
        };
        user_setting(&metadata).is_none()
            && metadata
                .classified_statement
                .as_ref()
                .is_none_or(|statement| statement.kind().joins_implicit_transaction())
    }

    async fn execute_connection_transaction(
        &self,
        state: &WireConnectionState,
        control: WireTransactionControl,
    ) -> PgWireResult<Vec<Response>> {
        let outcome =
            execute_transaction_control(self.session_manager(), state.session_id(), control).await;
        Ok(vec![match outcome {
            Ok(WireTransactionOutcome::Began { .. }) => {
                state
                    .session_config()
                    .begin_with_access(control == WireTransactionControl::BeginReadOnly);
                Response::TransactionStart(Tag::new("BEGIN"))
            },
            Ok(WireTransactionOutcome::Committed) => {
                state.session_config().commit();
                Response::TransactionEnd(Tag::new("COMMIT"))
            },
            Ok(WireTransactionOutcome::RolledBack) => {
                state.session_config().rollback();
                Response::TransactionEnd(Tag::new("ROLLBACK"))
            },
            Err(error) => {
                if matches!(control, WireTransactionControl::Commit)
                    && matches!(
                        self.session_manager().has_open_block(state.session_id()),
                        Ok(false)
                    )
                {
                    state.session_config().rollback();
                }
                backend_session_error_to_response(error)
            },
        }])
    }
}

fn user_setting(metadata: &PreparedExecutionStatement) -> Option<(Option<&str>, bool)> {
    let SqlStatementKind::PostgresSetting(PostgresSetting::Set { name, value, local }) =
        metadata.classified_statement.as_ref()?.kind()
    else {
        return None;
    };
    (name == LOCAL_USER_SETTING).then_some((value.as_deref(), *local))
}

fn local_user(state: &WireConnectionState, transaction: Option<&TransactionId>) -> Option<UserId> {
    let (selected_transaction, user) = state.session_config().authorized_local_user()?;
    (transaction == Some(&selected_transaction)).then_some(user)
}

fn local_user_error(code: &str, message: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(error_info("ERROR", code, message)))
}

async fn resolve_local_user(
    app_context: &Arc<AppContext>,
    state: &WireConnectionState,
    username: &str,
) -> PgWireResult<UserId> {
    let user = resolve_delegate(app_context, state, username).await?;
    let role = app_context.system_tables().users().role_for_impersonation_target(&user);
    if role != Role::User {
        return Err(local_user_error("42501", "kalam.user_id can only select an ordinary user"));
    }
    Ok(user)
}

async fn resolve_delegate(
    app_context: &Arc<AppContext>,
    state: &WireConnectionState,
    username: &str,
) -> PgWireResult<UserId> {
    SqlImpersonationService::new(Arc::clone(app_context))
        .resolve_execute_as_user(&state.auth().user_id, state.auth().role, username)
        .await
        .map_err(|error| PgWireError::UserError(Box::new(sql_error_info(&error))))
}

fn require_scoped_statement(
    app_context: &AppContext,
    metadata: &PreparedExecutionStatement,
    context: &ExecutionContext,
    allow_shared: bool,
) -> PgWireResult<()> {
    let table_id = match metadata.classified_statement.as_ref().map(|statement| statement.kind()) {
        Some(SqlStatementKind::Select) => metadata
            .datafusion_statement
            .as_deref()
            .filter(|statement| is_single_table_select(statement))
            .and_then(|statement| {
                kalamdb_sql::extract_query_table_id_from_statement(
                    statement,
                    &context.default_namespace(),
                )
            }),
        Some(
            SqlStatementKind::Insert(_) | SqlStatementKind::Update(_) | SqlStatementKind::Delete(_),
        ) => metadata.table_id.clone(),
        _ => None,
    };
    let table_type = table_id
        .as_ref()
        .and_then(|id| app_context.schema_registry().get(id))
        .map(|table| table.table_entry().table_type);
    let allowed = match table_type {
        Some(TableType::User | TableType::Stream) => true,
        Some(TableType::Shared) => allow_shared,
        _ => false,
    };
    if allowed {
        return Ok(());
    }
    let message = if allow_shared {
        "PGWire SET LOCAL kalam.user_id supports a single-table SELECT or INSERT, UPDATE, or DELETE on a USER, STREAM, or SHARED table"
    } else {
        "PGWire EXECUTE AS supports a single-table SELECT or INSERT, UPDATE, or DELETE on a USER or STREAM table"
    };
    Err(PgWireError::UserError(Box::new(error_info("ERROR", "0A000", message))))
}

fn is_single_table_select(statement: &Statement) -> bool {
    let Statement::Query(query) = statement else {
        return false;
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    let [from] = select.from.as_slice() else {
        return false;
    };
    if query.with.is_some()
        || select.into.is_some()
        || !from.joins.is_empty()
        || !matches!(from.relation, TableFactor::Table { args: None, .. })
    {
        return false;
    }

    // Cover subqueries inside projections, predicates, and ordering without
    // letting their tables escape the scope check on the outer FROM item.
    struct RejectNestedQuery(bool);
    impl Visitor for RejectNestedQuery {
        type Break = ();

        fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
            if std::mem::replace(&mut self.0, true) {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    statement.visit(&mut RejectNestedQuery(false)).is_continue()
}

fn connection_transaction_control(
    metadata: &PreparedExecutionStatement,
) -> Option<WireTransactionControl> {
    match metadata.classified_statement.as_ref()?.kind() {
        SqlStatementKind::BeginTransaction => Some(WireTransactionControl::Begin),
        SqlStatementKind::CommitTransaction => Some(WireTransactionControl::Commit),
        SqlStatementKind::RollbackTransaction => Some(WireTransactionControl::Rollback),
        _ => None,
    }
}

pub fn backend_session_error_to_response(error: BackendSessionError) -> Response {
    let sqlstate = match &error {
        BackendSessionError::FailedBlock(_) => IN_FAILED_SQLSTATE,
        BackendSessionError::TransactionEngine {
            sqlstate: Some(sqlstate),
            ..
        } => sqlstate,
        BackendSessionError::ActiveBlock(msg) if msg.contains("no active") => "25P01",
        BackendSessionError::ActiveBlock(_) => "25001",
        _ => SQL_ERROR_SQLSTATE,
    };
    Response::Error(Box::new(error_info("ERROR", sqlstate, error.to_string())))
}

pub fn pg_error(message: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(error_info("ERROR", SQL_ERROR_SQLSTATE, message)))
}

fn sql_error_info(error: &kalamdb_core::error::KalamDbError) -> ErrorInfo {
    let message = error.user_message();
    let mut info = error_info("ERROR", error.sqlstate(), message.as_ref());
    if let Some((_, rest)) = message.split_once("foreign key violation on table \"") {
        if let Some((table, after)) = rest.split_once('"') {
            info.table = Some(table.to_string());
            if let Some((_, detail)) = after.split_once(" detail ") {
                let detail = detail.trim();
                if !detail.is_empty() {
                    info.detail = Some(detail.to_string());
                }
            }
        }
    }
    info
}

pub(crate) fn error_info(
    severity: impl Into<String>,
    code: impl Into<String>,
    message: impl Into<String>,
) -> ErrorInfo {
    let mut info = ErrorInfo::new(severity.into(), code.into(), message.into());
    if info.message.ends_with(PARTITION_USER_REQUIRED) {
        info.code = "42501".into();
        // Some GUI clients only display the primary message.
        info.message.push_str(
            ". Connect as the target user to browse, or use EXECUTE AS '<username>' (SELECT ...) for a single table.",
        );
        info.hint = Some(
            "Select an ordinary user. Run EXECUTE AS outside a transaction for STREAM tables. \
             For USER tables you can also run BEGIN, SET LOCAL kalam.user_id = '<username>', \
             the query, then COMMIT on the same connection."
                .into(),
        );
    } else if info.message.ends_with(SYSTEM_ROLE_REQUIRED) {
        info.code = "42501".into();
        info.message.push_str(" Reconnect using a DBA or system account.");
        info.hint = Some(
            "Run SELECT current_user to check which login reached KalamDB, especially through a gateway.".into(),
        );
    }
    info
}

#[cfg(test)]
mod tests {
    use kalamdb_core::error::KalamDbError;

    use super::{is_single_table_select, sql_error_info};

    #[test]
    fn delegated_read_requires_a_single_select_from_one_table() {
        for (sql, expected) in [
            ("SELECT current_user, m.body FROM app.messages m WHERE m.id = $1", true),
            ("SELECT m.body FROM app.messages m ORDER BY m.id FETCH FIRST 10 ROWS ONLY", true),
            ("SELECT 1", false),
            ("SELECT * INTO app.copy FROM app.messages", false),
            ("SELECT * FROM app.messages JOIN app.other ON true", false),
            ("SELECT * FROM app.messages WHERE EXISTS (SELECT 1 FROM app.other)", false),
            ("SELECT * FROM app.messages UNION ALL SELECT * FROM app.other", false),
            ("WITH m AS (SELECT * FROM app.messages) SELECT * FROM m", false),
        ] {
            let statement = kalamdb_sql::parser::KalamParser::parse_one(sql).unwrap();
            assert_eq!(is_single_table_select(&statement), expected, "{sql}");
        }
    }

    #[test]
    fn foreign_key_error_puts_the_column_in_the_first_detail_group() {
        let message = "foreign key violation on table \"posts\" detail Key (author)=(999) is not \
                       present in table \"authors\".";
        let info = sql_error_info(&KalamDbError::InvalidOperation(message.to_string()));

        assert_eq!(info.code, "23503");
        assert_eq!(info.table.as_deref(), Some("posts"));
        assert_eq!(
            info.detail.as_deref(),
            Some("Key (author)=(999) is not present in table \"authors\".")
        );
    }
}

#[cfg(test)]
mod permission_hint_regression {
    use super::{error_info, PARTITION_USER_REQUIRED, SYSTEM_ROLE_REQUIRED};

    #[test]
    fn permission_hints_survive_clients_that_only_display_the_primary_message() {
        let partition = error_info("ERROR", "42501", PARTITION_USER_REQUIRED);
        assert_eq!(partition.code, "42501");
        assert!(partition.message.contains("EXECUTE AS"));
        assert!(partition.hint.unwrap().contains("outside a transaction for STREAM"));
        let system = error_info("ERROR", "42501", SYSTEM_ROLE_REQUIRED);
        assert_eq!(system.code, "42501");
        assert!(system.message.contains("DBA"));
        assert!(system.hint.unwrap().contains("current_user"));
        assert!(error_info("ERROR", "42501", "permission denied").hint.is_none());
    }
}
