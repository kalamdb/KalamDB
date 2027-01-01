use std::{fmt::Debug, sync::Arc};

use async_trait::async_trait;
use futures_util::{Sink, SinkExt};
use kalamdb_backend::session::BackendSessionState;
use pgwire::{
    api::{
        portal::{Portal, PortalExecutionState},
        query::{send_describe_response, ExtendedQueryHandler, SimpleQueryHandler},
        results::{DescribeResponse, DescribeStatementResponse, FieldInfo, Response},
        stmt::StoredStatement,
        store::{Entry, PortalStore},
        ClientInfo, ClientPortalStore, Type, DEFAULT_NAME,
    },
    error::{ErrorInfo, PgWireError, PgWireResult},
    messages::{
        extendedquery::{
            Bind, BindComplete, Close, CloseComplete, Describe, Execute, Parse, ParseComplete,
            Sync as PgSync, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
        },
        response::{ReadyForQuery, TransactionStatus},
        PgWireBackendMessage,
    },
};

use crate::{
    connection::{WireConnectionState, WirePortal, WirePreparedStatement},
    params::portal_parameters_to_scalar_values,
    sql_exec::{backend_session_error_to_response, pg_error, WireSqlExecutor},
    statement::{KalamQueryParser, WireCachedStatement},
};

/// Bound intermediate INSERT parsing and staging for PostgreSQL simple-query batches.
const WIRE_INSERT_BATCH_MAX_STATEMENTS: usize = 512;

fn require_current_session(state: &WireConnectionState) -> PgWireResult<()> {
    if state.authorization_current() {
        return Ok(());
    }
    Err(PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".into(),
        "28000".into(),
        "Session authorization changed. Reconnect.".into(),
    ))))
}

fn is_insert_batch_candidate(sql: &str) -> bool {
    sql.split_ascii_whitespace()
        .next()
        .is_some_and(|word| word.eq_ignore_ascii_case("INSERT"))
}

#[derive(Clone)]
pub struct KalamQueryHandler {
    sql_executor: Arc<WireSqlExecutor>,
    query_parser: Arc<KalamQueryParser>,
}

impl KalamQueryHandler {
    pub fn new(sql_executor: Arc<WireSqlExecutor>) -> Self {
        let query_parser = Arc::new(KalamQueryParser::new(
            sql_executor.app_context(),
            sql_executor.core_sql_executor(),
        ));
        Self {
            sql_executor,
            query_parser,
        }
    }

    async fn execute_sql(
        &self,
        state: &WireConnectionState,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        // The per-statement cap is 1 MiB. A simple-query script is many
        // statements in one message, so the cap applies after the split.
        // PostgreSQL accepts the PGlite speed scripts (~2 MiB) this way.
        state.ensure_simple_query_message_bytes(sql).map_err(limit_error_to_pg)?;

        let statements = match kalamdb_sql::split_statements(sql) {
            Ok(statements) => statements,
            Err(_) => vec![sql.to_string()],
        };

        if statements.is_empty() {
            return Ok(vec![Response::EmptyQuery]);
        }

        for statement in &statements {
            state.ensure_statement_sql_bytes(statement).map_err(limit_error_to_pg)?;
        }

        if statements.len() == 1 {
            return self.execute_single_sql_statement(state, statements[0].as_str()).await;
        }

        let mut all_responses = Vec::with_capacity(statements.len());
        let mut implicit_tx_active = false;
        let was_in_explicit_block = matches!(
            self.sql_executor.session_manager().block_state(state.session_id()),
            Ok(BackendSessionState::InTransaction { .. }
                | BackendSessionState::InFailedTransaction)
        );
        let can_use_implicit_tx = !was_in_explicit_block
            && statements.iter().all(|stmt| {
                self.sql_executor.statement_supports_implicit_batch_transaction(stmt, state)
            });

        if can_use_implicit_tx
            && self
                .sql_executor
                .session_manager()
                .begin_block(state.session_id())
                .await
                .is_ok()
        {
            implicit_tx_active = true;
            state.session_config().begin();
        }

        let mut batch_failed = false;
        let mut position = 0;
        while position < statements.len() {
            if let Err(PgWireError::UserError(error)) = require_current_session(state) {
                all_responses.push(Response::Error(error));
                batch_failed = true;
                break;
            }
            // Use the same transaction batch INSERT path as HTTP, but only
            // inside a live transaction and for consecutive compatible INSERTs.
            // A bounded window avoids parsing a multi-megabyte script at once.
            if is_insert_batch_candidate(&statements[position]) {
                let mut end = position + 1;
                while end < statements.len()
                    && end - position < WIRE_INSERT_BATCH_MAX_STATEMENTS
                    && is_insert_batch_candidate(&statements[end])
                {
                    end += 1;
                }
                if end - position > 1 {
                    if let Some(responses) = self
                        .sql_executor
                        .try_execute_insert_batch(state, &statements[position..end])
                        .await?
                    {
                        let has_error = responses.iter().any(|r| matches!(r, Response::Error(_)));
                        all_responses.extend(responses);
                        if has_error {
                            batch_failed = true;
                            break;
                        }
                        position = end;
                        continue;
                    }
                }
            }

            let responses =
                self.execute_single_sql_statement(state, statements[position].as_str()).await?;
            let has_error = responses.iter().any(|r| matches!(r, Response::Error(_)));
            all_responses.extend(responses);
            if has_error {
                batch_failed = true;
                break;
            }
            position += 1;
        }

        if implicit_tx_active {
            if batch_failed {
                let _ =
                    self.sql_executor.session_manager().rollback_block(state.session_id()).await;
            } else if let Err(error) =
                self.sql_executor.session_manager().commit_block(state.session_id()).await
            {
                let _ =
                    self.sql_executor.session_manager().rollback_block(state.session_id()).await;
                all_responses.push(backend_session_error_to_response(error));
            }
        }

        if implicit_tx_active {
            if batch_failed || all_responses.iter().any(|r| matches!(r, Response::Error(_))) {
                state.session_config().rollback();
            } else {
                state.session_config().commit();
            }
        }
        Ok(all_responses)
    }

    async fn execute_single_sql_statement(
        &self,
        state: &WireConnectionState,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        self.sql_executor.execute(state, sql).await
    }

    fn resolve_transaction_status<C>(&self, client: &C) -> TransactionStatus
    where
        C: ClientInfo,
    {
        if let Some(state) = client.session_extensions().get::<WireConnectionState>() {
            if let Ok(block_state) =
                self.sql_executor.session_manager().block_state(state.session_id())
            {
                return match block_state {
                    BackendSessionState::Idle => TransactionStatus::Idle,
                    BackendSessionState::InTransaction { .. } => TransactionStatus::Transaction,
                    BackendSessionState::InFailedTransaction => TransactionStatus::Error,
                };
            }
        }
        client.transaction_status()
    }

    async fn execute_cached_with_format(
        &self,
        state: &WireConnectionState,
        cached: &WireCachedStatement,
        params: Vec<kalamdb_core::sql::ScalarValue>,
        column_format: &pgwire::api::portal::Format,
    ) -> PgWireResult<Vec<Response>> {
        self.sql_executor
            .execute_metadata_with_layout(
                state,
                &cached.metadata,
                params,
                Some(column_format),
                cached.cached_result_layout.as_ref(),
                cached.delegated_user.as_ref(),
            )
            .await
    }
}

#[async_trait]
impl SimpleQueryHandler for KalamQueryHandler {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore,
    {
        client.set_cancel_on_disconnect(true);
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;
        require_current_session(&state)?;
        let result = self.execute_sql(&state, query).await;
        if kalamdb_observability::dml_stage::tracing_enabled() {
            kalamdb_observability::dml_stage::eprint_and_reset(&query_label(query));
        }
        result
    }
}

/// Statement describe adapter that treats an empty column list as NoData.
///
/// pgwire 0.44 reports NoData only when a statement has neither parameters nor
/// columns. PostgreSQL clients still expect ParameterDescription followed by
/// NoData when a statement returns no columns.
struct StatementDescribe {
    parameters: Vec<Type>,
    fields: Vec<FieldInfo>,
}

impl From<DescribeStatementResponse> for StatementDescribe {
    fn from(response: DescribeStatementResponse) -> Self {
        Self {
            parameters: response.parameters,
            fields: response.fields,
        }
    }
}

impl DescribeResponse for StatementDescribe {
    fn parameters(&self) -> Option<&[Type]> {
        Some(&self.parameters)
    }

    fn fields(&self) -> &[FieldInfo] {
        &self.fields
    }

    fn no_data() -> Self {
        Self {
            parameters: Vec::new(),
            fields: Vec::new(),
        }
    }

    fn is_no_data(&self) -> bool {
        self.fields.is_empty()
    }
}

fn query_label(sql: &str) -> String {
    let mut label = String::new();
    for ch in sql.chars() {
        if label.len() >= 72 {
            break;
        }
        if ch.is_whitespace() {
            if label.ends_with(' ') || label.is_empty() {
                continue;
            }
            label.push(' ');
        } else {
            label.push(ch);
        }
    }
    label
}

#[async_trait]
impl ExtendedQueryHandler for KalamQueryHandler {
    type Statement = WireCachedStatement;
    type QueryParser = KalamQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;
        require_current_session(&state)?;
        let statement_name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        state
            .ensure_statement_sql_bytes(message.query.as_str())
            .map_err(limit_error_to_pg)?;
        state
            .ensure_prepared_statement_capacity(statement_name)
            .map_err(limit_error_to_pg)?;

        let parser = self.query_parser();
        let parsed = StoredStatement::parse(client, &message, parser).await;
        if parsed.is_err() {
            self.sql_executor.mark_statement_failed_if_in_block(&state);
        }
        match parsed? {
            Some(stmt) => {
                state
                    .put_prepared_statement(WirePreparedStatement {
                        name: stmt.id.clone(),
                        sql: message.query,
                    })
                    .map_err(limit_error_to_pg)?;
                client.portal_store().put_statement(Arc::new(stmt));
            },
            None => client.portal_store().put_empty_statement(statement_name),
        }
        client.feed(PgWireBackendMessage::ParseComplete(ParseComplete::new())).await?;

        Ok(())
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;
        require_current_session(&state)?;
        let statement_name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        let portal_name = message.portal_name.as_deref().unwrap_or(DEFAULT_NAME);
        state.ensure_portal_capacity(portal_name).map_err(limit_error_to_pg)?;

        match client.portal_store().get_statement(statement_name) {
            Some(Entry::Value(statement)) => {
                let portal = Portal::try_new(&message, statement)?;
                if portal.name.is_empty() {
                    state.put_unnamed_portal().map_err(limit_error_to_pg)?;
                } else {
                    state
                        .put_portal(WirePortal {
                            name: portal.name.clone(),
                            statement_name: statement_name.to_string(),
                        })
                        .map_err(limit_error_to_pg)?;
                }
                client.portal_store().put_portal(Arc::new(portal));
            },
            Some(Entry::Empty) => {
                if !message.parameters.is_empty() {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        "ERROR".to_owned(),
                        "08P01".to_owned(),
                        format!(
                            "bind message supplies {} parameters, but prepared statement {:?} \
                             requires 0",
                            message.parameters.len(),
                            statement_name
                        ),
                    ))));
                }
                client.portal_store().put_empty_portal(portal_name);
            },
            None => {
                return Err(PgWireError::StatementNotFound(statement_name.to_string()));
            },
        }
        client.feed(PgWireBackendMessage::BindComplete(BindComplete::new())).await?;

        Ok(())
    }

    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;
        require_current_session(&state)?;
        if message.target_type == TARGET_TYPE_BYTE_STATEMENT {
            let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
            if let Some(Entry::Value(statement)) = client.portal_store().get_statement(name) {
                let response =
                    StatementDescribe::from(self.do_describe_statement(client, &statement).await?);
                return send_describe_response(client, &response).await;
            }
        }
        self._on_describe(client, message).await
    }

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME).to_owned();
        let Some(Entry::Value(portal)) = client.portal_store().get_portal(&name) else {
            return self._on_execute(client, message).await;
        };
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;
        require_current_session(&state)?;
        let suspended = matches!(*portal.state().lock().await, PortalExecutionState::Suspended(_));
        if suspended {
            self.sql_executor.check_suspended_scope(&state, &name).await?;
        }

        self._on_execute(client, message).await?;
        if matches!(*portal.state().lock().await, PortalExecutionState::Suspended(_)) {
            state.set_suspended_scope(&name, self.sql_executor.current_local_scope(&state));
        } else {
            state.set_suspended_scope(&name, None);
        }
        Ok(())
    }

    async fn on_sync<C>(&self, client: &mut C, _message: PgSync) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let Some(state) = client.session_extensions().get::<WireConnectionState>() {
            state.clear_unnamed_portal();
        }
        client.portal_store().rm_portal(DEFAULT_NAME);
        let status = self.resolve_transaction_status(client);
        client.set_transaction_status(status);
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(status)))
            .await?;
        client.flush().await?;

        Ok(())
    }

    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        if let Some(state) = client.session_extensions().get::<WireConnectionState>() {
            match message.target_type {
                TARGET_TYPE_BYTE_STATEMENT => {
                    state.remove_prepared_statement(name);
                    client.portal_store().rm_statement(name);
                },
                TARGET_TYPE_BYTE_PORTAL => {
                    state.remove_portal(name);
                    client.portal_store().rm_portal(name);
                },
                _ => {},
            }
        }
        client.feed(PgWireBackendMessage::CloseComplete(CloseComplete::new())).await?;

        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
    {
        client.set_cancel_on_disconnect(true);
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;
        let params = {
            let _span = kalamdb_observability::kdb_info_span_entered!("wire.bind");
            portal_parameters_to_scalar_values(portal, &portal.statement.statement.parameter_types)?
        };
        let mut responses = self
            .execute_cached_with_format(
                &state,
                &portal.statement.statement,
                params,
                &portal.result_column_format,
            )
            .await?;
        Ok(responses.remove(0))
    }
}

fn limit_error_to_pg(error: crate::connection::WireConnectionStateError) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "54000".to_string(),
        error.to_string(),
    )))
}

impl Debug for KalamQueryHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KalamQueryHandler").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod insert_batch_candidate_tests {
    use super::is_insert_batch_candidate;

    #[test]
    fn recognizes_only_simple_insert_prefixes() {
        assert!(is_insert_batch_candidate("INSERT INTO items VALUES (1)"));
        assert!(is_insert_batch_candidate("  insert INTO items VALUES (2)"));
        assert!(!is_insert_batch_candidate("DELETE FROM items"));
        assert!(!is_insert_batch_candidate("INSERTED INTO items"));
    }
}
