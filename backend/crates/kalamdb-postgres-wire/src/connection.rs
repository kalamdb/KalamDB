use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};

use kalamdb_auth::services::unified::session_epoch;
use kalamdb_backend::session::BackendAuth;
use kalamdb_commons::models::{SchemaId, TransactionId, UserId};
use kalamdb_core::sql::SessionConfigValues;
use kalamdb_session::{session_settings::PreparedStatementSource, SessionSettings};
use parking_lot::Mutex;
use pgwire::api::DEFAULT_NAME;

#[derive(Default)]
struct PreparedStatements(Mutex<HashMap<String, WirePreparedStatement>>);

impl std::fmt::Debug for PreparedStatements {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedStatements")
            .field("count", &self.0.lock().len())
            .finish()
    }
}

impl PreparedStatementSource for PreparedStatements {
    fn visit_named(&self, visit: &mut dyn FnMut(&str, &str)) {
        for stmt in self.0.lock().values() {
            if stmt.name != DEFAULT_NAME && !stmt.name.is_empty() {
                visit(&stmt.name, &stmt.sql);
            }
        }
    }
}

pub const DEFAULT_PREPARED_STATEMENT_LIMIT: usize = 1_024;
pub const DEFAULT_PORTAL_LIMIT: usize = 1_024;
pub const DEFAULT_STATEMENT_SQL_BYTES_LIMIT: usize = 1_048_576; // 1 MiB per statement
pub const DEFAULT_PREPARED_STATEMENT_TOTAL_BYTES_LIMIT: usize = 8 * 1_048_576; // 8 MiB per session
/// A simple-query message may carry many statements. The message cap is this
/// multiple of the per-statement cap: large enough for a multi-megabyte script
/// of small statements, still bounded.
pub const SIMPLE_QUERY_MESSAGE_LIMIT_FACTOR: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WirePreparedStatement {
    pub name: String,
    pub sql: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WirePortal {
    pub name: String,
    pub statement_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireConnectionStateError {
    PreparedStatementLimitExceeded { limit: usize },
    PreparedStatementBytesExceeded { limit: usize, requested: usize },
    StatementSqlBytesExceeded { limit: usize, actual: usize },
    SimpleQueryMessageBytesExceeded { limit: usize, actual: usize },
    PortalLimitExceeded { limit: usize },
}

impl std::fmt::Display for WireConnectionStateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PreparedStatementLimitExceeded { limit } => {
                write!(f, "prepared statement limit exceeded ({limit})")
            },
            Self::PreparedStatementBytesExceeded { limit, requested } => {
                write!(
                    f,
                    "prepared statement byte budget exceeded (requested {requested} bytes, limit \
                     {limit} bytes)"
                )
            },
            Self::StatementSqlBytesExceeded { limit, actual } => {
                write!(
                    f,
                    "statement SQL length ({actual} bytes) exceeds maximum allowed ({limit} bytes)"
                )
            },
            Self::SimpleQueryMessageBytesExceeded { limit, actual } => {
                write!(
                    f,
                    "simple query message ({actual} bytes) exceeds maximum allowed ({limit} bytes)"
                )
            },
            Self::PortalLimitExceeded { limit } => write!(f, "portal limit exceeded ({limit})"),
        }
    }
}

impl std::error::Error for WireConnectionStateError {}

#[derive(Debug)]
pub struct WireConnectionState {
    session_id: String,
    wire_request_id: String,
    auth: BackendAuth,
    epoch: (Arc<AtomicU64>, u64),
    current_schema: Mutex<SchemaId>,
    config_values: SessionConfigValues,
    prepared_statement_limit: usize,
    portal_limit: usize,
    statement_sql_bytes_limit: usize,
    prepared_statement_total_bytes_limit: usize,
    prepared_statements: Arc<PreparedStatements>,
    portals: Mutex<HashMap<String, WirePortal>>,
    suspended_scopes: Mutex<HashMap<String, (TransactionId, UserId)>>,
    named_portal_count: AtomicUsize,
    unnamed_portal_active: AtomicBool,
}

impl WireConnectionState {
    pub fn new(session_id: impl Into<String>, auth: BackendAuth, current_schema: SchemaId) -> Self {
        Self::with_limits(
            session_id,
            auth,
            current_schema,
            DEFAULT_PREPARED_STATEMENT_LIMIT,
            DEFAULT_PORTAL_LIMIT,
        )
    }

    pub fn with_limits(
        session_id: impl Into<String>,
        auth: BackendAuth,
        current_schema: SchemaId,
        prepared_statement_limit: usize,
        portal_limit: usize,
    ) -> Self {
        Self::with_resource_limits(
            session_id,
            auth,
            current_schema,
            prepared_statement_limit,
            portal_limit,
            DEFAULT_STATEMENT_SQL_BYTES_LIMIT,
            DEFAULT_PREPARED_STATEMENT_TOTAL_BYTES_LIMIT,
        )
    }

    pub fn with_resource_limits(
        session_id: impl Into<String>,
        auth: BackendAuth,
        current_schema: SchemaId,
        prepared_statement_limit: usize,
        portal_limit: usize,
        statement_sql_bytes_limit: usize,
        prepared_statement_total_bytes_limit: usize,
    ) -> Self {
        let session_id = session_id.into();
        let wire_request_id = format!("wire:{session_id}");
        let prepared_statements = Arc::new(PreparedStatements::default());
        let config =
            SessionSettings::default().with_prepared_statements(prepared_statements.clone());
        Self {
            session_id,
            wire_request_id,
            epoch: session_epoch(&auth.user_id),
            auth,
            current_schema: Mutex::new(current_schema),
            config_values: SessionConfigValues(config),
            prepared_statement_limit,
            portal_limit,
            statement_sql_bytes_limit,
            prepared_statement_total_bytes_limit,
            prepared_statements,
            portals: Mutex::new(HashMap::new()),
            suspended_scopes: Mutex::new(HashMap::new()),
            named_portal_count: AtomicUsize::new(0),
            unnamed_portal_active: AtomicBool::new(false),
        }
    }

    pub(crate) fn authorization_current(&self) -> bool {
        self.epoch.0.load(Ordering::Acquire) == self.epoch.1
    }

    pub fn session_id(&self) -> &str {
        self.session_id.as_str()
    }

    pub fn wire_request_id(&self) -> &str {
        self.wire_request_id.as_str()
    }

    pub fn auth(&self) -> &BackendAuth {
        &self.auth
    }

    pub fn current_schema(&self) -> SchemaId {
        self.current_schema.lock().clone()
    }

    pub fn set_current_schema(&self, current_schema: SchemaId) {
        *self.current_schema.lock() = current_schema;
    }

    pub fn session_config(&self) -> SessionConfigValues {
        self.config_values.clone()
    }

    pub fn prepared_statement_limit(&self) -> usize {
        self.prepared_statement_limit
    }

    pub fn portal_limit(&self) -> usize {
        self.portal_limit
    }

    pub fn statement_sql_bytes_limit(&self) -> usize {
        self.statement_sql_bytes_limit
    }

    pub fn prepared_statement_total_bytes_limit(&self) -> usize {
        self.prepared_statement_total_bytes_limit
    }

    pub fn prepared_statement_count(&self) -> usize {
        self.prepared_statements.0.lock().len()
    }

    pub fn prepared_statement_bytes(&self) -> usize {
        self.prepared_statements
            .0
            .lock()
            .values()
            .map(|stmt| stmt.name.len().saturating_add(stmt.sql.len()))
            .sum()
    }

    pub fn portal_count(&self) -> usize {
        self.named_portal_count.load(Ordering::Relaxed)
            + usize::from(self.unnamed_portal_active.load(Ordering::Relaxed))
    }

    pub fn ensure_statement_sql_bytes(&self, sql: &str) -> Result<(), WireConnectionStateError> {
        if sql.len() > self.statement_sql_bytes_limit {
            return Err(WireConnectionStateError::StatementSqlBytesExceeded {
                limit: self.statement_sql_bytes_limit,
                actual: sql.len(),
            });
        }
        Ok(())
    }

    /// Bound a whole simple-query message. Callers still apply
    /// [`Self::ensure_statement_sql_bytes`] to each statement after splitting.
    pub fn ensure_simple_query_message_bytes(
        &self,
        sql: &str,
    ) -> Result<(), WireConnectionStateError> {
        let limit =
            self.statement_sql_bytes_limit.saturating_mul(SIMPLE_QUERY_MESSAGE_LIMIT_FACTOR);
        if sql.len() > limit {
            return Err(WireConnectionStateError::SimpleQueryMessageBytesExceeded {
                limit,
                actual: sql.len(),
            });
        }
        Ok(())
    }

    pub fn ensure_prepared_statement_capacity(
        &self,
        name: &str,
    ) -> Result<(), WireConnectionStateError> {
        let prepared_statements = self.prepared_statements.0.lock();
        if !prepared_statements.contains_key(name)
            && prepared_statements.len() >= self.prepared_statement_limit
        {
            return Err(WireConnectionStateError::PreparedStatementLimitExceeded {
                limit: self.prepared_statement_limit,
            });
        }

        Ok(())
    }

    pub fn ensure_portal_capacity(&self, name: &str) -> Result<(), WireConnectionStateError> {
        if name.is_empty() {
            if self.unnamed_portal_active.load(Ordering::Relaxed)
                || self.named_portal_count.load(Ordering::Relaxed) < self.portal_limit
            {
                return Ok(());
            }
            return Err(WireConnectionStateError::PortalLimitExceeded {
                limit: self.portal_limit,
            });
        }

        let portals = self.portals.lock();
        let total = portals.len() + usize::from(self.unnamed_portal_active.load(Ordering::Relaxed));
        if !portals.contains_key(name) && total >= self.portal_limit {
            return Err(WireConnectionStateError::PortalLimitExceeded {
                limit: self.portal_limit,
            });
        }

        Ok(())
    }

    pub fn put_prepared_statement(
        &self,
        statement: WirePreparedStatement,
    ) -> Result<(), WireConnectionStateError> {
        self.ensure_statement_sql_bytes(statement.sql.as_str())?;
        let mut prepared_statements = self.prepared_statements.0.lock();
        if !prepared_statements.contains_key(statement.name.as_str())
            && prepared_statements.len() >= self.prepared_statement_limit
        {
            return Err(WireConnectionStateError::PreparedStatementLimitExceeded {
                limit: self.prepared_statement_limit,
            });
        }

        let current_bytes: usize = prepared_statements
            .iter()
            .filter(|(key, _)| key.as_str() != statement.name.as_str())
            .map(|(_, stmt)| stmt.name.len().saturating_add(stmt.sql.len()))
            .sum();
        let new_entry_bytes = statement.name.len().saturating_add(statement.sql.len());
        let requested_total = current_bytes.saturating_add(new_entry_bytes);
        if requested_total > self.prepared_statement_total_bytes_limit {
            return Err(WireConnectionStateError::PreparedStatementBytesExceeded {
                limit: self.prepared_statement_total_bytes_limit,
                requested: requested_total,
            });
        }

        prepared_statements.insert(statement.name.clone(), statement);
        Ok(())
    }

    pub fn put_unnamed_portal(&self) -> Result<(), WireConnectionStateError> {
        if !self.unnamed_portal_active.load(Ordering::Relaxed)
            && self.named_portal_count.load(Ordering::Relaxed) >= self.portal_limit
        {
            return Err(WireConnectionStateError::PortalLimitExceeded {
                limit: self.portal_limit,
            });
        }
        self.set_suspended_scope("", None);
        self.unnamed_portal_active.store(true, Ordering::Relaxed);
        Ok(())
    }

    pub fn clear_unnamed_portal(&self) {
        self.set_suspended_scope("", None);
        self.unnamed_portal_active.store(false, Ordering::Relaxed);
    }

    pub fn put_portal(&self, portal: WirePortal) -> Result<(), WireConnectionStateError> {
        if portal.name.is_empty() {
            return self.put_unnamed_portal();
        }
        let mut portals = self.portals.lock();
        let total = portals.len() + usize::from(self.unnamed_portal_active.load(Ordering::Relaxed));
        if !portals.contains_key(portal.name.as_str()) && total >= self.portal_limit {
            return Err(WireConnectionStateError::PortalLimitExceeded {
                limit: self.portal_limit,
            });
        }

        self.set_suspended_scope(&portal.name, None);
        portals.insert(portal.name.clone(), portal);
        self.named_portal_count.store(portals.len(), Ordering::Relaxed);
        Ok(())
    }

    pub(crate) fn suspended_scope(&self, portal: &str) -> Option<(TransactionId, UserId)> {
        self.suspended_scopes.lock().get(portal).cloned()
    }

    pub(crate) fn set_suspended_scope(&self, portal: &str, scope: Option<(TransactionId, UserId)>) {
        let mut scopes = self.suspended_scopes.lock();
        if let Some(scope) = scope {
            scopes.insert(portal.to_owned(), scope);
        } else {
            scopes.remove(portal);
        }
    }

    pub fn remove_prepared_statement(&self, name: &str) -> Option<WirePreparedStatement> {
        self.prepared_statements.0.lock().remove(name)
    }

    pub fn remove_portal(&self, name: &str) -> Option<WirePortal> {
        if name.is_empty() {
            self.clear_unnamed_portal();
            return None;
        }
        let mut portals = self.portals.lock();
        let removed = portals.remove(name);
        self.set_suspended_scope(name, None);
        self.named_portal_count.store(portals.len(), Ordering::Relaxed);
        removed
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_auth::invalidate_bearer_sessions;
    use kalamdb_commons::models::{Role, UserId};

    use super::*;

    fn auth() -> BackendAuth {
        BackendAuth::new(UserId::new("wire_user"), Role::User, "password", i64::MAX)
    }

    #[test]
    fn revocation_retires_old_wire_sessions_only() {
        let state = WireConnectionState::new("s1", auth(), SchemaId::default());
        assert!(state.authorization_current());
        invalidate_bearer_sessions(&state.auth().user_id);
        assert!(!state.authorization_current());
        assert!(WireConnectionState::new("s2", auth(), SchemaId::default()).authorization_current());
    }

    #[test]
    fn caps_prepared_statement_map() {
        let state = WireConnectionState::with_limits("session", auth(), SchemaId::default(), 1, 1);
        state
            .put_prepared_statement(WirePreparedStatement {
                name: "one".to_string(),
                sql: "SELECT 1".to_string(),
            })
            .expect("first statement fits");

        let error = state
            .put_prepared_statement(WirePreparedStatement {
                name: "two".to_string(),
                sql: "SELECT 2".to_string(),
            })
            .expect_err("second statement exceeds cap");

        assert_eq!(error, WireConnectionStateError::PreparedStatementLimitExceeded { limit: 1 });
    }

    #[test]
    fn simple_query_message_allows_many_small_statements() {
        let state = WireConnectionState::with_resource_limits(
            "session",
            auth(),
            SchemaId::default(),
            4,
            4,
            10,
            40,
        );
        let statement = "0123456789";
        state
            .ensure_simple_query_message_bytes(&statement.repeat(8))
            .expect("eight statement-sized chunks fit in one message");
        let error = state
            .ensure_simple_query_message_bytes(&statement.repeat(9))
            .expect_err("the ninth chunk exceeds the message cap");
        assert_eq!(
            error,
            WireConnectionStateError::SimpleQueryMessageBytesExceeded {
                limit: 80,
                actual: 90
            }
        );
        assert!(state.ensure_statement_sql_bytes(statement).is_ok());
        assert!(state.ensure_statement_sql_bytes(&statement.repeat(2)).is_err());
    }

    #[test]
    fn caps_portal_map() {
        let state = WireConnectionState::with_limits("session", auth(), SchemaId::default(), 1, 1);
        state
            .put_portal(WirePortal {
                name: "portal_one".to_string(),
                statement_name: "stmt".to_string(),
            })
            .expect("first portal fits");

        let error = state
            .put_portal(WirePortal {
                name: "portal_two".to_string(),
                statement_name: "stmt".to_string(),
            })
            .expect_err("second portal exceeds cap");

        assert_eq!(error, WireConnectionStateError::PortalLimitExceeded { limit: 1 });
    }
}
