use std::{
    collections::HashMap,
    future::Future,
    io::Cursor,
    sync::{Arc, Mutex},
    time::Duration,
};

use arrow::record_batch::RecordBatch;
use arrow_ipc::reader::StreamReader;
use kalam_pg_api::{MutationResponse, ScanResponse};
use kalam_pg_common::{KalamPgError, RemoteAuthMode, RemoteServerConfig};
use kalamdb_pg::{
    BeginTransactionRequest, CloseSessionRequest, CommitTransactionRequest, DeleteRpcRequest,
    DeleteRpcResponse, ExecuteQueryRpcRequest, ExecuteSqlRpcRequest, InsertRpcRequest,
    InsertRpcResponse, OpenSessionRequest, PgServiceClient, PingRequest,
    RollbackTransactionRequest, ScanFilterExpression, ScanRpcRequest, ScanRpcResponse,
    UpdateRpcRequest, UpdateRpcResponse,
};
#[cfg(feature = "tls")]
use tonic::transport::{Certificate, ClientTlsConfig, Identity};
use tonic::{
    transport::{Channel, Endpoint},
    Request, Response, Status,
};

/// Load PEM material from either an inline PEM string or a file path.
fn load_pem(value: &str) -> Result<Vec<u8>, String> {
    if value.contains("-----BEGIN") {
        Ok(value.as_bytes().to_vec())
    } else {
        std::fs::read(value).map_err(|e| format!("Failed reading PEM file '{}': {}", value, e))
    }
}

/// Build a `Basic base64(user:pass)` authorization metadata value.
fn build_basic_auth_metadata(
    user: &str,
    password: &str,
) -> Result<tonic::metadata::MetadataValue<tonic::metadata::Ascii>, KalamPgError> {
    use base64::Engine;
    let encoded =
        base64::engine::general_purpose::STANDARD.encode(format!("{}:{}", user, password));
    format!("Basic {}", encoded)
        .parse::<tonic::metadata::MetadataValue<_>>()
        .map_err(|error| {
            KalamPgError::Validation(format!("failed to build Basic auth metadata: {}", error))
        })
}

/// Auth metadata to send on `open_session` only.
#[derive(Debug, Clone)]
enum OpenSessionAuth {
    /// No auth metadata.
    None,
    /// Pre-shared static header value (e.g. `Bearer <shared-secret>`).
    StaticHeader(tonic::metadata::MetadataValue<tonic::metadata::Ascii>),
    /// Basic auth with username/password, sent as `Basic base64(user:pass)`.
    BasicCredentials(tonic::metadata::MetadataValue<tonic::metadata::Ascii>),
}

impl OpenSessionAuth {
    fn from_config(config: &RemoteServerConfig) -> Result<Self, KalamPgError> {
        match config.effective_auth_mode() {
            RemoteAuthMode::None => Ok(Self::None),
            RemoteAuthMode::StaticHeader => {
                let value = config
                    .auth_header
                    .as_deref()
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| {
                        KalamPgError::Validation(
                            "auth_mode 'static_header' requires a non-empty auth_header"
                                .to_string(),
                        )
                    })?
                    .parse::<tonic::metadata::MetadataValue<_>>()
                    .map_err(|error| {
                        KalamPgError::Validation(format!(
                            "invalid auth_header metadata value: {}",
                            error
                        ))
                    })?;
                Ok(Self::StaticHeader(value))
            },
            RemoteAuthMode::AccountLogin => {
                let login_user = config
                    .login_user
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        KalamPgError::Validation(
                            "auth_mode 'account_login' requires server option 'login_user'"
                                .to_string(),
                        )
                    })?;
                let login_password = config
                    .login_password
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .ok_or_else(|| {
                        KalamPgError::Validation(
                            "auth_mode 'account_login' requires server option 'login_password'"
                                .to_string(),
                        )
                    })?;
                let metadata = build_basic_auth_metadata(login_user, login_password)?;
                Ok(Self::BasicCredentials(metadata))
            },
        }
    }

    fn authorization_metadata(
        &self,
    ) -> Option<tonic::metadata::MetadataValue<tonic::metadata::Ascii>> {
        match self {
            Self::None => None,
            Self::StaticHeader(value) => Some(value.clone()),
            Self::BasicCredentials(value) => Some(value.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteSessionHandle {
    pub session_id: String,
    pub current_schema: Option<String>,
    /// Lease expiry (epoch ms). Client should re-authenticate before this time.
    pub lease_expires_at_ms: i64,
    /// Capability returned by an authenticated bridge. Empty when the server
    /// is running in the explicit insecure test mode.
    pub session_token: String,
}

#[derive(Debug, Clone)]
/// Arguments for [`RemoteKalamClient::scan`].
pub struct ScanParams<'a> {
    pub namespace: &'a str,
    pub table_name: &'a str,
    pub table_type: &'a str,
    pub session_id: &'a str,
    pub user_id: Option<&'a str>,
    pub columns: Vec<String>,
    pub limit: Option<u64>,
    pub filters: Vec<(String, String)>,
}

#[derive(Clone)]
pub struct RemoteKalamClient {
    channel: Channel,
    config: RemoteServerConfig,
    /// "host:port" used in error messages.
    server_addr: String,
    /// Auth metadata to send on `open_session` and `ping`.
    open_session_auth: OpenSessionAuth,
    /// Session capabilities issued by authenticated bridges, shared across reconnects.
    session_tokens: Arc<Mutex<HashMap<String, String>>>,
}

impl RemoteKalamClient {
    pub async fn connect(config: RemoteServerConfig) -> Result<Self, KalamPgError> {
        config.validate()?;

        let server_addr = format!("{}:{}", config.host, config.port);
        let mut endpoint = Endpoint::from_shared(config.endpoint_uri())
            .map_err(|error| KalamPgError::Execution(error.to_string()))?;

        if config.timeout_ms > 0 {
            let timeout = Duration::from_millis(config.timeout_ms);
            endpoint = endpoint.connect_timeout(timeout).timeout(timeout);
        }

        if config.tls_enabled() {
            #[cfg(feature = "tls")]
            {
                let tls = Self::build_tls_config(&config)?;
                endpoint = endpoint
                    .tls_config(tls)
                    .map_err(|error| KalamPgError::Execution(error.to_string()))?;
            }
            #[cfg(not(feature = "tls"))]
            {
                return Err(KalamPgError::Execution(
                    "TLS requested but kalam-pg-client was compiled without the 'tls' feature"
                        .to_string(),
                ));
            }
        }

        let channel = endpoint
            .connect()
            .await
            .map_err(|error| Self::connect_err(&error, &server_addr))?;
        let open_session_auth = OpenSessionAuth::from_config(&config)?;

        Ok(Self {
            channel,
            config,
            server_addr,
            open_session_auth,
            session_tokens: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn remember_session_token(&self, session_id: &str, token: &str) {
        if token.is_empty() {
            return;
        }
        let mut tokens =
            self.session_tokens.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        tokens.insert(session_id.to_string(), token.to_string());
    }

    fn session_request<T>(&self, payload: T, session_id: &str) -> Request<T> {
        let mut request = Request::new(payload);
        let token = self
            .session_tokens
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(session_id)
            .cloned();
        if let Some(token) = token {
            if let Ok(value) = token.parse() {
                request.metadata_mut().insert("x-kalam-session-token", value);
            }
        }
        request
    }

    fn should_retry_cleanup_status(status: &tonic::Status) -> bool {
        use tonic::Code;

        matches!(
            status.code(),
            Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled | Code::Unknown
        )
    }

    async fn reconnect(&self) -> Result<Self, KalamPgError> {
        let mut client = Self::connect(self.config.clone()).await?;
        client.session_tokens = Arc::clone(&self.session_tokens);
        Ok(client)
    }

    /// Convert a transport-level connection error into a user-readable message.
    fn connect_err(error: &tonic::transport::Error, server_addr: &str) -> KalamPgError {
        let detail = error.to_string();
        // Detect OS-level connection failures (refused, timed out, unreachable)
        if detail.contains("connection refused")
            || detail.contains("Connection refused")
            || detail.contains("os error 111")
            || detail.contains("os error 61")
        {
            KalamPgError::ServerUnreachable(server_addr.to_string())
        } else if detail.contains("timed out") || detail.contains("deadline") {
            KalamPgError::Execution(format!(
                "connection to KalamDB server at {server_addr} timed out – check the server is \
                 running and the port is correct"
            ))
        } else if detail.contains("certificate") || detail.contains("tls") || detail.contains("TLS")
        {
            KalamPgError::Execution(format!(
                "TLS handshake with KalamDB server at {server_addr} failed: {detail}"
            ))
        } else {
            KalamPgError::Execution(format!(
                "could not connect to KalamDB server at {server_addr}: {detail}"
            ))
        }
    }

    /// Convert a gRPC status error into a user-readable KalamPgError.
    fn grpc_err(status: tonic::Status, server_addr: &str) -> KalamPgError {
        use tonic::Code;
        match status.code() {
            Code::Unavailable => {
                let msg = status.message();
                if msg.contains("connection refused")
                    || msg.contains("Connection refused")
                    || msg.is_empty()
                    || msg.contains("transport error")
                {
                    KalamPgError::ServerUnreachable(server_addr.to_string())
                } else {
                    KalamPgError::Execution(format!(
                        "KalamDB server at {server_addr} is unavailable: {msg}"
                    ))
                }
            },
            Code::NotFound => {
                let msg = status.message();
                KalamPgError::Execution(format!("not found: {msg}"))
            },
            Code::Unauthenticated => KalamPgError::Execution(
                "authentication failed – check auth_mode, auth_header, or account_login \
                 credentials in CREATE SERVER OPTIONS"
                    .to_string(),
            ),
            Code::PermissionDenied => {
                KalamPgError::Execution(format!("permission denied: {}", status.message()))
            },
            Code::DeadlineExceeded => KalamPgError::Execution(format!(
                "request to KalamDB server at {server_addr} timed out"
            )),
            Code::AlreadyExists => {
                KalamPgError::Execution(format!("already exists: {}", status.message()))
            },
            Code::InvalidArgument => {
                KalamPgError::Execution(format!("invalid argument: {}", status.message()))
            },
            Code::Unimplemented => KalamPgError::Execution(format!(
                "operation not supported by KalamDB server at {server_addr}: {}",
                status.message()
            )),
            Code::Internal => {
                KalamPgError::Execution(format!("internal KalamDB error: {}", status.message()))
            },
            _ => KalamPgError::Execution(format!(
                "KalamDB error ({}): {}",
                status.code(),
                status.message()
            )),
        }
    }

    fn leader_redirect_hint(status: &tonic::Status) -> Option<&str> {
        if !matches!(status.code(), tonic::Code::Internal | tonic::Code::FailedPrecondition) {
            return None;
        }

        let marker = "Leader: ";
        let message = status.message();
        let index = message.find(marker)?;
        let leader = message[index + marker.len()..].trim();

        if leader.is_empty() || leader.eq_ignore_ascii_case("unknown") {
            None
        } else {
            Some(leader)
        }
    }

    fn parse_leader_authority(leader_hint: &str) -> Option<(String, Option<u16>)> {
        let mut leader_hint = leader_hint.trim();

        while let Some(stripped) =
            leader_hint.strip_prefix("Some(").and_then(|value| value.strip_suffix(')'))
        {
            leader_hint = stripped.trim();
        }

        leader_hint = leader_hint.trim_matches(|ch| ch == '"' || ch == '\'');

        let authority = leader_hint
            .split_once("://")
            .map(|(_, value)| value)
            .unwrap_or(leader_hint)
            .split('/')
            .next()
            .unwrap_or(leader_hint)
            .rsplit('@')
            .next()
            .unwrap_or(leader_hint)
            .trim_matches(|ch| ch == '"' || ch == '\'')
            .trim();

        if authority.is_empty() {
            return None;
        }

        if let Some(rest) = authority.strip_prefix('[') {
            let end = rest.find(']')?;
            let host = rest[..end].trim();
            if host.is_empty() {
                return None;
            }
            let port = rest[end + 1..]
                .strip_prefix(':')
                .map(|value| value.trim_matches(|ch| ch == '"' || ch == '\''))
                .and_then(|value| value.parse::<u16>().ok());
            return Some((host.to_string(), port));
        }

        if let Some((host, port)) = authority.rsplit_once(':') {
            if !host.contains(':') {
                return Some((
                    host.trim().to_string(),
                    port.trim_matches(|ch| ch == '"' || ch == '\'').parse::<u16>().ok(),
                ));
            }
        }

        Some((authority.to_string(), None))
    }

    fn leader_rpc_candidate_ports(leader_api_port: Option<u16>, current_rpc_port: u16) -> Vec<u16> {
        let mut ports = Vec::with_capacity(2);

        if let Some(api_port) = leader_api_port {
            let mapped_port = match api_port {
                2900 => Some(2910),
                _ => api_port.checked_add(1000),
            };

            if let Some(port) = mapped_port {
                ports.push(port);
            }
        }

        if !ports.contains(&current_rpc_port) {
            ports.push(current_rpc_port);
        }

        ports
    }

    async fn reconnect_to_leader(&self, status: &tonic::Status, session_id: &str) -> Option<Self> {
        let leader_hint = Self::leader_redirect_hint(status)?;
        let (host, leader_api_port) = Self::parse_leader_authority(leader_hint)?;

        for port in Self::leader_rpc_candidate_ports(leader_api_port, self.config.port) {
            if host == self.config.host && port == self.config.port {
                continue;
            }

            let mut config = self.config.clone();
            config.host = host.clone();
            config.port = port;

            let client = match Self::connect(config).await {
                Ok(client) => client,
                Err(_) => continue,
            };

            if client.open_session(Some(session_id), None).await.is_ok() {
                return Some(client);
            }
        }

        None
    }

    /// Build a TLS configuration from the remote server config.
    /// Supports both inline PEM strings and file paths.
    #[cfg(feature = "tls")]
    fn build_tls_config(config: &RemoteServerConfig) -> Result<ClientTlsConfig, KalamPgError> {
        let ca_pem = config
            .ca_cert
            .as_deref()
            .ok_or_else(|| KalamPgError::Execution("ca_cert is required for TLS".to_string()))?;
        let ca_bytes =
            load_pem(ca_pem).map_err(|e| KalamPgError::Execution(format!("ca_cert: {e}")))?;
        let mut tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca_bytes));

        if let (Some(cert_str), Some(key_str)) =
            (config.client_cert.as_deref(), config.client_key.as_deref())
        {
            let cert_bytes = load_pem(cert_str)
                .map_err(|e| KalamPgError::Execution(format!("client_cert: {e}")))?;
            let key_bytes = load_pem(key_str)
                .map_err(|e| KalamPgError::Execution(format!("client_key: {e}")))?;
            tls = tls.identity(Identity::from_pem(cert_bytes, key_bytes));
        }

        Ok(tls)
    }

    /// Create a gRPC request with auth metadata for `open_session`.
    fn authenticated_request<T>(&self, payload: T) -> Request<T> {
        let mut req = Request::new(payload);
        if let Some(val) = self.open_session_auth.authorization_metadata() {
            req.metadata_mut().insert("authorization", val);
        }
        req
    }

    fn grpc_client(&self) -> PgServiceClient<Channel> {
        PgServiceClient::new(self.channel.clone())
    }

    async fn call_with_request<T, R, F, Fut>(
        &self,
        request: Request<T>,
        call: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(PgServiceClient<Channel>, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        let client = self.grpc_client();
        let response = call(client, request).await?;
        Ok(response.into_inner())
    }

    async fn call_plain_status<T, R, F, Fut>(
        &self,
        session_id: &str,
        payload: T,
        call: F,
    ) -> Result<R, Status>
    where
        F: FnOnce(PgServiceClient<Channel>, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        self.call_with_request(self.session_request(payload, session_id), call).await
    }

    async fn call_authenticated<T, R, F, Fut>(&self, payload: T, call: F) -> Result<R, KalamPgError>
    where
        F: FnOnce(PgServiceClient<Channel>, Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    {
        self.call_with_request(self.authenticated_request(payload), call)
            .await
            .map_err(|status| Self::grpc_err(status, &self.server_addr))
    }

    pub async fn ping(&self) -> Result<(), KalamPgError> {
        self.call_authenticated(PingRequest {}, |mut client, request| async move {
            client.ping(request).await
        })
        .await?;
        Ok(())
    }

    /// Open an authenticated session. Auth metadata is sent only on this call.
    /// Returns the server-accepted session handle.
    pub async fn open_session(
        &self,
        session_id: Option<&str>,
        current_schema: Option<&str>,
    ) -> Result<RemoteSessionHandle, KalamPgError> {
        let response = self
            .call_authenticated(
                OpenSessionRequest {
                    session_id: session_id
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .unwrap_or("")
                        .to_string(),
                    current_schema: current_schema
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                        .map(ToOwned::to_owned),
                },
                |mut client, request| async move { client.open_session(request).await },
            )
            .await?;

        self.remember_session_token(&response.session_id, &response.session_token);
        Ok(RemoteSessionHandle {
            session_id: response.session_id,
            current_schema: response.current_schema,
            lease_expires_at_ms: response.lease_expires_at_ms,
            session_token: response.session_token,
        })
    }

    /// Close a session and free server-side resources.
    pub async fn close_session(&self, session_id: &str) -> Result<(), KalamPgError> {
        match self.close_session_attempt(session_id).await {
            Ok(()) => Ok(()),
            Err(status) if Self::should_retry_cleanup_status(&status) => {
                let fresh_client = self.reconnect().await?;
                fresh_client
                    .close_session_attempt(session_id)
                    .await
                    .map_err(|status| Self::grpc_err(status, &fresh_client.server_addr))
            },
            Err(status) => Err(Self::grpc_err(status, &self.server_addr)),
        }
    }

    async fn close_session_attempt(&self, session_id: &str) -> Result<(), tonic::Status> {
        self.call_plain_status(
            session_id,
            CloseSessionRequest {
                session_id: session_id.trim().to_string(),
            },
            |mut client, request| async move { client.close_session(request).await },
        )
        .await?;
        Ok(())
    }

    async fn scan_attempt(
        &self,
        payload: ScanRpcRequest,
    ) -> Result<ScanRpcResponse, tonic::Status> {
        let session_id = payload.session_id.clone();
        self.call_plain_status(&session_id, payload, |mut client, request| async move {
            client.scan(request).await
        })
        .await
    }

    async fn insert_attempt(
        &self,
        payload: InsertRpcRequest,
    ) -> Result<InsertRpcResponse, tonic::Status> {
        let session_id = payload.session_id.clone();
        self.call_plain_status(&session_id, payload, |mut client, request| async move {
            client.insert(request).await
        })
        .await
    }

    async fn update_attempt(
        &self,
        payload: UpdateRpcRequest,
    ) -> Result<UpdateRpcResponse, tonic::Status> {
        let session_id = payload.session_id.clone();
        self.call_plain_status(&session_id, payload, |mut client, request| async move {
            client.update(request).await
        })
        .await
    }

    async fn delete_attempt(
        &self,
        payload: DeleteRpcRequest,
    ) -> Result<DeleteRpcResponse, tonic::Status> {
        let session_id = payload.session_id.clone();
        self.call_plain_status(&session_id, payload, |mut client, request| async move {
            client.delete(request).await
        })
        .await
    }

    async fn execute_sql_attempt(
        &self,
        payload: ExecuteSqlRpcRequest,
    ) -> Result<kalamdb_pg::ExecuteSqlRpcResponse, tonic::Status> {
        let session_id = payload.session_id.clone();
        self.call_plain_status(&session_id, payload, |mut client, request| async move {
            client.execute_sql(request).await
        })
        .await
    }

    async fn execute_query_attempt(
        &self,
        payload: ExecuteQueryRpcRequest,
    ) -> Result<kalamdb_pg::ExecuteQueryRpcResponse, tonic::Status> {
        let session_id = payload.session_id.clone();
        self.call_plain_status(&session_id, payload, |mut client, request| async move {
            client.execute_query(request).await
        })
        .await
    }

    pub async fn scan(&self, params: ScanParams<'_>) -> Result<ScanResponse, KalamPgError> {
        let ScanParams {
            namespace,
            table_name,
            table_type,
            session_id,
            user_id,
            columns,
            limit,
            filters,
        } = params;
        let grpc_filters = filters
            .into_iter()
            .map(|(column, value)| ScanFilterExpression {
                column,
                op: "eq".to_string(),
                value,
            })
            .collect();
        let request = ScanRpcRequest {
            namespace: namespace.to_string(),
            table_name: table_name.to_string(),
            table_type: table_type.to_string(),
            session_id: session_id.to_string(),
            user_id: user_id.map(str::to_string),
            columns,
            limit,
            filters: grpc_filters,
        };
        let response = match self.scan_attempt(request.clone()).await {
            Ok(response) => response,
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .scan_attempt(request)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))?
                } else {
                    return Err(Self::grpc_err(status, &self.server_addr));
                }
            },
        };

        let batches = Self::decode_ipc_batches(&response.ipc_batches)?;
        Ok(ScanResponse::new(batches))
    }

    pub async fn insert(
        &self,
        namespace: &str,
        table_name: &str,
        table_type: &str,
        session_id: &str,
        user_id: Option<&str>,
        rows_json: Vec<String>,
    ) -> Result<MutationResponse, KalamPgError> {
        let request = InsertRpcRequest {
            namespace: namespace.to_string(),
            table_name: table_name.to_string(),
            table_type: table_type.to_string(),
            session_id: session_id.to_string(),
            user_id: user_id.map(str::to_string),
            rows_json,
        };
        let response = match self.insert_attempt(request.clone()).await {
            Ok(response) => response,
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .insert_attempt(request)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))?
                } else {
                    return Err(Self::grpc_err(status, &self.server_addr));
                }
            },
        };

        Ok(MutationResponse {
            affected_rows: response.affected_rows,
        })
    }

    pub async fn update(
        &self,
        namespace: &str,
        table_name: &str,
        table_type: &str,
        session_id: &str,
        user_id: Option<&str>,
        pk_value: &str,
        updates_json: &str,
    ) -> Result<MutationResponse, KalamPgError> {
        let request = UpdateRpcRequest {
            namespace: namespace.to_string(),
            table_name: table_name.to_string(),
            table_type: table_type.to_string(),
            session_id: session_id.to_string(),
            user_id: user_id.map(str::to_string),
            pk_value: pk_value.to_string(),
            updates_json: updates_json.to_string(),
        };
        let response = match self.update_attempt(request.clone()).await {
            Ok(response) => response,
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .update_attempt(request)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))?
                } else {
                    return Err(Self::grpc_err(status, &self.server_addr));
                }
            },
        };

        Ok(MutationResponse {
            affected_rows: response.affected_rows,
        })
    }

    pub async fn delete(
        &self,
        namespace: &str,
        table_name: &str,
        table_type: &str,
        session_id: &str,
        user_id: Option<&str>,
        pk_value: &str,
    ) -> Result<MutationResponse, KalamPgError> {
        let request = DeleteRpcRequest {
            namespace: namespace.to_string(),
            table_name: table_name.to_string(),
            table_type: table_type.to_string(),
            session_id: session_id.to_string(),
            user_id: user_id.map(str::to_string),
            pk_value: pk_value.to_string(),
        };
        let response = match self.delete_attempt(request.clone()).await {
            Ok(response) => response,
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .delete_attempt(request)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))?
                } else {
                    return Err(Self::grpc_err(status, &self.server_addr));
                }
            },
        };

        Ok(MutationResponse {
            affected_rows: response.affected_rows,
        })
    }

    /// Begin a new transaction within the given session.
    pub async fn begin_transaction(&self, session_id: &str) -> Result<String, KalamPgError> {
        match self.begin_transaction_attempt(session_id).await {
            Ok(response) => Ok(response),
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .begin_transaction_attempt(session_id)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))
                } else {
                    Err(Self::grpc_err(status, &self.server_addr))
                }
            },
        }
    }

    async fn begin_transaction_attempt(&self, session_id: &str) -> Result<String, tonic::Status> {
        let response = self
            .call_plain_status(
                session_id,
                BeginTransactionRequest {
                    session_id: session_id.to_string(),
                },
                |mut client, request| async move { client.begin_transaction(request).await },
            )
            .await?;
        Ok(response.transaction_id)
    }

    /// Commit an active transaction.
    pub async fn commit_transaction(
        &self,
        session_id: &str,
        transaction_id: &str,
    ) -> Result<String, KalamPgError> {
        match self.commit_transaction_attempt(session_id, transaction_id).await {
            Ok(response) => Ok(response),
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .commit_transaction_attempt(session_id, transaction_id)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))
                } else {
                    Err(Self::grpc_err(status, &self.server_addr))
                }
            },
        }
    }

    async fn commit_transaction_attempt(
        &self,
        session_id: &str,
        transaction_id: &str,
    ) -> Result<String, tonic::Status> {
        let response = self
            .call_plain_status(
                session_id,
                CommitTransactionRequest {
                    session_id: session_id.to_string(),
                    transaction_id: transaction_id.to_string(),
                },
                |mut client, request| async move { client.commit_transaction(request).await },
            )
            .await?;
        Ok(response.transaction_id)
    }

    /// Rollback an active transaction. Idempotent for already-rolled-back handles.
    pub async fn rollback_transaction(
        &self,
        session_id: &str,
        transaction_id: &str,
    ) -> Result<String, KalamPgError> {
        match self.rollback_transaction_attempt(session_id, transaction_id).await {
            Ok(response) => Ok(response),
            Err(status) if Self::leader_redirect_hint(&status).is_some() => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .rollback_transaction_attempt(session_id, transaction_id)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))
                } else {
                    Err(Self::grpc_err(status, &self.server_addr))
                }
            },
            Err(status) if Self::should_retry_cleanup_status(&status) => {
                let fresh_client = self.reconnect().await?;
                fresh_client
                    .rollback_transaction_attempt(session_id, transaction_id)
                    .await
                    .map_err(|status| Self::grpc_err(status, &fresh_client.server_addr))
            },
            Err(status) => Err(Self::grpc_err(status, &self.server_addr)),
        }
    }

    async fn rollback_transaction_attempt(
        &self,
        session_id: &str,
        transaction_id: &str,
    ) -> Result<String, tonic::Status> {
        let response = self
            .call_plain_status(
                session_id,
                RollbackTransactionRequest {
                    session_id: session_id.to_string(),
                    transaction_id: transaction_id.to_string(),
                },
                |mut client, request| async move { client.rollback_transaction(request).await },
            )
            .await?;
        Ok(response.transaction_id)
    }

    /// Execute a DDL SQL statement on the KalamDB backend.
    pub async fn execute_sql(&self, sql: &str, session_id: &str) -> Result<String, KalamPgError> {
        let request = ExecuteSqlRpcRequest {
            sql: sql.to_string(),
            session_id: session_id.to_string(),
        };
        let response = match self.execute_sql_attempt(request.clone()).await {
            Ok(response) => response,
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .execute_sql_attempt(request)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))?
                } else {
                    return Err(Self::grpc_err(status, &self.server_addr));
                }
            },
        };
        Ok(response.message)
    }

    /// Execute an arbitrary SQL statement and return JSON rows.
    pub async fn execute_query(
        &self,
        sql: &str,
        session_id: &str,
    ) -> Result<(String, Vec<String>), KalamPgError> {
        let request = ExecuteQueryRpcRequest {
            sql: sql.to_string(),
            session_id: session_id.to_string(),
        };
        let response = match self.execute_query_attempt(request.clone()).await {
            Ok(response) => response,
            Err(status) => {
                if let Some(leader_client) = self.reconnect_to_leader(&status, session_id).await {
                    leader_client
                        .execute_query_attempt(request)
                        .await
                        .map_err(|status| Self::grpc_err(status, &leader_client.server_addr))?
                } else {
                    return Err(Self::grpc_err(status, &self.server_addr));
                }
            },
        };
        let batches = Self::decode_ipc_batches(&response.ipc_batches)?;
        let json_rows = Self::batches_to_json_rows(&batches);
        Ok((response.message, json_rows))
    }

    /// Decode Arrow IPC bytes received from the gRPC response into RecordBatches.
    fn decode_ipc_batches(ipc_batches: &[bytes::Bytes]) -> Result<Vec<RecordBatch>, KalamPgError> {
        let mut batches = Vec::with_capacity(ipc_batches.len());
        for ipc_bytes in ipc_batches {
            let cursor = Cursor::new(ipc_bytes.as_ref());
            let reader = StreamReader::try_new(cursor, None).map_err(|e| {
                KalamPgError::Execution(format!("failed to read IPC stream: {}", e))
            })?;
            for batch_result in reader {
                let batch = batch_result.map_err(|e| {
                    KalamPgError::Execution(format!("failed to decode IPC batch: {}", e))
                })?;
                batches.push(batch);
            }
        }
        Ok(batches)
    }

    /// Serialize Arrow RecordBatches into a Vec of JSON object strings (one per row).
    fn batches_to_json_rows(batches: &[RecordBatch]) -> Vec<String> {
        use arrow::{
            array::{
                Array, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array,
                Int64Array, Int8Array, LargeStringArray, StringArray, UInt16Array, UInt32Array,
                UInt64Array, UInt8Array,
            },
            datatypes::DataType,
        };

        let mut rows = Vec::new();
        for batch in batches {
            let schema = batch.schema();
            let field_names: Vec<&str> =
                schema.fields().iter().map(|f| f.name().as_str()).collect();
            for row_idx in 0..batch.num_rows() {
                let mut obj = serde_json::Map::new();
                for (col_idx, col) in batch.columns().iter().enumerate() {
                    let field_name = field_names[col_idx].to_string();
                    let value = if col.is_null(row_idx) {
                        serde_json::Value::Null
                    } else {
                        match col.data_type() {
                            DataType::Utf8 => {
                                let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
                                serde_json::Value::String(arr.value(row_idx).to_string())
                            },
                            DataType::LargeUtf8 => {
                                let arr = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
                                serde_json::Value::String(arr.value(row_idx).to_string())
                            },
                            DataType::Int8 => {
                                let arr = col.as_any().downcast_ref::<Int8Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::Int16 => {
                                let arr = col.as_any().downcast_ref::<Int16Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::Int32 => {
                                let arr = col.as_any().downcast_ref::<Int32Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::Int64 => {
                                let arr = col.as_any().downcast_ref::<Int64Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::UInt8 => {
                                let arr = col.as_any().downcast_ref::<UInt8Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::UInt16 => {
                                let arr = col.as_any().downcast_ref::<UInt16Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::UInt32 => {
                                let arr = col.as_any().downcast_ref::<UInt32Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::UInt64 => {
                                let arr = col.as_any().downcast_ref::<UInt64Array>().unwrap();
                                serde_json::Value::Number(arr.value(row_idx).into())
                            },
                            DataType::Float32 => {
                                let arr = col.as_any().downcast_ref::<Float32Array>().unwrap();
                                let v = arr.value(row_idx) as f64;
                                serde_json::Number::from_f64(v)
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null)
                            },
                            DataType::Float64 => {
                                let arr = col.as_any().downcast_ref::<Float64Array>().unwrap();
                                serde_json::Number::from_f64(arr.value(row_idx))
                                    .map(serde_json::Value::Number)
                                    .unwrap_or(serde_json::Value::Null)
                            },
                            DataType::Boolean => {
                                let arr = col.as_any().downcast_ref::<BooleanArray>().unwrap();
                                serde_json::Value::Bool(arr.value(row_idx))
                            },
                            _ => {
                                // For all other types, produce a string representation.
                                serde_json::Value::String(format!("{:?}", col.data_type()))
                            },
                        }
                    };
                    obj.insert(field_name, value);
                }
                rows.push(serde_json::Value::Object(obj).to_string());
            }
        }
        rows
    }
}
