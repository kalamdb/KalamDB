use std::env;

use anyhow::{anyhow, Result};

use super::{
    cluster::{ClusterConfig, PeerConfig},
    types::ServerConfig,
};

fn parse_csv_env_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(|entry| entry.trim().to_string())
        .filter(|entry| !entry.is_empty())
        .collect()
}

fn parse_env<T>(name: &str) -> Result<Option<T>>
where
    T: std::str::FromStr,
{
    match env::var(name) {
        Ok(value) => value.parse().map(Some).map_err(|_| anyhow!("Invalid {name} value: {value}")),
        Err(_) => Ok(None),
    }
}

fn parse_env_with_alias<T>(name: &str, alias: &str) -> Result<Option<T>>
where
    T: std::str::FromStr,
{
    match env::var(name) {
        Ok(value) => value.parse().map(Some).map_err(|_| anyhow!("Invalid {name} value: {value}")),
        Err(_) => parse_env(alias),
    }
}

fn env_truthy(name: &str) -> Option<bool> {
    env::var(name).ok().map(|value| {
        value.eq_ignore_ascii_case("true") || value == "1" || value.eq_ignore_ascii_case("yes")
    })
}

fn env_not_false(name: &str) -> Option<bool> {
    env::var(name).ok().map(|value| {
        !(value.eq_ignore_ascii_case("false") || value == "0" || value.eq_ignore_ascii_case("no"))
    })
}

impl ServerConfig {
    /// Apply environment variable overrides for runtime configuration.
    ///
    /// Supported environment variables (T030):
    /// - KALAMDB_SERVER_HOST: Override server.host
    /// - KALAMDB_SERVER_PORT: Override server.port
    /// - KALAMDB_SERVER_PUBLIC_ORIGIN: Override server.public_origin (empty keeps Admin UI
    ///   browser-origin fallback). `KALAMDB_PUBLIC_URL` is the same setting when the canonical
    ///   variable is unset. Startup adds that origin to `security.cors.allowed_origins`.
    /// - KALAMDB_LOG_LEVEL: Override logging.level
    /// - KALAMDB_LOG_FORMAT: Override logging.format ("compact" | "json")
    /// - KALAMDB_LOGS_DIR: Override logging.logs_path
    /// - KALAMDB_LOG_TO_CONSOLE: Override logging.log_to_console
    /// - KALAMDB_SLOW_QUERY_THRESHOLD_MS: Override logging.slow_query_threshold_ms
    /// - KALAMDB_OTLP_ENABLED: Override logging.otlp.enabled
    /// - KALAMDB_OTLP_ENDPOINT: Override logging.otlp.endpoint
    /// - KALAMDB_OTLP_PROTOCOL: Override logging.otlp.protocol ("grpc" | "http")
    /// - KALAMDB_OTLP_SERVICE_NAME: Override logging.otlp.service_name
    /// - KALAMDB_OTLP_TIMEOUT_MS: Override logging.otlp.timeout_ms
    /// - KALAMDB_DATA_DIR: Override storage.data_path (base directory for rocksdb, storage,
    ///   snapshots, functions)
    /// - KALAMDB_CLUSTER_ID: Override cluster.cluster_id
    /// - KALAMDB_NODE_ID: Override cluster.node_id (alias: KALAMDB_CLUSTER_NODE_ID)
    /// - KALAMDB_CLUSTER_RPC_ADDR: Override cluster.rpc_addr
    /// - KALAMDB_CLUSTER_API_ADDR: Override cluster.api_addr
    /// - KALAMDB_CLUSTER_PEERS: Override cluster.peers
    /// - KALAMDB_JWT_SECRET: Override auth.jwt_secret. Empty, `auto`, and shipped
    ///   placeholders still request automatic generation. Any other value is
    ///   explicit and must be at least 32 characters.
    /// - KALAMDB_PG_AUTH_TOKEN: Override auth.pg_auth_token
    /// - KALAMDB_JWT_TRUSTED_ISSUERS: Override auth.jwt_trusted_issuers
    /// - KALAMDB_JWT_EXPIRY_HOURS: Override auth.jwt_expiry_hours
    /// - KALAMDB_COOKIE_SECURE: Override auth.cookie_secure
    /// - KALAMDB_ALLOW_REMOTE_SETUP: Override auth.allow_remote_setup
    /// - KALAMDB_AUTH_LOCAL_ENABLED: Override auth.local.enabled
    /// - KALAMDB_AUTH_OIDC_ENABLED: Override auth.oidc.enabled
    /// - KALAMDB_AUTH_OIDC_DISPLAY_NAME: Override auth.oidc.display_name
    /// - KALAMDB_AUTH_OIDC_ISSUER: Override auth.oidc.issuer
    /// - KALAMDB_AUTH_OIDC_CLIENT_ID: Override auth.oidc.client_id
    /// - KALAMDB_AUTH_OIDC_CLIENT_SECRET: Override auth.oidc.client_secret
    /// - KALAMDB_AUTH_OIDC_SCOPES: Override auth.oidc.scopes
    /// - KALAMDB_AUTH_OIDC_DEVICE_AUTHORIZATION_ENDPOINT: Override
    ///   auth.oidc.device_authorization_endpoint
    /// - KALAMDB_AUTH_OIDC_BROKER_DEVICE_FLOW_ENABLED: Override
    ///   auth.oidc.broker_device_flow_enabled
    /// - KALAMDB_AUTH_OIDC_AUTO_PROVISION: Override auth.oidc.auto_provision
    /// - KALAMDB_AUTH_OIDC_DEFAULT_ROLE: Override auth.oidc.default_role
    /// - KALAMDB_SECURITY_CORS_ALLOWED_ORIGINS: Override security.cors.allowed_origins with a
    ///   comma-separated list or "*"
    /// - KALAMDB_SECURITY_TRUSTED_PROXY_RANGES: Override security.trusted_proxy_ranges
    /// - KALAMDB_RATE_LIMIT_AUTH_REQUESTS_PER_IP_PER_SEC: Override
    ///   rate_limit.max_auth_requests_per_ip_per_sec
    /// - KALAMDB_TOPIC_VISIBILITY_TIMEOUT_SECS: Override topics.visibility_timeout_secs (alias:
    ///   KALAMDB_VISIBILITY_TIMEOUT_SECS)
    /// - KALAMDB_TOPIC_DEFAULT_RETENTION_SECONDS: Override topics.default_retention_seconds
    /// - KALAMDB_TOPIC_DEFAULT_RETENTION_MAX_BYTES: Override topics.default_retention_max_bytes
    /// - KALAMDB_TOPIC_RETENTION_CHECK_INTERVAL_SECONDS: Override
    ///   topics.retention_check_interval_seconds
    /// - KALAMDB_TOPIC_RETENTION_BATCH_SIZE: Override topics.retention_batch_size
    /// - KALAMDB_WEBSOCKET_CLIENT_TIMEOUT_SECS: Override websocket.client_timeout_secs
    /// - KALAMDB_WEBSOCKET_AUTH_TIMEOUT_SECS: Override websocket.auth_timeout_secs
    /// - KALAMDB_WEBSOCKET_HEARTBEAT_INTERVAL_SECS: Override websocket.heartbeat_interval_secs
    /// - KALAMDB_RPC_TLS_ENABLED: Override rpc_tls.enabled
    /// - KALAMDB_RPC_TLS_CA_CERT: Override rpc_tls.ca_cert (file path or inline PEM)
    /// - KALAMDB_RPC_TLS_SERVER_CERT: Override rpc_tls.server_cert (file path or inline PEM)
    /// - KALAMDB_RPC_TLS_SERVER_KEY: Override rpc_tls.server_key (file path or inline PEM)
    /// - KALAMDB_RPC_TLS_REQUIRE_CLIENT_CERT: Override rpc_tls.require_client_cert
    /// - KALAMDB_SERVER_WORKERS: Override server.workers (actix-web worker threads)
    /// - KALAMDB_ENABLE_PGWIRE: Override postgres_wire.enabled ("true" | "false")
    /// - KALAMDB_ENABLE_PG_EXTENSION: Override pg_extension.enabled ("true" | "false")
    /// - KALAMDB_PGWIRE_HOST: Override postgres_wire.host
    /// - KALAMDB_PGWIRE_PORT: Override postgres_wire.port
    /// - KALAMDB_PGWIRE_SHOW_SYSTEM_COLUMNS: Override postgres_wire.show_system_columns ("true" |
    ///   "false")
    ///
    /// Environment variables take precedence over server.toml values (T031)
    pub fn apply_env_overrides(&mut self) -> Result<()> {
        self.apply_server_env_overrides()?;
        self.apply_topic_env_overrides()?;
        self.apply_logging_env_overrides()?;
        self.apply_auth_env_overrides()?;
        self.apply_security_env_overrides()?;
        self.apply_websocket_env_overrides()?;
        self.apply_storage_env_overrides();
        self.apply_cluster_env_overrides()?;
        self.apply_postgres_wire_env_overrides();
        self.apply_pg_extension_env_overrides();
        self.apply_rpc_tls_env_overrides();
        Ok(())
    }

    fn apply_postgres_wire_env_overrides(&mut self) {
        if let Ok(value) = env::var("KALAMDB_ENABLE_PGWIRE") {
            if value.eq_ignore_ascii_case("true") || value == "1" {
                self.postgres_wire.enabled = true;
            } else if value.eq_ignore_ascii_case("false") || value == "0" {
                self.postgres_wire.enabled = false;
            }
        }
        if let Ok(host) = env::var("KALAMDB_PGWIRE_HOST") {
            self.postgres_wire.host = host;
        }
        if let Ok(value) = env::var("KALAMDB_PGWIRE_PORT") {
            if let Ok(port) = value.parse() {
                self.postgres_wire.port = port;
            }
        }
        if let Some(show) = env_truthy("KALAMDB_PGWIRE_SHOW_SYSTEM_COLUMNS") {
            self.postgres_wire.show_system_columns = show;
        }
    }

    fn apply_pg_extension_env_overrides(&mut self) {
        if let Ok(value) = env::var("KALAMDB_ENABLE_PG_EXTENSION") {
            if value.eq_ignore_ascii_case("true") || value == "1" {
                self.pg_extension.enabled = true;
            } else if value.eq_ignore_ascii_case("false") || value == "0" {
                self.pg_extension.enabled = false;
            }
        }
    }

    fn apply_server_env_overrides(&mut self) -> Result<()> {
        if let Some(profile) = parse_env("KALAMDB_SERVER_PROFILE")? {
            self.server.profile = profile;
        }
        if let Some(memory_mode) = parse_env("KALAMDB_ROCKSDB_MEMORY_MODE")? {
            self.storage.rocksdb.memory_mode = memory_mode;
        }
        if let Some(workers) = parse_env("KALAMDB_SERVER_WORKERS")? {
            self.server.workers = workers;
        }
        if let Ok(host) = env::var("KALAMDB_SERVER_HOST") {
            self.server.host = host;
        }
        if let Some(port) = parse_env("KALAMDB_SERVER_PORT")? {
            self.server.port = port;
        }
        if let Ok(origin) =
            env::var("KALAMDB_SERVER_PUBLIC_ORIGIN").or_else(|_| env::var("KALAMDB_PUBLIC_URL"))
        {
            self.server.public_origin = Some(origin);
        }
        Ok(())
    }

    fn apply_topic_env_overrides(&mut self) -> Result<()> {
        if let Some(timeout) = parse_env_with_alias(
            "KALAMDB_TOPIC_VISIBILITY_TIMEOUT_SECS",
            "KALAMDB_VISIBILITY_TIMEOUT_SECS",
        )? {
            self.topics.visibility_timeout_secs = timeout;
        }
        if let Some(seconds) = parse_env("KALAMDB_TOPIC_DEFAULT_RETENTION_SECONDS")? {
            self.topics.default_retention_seconds = seconds;
        }
        if let Some(max_bytes) = parse_env("KALAMDB_TOPIC_DEFAULT_RETENTION_MAX_BYTES")? {
            self.topics.default_retention_max_bytes = max_bytes;
        }
        if let Some(interval) = parse_env("KALAMDB_TOPIC_RETENTION_CHECK_INTERVAL_SECONDS")? {
            self.topics.retention_check_interval_seconds = interval;
        }
        if let Some(batch_size) = parse_env("KALAMDB_TOPIC_RETENTION_BATCH_SIZE")? {
            self.topics.retention_batch_size = batch_size;
        }
        Ok(())
    }

    fn apply_logging_env_overrides(&mut self) -> Result<()> {
        if let Ok(level) = env::var("KALAMDB_LOG_LEVEL") {
            self.logging.level = level;
        }
        if let Ok(format) = env::var("KALAMDB_LOG_FORMAT") {
            self.logging.format = format;
        }
        if let Ok(path) = env::var("KALAMDB_LOGS_DIR") {
            self.logging.logs_path = path;
        }
        if let Some(log_to_console) = env_truthy("KALAMDB_LOG_TO_CONSOLE") {
            self.logging.log_to_console = log_to_console;
        }
        if let Some(threshold) = parse_env("KALAMDB_SLOW_QUERY_THRESHOLD_MS")? {
            self.logging.slow_query_threshold_ms = threshold;
        }
        if let Some(enabled) = env_truthy("KALAMDB_OTLP_ENABLED") {
            self.logging.otlp.enabled = enabled;
        }
        if let Ok(endpoint) = env::var("KALAMDB_OTLP_ENDPOINT") {
            self.logging.otlp.endpoint = endpoint;
        }
        if let Ok(protocol) = env::var("KALAMDB_OTLP_PROTOCOL") {
            self.logging.otlp.protocol = protocol;
        }
        if let Ok(service_name) = env::var("KALAMDB_OTLP_SERVICE_NAME") {
            self.logging.otlp.service_name = service_name;
        }
        if let Some(timeout_ms) = parse_env("KALAMDB_OTLP_TIMEOUT_MS")? {
            self.logging.otlp.timeout_ms = timeout_ms;
        }
        Ok(())
    }

    fn apply_auth_env_overrides(&mut self) -> Result<()> {
        if let Ok(secret) = env::var("KALAMDB_JWT_SECRET") {
            self.auth.jwt_secret = secret;
        }
        if let Ok(issuers) = env::var("KALAMDB_JWT_TRUSTED_ISSUERS") {
            self.auth.jwt_trusted_issuers = issuers;
        }
        if let Some(expiry_hours) = parse_env("KALAMDB_JWT_EXPIRY_HOURS")? {
            self.auth.jwt_expiry_hours = expiry_hours;
        }
        if let Some(cookie_secure) = env_not_false("KALAMDB_COOKIE_SECURE") {
            self.auth.cookie_secure = cookie_secure;
        }
        if let Some(allow_remote_setup) = env_truthy("KALAMDB_ALLOW_REMOTE_SETUP") {
            self.auth.allow_remote_setup = allow_remote_setup;
        }
        if let Ok(token) = env::var("KALAMDB_PG_AUTH_TOKEN") {
            self.auth.pg_auth_token = Some(token);
        }
        if let Some(enabled) = env_truthy("KALAMDB_AUTH_LOCAL_ENABLED") {
            self.auth.local.enabled = enabled;
        }
        if let Some(enabled) = env_truthy("KALAMDB_AUTH_OIDC_ENABLED") {
            self.auth.oidc.enabled = enabled;
        }
        if let Ok(display_name) = env::var("KALAMDB_AUTH_OIDC_DISPLAY_NAME") {
            self.auth.oidc.display_name = display_name;
        }
        if let Ok(issuer) = env::var("KALAMDB_AUTH_OIDC_ISSUER") {
            self.auth.oidc.issuer = Some(issuer);
        }
        if let Ok(client_id) = env::var("KALAMDB_AUTH_OIDC_CLIENT_ID") {
            self.auth.oidc.client_id = Some(client_id);
        }
        if let Ok(client_secret) = env::var("KALAMDB_AUTH_OIDC_CLIENT_SECRET") {
            self.auth.oidc.client_secret = Some(client_secret);
        }
        if let Ok(scopes) = env::var("KALAMDB_AUTH_OIDC_SCOPES") {
            self.auth.oidc.scopes = parse_csv_env_list(&scopes);
        }
        if let Ok(endpoint) = env::var("KALAMDB_AUTH_OIDC_DEVICE_AUTHORIZATION_ENDPOINT") {
            self.auth.oidc.device_authorization_endpoint = Some(endpoint);
        }
        if let Some(enabled) = env_truthy("KALAMDB_AUTH_OIDC_BROKER_DEVICE_FLOW_ENABLED") {
            self.auth.oidc.broker_device_flow_enabled = enabled;
        }
        if let Some(auto_provision) = env_truthy("KALAMDB_AUTH_OIDC_AUTO_PROVISION") {
            self.auth.oidc.auto_provision = auto_provision;
        }
        if let Ok(default_role) = env::var("KALAMDB_AUTH_OIDC_DEFAULT_ROLE") {
            self.auth.oidc.default_role = default_role;
        }
        if let Ok(audience) = env::var("KALAMDB_AUTH_OIDC_AUDIENCE") {
            self.auth.oidc.audience = Some(audience);
        }
        Ok(())
    }

    fn apply_security_env_overrides(&mut self) -> Result<()> {
        if let Ok(origins) = env::var("KALAMDB_SECURITY_CORS_ALLOWED_ORIGINS") {
            self.security.cors.allowed_origins = parse_csv_env_list(&origins);
        }
        if let Ok(ranges) = env::var("KALAMDB_SECURITY_TRUSTED_PROXY_RANGES")
            .or_else(|_| env::var("KALAMDB_TRUSTED_PROXY_RANGES"))
        {
            self.security.trusted_proxy_ranges = parse_csv_env_list(&ranges);
        }
        if let Some(rate_limit) = parse_env("KALAMDB_RATE_LIMIT_AUTH_REQUESTS_PER_IP_PER_SEC")? {
            self.rate_limit.max_auth_requests_per_ip_per_sec = rate_limit;
        }
        Ok(())
    }

    fn apply_websocket_env_overrides(&mut self) -> Result<()> {
        if let Some(timeout_secs) = parse_env("KALAMDB_WEBSOCKET_CLIENT_TIMEOUT_SECS")? {
            self.websocket.client_timeout_secs = Some(timeout_secs);
        }
        if let Some(timeout_secs) = parse_env("KALAMDB_WEBSOCKET_AUTH_TIMEOUT_SECS")? {
            self.websocket.auth_timeout_secs = Some(timeout_secs);
        }
        if let Some(interval_secs) = parse_env("KALAMDB_WEBSOCKET_HEARTBEAT_INTERVAL_SECS")? {
            self.websocket.heartbeat_interval_secs = Some(interval_secs);
        }
        Ok(())
    }

    fn apply_storage_env_overrides(&mut self) {
        if let Ok(path) = env::var("KALAMDB_DATA_DIR") {
            self.storage.data_path = path;
        }
    }

    fn apply_cluster_env_overrides(&mut self) -> Result<()> {
        let cluster_id = env::var("KALAMDB_CLUSTER_ID").ok();
        let node_id = env::var("KALAMDB_NODE_ID")
            .ok()
            .or_else(|| env::var("KALAMDB_CLUSTER_NODE_ID").ok());
        let rpc_addr = env::var("KALAMDB_CLUSTER_RPC_ADDR").ok();
        let api_addr = env::var("KALAMDB_CLUSTER_API_ADDR").ok();
        let peers_env = env::var("KALAMDB_CLUSTER_PEERS").ok();

        if cluster_id.is_none()
            && node_id.is_none()
            && rpc_addr.is_none()
            && api_addr.is_none()
            && peers_env.is_none()
        {
            return Ok(());
        }

        let parsed_node_id = match node_id {
            Some(ref value) => value
                .parse::<u64>()
                .map_err(|_| anyhow!("Invalid KALAMDB_NODE_ID value: {value}"))?,
            None => self.cluster.as_ref().map(|cluster| cluster.node_id).ok_or_else(|| {
                anyhow!("KALAMDB_NODE_ID is required when overriding cluster settings")
            })?,
        };

        let cluster = self.cluster.get_or_insert_with(|| ClusterConfig {
            cluster_id: cluster_id.clone().unwrap_or_else(|| "cluster".to_string()),
            node_id: parsed_node_id,
            rpc_addr: rpc_addr.clone().unwrap_or_else(|| "127.0.0.1:2910".to_string()),
            api_addr: api_addr.clone().unwrap_or_else(|| "127.0.0.1:2900".to_string()),
            peers: Vec::new(),
            user_shards: 12,
            shared_shards: 4,
            heartbeat_interval_ms: 250,
            election_timeout_ms: (500, 1000),
            snapshot_policy: "LogsSinceLast(50000)".to_string(),
            max_snapshots_to_keep: 3,
            replication_timeout_ms: 5000,
            reconnect_interval_ms: 3000,
            peer_wait_max_retries: None,
            peer_wait_initial_delay_ms: None,
            peer_wait_max_delay_ms: None,
        });

        if let Some(value) = cluster_id {
            cluster.cluster_id = value;
        }
        cluster.node_id = parsed_node_id;
        if let Some(value) = rpc_addr {
            cluster.rpc_addr = value;
        }
        if let Some(value) = api_addr {
            cluster.api_addr = value;
        }
        if let Some(value) = peers_env {
            cluster.peers = parse_cluster_peers(&value)?;
        }
        Ok(())
    }

    fn apply_rpc_tls_env_overrides(&mut self) {
        if let Some(enabled) = env_truthy("KALAMDB_RPC_TLS_ENABLED") {
            self.rpc_tls.enabled = enabled;
        }
        if let Ok(ca_cert) = env::var("KALAMDB_RPC_TLS_CA_CERT") {
            self.rpc_tls.ca_cert = Some(ca_cert);
        }
        if let Ok(server_cert) = env::var("KALAMDB_RPC_TLS_SERVER_CERT") {
            self.rpc_tls.server_cert = Some(server_cert);
        }
        if let Ok(server_key) = env::var("KALAMDB_RPC_TLS_SERVER_KEY") {
            self.rpc_tls.server_key = Some(server_key);
        }
        if let Some(require_client_cert) = env_truthy("KALAMDB_RPC_TLS_REQUIRE_CLIENT_CERT") {
            self.rpc_tls.require_client_cert = require_client_cert;
        }
    }
}

fn parse_cluster_peers(value: &str) -> Result<Vec<PeerConfig>> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let mut peers = Vec::new();
    for entry in trimmed.split(';') {
        let parts: Vec<&str> = entry.split('@').collect();
        if parts.len() < 3 || parts.len() > 4 {
            return Err(anyhow::anyhow!(
                "Invalid KALAMDB_CLUSTER_PEERS entry '{}'. Expected format: \
                 node_id@rpc_addr@api_addr[@rpc_server_name]",
                entry
            ));
        }

        let node_id = parts[0]
            .trim()
            .parse::<u64>()
            .map_err(|_| anyhow::anyhow!("Invalid peer node_id in '{}': {}", entry, parts[0]))?;

        peers.push(PeerConfig {
            node_id,
            rpc_addr: parts[1].trim().to_string(),
            api_addr: parts[2].trim().to_string(),
            rpc_server_name: parts.get(3).map(|v| v.trim().to_string()).filter(|v| !v.is_empty()),
        });
    }

    Ok(peers)
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, MutexGuard, OnceLock};

    use super::*;

    static ENV_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();

    fn acquire_env_lock() -> MutexGuard<'static, ()> {
        ENV_MUTEX.get_or_init(|| Mutex::new(())).lock().unwrap()
    }

    #[test]
    fn test_env_override_server_host() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_SERVER_HOST", "0.0.0.0");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.server.host, "0.0.0.0");

        env::remove_var("KALAMDB_SERVER_HOST");
    }

    #[test]
    fn test_env_override_server_port() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_SERVER_PORT", "3900");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.server.port, 3900);

        env::remove_var("KALAMDB_SERVER_PORT");
    }

    #[test]
    fn test_env_override_pgwire_show_system_columns() {
        let _guard = acquire_env_lock();
        env::remove_var("KALAMDB_PGWIRE_SHOW_SYSTEM_COLUMNS");

        let config = ServerConfig::default();
        assert!(config.postgres_wire.show_system_columns);

        env::set_var("KALAMDB_PGWIRE_SHOW_SYSTEM_COLUMNS", "false");
        let mut hidden = ServerConfig::default();
        hidden.apply_env_overrides().unwrap();
        assert!(!hidden.postgres_wire.show_system_columns);

        env::set_var("KALAMDB_PGWIRE_SHOW_SYSTEM_COLUMNS", "true");
        let mut shown = ServerConfig::default();
        shown.postgres_wire.show_system_columns = false;
        shown.apply_env_overrides().unwrap();
        assert!(shown.postgres_wire.show_system_columns);

        env::remove_var("KALAMDB_PGWIRE_SHOW_SYSTEM_COLUMNS");
    }

    #[test]
    fn test_pg_extension_is_disabled_unless_enabled() {
        let _guard = acquire_env_lock();
        env::remove_var("KALAMDB_ENABLE_PG_EXTENSION");

        let config = ServerConfig::default();
        assert!(!config.pg_extension.enabled);

        env::set_var("KALAMDB_ENABLE_PG_EXTENSION", "true");
        let mut enabled = ServerConfig::default();
        enabled.apply_env_overrides().unwrap();
        assert!(enabled.pg_extension.enabled);

        env::set_var("KALAMDB_ENABLE_PG_EXTENSION", "false");
        let mut disabled = ServerConfig::default();
        disabled.pg_extension.enabled = true;
        disabled.apply_env_overrides().unwrap();
        assert!(!disabled.pg_extension.enabled);

        env::remove_var("KALAMDB_ENABLE_PG_EXTENSION");
    }

    #[test]
    fn test_env_override_public_origin_allows_blank_browser_fallback() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_SERVER_PUBLIC_ORIGIN", "");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.server.public_origin.as_deref(), Some(""));
        assert_eq!(config.server.configured_public_origin(), None);

        env::remove_var("KALAMDB_SERVER_PUBLIC_ORIGIN");
        env::remove_var("KALAMDB_PUBLIC_URL");
    }

    #[test]
    fn test_public_url_alias_fills_public_origin() {
        let _guard = acquire_env_lock();
        env::remove_var("KALAMDB_SERVER_PUBLIC_ORIGIN");
        env::set_var("KALAMDB_PUBLIC_URL", "https://kalamdb.example.com");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();
        config.finalize().unwrap();

        assert_eq!(
            config.server.configured_public_origin().as_deref(),
            Some("https://kalamdb.example.com")
        );
        assert_eq!(
            config.security.cors.allowed_origins,
            vec!["https://kalamdb.example.com".to_string()]
        );

        env::remove_var("KALAMDB_PUBLIC_URL");
    }

    #[test]
    fn test_server_public_origin_wins_over_public_url_alias() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_SERVER_PUBLIC_ORIGIN", "https://canonical.example.com");
        env::set_var("KALAMDB_PUBLIC_URL", "https://alias.example.com");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.server.public_origin.as_deref(), Some("https://canonical.example.com"));

        env::remove_var("KALAMDB_SERVER_PUBLIC_ORIGIN");
        env::remove_var("KALAMDB_PUBLIC_URL");
    }

    #[test]
    fn test_env_override_log_level() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_LOG_LEVEL", "debug");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.logging.level, "debug");

        env::remove_var("KALAMDB_LOG_LEVEL");
    }

    #[test]
    fn test_env_override_cors_allowed_origins() {
        let _guard = acquire_env_lock();
        env::set_var(
            "KALAMDB_SECURITY_CORS_ALLOWED_ORIGINS",
            "http://localhost:5173, https://admin.example.com",
        );

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(
            config.security.cors.allowed_origins,
            vec![
                "http://localhost:5173".to_string(),
                "https://admin.example.com".to_string()
            ]
        );

        env::remove_var("KALAMDB_SECURITY_CORS_ALLOWED_ORIGINS");
    }

    #[test]
    fn test_env_override_unified_auth_oidc_settings() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_AUTH_LOCAL_ENABLED", "false");
        env::set_var("KALAMDB_AUTH_OIDC_ENABLED", "true");
        env::set_var("KALAMDB_AUTH_OIDC_DISPLAY_NAME", "Dex");
        env::set_var("KALAMDB_AUTH_OIDC_ISSUER", "https://idp.example.com");
        env::set_var("KALAMDB_AUTH_OIDC_CLIENT_ID", "kalamdb");
        env::set_var("KALAMDB_AUTH_OIDC_CLIENT_SECRET", "secret");
        env::set_var("KALAMDB_AUTH_OIDC_SCOPES", "openid,email");
        env::set_var(
            "KALAMDB_AUTH_OIDC_DEVICE_AUTHORIZATION_ENDPOINT",
            "https://idp.example.com/device",
        );
        env::set_var("KALAMDB_AUTH_OIDC_BROKER_DEVICE_FLOW_ENABLED", "true");
        env::set_var("KALAMDB_AUTH_OIDC_AUTO_PROVISION", "true");
        env::set_var("KALAMDB_AUTH_OIDC_DEFAULT_ROLE", "dba");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert!(!config.auth.local.enabled);
        assert!(config.auth.oidc.enabled);
        assert_eq!(config.auth.oidc.display_name, "Dex");
        assert_eq!(config.auth.oidc.issuer_str(), Some("https://idp.example.com"));
        assert_eq!(config.auth.oidc.client_id_str(), Some("kalamdb"));
        assert_eq!(config.auth.oidc.client_secret.as_deref(), Some("secret"));
        assert_eq!(config.auth.oidc.scopes, vec!["openid".to_string(), "email".to_string()]);
        assert_eq!(
            config.auth.oidc.device_authorization_endpoint.as_deref(),
            Some("https://idp.example.com/device")
        );
        assert!(config.auth.oidc.broker_device_flow_enabled);
        assert!(config.auth.oidc.auto_provision);
        assert_eq!(config.auth.oidc.default_role, "dba");

        env::remove_var("KALAMDB_AUTH_LOCAL_ENABLED");
        env::remove_var("KALAMDB_AUTH_OIDC_ENABLED");
        env::remove_var("KALAMDB_AUTH_OIDC_DISPLAY_NAME");
        env::remove_var("KALAMDB_AUTH_OIDC_ISSUER");
        env::remove_var("KALAMDB_AUTH_OIDC_CLIENT_ID");
        env::remove_var("KALAMDB_AUTH_OIDC_CLIENT_SECRET");
        env::remove_var("KALAMDB_AUTH_OIDC_SCOPES");
        env::remove_var("KALAMDB_AUTH_OIDC_DEVICE_AUTHORIZATION_ENDPOINT");
        env::remove_var("KALAMDB_AUTH_OIDC_BROKER_DEVICE_FLOW_ENABLED");
        env::remove_var("KALAMDB_AUTH_OIDC_AUTO_PROVISION");
        env::remove_var("KALAMDB_AUTH_OIDC_DEFAULT_ROLE");
    }

    #[test]
    fn test_env_override_cors_allowed_origins_wildcard() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_SECURITY_CORS_ALLOWED_ORIGINS", "*");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.security.cors.allowed_origins, vec!["*".to_string()]);

        env::remove_var("KALAMDB_SECURITY_CORS_ALLOWED_ORIGINS");
    }

    #[test]
    fn test_env_override_topic_visibility_timeout_secs() {
        let _guard = acquire_env_lock();
        env::remove_var("KALAMDB_VISIBILITY_TIMEOUT_SECS");
        env::set_var("KALAMDB_TOPIC_VISIBILITY_TIMEOUT_SECS", "7");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.topics.visibility_timeout_secs, 7);

        env::remove_var("KALAMDB_TOPIC_VISIBILITY_TIMEOUT_SECS");
    }

    #[test]
    fn test_env_override_topic_visibility_timeout_secs_legacy_alias() {
        let _guard = acquire_env_lock();
        env::remove_var("KALAMDB_TOPIC_VISIBILITY_TIMEOUT_SECS");
        env::set_var("KALAMDB_VISIBILITY_TIMEOUT_SECS", "5");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.topics.visibility_timeout_secs, 5);

        env::remove_var("KALAMDB_VISIBILITY_TIMEOUT_SECS");
    }

    #[test]
    fn test_env_override_topic_retention_settings() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_TOPIC_DEFAULT_RETENTION_SECONDS", "120");
        env::set_var("KALAMDB_TOPIC_DEFAULT_RETENTION_MAX_BYTES", "2048");
        env::set_var("KALAMDB_TOPIC_RETENTION_CHECK_INTERVAL_SECONDS", "30");
        env::set_var("KALAMDB_TOPIC_RETENTION_BATCH_SIZE", "50");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.topics.default_retention_seconds, 120);
        assert_eq!(config.topics.default_retention_max_bytes, 2048);
        assert_eq!(config.topics.retention_check_interval_seconds, 30);
        assert_eq!(config.topics.retention_batch_size, 50);

        env::remove_var("KALAMDB_TOPIC_DEFAULT_RETENTION_SECONDS");
        env::remove_var("KALAMDB_TOPIC_DEFAULT_RETENTION_MAX_BYTES");
        env::remove_var("KALAMDB_TOPIC_RETENTION_CHECK_INTERVAL_SECONDS");
        env::remove_var("KALAMDB_TOPIC_RETENTION_BATCH_SIZE");
    }

    #[test]
    fn test_env_override_trusted_proxy_ranges() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_SECURITY_TRUSTED_PROXY_RANGES", "10.0.1.9,192.168.0.0/24");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(
            config.security.trusted_proxy_ranges,
            vec!["10.0.1.9".to_string(), "192.168.0.0/24".to_string()]
        );

        env::remove_var("KALAMDB_SECURITY_TRUSTED_PROXY_RANGES");
    }

    #[test]
    fn jwt_secret_env_override_replaces_auto() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_JWT_SECRET", "env-override-jwt-secret-at-least-32-characters");

        let mut config = ServerConfig::default();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.auth.jwt_secret, "env-override-jwt-secret-at-least-32-characters");

        env::remove_var("KALAMDB_JWT_SECRET");
    }

    #[test]
    fn empty_jwt_secret_env_override_is_kept_for_automatic_generation() {
        let _guard = acquire_env_lock();
        env::set_var("KALAMDB_JWT_SECRET", "");

        let mut config = ServerConfig::default();
        config.auth.jwt_secret = "configured-explicit-secret-32-characters-min".to_string();
        config.apply_env_overrides().unwrap();

        assert_eq!(config.auth.jwt_secret, "");

        env::remove_var("KALAMDB_JWT_SECRET");
    }
}
