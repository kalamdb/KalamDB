use std::{fs, net::IpAddr, path::Path};

use super::{trusted_proxies::parse_trusted_proxy_entries, types::ServerConfig};
use crate::file_helpers::normalize_dir_path;

fn is_localhost_host(host: &str) -> bool {
    let trimmed = host.trim().trim_matches('[').trim_matches(']');
    trimmed.eq_ignore_ascii_case("localhost")
        || trimmed.parse::<IpAddr>().map(|ip| ip.is_loopback()).unwrap_or(false)
}

fn extract_host_component(value: &str) -> &str {
    let trimmed = value.trim();
    let without_scheme = trimmed.split_once("://").map(|(_, rest)| rest).unwrap_or(trimmed);
    let authority = without_scheme.split('/').next().unwrap_or(without_scheme);

    if let Some(rest) = authority.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }

    if authority.matches(':').count() == 1 {
        return authority.rsplit_once(':').map(|(host, _)| host).unwrap_or(authority);
    }

    authority
}

fn endpoint_is_localhost(value: &str) -> bool {
    is_localhost_host(extract_host_component(value))
}

/// Browser `Origin` for a public URL: scheme, host, and non-default port, with no path.
fn browser_origin(value: &str) -> Option<String> {
    let (scheme, rest) = value.trim().split_once("://")?;
    let scheme = if scheme.eq_ignore_ascii_case("https") {
        "https"
    } else if scheme.eq_ignore_ascii_case("http") {
        "http"
    } else {
        return None;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    let authority = authority.rsplit_once('@').map(|(_, hostport)| hostport).unwrap_or(authority);
    if authority.is_empty() {
        return None;
    }

    let (host, port) = if let Some(host) = authority.strip_prefix('[') {
        let (host, rest) = host.split_once(']')?;
        let port = match rest.strip_prefix(':') {
            Some(port) => Some(port.parse::<u16>().ok()?),
            None => None,
        };
        (format!("[{host}]"), port)
    } else if let Some((host, port_text)) = authority.rsplit_once(':') {
        if port_text.chars().all(|ch| ch.is_ascii_digit()) {
            (host.to_string(), Some(port_text.parse::<u16>().ok()?))
        } else {
            (authority.to_string(), None)
        }
    } else {
        (authority.to_string(), None)
    };

    if host.is_empty() || host == "[]" {
        return None;
    }

    let default_port = if scheme == "https" { 443 } else { 80 };
    match port {
        Some(port) if port == default_port => Some(format!("{scheme}://{host}")),
        Some(port) => Some(format!("{scheme}://{host}:{port}")),
        None => Some(format!("{scheme}://{host}")),
    }
}

/// Other loopback origins for the same scheme and port.
///
/// A page opened at `http://127.0.0.1:2900` sends that `Origin`. When
/// `public_origin` is `http://localhost:2900`, an exact allowlist rejects the
/// Admin UI WebSocket. Local servers accept every loopback spelling.
fn loopback_origin_aliases(origin: &str) -> Vec<String> {
    let Some((scheme, authority)) = origin.split_once("://") else {
        return Vec::new();
    };
    let (host, port_suffix) = split_origin_authority(authority);
    let bare = host.trim_matches(|ch| ch == '[' || ch == ']');
    if !matches!(bare, "localhost" | "127.0.0.1" | "::1") {
        return Vec::new();
    }
    ["localhost", "127.0.0.1", "[::1]"]
        .into_iter()
        .filter(|alias| *alias != host)
        .map(|alias| format!("{scheme}://{alias}{port_suffix}"))
        .collect()
}

fn split_origin_authority(authority: &str) -> (String, String) {
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some((host, rest)) = rest.split_once(']') {
            return (format!("[{host}]"), rest.to_string());
        }
    }
    if let Some((host, port)) = authority.rsplit_once(':') {
        if !port.is_empty() && port.chars().all(|ch| ch.is_ascii_digit()) {
            return (host.to_string(), format!(":{port}"));
        }
    }
    (authority.to_string(), String::new())
}

fn has_configured_origin_policy(origins: &[String]) -> bool {
    origins.iter().any(|origin| !origin.trim().is_empty())
}

fn uses_wildcard_origin_policy(origins: &[String]) -> bool {
    origins.iter().any(|origin| origin.trim() == "*")
}

fn ensure_non_zero_u16(value: u16, field_name: &str) -> anyhow::Result<()> {
    if value == 0 {
        return Err(anyhow::anyhow!("{field_name} cannot be 0"));
    }
    Ok(())
}

fn ensure_non_zero_usize(value: usize, field_name: &str) -> anyhow::Result<()> {
    if value == 0 {
        return Err(anyhow::anyhow!("{field_name} cannot be 0"));
    }
    Ok(())
}

fn ensure_positive_i64(value: i64, field_name: &str) -> anyhow::Result<()> {
    if value <= 0 {
        return Err(anyhow::anyhow!("{field_name} must be greater than 0"));
    }
    Ok(())
}

fn ensure_valid_choice(value: &str, valid_values: &[&str], field_name: &str) -> anyhow::Result<()> {
    if valid_values.contains(&value) {
        return Ok(());
    }

    Err(anyhow::anyhow!(
        "Invalid {field_name} '{value}'. Must be one of: {}",
        valid_values.join(", ")
    ))
}

fn validate_public_origin(config: &ServerConfig) -> anyhow::Result<()> {
    if let Some(public_origin) = config
        .server
        .public_origin
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let valid_scheme =
            public_origin.starts_with("http://") || public_origin.starts_with("https://");
        if !valid_scheme {
            return Err(anyhow::anyhow!(
                "server.public_origin must start with http:// or https://"
            ));
        }
    }

    Ok(())
}

fn validate_logging(config: &ServerConfig) -> anyhow::Result<()> {
    const VALID_LEVELS: &[&str] = &["error", "warn", "info", "debug", "trace"];
    const VALID_FORMATS: &[&str] = &["compact", "pretty", "json"];

    ensure_valid_choice(&config.logging.level, VALID_LEVELS, "log level")?;
    ensure_valid_choice(&config.logging.format, VALID_FORMATS, "log format")?;

    for (target, level) in &config.logging.targets {
        if !VALID_LEVELS.contains(&level.as_str()) {
            return Err(anyhow::anyhow!(
                "Invalid log level '{}' for target '{}'. Must be one of: {}",
                level,
                target,
                VALID_LEVELS.join(", ")
            ));
        }
    }

    Ok(())
}

fn validate_limits(config: &ServerConfig) -> anyhow::Result<()> {
    ensure_non_zero_usize(config.limits.max_query_limit, "max_query_limit")?;

    if config.limits.default_query_limit > config.limits.max_query_limit {
        return Err(anyhow::anyhow!(
            "default_query_limit ({}) cannot exceed max_query_limit ({})",
            config.limits.default_query_limit,
            config.limits.max_query_limit
        ));
    }

    Ok(())
}

fn validate_topics(config: &ServerConfig) -> anyhow::Result<()> {
    ensure_positive_i64(
        config.topics.default_retention_seconds,
        "topics.default_retention_seconds",
    )?;
    ensure_positive_i64(
        config.topics.default_retention_max_bytes,
        "topics.default_retention_max_bytes",
    )?;
    ensure_non_zero_usize(config.topics.retention_batch_size, "topics.retention_batch_size")?;
    Ok(())
}

fn validate_jobs(config: &ServerConfig) -> anyhow::Result<()> {
    if config.jobs.history_cleanup_interval_seconds > 0 && config.jobs.history_retention_days <= 0 {
        return Err(anyhow::anyhow!(
            "jobs.history_retention_days must be greater than 0 when \
             jobs.history_cleanup_interval_seconds is enabled"
        ));
    }
    Ok(())
}

fn validate_postgres_wire(config: &ServerConfig) -> anyhow::Result<()> {
    if !config.postgres_wire.proxy_protocol {
        return Ok(());
    }

    let networks = parse_trusted_proxy_entries(&config.postgres_wire.trusted_proxy_ranges)
        .map_err(|error| {
            anyhow::anyhow!("Invalid postgres_wire.trusted_proxy_ranges configuration: {}", error)
        })?;
    if networks.is_empty() {
        return Err(anyhow::anyhow!(
            "postgres_wire.proxy_protocol requires postgres_wire.trusted_proxy_ranges"
        ));
    }
    Ok(())
}

fn validate_security(config: &ServerConfig) -> anyhow::Result<()> {
    parse_trusted_proxy_entries(&config.security.trusted_proxy_ranges).map_err(|error| {
        anyhow::anyhow!("Invalid security.trusted_proxy_ranges configuration: {}", error)
    })?;

    if is_non_local_http_exposure(config)
        && !has_configured_origin_policy(&config.security.cors.allowed_origins)
    {
        return Err(anyhow::anyhow!(
            "Non-localhost HTTP exposure requires security.cors.allowed_origins to be configured \
             (empty is not allowed)"
        ));
    }

    Ok(())
}

fn validate_cluster_tls(config: &ServerConfig) -> anyhow::Result<()> {
    config
        .rpc_tls
        .validate()
        .map_err(|error| anyhow::anyhow!("Invalid rpc_tls configuration: {}", error))?;

    if let Some(cluster) = &config.cluster {
        cluster
            .validate()
            .map_err(|error| anyhow::anyhow!("Invalid cluster configuration: {}", error))?;

        if cluster_uses_non_local_rpc_networking(cluster) {
            if !config.rpc_tls.enabled {
                return Err(anyhow::anyhow!(
                    "Non-localhost cluster RPC networking requires rpc_tls.enabled = true"
                ));
            }
            if !config.rpc_tls.require_client_cert {
                return Err(anyhow::anyhow!(
                    "Non-localhost cluster RPC networking requires rpc_tls.require_client_cert = true"
                ));
            }
        }
    }

    Ok(())
}

fn reject_legacy_oauth_config(content: &str) -> anyhow::Result<()> {
    let Ok(value) = toml::from_str::<toml::Value>(content) else {
        return Ok(());
    };

    if value.get("oauth").is_some() {
        return Err(anyhow::anyhow!(
            "legacy [oauth] and [oauth.providers.*] configuration is no longer supported; use \
             [auth.oidc] for the single external OpenID Connect provider and [auth.local] for \
             username/password login"
        ));
    }

    Ok(())
}

fn validate_auth(config: &ServerConfig) -> anyhow::Result<()> {
    let oidc = &config.auth.oidc;
    if !oidc.enabled {
        return Ok(());
    }

    if oidc.mapped_user_ids && oidc.auto_provision {
        anyhow::bail!("auth.oidc.mapped_user_ids requires auto_provision = false");
    }
    let issuer = oidc.issuer_str().ok_or_else(|| {
        anyhow::anyhow!("auth.oidc.issuer is required when auth.oidc.enabled = true")
    })?;
    if !(issuer.starts_with("http://") || issuer.starts_with("https://")) {
        return Err(anyhow::anyhow!("auth.oidc.issuer must start with http:// or https://"));
    }

    oidc.client_id_str().ok_or_else(|| {
        anyhow::anyhow!("auth.oidc.client_id is required when auth.oidc.enabled = true")
    })?;

    for (url, client) in &oidc.additional_issuers {
        if !oidc.mapped_user_ids
            || url == issuer
            || url.trim() != url
            || !(url.starts_with("https://") || url.starts_with("http://127.0.0.1:"))
            || client.trim().is_empty()
            || client.trim() != client
            || !config.auth.jwt_trusted_issuers.split(',').any(|i| i.trim() == url)
        {
            anyhow::bail!(
                "additional_issuers requires mapped mode, distinct trusted issuers and client IDs"
            );
        }
    }

    if oidc.scopes.iter().all(|scope| scope.trim() != "openid") {
        return Err(anyhow::anyhow!("auth.oidc.scopes must include the 'openid' scope"));
    }

    if let Some(endpoint) = oidc.device_authorization_endpoint.as_deref() {
        let endpoint = endpoint.trim();
        if !endpoint.is_empty()
            && !(endpoint.starts_with("http://") || endpoint.starts_with("https://"))
        {
            return Err(anyhow::anyhow!(
                "auth.oidc.device_authorization_endpoint must start with http:// or https://"
            ));
        }
    }

    Ok(())
}

fn is_non_local_http_exposure(config: &ServerConfig) -> bool {
    if !is_localhost_host(&config.server.host) {
        return true;
    }

    config
        .server
        .configured_public_origin()
        .is_some_and(|origin| !endpoint_is_localhost(&origin))
}

fn cluster_uses_non_local_rpc_networking(cluster: &super::cluster::ClusterConfig) -> bool {
    !endpoint_is_localhost(&cluster.rpc_addr)
        || cluster.peers.iter().any(|peer| !endpoint_is_localhost(&peer.rpc_addr))
}

impl ServerConfig {
    /// Load configuration from a TOML file
    ///
    /// Note: Environment overrides are applied separately via `apply_env_overrides()`.
    pub fn from_file<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path.as_ref())
            .map_err(|e| anyhow::anyhow!("Failed to read config file: {}", e))?;

        Self::from_toml_str(&content)
    }

    pub fn from_toml_str(content: &str) -> anyhow::Result<Self> {
        reject_legacy_oauth_config(content)?;

        let mut config: ServerConfig = toml::from_str(content)
            .map_err(|e| anyhow::anyhow!("Failed to parse config file: {}", e))?;

        config.finalize()?;

        Ok(config)
    }

    /// Normalize directory-like paths to absolute paths for consistent runtime behavior.
    ///
    /// This keeps semantics the same (relative paths remain relative to current working dir),
    /// but avoids each subsystem re-implementing path handling.
    fn normalize_paths(&mut self) {
        self.storage.data_path = normalize_dir_path(&self.storage.data_path);
        self.logging.logs_path = normalize_dir_path(&self.logging.logs_path);
    }

    /// Normalize local filesystem paths and validate configuration.
    ///
    /// Call this after applying environment overrides.
    pub fn finalize(&mut self) -> anyhow::Result<()> {
        self.apply_server_profile();
        // Normalize local filesystem paths (rocksdb/logs/storage/snapshots)
        self.normalize_paths();
        self.allow_configured_public_origin();

        self.validate()?;

        Ok(())
    }

    /// Apply resource caps for the configured [`ServerProfile`].
    ///
    /// `standard` leaves all values as configured. `micro` tightens threads,
    /// RocksDB buffers, DataFusion memory, caches, and procedure runtime caps so
    /// many micro instances can share a single host with minimal RSS.
    fn apply_server_profile(&mut self) {
        if !self.server.profile.is_micro() {
            return;
        }

        const MIB: usize = 1024 * 1024;

        // Single HTTP worker + single Tokio worker keeps idle thread count and per-thread
        // allocator arenas minimal. Respect explicit small values (1..=2).
        self.server.workers = if self.server.workers == 0 {
            1
        } else {
            self.server.workers.min(2)
        };
        self.performance.tokio_worker_threads = if self.performance.tokio_worker_threads == 0 {
            1
        } else {
            self.performance.tokio_worker_threads.min(2)
        };
        self.performance.worker_max_blocking_threads =
            if self.performance.worker_max_blocking_threads == 0 {
                8
            } else {
                self.performance.worker_max_blocking_threads.min(8)
            };
        self.performance.max_connections = self.performance.max_connections.min(512);
        self.performance.backlog = self.performance.backlog.min(512);

        // Micro RocksDB profile: 512 KiB shared block cache, 16-64 KiB memtables, 1 bg job.
        if matches!(self.storage.rocksdb.memory_mode, super::types::RocksDbMemoryMode::Compact) {
            self.storage.rocksdb.memory_mode = super::types::RocksDbMemoryMode::Micro;
        }
        if matches!(self.storage.rocksdb.memory_mode, super::types::RocksDbMemoryMode::Micro) {
            self.storage.rocksdb.apply_micro_caps();
        }

        // Tight DataFusion operator pool and low parallelism.
        self.datafusion.memory_limit = self.datafusion.memory_limit.min(16 * MIB);
        self.datafusion.query_parallelism = 1;
        self.datafusion.max_partitions = 1;
        self.datafusion.batch_size = self.datafusion.batch_size.min(512);

        // Shrink in-memory caches and transaction staging buffers.
        self.manifest_cache.max_entries = self.manifest_cache.max_entries.min(64);
        self.execution.sql_plan_cache_max_entries =
            self.execution.sql_plan_cache_max_entries.min(32);
        self.execution.sql_plan_cache_ttl_seconds =
            self.execution.sql_plan_cache_ttl_seconds.min(300);
        self.rate_limit.cache_max_entries = self.rate_limit.cache_max_entries.min(128);
        self.rate_limit.cache_ttl_seconds = self.rate_limit.cache_ttl_seconds.min(180);
        self.max_transaction_buffer_bytes = self.max_transaction_buffer_bytes.min(8 * MIB);

        // Low background job concurrency and tighter V8 isolate budgets.
        self.jobs.max_concurrent = self.jobs.max_concurrent.clamp(1, 2);
        let rt = &mut self.functions.runtime;
        rt.workers = if rt.workers == 0 {
            1
        } else {
            rt.workers.min(1)
        };
        rt.max_active = rt.max_active.clamp(1, 2);
        rt.max_queued = rt.max_queued.min(16);
        rt.heap_soft_mb = rt.heap_soft_mb.clamp(4, 8);
        rt.heap_hard_mb = rt.heap_hard_mb.clamp(rt.heap_soft_mb, 32);
        rt.max_memory_mb =
            rt.max_memory_mb.min(64).max(rt.max_active.saturating_mul(rt.heap_hard_mb));
        rt.max_idle_per_lane = rt.max_idle_per_lane.min(1);
        rt.idle_ttl_secs = rt.idle_ttl_secs.min(10);
    }

    /// The Admin UI is served from `public_origin`, so that browser origin must be allowed
    /// for CORS and the WebSocket upgrade. Extra application origins stay in the explicit list.
    fn allow_configured_public_origin(&mut self) {
        if uses_wildcard_origin_policy(&self.security.cors.allowed_origins) {
            return;
        }
        let Some(public_origin) = self.server.configured_public_origin() else {
            return;
        };
        let Some(origin) = browser_origin(&public_origin) else {
            return;
        };
        for candidate in std::iter::once(origin.clone()).chain(loopback_origin_aliases(&origin)) {
            if self.security.cors.allowed_origins.iter().any(|allowed| allowed == &candidate) {
                continue;
            }
            self.security.cors.allowed_origins.push(candidate);
        }
    }

    /// Returns true when startup should emit a security warning because the
    /// server is reachable from non-localhost clients while CORS is configured
    /// to accept any browser origin.
    pub fn should_warn_on_non_local_http_wildcard_cors(&self) -> bool {
        is_non_local_http_exposure(self)
            && uses_wildcard_origin_policy(&self.security.cors.allowed_origins)
    }

    /// Validate configuration settings
    pub fn validate(&self) -> anyhow::Result<()> {
        ensure_non_zero_u16(self.server.port, "Server port")?;
        validate_public_origin(self)?;
        validate_logging(self)?;
        validate_limits(self)?;
        validate_topics(self)?;
        validate_jobs(self)?;
        validate_auth(self)?;
        validate_security(self)?;
        validate_postgres_wire(self)?;
        validate_cluster_tls(self)?;
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::field_reassign_with_default)]
mod tests {
    use super::{
        super::cluster::{ClusterConfig, PeerConfig},
        *,
    };

    fn local_cluster_config() -> ClusterConfig {
        ClusterConfig {
            cluster_id: "test-cluster".to_string(),
            node_id: 1,
            rpc_addr: "127.0.0.1:2910".to_string(),
            api_addr: "127.0.0.1:2900".to_string(),
            peers: vec![PeerConfig {
                node_id: 2,
                rpc_addr: "127.0.0.2:2910".to_string(),
                api_addr: "127.0.0.2:2900".to_string(),
                rpc_server_name: None,
            }],
            user_shards: 8,
            shared_shards: 1,
            heartbeat_interval_ms: 250,
            election_timeout_ms: (500, 1000),
            snapshot_policy: "LogsSinceLast(1000)".to_string(),
            max_snapshots_to_keep: 3,
            replication_timeout_ms: 5000,
            reconnect_interval_ms: 3000,
            peer_wait_max_retries: None,
            peer_wait_initial_delay_ms: None,
            peer_wait_max_delay_ms: None,
        }
    }

    #[test]
    fn test_default_config_is_valid() {
        let config = ServerConfig::default();
        assert!(config.validate().is_ok());
        assert_eq!(config.jobs.history_cleanup_interval_seconds, 3600);
        assert_eq!(config.jobs.history_retention_days, 7);
        assert_eq!(config.jobs.max_runtime_seconds, 1800);
    }

    #[test]
    fn test_jobs_history_cleanup_can_be_disabled() {
        let mut config = ServerConfig::default();
        config.jobs.history_cleanup_interval_seconds = 0;
        config.jobs.history_retention_days = 0;
        config
            .validate()
            .expect("disabled history cleanup should not require retention days");
    }

    #[test]
    fn test_jobs_history_retention_required_when_enabled() {
        let mut config = ServerConfig::default();
        config.jobs.history_cleanup_interval_seconds = 3600;
        config.jobs.history_retention_days = 0;
        let err = config.validate().expect_err("enabled history cleanup requires retention days");
        assert!(err.to_string().contains("history_retention_days"));
    }

    #[test]
    fn test_auth_local_and_oidc_parse() {
        let auth: super::super::types::AuthSettings = toml::from_str(
            r#"
            [local]
            enabled = false

            [oidc]
            enabled = true
            display_name = "Dex"
            issuer = "http://127.0.0.1:5556/dex"
            client_id = "kalamdb"
            scopes = ["openid", "email"]
            device_authorization_endpoint = "http://127.0.0.1:5556/dex/device/code"
            broker_device_flow_enabled = true
            auto_provision = true
            default_role = "dba"
            "#,
        )
        .expect("auth settings should parse");

        assert!(!auth.local.enabled);
        assert!(auth.oidc.enabled);
        assert_eq!(auth.oidc.display_name, "Dex");
        assert_eq!(auth.oidc.issuer_str(), Some("http://127.0.0.1:5556/dex"));
        assert_eq!(auth.oidc.client_id_str(), Some("kalamdb"));
        assert!(auth.oidc.broker_device_flow_enabled);

        let config = ServerConfig {
            auth,
            ..Default::default()
        };
        config.validate().expect("unified auth config should validate");
    }

    #[test]
    fn mapped_oidc_rejects_automatic_provisioning() {
        let mut config = ServerConfig::default();
        let oidc = &mut config.auth.oidc;
        assert!(!oidc.mapped_user_ids);
        oidc.enabled = true;
        oidc.issuer = Some("https://securetoken.google.com/masky-test".into());
        oidc.client_id = Some("masky-test".into());
        oidc.mapped_user_ids = true;
        oidc.auto_provision = true;
        assert!(config.validate().unwrap_err().to_string().contains("auto_provision"));
        config.auth.oidc.auto_provision = false;
        config.validate().unwrap();
    }

    #[test]
    fn test_auth_oidc_requires_issuer_and_client_id_when_enabled() {
        let mut config = ServerConfig::default();
        config.auth.oidc.enabled = true;

        let err = config.validate().expect_err("missing issuer should be rejected");
        assert!(err.to_string().contains("auth.oidc.issuer"));

        config.auth.oidc.issuer = Some("https://idp.example.com".to_string());
        let err = config.validate().expect_err("missing client id should be rejected");
        assert!(err.to_string().contains("auth.oidc.client_id"));
    }

    #[test]
    fn test_legacy_oauth_config_is_rejected() {
        let mut value = toml::Value::try_from(ServerConfig::default()).unwrap();
        value.as_table_mut().unwrap().insert(
            "oauth".to_string(),
            toml::Value::Table(toml::map::Map::from_iter([(
                "enabled".to_string(),
                toml::Value::Boolean(true),
            )])),
        );
        let content = toml::to_string(&value).unwrap();

        let err = ServerConfig::from_toml_str(&content)
            .expect_err("legacy oauth config should be rejected");
        assert!(err.to_string().contains("legacy [oauth]"));
        assert!(err.to_string().contains("[auth.oidc]"));
    }

    #[test]
    fn omitted_jwt_secret_defaults_to_auto() {
        let mut value = toml::Value::try_from(ServerConfig::default()).expect("serialize default");
        value
            .get_mut("auth")
            .and_then(toml::Value::as_table_mut)
            .expect("auth table")
            .remove("jwt_secret");

        let config: ServerConfig = value.try_into().expect("deserialize without jwt_secret");
        assert_eq!(config.auth.jwt_secret, "auto");
    }

    #[test]
    fn test_server_example_config_stays_in_sync() {
        let example = include_str!("../../../../server.example.toml");

        let mut config: ServerConfig = toml::from_str(example).expect("parse server.example.toml");
        config.finalize().expect("validate server.example.toml");

        for required_snippet in [
            "transaction_timeout_secs",
            "max_transaction_buffer_bytes",
            "[files]",
            "[topics]",
            "visibility_timeout_secs",
            "default_retention_seconds",
            "default_retention_max_bytes",
            "retention_check_interval_seconds",
            "retention_batch_size",
            "jwt_secret = \"auto\"",
        ] {
            assert!(
                example.contains(required_snippet),
                "server.example.toml should include {required_snippet}"
            );
        }

        for stale_snippet in [
            "disable_common_password_check",
            "auto_create_users_from_provider",
            "min_replication_nodes",
            "snapshot_threshold",
            "[user_management]",
            "[retention]",
            "api_version",
            "allow_private_network",
            "max_request_body_size",
            "handler_timeout_seconds",
        ] {
            assert!(
                !example.contains(stale_snippet),
                "server.example.toml should not mention stale key {stale_snippet}"
            );
        }
    }

    #[test]
    fn removed_config_keys_are_ignored() {
        let mut value = toml::Value::try_from(ServerConfig::default()).unwrap();
        let root = value.as_table_mut().unwrap();
        root["server"]
            .as_table_mut()
            .unwrap()
            .insert("api_version".to_string(), toml::Value::String("v9".to_string()));
        root.insert(
            "retention".to_string(),
            toml::Value::Table(toml::map::Map::from_iter([(
                "enable_dba_stats".to_string(),
                toml::Value::Boolean(true),
            )])),
        );
        root.insert(
            "user_management".to_string(),
            toml::Value::Table(toml::map::Map::from_iter([(
                "deletion_grace_period_days".to_string(),
                toml::Value::Integer(1),
            )])),
        );

        let mut config: ServerConfig =
            toml::from_str(&toml::to_string(&value).unwrap()).expect("legacy keys should parse");
        config.finalize().expect("legacy keys should still validate");
        assert_eq!(config.server.port, 2900);
    }

    #[test]
    fn test_invalid_port() {
        let mut config = ServerConfig::default();
        config.server.port = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_effective_public_origin_uses_localhost_fallback() {
        let mut config = ServerConfig::default();
        config.server.port = 3900;

        assert_eq!(config.server.effective_public_origin(), "http://localhost:3900");

        config.server.public_origin = Some("https://db.example.com/".to_string());

        assert_eq!(config.server.effective_public_origin(), "https://db.example.com");
    }

    #[test]
    fn test_admin_ui_urls_use_public_and_local_origins() {
        let mut config = ServerConfig::default();
        config.server.port = 2900;
        config.server.host = "0.0.0.0".to_string();

        assert_eq!(config.server.admin_ui_url(), "http://localhost:2900/ui");
        assert_eq!(config.server.local_admin_ui_url(), "http://localhost:2900/ui");

        config.server.host = "127.0.0.1".to_string();
        config.server.public_origin = Some("https://db.example.com/".to_string());

        assert_eq!(config.server.admin_ui_url(), "https://db.example.com/ui");
        assert_eq!(config.server.local_admin_ui_url(), "http://localhost:2900/ui");
    }

    #[test]
    fn test_configured_public_origin_treats_blank_as_unset() {
        let mut config = ServerConfig::default();

        config.server.public_origin = Some("   ".to_string());

        assert_eq!(config.server.configured_public_origin(), None);

        config.server.public_origin = Some("https://db.example.com/".to_string());

        assert_eq!(
            config.server.configured_public_origin().as_deref(),
            Some("https://db.example.com")
        );
    }

    #[test]
    fn test_invalid_log_level() {
        let mut config = ServerConfig::default();
        config.logging.level = "invalid".to_string();
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_invalid_trusted_proxy_ranges() {
        let mut config = ServerConfig::default();
        config.security.trusted_proxy_ranges = vec!["nope".to_string()];
        assert!(config.validate().is_err());
    }

    #[test]
    fn test_finalize_appends_public_origin_for_browser_clients() {
        let mut config = ServerConfig::default();
        config.server.host = "0.0.0.0".to_string();
        config.server.public_origin =
            Some("https://user:secret@db.example.com:443/ui/".to_string());
        config.security.cors.allowed_origins = vec!["http://localhost:2900".to_string()];

        config.finalize().expect("public origin should satisfy the browser allowlist");

        assert_eq!(
            config.security.cors.allowed_origins,
            vec![
                "http://localhost:2900".to_string(),
                "https://db.example.com".to_string()
            ]
        );
    }

    #[test]
    fn test_finalize_allows_every_loopback_origin_for_local_admin_ui() {
        let mut config = ServerConfig::default();
        config.server.public_origin = Some("http://localhost:2900".to_string());

        config.finalize().expect("local public origin should be allowed");

        assert_eq!(
            config.security.cors.allowed_origins,
            vec![
                "http://localhost:2900".to_string(),
                "http://127.0.0.1:2900".to_string(),
                "http://[::1]:2900".to_string(),
            ]
        );
    }

    #[test]
    fn test_finalize_keeps_non_default_public_origin_port() {
        let mut config = ServerConfig::default();
        config.server.public_origin = Some("https://[2001:db8::1]:8443/ui".to_string());

        config.finalize().expect("ipv6 public origin should be allowed");

        assert_eq!(
            config.security.cors.allowed_origins,
            vec!["https://[2001:db8::1]:8443".to_string()]
        );
    }

    #[test]
    fn test_finalize_leaves_wildcard_origins_unchanged() {
        let mut config = ServerConfig::default();
        config.server.public_origin = Some("https://db.example.com".to_string());
        config.security.cors.allowed_origins = vec!["*".to_string()];

        config.finalize().expect("wildcard policy should stay intact");

        assert_eq!(config.security.cors.allowed_origins, vec!["*".to_string()]);
    }

    #[test]
    fn test_invalid_public_origin_scheme() {
        let mut config = ServerConfig::default();
        config.server.public_origin = Some("db.example.com".to_string());

        assert!(config.validate().is_err());
    }

    #[test]
    fn test_non_localhost_bind_requires_configured_browser_origins() {
        let mut config = ServerConfig::default();
        config.server.host = "0.0.0.0".to_string();

        let err = config
            .validate()
            .expect_err("non-localhost bind should require configured origins");
        assert!(err.to_string().contains("configured"));
    }

    #[test]
    fn test_non_localhost_bind_allows_wildcard_browser_origins_with_warning() {
        let mut config = ServerConfig::default();
        config.server.host = "0.0.0.0".to_string();
        config.security.cors.allowed_origins = vec!["*".to_string()];

        assert!(config.validate().is_ok());
        assert!(config.should_warn_on_non_local_http_wildcard_cors());
    }

    #[test]
    fn test_non_localhost_bind_allows_explicit_browser_origins() {
        let mut config = ServerConfig::default();
        config.server.host = "0.0.0.0".to_string();
        config.security.cors.allowed_origins = vec![
            "http://localhost:2900".to_string(),
            "http://127.0.0.1:2900".to_string(),
        ];

        assert!(config.validate().is_ok());
        assert!(!config.should_warn_on_non_local_http_wildcard_cors());
    }

    #[test]
    fn test_localhost_bind_does_not_warn_on_wildcard_browser_origins() {
        let mut config = ServerConfig::default();
        config.security.cors.allowed_origins = vec!["*".to_string()];

        assert!(config.validate().is_ok());
        assert!(!config.should_warn_on_non_local_http_wildcard_cors());
    }

    #[test]
    fn test_external_cluster_requires_rpc_tls() {
        let mut config = ServerConfig::default();
        config.cluster = Some(ClusterConfig {
            rpc_addr: "10.0.0.1:2910".to_string(),
            api_addr: "http://10.0.0.1:2900".to_string(),
            peers: vec![PeerConfig {
                node_id: 2,
                rpc_addr: "10.0.0.2:2910".to_string(),
                api_addr: "http://10.0.0.2:2900".to_string(),
                rpc_server_name: None,
            }],
            ..local_cluster_config()
        });

        let err = config.validate().expect_err("external cluster should require rpc_tls");
        assert!(err.to_string().contains("rpc_tls.enabled = true"));
    }

    #[test]
    fn test_external_peerless_cluster_requires_rpc_tls() {
        let mut config = ServerConfig::default();
        config.cluster = Some(ClusterConfig {
            rpc_addr: "0.0.0.0:2910".to_string(),
            peers: Vec::new(),
            ..local_cluster_config()
        });

        let err = config.validate().expect_err("external peerless cluster should require rpc_tls");
        assert!(err.to_string().contains("rpc_tls.enabled = true"));
    }

    #[test]
    fn test_external_cluster_requires_client_certificates() {
        let mut config = ServerConfig::default();
        config.cluster = Some(ClusterConfig {
            rpc_addr: "10.0.0.1:2910".to_string(),
            peers: Vec::new(),
            ..local_cluster_config()
        });
        config.rpc_tls.enabled = true;
        config.rpc_tls.ca_cert = Some("ca.pem".to_string());
        config.rpc_tls.server_cert = Some("node.pem".to_string());
        config.rpc_tls.server_key = Some("node.key".to_string());
        config.rpc_tls.require_client_cert = false;

        let err = config
            .validate()
            .expect_err("external cluster should require client certificates");
        assert!(err.to_string().contains("rpc_tls.require_client_cert = true"));
    }

    #[test]
    fn test_local_cluster_allows_disabled_rpc_tls() {
        let config = ServerConfig {
            cluster: Some(local_cluster_config()),
            ..Default::default()
        };

        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_enabled_rpc_tls_requires_material() {
        let mut config = ServerConfig::default();
        config.rpc_tls.enabled = true;

        let err = config.validate().expect_err("enabled rpc_tls without certs must be rejected");
        assert!(err.to_string().contains("ca_cert"));
    }
}
