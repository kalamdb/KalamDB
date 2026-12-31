use std::{collections::HashMap, fmt};

use serde::{Deserialize, Serialize};

use super::{defaults::*, table_import_limits::TableImportLimits};

/// Main server configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    pub server: ServerSettings,
    pub storage: StorageSettings,
    pub limits: LimitsSettings,
    pub logging: LoggingSettings,
    pub performance: PerformanceSettings,
    #[serde(default = "default_transaction_timeout_secs")]
    pub transaction_timeout_secs: u64,
    #[serde(default = "default_max_transaction_buffer_bytes")]
    pub max_transaction_buffer_bytes: usize,
    #[serde(default)]
    pub datafusion: DataFusionSettings,
    #[serde(default)]
    pub flush: FlushSettings,
    #[serde(default)]
    pub manifest_cache: ManifestCacheSettings,
    #[serde(default)]
    pub stream: StreamSettings,
    #[serde(default)]
    pub topics: TopicSettings,
    #[serde(default)]
    pub websocket: WebSocketSettings,
    #[serde(default)]
    pub postgres_wire: PostgresWireSettings,
    /// PostgreSQL extension gRPC bridge on the cluster RPC port.
    /// Off unless an external PostgreSQL extension still dials this node.
    #[serde(default)]
    pub pg_extension: PgExtensionSettings,
    #[serde(default)]
    pub functions: FunctionsSettings,
    #[serde(default)]
    pub rate_limit: RateLimitSettings,
    #[serde(default, alias = "authentication")]
    pub auth: AuthSettings,
    #[serde(default)]
    pub shutdown: ShutdownSettings,
    #[serde(default)]
    pub jobs: JobsSettings,
    #[serde(default)]
    pub execution: ExecutionSettings,
    #[serde(default)]
    pub security: SecuritySettings,
    #[serde(default)]
    pub files: FileUploadSettings,
    #[serde(default)]
    pub cluster: Option<super::cluster::ClusterConfig>,
    /// Unified TLS/mTLS configuration for the gRPC listener.
    /// Serves both cluster inter-node traffic and PG extension connections.
    /// When absent, falls back to `cluster.rpc_tls` for backward compatibility.
    #[serde(default)]
    pub rpc_tls: super::rpc_tls::RpcTlsConfig,
}

/// CORS configuration that maps directly to actix-cors options
/// See: https://docs.rs/actix-cors/latest/actix_cors/struct.Cors.html
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CorsSettings {
    /// Allowed origins. Use ["*"] for any origin, or specify exact origins.
    /// Example: ["https://app.example.com", "https://admin.example.com"]
    /// Empty list is treated like a wildcard at runtime, but startup validation
    /// rejects it for non-localhost HTTP exposure.
    #[serde(default)]
    pub allowed_origins: Vec<String>,

    /// Allowed HTTP methods. Default: ["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"]
    #[serde(default = "default_cors_methods")]
    pub allowed_methods: Vec<String>,

    /// Allowed HTTP headers. Use ["*"] for any header.
    /// Default: Authorization, Content-Type, Accept, Origin, X-Requested-With,
    /// plus the function-call headers `X-Kalam-Epoch`, `X-Kalam-Descriptor-Revision`,
    /// and `Idempotency-Key`.
    #[serde(default = "default_cors_headers")]
    pub allowed_headers: Vec<String>,

    /// Headers to expose to the browser. Default: []
    #[serde(default)]
    pub expose_headers: Vec<String>,

    /// Allow credentials (cookies, authorization headers). Default: false.
    /// Enable this only with an explicit origin allowlist.
    #[serde(default)]
    pub allow_credentials: bool,

    /// Preflight cache max age in seconds. Default: 3600 (1 hour)
    #[serde(default = "default_cors_max_age")]
    pub max_age: u64,
}

fn default_cors_methods() -> Vec<String> {
    vec![
        "GET".to_string(),
        "POST".to_string(),
        "PUT".to_string(),
        "DELETE".to_string(),
        "PATCH".to_string(),
        "OPTIONS".to_string(),
    ]
}

fn default_cors_headers() -> Vec<String> {
    vec![
        "Authorization".to_string(),
        "Content-Type".to_string(),
        "Accept".to_string(),
        "Origin".to_string(),
        "X-Requested-With".to_string(),
        "X-Kalam-Epoch".to_string(),
        "X-Kalam-Descriptor-Revision".to_string(),
        "Idempotency-Key".to_string(),
    ]
}

fn default_cors_max_age() -> u64 {
    3600 // 1 hour
}

impl Default for CorsSettings {
    fn default() -> Self {
        Self {
            // SECURITY: Keep the default empty so deployments must opt into
            // specific browser-origin behavior through config or env overrides.
            // The runtime treats an empty list as wildcard CORS, but startup
            // validation rejects that for non-localhost HTTP exposure.
            allowed_origins: Vec::new(),
            allowed_methods: default_cors_methods(),
            allowed_headers: default_cors_headers(),
            expose_headers: Vec::new(),
            // Credentialed CORS requires an explicit origin allowlist.
            allow_credentials: false,
            max_age: default_cors_max_age(),
        }
    }
}

/// Security settings for CORS, WebSocket, and request limits
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecuritySettings {
    #[serde(default)]
    pub table_import: TableImportLimits,

    /// Namespace to protected table names. SQL writes require service, DBA or system role.
    /// Unlisted user partitions keep the default client-write behavior.
    #[serde(default)]
    pub server_write_only: std::collections::BTreeMap<String, Vec<String>>,

    /// Versioned tables where non-admin clients must use current-state SYNC.
    /// Historical SUBSCRIBE frames (including old_values) can contain information
    /// withdrawn from the current row after a client went offline.
    #[serde(default)]
    pub sync_only: std::collections::BTreeMap<String, Vec<String>>,

    /// CORS configuration
    #[serde(default)]
    pub cors: CorsSettings,

    /// Direct peer IPs or CIDR ranges allowed to supply proxy headers such as
    /// X-Forwarded-For and X-Real-IP.
    #[serde(default)]
    pub trusted_proxy_ranges: Vec<String>,

    /// Maximum WebSocket message size in bytes (default: 1MB)
    #[serde(default = "default_max_ws_message_size")]
    pub max_ws_message_size: usize,

    /// Enable strict origin checking for WebSocket (reject requests with no Origin header)
    #[serde(default)]
    pub strict_ws_origin_check: bool,
}

impl Default for SecuritySettings {
    fn default() -> Self {
        Self {
            table_import: TableImportLimits::default(),
            server_write_only: Default::default(),
            sync_only: Default::default(),
            cors: CorsSettings::default(),
            trusted_proxy_ranges: Vec::new(),
            max_ws_message_size: default_max_ws_message_size(),
            strict_ws_origin_check: false,
        }
    }
}

/// File upload settings for FILE datatype
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileUploadSettings {
    /// Maximum file size in bytes (default: 25MB)
    #[serde(default = "default_file_max_size_bytes")]
    pub max_size_bytes: usize,

    /// Maximum number of files per upload request (default: 20)
    #[serde(default = "default_file_max_files_per_request")]
    pub max_files_per_request: usize,

    /// Maximum number of files per subfolder before rotation (default: 5000)
    #[serde(default = "default_file_max_files_per_folder")]
    pub max_files_per_folder: u32,

    /// Staging directory for temp file uploads (default: "./data/tmp")
    #[serde(default = "default_file_staging_path")]
    pub staging_path: String,

    /// Allowed MIME types for file uploads.
    /// Empty list = allow all types.
    /// Supports wildcards like "image/*" for all image types.
    /// Example: ["image/*", "application/pdf", "text/plain"]
    #[serde(default = "default_file_allowed_mime_types")]
    pub allowed_mime_types: Vec<String>,
}

impl Default for FileUploadSettings {
    fn default() -> Self {
        Self {
            max_size_bytes: default_file_max_size_bytes(),
            max_files_per_request: default_file_max_files_per_request(),
            max_files_per_folder: default_file_max_files_per_folder(),
            staging_path: default_file_staging_path(),
            allowed_mime_types: default_file_allowed_mime_types(),
        }
    }
}

/// Deployment resource profile.
///
/// - `standard` (default): balanced standalone/server defaults.
/// - `micro`: ultra-low-memory profile for high-density multi-instance hosting
///   (single HTTP/Tokio worker, micro RocksDB cache/memtables, tight DataFusion/cache/job caps).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerProfile {
    #[default]
    Standard,
    Micro,
}

impl ServerProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Micro => "micro",
        }
    }

    pub fn is_micro(self) -> bool {
        matches!(self, Self::Micro)
    }
}

impl std::fmt::Display for ServerProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ServerProfile {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "standard" | "default" => Ok(Self::Standard),
            "micro" => Ok(Self::Micro),
            other => {
                Err(format!("unsupported server profile '{other}'; expected 'standard' or 'micro'"))
            },
        }
    }
}

/// Server settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerSettings {
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub public_origin: Option<String>,
    /// Deployment resource profile (`standard` or `micro`).
    #[serde(default)]
    pub profile: ServerProfile,
    #[serde(default = "default_workers")]
    pub workers: usize,
    /// Enable HTTP/2 cleartext alongside HTTP/1.1 (default: true).
    /// When false, the server accepts only HTTP/1.1.
    #[serde(default = "default_enable_http2")]
    pub enable_http2: bool,
    /// Path to the Admin UI static files (e.g., "./ui/dist")
    /// When set, the server will serve the UI at /ui route
    /// Set to None/null to disable UI serving
    #[serde(default = "default_ui_path")]
    pub ui_path: Option<String>,
}

impl ServerSettings {
    pub fn configured_public_origin(&self) -> Option<String> {
        self.public_origin
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| value.trim_end_matches('/').to_string())
    }

    pub fn effective_public_origin(&self) -> String {
        self.configured_public_origin()
            .unwrap_or_else(|| format!("http://localhost:{}", self.port))
    }

    /// Hostname for browser access. Loopback binds use `localhost` so the page
    /// origin matches `public_origin` and the Admin UI WebSocket is accepted.
    pub fn local_access_host(&self) -> &str {
        match self.host.as_str() {
            "0.0.0.0" | "::" | "[::]" | "127.0.0.1" | "::1" | "[::1]" => "localhost",
            host => host,
        }
    }

    /// Admin UI URL for direct local access via the bound listen port.
    pub fn local_admin_ui_url(&self) -> String {
        format!("http://{}:{}/ui", self.local_access_host(), self.port)
    }

    /// Preferred Admin UI URL, using `public_origin` when configured.
    pub fn admin_ui_url(&self) -> String {
        format!("{}/ui", self.effective_public_origin())
    }
}

/// Storage settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageSettings {
    /// Base data directory for all KalamDB storage
    /// Default: "./data"
    /// Subdirectories are automatically created:
    /// - {data_path}/rocksdb - RocksDB hot storage
    /// - {data_path}/storage - Parquet cold storage
    /// - {data_path}/snapshots - Raft snapshots
    /// - {data_path}/functions - Function artifacts and per-procedure runtime logs
    #[serde(default = "default_data_path")]
    pub data_path: String,
    /// Template for shared table paths (placeholders: {namespace}, {tableName})
    #[serde(default = "default_shared_tables_template")]
    pub shared_tables_template: String,
    /// Template for user table paths (placeholders: {namespace}, {tableName}, {userId})
    #[serde(default = "default_user_tables_template")]
    pub user_tables_template: String,
    #[serde(default)]
    pub rocksdb: RocksDbSettings,
    /// Remote storage timeout settings (S3, GCS, Azure)
    #[serde(default)]
    pub remote_timeouts: RemoteStorageTimeouts,
    /// Parquet cold-segment write tuning (flush and compaction).
    #[serde(default)]
    pub parquet: ParquetWriteSettings,
}

/// Parquet writer settings for cold segment files.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ParquetWriteSettings {
    /// Enable content-defined chunking (CDC) for Parquet page boundaries.
    ///
    /// Improves deduplication and stable boundaries when segments are rewritten
    /// during compaction. Disables parallel column encoding in the Parquet writer.
    #[serde(default)]
    pub content_defined_chunking: bool,
}

impl StorageSettings {
    /// Get RocksDB directory path (data_path/rocksdb)
    pub fn rocksdb_dir(&self) -> std::path::PathBuf {
        let base = crate::file_helpers::normalize_dir_path(&self.data_path);
        crate::file_helpers::join_path(base, "rocksdb")
    }

    /// Get Parquet storage directory path (data_path/storage)
    pub fn storage_dir(&self) -> std::path::PathBuf {
        let base = crate::file_helpers::normalize_dir_path(&self.data_path);
        crate::file_helpers::join_path(base, "storage")
    }

    /// Get stream log directory path (data_path/streams)
    pub fn streams_dir(&self) -> std::path::PathBuf {
        let base = crate::file_helpers::normalize_dir_path(&self.data_path);
        crate::file_helpers::join_path(base, "streams")
    }

    /// Get Raft snapshots directory path (data_path/snapshots)
    pub fn resolved_snapshots_dir(&self) -> std::path::PathBuf {
        let base = crate::file_helpers::normalize_dir_path(&self.data_path);
        crate::file_helpers::join_path(base, "snapshots")
    }

    /// Get user exports directory path (data_path/exports)
    pub fn exports_dir(&self) -> std::path::PathBuf {
        let base = crate::file_helpers::normalize_dir_path(&self.data_path);
        crate::file_helpers::join_path(base, "exports")
    }

    /// Get functions root directory path (data_path/functions)
    pub fn functions_dir(&self) -> std::path::PathBuf {
        let base = crate::file_helpers::normalize_dir_path(&self.data_path);
        crate::file_helpers::join_path(base, "functions")
    }

    /// Get function artifact directory path (data_path/functions/artifacts)
    pub fn functions_artifacts_dir(&self) -> std::path::PathBuf {
        crate::file_helpers::join_path(self.functions_dir(), "artifacts")
    }

    /// Get function runtime directory path (data_path/functions/runtime)
    pub fn functions_runtime_dir(&self) -> std::path::PathBuf {
        crate::file_helpers::join_path(self.functions_dir(), "runtime")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RocksDbCfProfileSettings {
    /// Write buffer size per column family in bytes.
    pub write_buffer_size: usize,

    /// Maximum number of memtables RocksDB may keep per CF before stalling.
    pub max_write_buffers: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RocksDbCfProfilesSettings {
    /// System metadata tables and compatibility partitions.
    #[serde(default = "default_rocksdb_system_meta_profile")]
    pub system_meta: RocksDbCfProfileSettings,

    /// Secondary indexes for system tables.
    #[serde(default = "default_rocksdb_system_index_profile")]
    pub system_index: RocksDbCfProfileSettings,

    /// User/shared/stream data partitions and topic message payloads.
    #[serde(default = "default_rocksdb_hot_data_profile")]
    pub hot_data: RocksDbCfProfileSettings,

    /// PK and vector indexes on user-facing tables.
    #[serde(default = "default_rocksdb_hot_index_profile")]
    pub hot_index: RocksDbCfProfileSettings,

    /// Raft log/state partition.
    #[serde(default = "default_rocksdb_raft_profile")]
    pub raft: RocksDbCfProfileSettings,
}

impl Default for RocksDbCfProfileSettings {
    fn default() -> Self {
        default_rocksdb_hot_index_profile()
    }
}

impl Default for RocksDbCfProfilesSettings {
    fn default() -> Self {
        Self {
            system_meta: default_rocksdb_system_meta_profile(),
            system_index: default_rocksdb_system_index_profile(),
            hot_data: default_rocksdb_hot_data_profile(),
            hot_index: default_rocksdb_hot_index_profile(),
            raft: default_rocksdb_raft_profile(),
        }
    }
}

/// How RocksDB cache and memtables are sized.
///
/// `compact` (default) keeps a tiny resident budget for embedded and
/// low-traffic hosts. The other modes derive cache and write buffers from
/// host RAM at database open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RocksDbMemoryMode {
    /// Ultra-tiny cache (512 KB) and memtables (16–64 KB) for cloud free-tier micro instances.
    Micro,
    /// Tiny cache (2 MB) and hot memtable (128 KB). Product default.
    #[default]
    Compact,
    /// Modest RAM scaling, still clamped (cache ≤ 256 MB, hot memtable ≤ 64 MB).
    Auto,
    /// Cache ≈ RAM/32, hot memtable ≈ RAM/256.
    Balanced,
    /// Cache ≈ RAM/8, hot memtable ≥ 64 MB. Dedicated servers and bake-offs.
    Server,
    /// Cache ≈ RAM/3, hot memtable ≥ 128 MB. Most aggressive.
    Performance,
}

impl RocksDbMemoryMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Micro => "micro",
            Self::Compact => "compact",
            Self::Auto => "auto",
            Self::Balanced => "balanced",
            Self::Server => "server",
            Self::Performance => "performance",
        }
    }

    /// True when cache and memtables are derived from host RAM at open.
    pub fn scales_from_host_ram(self) -> bool {
        !matches!(self, Self::Micro | Self::Compact)
    }

    /// `(max_subcompactions, max_file_opening_threads)` for this profile.
    pub fn rocksdb_io_parallelism(self) -> (u32, i32) {
        match self {
            Self::Micro => (1, 1),
            Self::Compact => (1, 2),
            Self::Auto | Self::Balanced => (2, 8),
            Self::Server | Self::Performance => (4, 16),
        }
    }
}

impl std::str::FromStr for RocksDbMemoryMode {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "micro" => Ok(Self::Micro),
            "compact" => Ok(Self::Compact),
            "auto" => Ok(Self::Auto),
            "balanced" => Ok(Self::Balanced),
            "server" => Ok(Self::Server),
            "performance" => Ok(Self::Performance),
            other => Err(format!(
                "unsupported RocksDB memory_mode '{other}'; expected micro, compact, auto, \
                 balanced, server, or performance"
            )),
        }
    }
}

impl std::fmt::Display for RocksDbMemoryMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// RocksDB-specific settings (MEMORY OPTIMIZED DEFAULTS)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RocksDbSettings {
    /// Per-profile tuning for different categories of column families.
    #[serde(default)]
    pub cf_profiles: RocksDbCfProfilesSettings,

    /// `compact` (default) uses the configured tiny cache/memtables.
    /// `auto`, `balanced`, `server`, and `performance` replace cache and
    /// write-buffer sizes from host RAM at open.
    #[serde(default)]
    pub memory_mode: RocksDbMemoryMode,

    /// Block cache size for reads in bytes (default: 2MB, SHARED across all CFs).
    /// This cache is shared, so adding CFs does not multiply memory.
    #[serde(default = "default_rocksdb_block_cache_size")]
    pub block_cache_size: usize,

    /// Maximum number of background jobs (default: 4)
    #[serde(default = "default_rocksdb_max_background_jobs")]
    pub max_background_jobs: i32,

    /// Maximum number of open files RocksDB can keep open (default: 512)
    /// Set to -1 for unlimited. Lower values reduce memory usage but may impact performance.
    /// If you see "Too many open files" errors, increase your OS limits or reduce this value.
    #[serde(default = "default_rocksdb_max_open_files")]
    pub max_open_files: i32,

    /// Sync writes to WAL on each write (default: false for performance)
    /// When false, writes are buffered and synced periodically by OS.
    /// Setting to true guarantees durability but reduces write throughput 10-100x.
    /// Data is still safe with WAL enabled - only ~1 second of data could be lost on crash.
    #[serde(default = "default_rocksdb_sync_writes")]
    pub sync_writes: bool,

    /// Disable WAL for maximum write performance (default: false)
    /// WARNING: Setting to true means data loss on crash. Only for ephemeral/cacheable data.
    #[serde(default)]
    pub disable_wal: bool,

    /// Compact all column families on startup (default: false).
    /// Enabling this reduces SST file count at the cost of a longer startup.
    #[serde(default = "default_rocksdb_compact_on_startup")]
    pub compact_on_startup: bool,
}

impl Default for RocksDbSettings {
    fn default() -> Self {
        Self {
            cf_profiles: RocksDbCfProfilesSettings::default(),
            memory_mode: RocksDbMemoryMode::Compact,
            block_cache_size: default_rocksdb_block_cache_size(),
            max_background_jobs: default_rocksdb_max_background_jobs(),
            max_open_files: default_rocksdb_max_open_files(),
            sync_writes: default_rocksdb_sync_writes(),
            disable_wal: false,
            compact_on_startup: default_rocksdb_compact_on_startup(),
        }
    }
}

impl RocksDbSettings {
    /// Apply `memory_mode` using the host's total RAM.
    ///
    /// `compact` keeps the configured sizes; `micro` clamps to ultra-small limits
    /// for multi-instance cloud free tiers. Other modes derive cache and
    /// write buffers from `total_memory_bytes`.
    pub fn resolved_for_host_memory(&self, total_memory_bytes: Option<u64>) -> Self {
        if matches!(self.memory_mode, RocksDbMemoryMode::Micro) {
            let mut settings = self.clone();
            settings.apply_micro_caps();
            return settings;
        }
        if !self.memory_mode.scales_from_host_ram() {
            return self.clone();
        }
        self.scaled_for_ram(total_memory_bytes.unwrap_or(0))
    }

    /// Clamp RocksDB cache, memtable, file-handle, and background thread settings
    /// for ultra-low-RSS micro / cloud free-tier instances.
    pub fn apply_micro_caps(&mut self) {
        const KIB: usize = 1024;
        self.block_cache_size = self.block_cache_size.min(512 * KIB);
        self.max_background_jobs = self.max_background_jobs.clamp(1, 1);
        if self.max_open_files < 0 || self.max_open_files > 128 {
            self.max_open_files = 128;
        }
        self.cf_profiles.system_meta.write_buffer_size =
            self.cf_profiles.system_meta.write_buffer_size.min(16 * KIB);
        self.cf_profiles.system_meta.max_write_buffers =
            self.cf_profiles.system_meta.max_write_buffers.clamp(1, 2);
        self.cf_profiles.system_index.write_buffer_size =
            self.cf_profiles.system_index.write_buffer_size.min(16 * KIB);
        self.cf_profiles.system_index.max_write_buffers =
            self.cf_profiles.system_index.max_write_buffers.clamp(1, 2);
        self.cf_profiles.hot_data.write_buffer_size =
            self.cf_profiles.hot_data.write_buffer_size.min(32 * KIB);
        self.cf_profiles.hot_data.max_write_buffers =
            self.cf_profiles.hot_data.max_write_buffers.clamp(1, 2);
        self.cf_profiles.hot_index.write_buffer_size =
            self.cf_profiles.hot_index.write_buffer_size.min(16 * KIB);
        self.cf_profiles.hot_index.max_write_buffers =
            self.cf_profiles.hot_index.max_write_buffers.clamp(1, 2);
        self.cf_profiles.raft.write_buffer_size =
            self.cf_profiles.raft.write_buffer_size.min(64 * KIB);
        self.cf_profiles.raft.max_write_buffers =
            self.cf_profiles.raft.max_write_buffers.clamp(1, 2);
    }

    fn scaled_for_ram(&self, total_memory_bytes: u64) -> Self {
        let mut settings = self.clone();
        if total_memory_bytes == 0 {
            return settings;
        }

        const KIB: usize = 1024;
        const MIB: usize = 1024 * 1024;
        let ram = usize::try_from(total_memory_bytes).unwrap_or(usize::MAX);

        match self.memory_mode {
            RocksDbMemoryMode::Micro => {
                settings.apply_micro_caps();
            },
            RocksDbMemoryMode::Compact => {},
            RocksDbMemoryMode::Auto => {
                let hot_data = (ram / 512).clamp(128 * KIB, 64 * MIB);
                settings.block_cache_size = (ram / 64).clamp(2 * MIB, 256 * MIB);
                apply_relative_cf_write_buffers(
                    &mut settings,
                    hot_data,
                    64 * KIB,
                    32 * MIB,
                    256 * KIB,
                    32 * MIB,
                    32 * KIB,
                    8 * MIB,
                );
            },
            RocksDbMemoryMode::Balanced => {
                let hot_data = ram / 256;
                settings.block_cache_size = ram / 32;
                apply_relative_cf_write_buffers(
                    &mut settings,
                    hot_data,
                    64 * KIB,
                    usize::MAX,
                    256 * KIB,
                    usize::MAX,
                    32 * KIB,
                    usize::MAX,
                );
                bump_write_buffer_count(&mut settings.cf_profiles.hot_data, 3);
                bump_write_buffer_count(&mut settings.cf_profiles.hot_index, 3);
            },
            RocksDbMemoryMode::Server => {
                let hot_data = (ram / 128).clamp(64 * MIB, 256 * MIB);
                settings.block_cache_size = ram / 8;
                apply_relative_cf_write_buffers(
                    &mut settings,
                    hot_data,
                    32 * MIB,
                    128 * MIB,
                    32 * MIB,
                    128 * MIB,
                    4 * MIB,
                    32 * MIB,
                );
                bump_write_buffer_count(&mut settings.cf_profiles.hot_data, 4);
                bump_write_buffer_count(&mut settings.cf_profiles.hot_index, 4);
                bump_write_buffer_count(&mut settings.cf_profiles.system_meta, 3);
                bump_write_buffer_count(&mut settings.cf_profiles.system_index, 3);
                bump_write_buffer_count(&mut settings.cf_profiles.raft, 3);
            },
            RocksDbMemoryMode::Performance => {
                let hot_data = (ram / 64).clamp(128 * MIB, 512 * MIB);
                settings.block_cache_size = ram / 3;
                apply_relative_cf_write_buffers(
                    &mut settings,
                    hot_data,
                    64 * MIB,
                    256 * MIB,
                    64 * MIB,
                    256 * MIB,
                    8 * MIB,
                    64 * MIB,
                );
                bump_write_buffer_count(&mut settings.cf_profiles.hot_data, 4);
                bump_write_buffer_count(&mut settings.cf_profiles.hot_index, 4);
                bump_write_buffer_count(&mut settings.cf_profiles.system_meta, 3);
                bump_write_buffer_count(&mut settings.cf_profiles.system_index, 3);
                bump_write_buffer_count(&mut settings.cf_profiles.raft, 3);
            },
        }
        settings
    }
}

fn apply_relative_cf_write_buffers(
    settings: &mut RocksDbSettings,
    hot_data: usize,
    hot_index_min: usize,
    hot_index_max: usize,
    raft_min: usize,
    raft_max: usize,
    system_min: usize,
    system_max: usize,
) {
    settings.cf_profiles.hot_data.write_buffer_size = hot_data;
    settings.cf_profiles.hot_index.write_buffer_size =
        (hot_data / 2).clamp(hot_index_min, hot_index_max);
    settings.cf_profiles.raft.write_buffer_size = (hot_data / 2).clamp(raft_min, raft_max);
    settings.cf_profiles.system_meta.write_buffer_size =
        (hot_data / 16).clamp(system_min, system_max);
    settings.cf_profiles.system_index.write_buffer_size =
        (hot_data / 16).clamp(system_min, system_max);
}

fn bump_write_buffer_count(profile: &mut RocksDbCfProfileSettings, min: i32) {
    profile.max_write_buffers = profile.max_write_buffers.max(min);
}

#[cfg(test)]
mod rocksdb_memory_mode_tests {
    use super::*;

    #[test]
    fn compact_mode_keeps_tiny_defaults_even_on_large_hosts() {
        let settings = RocksDbSettings::default();
        assert_eq!(settings.memory_mode, RocksDbMemoryMode::Compact);
        let resolved = settings.resolved_for_host_memory(Some(16 * 1024 * 1024 * 1024));
        assert_eq!(resolved.block_cache_size, 2 * 1024 * 1024);
        assert_eq!(resolved.cf_profiles.system_meta.write_buffer_size, 32 * 1024);
        assert_eq!(resolved.cf_profiles.system_index.write_buffer_size, 32 * 1024);
        assert_eq!(resolved.cf_profiles.hot_data.write_buffer_size, 128 * 1024);
        assert_eq!(resolved.cf_profiles.hot_index.write_buffer_size, 64 * 1024);
        assert_eq!(resolved.cf_profiles.raft.write_buffer_size, 256 * 1024);
    }

    #[test]
    fn auto_mode_scales_from_host_ram_and_clamps() {
        let settings = RocksDbSettings {
            memory_mode: RocksDbMemoryMode::Auto,
            ..RocksDbSettings::default()
        };

        let eight_gib = settings.resolved_for_host_memory(Some(8 * 1024 * 1024 * 1024));
        assert_eq!(eight_gib.block_cache_size, 128 * 1024 * 1024);
        assert_eq!(eight_gib.cf_profiles.hot_data.write_buffer_size, 16 * 1024 * 1024);
        assert_eq!(eight_gib.cf_profiles.hot_index.write_buffer_size, 8 * 1024 * 1024);
        assert_eq!(eight_gib.cf_profiles.raft.write_buffer_size, 8 * 1024 * 1024);
        assert_eq!(eight_gib.cf_profiles.system_meta.write_buffer_size, 1024 * 1024);

        let tiny = settings.resolved_for_host_memory(Some(64 * 1024 * 1024));
        assert_eq!(tiny.block_cache_size, 2 * 1024 * 1024);
        assert_eq!(tiny.cf_profiles.hot_data.write_buffer_size, 128 * 1024);
        assert_eq!(tiny.cf_profiles.raft.write_buffer_size, 256 * 1024);

        let huge = settings.resolved_for_host_memory(Some(64 * 1024 * 1024 * 1024));
        assert_eq!(huge.block_cache_size, 256 * 1024 * 1024);
        assert_eq!(huge.cf_profiles.hot_data.write_buffer_size, 64 * 1024 * 1024);
        assert_eq!(huge.cf_profiles.hot_index.write_buffer_size, 32 * 1024 * 1024);
        assert_eq!(huge.cf_profiles.raft.write_buffer_size, 32 * 1024 * 1024);
        assert_eq!(huge.cf_profiles.system_meta.write_buffer_size, 4 * 1024 * 1024);
    }

    #[test]
    fn auto_mode_without_ram_keeps_compact_sizes() {
        let settings = RocksDbSettings {
            memory_mode: RocksDbMemoryMode::Auto,
            ..RocksDbSettings::default()
        };
        let resolved = settings.resolved_for_host_memory(None);
        assert_eq!(resolved.block_cache_size, 2 * 1024 * 1024);
        assert_eq!(resolved.cf_profiles.hot_data.write_buffer_size, 128 * 1024);
    }

    #[test]
    fn named_modes_parse_from_toml() {
        for (raw, expected) in [
            ("compact", RocksDbMemoryMode::Compact),
            ("auto", RocksDbMemoryMode::Auto),
            ("balanced", RocksDbMemoryMode::Balanced),
            ("server", RocksDbMemoryMode::Server),
            ("performance", RocksDbMemoryMode::Performance),
        ] {
            let parsed: RocksDbSettings =
                toml::from_str(&format!("memory_mode = \"{raw}\"")).unwrap();
            assert_eq!(parsed.memory_mode, expected);
        }
    }

    #[test]
    fn balanced_server_and_performance_scale_from_8_gib() {
        const EIGHT_GIB: u64 = 8 * 1024 * 1024 * 1024;
        const MIB: usize = 1024 * 1024;
        let ram = usize::try_from(EIGHT_GIB).unwrap();

        let balanced = RocksDbSettings {
            memory_mode: RocksDbMemoryMode::Balanced,
            ..RocksDbSettings::default()
        }
        .resolved_for_host_memory(Some(EIGHT_GIB));
        assert_eq!(balanced.block_cache_size, ram / 32);
        assert_eq!(balanced.cf_profiles.hot_data.write_buffer_size, ram / 256);
        assert_eq!(balanced.cf_profiles.hot_data.max_write_buffers, 3);

        let server = RocksDbSettings {
            memory_mode: RocksDbMemoryMode::Server,
            ..RocksDbSettings::default()
        }
        .resolved_for_host_memory(Some(EIGHT_GIB));
        assert_eq!(server.block_cache_size, ram / 8);
        assert_eq!(server.cf_profiles.hot_data.write_buffer_size, 64 * MIB);
        assert_eq!(server.cf_profiles.hot_data.max_write_buffers, 4);
        assert_eq!(server.cf_profiles.hot_index.max_write_buffers, 4);

        let performance = RocksDbSettings {
            memory_mode: RocksDbMemoryMode::Performance,
            ..RocksDbSettings::default()
        }
        .resolved_for_host_memory(Some(EIGHT_GIB));
        assert_eq!(performance.block_cache_size, ram / 3);
        assert_eq!(performance.cf_profiles.hot_data.write_buffer_size, 128 * MIB);
        assert_eq!(performance.cf_profiles.hot_data.max_write_buffers, 4);
    }

    #[test]
    fn server_mode_on_24_gib_matches_bakeoff_intent() {
        const TWENTY_FOUR_GIB: u64 = 24 * 1024 * 1024 * 1024;
        const MIB: usize = 1024 * 1024;
        let ram = usize::try_from(TWENTY_FOUR_GIB).unwrap();
        let server = RocksDbSettings {
            memory_mode: RocksDbMemoryMode::Server,
            ..RocksDbSettings::default()
        }
        .resolved_for_host_memory(Some(TWENTY_FOUR_GIB));
        assert_eq!(server.block_cache_size, ram / 8);
        assert_eq!(server.cf_profiles.hot_data.write_buffer_size, 192 * MIB);
    }
}

/// Remote storage timeout settings for S3, GCS, Azure backends
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteStorageTimeouts {
    /// Request timeout in seconds for remote storage operations (default: 60s)
    /// Applies to read, write, list, and delete operations
    #[serde(default = "default_remote_request_timeout")]
    pub request_timeout_secs: u64,

    /// Connect timeout in seconds for establishing connections (default: 10s)
    /// Lower than request timeout to fail fast on connection issues
    #[serde(default = "default_remote_connect_timeout")]
    pub connect_timeout_secs: u64,
}

impl Default for RemoteStorageTimeouts {
    fn default() -> Self {
        Self {
            request_timeout_secs: default_remote_request_timeout(),
            connect_timeout_secs: default_remote_connect_timeout(),
        }
    }
}

/// Limits settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LimitsSettings {
    #[serde(default = "default_max_query_limit")]
    pub max_query_limit: usize,
    #[serde(default = "default_query_limit")]
    pub default_query_limit: usize,
}

impl Default for LimitsSettings {
    fn default() -> Self {
        Self {
            max_query_limit: default_max_query_limit(),
            default_query_limit: default_query_limit(),
        }
    }
}

/// Logging settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingSettings {
    #[serde(default = "default_log_level")]
    pub level: String,
    /// Directory for all log files (default: "./logs")
    /// Used for app.log/server.log, slow.jsonl, and other log files
    #[serde(default = "default_logs_path")]
    pub logs_path: String,
    #[serde(default = "default_true")]
    pub log_to_console: bool,
    #[serde(default = "default_log_format")]
    pub format: String,
    /// Optional per-target log level overrides (e.g., datafusion="info", arrow="warn")
    /// Configure via a TOML table:
    /// [logging.targets]
    /// datafusion = "info"
    /// arrow = "warn"
    /// parquet = "warn"
    #[serde(default)]
    pub targets: HashMap<String, String>,
    /// Slow query logging threshold in milliseconds (default: 1200).
    /// Queries taking longer than this threshold are logged to slow.jsonl.
    #[serde(default = "default_slow_query_threshold_ms")]
    pub slow_query_threshold_ms: u64,
    /// OpenTelemetry OTLP export settings (Jaeger/Tempo/Collector)
    #[serde(default)]
    pub otlp: OtlpSettings,
}

/// OpenTelemetry OTLP trace export settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OtlpSettings {
    /// Enable OTLP trace exporting
    #[serde(default = "default_otlp_enabled")]
    pub enabled: bool,
    /// OTLP endpoint.
    /// - gRPC: "http://127.0.0.1:4317"
    /// - HTTP: "http://127.0.0.1:4318" ("/v1/traces" appended automatically)
    #[serde(default = "default_otlp_endpoint")]
    pub endpoint: String,
    /// Protocol: "grpc" or "http"
    #[serde(default = "default_otlp_protocol")]
    pub protocol: String,
    /// Service name shown in Jaeger
    #[serde(default = "default_otlp_service_name")]
    pub service_name: String,
    /// Export timeout in milliseconds
    #[serde(default = "default_otlp_timeout_ms")]
    pub timeout_ms: u64,
}

impl Default for OtlpSettings {
    fn default() -> Self {
        Self {
            enabled: default_otlp_enabled(),
            endpoint: default_otlp_endpoint(),
            protocol: default_otlp_protocol(),
            service_name: default_otlp_service_name(),
            timeout_ms: default_otlp_timeout_ms(),
        }
    }
}

/// Performance settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PerformanceSettings {
    #[serde(default = "default_keepalive_timeout")]
    pub keepalive_timeout: u64,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// Backlog size for pending connections (default: 4096).
    #[serde(default = "default_backlog")]
    pub backlog: u32,
    /// Number of tokio runtime worker threads (default: 0 = auto, uses num_cpus capped at 4)
    /// Lower values reduce idle RSS from thread stacks (~2MB per thread).
    /// Set to 0 for auto-detection, or an explicit count for Docker/constrained environments.
    #[serde(default)]
    pub tokio_worker_threads: usize,
    /// Max blocking threads for synchronous operations (default: 32).
    /// Applied to the outer Tokio runtime blocking pool and Actix worker blocking pools.
    /// Used for RocksDB, Parquet, and other synchronous operations.
    #[serde(default = "default_worker_max_blocking_threads")]
    pub worker_max_blocking_threads: usize,
    /// Client request timeout in seconds (default: 5)
    /// Time allowed for client to send complete request headers
    #[serde(default = "default_client_request_timeout")]
    pub client_request_timeout: u64,
    /// Client disconnect timeout in seconds (default: 2)
    /// Time allowed for graceful connection shutdown
    #[serde(default = "default_client_disconnect_timeout")]
    pub client_disconnect_timeout: u64,
}

impl Default for PerformanceSettings {
    fn default() -> Self {
        Self {
            keepalive_timeout: default_keepalive_timeout(),
            max_connections: default_max_connections(),
            backlog: default_backlog(),
            tokio_worker_threads: 0,
            worker_max_blocking_threads: default_worker_max_blocking_threads(),
            client_request_timeout: default_client_request_timeout(),
            client_disconnect_timeout: default_client_disconnect_timeout(),
        }
    }
}

impl Default for LoggingSettings {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            logs_path: default_logs_path(),
            log_to_console: default_true(),
            format: default_log_format(),
            targets: HashMap::new(),
            slow_query_threshold_ms: default_slow_query_threshold_ms(),
            otlp: OtlpSettings::default(),
        }
    }
}

/// DataFusion settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataFusionSettings {
    /// Memory limit for query execution in bytes (default: 32MB).
    #[serde(default = "default_datafusion_memory_limit")]
    pub memory_limit: usize,

    /// Parallel threads for query execution. `0` uses the host CPU count.
    /// Default: 2.
    #[serde(default = "default_datafusion_parallelism")]
    pub query_parallelism: usize,

    /// Maximum number of partitions per query (default: 4).
    #[serde(default = "default_datafusion_max_partitions")]
    pub max_partitions: usize,

    /// Batch size for record processing (default: 1024).
    #[serde(default = "default_datafusion_batch_size")]
    pub batch_size: usize,
}

/// Background flush scheduler settings. Per-table flush policy is set on the table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushSettings {
    /// Batch size for flush operations (default: 10000 rows)
    /// Controls how many rows are loaded into memory at once during flush
    /// Lower values reduce memory usage but may increase flush duration
    #[serde(default = "default_flush_batch_size")]
    pub flush_batch_size: usize,

    /// How often (in seconds) the background scheduler checks for tables with
    /// pending writes and creates flush jobs (default: 60s). Set to 0 to disable.
    #[serde(default = "default_flush_check_interval")]
    pub check_interval_seconds: u64,

    /// When true, a due flush drops superseded hot versions and leaves the
    /// current row in RocksDB. Cold segments stay the archive of rows that
    /// were flushed while this was false. Current-row queries then stay on
    /// the hot key.
    #[serde(default)]
    pub retain_latest_hot: bool,

    /// Optional post-flush compaction of trailing Parquet segments.
    #[serde(default)]
    pub compaction: FlushCompactionSettings,
}

/// Optional post-flush compaction of trailing Parquet segments.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlushCompactionSettings {
    /// Enable post-flush compaction of trailing segments.
    #[serde(default = "default_flush_compaction_enabled")]
    pub enabled: bool,

    /// Minimum number of trailing small segments before compaction is considered.
    #[serde(default = "default_flush_compaction_min_eligible_segments")]
    pub min_eligible_segments: usize,

    /// Maximum number of trailing segments compacted in a single run.
    #[serde(default = "default_flush_compaction_max_segments_per_run")]
    pub max_segments_per_run: usize,

    /// User-table segments with fewer rows than this are considered compactable.
    #[serde(default = "default_flush_compaction_user_max_segment_rows")]
    pub user_max_segment_rows: u64,

    /// Shared-table segments with fewer rows than this are considered compactable.
    #[serde(default = "default_flush_compaction_shared_max_segment_rows")]
    pub shared_max_segment_rows: u64,
}

impl Default for FlushCompactionSettings {
    fn default() -> Self {
        Self {
            enabled: default_flush_compaction_enabled(),
            min_eligible_segments: default_flush_compaction_min_eligible_segments(),
            max_segments_per_run: default_flush_compaction_max_segments_per_run(),
            user_max_segment_rows: default_flush_compaction_user_max_segment_rows(),
            shared_max_segment_rows: default_flush_compaction_shared_max_segment_rows(),
        }
    }
}

/// Manifest cache settings (Phase 4 - US6)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ManifestCacheSettings {
    /// Eviction job interval in seconds (default: 300s = 5 minutes)
    #[serde(default = "default_manifest_cache_eviction_interval")]
    pub eviction_interval_seconds: i64,

    /// Maximum number of cached manifest entries (default: 500)
    #[serde(default = "default_manifest_cache_max_entries")]
    pub max_entries: usize,

    /// TTL in days for manifest eviction (default: 7 days)
    /// Manifests not accessed for this many days will be removed from cache
    #[serde(default = "default_manifest_cache_eviction_ttl_days")]
    pub eviction_ttl_days: u64,
}

impl ManifestCacheSettings {
    /// Get TTL in seconds (converts eviction_ttl_days to seconds)
    pub fn ttl_seconds(&self) -> i64 {
        (self.eviction_ttl_days * 24 * 60 * 60) as i64
    }

    /// Get TTL in milliseconds (converts eviction_ttl_days to milliseconds)
    pub fn ttl_millis(&self) -> i64 {
        self.ttl_seconds() * 1000
    }
}

impl Default for ManifestCacheSettings {
    fn default() -> Self {
        Self {
            eviction_interval_seconds: default_manifest_cache_eviction_interval(),
            max_entries: default_manifest_cache_max_entries(),
            eviction_ttl_days: default_manifest_cache_eviction_ttl_days(),
        }
    }
}

/// Stream table defaults.
///
/// Per-table TTL is set on `CREATE TABLE`, not here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamSettings {
    /// How often to check and evict expired events from stream tables.
    /// Default: 60 seconds. Set to 0 to disable the scheduler.
    #[serde(default = "default_stream_eviction_interval")]
    pub eviction_interval_seconds: u64,
}

/// Topic / consumer-group settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TopicSettings {
    /// Visibility timeout in seconds for pending consumer claims.
    /// If a consumer fetches messages but does not ack within this window,
    /// the claimed range is released for re-delivery. Default: 60.
    #[serde(default = "default_topic_visibility_timeout_secs")]
    pub visibility_timeout_secs: u64,

    /// Default topic time retention in seconds. Applied when CREATE TOPIC omits
    /// retention_seconds. SQL NULL disables the limit per topic.
    #[serde(default = "default_topic_retention_seconds")]
    pub default_retention_seconds: i64,

    /// Default topic byte retention per partition. Applied when CREATE TOPIC omits
    /// retention_max_bytes. SQL NULL disables the limit per topic.
    #[serde(default = "default_topic_retention_max_bytes")]
    pub default_retention_max_bytes: i64,

    /// How often the topic retention scheduler checks for eligible topics.
    /// A value of 0 disables automatic scheduling.
    #[serde(default = "default_topic_retention_check_interval_seconds")]
    pub retention_check_interval_seconds: u64,

    /// Maximum messages a single topic retention job deletes per partition.
    #[serde(default = "default_topic_retention_batch_size")]
    pub retention_batch_size: usize,
}

impl Default for TopicSettings {
    fn default() -> Self {
        Self {
            visibility_timeout_secs: default_topic_visibility_timeout_secs(),
            default_retention_seconds: default_topic_retention_seconds(),
            default_retention_max_bytes: default_topic_retention_max_bytes(),
            retention_check_interval_seconds: default_topic_retention_check_interval_seconds(),
            retention_batch_size: default_topic_retention_batch_size(),
        }
    }
}

/// WebSocket settings for connection management
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebSocketSettings {
    /// Client heartbeat timeout in seconds (default: 10)
    /// How long to wait for client pong before disconnecting
    #[serde(default = "default_websocket_client_timeout")]
    pub client_timeout_secs: Option<u64>,

    /// Authentication timeout in seconds (default: 3)
    /// How long to wait for auth message before disconnecting
    #[serde(default = "default_websocket_auth_timeout")]
    pub auth_timeout_secs: Option<u64>,

    /// Heartbeat check interval in seconds (default: 5)
    /// How often the shared heartbeat manager checks all connections
    #[serde(default = "default_websocket_heartbeat_interval")]
    pub heartbeat_interval_secs: Option<u64>,
}

impl Default for WebSocketSettings {
    fn default() -> Self {
        Self {
            client_timeout_secs: default_websocket_client_timeout(),
            auth_timeout_secs: default_websocket_auth_timeout(),
            heartbeat_interval_secs: default_websocket_heartbeat_interval(),
        }
    }
}

/// PostgreSQL wire protocol listener settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresWireSettings {
    /// Enable the PostgreSQL wire listener. Default: false.
    #[serde(default)]
    pub enabled: bool,

    /// Listener bind host. Default: 127.0.0.1.
    #[serde(default = "default_postgres_wire_host")]
    pub host: String,

    /// Listener bind port. Default: 5432.
    #[serde(default = "default_postgres_wire_port")]
    pub port: u16,

    /// Enable TLS for the PostgreSQL wire listener. Default: false.
    #[serde(default)]
    pub tls_enabled: bool,

    /// PEM certificate chain path for the PostgreSQL wire TLS listener.
    #[serde(default)]
    pub tls_cert_path: Option<String>,

    /// PEM private key path for the PostgreSQL wire TLS listener.
    #[serde(default)]
    pub tls_key_path: Option<String>,

    /// Maximum prepared statements tracked per wire connection.
    #[serde(default = "default_postgres_wire_prepared_statement_limit")]
    pub prepared_statement_limit: usize,

    /// Maximum portals tracked per wire connection.
    #[serde(default = "default_postgres_wire_portal_limit")]
    pub portal_limit: usize,

    /// Include storage columns such as `_version` and `_deleted` in `SELECT *`.
    ///
    /// An explicit `SELECT _version` still works when this is false.
    #[serde(default = "default_postgres_wire_show_system_columns")]
    pub show_system_columns: bool,

    /// Require a HAProxy PROXY protocol v1/v2 header on every wire connection.
    /// Default: false. Direct PostgreSQL clients cannot connect while this is on.
    #[serde(default)]
    pub proxy_protocol: bool,

    /// Direct peer IPs or CIDR ranges allowed to send PROXY protocol headers.
    /// Required when `proxy_protocol` is true.
    #[serde(default)]
    pub trusted_proxy_ranges: Vec<String>,
}

/// PostgreSQL extension gRPC bridge settings.
///
/// This is the FDW/extension service mounted on the cluster RPC port.
/// It is separate from [`PostgresWireSettings`], which is the native wire listener.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PgExtensionSettings {
    /// Mount `PgService` on the cluster RPC listener. Default: false.
    #[serde(default)]
    pub enabled: bool,
}

impl Default for PostgresWireSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            host: default_postgres_wire_host(),
            port: default_postgres_wire_port(),
            tls_enabled: false,
            tls_cert_path: None,
            tls_key_path: None,
            prepared_statement_limit: default_postgres_wire_prepared_statement_limit(),
            portal_limit: default_postgres_wire_portal_limit(),
            show_system_columns: default_postgres_wire_show_system_columns(),
            proxy_protocol: false,
            trusted_proxy_ranges: Vec::new(),
        }
    }
}

/// Top-level `[functions]` server settings. Runtime budgets live under `[functions.runtime]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionsSettings {
    /// Project function module id (default `backend`). One module for all project-backed routines.
    #[serde(default = "default_functions_module")]
    pub module: String,
    #[serde(default)]
    pub runtime: FunctionsRuntimeSettings,
}

impl Default for FunctionsSettings {
    fn default() -> Self {
        Self {
            module: default_functions_module(),
            runtime: FunctionsRuntimeSettings::default(),
        }
    }
}

/// Admission, heap, idle-pool, timeout, and host-op budgets for SQL procedures.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FunctionsRuntimeSettings {
    /// Worker threads. `0` = auto (`available_parallelism / 2`, later `min(cpus, 4)`).
    #[serde(default)]
    pub workers: usize,
    #[serde(default = "default_functions_max_active")]
    pub max_active: usize,
    #[serde(default = "default_functions_max_queued")]
    pub max_queued: usize,
    #[serde(default = "default_functions_max_memory_mb")]
    pub max_memory_mb: usize,
    #[serde(default = "default_functions_heap_soft_mb")]
    pub heap_soft_mb: usize,
    #[serde(default = "default_functions_heap_hard_mb")]
    pub heap_hard_mb: usize,
    #[serde(default = "default_functions_max_idle_per_lane")]
    pub max_idle_per_lane: usize,
    #[serde(default = "default_functions_idle_ttl_secs")]
    pub idle_ttl_secs: u64,
    #[serde(default = "default_functions_max_instance_age_secs")]
    pub max_instance_age_secs: u64,
    #[serde(default = "default_functions_max_invocations_per_instance")]
    pub max_invocations_per_instance: u64,
    #[serde(default = "default_functions_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default = "default_functions_max_depth")]
    pub max_depth: usize,
    #[serde(default = "default_functions_max_artifact_bytes")]
    pub max_artifact_bytes: usize,
    #[serde(default = "default_functions_max_value_bytes")]
    pub max_value_bytes: usize,
    #[serde(default = "default_functions_max_sql_text_bytes")]
    pub max_sql_text_bytes: usize,
    #[serde(default = "default_functions_max_result_rows")]
    pub max_result_rows: usize,
    #[serde(default = "default_functions_max_result_bytes")]
    pub max_result_bytes: usize,
    #[serde(default = "default_functions_max_topic_bytes")]
    pub max_topic_bytes: usize,
    #[serde(default = "default_functions_max_log_bytes")]
    pub max_log_bytes: usize,
    #[serde(default = "default_functions_max_header_bytes")]
    pub max_header_bytes: usize,
}

impl Default for FunctionsRuntimeSettings {
    fn default() -> Self {
        Self {
            workers: 0,
            max_active: default_functions_max_active(),
            max_queued: default_functions_max_queued(),
            max_memory_mb: default_functions_max_memory_mb(),
            heap_soft_mb: default_functions_heap_soft_mb(),
            heap_hard_mb: default_functions_heap_hard_mb(),
            max_idle_per_lane: default_functions_max_idle_per_lane(),
            idle_ttl_secs: default_functions_idle_ttl_secs(),
            max_instance_age_secs: default_functions_max_instance_age_secs(),
            max_invocations_per_instance: default_functions_max_invocations_per_instance(),
            timeout_ms: default_functions_timeout_ms(),
            max_depth: default_functions_max_depth(),
            max_artifact_bytes: default_functions_max_artifact_bytes(),
            max_value_bytes: default_functions_max_value_bytes(),
            max_sql_text_bytes: default_functions_max_sql_text_bytes(),
            max_result_rows: default_functions_max_result_rows(),
            max_result_bytes: default_functions_max_result_bytes(),
            max_topic_bytes: default_functions_max_topic_bytes(),
            max_log_bytes: default_functions_max_log_bytes(),
            max_header_bytes: default_functions_max_header_bytes(),
        }
    }
}

/// Job management settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobsSettings {
    /// Maximum number of concurrent jobs (default: 10)
    #[serde(default = "default_jobs_max_concurrent")]
    pub max_concurrent: u32,

    /// How often the jobs runner flushes all RocksDB memtables so stale WAL
    /// files can be reclaimed (default: 300s = 5 minutes). Set to 0 to disable.
    #[serde(default = "default_jobs_wal_cleanup_interval")]
    pub wal_cleanup_interval_seconds: u64,

    /// How often the leader scans `system.jobs` and creates a history-cleanup
    /// job (default: 3600s = 1 hour). Set to 0 to disable job-history cleanup.
    #[serde(default = "default_jobs_history_cleanup_interval")]
    pub history_cleanup_interval_seconds: u64,

    /// Keep completed, failed, cancelled, and skipped jobs for this many days
    /// (default: 7). Ignored when `history_cleanup_interval_seconds` is 0.
    #[serde(default = "default_jobs_history_retention_days")]
    pub history_retention_days: i64,

    /// Maximum time a job may spend in local + leader execution (default: 1800s).
    /// Set to 0 to disable. Hung backup/restore copies cannot be aborted; the
    /// job is marked failed and the blocking work may still finish in the
    /// background while holding the transfer lock.
    #[serde(default = "default_jobs_max_runtime_seconds")]
    pub max_runtime_seconds: u64,
}

/// SQL execution settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecutionSettings {
    /// Maximum number of cached SQL logical plans (default: 200).
    #[serde(default = "default_sql_plan_cache_max_entries")]
    pub sql_plan_cache_max_entries: u64,

    /// Time-to-idle TTL in seconds for cached SQL plans (default: 900 = 15m)
    #[serde(default = "default_sql_plan_cache_ttl_seconds")]
    pub sql_plan_cache_ttl_seconds: u64,
}

/// Shutdown settings
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ShutdownSettings {
    /// Flush job timeout settings
    pub flush: ShutdownFlushSettings,
}

/// Flush job shutdown timeout settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShutdownFlushSettings {
    /// Timeout in seconds to wait for flush jobs to complete during graceful shutdown
    #[serde(default = "default_flush_job_shutdown_timeout")]
    pub timeout: u32,
}

/// Rate limiter settings
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitSettings {
    /// Maximum queries per second per user (default: 100)
    #[serde(default = "default_rate_limit_queries_per_sec")]
    pub max_queries_per_sec: u32,

    /// Maximum WebSocket messages per second per connection (default: 50)
    #[serde(default = "default_rate_limit_messages_per_sec")]
    pub max_messages_per_sec: u32,

    /// Maximum WebSocket Ping/Pong control frames per second per connection (default: 20).
    /// Kept separate from application message limits so heartbeats stay responsive
    /// without letting control-frame floods bypass rate limiting.
    #[serde(default = "default_rate_limit_control_frames_per_sec")]
    pub max_control_frames_per_sec: u32,

    /// Maximum concurrent subscriptions per user (default: 10)
    #[serde(default = "default_rate_limit_max_subscriptions")]
    pub max_subscriptions_per_user: u32,

    /// Maximum auth requests per second per IP (default: 20)
    #[serde(default = "default_rate_limit_auth_requests_per_ip_per_sec")]
    pub max_auth_requests_per_ip_per_sec: u32,

    /// Maximum concurrent connections per IP address (default: 100)
    /// Prevents a single IP from exhausting all server connections
    #[serde(default = "default_max_connections_per_ip")]
    pub max_connections_per_ip: u32,

    /// Maximum requests per second per IP before authentication (default: 200)
    /// Applied before auth to protect against unauthenticated floods
    #[serde(default = "default_max_requests_per_ip_per_sec")]
    pub max_requests_per_ip_per_sec: u32,

    /// Maximum request body size in bytes (default: 10MB)
    /// Prevents memory exhaustion from huge request payloads
    #[serde(default = "default_request_body_limit_bytes")]
    pub request_body_limit_bytes: usize,

    /// Duration in seconds to ban abusive IPs (default: 300 = 5 minutes)
    #[serde(default = "default_ban_duration_seconds")]
    pub ban_duration_seconds: u64,

    /// Enable connection protection middleware (default: true)
    #[serde(default = "default_enable_connection_protection")]
    pub enable_connection_protection: bool,

    /// Maximum cached entries for rate limiting state (default: 1,000).
    #[serde(default = "default_rate_limit_cache_max_entries")]
    pub cache_max_entries: u64,

    /// Time-to-idle for cached entries in seconds (default: 600 = 10 minutes)
    #[serde(default = "default_rate_limit_cache_ttl_seconds")]
    pub cache_ttl_seconds: u64,
}

/// Authentication settings (T105 - Phase 7, User Story 5)
#[derive(Clone, Serialize, Deserialize)]
pub struct AuthSettings {
    /// Root password set via config file (alternative to KALAMDB_ROOT_PASSWORD env var)
    /// If set, root user will have remote access enabled with this password.
    #[serde(default)]
    pub root_password: Option<String>,

    /// JWT signing secret.
    ///
    /// `auto`, an empty value, or a shipped placeholder asks startup to generate
    /// `{data_path}/secrets/jwt.key`. `KALAMDB_JWT_SECRET` and any other explicit
    /// value are used as written and must be at least 32 characters.
    #[serde(default = "default_auth_jwt_secret")]
    pub jwt_secret: String,

    /// Trusted JWT issuers (comma-separated list of domains)
    #[serde(default = "default_auth_jwt_trusted_issuers")]
    pub jwt_trusted_issuers: String,

    /// JWT expiry in hours (default: 24)
    #[serde(default = "default_auth_jwt_expiry_hours")]
    pub jwt_expiry_hours: i64,

    /// Whether auth cookies require HTTPS (default: true)
    #[serde(default = "default_auth_cookie_secure")]
    pub cookie_secure: bool,

    /// Allow initial setup from non-localhost clients (default: false)
    #[serde(default = "default_auth_allow_remote_setup")]
    pub allow_remote_setup: bool,

    /// Pre-shared token for authenticating pg_kalam FDW gRPC calls.
    /// When set, the PG extension must send this value in the `authorization` gRPC metadata.
    /// Override via `KALAMDB_PG_AUTH_TOKEN` env var.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pg_auth_token: Option<String>,

    /// Local username/password authentication policy.
    #[serde(default)]
    pub local: AuthLocalSettings,

    /// Single external OpenID Connect provider configuration.
    #[serde(default)]
    pub oidc: AuthOidcSettings,
}

/// Local username/password authentication settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthLocalSettings {
    /// Enable direct local username/password login.
    #[serde(default = "default_auth_local_enabled")]
    pub enabled: bool,

    /// Bcrypt cost factor (default: 12, range: 4-31)
    #[serde(default = "default_auth_bcrypt_cost")]
    pub bcrypt_cost: u32,

    /// Minimum password length (default: 8)
    #[serde(default = "default_auth_min_password_length")]
    pub min_password_length: usize,

    /// Maximum password length (default: 1024)
    #[serde(default = "default_auth_max_password_length")]
    pub max_password_length: usize,

    /// Enforce password complexity policy (uppercase, lowercase, digit, special)
    #[serde(default = "default_auth_enforce_password_complexity")]
    pub enforce_password_complexity: bool,
}

/// Single OpenID Connect provider configuration.
#[derive(Clone, Serialize, Deserialize)]
pub struct AuthOidcSettings {
    /// Enable external OpenID Connect login.
    #[serde(default = "default_auth_oidc_enabled")]
    pub enabled: bool,

    /// Human-readable provider name shown in clients.
    #[serde(default = "default_auth_oidc_display_name")]
    pub display_name: String,

    /// OpenID Provider issuer URL.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issuer: Option<String>,

    /// OAuth/OIDC client ID registered with the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,

    /// Optional client secret for confidential clients and device broker flows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret: Option<String>,

    /// Requested scopes for browser and device authorization flows.
    #[serde(default = "default_auth_oidc_scopes")]
    pub scopes: Vec<String>,

    /// Optional device authorization endpoint override when discovery metadata omits it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_authorization_endpoint: Option<String>,

    /// Enable KalamDB-brokered device flow for CLI hosts without direct IdP egress.
    #[serde(default = "default_auth_oidc_broker_device_flow_enabled")]
    pub broker_device_flow_enabled: bool,

    /// Require a provisioned (issuer, subject) binding to an independent user ID.
    #[serde(default)]
    pub mapped_user_ids: bool,

    /// Additional bearer-only issuer URLs and their exact client IDs.
    #[serde(default)]
    pub additional_issuers: std::collections::BTreeMap<String, String>,

    /// Auto-provision users on first successful external OIDC login.
    #[serde(default = "default_auth_oidc_auto_provision")]
    pub auto_provision: bool,

    /// Default role for auto-provisioned OIDC users.
    #[serde(default = "default_auth_oidc_default_role")]
    pub default_role: String,

    /// Optional explicit audience override. Defaults to `client_id` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience: Option<String>,
}

impl fmt::Debug for AuthOidcSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AuthOidcSettings")
            .field("enabled", &self.enabled)
            .field("display_name", &self.display_name)
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret.as_ref().map(|_| "<redacted>"))
            .field("scopes", &self.scopes)
            .field("device_authorization_endpoint", &self.device_authorization_endpoint)
            .field("broker_device_flow_enabled", &self.broker_device_flow_enabled)
            .field("mapped_user_ids", &self.mapped_user_ids)
            .field("auto_provision", &self.auto_provision)
            .field("default_role", &self.default_role)
            .field("audience", &self.audience)
            .finish()
    }
}

impl AuthOidcSettings {
    pub fn issuer_str(&self) -> Option<&str> {
        self.issuer.as_deref().map(str::trim).filter(|value| !value.is_empty())
    }

    pub fn client_id_str(&self) -> Option<&str> {
        self.client_id.as_deref().map(str::trim).filter(|value| !value.is_empty())
    }

    pub fn audience_str(&self) -> Option<&str> {
        self.audience
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .or_else(|| self.client_id_str())
    }
}

impl Default for AuthLocalSettings {
    fn default() -> Self {
        Self {
            enabled: default_auth_local_enabled(),
            bcrypt_cost: default_auth_bcrypt_cost(),
            min_password_length: default_auth_min_password_length(),
            max_password_length: default_auth_max_password_length(),
            enforce_password_complexity: default_auth_enforce_password_complexity(),
        }
    }
}

impl Default for AuthOidcSettings {
    fn default() -> Self {
        Self {
            enabled: default_auth_oidc_enabled(),
            display_name: default_auth_oidc_display_name(),
            issuer: None,
            client_id: None,
            client_secret: None,
            scopes: default_auth_oidc_scopes(),
            device_authorization_endpoint: None,
            broker_device_flow_enabled: default_auth_oidc_broker_device_flow_enabled(),
            mapped_user_ids: false,
            additional_issuers: Default::default(),
            auto_provision: default_auth_oidc_auto_provision(),
            default_role: default_auth_oidc_default_role(),
            audience: None,
        }
    }
}

impl fmt::Debug for AuthSettings {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AuthSettings")
            .field("root_password", &self.root_password.as_ref().map(|_| "<redacted>"))
            .field("jwt_secret", &"<redacted>")
            .field("jwt_trusted_issuers", &self.jwt_trusted_issuers)
            .field("jwt_expiry_hours", &self.jwt_expiry_hours)
            .field("cookie_secure", &self.cookie_secure)
            .field("allow_remote_setup", &self.allow_remote_setup)
            .field("pg_auth_token", &self.pg_auth_token.as_ref().map(|_| "<redacted>"))
            .field("local", &self.local)
            .field("oidc", &self.oidc)
            .finish()
    }
}

impl Default for AuthSettings {
    fn default() -> Self {
        Self {
            root_password: None,
            jwt_secret: default_auth_jwt_secret(),
            jwt_trusted_issuers: default_auth_jwt_trusted_issuers(),
            jwt_expiry_hours: default_auth_jwt_expiry_hours(),
            cookie_secure: default_auth_cookie_secure(),
            allow_remote_setup: default_auth_allow_remote_setup(),
            pg_auth_token: None,
            local: AuthLocalSettings::default(),
            oidc: AuthOidcSettings::default(),
        }
    }
}

impl Default for DataFusionSettings {
    fn default() -> Self {
        Self {
            memory_limit: default_datafusion_memory_limit(),
            query_parallelism: default_datafusion_parallelism(),
            max_partitions: default_datafusion_max_partitions(),
            batch_size: default_datafusion_batch_size(),
        }
    }
}

impl Default for FlushSettings {
    fn default() -> Self {
        Self {
            flush_batch_size: default_flush_batch_size(),
            check_interval_seconds: default_flush_check_interval(),
            retain_latest_hot: false,
            compaction: FlushCompactionSettings::default(),
        }
    }
}

impl Default for StreamSettings {
    fn default() -> Self {
        Self {
            eviction_interval_seconds: default_stream_eviction_interval(),
        }
    }
}

impl Default for RateLimitSettings {
    fn default() -> Self {
        Self {
            max_queries_per_sec: default_rate_limit_queries_per_sec(),
            max_messages_per_sec: default_rate_limit_messages_per_sec(),
            max_control_frames_per_sec: default_rate_limit_control_frames_per_sec(),
            max_subscriptions_per_user: default_rate_limit_max_subscriptions(),
            max_auth_requests_per_ip_per_sec: default_rate_limit_auth_requests_per_ip_per_sec(),
            max_connections_per_ip: default_max_connections_per_ip(),
            max_requests_per_ip_per_sec: default_max_requests_per_ip_per_sec(),
            request_body_limit_bytes: default_request_body_limit_bytes(),
            ban_duration_seconds: default_ban_duration_seconds(),
            enable_connection_protection: default_enable_connection_protection(),
            cache_max_entries: default_rate_limit_cache_max_entries(),
            cache_ttl_seconds: default_rate_limit_cache_ttl_seconds(),
        }
    }
}

impl Default for JobsSettings {
    fn default() -> Self {
        Self {
            max_concurrent: default_jobs_max_concurrent(),
            wal_cleanup_interval_seconds: default_jobs_wal_cleanup_interval(),
            history_cleanup_interval_seconds: default_jobs_history_cleanup_interval(),
            history_retention_days: default_jobs_history_retention_days(),
            max_runtime_seconds: default_jobs_max_runtime_seconds(),
        }
    }
}

impl Default for ExecutionSettings {
    fn default() -> Self {
        Self {
            sql_plan_cache_max_entries: default_sql_plan_cache_max_entries(),
            sql_plan_cache_ttl_seconds: default_sql_plan_cache_ttl_seconds(),
        }
    }
}

impl Default for ShutdownFlushSettings {
    fn default() -> Self {
        Self {
            timeout: default_flush_job_shutdown_timeout(),
        }
    }
}

/// Get default configuration (useful for testing)
///
/// Note: Prefer `Default::default()` constructor pattern.
impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            server: ServerSettings {
                host: "127.0.0.1".to_string(),
                port: 2900,
                public_origin: None,
                profile: ServerProfile::default(),
                workers: 0,
                enable_http2: default_enable_http2(),
                ui_path: default_ui_path(),
            },
            storage: StorageSettings {
                data_path: default_data_path(),
                shared_tables_template: default_shared_tables_template(),
                user_tables_template: default_user_tables_template(),
                rocksdb: RocksDbSettings::default(),
                remote_timeouts: RemoteStorageTimeouts::default(),
                parquet: ParquetWriteSettings::default(),
            },
            limits: LimitsSettings::default(),
            logging: LoggingSettings::default(),
            performance: PerformanceSettings::default(),
            transaction_timeout_secs: default_transaction_timeout_secs(),
            max_transaction_buffer_bytes: default_max_transaction_buffer_bytes(),
            datafusion: DataFusionSettings::default(),
            flush: FlushSettings::default(),
            manifest_cache: ManifestCacheSettings::default(),
            stream: StreamSettings::default(),
            topics: TopicSettings::default(),
            websocket: WebSocketSettings::default(),
            postgres_wire: PostgresWireSettings::default(),
            pg_extension: PgExtensionSettings::default(),
            functions: FunctionsSettings::default(),
            rate_limit: RateLimitSettings::default(),
            auth: AuthSettings::default(),
            shutdown: ShutdownSettings::default(),
            jobs: JobsSettings::default(),
            execution: ExecutionSettings::default(),
            security: SecuritySettings::default(),
            files: FileUploadSettings::default(),
            cluster: None, // Standalone mode by default
            rpc_tls: super::rpc_tls::RpcTlsConfig::default(),
        }
    }
}
