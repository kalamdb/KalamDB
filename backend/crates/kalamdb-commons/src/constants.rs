//! System-wide constants for KalamDB.
//!
//! This module centralizes constant definitions used across all crates, including:
//! - Logical storage partition names (non-system)
//! - Reserved identifiers

/// Logical storage partition names.
///
/// Provides centralized naming for storage partitions used in KalamDB.
pub struct ColumnFamilyNames;

#[allow(non_upper_case_globals)]
impl ColumnFamilyNames {
    // Default column family (RocksDB built-in)
    // pub const DEFAULT: &'static str = "default";
    /// Unified information_schema tables (replaces system_table_schemas + system_columns)
    pub const INFORMATION_SCHEMA_TABLES: &'static str = "information_schema_tables";

    /// Prefix for user table partitions (appended with table name)
    pub const USER_TABLE_PREFIX: &'static str = "user_";

    /// Prefix for shared table partitions (appended with table name)
    pub const SHARED_TABLE_PREFIX: &'static str = "shared_";

    /// Prefix for stream table partitions (appended with table name)
    pub const STREAM_TABLE_PREFIX: &'static str = "stream_";
}

/// System column names added automatically to all tables.
pub struct SystemColumnNames;

#[allow(non_upper_case_globals)]
impl SystemColumnNames {
    /// Soft delete flag (true = deleted)
    pub const DELETED: &'static str = "_deleted";

    /// Canonical row version. Same-domain ordering and MVCC identity.
    pub const VERSION: &'static str = "_version";

    /// Server ingestion time for STREAM rows. Not derived from `_version`.
    pub const TIMESTAMP: &'static str = "_timestamp";

    /// Reserved name. Not a stored column.
    pub const SEQ: &'static str = "_seq";

    /// Reserved name. Not a stored column.
    pub const COMMIT_SEQ: &'static str = "_commit_seq";

    /// Stable identity for a table with no primary key or a composite key.
    ///
    /// Stored in the row payload. Hidden from `SELECT *`, implicit `INSERT`
    /// column lists, and the client catalogs.
    pub const ROW_ID: &'static str = "_row_id";

    /// Check if a column name is a system column
    pub fn is_system_column(column_name: &str) -> bool {
        matches!(
            column_name,
            Self::DELETED
                | Self::VERSION
                | Self::TIMESTAMP
                | Self::SEQ
                | Self::COMMIT_SEQ
                | Self::ROW_ID
        )
    }
}
// /// Global instance of system column names.
// pub const SYSTEM_COLUMNS: SystemColumnNames = SystemColumnNames;

// /// Reserved namespace name for system tables.
pub const SYSTEM_NAMESPACE: &str = "system";

/// PostgreSQL compatibility catalog.
pub const PG_CATALOG_NAMESPACE: &str = "pg_catalog";

/// Arrow field metadata preserving PostgreSQL catalog types over physical SQL types.
pub const PG_CATALOG_WIRE_TYPE: &str = "kalam.pg_catalog.wire_type";

/// `PG_CATALOG_WIRE_TYPE` metadata value for PostgreSQL `oid` columns.
pub const PG_CATALOG_WIRE_TYPE_OID: &str = "oid";

/// `PG_CATALOG_WIRE_TYPE` metadata value for PostgreSQL internal `"char"` columns.
pub const PG_CATALOG_WIRE_TYPE_CHAR: &str = "char";

/// SQL standard metadata schema.
pub const INFORMATION_SCHEMA_NAMESPACE: &str = "information_schema";

/// DataFusion's internal catalog schema.
pub const DATAFUSION_NAMESPACE: &str = "datafusion";

/// Logical database name shown to PostgreSQL clients.
///
/// `current_database()`, `pg_database`, `information_schema`, and the wire
/// startup database all use this name. KalamDB is one database.
pub const LOGICAL_DATABASE_NAME: &str = "kalam";

// /// Default namespace name for user tables when not specified.
// pub const DEFAULT_NAMESPACE: &str = "default";

/// Maximum SQL query length in bytes (4MB).
///
/// Prevents DoS attacks via extremely long SQL strings that could
/// cause excessive memory usage or parsing time.
/// Most legitimate queries are under 10KB. PostgreSQL scripts that
/// repeat a statement inside one transaction, including the SQLite
/// speed suite, need more than 1MB for a single request.
pub const MAX_SQL_QUERY_LENGTH: usize = 4 * 1024 * 1024;

/// Authentication-related constants.
pub struct AuthConstants;

#[allow(non_upper_case_globals)]
impl AuthConstants {
    /// Default system user username created on first database initialization
    pub const DEFAULT_SYSTEM_USERNAME: &'static str = "root";

    /// Default system user ID created on first database initialization
    pub const DEFAULT_ROOT_USER_ID: &'static str = "root";

    /// Default system user id
    pub const DEFAULT_SYSTEM_USER_ID: &'static str = SYSTEM_NAMESPACE;

    /// Anonymous user ID constant (matches anonymous AuthSession execution)
    pub const ANONYMOUS_USER_ID: &str = "anonymous";
}

/// Global instance of authentication constants.
pub const AUTH: AuthConstants = AuthConstants;

/// Built-in catalog namespaces that users cannot create but may reference in DDL/DML.
pub const BUILTIN_NAMESPACE_ALIASES: &[&str] = &["default", "main"];

/// Reserved namespace names that cannot be used by users.
///
/// These names are reserved for system use and will be rejected during
/// namespace creation. The check is case-insensitive.
///
/// ## Reserved Names
/// - `system`: System tables namespace
/// - `sys`: Common system alias
/// - `root`: Root/admin namespace
/// - `kalamdb`/`kalam`: KalamDB internal namespaces
/// - `main`/`default`: Default namespace aliases
/// - `sql`/`admin`/`internal`: Reserved for system operations
/// - `information_schema`: SQL standard metadata schema
/// - `pg_catalog`: PostgreSQL compatibility
/// - `datafusion`: DataFusion internal catalog
pub const RESERVED_NAMESPACE_NAMES: &[&str] = &[
    SYSTEM_NAMESPACE,
    "sys",
    "root",
    "kalamdb",
    "kalam",
    "main",
    "default",
    "sql",
    "admin",
    "internal",
    INFORMATION_SCHEMA_NAMESPACE,
    PG_CATALOG_NAMESPACE,
    DATAFUSION_NAMESPACE,
];

/// SQL keywords that must never be used as namespace, table, or column identifiers.
pub const CRITICAL_RESERVED_SQL_KEYWORDS: &[&str] = &[
    "TABLE",
    "TABLES",
    "TABLESPACE",
    "INDEX",
    "VIEW",
    "SCHEMA",
    "DATABASE",
    "INSERT",
    "UPDATE",
    "DELETE",
    "CREATE",
    "DROP",
    "ALTER",
];
