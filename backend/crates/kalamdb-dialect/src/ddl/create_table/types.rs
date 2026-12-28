use std::{collections::HashMap, sync::Arc};

use arrow::datatypes::Schema;
use kalamdb_commons::{
    models::{SchemaId, StorageId, TableName},
    schemas::{policy::FlushPolicy, ColumnDefault, TableCompression, TableType},
};

use crate::ddl::create_type::TypeReference;

/// Unified CREATE TABLE statement that works for USER, SHARED, and STREAM tables
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTableStatement {
    /// Table name (without namespace prefix)
    pub table_name: TableName,
    /// Namespace ID
    pub namespace_id: SchemaId,
    /// Table type (User, Shared, or Stream)
    pub table_type: TableType,
    /// Arrow schema for the table
    pub schema: Arc<Schema>,
    /// Named / array type references keyed by column name (bind-time TypeId lookup).
    pub column_type_refs: HashMap<String, TypeReference>,
    /// Column default values (column_name -> default_spec)
    pub column_defaults: HashMap<String, ColumnDefault>,
    /// Single-column key, if any. Use primary_key_columns() for the complete key.
    pub primary_key_column: Option<String>,
    /// Storage ID - References system.storages (defaults to 'local')
    pub storage_id: Option<StorageId>,
    /// Use user-specific storage - Allow per-user storage override (USER tables only)
    pub use_user_storage: bool,
    /// Flush policy
    pub flush_policy: Option<FlushPolicy>,
    /// Deleted row retention in hours
    pub deleted_retention_hours: Option<u32>,
    /// TTL for stream tables in seconds (STREAM tables only)
    pub ttl_seconds: Option<u64>,
    /// Compression algorithm for Parquet cold-storage files.
    pub compression: Option<TableCompression>,
    /// Stream eviction strategy (time_based, size_based, hybrid)
    pub eviction_strategy: Option<String>,
    /// Maximum stream size in bytes (0 = unlimited)
    pub max_stream_size_bytes: Option<u64>,
    /// If true, don't error if table already exists
    pub if_not_exists: bool,
}

impl CreateTableStatement {
    // Bind composite ordinals to the parsed fields so a single-column consumer
    // can never mistake the first component for a unique key.
    pub(super) const KEY_POSITION: &'static str = "kalam.primary_key_position";

    pub fn primary_key_columns(&self) -> Vec<&str> {
        if let Some(name) = &self.primary_key_column {
            return vec![name.as_str()];
        }
        let mut keys = self
            .schema
            .fields()
            .iter()
            .filter_map(|field| {
                let position = field.metadata().get(Self::KEY_POSITION)?.parse::<usize>().ok()?;
                Some((position, field.name().as_str()))
            })
            .collect::<Vec<_>>();
        keys.sort_unstable_by_key(|(position, _)| *position);
        keys.into_iter().map(|(_, name)| name).collect()
    }
}
