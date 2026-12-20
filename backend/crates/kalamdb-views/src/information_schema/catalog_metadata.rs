//! Kalam catalog metadata indexes for `information_schema` extensions.

use std::collections::HashMap;

use kalamdb_commons::{
    datatypes::KalamDataType,
    schemas::{ColumnDefinition, TableDefinition, TableOptions},
};
use kalamdb_system::SystemTablesRegistry;

use crate::pg_catalog::{
    supplemental_catalog_definitions,
    type_mapping::{info_schema_data_type, info_schema_numeric_metadata, pg_type_name},
};

pub(crate) type TableKey = (String, String);
pub(crate) type ColumnKey = (String, String, String);

#[derive(Debug, Clone)]
pub(crate) struct KdbTableMetadata {
    pub namespace_id: String,
    pub kalam_table_type: String,
    pub storage_id: Option<String>,
    pub version: i64,
    pub options: Option<String>,
    pub comment: Option<String>,
    pub updated_at_micros: i64,
    pub created_at_micros: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct KdbColumnMetadata {
    pub namespace_id: String,
    pub version: i64,
    pub column_id: i64,
    pub comment: Option<String>,
    pub default_value: Option<String>,
    pub primary_key: bool,
    pub primary_key_pos: Option<i64>,
    pub data_type: KalamDataType,
    /// PostgreSQL `character_maximum_length`. `None` is unlimited `text`.
    pub character_maximum_length: Option<u32>,
    /// Builtin modifier such as `geometry`, when the payload type is not enough.
    pub logical_modifier: Option<String>,
    pub named_type: Option<String>,
}

#[derive(Debug, Default)]
pub(crate) struct CatalogMetadataIndex {
    tables: HashMap<TableKey, KdbTableMetadata>,
    columns: HashMap<ColumnKey, KdbColumnMetadata>,
}

impl CatalogMetadataIndex {
    pub(crate) fn build(registry: &SystemTablesRegistry) -> Self {
        let mut index = Self::default();

        if let Ok(tables) = registry.tables().list_tables() {
            for table in tables {
                index.insert_table(&table);
            }
        }

        for table in supplemental_catalog_definitions(registry) {
            index.insert_table(&table);
        }

        index
    }

    pub(crate) fn table(&self, table_schema: &str, table_name: &str) -> Option<&KdbTableMetadata> {
        self.tables.get(&(table_schema.to_string(), table_name.to_string()))
    }

    pub(crate) fn column(
        &self,
        table_schema: &str,
        table_name: &str,
        column_name: &str,
    ) -> Option<&KdbColumnMetadata> {
        self.columns.get(&(
            table_schema.to_string(),
            table_name.to_string(),
            column_name.to_string(),
        ))
    }

    fn insert_table(&mut self, table: &TableDefinition) {
        let schema = table.namespace_id.as_str().to_string();
        let name = table.table_name.as_str().to_string();

        self.tables
            .insert((schema.clone(), name.clone()), kdb_table_metadata_from_definition(table));

        for column in &table.columns {
            self.columns.insert(
                (schema.clone(), name.clone(), column.column_name.clone()),
                kdb_column_metadata_from_definition(table, column),
            );
        }
    }
}

pub(crate) fn kdb_table_metadata_from_definition(def: &TableDefinition) -> KdbTableMetadata {
    let storage_id = match &def.table_options {
        TableOptions::User(opts) => Some(opts.storage_id.as_str().to_string()),
        TableOptions::Shared(opts) => Some(opts.storage_id.as_str().to_string()),
        TableOptions::Stream(_) | TableOptions::System(_) => None,
    };

    KdbTableMetadata {
        namespace_id: def.namespace_id.as_str().to_string(),
        kalam_table_type: def.table_type.as_str().to_string(),
        storage_id,
        version: def.schema_version as i64,
        options: serde_json::to_string(&def.table_options).ok(),
        comment: def.table_comment.clone(),
        updated_at_micros: def.updated_at.timestamp_millis() * 1000,
        created_at_micros: def.created_at.timestamp_millis() * 1000,
    }
}

pub(crate) fn kdb_column_metadata_from_definition(
    table: &TableDefinition,
    column: &ColumnDefinition,
) -> KdbColumnMetadata {
    KdbColumnMetadata {
        namespace_id: table.namespace_id.as_str().to_string(),
        version: table.schema_version as i64,
        column_id: column.column_id as i64,
        comment: column.column_comment.clone(),
        default_value: format_column_default(table, column),
        primary_key: column.is_primary_key,
        primary_key_pos: primary_key_position(table, column),
        data_type: column.data_type(),
        character_maximum_length: column.character_maximum_length,
        logical_modifier: column.logical_type.modifier_label().map(str::to_string),
        named_type: column.logical_type.named_type_id().map(|id| id.as_str().to_owned()),
    }
}

fn primary_key_position(table: &TableDefinition, column: &ColumnDefinition) -> Option<i64> {
    if !column.is_primary_key {
        return None;
    }

    let primary_keys = table.primary_key_fields();
    primary_keys
        .iter()
        .position(|col| col.column_id == column.column_id)
        .map(|index| (index + 1) as i64)
}

fn format_column_default(table: &TableDefinition, column: &ColumnDefinition) -> Option<String> {
    column.default_value.postgres_display_sql(
        table.namespace_id.as_str(),
        table.table_name.as_str(),
        &column.column_name,
    )
}

pub(crate) struct NormalizedColumnTypes {
    pub data_type: &'static str,
    pub udt_name: &'static str,
    pub kdb_data_type: String,
    pub numeric_precision: Option<u64>,
    pub numeric_scale: Option<u64>,
    pub datetime_precision: Option<u64>,
}

pub(crate) fn normalize_column_types(
    kalam_type: &KalamDataType,
    modifier: Option<&str>,
) -> NormalizedColumnTypes {
    let (numeric_precision, _radix, numeric_scale) = info_schema_numeric_metadata(kalam_type);

    let datetime_precision = match kalam_type {
        KalamDataType::Timestamp | KalamDataType::DateTime | KalamDataType::Time => Some(6),
        KalamDataType::Date => None,
        _ => None,
    };

    // TIMESTAMPTZ shares the physical Timestamp tag with plain TIMESTAMP.
    let (data_type, udt_name, kdb_data_type) = if modifier == Some("timestamptz") {
        ("timestamp with time zone", "timestamptz", "TIMESTAMPTZ".to_string())
    } else {
        (
            info_schema_data_type(kalam_type),
            pg_type_name(kalam_type),
            kalam_type.sql_name(),
        )
    };
    NormalizedColumnTypes {
        data_type,
        udt_name,
        kdb_data_type,
        numeric_precision,
        numeric_scale,
        datetime_precision,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pg_catalog::type_mapping::{pg_attribute_type, pg_format_type};

    #[test]
    fn timestamptz_preserves_modifier_across_catalogs() {
        for (modifier, oid, udt, sql_name, display) in [
            (
                Some("timestamptz"),
                1184,
                "timestamptz",
                "TIMESTAMPTZ",
                "timestamp with time zone",
            ),
            (None, 1114, "timestamp", "TIMESTAMP", "timestamp without time zone"),
        ] {
            let ty = KalamDataType::Timestamp;
            let info = normalize_column_types(&ty, modifier);
            assert_eq!(info.udt_name, udt);
            assert_eq!(info.kdb_data_type, sql_name);
            assert_eq!(info.data_type, display);
            assert_eq!(info.datetime_precision, Some(6));
            assert_eq!(pg_attribute_type(&ty, None, modifier), (oid, -1));
            assert_eq!(pg_format_type(oid), display);
        }
    }
}
