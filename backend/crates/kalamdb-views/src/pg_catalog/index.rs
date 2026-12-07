use std::sync::Arc;

use datafusion::arrow::{
    array::{ArrayRef, BooleanBuilder, Int64Builder, ListBuilder},
    datatypes::SchemaRef,
    record_batch::RecordBatch,
};
use kalamdb_commons::Role;
use kalamdb_macros::table;
use kalamdb_system::SystemTablesRegistry;

use crate::{
    error::RegistryError,
    pg_catalog::{
        class_oid, primary_index_oid, primary_key_attnums, relation_is_view, scalar_index_attnums,
        scalar_index_oid, visible_table_definitions, PgCatalogView,
    },
};

struct IndexRowBuilders<'a> {
    index_oids: &'a mut Int64Builder,
    table_oids: &'a mut Int64Builder,
    natts: &'a mut Int64Builder,
    nkeyatts: &'a mut Int64Builder,
    unique: &'a mut BooleanBuilder,
    primary: &'a mut BooleanBuilder,
    exclusion: &'a mut BooleanBuilder,
    immediate: &'a mut BooleanBuilder,
    clustered: &'a mut BooleanBuilder,
    valid: &'a mut BooleanBuilder,
    check_xmin: &'a mut BooleanBuilder,
    ready: &'a mut BooleanBuilder,
    live: &'a mut BooleanBuilder,
    replident: &'a mut BooleanBuilder,
    indkeys: &'a mut ListBuilder<Int64Builder>,
}

struct IndexRowValues<'a> {
    index_oid: i64,
    table_oid: i64,
    attnums: &'a [i64],
    is_unique: bool,
    is_primary: bool,
}

fn push_index_row(builders: &mut IndexRowBuilders<'_>, values: IndexRowValues<'_>) {
    let key_count = values.attnums.len() as i64;
    builders.index_oids.append_value(values.index_oid);
    builders.table_oids.append_value(values.table_oid);
    builders.natts.append_value(key_count);
    builders.nkeyatts.append_value(key_count);
    builders.unique.append_value(values.is_unique);
    builders.primary.append_value(values.is_primary);
    builders.exclusion.append_value(false);
    builders.immediate.append_value(true);
    builders.clustered.append_value(false);
    builders.valid.append_value(true);
    builders.check_xmin.append_value(false);
    builders.ready.append_value(true);
    builders.live.append_value(true);
    builders.replident.append_value(false);
    for attnum in values.attnums {
        builders.indkeys.values().append_value(*attnum);
    }
    builders.indkeys.append(true);
}

#[table(
    name = "pg_index",
    namespace = SchemaId::pg_catalog(),
    view = true,
    comment = "Indexes"
)]
#[derive(Debug)]
struct PgIndexRow {
    /// Index relation oid
    indexrelid: i64,
    /// Indexed relation oid
    indrelid: i64,
    /// Number of index columns
    indnatts: i64,
    /// Number of key columns
    indnkeyatts: i64,
    /// Unique index
    indisunique: bool,
    /// Primary key index
    indisprimary: bool,
    /// Exclusion index
    indisexclusion: bool,
    /// Immediate uniqueness check
    indimmediate: bool,
    /// Clustered index
    indisclustered: bool,
    /// Index is valid
    indisvalid: bool,
    /// Check xmin
    indcheckxmin: bool,
    /// Index is ready
    indisready: bool,
    /// Index is live
    indislive: bool,
    /// Replica identity index
    indisreplident: bool,
    /// Indexed column numbers
    indkey: Vec<i64>,
}

fn schema() -> SchemaRef {
    PgIndexRow::arrow_schema()
}

#[derive(Debug)]
pub struct PgIndexView {
    system_registry: Arc<SystemTablesRegistry>,
}

impl PgIndexView {
    pub fn new(system_registry: Arc<SystemTablesRegistry>) -> Self {
        Self { system_registry }
    }
}

impl PgCatalogView for PgIndexView {
    fn name(&self) -> &'static str {
        "pg_index"
    }

    fn schema(&self) -> SchemaRef {
        schema()
    }

    fn compute_batch(&self, role: Role) -> Result<RecordBatch, RegistryError> {
        let mut index_oids = Int64Builder::new();
        let mut table_oids = Int64Builder::new();
        let mut natts = Int64Builder::new();
        let mut nkeyatts = Int64Builder::new();
        let mut unique = BooleanBuilder::new();
        let mut primary = BooleanBuilder::new();
        let mut exclusion = BooleanBuilder::new();
        let mut immediate = BooleanBuilder::new();
        let mut clustered = BooleanBuilder::new();
        let mut valid = BooleanBuilder::new();
        let mut check_xmin = BooleanBuilder::new();
        let mut ready = BooleanBuilder::new();
        let mut live = BooleanBuilder::new();
        let mut replident = BooleanBuilder::new();
        let mut indkeys = ListBuilder::new(Int64Builder::new());

        for table in visible_table_definitions(&self.system_registry, role)? {
            if relation_is_view(&table) {
                continue;
            }
            let namespace = table.namespace_id.as_str();
            let table_name = table.table_name.as_str();
            let table_oid = class_oid(namespace, table_name);
            let primary_attnums = primary_key_attnums(&table);
            if !primary_attnums.is_empty() {
                push_index_row(
                    &mut IndexRowBuilders {
                        index_oids: &mut index_oids,
                        table_oids: &mut table_oids,
                        natts: &mut natts,
                        nkeyatts: &mut nkeyatts,
                        unique: &mut unique,
                        primary: &mut primary,
                        exclusion: &mut exclusion,
                        immediate: &mut immediate,
                        clustered: &mut clustered,
                        valid: &mut valid,
                        check_xmin: &mut check_xmin,
                        ready: &mut ready,
                        live: &mut live,
                        replident: &mut replident,
                        indkeys: &mut indkeys,
                    },
                    IndexRowValues {
                        index_oid: primary_index_oid(namespace, table_name),
                        table_oid,
                        attnums: &primary_attnums,
                        is_unique: true,
                        is_primary: true,
                    },
                );
            }
            for index in &table.scalar_indexes {
                let Some(attnums) = scalar_index_attnums(&table, index) else {
                    continue;
                };
                push_index_row(
                    &mut IndexRowBuilders {
                        index_oids: &mut index_oids,
                        table_oids: &mut table_oids,
                        natts: &mut natts,
                        nkeyatts: &mut nkeyatts,
                        unique: &mut unique,
                        primary: &mut primary,
                        exclusion: &mut exclusion,
                        immediate: &mut immediate,
                        clustered: &mut clustered,
                        valid: &mut valid,
                        check_xmin: &mut check_xmin,
                        ready: &mut ready,
                        live: &mut live,
                        replident: &mut replident,
                        indkeys: &mut indkeys,
                    },
                    IndexRowValues {
                        index_oid: scalar_index_oid(namespace, table_name, &index.name),
                        table_oid,
                        attnums: &attnums,
                        is_unique: index.unique,
                        is_primary: false,
                    },
                );
            }
        }

        RecordBatch::try_new(
            self.schema(),
            vec![
                Arc::new(index_oids.finish()) as ArrayRef,
                Arc::new(table_oids.finish()) as ArrayRef,
                Arc::new(natts.finish()) as ArrayRef,
                Arc::new(nkeyatts.finish()) as ArrayRef,
                Arc::new(unique.finish()) as ArrayRef,
                Arc::new(primary.finish()) as ArrayRef,
                Arc::new(exclusion.finish()) as ArrayRef,
                Arc::new(immediate.finish()) as ArrayRef,
                Arc::new(clustered.finish()) as ArrayRef,
                Arc::new(valid.finish()) as ArrayRef,
                Arc::new(check_xmin.finish()) as ArrayRef,
                Arc::new(ready.finish()) as ArrayRef,
                Arc::new(live.finish()) as ArrayRef,
                Arc::new(replident.finish()) as ArrayRef,
                Arc::new(indkeys.finish()) as ArrayRef,
            ],
        )
        .map_err(|error| RegistryError::Other(format!("failed to build pg_index: {error}")))
    }
}

#[cfg(test)]
mod tests {
    use kalamdb_commons::{
        datatypes::KalamDataType,
        schemas::{
            ColumnDefinition, ScalarIndexDefinition, TableDefinition, TableOptions, TableType,
        },
        ColumnId, SchemaId, TableName,
    };

    use super::super::{scalar_index_attnums, scalar_index_oid};

    fn users_table() -> TableDefinition {
        let columns = vec![
            ColumnDefinition::simple(1, "id", 1, KalamDataType::Int),
            ColumnDefinition::simple(7, "first_name", 2, KalamDataType::Text),
        ];
        TableDefinition::new(
            SchemaId::new("directus"),
            TableName::new("directus_users"),
            TableType::Shared,
            columns,
            TableOptions::shared(),
            None,
        )
        .expect("table")
    }

    #[test]
    fn scalar_index_keys_use_column_ordinals() {
        let mut table = users_table();
        table.scalar_indexes.push(ScalarIndexDefinition::new(
            "directus_users_first_name_index",
            vec![ColumnId::new(7)],
            false,
        ));
        let attnums = scalar_index_attnums(&table, &table.scalar_indexes[0]).expect("attnums");
        assert_eq!(attnums, vec![2]);
        let oid = scalar_index_oid("directus", "directus_users", "directus_users_first_name_index");
        assert!(oid > 0);
    }

    #[test]
    fn scalar_index_with_a_missing_column_is_hidden() {
        let mut table = users_table();
        table.scalar_indexes.push(ScalarIndexDefinition::new(
            "missing",
            vec![ColumnId::new(99)],
            false,
        ));
        assert!(scalar_index_attnums(&table, &table.scalar_indexes[0]).is_none());
    }
}
