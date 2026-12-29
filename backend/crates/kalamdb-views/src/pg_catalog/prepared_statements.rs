//! Named protocol statements owned by the connection performing the scan.
use std::sync::Arc;

use datafusion::arrow::{
    array::{Array, BooleanArray, StringBuilder},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use kalamdb_commons::Role;
use kalamdb_session_datafusion::SessionConfigValues;

use crate::{error::RegistryError, pg_catalog::PgCatalogView};

#[derive(Debug)]
pub struct PreparedStatementsView;

impl PgCatalogView for PreparedStatementsView {
    fn name(&self) -> &'static str {
        "pg_prepared_statements"
    }

    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("statement", DataType::Utf8, false),
            Field::new("from_sql", DataType::Boolean, false),
        ]))
    }

    fn compute_batch(&self, role: Role) -> Result<RecordBatch, RegistryError> {
        self.compute_session_batch(role, None)
    }

    fn compute_session_batch(
        &self,
        _role: Role,
        settings: Option<&SessionConfigValues>,
    ) -> Result<RecordBatch, RegistryError> {
        let mut names = StringBuilder::new();
        let mut statements = StringBuilder::new();
        if let Some(settings) = settings {
            settings.visit_prepared_statements(&mut |name, sql| {
                names.append_value(name);
                statements.append_value(sql);
            });
        }
        let names = names.finish();
        // SQL PREPARE is unsupported. Entries come exclusively from PGWire Parse.
        let from_sql = BooleanArray::from(vec![false; names.len()]);
        RecordBatch::try_new(
            self.schema(),
            vec![
                Arc::new(names),
                Arc::new(statements.finish()),
                Arc::new(from_sql),
            ],
        )
        .map_err(|e| RegistryError::Other(format!("pg_prepared_statements: {e}")))
    }
}
