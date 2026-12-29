use std::sync::Arc;

use datafusion::arrow::{
    array::{ArrayRef, StringBuilder},
    datatypes::SchemaRef,
    record_batch::RecordBatch,
};
use datafusion::{
    catalog::CatalogProvider,
    datasource::{TableProvider, TableType},
    error::Result as DataFusionResult,
};
use kalamdb_commons::{
    models::{SchemaId, TableId},
    Role,
};
use kalamdb_macros::table;
use kalamdb_session::is_admin_role;
use kalamdb_system::SystemTablesRegistry;

use crate::{
    error::RegistryError,
    pg_catalog::{relation_is_view, visible_table_definitions, PgCatalogView},
};

#[table(
    name = "pg_views",
    namespace = SchemaId::pg_catalog(),
    view = true,
    comment = "Views"
)]
#[derive(Debug)]
struct PgViewsRow {
    /// Schema name
    schemaname: String,
    /// View name
    viewname: String,
    /// View owner
    viewowner: String,
    /// View definition
    definition: Option<String>,
}

fn schema() -> SchemaRef {
    PgViewsRow::arrow_schema()
}

#[derive(Debug)]
pub struct PgViewsView {
    system_registry: Arc<SystemTablesRegistry>,
}

impl PgViewsView {
    pub fn new(system_registry: Arc<SystemTablesRegistry>) -> Self {
        Self { system_registry }
    }
}

impl PgCatalogView for PgViewsView {
    fn name(&self) -> &'static str {
        "pg_views"
    }

    fn schema(&self) -> SchemaRef {
        schema()
    }

    fn compute_batch(&self, role: Role) -> Result<RecordBatch, RegistryError> {
        let mut schema_names = StringBuilder::new();
        let mut view_names = StringBuilder::new();
        let mut view_owners = StringBuilder::new();
        let mut definitions = StringBuilder::new();

        for table in visible_table_definitions(&self.system_registry, role)? {
            if !relation_is_view(&table) {
                continue;
            }
            schema_names.append_value(table.namespace_id.as_str());
            view_names.append_value(table.table_name.as_str());
            view_owners.append_value("kalam");
            definitions.append_null();
        }

        RecordBatch::try_new(
            self.schema(),
            vec![
                Arc::new(schema_names.finish()) as ArrayRef,
                Arc::new(view_names.finish()) as ArrayRef,
                Arc::new(view_owners.finish()) as ArrayRef,
                Arc::new(definitions.finish()) as ArrayRef,
            ],
        )
        .map_err(|error| RegistryError::Other(format!("failed to build pg_views: {error}")))
    }
}

/// Live SQL views only. System relations are already projected by the registry.
pub struct SqlView {
    pub id: TableId,
    pub oid: i64,
    pub provider: Arc<dyn TableProvider>,
}

pub async fn sql_views(
    catalog: &dyn CatalogProvider,
    role: Role,
) -> DataFusionResult<Vec<SqlView>> {
    let mut views = Vec::new();
    if role == Role::Anonymous {
        return Ok(views);
    }
    for namespace in catalog.schema_names() {
        if SchemaId::is_system_schema_name(&namespace)
            || SchemaId::is_client_catalog_name(&namespace)
        {
            continue;
        }
        let Some(schema) = catalog.schema(&namespace) else {
            continue;
        };
        for name in schema.table_names() {
            let Some(provider) = schema.table(&name).await? else {
                continue;
            };
            if provider.table_type() != TableType::View || provider.get_table_definition().is_none()
            {
                continue;
            }
            let Ok(id) = TableId::try_from_strings(&namespace, &name) else {
                continue;
            };
            views.push(SqlView {
                id,
                oid: super::class_oid(&namespace, &name),
                provider,
            });
        }
    }
    Ok(views)
}

pub(super) fn view_rows(views: &[SqlView], role: Role) -> RecordBatch {
    let rows = views
        .iter()
        .map(|view| PgViewsRow {
            schemaname: view.id.namespace_id().as_str().to_owned(),
            viewname: view.id.table_name().as_str().to_owned(),
            viewowner: "kalam".to_owned(),
            definition: if is_admin_role(role) {
                view.provider.get_table_definition().map(str::to_owned)
            } else {
                None
            },
        })
        .collect::<Vec<_>>();
    PgViewsRow::to_batch(&rows)
}
