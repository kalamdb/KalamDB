//! Read the current DataFusion view at execution, including after REPLACE or DROP.
use std::{
    hash::{Hash, Hasher},
    sync::{Arc, Weak},
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{Array, Int64Array, StringArray, StringBuilder},
        datatypes::DataType,
    },
    catalog::CatalogProvider,
    error::{DataFusionError, Result},
    logical_expr::{
        async_udf::{AsyncScalarUDF, AsyncScalarUDFImpl},
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
        Volatility,
    },
};
use kalamdb_commons::models::TableId;
use kalamdb_session::is_admin_role;
use kalamdb_sql::parser::KalamParser;
use kalamdb_views::pg_catalog::views::sql_views;
use sqlparser::ast::{Expr, Statement};

use super::session_context::session_user;

#[derive(Debug)]
struct PgGetViewDef {
    catalog: Weak<dyn CatalogProvider>,
    signature: Signature,
}

impl PartialEq for PgGetViewDef {
    fn eq(&self, other: &Self) -> bool {
        self.catalog.ptr_eq(&other.catalog)
    }
}
impl Eq for PgGetViewDef {}
impl Hash for PgGetViewDef {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name().hash(state);
    }
}

pub fn pg_get_viewdef(catalog: &Arc<dyn CatalogProvider>) -> ScalarUDF {
    let signature = Signature::one_of(
        [DataType::Int64, DataType::Utf8]
            .into_iter()
            .flat_map(|t| {
                [
                    TypeSignature::Exact(vec![t.clone()]),
                    TypeSignature::Exact(vec![t, DataType::Boolean]),
                ]
            })
            .collect(),
        Volatility::Volatile,
    );
    AsyncScalarUDF::new(Arc::new(PgGetViewDef {
        catalog: Arc::downgrade(catalog),
        signature,
    }))
    .into_scalar_udf()
}

fn view_id(name: &str, default_schema: &str) -> Option<TableId> {
    match KalamParser::parse_expr(name).ok()? {
        Expr::Identifier(id) => TableId::try_from_strings(default_schema, &id.value).ok(),
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            TableId::try_from_strings(&parts[0].value, &parts[1].value).ok()
        },
        _ => None,
    }
}

impl ScalarUDFImpl for PgGetViewDef {
    fn name(&self) -> &str {
        "pg_get_viewdef"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Err(DataFusionError::Internal("pg_get_viewdef requires async execution".into()))
    }
}

#[async_trait]
impl AsyncScalarUDFImpl for PgGetViewDef {
    async fn invoke_async_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let role = session_user(&args, self.name())?.role;
        if !is_admin_role(role) || args.number_rows == 0 {
            return Ok(super::scalar::utf8_nulls(args.number_rows));
        }
        let catalog = self
            .catalog
            .upgrade()
            .ok_or_else(|| DataFusionError::Execution("view catalog unavailable".into()))?;
        let views = sql_views(catalog.as_ref(), role).await?;
        let input = args.args[0].clone().into_array(args.number_rows)?;
        let names = input.as_any().downcast_ref::<StringArray>();
        let oids = input.as_any().downcast_ref::<Int64Array>();
        let mut result = StringBuilder::new();
        for row in 0..args.number_rows {
            let view = if input.is_null(row) {
                None
            } else if let Some(names) = names {
                view_id(names.value(row), &args.config_options.catalog.default_schema)
                    .and_then(|id| views.iter().find(|v| v.id == id))
            } else {
                oids.and_then(|ids| views.iter().find(|v| v.oid == ids.value(row)))
            };
            let body = view
                .and_then(|v| v.provider.get_table_definition())
                .and_then(|sql| KalamParser::parse_one(sql).ok())
                .and_then(|stmt| match stmt {
                    Statement::CreateView(view) => Some(view.query.to_string()),
                    Statement::Query(query) => Some(query.to_string()),
                    _ => None,
                });
            result.append_option(body);
        }
        Ok(ColumnarValue::Array(Arc::new(result.finish())))
    }
}
