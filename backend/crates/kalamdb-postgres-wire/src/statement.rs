use std::sync::Arc;

use async_trait::async_trait;
use datafusion::logical_expr::LogicalPlan;
use kalamdb_commons::models::UserId;
use kalamdb_core::{
    app_context::AppContext,
    sql::{
        executor::{
            parameter_binding::max_placeholder_index, PreparedExecutionStatement, SqlExecutor,
        },
        functions::classify_postgres_show,
        ExecutionContext,
    },
};
use kalamdb_sql::{
    classifier::SqlStatementKind, rewrite_explain_for_datafusion, PostgresExplainFormat,
};
use pgwire::{
    api::{
        portal::Format,
        results::{FieldFormat, FieldInfo},
        stmt::QueryParser,
        ClientInfo, Type,
    },
    error::PgWireResult,
};

use crate::{
    connection::WireConnectionState,
    pg_types::{pg_type_for_arrow, pg_type_for_field},
    row_encoder::{build_cached_result_layout, CachedWireResultLayout},
    sql_exec::{pg_error, WireSqlExecutor},
};

/// Prepared statement cached at PostgreSQL wire Parse time.
#[derive(Debug, Clone)]
pub struct WireCachedStatement {
    pub metadata: PreparedExecutionStatement,
    pub(crate) delegated_user: Option<UserId>,
    pub parameter_types: Vec<Type>,
    /// Result columns resolved at Parse/Describe time (empty = NoData).
    pub result_columns: Vec<WireResultColumn>,
    /// Pre-built wire field layout reused across repeated executes.
    pub(crate) cached_result_layout: Option<CachedWireResultLayout>,
}

/// Name + PostgreSQL type for one result column.
#[derive(Debug, Clone)]
pub struct WireResultColumn {
    pub name: String,
    pub datatype: Type,
}

#[derive(Clone)]
pub struct KalamQueryParser {
    app_context: Arc<AppContext>,
    sql_executor: Arc<SqlExecutor>,
}

impl KalamQueryParser {
    pub fn new(app_context: Arc<AppContext>, sql_executor: Arc<SqlExecutor>) -> Self {
        Self {
            app_context,
            sql_executor,
        }
    }
}

#[async_trait]
impl QueryParser for KalamQueryParser {
    type Statement = WireCachedStatement;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let state = client
            .session_extensions()
            .get::<WireConnectionState>()
            .ok_or_else(|| pg_error("wire connection state is missing"))?;

        let (metadata, delegated_user, exec_ctx) =
            WireSqlExecutor::prepare_statement(&self.app_context, &self.sql_executor, &state, sql)
                .await?;
        let (parameter_types, result_columns, cached_result_layout) =
            self.prepared_metadata(&metadata, &exec_ctx, _types).await;

        Ok(Some(WireCachedStatement {
            metadata,
            delegated_user,
            parameter_types,
            result_columns,
            cached_result_layout,
        }))
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        Ok(stmt.parameter_types.clone())
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        Ok(stmt
            .result_columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let format =
                    column_format.map(|fmt| fmt.format_for(index)).unwrap_or(FieldFormat::Text);
                FieldInfo::new(column.name.clone(), None, None, column.datatype.clone(), format)
            })
            .collect())
    }
}

impl KalamQueryParser {
    /// Parameter types and result columns from one executor plan.
    async fn prepared_metadata(
        &self,
        metadata: &PreparedExecutionStatement,
        exec_ctx: &ExecutionContext,
        hinted_types: &[Option<Type>],
    ) -> (Vec<Type>, Vec<WireResultColumn>, Option<CachedWireResultLayout>) {
        let sql = metadata.sql.as_str();
        let shown = classify_postgres_show(sql);
        let count = max_placeholder_index(sql);
        if count == 0 {
            if let Some(name) = shown.clone() {
                return (
                    Vec::new(),
                    vec![WireResultColumn {
                        name,
                        datatype: Type::TEXT,
                    }],
                    None,
                );
            }
        }

        // Parenthesized EXPLAIN returns a single reshaped column. Describe
        // must agree with the execution result, including the JSON wire OID.
        if sql.trim_start().get(..7).is_some_and(|s| s.eq_ignore_ascii_case("explain")) {
            if let Ok(Some(explain)) = rewrite_explain_for_datafusion(sql) {
                let datatype = match explain.format {
                    PostgresExplainFormat::Json => Type::JSON,
                    PostgresExplainFormat::Text => Type::TEXT,
                };
                let params = (0..count)
                    .map(|i| hinted_types.get(i).cloned().flatten().unwrap_or(Type::TEXT))
                    .collect();
                return (
                    params,
                    vec![WireResultColumn {
                        name: "QUERY PLAN".into(),
                        datatype,
                    }],
                    None,
                );
            }
        }

        if let Some(describe) = metadata
            .parsed_dml
            .as_deref()
            .and_then(kalamdb_sql::returning_describe_statement)
        {
            if let Ok(plan) =
                self.sql_executor.logical_plan_for_statement(&describe, exec_ctx).await
            {
                let parameter_types = (0..count)
                    .map(|index| {
                        hinted_types.get(index).and_then(|ty| ty.clone()).unwrap_or(Type::TEXT)
                    })
                    .collect();
                let columns = plan
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| WireResultColumn {
                        name: field.name().to_string(),
                        datatype: pg_type_for_field(field).unwrap_or(Type::TEXT),
                    })
                    .collect();
                let layout = build_cached_result_layout(Arc::clone(plan.schema().inner()));
                return (parameter_types, columns, layout);
            }
        }

        let Ok(plan) = self.sql_executor.logical_plan_for_metadata(metadata, exec_ctx).await else {
            let columns = shown
                .map(|name| WireResultColumn {
                    name,
                    datatype: Type::TEXT,
                })
                .into_iter()
                .collect();
            let parameter_types = (0..count)
                .map(|index| {
                    hinted_types.get(index).and_then(|ty| ty.clone()).unwrap_or(Type::TEXT)
                })
                .collect();
            return (parameter_types, columns, None);
        };

        let parameter_types = if count == 0 {
            Vec::new()
        } else {
            let mapped = plan.get_parameter_types().ok();
            let mut types = Vec::with_capacity(count);
            for index in 1..=count {
                let hinted = hinted_types.get(index - 1).and_then(|ty| ty.clone());
                let parameter_id = format!("${index}");
                types.push(hinted.unwrap_or_else(|| {
                    mapped
                        .as_ref()
                        .and_then(|parameter_types| parameter_types.get(&parameter_id))
                        .and_then(|data_type| data_type.as_ref())
                        .map(pg_type_for_arrow)
                        .transpose()
                        .ok()
                        .flatten()
                        .unwrap_or(Type::TEXT)
                }));
            }
            types
        };

        // Describe the protocol response, rather than any internal DataFusion
        // columns. A successful RETURNING was described above.
        let plain_dml = metadata.classified_statement.as_ref().is_some_and(|statement| {
            matches!(
                statement.kind(),
                SqlStatementKind::Insert(_)
                    | SqlStatementKind::Update(_)
                    | SqlStatementKind::Delete(_)
            )
        });
        if plain_dml || matches!(&plan, LogicalPlan::Dml(_) | LogicalPlan::Ddl(_)) {
            return (parameter_types, Vec::new(), None);
        }

        let (columns, layout) = if let Some(name) = shown {
            (
                vec![WireResultColumn {
                    name,
                    datatype: Type::TEXT,
                }],
                None,
            )
        } else {
            let columns = plan
                .schema()
                .fields()
                .iter()
                .map(|field| WireResultColumn {
                    name: field.name().to_string(),
                    datatype: pg_type_for_field(field).unwrap_or(Type::TEXT),
                })
                .collect();
            let layout = build_cached_result_layout(Arc::clone(plan.schema().inner()));
            (columns, layout)
        };
        (parameter_types, columns, layout)
    }
}
