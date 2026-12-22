//! DROP VIEW uses DataFusion's view-only deregistration on the shared catalog.
use std::sync::Arc;

use datafusion::{
    common::{DFSchema, TableReference},
    logical_expr::{DdlStatement, DropView, LogicalPlan},
};
use kalamdb_core::{
    app_context::AppContext,
    error::KalamDbError,
    error_extensions::KalamDbResultExt,
    sql::{
        context::{ExecutionContext, ExecutionResult, ScalarValue},
        executor::handlers::TypedStatementHandler,
    },
};
use kalamdb_session::can_create_view;
use kalamdb_sql::ddl::DropViewStatement;

pub struct DropViewHandler {
    app_context: Arc<AppContext>,
}
impl DropViewHandler {
    pub fn new(app_context: Arc<AppContext>) -> Self {
        Self { app_context }
    }
}

impl TypedStatementHandler<DropViewStatement> for DropViewHandler {
    async fn execute(
        &self,
        statement: DropViewStatement,
        _params: Vec<ScalarValue>,
        _context: &ExecutionContext,
    ) -> Result<ExecutionResult, KalamDbError> {
        let name = TableReference::partial(
            statement.id.namespace_id().as_str(),
            statement.id.table_name().as_str(),
        );
        let plan = LogicalPlan::Ddl(DdlStatement::DropView(DropView {
            name,
            if_exists: statement.if_exists,
            schema: Arc::new(DFSchema::empty()),
        }));
        self.app_context
            .base_session_context()
            .execute_logical_plan(plan)
            .await
            .into_execution_error("Failed to drop view")?
            .collect()
            .await
            .into_execution_error("Failed to drop view")?;
        Ok(ExecutionResult::Success {
            message: "DROP VIEW".into(),
        })
    }

    async fn check_authorization(
        &self,
        _statement: &DropViewStatement,
        context: &ExecutionContext,
    ) -> Result<(), KalamDbError> {
        if can_create_view(context.user_role()) {
            Ok(())
        } else {
            Err(KalamDbError::Unauthorized("Only DBA or System roles can drop views".into()))
        }
    }
}
