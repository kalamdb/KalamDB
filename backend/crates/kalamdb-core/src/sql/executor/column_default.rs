//! Column `DEFAULT` evaluation for statements other than INSERT.

use std::sync::Arc;

use datafusion::scalar::ScalarValue;
use kalamdb_commons::{schemas::ColumnDefault, TableId};

use super::{
    handler_registry::SqlHandlerFuture,
    transaction_batch_insert::{
        materialize_prepared_default, prepare_default_template, prepare_statement_default,
        PreparedDefaultValue,
    },
};
use crate::{app_context::AppContext, error::KalamDbError, sql::ExecutionContext};

/// One column default, evaluated with the same rules as an omitted INSERT column.
pub struct ColumnDefaultEvaluator<'a> {
    prepared: PreparedDefaultValue,
    app_context: &'a Arc<AppContext>,
    exec_ctx: &'a ExecutionContext,
    table_id: &'a TableId,
}

impl<'a> ColumnDefaultEvaluator<'a> {
    pub fn prepare(
        default_value: &ColumnDefault,
        app_context: &'a Arc<AppContext>,
        exec_ctx: &'a ExecutionContext,
        table_id: &'a TableId,
    ) -> Result<Self, KalamDbError> {
        let template = prepare_default_template(default_value)?;
        Ok(Self {
            prepared: prepare_statement_default(&template, exec_ctx)?,
            app_context,
            exec_ctx,
            table_id,
        })
    }

    /// Value for one row. Volatile functions run again on every call.
    ///
    /// Boxed so callers do not hit the type recursion limit through the SQL executor.
    pub fn next_value(&self) -> SqlHandlerFuture<'_, Result<ScalarValue, KalamDbError>> {
        Box::pin(materialize_prepared_default(
            &self.prepared,
            self.exec_ctx,
            self.app_context,
            self.table_id,
        ))
    }
}
