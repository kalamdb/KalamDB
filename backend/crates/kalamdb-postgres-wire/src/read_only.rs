//! Access mode applies at execution, including for portals parsed before BEGIN.
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Query, Select, SetExpr, Statement, TransactionAccessMode, TransactionMode, Visit, Visitor,
};
use kalamdb_core::sql::executor::PreparedExecutionStatement;
use kalamdb_sql::{classifier::SqlStatementKind, parser::KalamParser};

pub(super) fn begin_read_only(sql: &str) -> Result<bool, String> {
    let Statement::StartTransaction { modes, .. } =
        KalamParser::parse_one(sql).map_err(|e| e.to_string())?
    else {
        return Err("expected BEGIN or START TRANSACTION".into());
    };
    Ok(modes.contains(&TransactionMode::AccessMode(TransactionAccessMode::ReadOnly)))
}

pub(super) fn allows_read_only(metadata: &PreparedExecutionStatement) -> bool {
    let Some(statement) = metadata.classified_statement.as_ref() else {
        return false;
    };
    match statement.kind() {
        SqlStatementKind::Select => metadata
            .datafusion_statement
            .as_deref()
            .is_some_and(|stmt| stmt.visit(&mut ReadOnlyQuery).is_continue()),
        SqlStatementKind::PostgresSetting(_)
        | SqlStatementKind::SetSearchPath(_)
        | SqlStatementKind::UseSchema(_)
        | SqlStatementKind::Savepoint(_)
        | SqlStatementKind::ReleaseSavepoint(_)
        | SqlStatementKind::RollbackToSavepoint(_)
        | SqlStatementKind::ShowSchemas(_)
        | SqlStatementKind::ShowTables(_)
        | SqlStatementKind::DescribeTable(_) => true,
        _ => false,
    }
}

struct ReadOnlyQuery;

impl Visitor for ReadOnlyQuery {
    type Break = ();

    fn pre_visit_statement(&mut self, stmt: &Statement) -> ControlFlow<()> {
        if !matches!(stmt, Statement::Query(_)) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if !query.locks.is_empty() {
            return ControlFlow::Break(());
        }
        if !matches!(
            query.body.as_ref(),
            SetExpr::Select(_)
                | SetExpr::Query(_)
                | SetExpr::SetOperation { .. }
                | SetExpr::Values(_)
                | SetExpr::Table(_)
        ) {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        if select.into.is_some() {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if let Expr::Function(call) = expr {
            if let Some(name) = call.name.0.last().and_then(|part| part.as_ident()) {
                // These volatile functions can persist changes even in a SELECT.
                // Checking the trailing identifier matches both unqualified and
                // schema-qualified calls (e.g. `setval` and `pg_catalog.setval`).
                if ["setval", "nextval", "file_put", "file_delete"]
                    .iter()
                    .any(|function| name.value.eq_ignore_ascii_case(function))
                {
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    }
}
