#![expect(clippy::result_large_err)] // actix HttpResponse as Err
use std::time::Instant;

use actix_web::HttpResponse;
use kalamdb_commons::models::UserId;
use kalamdb_core::{
    error::KalamDbError,
    sql::{
        context::ExecutionContext,
        executor::{PreparedExecutionStatement, SqlExecutor},
        SqlImpersonationService,
    },
};
use kalamdb_sql::classifier::SqlStatementKind;

use super::{
    models::{ErrorCode, SqlResponse},
    request::took_ms,
};

#[derive(Debug)]
pub(super) struct ParsedExecutionStatement {
    pub(super) sql: String,
    pub(super) execute_as_username: Option<String>,
}

#[derive(Debug)]
pub(super) struct PreparedApiExecutionStatement {
    pub(super) execute_as_username: Option<String>,
    pub(super) prepared_statement: PreparedExecutionStatement,
}

pub(super) fn authorized_username(exec_ctx: &ExecutionContext) -> String {
    exec_ctx.user_id().as_str().to_string()
}

#[inline]
pub(super) fn resolve_result_username(
    authorized_username: &str,
    execute_as_username: Option<&str>,
) -> String {
    execute_as_username
        .map(str::to_string)
        .unwrap_or_else(|| authorized_username.to_string())
}

pub(super) async fn resolve_execute_as_user(
    statement: &PreparedApiExecutionStatement,
    impersonation_service: &SqlImpersonationService,
    exec_ctx: &ExecutionContext,
) -> Result<Option<UserId>, KalamDbError> {
    match statement.execute_as_username.as_ref() {
        Some(target_username) => impersonation_service
            .resolve_execute_as_user(exec_ctx.user_id(), exec_ctx.user_role(), target_username)
            .await
            .map(Some),
        None => Ok(None),
    }
}

pub(super) fn parse_execute_statement(statement: &str) -> Result<ParsedExecutionStatement, String> {
    let trimmed = statement.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err("Empty SQL statement".to_string());
    }

    match kalamdb_sql::execute_as::parse_execute_as(statement)? {
        Some(envelope) => Ok(ParsedExecutionStatement {
            sql: envelope.inner_sql,
            execute_as_username: Some(envelope.username),
        }),
        None => Ok(ParsedExecutionStatement {
            sql: trimmed.to_string(),
            execute_as_username: None,
        }),
    }
}

pub(super) fn prepare_metadata_or_http_error(
    sql_executor: &SqlExecutor,
    sql: &str,
    exec_ctx: &ExecutionContext,
    start_time: Instant,
) -> Result<PreparedExecutionStatement, HttpResponse> {
    sql_executor
        .prepare_statement_metadata(sql, exec_ctx)
        .map_err(|err| map_classification_error(err, start_time, exec_ctx.is_admin()))
}

fn map_classification_error(
    err: kalamdb_sql::classifier::StatementClassificationError,
    start_time: Instant,
    is_admin: bool,
) -> HttpResponse {
    let message = err.user_message().to_string();
    match err {
        kalamdb_sql::classifier::StatementClassificationError::Unauthorized(_) => {
            HttpResponse::Forbidden().json(SqlResponse::error_for_privilege(
                ErrorCode::PermissionDenied,
                &message,
                took_ms(start_time),
                is_admin,
            ))
        },
        kalamdb_sql::classifier::StatementClassificationError::InvalidSql { .. } => {
            HttpResponse::BadRequest().json(SqlResponse::error_for_privilege(
                ErrorCode::InvalidSql,
                &message,
                took_ms(start_time),
                is_admin,
            ))
        },
    }
}

fn fast_single_statement_sql(sql: &str) -> Option<&str> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return None;
    }

    let statement = trimmed.strip_suffix(';').map(str::trim_end).unwrap_or(trimmed);
    if statement.is_empty() {
        return None;
    }

    if statement.as_bytes().contains(&b';') {
        return None;
    }

    if statement.contains("--") || statement.contains("/*") || statement.contains("*/") {
        return None;
    }

    Some(statement)
}

fn prepare_api_statement(
    raw_statement: &str,
    exec_ctx: &ExecutionContext,
    sql_executor: &SqlExecutor,
    start_time: Instant,
    light: bool,
) -> Result<PreparedApiExecutionStatement, HttpResponse> {
    let parsed = parse_execute_statement(raw_statement).map_err(|err| {
        HttpResponse::BadRequest().json(SqlResponse::error_for_privilege(
            ErrorCode::InvalidInput,
            &err,
            took_ms(start_time),
            exec_ctx.is_admin(),
        ))
    })?;

    let prepared_statement = if light {
        sql_executor.prepare_statement_metadata_light(&parsed.sql, exec_ctx)
    } else {
        sql_executor.prepare_statement_metadata(&parsed.sql, exec_ctx)
    }
    .map_err(|err| map_classification_error(err, start_time, exec_ctx.is_admin()))?;

    Ok(PreparedApiExecutionStatement {
        execute_as_username: parsed.execute_as_username,
        prepared_statement,
    })
}

pub(super) fn split_and_prepare_statements(
    sql: &str,
    exec_ctx: &ExecutionContext,
    sql_executor: &SqlExecutor,
    start_time: Instant,
) -> Result<Vec<PreparedApiExecutionStatement>, HttpResponse> {
    split_and_prepare_statements_with_depth(sql, exec_ctx, sql_executor, start_time, false)
}

pub(super) fn split_and_prepare_statements_light(
    sql: &str,
    exec_ctx: &ExecutionContext,
    sql_executor: &SqlExecutor,
    start_time: Instant,
) -> Result<Vec<PreparedApiExecutionStatement>, HttpResponse> {
    split_and_prepare_statements_with_depth(sql, exec_ctx, sql_executor, start_time, true)
}

fn split_and_prepare_statements_with_depth(
    sql: &str,
    exec_ctx: &ExecutionContext,
    sql_executor: &SqlExecutor,
    start_time: Instant,
    light: bool,
) -> Result<Vec<PreparedApiExecutionStatement>, HttpResponse> {
    if let Some(single_statement) = fast_single_statement_sql(sql) {
        return Ok(vec![prepare_api_statement(
            single_statement,
            exec_ctx,
            sql_executor,
            start_time,
            light,
        )?]);
    }

    let raw_statements = kalamdb_sql::split_statements(sql).map_err(|err| {
        let message = err.to_string();
        HttpResponse::BadRequest().json(SqlResponse::error_for_privilege(
            ErrorCode::BatchParseError,
            &message,
            took_ms(start_time),
            exec_ctx.is_admin(),
        ))
    })?;

    if raw_statements.is_empty() {
        return Err(HttpResponse::BadRequest().json(SqlResponse::error_for_privilege(
            ErrorCode::EmptySql,
            "No SQL statements provided",
            took_ms(start_time),
            exec_ctx.is_admin(),
        )));
    }

    let mut prepared = Vec::with_capacity(raw_statements.len());
    let mut prepare_ctx = exec_ctx.clone();

    for raw_statement in &raw_statements {
        let prepared_stmt =
            prepare_api_statement(raw_statement, &prepare_ctx, sql_executor, start_time, light)?;

        if let Some(classified) = prepared_stmt.prepared_statement.classified_statement.as_ref() {
            if let SqlStatementKind::UseSchema(stmt) = classified.kind() {
                prepare_ctx = prepare_ctx.clone().with_namespace_id(stmt.namespace.clone());
            }
        }

        prepared.push(prepared_stmt);
    }

    Ok(prepared)
}

#[cfg(test)]
mod tests {
    use super::{fast_single_statement_sql, parse_execute_statement, resolve_result_username};

    #[test]
    fn fast_single_statement_sql_trims_optional_trailing_semicolon() {
        assert_eq!(fast_single_statement_sql(" SELECT 1 ;  "), Some("SELECT 1"));
        assert_eq!(fast_single_statement_sql("SELECT 1"), Some("SELECT 1"));
    }

    #[test]
    fn fast_single_statement_sql_falls_back_for_embedded_semicolons() {
        assert_eq!(fast_single_statement_sql("SELECT 1; SELECT 2"), None);
        assert_eq!(fast_single_statement_sql("SELECT ';'"), None);
    }

    #[test]
    fn fast_single_statement_sql_falls_back_for_comments() {
        assert_eq!(fast_single_statement_sql("SELECT 1 -- trailing"), None);
        assert_eq!(fast_single_statement_sql("SELECT 1 /* comment */"), None);
    }

    #[test]
    fn parse_execute_as_user_wrapper() {
        let parsed = parse_execute_statement(
            "EXECUTE AS USER 'alice' (SELECT * FROM default.todos WHERE id = 1);",
        )
        .expect("wrapper should parse");

        assert_eq!(parsed.execute_as_username, Some("alice".to_string()));
        assert_eq!(parsed.sql, "SELECT * FROM default.todos WHERE id = 1");
    }

    #[test]
    fn reject_multi_statement_inside_wrapper() {
        let err = parse_execute_statement("EXECUTE AS USER 'alice' (SELECT 1; SELECT 2)")
            .expect_err("multiple statements should be rejected");
        assert!(err.contains("single SQL statement"));
    }

    #[test]
    fn parse_execute_as_user_bare_username() {
        let parsed = parse_execute_statement(
            "EXECUTE AS USER alice (SELECT * FROM default.todos WHERE id = 1);",
        )
        .expect("bare username should parse");

        assert_eq!(parsed.execute_as_username, Some("alice".to_string()));
        assert_eq!(parsed.sql, "SELECT * FROM default.todos WHERE id = 1");
    }

    #[test]
    fn parse_execute_as_user_bare_case_insensitive() {
        let parsed =
            parse_execute_statement("execute as user bob (INSERT INTO default.t VALUES (1))")
                .expect("case-insensitive bare username should parse");

        assert_eq!(parsed.execute_as_username, Some("bob".to_string()));
        assert_eq!(parsed.sql, "INSERT INTO default.t VALUES (1)");
    }

    #[test]
    fn parse_execute_as_short_alias_quoted_username() {
        let parsed = parse_execute_statement(
            "EXECUTE AS 'alice' (SELECT * FROM default.todos WHERE id = 1);",
        )
        .expect("short alias with quoted username should parse");

        assert_eq!(parsed.execute_as_username, Some("alice".to_string()));
        assert_eq!(parsed.sql, "SELECT * FROM default.todos WHERE id = 1");
    }

    #[test]
    fn parse_execute_as_short_alias_bare_username() {
        let parsed = parse_execute_statement("execute as bob (INSERT INTO default.t VALUES (1))")
            .expect("short alias with bare username should parse");

        assert_eq!(parsed.execute_as_username, Some("bob".to_string()));
        assert_eq!(parsed.sql, "INSERT INTO default.t VALUES (1)");
    }

    #[test]
    fn parse_execute_as_user_bare_no_space_before_paren() {
        let parsed = parse_execute_statement("EXECUTE AS USER alice(SELECT 1)")
            .expect("bare username immediately followed by '(' should parse");

        assert_eq!(parsed.execute_as_username, Some("alice".to_string()));
        assert_eq!(parsed.sql, "SELECT 1");
    }

    #[test]
    fn passthrough_non_wrapper_statement() {
        let parsed = parse_execute_statement("SELECT * FROM default.todos WHERE id = 10")
            .expect("statement should pass through");
        assert!(parsed.execute_as_username.is_none());
        assert_eq!(parsed.sql, "SELECT * FROM default.todos WHERE id = 10");
    }

    #[test]
    fn resolve_result_username_uses_authorized_when_no_execute_as() {
        let authorized = "admin_user".to_string();
        let actual = resolve_result_username(&authorized, None);
        assert_eq!(actual, authorized);
    }

    #[test]
    fn resolve_result_username_uses_execute_as_when_present() {
        let authorized = "admin_user".to_string();
        let execute_as = "alice".to_string();
        let actual = resolve_result_username(&authorized, Some(&execute_as));
        assert_eq!(actual, execute_as);
    }
}
