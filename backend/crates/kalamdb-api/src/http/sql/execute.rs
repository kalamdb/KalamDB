//! SQL execution handler for the `/v1/api/sql` REST API endpoint
//!
//! The main handler [`execute_sql_v1`] is decomposed into focused parsing and
//! execution helpers to keep each function small and testable:
//!
//! - [`parse_execute_statement`] – EXECUTE AS USER envelope parsing
//! - [`parse_incoming_payload`] – JSON / multipart payload extraction
//! - [`validate_sql_length`] – length guard
//! - [`split_sql_statements`] and [`prepare_statements`] – bounded split → parse → classify pipeline
//! - [`classify_sql`] – single-statement classification with error mapping
//! - [`execute_file_upload_path`] – file-upload specific execution branch
//! - [`execute_batch_path`] – normal (possibly multi-statement) execution branch
//!
//! ## Performance notes
//!
//! - `extract_file_placeholders` is called **once** in the handler; the result is passed into
//!   `execute_file_upload_path` to avoid rescanning.
//! - `req_for_forward` moves `sql` and `params` into the non-file path so a later leader forward
//!   does not copy them again.
//! - In the batch loop, `params` is **moved** on the last iteration instead of cloned, eliminating
//!   one allocation per single-statement request (>90% of traffic).
//! - Content-type detection uses ASCII-case-insensitive comparison without allocating a lowercase
//!   copy.
//! - `EXECUTE AS USER` prefix detection uses a fixed-length slice comparison instead of uppercasing
//!   the entire input string.

#![expect(clippy::result_large_err)] // actix HttpResponse as Err
use std::{future::Future, sync::Arc, time::Instant};

use actix_web::{post, web, HttpRequest, HttpResponse, Responder};
use kalamdb_auth::AuthSessionExtractor;
use kalamdb_commons::models::SchemaId;
use kalamdb_core::{
    app_context::AppContext,
    sql::{context::ExecutionContext, executor::SqlExecutor, SqlImpersonationService},
};
use kalamdb_jobs::health_monitor::record_activity_now;
use kalamdb_observability::stage_trace::{stage_guard, SqlStage};
use kalamdb_raft::GroupId;
use kalamdb_session::AuthSession;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    execution_paths::{execute_batch_path, execute_file_upload_path},
    file_utils::{extract_file_placeholders, sql_may_contain_file_placeholder},
    forward::{forward_sql_if_follower, prepared_statement_target_group},
    helpers::parse_scalar_params,
    models::{ErrorCode, QueryRequest, SqlResponse},
    request::{parse_incoming_payload, took_ms, validate_sql_length},
    statements::{
        authorized_username, prepare_statements, split_sql_statements,
        PreparedApiExecutionStatement, MAX_SQL_BATCH_STATEMENTS,
    },
};
use crate::{http::client_cancel::HttpClientCancel, limiter::RateLimiter};

#[inline]
fn batch_requires_request_id(prepared_statements: &[PreparedApiExecutionStatement]) -> bool {
    prepared_statements.iter().any(|statement| {
        statement
            .prepared_statement
            .classified_statement
            .as_ref()
            .is_some_and(|classified| {
                matches!(
                    classified.kind(),
                    &kalamdb_sql::classifier::SqlStatementKind::BeginTransaction
                        | &kalamdb_sql::classifier::SqlStatementKind::CommitTransaction
                        | &kalamdb_sql::classifier::SqlStatementKind::RollbackTransaction
                )
            })
    })
}

fn reject_unauthorized_prepared_statements(
    prepared_statements: &[PreparedApiExecutionStatement],
    exec_ctx: &ExecutionContext,
    start_time: Instant,
) -> Option<HttpResponse> {
    for statement in prepared_statements {
        let Some(classified) = statement.prepared_statement.classified_statement.as_ref() else {
            continue;
        };

        if let Err(message) = classified.check_authorization(exec_ctx.user_role()) {
            return Some(HttpResponse::Forbidden().json(SqlResponse::error_for_privilege(
                ErrorCode::PermissionDenied,
                &message,
                took_ms(start_time),
                exec_ctx.is_admin(),
            )));
        }
    }

    None
}

fn is_system_catalog_read(sql: &str) -> bool {
    // Fast zero-allocation guard: skip heap work unless this short query mentions `system`.
    if sql.len() > 512 || !sql.as_bytes().windows(6).any(|w| w.eq_ignore_ascii_case(b"system")) {
        return false;
    }
    let compact: String = sql
        .chars()
        .filter(|ch| !ch.is_whitespace() && *ch != '"')
        .flat_map(|ch| ch.to_lowercase())
        .collect();
    let starts_read = compact.starts_with("select") || compact.starts_with("with");
    if !starts_read || compact.contains("join") {
        return false;
    }
    // Column names such as created_at and updated_at must not look like DDL.
    if [
        "insert", "delete", "truncate", "alter", "drop", "call", "grant", "copy",
    ]
    .iter()
    .any(|word| compact.contains(word))
    {
        return false;
    }
    // Dashboard polls read system.* on their own. Those must not keep idle trim from
    // returning the heap. A join into another schema still counts as real work.
    compact.contains("fromsystem.")
}

#[inline]
fn batch_is_pure_select(prepared_statements: &[PreparedApiExecutionStatement]) -> bool {
    !prepared_statements.is_empty()
        && prepared_statements.iter().all(|statement| {
            statement
                .prepared_statement
                .classified_statement
                .as_ref()
                .is_some_and(|classified| {
                    matches!(classified.kind(), &kalamdb_sql::classifier::SqlStatementKind::Select)
                })
        })
}

// ---------------------------------------------------------------------------
// Main handler
// ---------------------------------------------------------------------------

/// POST /v1/api/sql - Execute SQL statement(s)
///
/// Accepts either JSON or multipart/form-data payloads.
///
/// - JSON: `sql` plus optional `params` and `namespace_id`.
/// - Multipart: `sql`, optional `params` (JSON array), optional `namespace_id`, and file parts
///   named `file:<placeholder>` for FILE("name") placeholders.
///
/// Multiple statements can be separated by semicolons and will be executed sequentially.
/// File uploads require a single SQL statement.
///
/// # Authentication
/// Requires authentication via Authorization header with Bearer token.
/// Basic auth is not supported for this endpoint - use tokens only.
#[post("/sql")]
pub async fn execute_sql_v1(
    extractor: AuthSessionExtractor,
    http_req: HttpRequest,
    payload: web::Payload,
    app_context: web::Data<Arc<AppContext>>,
    sql_executor: web::Data<Arc<SqlExecutor>>,
    rate_limiter: Option<web::Data<Arc<RateLimiter>>>,
) -> impl Responder {
    let _handler = stage_guard(SqlStage::Handler);
    let start_time = Instant::now();
    let session: AuthSession = extractor.into();

    // 1. Rate limiting
    if let Some(ref limiter) = rate_limiter {
        if !limiter.check_query_rate(session.user_id()) {
            log::warn!(
                "Rate limit exceeded for user: {} (queries per second)",
                session.user_id().as_str()
            );
            return HttpResponse::TooManyRequests().json(SqlResponse::error(
                ErrorCode::RateLimitExceeded,
                "Too many queries per second. Please slow down.",
                took_ms(start_time),
            ));
        }
    }

    // 2. Parse payload (JSON or multipart)
    let parsed_payload = {
        let _parse = stage_guard(SqlStage::Parse);
        match parse_incoming_payload(&http_req, payload, app_context.get_ref(), start_time).await {
            Ok(p) => p,
            Err(resp) => return resp,
        }
    };

    let sql = parsed_payload.sql;
    let params_json = parsed_payload.params;
    let namespace_id = parsed_payload.namespace_id;
    let files = parsed_payload.files;
    let is_multipart = parsed_payload.is_multipart;
    let files_present = files.as_ref().is_some_and(|f| !f.is_empty());

    // 3. Validate SQL length
    if let Err(resp) = validate_sql_length(&sql, start_time) {
        return resp;
    }

    // 4. Build execution context
    let default_namespace = namespace_id.clone().unwrap_or_else(|| SchemaId::new("default"));
    let base_session = app_context.base_session_context();
    let mut exec_ctx = ExecutionContext::from_session(session, Arc::clone(&base_session))
        .with_namespace_id(default_namespace);

    // 5. Split with a hard count bound enforced before each statement allocation
    // and before any statement preparation.
    let file_upload_request = files_present || sql_may_contain_file_placeholder(&sql);
    let raw_statements = {
        let _prepare = stage_guard(SqlStage::Prepare);
        match split_sql_statements(&sql, &exec_ctx, start_time) {
            Ok(stmts) => stmts,
            Err(resp) => return resp,
        }
    };

    // The request admission above accounts for the first statement. Charge the
    // remaining bounded batch cost before statements are prepared or executed.
    if raw_statements.len() > 1 {
        if let Some(ref limiter) = rate_limiter {
            debug_assert!(raw_statements.len() <= MAX_SQL_BATCH_STATEMENTS);
            let additional_query_cost = u32::try_from(raw_statements.len() - 1).unwrap_or(u32::MAX);
            if !limiter.check_query_rate_cost(exec_ctx.user_id(), additional_query_cost) {
                log::warn!(
                    "Rate limit exceeded for user: {} (batch statement cost)",
                    exec_ctx.user_id().as_str()
                );
                return HttpResponse::TooManyRequests().json(SqlResponse::error(
                    ErrorCode::RateLimitExceeded,
                    "Too many queries per second. Please slow down.",
                    took_ms(start_time),
                ));
            }
        }
    }

    // FILE() uploads use light prepare (classify + table extract only) because
    // execute_file_upload_path fully prepares the substituted SQL before execution.
    let prepared_statements = {
        let _prepare = stage_guard(SqlStage::Prepare);
        match prepare_statements(
            &raw_statements,
            &exec_ctx,
            sql_executor.get_ref(),
            start_time,
            file_upload_request,
        ) {
            Ok(stmts) => stmts,
            Err(resp) => return resp,
        }
    };
    drop(raw_statements);

    // Dashboard polls of system.stats must not keep the process "busy", or idle
    // trim never returns the heap after a load burst.
    if file_upload_request
        || !batch_is_pure_select(&prepared_statements)
        || !is_system_catalog_read(&sql)
    {
        record_activity_now();
    }

    if let Some(resp) =
        reject_unauthorized_prepared_statements(&prepared_statements, &exec_ctx, start_time)
    {
        return resp;
    }

    if exec_ctx.request_id().is_none() && batch_requires_request_id(&prepared_statements) {
        exec_ctx = exec_ctx.with_request_id(Uuid::now_v7().to_string());
    }

    // 6. Multipart uploads cannot use the normal gRPC SQL forwarder because the
    // file payload is local to this HTTP request. Instead, reject early with a
    // standard leader hint before any file staging happens so the client can retry.
    if files_present {
        if let Some(target_group) = prepared_statements.iter().find_map(|statement| {
            prepared_statement_target_group(statement, app_context.get_ref(), exec_ctx.user_id())
        }) {
            if !app_context.executor().is_leader(target_group).await {
                let leader_addr = match target_group {
                    GroupId::DataSharedShard(_) => {
                        app_context.leader_addr_for_group(target_group).await
                    },
                    GroupId::DataUserShard(_) => {
                        app_context.leader_addr_for_user(exec_ctx.user_id()).await
                    },
                    _ => None,
                };
                let message = match leader_addr {
                    Some(addr) => format!("Not leader for shard. Leader: {}", addr),
                    None => "Not leader for shard. Leader unknown".to_string(),
                };
                return HttpResponse::ServiceUnavailable().json(SqlResponse::error(
                    ErrorCode::NotLeader,
                    &message,
                    took_ms(start_time),
                ));
            }
        }
    }

    // 7. Forward leader-routed operations to their actual group leader if this
    // node is a follower for the target group (non-file path). A node may be
    // Meta leader while another node leads the relevant data shard, so this
    // check must not be gated by Meta leadership.
    //
    // One connection token covers this forward and the statement below
    // (query, insert, update, transaction, or CALL). Dropping the future is
    // what stops the work, including a procedure running inside CALL.
    let cancel = client_cancel_token(&http_req);
    {
        let _forward = stage_guard(SqlStage::Forward);
        if !files_present {
            let forward = forward_sql_if_follower(
                &http_req,
                &sql,
                &params_json,
                &namespace_id,
                app_context.get_ref(),
                &prepared_statements,
                exec_ctx.user_id(),
                exec_ctx.request_id(),
            );
            match await_unless_client_gone(cancel.clone(), forward).await {
                Err(response) => return response,
                Ok(Some(response)) => return response,
                Ok(None) => {},
            }
        }
    }

    // 8. Parse query parameters
    let params = match parse_scalar_params(&params_json) {
        Ok(p) => p,
        Err(err) => {
            return HttpResponse::BadRequest().json(SqlResponse::error(
                ErrorCode::InvalidParameter,
                &err,
                took_ms(start_time),
            ));
        },
    };

    let auth_username = authorized_username(&exec_ctx);
    let impersonation_service = SqlImpersonationService::new(Arc::clone(app_context.get_ref()));

    // 9. Reject params with multi-statement batches
    if !params.is_empty() && prepared_statements.len() > 1 {
        return HttpResponse::BadRequest().json(SqlResponse::error(
            ErrorCode::ParamsWithBatch,
            "Parameters not supported with multi-statement batches",
            took_ms(start_time),
        ));
    }

    // 10. Dispatch to file-upload or batch execution path.
    let required_files = if file_upload_request {
        extract_file_placeholders(&sql)
    } else {
        Vec::new()
    };
    if file_upload_request {
        let schema_registry = app_context.schema_registry();
        let upload = execute_file_upload_path(
            is_multipart,
            files,
            &required_files,
            &prepared_statements,
            app_context.get_ref(),
            sql_executor.get_ref(),
            &exec_ctx,
            &impersonation_service,
            &auth_username,
            params,
            &schema_registry,
            start_time,
        );
        return match await_unless_client_gone(cancel, upload).await {
            Ok(response) | Err(response) => response,
        };
    }

    // Build the forwarding request for the batch path (needed for
    // NOT_LEADER auto-forward during execution).  We already know we
    // did NOT forward above, so we only allocate here and only for
    // the non-file path.
    let req_for_forward = QueryRequest {
        sql,
        params: params_json,
        namespace_id,
    };

    let batch = execute_batch_path(
        &prepared_statements,
        app_context.get_ref(),
        sql_executor.get_ref(),
        &exec_ctx,
        &impersonation_service,
        &auth_username,
        params,
        &http_req,
        &req_for_forward,
        start_time,
    );
    match await_unless_client_gone(cancel, batch).await {
        Ok(response) | Err(response) => response,
    }
}

fn client_cancel_token(http_req: &HttpRequest) -> Option<CancellationToken> {
    http_req.conn_data::<HttpClientCancel>().map(HttpClientCancel::token)
}

async fn await_unless_client_gone<T>(
    cancel: Option<CancellationToken>,
    work: impl Future<Output = T>,
) -> Result<T, HttpResponse> {
    let Some(cancel) = cancel else {
        return Ok(work.await);
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(client_disconnected_response()),
        value = work => Ok(value),
    }
}

fn client_disconnected_response() -> HttpResponse {
    HttpResponse::build(
        actix_web::http::StatusCode::from_u16(499).expect("499 is a valid status code"),
    )
    .body("client disconnected")
}

#[cfg(test)]
mod tests {
    use super::is_system_catalog_read;

    #[test]
    fn dashboard_system_reads_do_not_count_as_activity() {
        assert!(is_system_catalog_read(
            "select metric_name, metric_value from system.stats limit $1"
        ));
        assert!(is_system_catalog_read(
            "select job_id, updated_at, created_at from \"system\".\"jobs\" where status = $1"
        ));
        assert!(!is_system_catalog_read("select id from app.orders"));
        assert!(!is_system_catalog_read("select * from system.jobs join app.orders on true"));
        assert!(!is_system_catalog_read("insert into system.jobs (job_id) values (1)"));
    }
}
