//! Process-local receipts for authenticated HTTP routine calls.
mod receipt;
mod receipt_cache;
mod receipt_key;
mod replay_scope;
mod reservation;
mod stored_response;

use std::{
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use actix_web::{http::StatusCode, HttpResponse};
use kalamdb_core::{app_context::AppContext, functions::PinnedRoutineDescriptor};
use kalamdb_serialization::sha256_digest;
use kalamdb_session::AuthSession;
use parking_lot::Mutex;

use super::error::{function_error_response, function_http_status};
use receipt_cache::ReceiptCache;
use receipt_key::ReceiptKey;
use replay_scope::ReplayScope;
use reservation::Reservation;

const RECEIPT_TTL: Duration = Duration::from_secs(600);
static RECEIPTS: LazyLock<Mutex<ReceiptCache>> = LazyLock::new(Mutex::default);

fn unavailable() -> HttpResponse {
    function_error_response(
        StatusCode::CONFLICT,
        "IDEMPOTENCY_REPLAY_UNAVAILABLE",
        "The original result cannot be replayed. Check the operation status before retrying.",
    )
}

#[expect(clippy::result_large_err)] // Early HTTP response for a replay or a denied request.
pub(super) fn begin(
    app: &AppContext,
    descriptor: &PinnedRoutineDescriptor,
    session: &AuthSession,
    key: &str,
    body: &[u8],
) -> Result<Reservation, HttpResponse> {
    let tables = app.system_tables();
    let stores = tables.catalog_stores();
    let users = tables.users();
    let policies = tables.table_policies();
    let capture = || ReplayScope::capture(&stores, &users, &policies, descriptor, session.role());
    let key = ReceiptKey {
        catalog: stores.instance_id(),
        user: session.user_id().clone(),
        routine: descriptor.routine_id.clone(),
        key: key.into(),
    };
    let scope = capture();
    let digest = sha256_digest(body);
    let existing = {
        let mut cache = RECEIPTS.lock();
        cache.expire(Instant::now());
        if let Some(entry) = cache.entries.get(&key) {
            (entry.scope, entry.digest, entry.response.clone())
        } else {
            let key = Arc::new(key);
            if cache.reserve(key.clone(), digest, scope) {
                // Fresh calls check the same descriptor's ACL in the executor.
                return Ok(Reservation {
                    key,
                    response: None,
                });
            }
            return Err(function_error_response(
                StatusCode::TOO_MANY_REQUESTS,
                "IDEMPOTENCY_CAPACITY",
                "Too many unexpired idempotency keys",
            ));
        }
    };
    // Never hold the cache lock while checking the current ACL. Check the
    // caller before any definer switch, including on a body conflict.
    if let Err(error) = descriptor.require_execute(&stores, session.user_id(), session.role()) {
        let (status, code) = function_http_status(&error);
        return Err(function_error_response(status, code, error.user_message()));
    }
    if scope.is_none() || existing.0 != scope || capture() != scope {
        return Err(unavailable());
    }
    if existing.1 != digest {
        return Err(function_error_response(
            StatusCode::CONFLICT,
            "IDEMPOTENCY_CONFLICT",
            "idempotency key was already used with a different request body",
        ));
    }
    Err(existing.2.map_or_else(unavailable, |stored| stored.into_response()))
}

#[cfg(test)]
mod tests;
