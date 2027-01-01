use std::sync::Arc;

use crate::http::functions::invoke_function_v1;
use actix_web::{http::StatusCode, test as http_test, web, App};
use bytes::Bytes;
use kalamdb_auth::{
    create_and_sign_token, providers::jwt_config::get_jwt_config, CachedUsersRepo, UserRepository,
};
use kalamdb_commons::{
    models::{
        RoutineGrantId, RoutineGrantee, RoutineId, RoutineKind, RoutineNullSafety,
        RoutineParallelSafety, RoutineSecurityMode, RoutineVolatility, SchemaId,
    },
    AuthType, BoundExprShape, PolicyCommand, PolicyId, PolicyProgram, PolicyTarget, PrincipalExpr,
    Role, TableId, TablePolicy, UserId,
};
use kalamdb_core::{app_context::AppContext, functions::resolve_pinned_descriptor};
use kalamdb_session::AuthSession;
use kalamdb_system::{
    providers::storages::models::StorageMode, CatalogRoutine, CatalogRoutineGrant, User,
};

use super::{
    begin,
    receipt_cache::{ReceiptCache, MAX_USER_KEYS},
    receipt_key::ReceiptKey,
    replay_scope::ReplayScope,
    stored_response::StoredResponse,
    RECEIPT_TTL,
};

fn routine() -> CatalogRoutine {
    let ns = SchemaId::new("api");
    CatalogRoutine {
        routine_id: RoutineId::from_parts(Some(&ns), "health"),
        namespace_id: ns,
        name: "health".to_string(),
        owner: UserId::new("owner"),
        security: RoutineSecurityMode::Definer,
        language: None,
        body: None,
        return_type_id: None,
        return_type_name: None,
        return_is_array: false,
        return_not_null: false,
        comment: None,
        return_data_type: None,
        inline_source_hash: None,
        inline_artifact_id: None,
        kind: RoutineKind::default(),
        volatility: RoutineVolatility::default(),
        null_safety: RoutineNullSafety::default(),
        parallel_safety: RoutineParallelSafety::default(),
        cost: None,
        rows: None,
        config_params: None,
    }
}

fn grant(routine: &CatalogRoutine, grantee: RoutineGrantee) -> CatalogRoutineGrant {
    CatalogRoutineGrant {
        grant_id: RoutineGrantId::new(&routine.routine_id, &grantee),
        routine_id: routine.routine_id.clone(),
        grantee,
    }
}

fn row_local_policy(table_id: TableId, name: &str, dependency_generation: u64) -> TablePolicy {
    TablePolicy::new(
        PolicyId::new(table_id.clone(), name).expect("valid policy id"),
        table_id,
        name,
        PolicyCommand::Select,
        vec![PolicyTarget::Role(Role::User)],
        Some("owner_id = CURRENT_USER".to_string()),
        None,
        Some(PolicyProgram::RowLocal {
            expr: BoundExprShape::ColumnEqualsPrincipal {
                column_id: 2,
                principal: PrincipalExpr::CurrentUser,
            },
        }),
        None,
        dependency_generation,
        1,
    )
}

#[actix_web::test]
async fn http_replay_checks_current_grant_and_cached_bearer_after_commit() {
    let app = AppContext::new_test();
    let stores = app.system_tables().catalog_stores();
    let users = app.system_tables().users();
    let repo: Arc<dyn UserRepository> = Arc::new(CachedUsersRepo::new(users.clone()));
    let proc = routine();
    stores.upsert_routine(proc.clone()).unwrap();
    let grant = grant(&proc, RoutineGrantee::User);
    stores.upsert_grant(grant.clone()).unwrap();
    let caller = AuthSession::new(UserId::new("http_caller"), Role::User);
    let id = caller.user_id();
    assert!(repo.get_user_by_id(id).await.is_err());
    users
        .create_user(User {
            user_id: id.clone(),
            password_hash: String::new(),
            role: Role::User,
            name: None,
            email: None,
            auth_type: AuthType::Password,
            auth_data: None,
            storage_mode: StorageMode::Table,
            storage_id: None,
            failed_login_attempts: 0,
            locked_until: None,
            last_login_at: None,
            created_at: 1,
            updated_at: 1,
            last_seen: None,
            deleted_at: None,
            invite_expires_at: None,
            invited_by: None,
        })
        .unwrap();
    let (token, _) =
        create_and_sign_token(id, &Role::User, None, Some(1), &get_jwt_config().secret).unwrap();
    // Seed only the completed execution. Requests still go through Actix,
    // bearer extraction, argument binding and the production replay path.
    let descriptor = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    let mut first = begin(&app, &descriptor, &caller, "once", b"{}").ok().unwrap();
    first.remember(201, "application/json", &Bytes::from_static(b"123"));
    drop(first);
    let service = http_test::init_service(
        App::new()
            .app_data(web::Data::new(app))
            .app_data(web::Data::new(repo))
            .route("/v1/functions/{schema}/{name}", web::post().to(invoke_function_v1)),
    )
    .await;
    let request = || {
        http_test::TestRequest::post()
            .uri("/v1/functions/api/health")
            .insert_header(("authorization", format!("Bearer {token}")))
            .insert_header(("idempotency-key", "once"))
            .set_payload("{}")
            .to_request()
    };
    let response = http_test::call_service(&service, request()).await;
    assert_eq!(response.status(), StatusCode::CREATED);
    assert_eq!(http_test::read_body(response).await, Bytes::from_static(b"123"));
    stores.delete_grant(&grant.grant_id).unwrap();
    assert_eq!(
        http_test::call_service(&service, request()).await.status(),
        StatusCode::FORBIDDEN
    );
    stores.upsert_grant(grant).unwrap();
    assert_eq!(
        http_test::call_service(&service, request()).await.status(),
        StatusCode::CONFLICT
    );
    users.delete_user(id).unwrap();
    assert_eq!(
        http_test::call_service(&service, request()).await.status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn definer_receipts_require_current_grants_and_never_repeat_a_write() {
    let app = AppContext::new_test();
    let stores = app.system_tables().catalog_stores();
    let mut proc = routine();
    stores.upsert_routine(proc.clone()).unwrap();
    let grant = grant(&proc, RoutineGrantee::User);
    stores.upsert_grant(grant.clone()).unwrap();
    let caller = AuthSession::new(UserId::new("alice"), Role::User);
    let descriptor = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    let mut first = begin(&app, &descriptor, &caller, "key", b"{}").ok().unwrap();
    let status = |session: &AuthSession, body: &[u8]| {
        let current = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
        begin(&app, &current, session, "key", body)
            .err()
            .expect("must not execute again")
            .status()
    };
    assert_eq!(status(&caller, b"{}"), StatusCode::CONFLICT);
    first.remember(201, "application/json", &Bytes::from_static(b"123"));
    drop(first);
    assert_eq!(status(&caller, b"{}"), StatusCode::CREATED);
    assert_eq!(status(&caller, b"[]"), StatusCode::CONFLICT);
    let downgraded = AuthSession::new(caller.user_id().clone(), Role::Anonymous);
    assert_eq!(status(&downgraded, b"{}"), StatusCode::UNAUTHORIZED);
    let elevated = AuthSession::new(caller.user_id().clone(), Role::Dba);
    let mut privileged = begin(&app, &descriptor, &elevated, "role", b"{}").ok().unwrap();
    privileged.remember(200, "application/json", &Bytes::from_static(b"1"));
    drop(privileged);
    assert_eq!(
        begin(&app, &descriptor, &caller, "role", b"{}").err().unwrap().status(),
        StatusCode::CONFLICT
    );
    let other = AuthSession::new(UserId::new("bob"), Role::User);
    assert!(begin(&app, &descriptor, &other, "key", b"{}").is_ok());
    stores.delete_grant(&grant.grant_id).unwrap();
    assert_eq!(status(&caller, b"{}"), StatusCode::FORBIDDEN);
    let denied = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    assert_eq!(
        begin(&app, &denied, &caller, "denied", b"{}").err().unwrap().status(),
        StatusCode::FORBIDDEN
    );
    stores.upsert_grant(grant).unwrap();
    let restored = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    assert!(begin(&app, &restored, &caller, "denied", b"{}").is_ok());
    assert_eq!(status(&caller, b"{}"), StatusCode::CONFLICT);
    let current = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    let mut second = begin(&app, &current, &caller, "replace", b"{}").ok().unwrap();
    second.remember(200, "application/json", &Bytes::from_static(b"1"));
    drop(second);
    proc.body = Some("SELECT 2".into());
    stores.upsert_routine(proc.clone()).unwrap();
    let updated = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    assert_eq!(
        begin(&app, &updated, &caller, "replace", b"{}").err().unwrap().status(),
        StatusCode::CONFLICT
    );
    stores.drop_routine(&proc.routine_id).unwrap();
    assert!(resolve_pinned_descriptor(&stores, &proc.routine_id).is_err());
}

#[tokio::test]
async fn policy_change_and_cancelled_invocations_keep_duplicate_markers() {
    let app = AppContext::new_test();
    let stores = app.system_tables().catalog_stores();
    let proc = routine();
    stores.upsert_routine(proc.clone()).unwrap();
    let descriptor = resolve_pinned_descriptor(&stores, &proc.routine_id).unwrap();
    let caller = AuthSession::new(proc.owner.clone(), Role::User);
    let request = |key| begin(&app, &descriptor, &caller, key, b"{}").map_err(|res| res.status());
    drop(request("cancelled").ok().unwrap());
    assert_eq!(request("cancelled").err().unwrap(), StatusCode::CONFLICT);
    let mut first = request("policy").ok().unwrap();
    first.remember(200, "application/json", &Bytes::from_static(b"1"));
    drop(first);
    app.system_tables()
        .table_policies()
        .create_policy(row_local_policy(TableId::from_strings("app", "docs"), "can_read", 1))
        .await
        .unwrap();
    assert_eq!(request("policy").err().unwrap(), StatusCode::CONFLICT);
}

#[test]
fn payload_free_markers_are_bounded_per_user_until_expiry() {
    let mut cache = ReceiptCache::default();
    let key = |user: &str, id: usize| {
        Arc::new(ReceiptKey {
            user: UserId::new(user),
            catalog: 1,
            routine: RoutineId::from_parts(None, "write"),
            key: id.to_string().into(),
        })
    };
    for id in 0..MAX_USER_KEYS {
        let entry = key("alice", id);
        assert!(cache.reserve(entry.clone(), [0; 32], None));
        cache.complete(entry, None);
    }
    assert!(!cache.reserve(key("alice", MAX_USER_KEYS), [0; 32], None));
    assert!(cache.entries.contains_key(&key("alice", 0)));
    assert!(cache.reserve(key("bob", 0), [0; 32], None));
    cache.expire(std::time::Instant::now() + RECEIPT_TTL);
    assert!(cache.reserve(key("alice", MAX_USER_KEYS), [0; 32], None));
}

#[test]
fn memory_limits_retain_keys_and_release_budget_on_expiry() {
    let mut cache = ReceiptCache::default();
    let scope = ReplayScope {
        role: Role::User,
        revision: [0; 32],
        catalog: 1,
        users: 0,
        policies: 0,
        memberships: 0,
    };
    let body = Bytes::from(vec![0; 1024 * 1024 + 1]);
    let mut store = |user: usize, key: usize, size: usize| {
        let key = Arc::new(ReceiptKey {
            user: UserId::new(format!("u{user}")),
            catalog: 1,
            routine: RoutineId::from_parts(None, "write"),
            key: key.to_string().into(),
        });
        assert!(cache.reserve(key.clone(), [0; 32], Some(scope)));
        cache.complete(
            key.clone(),
            Some(StoredResponse {
                status: 200,
                content_type: "application/json",
                body: body.slice(..size),
            }),
        );
        cache.entries.get(&key).unwrap().response.is_some()
    };
    let mib = 1024 * 1024;
    assert!(!store(0, 9, mib + 1));
    for user in 0..8 {
        for key in 0..4 {
            assert!(store(user, key, mib));
        }
        assert!(!store(user, 5, 1));
    }
    assert!(store(9, 0, 1));
    for key in 1..=1024 {
        assert!(store(9, key, 1));
    }
    assert_eq!(cache.entries.values().filter(|entry| entry.response.is_some()).count(), 1024);
    assert!(cache.entries.len() > 1024);
    cache.expire(std::time::Instant::now() + RECEIPT_TTL);
    assert!(cache.entries.is_empty());
}
