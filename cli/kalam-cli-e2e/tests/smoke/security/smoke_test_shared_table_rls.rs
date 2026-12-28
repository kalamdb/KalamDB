//! Shared-table FORCE RLS e2e coverage.
//!
//! ACCESS_LEVEL is rejected. Grants come from CREATE POLICY. User/Service default-deny
//! to zero rows, System/DBA bypass, live subscriptions fail closed on grant/revoke.

use std::time::Duration;

use crate::common::*;

#[ntest::timeout(180000)]
#[test]
fn smoke_shared_table_rls_rejects_access_level() {
    if !is_server_running() {
        eprintln!("Skipping smoke_shared_table_rls_rejects_access_level: server not running");
        return;
    }

    let namespace = generate_unique_namespace("rls_access_ns");
    let table = generate_unique_table("rls_access_tbl");
    let full = format!("{namespace}.{table}");

    execute_sql_as_root_via_client(&format!("CREATE SCHEMA IF NOT EXISTS {namespace}"))
        .expect("create namespace");

    let create_err = execute_sql_as_root_via_client(&format!(
        "CREATE TABLE {full} (id BIGINT PRIMARY KEY, name TEXT) WITH (TYPE='SHARED', ACCESS_LEVEL \
         = 'PUBLIC')"
    ))
    .expect_err("CREATE TABLE ACCESS_LEVEL must be rejected");
    assert!(
        create_err.to_string().contains("ACCESS_LEVEL is not supported"),
        "unexpected CREATE TABLE error: {create_err}"
    );

    execute_sql_as_root_via_client(&format!(
        "CREATE TABLE {full} (id BIGINT PRIMARY KEY, name TEXT) WITH (TYPE='SHARED')"
    ))
    .expect("create shared table");
    wait_for_table_ready(&full, Duration::from_secs(3)).expect("table ready");

    let alter_err = execute_sql_as_root_via_client(&format!(
        "ALTER TABLE {full} SET TBLPROPERTIES (ACCESS_LEVEL = 'PRIVATE')"
    ))
    .expect_err("ALTER ACCESS_LEVEL must be rejected");
    assert!(
        alter_err.to_string().contains("ACCESS_LEVEL is not supported"),
        "unexpected ALTER TABLE error: {alter_err}"
    );

    let set_err =
        execute_sql_as_root_via_client(&format!("ALTER TABLE {full} SET ACCESS LEVEL PUBLIC"))
            .expect_err("SET ACCESS LEVEL must be rejected");
    assert!(
        set_err.to_string().contains("ACCESS_LEVEL is not supported"),
        "unexpected SET ACCESS LEVEL error: {set_err}"
    );

    let _ = execute_sql_as_root_via_client(&format!("DROP SCHEMA IF EXISTS {namespace} CASCADE"));
}

#[ntest::timeout(180000)]
#[test]
fn smoke_shared_table_rls_default_deny_and_policy_grant() {
    if !is_server_running() {
        eprintln!(
            "Skipping smoke_shared_table_rls_default_deny_and_policy_grant: server not running"
        );
        return;
    }

    let namespace = generate_unique_namespace("rls_deny_ns");
    let table = generate_unique_table("rls_docs");
    let full = format!("{namespace}.{table}");
    let user = generate_unique_namespace("rls_user");
    let service = generate_unique_namespace("rls_svc");
    let password = "smoke_pass_123";

    execute_sql_as_root_via_client(&format!("CREATE SCHEMA IF NOT EXISTS {namespace}"))
        .expect("create namespace");
    execute_sql_as_root_via_client(&format!(
        "CREATE TABLE {full} (
            id TEXT PRIMARY KEY,
            owner_id TEXT NOT NULL,
            body TEXT
        ) WITH (TYPE='SHARED')"
    ))
    .expect("create shared table");
    wait_for_table_ready(&full, Duration::from_secs(3)).expect("table ready");
    execute_sql_as_root_via_client(&format!(
        "INSERT INTO {full} (id, owner_id, body) VALUES ('alice-1', '{user}', 'secret-alice'), \
         ('bob-1', 'bob', 'secret-bob')"
    ))
    .expect("seed rows as DBA");
    execute_sql_as_root_via_client(&format!(
        "CREATE USER {user} WITH PASSWORD '{password}' ROLE 'user'"
    ))
    .expect("create user");
    execute_sql_as_root_via_client(&format!(
        "CREATE USER {service} WITH PASSWORD '{password}' ROLE 'service'"
    ))
    .expect("create service");

    let dba_out = execute_sql_as_root_via_client(&format!("SELECT body FROM {full}"))
        .expect("DBA SELECT bypasses RLS");
    assert!(dba_out.contains("secret-alice") && dba_out.contains("secret-bob"));

    let user_select =
        execute_sql_via_client_as(&user, password, &format!("SELECT body FROM {full}"))
            .expect("User SELECT on default-deny shared table succeeds with zero rows");
    assert!(
        !user_select.contains("secret-alice") && !user_select.contains("secret-bob"),
        "User must not see default-deny rows: {user_select}"
    );
    let service_select =
        execute_sql_via_client_as(&service, password, &format!("SELECT body FROM {full}"))
            .expect("Service SELECT on default-deny shared table succeeds with zero rows");
    assert!(
        !service_select.contains("secret-alice") && !service_select.contains("secret-bob"),
        "Service must not see default-deny rows: {service_select}"
    );

    let insert_err = execute_sql_via_client_as(
        &user,
        password,
        &format!("INSERT INTO {full} (id, owner_id, body) VALUES ('u1', '{user}', 'x')"),
    )
    .expect_err("User INSERT without WITH CHECK policy must fail");
    assert_rls_denied(&insert_err, "user insert");

    execute_sql_as_root_via_client(&format!(
        "CREATE POLICY {table}_select ON {full} FOR SELECT TO user, service USING (owner_id = \
         CURRENT_USER)"
    ))
    .expect("create select policy");

    let user_granted =
        execute_sql_via_client_as(&user, password, &format!("SELECT body FROM {full}"))
            .expect("User SELECT after CREATE POLICY");
    assert!(
        user_granted.contains("secret-alice") && !user_granted.contains("secret-bob"),
        "User must see only own rows: {user_granted}"
    );

    let bypass = execute_sql_via_client_as(
        &user,
        password,
        &format!("SELECT body FROM {full} WHERE owner_id = 'bob' OR true"),
    )
    .expect("OR true must not error");
    assert!(
        bypass.contains("secret-alice") && !bypass.contains("secret-bob"),
        "OR true must not bypass RLS: {bypass}"
    );

    let nested = execute_sql_via_client_as(
        &user,
        password,
        &format!("SELECT body FROM {full} WHERE id IN (SELECT id FROM {full})"),
    )
    .expect("nested SELECT must not error");
    assert!(
        nested.contains("secret-alice") && !nested.contains("secret-bob"),
        "nested query must not bypass RLS: {nested}"
    );

    let write_err = execute_sql_via_client_as(
        &user,
        password,
        &format!("INSERT INTO {full} (id, owner_id, body) VALUES ('u2', '{user}', 'x')"),
    )
    .expect_err("SELECT policy must not grant writes");
    assert_rls_denied(&write_err, "user insert after select policy");

    let explain = execute_sql_as_root_via_client(&format!("EXPLAIN SELECT body FROM {full}"))
        .expect("EXPLAIN as DBA");
    assert!(
        explain.contains("RlsAuthorization") && explain.contains("bypass=admin"),
        "DBA EXPLAIN must disclose the RLS bypass strategy: {explain}"
    );

    let _ = execute_sql_as_root_via_client(&format!("DROP USER {user}"));
    let _ = execute_sql_as_root_via_client(&format!("DROP USER {service}"));
    let _ = execute_sql_as_root_via_client(&format!("DROP SCHEMA IF EXISTS {namespace} CASCADE"));
}

#[ntest::timeout(180000)]
#[test]
fn smoke_shared_table_rls_on_conflict_rejected_for_subjects() {
    if !is_server_running() {
        eprintln!(
            "Skipping smoke_shared_table_rls_on_conflict_rejected_for_subjects: server not running"
        );
        return;
    }

    let namespace = generate_unique_namespace("rls_conflict_ns");
    let table = generate_unique_table("rls_conflict_docs");
    let full = format!("{namespace}.{table}");
    let user = generate_unique_namespace("rls_conflict_user");
    let password = "smoke_pass_123";

    execute_sql_as_root_via_client(&format!("CREATE SCHEMA IF NOT EXISTS {namespace}"))
        .expect("create namespace");
    execute_sql_as_root_via_client(&format!(
        "CREATE TABLE {full} (id TEXT PRIMARY KEY, owner_id TEXT NOT NULL) WITH (TYPE='SHARED')"
    ))
    .expect("create shared table");
    wait_for_table_ready(&full, Duration::from_secs(3)).expect("table ready");
    execute_sql_as_root_via_client(&format!(
        "CREATE USER {user} WITH PASSWORD '{password}' ROLE 'user'"
    ))
    .expect("create user");
    execute_sql_as_root_via_client(&format!(
        "CREATE POLICY {table}_all ON {full} FOR ALL TO user USING (owner_id = CURRENT_USER) WITH \
         CHECK (owner_id = CURRENT_USER)"
    ))
    .expect("create write policy");

    execute_sql_via_client_as(
        &user,
        password,
        &format!("INSERT INTO {full} (id, owner_id) VALUES ('doc-a', '{user}')"),
    )
    .expect("User INSERT with WITH CHECK policy must succeed");
    let granted = execute_sql_via_client_as(&user, password, &format!("SELECT id FROM {full}"))
        .expect("User SELECT after WITH CHECK insert");
    assert!(
        granted.contains("doc-a"),
        "User must see the row granted by WITH CHECK: {granted}"
    );

    let updated = execute_sql_via_client_as(
        &user,
        password,
        &format!(
            "INSERT INTO {full} (id, owner_id) VALUES ('doc-a', '{user}') ON CONFLICT (id) DO \
             UPDATE SET owner_id = EXCLUDED.owner_id"
        ),
    )
    .expect("User ON CONFLICT that still satisfies the policy must succeed");
    assert!(updated.contains('1'), "expected the owned row to be upserted: {updated}");

    let check_denied = execute_sql_via_client_as(
        &user,
        password,
        &format!(
            "INSERT INTO {full} (id, owner_id) VALUES ('doc-a', 'other') ON CONFLICT (id) DO \
             UPDATE SET owner_id = EXCLUDED.owner_id"
        ),
    )
    .expect_err("User ON CONFLICT must not write a row that fails WITH CHECK");
    assert!(
        check_denied.to_string().contains("ON CONFLICT"),
        "expected an ON CONFLICT denial, got {check_denied}"
    );

    execute_sql_as_root_via_client(&format!(
        "INSERT INTO {full} (id, owner_id) VALUES ('doc-b', 'root')"
    ))
    .expect("root insert");
    let using_denied = execute_sql_via_client_as(
        &user,
        password,
        &format!(
            "INSERT INTO {full} (id, owner_id) VALUES ('doc-b', '{user}') ON CONFLICT (id) DO \
             UPDATE SET owner_id = EXCLUDED.owner_id"
        ),
    )
    .expect_err("User ON CONFLICT must not update a row that fails USING");
    assert!(
        using_denied.to_string().contains("ON CONFLICT"),
        "expected an ON CONFLICT denial, got {using_denied}"
    );

    let owned = execute_sql_via_client_as(
        &user,
        password,
        &format!("SELECT id, owner_id FROM {full} ORDER BY id"),
    )
    .expect("user select after denied upserts");
    assert!(
        owned.contains("doc-a") && owned.contains(&user) && !owned.contains("other"),
        "denied upsert must leave the owned row unchanged: {owned}"
    );
    let foreign =
        execute_sql_as_root_via_client(&format!("SELECT owner_id FROM {full} WHERE id = 'doc-b'"))
            .expect("root select of the other row");
    assert!(
        foreign.contains("root") && !foreign.contains(&user),
        "denied upsert must not take ownership of another row: {foreign}"
    );

    let _ = execute_sql_as_root_via_client(&format!("DROP USER {user}"));
    let _ = execute_sql_as_root_via_client(&format!("DROP SCHEMA IF EXISTS {namespace} CASCADE"));
}

#[ntest::timeout(180000)]
#[test]
fn smoke_shared_table_rls_live_grant_revoke() {
    if !is_server_running() {
        eprintln!("Skipping smoke_shared_table_rls_live_grant_revoke: server not running");
        return;
    }

    let namespace = generate_unique_namespace("rls_live_ns");
    let table = generate_unique_table("rls_live_docs");
    let full = format!("{namespace}.{table}");
    let user = generate_unique_namespace("rls_live_user");
    let password = "smoke_pass_123";
    let query = format!("SELECT id, owner_id, body FROM {full}");

    execute_sql_as_root_via_client(&format!("CREATE SCHEMA IF NOT EXISTS {namespace}"))
        .expect("create namespace");
    execute_sql_as_root_via_client(&format!(
        "CREATE TABLE {full} (
            id TEXT PRIMARY KEY,
            owner_id TEXT NOT NULL,
            body TEXT
        ) WITH (TYPE='SHARED')"
    ))
    .expect("create shared table");
    wait_for_table_ready(&full, Duration::from_secs(3)).expect("table ready");
    execute_sql_as_root_via_client(&format!(
        "CREATE USER {user} WITH PASSWORD '{password}' ROLE 'user'"
    ))
    .expect("create user");
    execute_sql_as_root_via_client(&format!(
        "CREATE POLICY {table}_select ON {full} FOR SELECT TO user USING (owner_id = CURRENT_USER)"
    ))
    .expect("create select policy");

    let mut listener = match SubscriptionListener::start_as_user(&query, &user, password) {
        Ok(listener) => listener,
        Err(error) if error.to_string().contains("channel closed") => {
            eprintln!("Skipping transient live-query backend failure: {error}");
            cleanup_rls_live(&namespace, &user);
            return;
        },
        Err(error) => panic!("user subscription should start: {error}"),
    };

    drain_listener(&mut listener, Duration::from_secs(2));
    execute_sql_as_root_via_client(&format!(
        "INSERT INTO {full} (id, owner_id, body) VALUES ('live-ok', '{user}', \
         'visible-after-bind')"
    ))
    .expect("insert authorized live row");
    assert!(
        wait_for_event(&mut listener, "visible-after-bind", Duration::from_secs(6)),
        "bound subscriber must receive authorized inserts"
    );

    execute_sql_as_root_via_client(&format!("DROP POLICY {table}_select ON {full}"))
        .expect("drop policy");
    execute_sql_as_root_via_client(&format!(
        "INSERT INTO {full} (id, owner_id, body) VALUES ('live-revoked', '{user}', \
         'hidden-after-revoke')"
    ))
    .expect("insert after revoke");
    assert!(
        !wait_for_event(&mut listener, "hidden-after-revoke", Duration::from_secs(3)),
        "DROP POLICY must fail closed for the existing subscription"
    );
    listener.stop().ok();

    execute_sql_as_root_via_client(&format!(
        "CREATE POLICY {table}_select ON {full} FOR SELECT TO user USING (owner_id = CURRENT_USER)"
    ))
    .expect("recreate select policy");
    let mut rebound = SubscriptionListener::start_as_user(&query, &user, password)
        .expect("resubscribe after grant");
    drain_listener(&mut rebound, Duration::from_secs(2));
    execute_sql_as_root_via_client(&format!(
        "INSERT INTO {full} (id, owner_id, body) VALUES ('live-rebind', '{user}', \
         'visible-after-rebind')"
    ))
    .expect("insert after rebind");
    assert!(
        wait_for_event(&mut rebound, "visible-after-rebind", Duration::from_secs(6)),
        "resubscribe must pick up the new policy for later events only"
    );
    rebound.stop().ok();

    cleanup_rls_live(&namespace, &user);
}

fn assert_rls_denied(error: &dyn std::fmt::Display, context: &str) {
    let message = error.to_string().to_lowercase();
    assert!(
        message.contains("with check")
            || message.contains("row-level")
            || message.contains("policy")
            || message.contains("access denied")
            || message.contains("permission")
            || message.contains("not authorized"),
        "expected RLS denial for {context}, got {error}"
    );
}

fn drain_listener(listener: &mut SubscriptionListener, duration: Duration) {
    let deadline = std::time::Instant::now() + duration;
    while std::time::Instant::now() < deadline {
        match listener.try_read_line(Duration::from_millis(100)) {
            Ok(Some(_)) | Err(_) => {},
            Ok(None) => break,
        }
    }
}

fn wait_for_event(listener: &mut SubscriptionListener, needle: &str, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        match listener.try_read_line(Duration::from_millis(100)) {
            Ok(Some(line)) if line.contains(needle) => return true,
            Ok(Some(_)) | Err(_) => {},
            Ok(None) => return false,
        }
    }
    false
}

fn cleanup_rls_live(namespace: &str, user: &str) {
    let _ = execute_sql_as_root_via_client(&format!("DROP USER {user}"));
    let _ = execute_sql_as_root_via_client(&format!("DROP SCHEMA IF EXISTS {namespace} CASCADE"));
}
