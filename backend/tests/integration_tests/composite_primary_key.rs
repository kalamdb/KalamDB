//! Exercise both scopes through authenticated SQL, including actual Parquet flushes.

use std::time::Duration;

use anyhow::{ensure, Result};
use kalam_client::models::{QueryResponse, ResponseStatus};
use kalamdb_commons::{Role, TableType};
use serial_test::serial;

use crate::test_support::{
    auth_helper::create_user_auth_header_with_id,
    consolidated_helpers::unique_namespace,
    flush::{
        count_parquet_files_for_table, flush_table_and_wait, wait_for_parquet_files_for_table,
        wait_for_parquet_files_for_user_table,
    },
    http_server::{get_global_server, HttpTestServer},
};

const TABLE: &str = "members";
const TARGET: &str = "user_id = 'u' AND conversation_id = 'one'";

async fn execute(server: &HttpTestServer, auth: &str, sql: &str) -> Result<QueryResponse> {
    let response = server.execute_sql_with_auth(sql, auth).await?;
    ensure!(response.status == ResponseStatus::Success, "{sql}: {:?}", response.error);
    Ok(response)
}

async fn reject_duplicate(server: &HttpTestServer, auth: &str, table: &str) -> Result<()> {
    let sql = format!("INSERT INTO {table} VALUES ('u', 'one', 'duplicate') /* strict */");
    let response = server.execute_sql_with_auth(&sql, auth).await?;
    let message = response.error.as_ref().map(|e| e.message.to_lowercase()).unwrap_or_default();
    ensure!(
        response.status != ResponseStatus::Success
            && (message.contains("primary key") || message.contains("duplicate key")),
        "Expected a duplicate key error for {sql}, got {response:?}"
    );
    Ok(())
}

// Compare whole ordered rows so a missing key component, an extra version or
// a row from another user's partition cannot pass a count-only assertion.
async fn expect_rows(
    server: &HttpTestServer,
    auth: &str,
    table: &str,
    predicate: &str,
    expected: &[(&str, &str, &str)],
) -> Result<()> {
    let sql = format!("SELECT user_id, conversation_id, label FROM {table} {predicate} ORDER BY user_id, conversation_id");
    let result = execute(server, auth, &sql).await?;
    let rows = result.rows_as_maps();
    let actual: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row["user_id"].as_str().unwrap(),
                row["conversation_id"].as_str().unwrap(),
                row["label"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(actual, expected, "{sql}");
    Ok(())
}

async fn exercise(scope: TableType) -> Result<()> {
    let server = get_global_server().await;
    let ns = unique_namespace("cpk");
    let full = format!("{ns}.{TABLE}");
    let root = server.bearer_auth_header("root")?;
    let (alice, alice_id) =
        create_user_auth_header_with_id(server, "cpk_alice", "UserPass123!", &Role::User).await?;
    let (bob, bob_id) =
        create_user_auth_header_with_id(server, "cpk_bob", "UserPass123!", &Role::User).await?;
    assert_ne!(alice_id, bob_id);
    let shared = scope == TableType::Shared;
    execute(server, &root, &format!("CREATE SCHEMA {ns}")).await?;
    execute(
        server,
        &root,
        &format!(
            "CREATE TABLE {full} (user_id TEXT, conversation_id TEXT, label TEXT, \
         PRIMARY KEY (user_id, conversation_id)) WITH (TYPE = '{}')",
            scope.as_str().to_ascii_uppercase()
        ),
    )
    .await?;
    if shared {
        let policy = format!(
            "CREATE POLICY members_access ON {full} FOR ALL TO user \
             USING (true) WITH CHECK (true)"
        );
        execute(server, &root, &policy).await?;
    }
    for values in ["NULL, 'one'", "'u', NULL"] {
        let sql = format!("INSERT INTO {full} VALUES ({values}, 'missing')");
        let response = server.execute_sql_with_auth(&sql, &alice).await?;
        ensure!(
            response
                .error
                .as_ref()
                .is_some_and(|error| error.message.to_lowercase().contains("null")),
            "Expected NULL key rejection for {sql}, got {response:?}"
        );
    }
    let seed = format!(
        "INSERT INTO {full} VALUES ('u','one','initial'), ('u','two','sibling'), \
         ('v','one','other'), ('v','two','temporary')"
    );
    execute(server, &alice, &seed).await?;
    execute(server, &alice, &format!("UPDATE {full} SET label = 'alice' WHERE {TARGET}")).await?;
    let remove = format!("DELETE FROM {full} WHERE user_id = 'v' AND conversation_id = 'two'");
    execute(server, &alice, &remove).await?;
    if !shared {
        expect_rows(server, &bob, &full, "", &[]).await?;
        execute(server, &bob, &format!("INSERT INTO {full} VALUES ('u','one','bob')")).await?;
    }

    let timeout = Duration::from_secs(30);
    let point = format!("WHERE {TARGET}");
    let sibling = ("u", "two", "sibling");
    let other = ("v", "one", "other");
    let bob_row = ("u", "one", "bob");
    let initial = ("u", "one", "alice");
    let before = [initial, sibling, other];
    assert_eq!(count_parquet_files_for_table(&server.storage_root(), &ns, TABLE), 0);

    for flushed in [false, true] {
        if flushed {
            flush_table_and_wait(server, &ns, TABLE).await?;
            if shared {
                wait_for_parquet_files_for_table(server, &ns, TABLE, 1, timeout).await?;
            } else {
                for id in [&alice_id, &bob_id] {
                    wait_for_parquet_files_for_user_table(server, &ns, TABLE, id, 1, timeout)
                        .await?;
                }
            }
        }
        reject_duplicate(server, &alice, &full).await?;
        reject_duplicate(server, &bob, &full).await?;
        expect_rows(server, &alice, &full, "", &before).await?;
        expect_rows(server, &alice, &full, "WHERE user_id = 'u'", &[initial, sibling]).await?;
        expect_rows(server, &alice, &full, &point, &[initial]).await?;
        if shared {
            expect_rows(server, &bob, &full, "", &before).await?;
        } else {
            expect_rows(server, &bob, &full, "", &[bob_row]).await?;
            expect_rows(server, &bob, &full, &point, &[bob_row]).await?;
        }
    }

    // Touch cold rows, then check the mixed hot/cold view and a second flush.
    let writer = if shared { &bob } else { &alice };
    execute(server, writer, &format!("UPDATE {full} SET label = 'edited' WHERE {TARGET}")).await?;
    expect_rows(server, &alice, &full, &point, &[("u", "one", "edited")]).await?;
    execute(
        server,
        writer,
        &format!("DELETE FROM {full} WHERE user_id = 'v' AND conversation_id = 'one'"),
    )
    .await?;
    let upsert = format!(
        "INSERT INTO {full} VALUES ('u','two','upserted') ON CONFLICT (user_id, conversation_id) \
         DO UPDATE SET label = EXCLUDED.label"
    );
    execute(server, writer, &upsert).await?;
    let after = [("u", "one", "edited"), ("u", "two", "upserted")];
    let files = count_parquet_files_for_table(&server.storage_root(), &ns, TABLE);
    for flushed in [false, true] {
        if flushed {
            flush_table_and_wait(server, &ns, TABLE).await?;
            wait_for_parquet_files_for_table(server, &ns, TABLE, files + 1, timeout).await?;
        }
        expect_rows(server, &alice, &full, "", &after).await?;
        expect_rows(
            server,
            &bob,
            &full,
            "",
            if shared {
                &after
            } else {
                std::slice::from_ref(&bob_row)
            },
        )
        .await?;
    }
    execute(server, &root, &format!("DROP SCHEMA {ns} CASCADE")).await?;
    Ok(())
}

#[tokio::test]
#[serial]
async fn user_partitions_before_and_after_flush() -> Result<()> {
    exercise(TableType::User).await
}

#[tokio::test]
#[serial]
async fn shared_identity_before_and_after_flush() -> Result<()> {
    exercise(TableType::Shared).await
}

async fn denied(server: &HttpTestServer, auth: &str, sql: &str) -> Result<()> {
    let response = server.execute_sql_with_auth(sql, auth).await?;
    ensure!(
        response.status == ResponseStatus::Error
            && response
                .error
                .as_ref()
                .is_some_and(|e| e.message.contains("row-level security")),
        "Expected RLS to reject {sql}, got {response:?}"
    );
    ensure!(response.rows_as_maps().is_empty(), "denied statement returned rows");
    Ok(())
}

#[tokio::test]
#[serial]
async fn shared_upsert_enforces_each_policy_before_and_after_flush() -> Result<()> {
    let server = get_global_server().await;
    let ns = unique_namespace("cpk_rls");
    let full = format!("{ns}.{TABLE}");
    let root = server.bearer_auth_header("root")?;
    let (alice, alice_id) =
        create_user_auth_header_with_id(server, "upsert_alice", "UserPass123!", &Role::User)
            .await?;
    let (bob, bob_id) =
        create_user_auth_header_with_id(server, "upsert_bob", "UserPass123!", &Role::User).await?;
    execute(server, &root, &format!("CREATE SCHEMA {ns}")).await?;
    let create = format!(
        "CREATE TABLE {full} (user_id TEXT, conversation_id TEXT, label TEXT, owner_id TEXT, \
         reader_id TEXT, PRIMARY KEY (user_id, conversation_id)) WITH (TYPE='SHARED')"
    );
    execute(server, &root, &create).await?;
    let upsert = |values: &str, set: &str| {
        format!(
        "INSERT INTO {full} VALUES {values} ON CONFLICT (user_id, conversation_id) DO UPDATE SET {set}"
    )
    };
    let change = "label = EXCLUDED.label";
    let own = |key: &str, label: &str| format!("('u','{key}','{label}','{alice_id}','{alice_id}')");
    let seed = upsert(&own("one", "initial"), change);
    denied(server, &alice, &seed).await?;
    for (name, clauses) in [
        ("add_own", "FOR INSERT TO user WITH CHECK (owner_id = CURRENT_USER)"),
        ("edit_own", "FOR UPDATE TO user USING (owner_id = CURRENT_USER) WITH CHECK (owner_id = CURRENT_USER)"),
        ("read_own", "FOR SELECT TO user USING (reader_id = CURRENT_USER)"),
    ] {
        execute(server, &root, &format!("CREATE POLICY {name} ON {full} {clauses}")).await?;
    }
    execute(server, &alice, &seed).await?;
    // Bob can read this sibling but cannot edit Alice's other membership.
    let bob_values = format!("('u','two','bob','{bob_id}','{bob_id}')");
    execute(server, &bob, &upsert(&bob_values, change)).await?;
    let mut expected = "initial";
    for (phase, key) in [("hot", "three"), ("cold", "four")] {
        if phase == "cold" {
            flush_table_and_wait(server, &ns, TABLE).await?;
            wait_for_parquet_files_for_table(server, &ns, TABLE, 1, Duration::from_secs(30))
                .await?;
        } else {
            assert_eq!(count_parquet_files_for_table(&server.storage_root(), &ns, TABLE), 0);
        }
        // INSERT WITH CHECK runs for both new and conflicting keys.
        denied(server, &bob, &upsert(&own(key, "forged"), change)).await?;
        denied(server, &bob, &upsert(&own("two", "forged"), change)).await?;

        // The candidate belongs to Bob, but the stored row belongs to Alice.
        let takeover = format!("('u','one','stolen','{bob_id}','{bob_id}')");
        denied(server, &bob, &upsert(&takeover, "owner_id = EXCLUDED.owner_id")).await?;
        let mixed = format!("('u','two','partial','{bob_id}','{bob_id}'), {takeover}");
        denied(server, &bob, &upsert(&mixed, change)).await?;

        // The proposed INSERT and original row pass. Only the final UPDATE fails.
        let candidate = own("one", phase);
        denied(server, &alice, &upsert(&candidate, &format!("owner_id = '{bob_id}'"))).await?;
        // UPDATE is allowed, but SELECT must cover the returned row.
        let hidden = upsert(&candidate, &format!("reader_id = '{bob_id}' RETURNING label"));
        denied(server, &alice, &hidden).await?;
        expect_rows(server, &alice, &full, &format!("WHERE {TARGET}"), &[("u", "one", expected)])
            .await?;
        expect_rows(server, &bob, &full, "", &[("u", "two", "bob")]).await?;
        expect_rows(server, &root, &full, &format!("WHERE conversation_id = '{key}'"), &[]).await?;

        let update = upsert(&candidate, "label = EXCLUDED.label RETURNING label, owner_id");
        let response = execute(server, &alice, &update).await?;
        let rows = response.rows_as_maps();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["label"].as_str(), Some(phase));
        assert_eq!(rows[0]["owner_id"].as_str(), Some(alice_id.as_str()));
        expected = phase;
        execute(server, &alice, &upsert(&own(key, phase), change)).await?;
        expect_rows(server, &alice, &full, &format!("WHERE {TARGET}"), &[("u", "one", phase)])
            .await?;
        expect_rows(server, &bob, &full, "", &[("u", "two", "bob")]).await?;
    }
    expect_rows(
        server,
        &root,
        &full,
        "",
        &[
            ("u", "four", "cold"),
            ("u", "one", "cold"),
            ("u", "three", "hot"),
            ("u", "two", "bob"),
        ],
    )
    .await?;
    execute(server, &root, &format!("DROP SCHEMA {ns} CASCADE")).await?;
    Ok(())
}

#[tokio::test]
#[serial]
async fn shared_single_key_upsert_checks_returning_and_transaction_overlay() -> Result<()> {
    let server = get_global_server().await;
    let ns = unique_namespace("upsert_rls");
    let table = format!("{ns}.{TABLE}");
    let root = server.bearer_auth_header("root")?;
    let (alice, owner) =
        create_user_auth_header_with_id(server, "rls_writer", "UserPass123!", &Role::User).await?;
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {table} (id INT PRIMARY KEY, owner_id TEXT, reader_id TEXT, label TEXT) WITH (TYPE='SHARED')"),
        format!("CREATE POLICY writer ON {table} FOR INSERT TO user WITH CHECK (owner_id = CURRENT_USER)"),
        format!("CREATE POLICY editor ON {table} FOR UPDATE TO user USING (owner_id = CURRENT_USER) WITH CHECK (owner_id = CURRENT_USER)"),
        format!("CREATE POLICY reader ON {table} FOR SELECT TO user USING (reader_id = CURRENT_USER)"),
    ] {
        execute(server, &root, &sql).await?;
    }
    let write = |id: i32, reader: &str, label: &str| {
        format!("INSERT INTO {table} VALUES ({id},'{owner}','{reader}','{label}') ON CONFLICT (id)")
    };
    let seed = format!("{} DO NOTHING", write(1, &owner, "before"));
    execute(server, &alice, &seed).await?;
    execute(server, &alice, &format!("{} DO NOTHING", write(2, "private", "secret"))).await?;
    for (phase, next) in [("hot", 3), ("cold", 4)] {
        if phase == "cold" {
            flush_table_and_wait(server, &ns, TABLE).await?;
            wait_for_parquet_files_for_table(server, &ns, TABLE, 1, Duration::from_secs(30))
                .await?;
        }
        // Neither branch can disclose rows hidden by SELECT.
        let reveal = format!(
            "{} DO UPDATE SET reader_id = EXCLUDED.reader_id RETURNING label",
            write(2, &owner, "probe")
        );
        denied(server, &alice, &reveal).await?;
        let hidden = format!(
            "{} DO UPDATE SET label = EXCLUDED.label RETURNING label",
            write(next, "private", "new")
        );
        denied(server, &alice, &hidden).await?;
        let skip = format!("{} DO NOTHING RETURNING label", write(1, &owner, "ignored"));
        assert!(execute(server, &alice, &skip).await?.rows_as_maps().is_empty());

        // Repeated keys use the previous candidate's full row for policy checks.
        let batch = format!(
            "INSERT INTO {table} VALUES (1,'{owner}','{owner}','intermediate'), \
             (1,'{owner}','{owner}','{phase}') ON CONFLICT (id) DO UPDATE SET label = EXCLUDED.label"
        );
        execute(server, &alice, &batch).await?;
        let read = format!("SELECT label FROM {table} ORDER BY id");
        let visible = execute(server, &alice, &read).await?.rows_as_maps();
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0]["label"].as_str(), Some(phase));
        let all = execute(server, &root, &read).await?.rows_as_maps();
        assert_eq!(all.len(), 2);
        assert_eq!(all[1]["label"].as_str(), Some("secret"));
    }
    // Explicit BEGIN over HTTP requires an elevated role. The stored owner
    // must survive both transaction-local patches, including in RETURNING.
    let first = write(1, &owner, "first");
    let second = write(1, &owner, "second");
    let transaction = format!(
        "BEGIN; {first} DO UPDATE SET label = EXCLUDED.label; \
         {second} DO UPDATE SET label = EXCLUDED.label RETURNING owner_id, label; COMMIT;"
    );
    let response = execute(server, &root, &transaction).await?;
    let returned = response
        .results
        .iter()
        .find_map(|result| result.row_as_map(0))
        .expect("the second update should return a row");
    assert_eq!(returned["owner_id"].as_str(), Some(owner.as_str()));
    assert_eq!(returned["label"].as_str(), Some("second"));
    execute(server, &root, &format!("DROP SCHEMA {ns} CASCADE")).await?;
    Ok(())
}
