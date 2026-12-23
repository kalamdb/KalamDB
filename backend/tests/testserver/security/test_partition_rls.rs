//! Real server, typed PG operations, HTTP SQL and WebSocket subscriptions.
use std::{collections::BTreeMap, time::Duration};

use datafusion::scalar::ScalarValue;
use kalam_client::{
    models::{ChangeEvent, ResponseStatus},
    SubscriptionManager,
};
use kalamdb_backend::session::BackendAuth;
use kalamdb_commons::{
    models::{
        pg_operations::{DeleteRequest, InsertRequest, UpdateRequest},
        rows::Row,
        SessionOrigin, UserId,
    },
    Role, SchemaId, TableId, TableType,
};
use kalamdb_pg_bridge::{OperationExecutor, OperationService};
use tokio::time::timeout;
use tonic::Code;

use super::test_support::{
    auth_helper::create_user_auth_header,
    consolidated_helpers::{get_count_value, unique_namespace},
    flush::{flush_table_and_wait, wait_for_parquet_files_for_table},
    http_server::{acquire_test_lock, get_global_server, HttpTestServer},
    query_helpers::assert_query_success,
};

const OWNER: &str = "partition_reader";
const WRITER: &str = "partition_writer";

async fn create_table(server: &HttpTestServer, ns: &str, kind: TableType) -> anyhow::Result<()> {
    let options = match kind {
        TableType::User => "TYPE='USER'",
        TableType::Stream => "TYPE='STREAM', TTL_SECONDS=3600",
        _ => unreachable!(),
    };
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.events (id BIGINT PRIMARY KEY, audience TEXT, body TEXT) WITH ({options})"),
        format!("CREATE POLICY visible ON {ns}.events FOR SELECT TO user USING (audience = 'public')"),
        format!("CREATE POLICY backend ON {ns}.events FOR ALL TO service USING (true) WITH CHECK (true)"),
    ] {
        assert_query_success(&server.execute_sql(&sql).await?, &sql);
    }
    Ok(())
}

async fn flush(server: &HttpTestServer, ns: &str) -> anyhow::Result<()> {
    flush_table_and_wait(server, ns, "events").await?;
    wait_for_parquet_files_for_table(server, ns, "events", 1, Duration::from_secs(15)).await?;
    Ok(())
}

async fn snapshot(subscription: &mut SubscriptionManager) -> anyhow::Result<Vec<String>> {
    let mut bodies = Vec::new();
    loop {
        match subscription.next().await.expect("subscription ended")? {
            ChangeEvent::Ack { .. } => {},
            ChangeEvent::InitialDataBatch {
                rows,
                batch_control,
                ..
            } => {
                for row in rows {
                    bodies.push(row["body"].as_text().unwrap().to_string());
                }
                if !batch_control.has_more {
                    bodies.sort();
                    return Ok(bodies);
                }
            },
            event => anyhow::bail!("unexpected snapshot event {event:?}"),
        }
    }
}

async fn exercise_live(kind: TableType) -> anyhow::Result<()> {
    let _guard = acquire_test_lock().await;
    let server = get_global_server().await;
    let ns = unique_namespace("partition_live");
    create_table(server, &ns, kind).await?;
    let owner = create_user_auth_header(server, OWNER, "TestPass123!", &Role::User).await?;
    let other =
        create_user_auth_header(server, "other_reader", "TestPass123!", &Role::User).await?;
    let writer = create_user_auth_header(server, WRITER, "TestPass123!", &Role::Service).await?;
    let client = server.link_client(OWNER);
    let insert_pair = |first: i64| {
        format!(
            "EXECUTE AS USER '{OWNER}' (INSERT INTO {ns}.events (id, audience, body) VALUES \
         ({first}, 'private', 'hidden'), ({}, 'public', 'visible-{first}'))",
            first + 1
        )
    };
    assert_query_success(
        &server.execute_sql_with_auth(&insert_pair(1), &writer).await?,
        "service insert",
    );
    let query = format!("SELECT body FROM {ns}.events WHERE id > 0");
    let mut expected = vec!["visible-1".to_string()];
    for first in [3, 5] {
        if first == 5 {
            if kind == TableType::Stream {
                break;
            }
            flush(server, &ns).await?;
        }
        for sql in [
            format!("INSERT INTO {ns}.events (id, audience, body) VALUES (99, 'public', 'client')"),
            format!("DELETE FROM {ns}.events WHERE id = 2"),
        ] {
            let denied = server.execute_sql_with_auth(&sql, &owner).await?;
            assert_eq!(denied.status, ResponseStatus::Error, "{sql}");
            let msg = denied.error.unwrap().message.to_lowercase();
            assert!(
                msg.contains("denied") || msg.contains("permission") || msg.contains("security"),
                "{msg}"
            );
        }
        for (auth, count) in [(&owner, expected.len() as i64), (&other, 0)] {
            let count_sql = format!(
                "SELECT COUNT(*) AS total FROM {ns}.events WHERE audience = 'private' OR true"
            );
            let result = server.execute_sql_with_auth(&count_sql, auth).await?;
            assert_query_success(&result, &count_sql);
            assert_eq!(get_count_value(&result, -1), count);
        }
        let point = server
            .execute_sql_with_auth(&format!("SELECT body FROM {ns}.events WHERE id = 1"), &owner)
            .await?;
        assert_query_success(&point, "hidden point lookup");
        assert!(point.rows_as_maps().is_empty());
        let mut subscription = client.live_events(&query).await?;
        assert_eq!(timeout(Duration::from_secs(10), snapshot(&mut subscription)).await??, expected);
        assert_query_success(
            &server.execute_sql_with_auth(&insert_pair(first), &writer).await?,
            "live service write",
        );
        let event = timeout(Duration::from_secs(10), subscription.next())
            .await?
            .expect("subscription ended")?;
        let ChangeEvent::Insert { rows, .. } = event else {
            anyhow::bail!("unexpected live event {event:?}")
        };
        assert_eq!(rows.len(), 1);
        let visible = format!("visible-{first}");
        assert_eq!(rows[0]["body"].as_text(), Some(visible.as_str()));
        expected.push(visible);
    }

    // A policy with no row filter still grants only reads in this partition.
    let grant = format!("ALTER POLICY visible ON {ns}.events USING (true)");
    assert_query_success(&server.execute_sql(&grant).await?, &grant);
    let all = server.execute_sql_with_auth(&query, &owner).await?;
    assert_query_success(&all, "unfiltered owner read");
    assert_eq!(all.rows_as_maps().len(), expected.len() * 2);
    let other_rows = server.execute_sql_with_auth(&query, &other).await?;
    assert_query_success(&other_rows, "other partition");
    assert!(other_rows.rows_as_maps().is_empty());
    let delete = format!("DELETE FROM {ns}.events WHERE id = 1");
    assert_eq!(
        server.execute_sql_with_auth(&delete, &owner).await?.status,
        ResponseStatus::Error
    );
    let delegated = format!("EXECUTE AS USER '{OWNER}' ({delete})");
    assert_query_success(
        &server.execute_sql_with_auth(&delegated, &writer).await?,
        "backend delete",
    );
    let remaining = server.execute_sql_with_auth(&query, &owner).await?;
    assert_query_success(&remaining, "owner after delete");
    assert_eq!(remaining.rows_as_maps().len(), expected.len() * 2 - 1);
    Ok(())
}

#[tokio::test]
#[ntest::timeout(120000)]
async fn user_rls_live_before_and_after_flush() -> anyhow::Result<()> {
    exercise_live(TableType::User).await
}

#[tokio::test]
#[ntest::timeout(60000)]
async fn stream_rls_live_and_reads() -> anyhow::Result<()> {
    exercise_live(TableType::Stream).await
}

fn event(id: i64, audience: &str) -> Row {
    Row::new(BTreeMap::from([
        ("id".into(), ScalarValue::Int64(Some(id))),
        ("audience".into(), ScalarValue::Utf8(Some(audience.into()))),
        ("body".into(), ScalarValue::Utf8(Some(format!("event-{id}")))),
    ]))
}

#[tokio::test]
#[ntest::timeout(120000)]
async fn typed_partition_rls_writes() -> anyhow::Result<()> {
    let _guard = acquire_test_lock().await;
    let server = get_global_server().await;
    let owner = create_user_auth_header(server, OWNER, "TestPass123!", &Role::User).await?;
    create_user_auth_header(server, WRITER, "TestPass123!", &Role::Service).await?;
    let app = server.app_context();
    let sessions = app.backend_session_manager();
    let bridge = OperationService::new(app.clone());
    let client = "pg-101-abcdef01";
    let service = "pg-102-abcdef02";
    for (session, name, role) in [
        (client, OWNER, Role::User),
        (service, WRITER, Role::Service),
    ] {
        sessions
            .open_session(
                SessionOrigin::ExtensionBridge,
                session,
                BackendAuth::new(UserId::new(name), role, "account_login", i64::MAX),
                None,
                None,
            )
            .unwrap();
    }
    for table_type in [TableType::User, TableType::Stream] {
        let ns = unique_namespace("typed_rls");
        create_table(server, &ns, table_type).await?;
        let table_id = TableId::from_namespace(SchemaId::new(&ns), "events");
        let insert = |session: &str, id| InsertRequest {
            table_id: table_id.clone(),
            table_type,
            session_id: Some(session.into()),
            user_id: Some(UserId::new(OWNER)),
            rows: vec![event(id, "public")],
        };
        let delete = |session: &str, id: i64| DeleteRequest {
            table_id: table_id.clone(),
            table_type,
            session_id: Some(session.into()),
            user_id: Some(UserId::new(OWNER)),
            pk_value: id.to_string(),
        };
        let update = |session: &str, audience: &str| UpdateRequest {
            table_id: table_id.clone(),
            table_type,
            session_id: Some(session.into()),
            user_id: Some(UserId::new(OWNER)),
            pk_value: "1".into(),
            updates: vec![Row::new(BTreeMap::from([(
                "audience".into(),
                ScalarValue::Utf8(Some(audience.into())),
            )]))],
        };
        assert_eq!(bridge.execute_insert(insert(service, 1)).await?.affected_rows, 1);
        let mut wrong_partition = insert(client, 10);
        wrong_partition.user_id = Some(UserId::new("other_reader"));
        assert_eq!(
            bridge.execute_insert(wrong_partition).await.unwrap_err().code(),
            Code::PermissionDenied
        );
        let mut wrong_type = insert(client, 11);
        wrong_type.table_type = TableType::Shared;
        assert_eq!(
            bridge.execute_insert(wrong_type).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
        for cold in [false, true] {
            if cold {
                if table_type == TableType::Stream {
                    break;
                }
                flush(server, &ns).await?;
            }
            assert_eq!(
                bridge.execute_insert(insert(client, 2)).await.unwrap_err().code(),
                Code::PermissionDenied
            );
            assert_eq!(
                bridge.execute_delete(delete(client, 1)).await.unwrap_err().code(),
                Code::PermissionDenied
            );
            if table_type == TableType::User {
                assert_eq!(
                    bridge.execute_update(update(client, "private")).await.unwrap_err().code(),
                    Code::PermissionDenied
                );
            }
            let query = format!("SELECT body FROM {ns}.events WHERE id = 1");
            let result = server.execute_sql_with_auth(&query, &owner).await?;
            assert_query_success(&result, &query);
            assert_eq!(result.rows_as_maps().len(), 1);
            if table_type == TableType::User {
                assert_eq!(
                    bridge.execute_update(update(service, "private")).await?.affected_rows,
                    1
                );
                let hidden = server.execute_sql_with_auth(&query, &owner).await?;
                assert_query_success(&hidden, &query);
                assert!(hidden.rows_as_maps().is_empty());
                assert_eq!(
                    bridge.execute_update(update(service, "public")).await?.affected_rows,
                    1
                );
            }
        }
        // A service grant still enforces WITH CHECK. Reject the full batch
        // before applying even its first, otherwise permitted, event.
        let restrict =
            format!("ALTER POLICY backend ON {ns}.events WITH CHECK (audience = 'public')");
        assert_query_success(&server.execute_sql(&restrict).await?, &restrict);
        let mut batch = insert(service, 3);
        batch.rows.push(event(4, "private"));
        assert_eq!(bridge.execute_insert(batch).await.unwrap_err().code(), Code::PermissionDenied);
        assert_eq!(bridge.execute_delete(delete(service, 1)).await?.affected_rows, 1);
        let result = server
            .execute_sql_with_auth(&format!("SELECT id FROM {ns}.events"), &owner)
            .await?;
        assert_query_success(&result, "verify service delete");
        assert!(result.rows_as_maps().is_empty());
    }
    for session in [client, service] {
        sessions.close_session(session).await.unwrap();
    }
    Ok(())
}
