//! End-to-end SQL, ordered WebSocket feeds, and Rust Link materialization.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use kalam_client::{
    models::{ChangeEvent, ProtocolOptions, ResponseStatus, RowData, SerializationType},
    AuthProvider, ConnectionOptions, EventHandlers, JoinRowId, KalamLinkClient, LiveRowsConfig,
    LiveRowsEvent, LiveRowsSubscription, SubscriptionConfig,
};
use kalamdb_commons::Role;
use serde_json::Value;
use tokio::time::{timeout, Duration};

use super::test_support::{consolidated_helpers::unique_namespace, http_server::HttpTestServer};

async fn go_offline(client: &KalamLinkClient) -> anyhow::Result<()> {
    assert!(client.notify_network_change(Some(vec![]))?);
    timeout(Duration::from_secs(5), async {
        while client.is_connected().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?;
    Ok(())
}

async fn expect_cleanup(server: &HttpTestServer, sql: &str) -> anyhow::Result<()> {
    timeout(Duration::from_secs(5), async {
        loop {
            let routes = server.execute_sql(sql).await?;
            anyhow::ensure!(routes.success(), "{routes:?}");
            if routes.rows().is_empty() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await?
}

async fn expect_rows(stream: &mut LiveRowsSubscription, title: &str, bodies: &[&str]) {
    let event = timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("joined snapshot timed out")
        .expect("stream ended")
        .unwrap();
    let LiveRowsEvent::Rows {
        subscription_id,
        rows,
        last_seq_id,
    } = event
    else {
        panic!("unexpected event {event:?}");
    };
    assert_eq!(subscription_id, stream.subscription_id());
    assert!(last_seq_id.is_none(), "two tables have independent cursors");
    let mut actual = Vec::new();
    for row in &rows {
        assert_eq!(row.len(), 3, "internal keys must stay hidden: {row:?}");
        assert_eq!(row["title"].as_str(), Some(title));
        assert!(row.contains_key("message_id"));
        actual.push(row["body"].as_str().unwrap());
    }
    actual.sort_unstable();
    assert_eq!(actual, bodies);
}

#[tokio::test]
async fn test_live_inner_join() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("live_join");
    let c = format!("{ns}.conversations");
    let m = format!("{ns}.messages");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {c} (id INT PRIMARY KEY, title TEXT) WITH (TYPE = 'USER')"),
        format!(
            "CREATE TABLE {m} (id INT PRIMARY KEY, conversation_id INT, body TEXT) WITH (TYPE = \
             'USER')"
        ),
        format!("INSERT INTO {c} VALUES (42, 'hello'), (43, 'other')"),
        format!(
            "INSERT INTO {m} VALUES (1, 42, 'a'), (2, 42, 'b'), (3, 43, 'hidden'), (4, NULL, \
             'null')"
        ),
    ] {
        let resp = server.execute_sql(&sql).await?;
        assert_eq!(resp.status, ResponseStatus::Success, "{sql}: {resp:?}");
    }
    let client = server.link_client("root");
    let sql = format!(
        "SELECT c.title, m.id AS message_id, m.body FROM {c} c INNER JOIN {m} m ON c.id = \
         m.conversation_id WHERE c.id = 42"
    );
    let mut joined = client.live(&sql).await?;
    expect_rows(&mut joined, "hello", &["a", "b"]).await;
    assert_eq!(client.subscriptions().await.iter().filter(|s| !s.closed).count(), 2);
    let routes_sql = format!("SELECT connection_id, table_name, query, changes FROM system.live WHERE namespace_id = '{ns}'");
    let routes = server.execute_sql(&routes_sql).await?;
    assert!(routes.success(), "{routes:?}");
    let sources = routes.rows_as_maps();
    assert_eq!(sources.len(), 2, "{sources:?}");
    assert_eq!(sources[0]["connection_id"], sources[1]["connection_id"]);
    assert_ne!(sources[0]["table_name"], sources[1]["table_name"]);
    for source in sources {
        let query = source["query"].as_str().unwrap();
        assert!(!query.contains(" JOIN ") && query.contains(" = 42"), "{query}");
    }
    let metadata = server.execute_sql(&format!("SUBSCRIBE TO {sql}")).await?;
    assert_eq!(metadata.status, ResponseStatus::Success, "{metadata:?}");
    // The raw event API has no materializer and cannot opt into source frames.
    assert!(client.live_events(&sql).await.is_err());
    assert!(client.live(&sql.replace("INNER JOIN", "LEFT JOIN")).await.is_err());
    assert!(client.live(&sql.replace(" WHERE c.id = 42", "")).await.is_err());
    assert!(client.live(&sql.replace(&m, "system.users")).await.is_err());
    assert_eq!(client.subscriptions().await.iter().filter(|s| !s.closed).count(), 2);
    let mut ordinary = client.live(&format!("SELECT * FROM {c} WHERE id = 43")).await?;
    assert!(ordinary.next_join_delta().await.unwrap().is_err());
    // A single-table acknowledgement may publish an empty view before the page.
    let mut first = timeout(Duration::from_secs(5), ordinary.next()).await?.unwrap()?;
    if matches!(&first, LiveRowsEvent::Rows { rows, .. } if rows.is_empty()) {
        first = timeout(Duration::from_secs(5), ordinary.next()).await?.unwrap()?;
    }
    assert!(
        matches!(&first, LiveRowsEvent::Rows { rows, .. } if rows.len() == 1 && rows[0]["title"].as_str() == Some("other")),
        "{first:?}"
    );
    assert_eq!(client.subscriptions().await.iter().filter(|s| !s.closed).count(), 3);
    for (write, title, bodies) in [
        (format!("UPDATE {c} SET title = 'new' WHERE id = 42"), "new", vec!["a", "b"]),
        (format!("INSERT INTO {m} VALUES (5, 42, 'c')"), "new", vec!["a", "b", "c"]),
        (format!("UPDATE {m} SET body = 'd' WHERE id = 1"), "new", vec!["b", "c", "d"]),
        (
            format!("UPDATE {m} SET conversation_id = 43 WHERE id = 1"),
            "new",
            vec!["b", "c"],
        ),
        (
            format!("UPDATE {m} SET conversation_id = 42 WHERE id = 3"),
            "new",
            vec!["b", "c", "hidden"],
        ),
        (format!("DELETE FROM {m} WHERE id = 2"), "new", vec!["c", "hidden"]),
        (format!("DELETE FROM {c} WHERE id = 42"), "", vec![]),
        (format!("INSERT INTO {c} VALUES (42, 'back')"), "back", vec!["c", "hidden"]),
    ] {
        let resp = server.execute_sql(&write).await?;
        assert_eq!(resp.status, ResponseStatus::Success, "{write}: {resp:?}");
        expect_rows(&mut joined, title, &bodies).await;
        if bodies == ["a", "b"] {
            // Renaming the parent updates two output rows with one wire delta.
            let routes = server.execute_sql(&routes_sql).await?;
            assert!(routes.success());
            let sent: i64 = routes
                .rows_as_maps()
                .iter()
                .map(|row| row["changes"].as_big_int().unwrap())
                .sum();
            assert_eq!(sent, 1, "{routes:?}");
        }
        let snapshot = server.execute_sql(&sql).await?;
        assert!(snapshot.success(), "{snapshot:?}");
        let expected = snapshot.rows_as_maps();
        assert!(expected.iter().all(|r| r["title"].as_str() == Some(title)));
        let mut server_bodies: Vec<_> =
            expected.iter().map(|r| r["body"].as_str().unwrap()).collect();
        server_bodies.sort_unstable();
        assert_eq!(server_bodies, bodies);
    }
    joined.close().await?;
    assert!(joined.next().await.is_none());
    assert_eq!(client.subscriptions().await.iter().filter(|s| !s.closed).count(), 1);
    ordinary.close().await?;
    expect_cleanup(server, &routes_sql).await?;
    // Domain row frames and a one-row page size exercise both source cursors.
    let binary = client.with_isolated_websocket(ConnectionOptions::default().with_protocol(
        ProtocolOptions {
            serialization: SerializationType::Domain,
            ..Default::default()
        },
    ));
    binary.notify_network_change(Some(vec!["wifi".into()]))?;
    let mut config = SubscriptionConfig::new("paged", &sql);
    config.options.as_mut().unwrap().batch_size = Some(1);
    let mut paged = binary.live_with_config(config, LiveRowsConfig::default()).await?;
    expect_rows(&mut paged, "back", &["c", "hidden"]).await;
    // A dropped socket must replace both snapshots. Delete one child while offline.
    go_offline(&binary).await?;
    let delete = server.execute_sql(&format!("DELETE FROM {m} WHERE id = 3")).await?;
    assert!(delete.success());
    assert!(binary.notify_network_change(Some(vec!["mobile".into()]))?);
    expect_rows(&mut paged, "back", &["c"]).await;
    // A cancelled handle must not revive after an offline transition.
    go_offline(&binary).await?;
    binary.cancel_subscription(paged.subscription_id()).await?;
    assert!(timeout(Duration::from_secs(3), paged.next()).await?.is_none());
    assert!(binary.notify_network_change(Some(vec!["wifi".into()]))?);
    assert!(binary.subscriptions().await.iter().all(|s| s.closed));

    // Equal join keys from a different USER partition cannot cross either stream.
    let username = unique_namespace("join_user");
    server.ensure_user_exists(&username, "KalamTest_792!", &Role::User).await?;
    let other = server.link_client(&username);
    let mut isolated = other.live(&sql).await?;
    expect_rows(&mut isolated, "", &[]).await;
    for sql in [
        format!("INSERT INTO {c} VALUES (42, 'private')"),
        format!("INSERT INTO {m} VALUES (5, 42, 'mine')"),
    ] {
        let result = other.execute_query(&sql, None, None, None).await?;
        assert!(result.success(), "{result:?}");
    }
    expect_rows(&mut isolated, "", &[]).await;
    expect_rows(&mut isolated, "private", &["mine"]).await;
    other.cancel_subscription(isolated.subscription_id()).await?;
    assert!(
        timeout(Duration::from_secs(5), isolated.next()).await?.is_none(),
        "cancellation must never reopen a JOIN"
    );
    assert!(other.subscriptions().await.iter().all(|s| s.closed));
    Ok(())
}

/// Compare complete projected rows with the database under the same non-admin identity.
/// No polling of the data or per-row queries. Each write must cause one converged snapshot.
async fn check_join(
    client: &KalamLinkClient,
    stream: &mut LiveRowsSubscription,
    sql: &str,
    expected: usize,
) -> anyhow::Result<()> {
    let event = timeout(Duration::from_secs(5), stream.next()).await?.expect("stream ended")?;
    let LiveRowsEvent::Rows { mut rows, .. } = event else {
        panic!("unexpected event {event:?}")
    };
    let result = client.execute_query(sql, None, None, None).await?;
    assert!(result.success(), "{result:?}");
    let mut oracle = result.rows_as_maps();
    assert_eq!(oracle.len(), expected, "{sql}: {oracle:?}");
    assert_eq!(rows.len(), expected, "{sql}: {rows:?}");
    // SQL and hash-index iteration need not agree on order.
    rows.sort_unstable_by_key(|row| row["mid"].as_i64().unwrap());
    oracle.sort_unstable_by_key(|row| row["mid"].as_i64().unwrap());
    assert_eq!(rows, oracle, "{sql}");
    Ok(())
}

#[tokio::test]
async fn mixed_sources_and_dependent_keys() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("live_mixed");
    let user = unique_namespace("join_member");
    server.ensure_user_exists(&user, "KalamTest_792!", &Role::User).await?;
    let client = server.link_client(&user);
    let room = format!("{ns}.rooms");
    let msg = format!("{ns}.messages");
    let profile = format!("{ns}.profiles");
    let prefs = format!("{ns}.prefs_live");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {room} (id INT PRIMARY KEY, title TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {prefs} (id INT PRIMARY KEY, theme TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {msg} (id INT PRIMARY KEY, room_id INT, sender TEXT, owner_id TEXT, body TEXT) WITH (TYPE='SHARED')"),
        format!("CREATE TABLE {profile} (id TEXT PRIMARY KEY, owner_id TEXT, label TEXT) WITH (TYPE='SHARED')"),
        format!("CREATE POLICY msg_read ON {msg} FOR SELECT TO user USING (owner_id = CURRENT_USER)"),
        format!("CREATE POLICY profile_read ON {profile} FOR SELECT TO user USING (owner_id = CURRENT_USER)"),
        format!("INSERT INTO {msg} VALUES (1,42,'a','{user}','one'),(2,42,'a','{user}','two'),(3,42,'x','other','hidden'),(4,43,'x','{user}','elsewhere')"),
        format!("INSERT INTO {profile} VALUES ('a','{user}','A'),('b''s','{user}','B'),('x','{user}','unused'),('z','other','secret')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(),"{sql}: {result:?}");
    }
    for sql in [
        format!("INSERT INTO {room} VALUES (42,'room')"),
        format!("INSERT INTO {prefs} VALUES (42,'dark')"),
    ] {
        assert!(client.execute_query(&sql, None, None, None).await?.success());
    }
    let fixed = format!(
        "SELECT r.title, m.id AS mid, m.body, p.theme FROM {room} r \
        JOIN {msg} m ON r.id = m.room_id \
        JOIN {prefs} p ON p.id = r.id WHERE m.room_id = 42"
    );
    let mut rows = client.live(&fixed).await?;
    check_join(&client, &mut rows, &fixed, 2).await?;
    assert_eq!(client.subscriptions().await.iter().filter(|s| !s.closed).count(), 3);
    assert!(client
        .execute_query(&format!("UPDATE {prefs} SET theme='light' WHERE id=42"), None, None, None)
        .await?
        .success());
    check_join(&client, &mut rows, &fixed, 2).await?;
    rows.close().await?;

    let sql = format!(
        "SELECT r.title, m.id AS mid, m.body, p.theme, s.label FROM {room} r \
        INNER JOIN {msg} m ON r.id = m.room_id \
        JOIN {prefs} p ON p.id = r.id \
        INNER JOIN {profile} s ON m.sender = s.id WHERE r.id = 42"
    );
    let mut config = SubscriptionConfig::new("mixed", &sql);
    config.options.as_mut().unwrap().batch_size = Some(1);
    let mut stream = client.live_with_config(config, LiveRowsConfig::default()).await?;
    check_join(&client, &mut stream, &sql, 2).await?;
    let route_sql = format!("SELECT query FROM system.live WHERE namespace_id='{ns}'");
    let routes = server.execute_sql(&route_sql).await?.rows_as_maps();
    assert_eq!(routes.len(), 4, "{routes:?}");
    let lookup = routes
        .iter()
        .filter_map(|r| r["query"].as_str())
        .find(|q| q.contains("profiles"))
        .unwrap();
    assert!(
        lookup.contains("WHERE") && lookup.contains("'a'") && !lookup.contains("'x'"),
        "{lookup}"
    );
    // Rebuild the dependent lookup from current messages after a network handoff.
    client.notify_network_change(Some(vec!["wifi".into()]))?;
    go_offline(&client).await?;
    assert!(server
        .execute_sql(&format!("UPDATE {msg} SET sender='b''s' WHERE id=2"))
        .await?
        .success());
    assert!(client.notify_network_change(Some(vec!["mobile".into()]))?);
    check_join(&client, &mut stream, &sql, 2).await?;

    for (write, count) in [
        (format!("UPDATE {msg} SET sender='a' WHERE id=2"), 2),
        (format!("UPDATE {profile} SET label='renamed' WHERE id='a'"), 2),
        (format!("UPDATE {msg} SET sender='b''s' WHERE id=2"), 2),
        (format!("UPDATE {profile} SET owner_id='other' WHERE id='a'"), 1),
        (format!("UPDATE {profile} SET owner_id='{user}' WHERE id='a'"), 2),
        (format!("UPDATE {msg} SET owner_id='other' WHERE id=1"), 1),
        (format!("UPDATE {msg} SET sender='z' WHERE id=2"), 0),
        (format!("DELETE FROM {msg} WHERE id=2"), 0),
        (format!("INSERT INTO {msg} VALUES (5,42,'a','{user}','back')"), 1),
    ] {
        let result = server.execute_sql(&write).await?;
        assert!(result.success(), "{write}: {result:?}");
        check_join(&client, &mut stream, &sql, count).await?;
    }
    client.cancel_subscription(stream.subscription_id()).await?;
    assert!(timeout(Duration::from_secs(5), stream.next()).await?.is_none());
    assert!(client.subscriptions().await.iter().all(|s| s.closed));
    expect_cleanup(server, &route_sql).await?;

    // A group can also consist entirely of SHARED sources. Cancel while
    // the initial snapshot is still queued, then reuse the same public id.
    let shared = format!(
        "SELECT m.id AS mid,m.body,s.label FROM {msg} m \
        JOIN {profile} s ON m.sender=s.id WHERE m.sender='a'"
    );
    let config = SubscriptionConfig::new("shared", &shared);
    let mut queued = client.live_with_config(config.clone(), LiveRowsConfig::default()).await?;
    client.cancel_subscription("shared").await?;
    let mut replacement = client.live_with_config(config, LiveRowsConfig::default()).await?;
    assert!(timeout(Duration::from_secs(5), queued.next()).await?.is_none());
    check_join(&client, &mut replacement, &shared, 1).await?;
    replacement.close().await?;
    expect_cleanup(server, &route_sql).await
}

#[tokio::test]
async fn membership_changes_refresh_the_join_without_message_writes() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("join_seats");
    let user = unique_namespace("seat_owner");
    server.ensure_user_exists(&user, "KalamTest_792!", &Role::User).await?;
    let client = server.link_client(&user);
    let grant = format!("INSERT INTO {ns}.seats (id,user_id,room_id) VALUES (1,'{user}',42)");
    let revoke = format!("DELETE FROM {ns}.seats WHERE id=1");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.seats (id INT PRIMARY KEY, user_id TEXT, room_id INT) WITH (TYPE='SHARED')"),
        format!("CREATE TABLE {ns}.messages (id INT PRIMARY KEY, room_id INT, body TEXT) WITH (TYPE='SHARED')"),
        format!("CREATE TABLE {ns}.rooms (id INT PRIMARY KEY, title TEXT) WITH (TYPE='USER')"),
        format!("CREATE POLICY seat_read ON {ns}.messages FOR SELECT TO user USING (room_id IN (SELECT room_id FROM {ns}.seats WHERE user_id=CURRENT_USER))"),
        format!("INSERT INTO {ns}.messages VALUES (1,42,'member')"),
    ]{
        let result=server.execute_sql(&sql).await?;
        assert!(result.success(),"{sql}: {result:?}");
    }
    assert!(client
        .execute_query(&format!("INSERT INTO {ns}.rooms VALUES (42,'room')"), None, None, None)
        .await?
        .success());
    let sql=format!("SELECT m.id AS mid,m.body,r.title FROM {ns}.rooms r JOIN {ns}.messages m ON r.id=m.room_id WHERE r.id=42");
    let mut stream = client.live(&sql).await?;
    check_join(&client, &mut stream, &sql, 0).await?;
    // Wait for the replacement snapshot after ALTER before revoking access.
    let alter = format!("ALTER TABLE {ns}.seats ADD COLUMN note TEXT");
    for (change, count) in [(&grant, 1), (&alter, 1), (&revoke, 0), (&grant, 1)] {
        let result = server.execute_sql(change).await?;
        assert!(result.success(), "{change}: {result:?}");
        check_join(&client, &mut stream, &sql, count).await?;
    }
    stream.close().await?;
    Ok(())
}

#[tokio::test]
async fn dependent_join_fetches_only_new_keys_and_fans_out_profile_changes() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("live_delta");
    // Inspect actual WebSocket snapshot rows independently of the SQL oracle.
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let received = Arc::clone(&snapshots);
    let client = KalamLinkClient::builder()
        .base_url(server.base_url())
        .auth(AuthProvider::jwt_token(server.create_jwt_token("root")))
        .connection_options(ConnectionOptions::default().with_protocol(ProtocolOptions::default()))
        .event_handlers(EventHandlers::new().on_receive(move |raw| {
            let Ok(frame) = serde_json::from_str::<Value>(raw) else {
                return;
            };
            if frame["type"] == "initial_data_batch" {
                if let Some(rows) = frame["rows"].as_array() {
                    received.lock().unwrap().extend(rows.iter().cloned());
                }
            }
        }))
        .build()?;
    let rooms = format!("{ns}.conversations");
    let profiles = format!("{ns}.profiles");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.teams (id INT PRIMARY KEY, name TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {rooms} (id INT PRIMARY KEY, team_id INT, owner_id INT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {profiles} (id INT PRIMARY KEY, display_name TEXT) WITH (TYPE='SHARED')"),
        format!("INSERT INTO {ns}.teams VALUES (42,'team')"),
        // Key 15 predates the last visible profile version. A changed-filter
        // replay from that version alone would never return it.
        format!("INSERT INTO {profiles} VALUES (15,'C'),(17,'unrelated')"),
        format!("INSERT INTO {profiles} VALUES (7,'A'),(9,'B')"),
        format!("INSERT INTO {rooms} VALUES (1,42,7),(2,42,7),(3,42,7),(4,42,7),(5,42,7),\
                 (6,42,7),(7,42,7),(8,42,7),(9,42,7),(10,42,7),(11,42,9),(12,43,17)"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let sql = format!(
        "SELECT t.name, c.id AS mid, u.display_name FROM {ns}.teams t \
         JOIN {rooms} c ON c.team_id=t.id JOIN {profiles} u ON c.owner_id=u.id WHERE t.id=42"
    );
    let query =
        format!("SELECT table_name, query, changes FROM system.live WHERE namespace_id='{ns}'");
    let mut stream = client.live(&sql).await?;
    check_join(&client, &mut stream, &sql, 11).await?;
    let before = client.subscriptions().await;
    assert_eq!(before.len(), 3);
    assert_eq!(snapshots.lock().unwrap().len(), 14);
    snapshots.lock().unwrap().clear();
    assert!(server
        .execute_sql(&format!("INSERT INTO {rooms} VALUES (13,42,15)"))
        .await?
        .success());
    check_join(&client, &mut stream, &sql, 12).await?;
    let after = client.subscriptions().await;
    assert_eq!(after.len(), 3);
    assert_eq!(before.iter().filter(|old| after.iter().any(|new| new.id == old.id)).count(), 2);
    {
        let rows = std::mem::take(&mut *snapshots.lock().unwrap());
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert_eq!(rows[0]["id"], 15);
        assert_eq!(rows[0]["display_name"], "C");
    }

    // A single profile event must update ten materialized conversations.
    for id in [7, 9, 15] {
        let update = format!("UPDATE {profiles} SET display_name='name{id}' WHERE id={id}");
        assert!(server.execute_sql(&update).await?.success());
        check_join(&client, &mut stream, &sql, 12).await?;
    }
    let current = client.subscriptions().await;
    assert_eq!(current.len(), after.len());
    assert!(after.iter().all(|old| current.iter().any(|s| s.id == old.id && !s.closed)));
    let routes = server.execute_sql(&query).await?.rows_as_maps();
    assert!(snapshots.lock().unwrap().is_empty(), "profile updates must not read snapshots");
    assert_eq!(routes.len(), 3, "{routes:?}");
    let filter = routes.iter().find(|r| r["table_name"].as_str() == Some("profiles")).unwrap()
        ["query"]
        .as_str()
        .unwrap();
    assert!(
        filter.contains(" IN (")
            && filter.contains('7')
            && filter.contains('9')
            && filter.contains("15")
            && !filter.contains("17)"),
        "{filter}"
    );
    for (table, changes) in [("teams", 0), ("conversations", 1), ("profiles", 3)] {
        let sent: i64 = routes
            .iter()
            .filter(|r| r["table_name"].as_str() == Some(table))
            .map(|r| r["changes"].as_big_int().unwrap())
            .sum();
        assert_eq!(sent, changes, "{routes:?}");
    }

    // An empty snapshot still covers this key. A later INSERT must join both rows.
    for (write, count) in [
        (format!("INSERT INTO {rooms} VALUES (14,42,16)"), 12),
        (format!("INSERT INTO {rooms} VALUES (15,42,16)"), 12),
        (format!("INSERT INTO {profiles} VALUES (16,'D')"), 14),
        (format!("UPDATE {rooms} SET owner_id=15 WHERE id=11"), 14),
        (format!("UPDATE {profiles} SET display_name='again' WHERE id=7"), 14),
        (format!("UPDATE {rooms} SET owner_id=9 WHERE id=11"), 14),
    ] {
        assert!(server.execute_sql(&write).await?.success(), "{write}");
        check_join(&client, &mut stream, &sql, count).await?;
    }
    {
        let rows = snapshots.lock().unwrap();
        assert_eq!(rows.len(), 1, "only the re-referenced user 9 needs a snapshot");
        assert_eq!(rows[0]["id"], 9);
    }
    stream.close().await?;
    expect_cleanup(server, &query).await
}

#[tokio::test]
async fn resuming_a_wider_filter_replays_edits_but_misses_older_profiles() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("join_cursor");
    let client = server.link_client("root");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.profiles (id INT PRIMARY KEY, label TEXT) WITH (TYPE='SHARED')"),
        format!("INSERT INTO {ns}.profiles VALUES (15,'old')"),
        format!("INSERT INTO {ns}.profiles VALUES (7,'seven'),(9,'nine')"),
    ] {
        assert!(server.execute_sql(&sql).await?.success());
    }
    let mut first = client
        .live_events_with_config(SubscriptionConfig::new(
            "same-profile-id",
            format!("SELECT id, label FROM {ns}.profiles WHERE id IN (7, 9)"),
        ))
        .await?;
    // Even with the same subscription ID, the cursor tracks table versions,
    // not the rows that belonged to the previous filter.
    let (mut domain, mut from) = (None, None);
    loop {
        match timeout(Duration::from_secs(3), first.next()).await?.unwrap()? {
            ChangeEvent::Ack { batch_control, .. } => {
                domain = batch_control.version_domain;
                from = batch_control.last_seq_id;
            },
            ChangeEvent::InitialDataBatch {
                rows,
                batch_control,
                ..
            } => {
                assert_eq!(rows.len(), 2);
                domain = domain.or(batch_control.version_domain);
                from = from.or(batch_control.last_seq_id);
                break;
            },
            event => panic!("unexpected {event:?}"),
        }
    }
    first.close().await?;
    assert!(server
        .execute_sql(&format!("UPDATE {ns}.profiles SET label='seven-new' WHERE id=7"))
        .await?
        .success());
    let mut config = SubscriptionConfig::new(
        "same-profile-id",
        format!("SELECT id, label FROM {ns}.profiles WHERE id IN (7, 9, 15)"),
    );
    let options = config.options.as_mut().unwrap();
    options.from = Some(from.expect("first cursor"));
    options.version_domain = Some(domain.expect("first domain"));
    options.replay_pages = Some(true);
    let mut widened = client.live_events_with_config(config).await?;
    let mut seen = Vec::new();
    loop {
        match timeout(Duration::from_secs(3), widened.next()).await?.unwrap()? {
            ChangeEvent::Ack { .. } => continue,
            ChangeEvent::InitialDataBatch {
                rows,
                batch_control,
                ..
            } => {
                seen.extend(rows);
                if !batch_control.has_more {
                    break;
                }
            },
            ChangeEvent::Update { rows, .. } | ChangeEvent::Insert { rows, .. } => {
                seen.extend(rows)
            },
            event => panic!("unexpected {event:?}"),
        }
    }
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert_eq!(seen[0]["id"].as_i64(), Some(7));
    assert_eq!(seen[0]["label"].as_str(), Some("seven-new"));
    widened.close().await?;
    Ok(())
}

#[tokio::test]
async fn dependent_join_pages_new_children_and_tracks_their_own_lookups() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("join_pages");
    let client = server.link_client("root");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.teams (id INT PRIMARY KEY, name TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {ns}.rooms (id INT PRIMARY KEY, team_id INT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {ns}.messages (id INT PRIMARY KEY, room_id INT, author INT) WITH (TYPE='SHARED')"),
        format!("CREATE TABLE {ns}.profiles (id INT PRIMARY KEY, label TEXT) WITH (TYPE='SHARED')"),
        format!("INSERT INTO {ns}.teams VALUES (42,'team')"),
        format!("INSERT INTO {ns}.rooms VALUES (1,42)"),
        format!("INSERT INTO {ns}.messages VALUES (1,1,7),(2,2,7),(3,2,9),(4,2,15),(5,3,17)"),
        format!("INSERT INTO {ns}.profiles VALUES (7,'A'),(9,'B'),(15,'C'),(17,'hidden')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let sql = format!(
        "SELECT t.name, r.id AS room, m.id AS mid, p.label FROM {ns}.teams t \
         JOIN {ns}.rooms r ON r.team_id=t.id JOIN {ns}.messages m ON m.room_id=r.id \
         JOIN {ns}.profiles p ON p.id=m.author WHERE t.id=42"
    );
    let mut config = SubscriptionConfig::new("join-pages", &sql);
    config.options.as_mut().unwrap().batch_size = Some(1);
    let mut stream = client.live_with_config(config, LiveRowsConfig::default()).await?;
    check_join(&client, &mut stream, &sql, 1).await?;
    // Room 2 adds three message pages, then two new author pages.
    // Moving a message changes both indexes without changing its primary key.
    for (write, count) in [
        (format!("INSERT INTO {ns}.rooms VALUES (2,42)"), 4),
        (format!("UPDATE {ns}.messages SET room_id=1 WHERE id=3"), 4),
        (format!("DELETE FROM {ns}.rooms WHERE id=2"), 2),
        (format!("UPDATE {ns}.profiles SET label='new' WHERE id=9"), 2),
        (format!("INSERT INTO {ns}.rooms VALUES (2,42)"), 4),
    ] {
        assert!(server.execute_sql(&write).await?.success(), "{write}");
        check_join(&client, &mut stream, &sql, count).await?;
        assert_eq!(client.subscriptions().await.len(), 4, "{write}");
    }
    client.cancel_subscription(stream.subscription_id()).await?;
    assert!(timeout(Duration::from_secs(3), stream.next()).await?.is_none());
    expect_cleanup(server, &format!("SELECT query FROM system.live WHERE namespace_id='{ns}'"))
        .await
}

#[tokio::test]
async fn branched_join_refreshes_only_changed_edges_and_preserves_large_keys() -> anyhow::Result<()>
{
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("live_branches");
    let client = server.link_client("root");
    let messages = format!("{ns}.messages");
    let profiles = format!("{ns}.profiles");
    let topics = format!("{ns}.topics");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.rooms (id INT PRIMARY KEY) WITH (TYPE='USER')"),
        format!("CREATE TABLE {messages} (id INT PRIMARY KEY, room_id INT, sender BIGINT, topic TEXT, body TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {profiles} (id BIGINT PRIMARY KEY, label TEXT) WITH (TYPE='SHARED')"),
        format!("CREATE TABLE {topics} (id TEXT PRIMARY KEY, label TEXT) WITH (TYPE='SHARED')"),
        format!("INSERT INTO {ns}.rooms VALUES (42)"),
        format!("INSERT INTO {profiles} VALUES (9007199254740992,'even'),(9007199254740993,'odd')"),
        format!("INSERT INTO {topics} VALUES ('rust','A'),('an''s','B')"),
        format!("INSERT INTO {messages} VALUES (1,42,9007199254740992,'rust','first')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    // The filtered room is deliberately last. Neither lookup key is projected.
    let sql = format!(
        "SELECT m.id AS mid, m.body, p.label AS sender_name, t.label AS topic_name \
         FROM {profiles} p JOIN {messages} m ON p.id=m.sender \
         JOIN {topics} t ON m.topic=t.id JOIN {ns}.rooms r ON r.id=m.room_id WHERE 42=r.id"
    );
    let mut stream = client.live(&sql).await?;
    check_join(&client, &mut stream, &sql, 1).await?;
    let mut previous = client.subscriptions().await;
    for (write, count, changed) in [
        (
            format!("INSERT INTO {messages} VALUES (2,42,9007199254740993,'an''s','second')"),
            2,
            2,
        ),
        (format!("UPDATE {messages} SET body='edited' WHERE id=1"), 2, 0),
        (format!("UPDATE {profiles} SET label='renamed' WHERE id=9007199254740993"), 2, 0),
        (format!("UPDATE {messages} SET topic=NULL WHERE id=2"), 1, 1),
        (format!("UPDATE {messages} SET topic='rust' WHERE id=2"), 2, 0),
        (format!("DELETE FROM {profiles} WHERE id=9007199254740992"), 1, 0),
        (format!("INSERT INTO {profiles} VALUES (9007199254740992,'back')"), 2, 0),
        (format!("DELETE FROM {messages} WHERE id=1"), 1, 1),
        (format!("DELETE FROM {messages} WHERE id=2"), 0, 2),
        (
            format!("INSERT INTO {messages} VALUES (3,42,9007199254740993,'rust','again')"),
            1,
            2,
        ),
    ] {
        let result = server.execute_sql(&write).await?;
        assert!(result.success(), "{write}: {result:?}");
        check_join(&client, &mut stream, &sql, count).await?;
        let current = client.subscriptions().await;
        assert_eq!(current.len(), 4, "{write}");
        let replaced =
            current.iter().filter(|s| !previous.iter().any(|old| old.id == s.id)).count();
        assert_eq!(replaced, changed, "{write}");
        previous = current;
    }
    drop(stream);
    expect_cleanup(server, &format!("SELECT query FROM system.live WHERE namespace_id='{ns}'"))
        .await
}

/// Consume the public patch API exactly as a client would. The SQL query is a
/// separate oracle, including duplicate projections with different hidden keys.
async fn apply_join_delta(
    stream: &mut LiveRowsSubscription,
    view: &mut HashMap<JoinRowId, Arc<RowData>>,
    client: &KalamLinkClient,
    sql: &str,
    expected: (bool, usize, usize),
) -> anyhow::Result<()> {
    let delta = timeout(Duration::from_secs(5), stream.next_join_delta())
        .await?
        .expect("stream ended")?;
    assert_eq!((delta.reset, delta.upserts.len(), delta.removed.len()), expected, "{delta:?}");
    if delta.reset {
        view.clear();
    }
    for id in delta.removed {
        assert!(!delta.upserts.contains_key(&id));
        assert!(view.remove(&id).is_some(), "unknown deletion");
    }
    view.extend(delta.upserts);
    let result = client.execute_query(sql, None, None, None).await?;
    assert!(result.success(), "{result:?}");
    let mut expected = result.rows_as_maps();
    for actual in view.values() {
        let found = expected
            .iter()
            .position(|r| r == actual.as_ref())
            .expect("unexpected joined row");
        expected.swap_remove(found);
    }
    assert!(expected.is_empty(), "missing rows {expected:?}");
    Ok(())
}

#[tokio::test]
async fn incremental_join_patches_only_related_rows_and_resets_on_reconnect() -> anyhow::Result<()>
{
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("join_output");
    let client = server.link_client("root");
    let m = format!("{ns}.messages");
    let c = format!("{ns}.rooms");
    let u = format!("{ns}.profiles");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {c} (id INT PRIMARY KEY, title TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {m} (id INT PRIMARY KEY, room_id INT, sender INT, body TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {u} (id INT PRIMARY KEY, display_name TEXT) WITH (TYPE='SHARED')"),
        format!("INSERT INTO {c} VALUES (42,'room')"),
        format!("INSERT INTO {u} VALUES (7,'Ada'), (9,'Ben'), (15,'Cam')"),
        format!("INSERT INTO {m} VALUES (1,42,7,'same'), (2,42,7,'same'), (3,42,9,'other')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let sql = format!(
        "SELECT c.title, m.body, u.display_name FROM {c} c INNER JOIN {m} m ON c.id=m.room_id \
         INNER JOIN {u} u ON m.sender=u.id WHERE c.id=42"
    );
    let mut stream = client.live(&sql).await?;
    let mut view = HashMap::new();
    apply_join_delta(&mut stream, &mut view, &client, &sql, (true, 3, 0)).await?;
    let first = view.clone();
    assert!(server
        .execute_sql(&format!("UPDATE {u} SET display_name='Ada2' WHERE id=7"))
        .await?
        .success());
    apply_join_delta(&mut stream, &mut view, &client, &sql, (false, 2, 0)).await?;
    for (id, old) in &first {
        let current = &view[id];
        if old["body"].as_str() == Some("other") {
            assert!(Arc::ptr_eq(old, current));
        } else {
            assert_eq!(old["display_name"].as_str(), Some("Ada"));
            assert_eq!(current["display_name"].as_str(), Some("Ada2"));
        }
    }
    for (write, changed, removed) in [
        (format!("UPDATE {m} SET sender=9 WHERE id=2"), 1, 1),
        (format!("UPDATE {m} SET body='edited' WHERE id=3"), 1, 0),
        (format!("INSERT INTO {m} VALUES (4,42,15,'new')"), 1, 0),
        (format!("DELETE FROM {u} WHERE id=9"), 0, 2),
        (format!("INSERT INTO {u} VALUES (9,'Ben2')"), 2, 0),
        (format!("DELETE FROM {m} WHERE id=4"), 0, 1),
        (format!("UPDATE {c} SET title='changed' WHERE id=42"), 3, 0),
        (format!("UPDATE {m} SET sender=NULL WHERE id=2"), 0, 1),
        (format!("UPDATE {m} SET sender=7 WHERE id=2"), 1, 0),
    ] {
        let result = server.execute_sql(&write).await?;
        assert!(result.success(), "{write}: {result:?}");
        apply_join_delta(&mut stream, &mut view, &client, &sql, (false, changed, removed)).await?;
    }
    client.notify_network_change(Some(vec!["wifi".into()]))?;
    go_offline(&client).await?;
    assert!(server.execute_sql(&format!("DELETE FROM {m} WHERE id=1")).await?.success());
    client.notify_network_change(Some(vec!["mobile".into()]))?;
    apply_join_delta(&mut stream, &mut view, &client, &sql, (true, 2, 0)).await?;

    // A snapshot consumes a change without updating the caller's delta view.
    // Switching back must resynchronize even though the next edit affects one row.
    assert!(server
        .execute_sql(&format!("UPDATE {m} SET body='full' WHERE id=2"))
        .await?
        .success());
    let snapshot = timeout(Duration::from_secs(5), stream.next()).await?.unwrap()?;
    assert!(matches!(snapshot, LiveRowsEvent::Rows { rows, .. } if rows.len() == 2 &&
        rows.iter().any(|row| row["body"].as_str() == Some("full"))));
    assert!(server
        .execute_sql(&format!("UPDATE {u} SET display_name='Ben3' WHERE id=9"))
        .await?
        .success());
    apply_join_delta(&mut stream, &mut view, &client, &sql, (true, 2, 0)).await?;
    assert!(server.execute_sql(&format!("DELETE FROM {c} WHERE id=42")).await?.success());
    apply_join_delta(&mut stream, &mut view, &client, &sql, (false, 0, 2)).await?;
    assert!(server
        .execute_sql(&format!("INSERT INTO {c} VALUES (42,'back')"))
        .await?
        .success());
    apply_join_delta(&mut stream, &mut view, &client, &sql, (false, 2, 0)).await?;
    stream.close().await?;
    assert!(stream.next_join_delta().await.is_none());
    expect_cleanup(server, &format!("SELECT query FROM system.live WHERE namespace_id='{ns}'"))
        .await
}
