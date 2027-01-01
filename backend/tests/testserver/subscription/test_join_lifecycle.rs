//! A live JOIN owns one logical subscription across multiple transport generations.
use std::time::Duration;

use kalam_client::{
    AuthProvider, KalamLinkClient, KalamLinkTimeouts, LiveRowsConfig, LiveRowsEvent,
    LiveRowsSubscription, SubscriptionConfig, VersionId,
};
use kalamdb_commons::Role;
use kalamdb_core::functions::membership_replay_generation;
use tokio::time::timeout;

use super::test_support::{
    consolidated_helpers::unique_namespace,
    http_server::{get_global_server, HttpTestServer},
};

const ID: &str = "conversation_view";
const WAIT: Duration = Duration::from_secs(5);

async fn setup() -> anyhow::Result<(&'static HttpTestServer, String, SubscriptionConfig)> {
    let server = get_global_server().await;
    let ns = unique_namespace("join_lifecycle");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.rooms (id INT PRIMARY KEY, title TEXT) WITH (TYPE='USER')"),
        format!("CREATE TABLE {ns}.messages (id INT PRIMARY KEY, room_id INT, body TEXT) WITH (TYPE='USER')"),
        format!("INSERT INTO {ns}.rooms VALUES (42,'room')"),
        format!("INSERT INTO {ns}.messages VALUES (1,42,'before')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let query = format!(
        "SELECT r.title,m.body FROM {ns}.rooms r JOIN {ns}.messages m ON r.id=m.room_id WHERE r.id=42"
    );
    Ok((server, ns, SubscriptionConfig::new(ID, query)))
}

async fn open(
    client: &KalamLinkClient,
    config: SubscriptionConfig,
) -> anyhow::Result<LiveRowsSubscription> {
    let mut stream =
        timeout(WAIT, client.live_with_config(config, LiveRowsConfig::default())).await??;
    let initial = timeout(WAIT, stream.next_join_delta()).await?.expect("stream ended")?;
    assert!(initial.reset);
    assert_eq!(initial.upserts.len(), 1);
    Ok(stream)
}

async fn offline(client: &KalamLinkClient) -> anyhow::Result<()> {
    client.notify_network_change(Some(vec!["wifi".into()]))?;
    assert!(client.notify_network_change(Some(vec![]))?);
    timeout(WAIT, async {
        while client.is_connected().await {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn reusing_a_single_table_id_does_not_attach_its_cursor_to_a_join() -> anyhow::Result<()> {
    let (server, ns, config) = setup().await?;
    let client = server.link_client("root");
    let single = SubscriptionConfig::new(ID, format!("SELECT id,body FROM {ns}.messages"));
    let mut old = client.live_with_config(single, LiveRowsConfig::default()).await?;
    timeout(WAIT, async {
        loop {
            let event = old.next().await.expect("stream ended").unwrap();
            if matches!(event, LiveRowsEvent::Rows { rows, last_seq_id: Some(_), .. } if !rows.is_empty()) {
                break;
            }
        }
    })
    .await?;
    old.close().await?;
    assert!(client
        .subscriptions()
        .await
        .iter()
        .any(|s| s.id == ID && s.closed && s.last_seq_id.is_some()));

    let mut joined = open(&client, config).await?;
    joined.close().await?;
    Ok(())
}

#[tokio::test]
async fn rejected_join_cursor_does_not_poison_a_fresh_retry() -> anyhow::Result<()> {
    let (server, _, config) = setup().await?;
    let client = server.link_client("root");
    let mut invalid = config.clone();
    invalid.options.as_mut().unwrap().from = Some(VersionId::from(42_i64));
    let result = timeout(WAIT, client.live_with_config(invalid, LiveRowsConfig::default())).await?;
    let Err(error) = result else {
        panic!("JOIN accepted one cursor for independently versioned sources")
    };
    assert!(error.to_string().contains("fresh snapshot"), "{error}");
    // A rejected checkpoint was never delivered or committed. The original
    // ID and original JOIN must be usable immediately without a cursor.
    let mut joined = open(&client, config).await?;
    joined.close().await?;
    Ok(())
}

#[tokio::test]
async fn offline_time_does_not_consume_the_handshake_timeout() -> anyhow::Result<()> {
    let (server, ns, config) = setup().await?;
    let handshake = Duration::from_millis(500);
    let client = KalamLinkClient::builder()
        .base_url(server.base_url())
        .auth(AuthProvider::jwt_token(server.create_jwt_token("root")))
        .timeouts(KalamLinkTimeouts::builder().connection_timeout(handshake).build())
        .build()?;
    let mut stream = open(&client, config).await?;
    offline(&client).await?;
    // Poll and drop a read while the network remains explicitly unavailable.
    let waiting = timeout(handshake * 2, stream.next_join_delta()).await;
    assert!(waiting.is_err(), "a paused JOIN ended while offline: {waiting:?}");
    assert!(server
        .execute_sql(&format!("DELETE FROM {ns}.messages WHERE id=1"))
        .await?
        .success());
    assert!(client.notify_network_change(Some(vec!["mobile".into()]))?);
    let reset = timeout(WAIT, stream.next_join_delta()).await?.expect("stream ended")?;
    assert!(reset.reset && reset.upserts.is_empty(), "{reset:?}");
    stream.close().await?;
    Ok(())
}

#[tokio::test]
async fn cancel_pending_recovery_without_a_reader_then_reuse_id() -> anyhow::Result<()> {
    let (server, ns, config) = setup().await?;
    let client = server.link_client("root");
    let mut old = open(&client, config.clone()).await?;
    offline(&client).await?;
    assert!(timeout(Duration::from_millis(30), old.next_join_delta()).await.is_err());
    assert!(client.notify_network_change(Some(vec!["mobile".into()]))?);
    timeout(WAIT, client.connect()).await??;
    client.cancel_subscription(ID).await?;
    let mut replacement = open(&client, config).await?;
    assert!(timeout(WAIT, old.next_join_delta()).await?.is_none());
    drop(old);
    assert!(server
        .execute_sql(&format!("UPDATE {ns}.messages SET body='after' WHERE id=1"))
        .await?
        .success());
    let delta = timeout(WAIT, replacement.next_join_delta()).await?.expect("stream ended")?;
    assert!(!delta.reset && delta.upserts.len() == 1, "{delta:?}");
    assert_eq!(delta.upserts.values().next().unwrap()["body"].as_str(), Some("after"));
    replacement.close().await?;
    assert!(client.subscriptions().await.iter().all(|s| s.closed));
    Ok(())
}

#[tokio::test]
async fn intentional_disconnect_ends_a_join_without_starting_recovery() -> anyhow::Result<()> {
    let (server, _, config) = setup().await?;
    let client = server.link_client("root");
    let mut stream = open(&client, config).await?;
    client.disconnect().await;
    let next = timeout(WAIT, stream.next_join_delta()).await?;
    assert!(next.is_none(), "explicit disconnect attempted recovery: {next:?}");
    assert!(!client.is_connected().await);
    Ok(())
}

#[tokio::test]
async fn active_join_reserves_its_id_between_transport_generations() -> anyhow::Result<()> {
    let (server, ns, config) = setup().await?;
    let client = server.link_client("root");
    let mut stream = open(&client, config).await?;
    let duplicate = SubscriptionConfig::new(ID, format!("SELECT id FROM {ns}.rooms"));
    for reconnect in [false, true] {
        if reconnect {
            offline(&client).await?;
            assert!(client.notify_network_change(Some(vec!["mobile".into()]))?);
            timeout(WAIT, client.connect()).await??;
        }
        // The logical JOIN is still open even when no read has driven its recovery yet.
        let result =
            timeout(WAIT, client.live_with_config(duplicate.clone(), LiveRowsConfig::default()))
                .await?;
        assert!(result.is_err(), "active JOIN ID stolen after reconnect={reconnect}");
    }
    let reset = timeout(WAIT, stream.next_join_delta()).await?.expect("stream ended")?;
    assert!(reset.reset && reset.upserts.len() == 1, "{reset:?}");
    stream.close().await?;
    Ok(())
}

#[tokio::test]
async fn reconnect_discards_an_unread_snapshot_from_the_old_socket() -> anyhow::Result<()> {
    let (server, ns, config) = setup().await?;
    let client = server.link_client("root");
    let mut stream = client.live_with_config(config, LiveRowsConfig::default()).await?;
    // A second registration on this socket ensures the first snapshot is queued.
    let mut barrier = client.live(&format!("SELECT id FROM {ns}.rooms")).await?;
    barrier.close().await?;
    offline(&client).await?;
    assert!(server
        .execute_sql(&format!("DELETE FROM {ns}.messages WHERE id=1"))
        .await?
        .success());
    assert!(client.notify_network_change(Some(vec!["mobile".into()]))?);
    timeout(WAIT, client.connect()).await??;
    let reset = timeout(WAIT, stream.next_join_delta()).await?.expect("stream ended")?;
    assert!(reset.reset && reset.upserts.is_empty(), "stale JOIN result: {reset:?}");
    stream.close().await?;
    Ok(())
}

#[tokio::test]
async fn deleting_membership_after_alter_invalidates_replay_before_another_bind(
) -> anyhow::Result<()> {
    let server = get_global_server().await;
    let ns = unique_namespace("join_replay");
    let user = unique_namespace("reader");
    server.ensure_user_exists(&user, "KalamTest_792!", &Role::User).await?;
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!("CREATE TABLE {ns}.seats (id INT PRIMARY KEY, user_id TEXT, room_id INT) WITH (TYPE='SHARED')"),
        format!("CREATE TABLE {ns}.messages (id INT PRIMARY KEY, room_id INT) WITH (TYPE='SHARED')"),
        format!("CREATE POLICY seat_read ON {ns}.messages FOR SELECT TO user USING (room_id IN (SELECT room_id FROM {ns}.seats WHERE user_id=CURRENT_USER))"),
        format!("INSERT INTO {ns}.seats VALUES (1,'{user}',42)"),
        format!("INSERT INTO {ns}.messages VALUES (1,42)"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let read = format!("SELECT id FROM {ns}.messages");
    let auth = server.bearer_auth_header(&user)?;
    let visible = server.execute_sql_with_auth(&read, &auth).await?;
    assert!(visible.success() && visible.rows_as_maps().len() == 1, "{visible:?}");

    let alter = format!("ALTER TABLE {ns}.seats ADD COLUMN note TEXT");
    let result = server.execute_sql(&alter).await?;
    assert!(result.success(), "{result:?}");
    // Capture the same generation as a stored HTTP receipt. No read may
    // register a fresh scope on the replacement provider before the delete.
    let before = membership_replay_generation().expect("no pending writes");
    let revoke = format!("DELETE FROM {ns}.seats WHERE id=1");
    let result = server.execute_sql(&revoke).await?;
    assert!(result.success(), "{result:?}");
    assert_ne!(membership_replay_generation().expect("delete finished"), before);
    let hidden = server.execute_sql_with_auth(&read, &auth).await?;
    assert!(hidden.success() && hidden.rows_as_maps().is_empty(), "{hidden:?}");
    Ok(())
}

#[tokio::test]
async fn dependent_lookup_replans_after_primary_key_change() -> anyhow::Result<()> {
    let (server, ns, _) = setup().await?;
    let client = server.link_client("root");
    for sql in [
        format!("CREATE TABLE {ns}.labels (id INT PRIMARY KEY, alt INT NOT NULL, message_id INT, label TEXT) WITH (TYPE='USER')"),
        format!("INSERT INTO {ns}.labels VALUES (1,11,1,'first'),(2,22,2,'second')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let sql = format!(
        "SELECT r.title, m.body, l.label FROM {ns}.rooms r \
         JOIN {ns}.messages m ON r.id=m.room_id \
         JOIN {ns}.labels l ON m.id=l.message_id WHERE r.id=42"
    );
    let mut stream = open(&client, SubscriptionConfig::new(ID, sql)).await?;
    for sql in [
        format!("ALTER TABLE {ns}.labels ADD PRIMARY KEY (alt)"),
        format!("INSERT INTO {ns}.messages VALUES (2,42,'after')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let replacement = timeout(WAIT, stream.next_join_delta()).await?.expect("stream ended")?;
    assert!(replacement.reset);
    assert_eq!(replacement.upserts.len(), 2);
    assert!(replacement.upserts.values().any(|row| row["label"].as_str() == Some("second")));
    stream.close().await?;
    Ok(())
}

#[tokio::test]
async fn signed_filter_and_quoted_aliases_match_sql_on_start_and_update() -> anyhow::Result<()> {
    let (server, ns, _) = setup().await?;
    let client = server.link_client("root");
    for sql in [
        format!("INSERT INTO {ns}.rooms VALUES (-42,'signed')"),
        format!("INSERT INTO {ns}.messages VALUES (2,-42,'second')"),
    ] {
        let result = server.execute_sql(&sql).await?;
        assert!(result.success(), "{sql}: {result:?}");
    }
    let sql = format!(
        r#"SELECT "R".title AS RoomName, m.body AS "ExactBody"
        FROM {ns}.rooms AS "R" INNER JOIN {ns}.messages m
        ON m.room_id="R".id WHERE -42="R".id"#
    );
    let mut stream = timeout(WAIT, client.live(&sql)).await??;
    for initial in [true, false] {
        if !initial {
            let change = format!("UPDATE {ns}.messages SET body='changed' WHERE id=2");
            assert!(server.execute_sql(&change).await?.success());
        }
        let delta = timeout(WAIT, stream.next_join_delta()).await?.expect("stream ended")?;
        assert_eq!(delta.reset, initial);
        assert_eq!(delta.upserts.len(), 1);
        let expected = server.execute_sql(&sql).await?;
        assert!(expected.success(), "{expected:?}");
        assert_eq!(expected.rows_as_maps().len(), 1);
        assert_eq!(delta.upserts.values().next().unwrap().as_ref(), &expected.rows_as_maps()[0]);
    }
    stream.close().await?;
    Ok(())
}
