#![cfg(feature = "tokio-runtime")]

use std::{env, fs, path::PathBuf, time::Duration};

use futures_util::{SinkExt, StreamExt};
use kalamdb_commons::ServerMessage as WireMessage;
use kalamdb_serialization::{decode_server_message, encode_client_message};
use link_common::{
    models::{
        ClientMessage, ProtocolOptions, SerializationType, ServerMessage, SubscriptionRequest,
    },
    ChangeEvent, ConnectionOptions, KalamLinkClient, SyncCheckpoint,
};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    client_async,
    tungstenite::{client::IntoClientRequest, Message},
};

/// The isolated fixture supplies two USER rows and a private row for Bob.
#[tokio::test]
#[ignore = "run with link/tests/sync/verify.mjs"]
async fn sync_restarts_from_the_last_completed_receipt() {
    let client = KalamLinkClient::builder()
        .base_url(env::var("KALAM_SYNC_URL").unwrap())
        .jwt_token(env::var("KALAM_SYNC_TOKEN").unwrap())
        .connection_options(ConnectionOptions::default().with_protocol(ProtocolOptions {
            serialization: SerializationType::Domain,
            ..Default::default()
        }))
        .build()
        .unwrap();
    let sql = "SELECT * FROM masky.notes";
    let mut ordinary = client.live_events(sql).await.unwrap();
    let mut other = client.sync("other", sql, 1, None).await.unwrap();
    assert_eq!(other.next().await.unwrap()["sync_mode"], "replace");
    assert!(other.next().await.unwrap()["batch_control"]["has_more"].as_bool().unwrap());
    let mut stream = client.sync("notes", sql, 1, None).await.unwrap();
    assert_eq!(stream.next().await.unwrap()["sync_mode"], "replace");
    assert!(stream.checkpoint().is_none());
    assert_eq!(stream.next().await.unwrap()["rows"][0]["body"], "one");
    assert!(stream.checkpoint().is_none());
    assert_eq!(stream.next().await.unwrap()["rows"][0]["body"], "two");
    assert_eq!(client.subscriptions().await.len(), 3);
    assert!(client.sync("other", sql, 1, None).await.is_err());
    let scratch = PathBuf::from(env::var("KALAM_SYNC_SCRATCH").unwrap());
    fs::write(scratch.join("Rust"), "ready").unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !scratch.join("Rust-checked").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    other.close().await.unwrap();
    assert_eq!(client.subscriptions().await.iter().filter(|s| !s.closed).count(), 2);
    let stored = serde_json::to_string(stream.checkpoint().unwrap()).unwrap();
    stream.close().await.unwrap();

    let saved: SyncCheckpoint = serde_json::from_str(&stored).unwrap();
    let mut resumed = client.sync("notes", sql, 1, Some(saved.clone())).await.unwrap();
    assert_eq!(resumed.next().await.unwrap()["sync_mode"], "merge");
    assert!(resumed.checkpoint().is_none());
    assert_eq!(resumed.next().await.unwrap()["rows"], serde_json::json!([]));
    let receipt = resumed.checkpoint().unwrap().clone();
    assert_eq!(receipt.from, saved.from);
    assert_ne!(receipt.sync_token, saved.sync_token);
    resumed.close().await.unwrap();

    // A changed query must reset even if the old cursor was higher.
    let mut changed = client
        .sync("notes", "SELECT * FROM masky.notes WHERE message_id='a'", 1, Some(receipt))
        .await
        .unwrap();
    assert_eq!(changed.next().await.unwrap()["sync_mode"], "replace");
    assert_eq!(changed.next().await.unwrap()["rows"][0]["body"], "one");
    assert!(changed.checkpoint().unwrap().from < saved.from);
    changed.close().await.unwrap();

    // A live write between result pages must be buffered until the ready page.
    // Both deliveries have the same row and version on the binary connection.
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut paged = client.sync("handoff", sql, 1, None).await.unwrap();
        paged.next_frame().await.unwrap();
        assert_eq!(paged.next().await.unwrap()["batch_control"]["has_more"], true);
        client
            .execute_query(
                "INSERT INTO masky.notes (message_id,body) VALUES ('handoff','during paging')",
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let live_rows = loop {
            match ordinary.next().await.unwrap().unwrap() {
                ChangeEvent::Ack { .. } | ChangeEvent::InitialDataBatch { .. } => continue,
                ChangeEvent::Insert { rows, .. } => break rows,
                other => panic!("unexpected live event {other:?}"),
            }
        };
        let last = paged.next_frame().await.unwrap();
        assert!(last.checkpoint.is_some());
        let change = paged.next_frame().await.unwrap();
        assert!(change.checkpoint.is_none());
        let ServerMessage::Change {
            rows: Some(rows), ..
        } = change.message
        else {
            panic!("expected a change after the ready page");
        };
        assert_eq!(rows, live_rows);
        assert_eq!(rows[0]["body"].as_text(), Some("during paging"));
        client
            .execute_query("DELETE FROM masky.notes WHERE message_id='handoff'", None, None, None)
            .await
            .unwrap();
        assert_eq!(paged.next().await.unwrap()["old_values"][0]["message_id"], "handoff");
        paged.close().await.unwrap();
        ordinary.close().await.unwrap();
    })
    .await
    .unwrap();

    tokio::time::timeout(Duration::from_secs(5), check_wire_formats())
        .await
        .unwrap();
}

/// A pre-binary SDK can send sync as text on a domain socket. Only its ack
/// stays text. All result pages still use the same codec as live changes.
async fn check_wire_formats() {
    let url = env::var("KALAM_SYNC_URL").unwrap().replace("http://", "ws://");
    let mut request = format!("{url}/v1/ws?serialization=domain&compress=false")
        .into_client_request()
        .unwrap();
    let token = env::var("KALAM_SYNC_TOKEN").unwrap();
    request
        .headers_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    let tcp = TcpStream::connect(request.uri().authority().unwrap().as_str()).await.unwrap();
    let (mut ws, response) = client_async(request, tcp).await.unwrap();
    assert_eq!(response.headers()["kalamdb-sync"], "domain");
    let auth = ws.next().await.unwrap().unwrap();
    assert!(matches!(
        decode_server_message(&auth.into_data()).unwrap(),
        WireMessage::AuthSuccess { .. }
    ));

    for (id, binary) in [("legacy", false), ("binary", true)] {
        let command = ClientMessage::Sync {
            subscription: SubscriptionRequest {
                id: id.into(),
                sql: "SELECT * FROM masky.notes".into(),
                options: None,
            },
            sync_token: None,
        };
        let request = if binary {
            Message::Binary(encode_client_message(&command).unwrap().into())
        } else {
            Message::Text(serde_json::to_string(&command).unwrap().into())
        };
        ws.send(request).await.unwrap();
        let ack = ws.next().await.unwrap().unwrap();
        assert_eq!(ack.is_binary(), binary);
        let message = if binary {
            decode_server_message(&ack.into_data()).unwrap()
        } else {
            serde_json::from_str(ack.to_text().unwrap()).unwrap()
        };
        assert!(matches!(message, WireMessage::SubscriptionAck { sync: Some(_), .. }));
        let page = ws.next().await.unwrap().unwrap();
        assert!(page.is_binary());
        assert!(matches!(decode_server_message(&page.into_data()).unwrap(),
            WireMessage::InitialDataBatch { subscription_id, rows, .. }
                if subscription_id == id && rows.len() == 2));
    }
    ws.close(None).await.unwrap();
}
