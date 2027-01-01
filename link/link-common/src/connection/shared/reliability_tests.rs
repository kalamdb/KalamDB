//! Shared WebSocket resume/replay reliability cases.
//!
//! Protocol behavior belongs here (and in sibling `shared` / `reconnect` tests),
//! not in SDK FakeTransport suites. Dart/other SDKs stay thin adapters over this
//! native path.
//!
//! Explicit live ACKs advance the native resume cursor locally; they do not emit a
//! wire `progress` frame. These fixtures therefore coordinate durability with
//! oneshots / delays, then assert the `from` cursor on the next subscribe.

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::{oneshot, Notify},
    time::{sleep, timeout},
};
use tokio_tungstenite::{
    accept_async, accept_hdr_async,
    tungstenite::{
        handshake::server::{Request, Response},
        Message,
    },
};

use crate::{
    models::{ChangeEvent, ConnectionOptions, SubscriptionConfig},
    timeouts::KalamLinkTimeouts,
    AuthProvider, DynamicAuthProvider, KalamLinkClient, LiveRowsEvent, VersionId,
};

const DEADLINE: Duration = Duration::from_secs(5);

fn auth_message() -> Value {
    json!({
        "type": "auth_success",
        "user": "fixture",
        "role": "user",
        "protocol": {"serialization": "json", "compression": "none"}
    })
}

fn subscription_ack(id: &str, ready: bool, has_more: bool) -> Value {
    json!({
        "type": "subscription_ack",
        "subscription_id": id,
        "total_rows": 0,
        "schema": [],
        "batch_control": {
            "status": if ready { "ready" } else { "loading" },
            "batch_num": 0,
            "has_more": has_more
        }
    })
}

fn change_rows(id: &str, versions: &[(i64, &str)]) -> Value {
    let rows: Vec<Value> = versions
        .iter()
        .map(|(version, row_id)| {
            json!({
                "id": row_id,
                "_version": version.to_string()
            })
        })
        .collect();
    json!({
        "type": "change",
        "change_type": "insert",
        "subscription_id": id,
        "rows": rows
    })
}

fn subscribe_from(message: &str) -> Option<String> {
    let value: Value = serde_json::from_str(message).ok()?;
    value["subscription"]["options"]["from"].as_str().map(str::to_string)
}

async fn build_client(url: String) -> KalamLinkClient {
    let timeouts = KalamLinkTimeouts {
        keepalive_interval: Duration::ZERO,
        ..KalamLinkTimeouts::default()
    };
    KalamLinkClient::builder()
        .base_url(url)
        .jwt_token("fixture")
        .timeouts(timeouts)
        .connection_options(ConnectionOptions::default().with_reconnect_delay_ms(10))
        .build()
        .unwrap()
}

async fn open_explicit(
    client: &KalamLinkClient,
    id: &str,
    from: Option<VersionId>,
) -> crate::subscription::SubscriptionManager {
    let mut config = SubscriptionConfig::new(id, format!("SELECT * FROM {id}")).with_explicit_ack();
    if let Some(from) = from {
        config.options.as_mut().unwrap().from = Some(from);
    }
    timeout(DEADLINE, client.live_events_with_config(config))
        .await
        .unwrap()
        .unwrap()
}

async fn next_event(subscription: &mut crate::subscription::SubscriptionManager) -> ChangeEvent {
    timeout(DEADLINE, subscription.next())
        .await
        .expect("event deadline")
        .expect("stream open")
        .expect("event ok")
}

#[derive(Default)]
struct ReturningLogin {
    calls: AtomicUsize,
    release: Notify,
    checks: AtomicUsize,
}

impl DynamicAuthProvider for ReturningLogin {
    fn get_auth(&self) -> Pin<Box<dyn Future<Output = crate::Result<AuthProvider>> + Send + '_>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::Relaxed) == 0 {
                self.release.notified().await;
            }
            Ok(AuthProvider::jwt_token("fixture".into()))
        })
    }

    fn request_binding(&self) -> bool {
        true
    }

    fn verify_socket(
        &self,
        user: String,
        role: String,
        generation: Option<String>,
    ) -> Pin<Box<dyn Future<Output = bool> + Send + '_>> {
        self.checks.fetch_add(1, Ordering::Relaxed);
        Box::pin(std::future::ready(
            user == "fixture" && role == "user" && generation.as_deref() == Some("generation-a"),
        ))
    }
}

#[tokio::test]
async fn verified_reopen_overlaps_dial_but_never_reuses_authorization() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    let login = Arc::new(ReturningLogin::default());
    client.set_websocket_auth_provider(login.clone());
    let auth = Arc::clone(&login);
    let server = tokio::spawn(async move {
        for round in 0..2 {
            let (tcp, _) = listener.accept().await.unwrap();
            if round == 0 {
                // TCP must open while the credential is still unavailable.
                assert!(tcp.try_read(&mut [0u8; 1]).is_err());
                auth.release.notify_one();
            }
            let mut socket = accept_hdr_async(tcp, |request: &Request, mut response: Response| {
                assert_eq!(request.headers()["authorization"], "Bearer fixture");
                response
                    .headers_mut()
                    .insert("x-kalam-partition-generation", "generation-a".parse().unwrap());
                Ok(response)
            })
            .await
            .unwrap();
            socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
            if round == 0 {
                let (mut probe, _) = listener.accept().await.unwrap();
                let mut data = [0; 2048];
                assert!(probe.read(&mut data).await.unwrap() > 0);
                let body = r#"{"features":["replay_pages"]}"#;
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                probe.write_all(reply.as_bytes()).await.unwrap();
            }
            let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let request: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(request["subscription"]["options"]["replay_pages"], true);
            assert_eq!(auth.checks.load(Ordering::Relaxed), round + 1);
            socket
                .send(Message::Text(subscription_ack("events", true, false).to_string().into()))
                .await
                .unwrap();
            while let Some(Ok(message)) = socket.next().await {
                if message.is_close() {
                    break;
                }
            }
        }
    });
    for _ in 0..2 {
        let mut config =
            SubscriptionConfig::new("events", "SELECT * FROM events").with_explicit_ack();
        let options = config.options.as_mut().unwrap();
        options.from = Some(VersionId::from(7));
        options.replay_pages = Some(true);
        let mut sub = timeout(DEADLINE, client.live_events_with_config(config))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(next_event(&mut sub).await, ChangeEvent::Ack { .. }));
        sub.close().await.unwrap();
        client.disconnect().await;
    }
    timeout(DEADLINE, server).await.unwrap().unwrap();
    assert_eq!(login.calls.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn network_handoff_preserves_subscribe_during_stalled_capability_discovery() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    client.notify_network_change(Some(vec!["wifi".into()])).unwrap();
    let host = client.network_notifier();
    let (finish, finished) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut first = accept_async(socket).await.unwrap();
        first.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        // Leave the first HTTP request unanswered on the old interface.
        let (mut stale, _) = listener.accept().await.unwrap();
        let mut buf = [0; 2048];
        assert!(stale.read(&mut buf).await.unwrap() > 0);
        host.update(Some(vec!["mobile".into()])).unwrap();
        // Authenticate the replacement socket first. Only a server without
        // the replay capability in its handshake needs another HTTP probe.
        let (socket, _) = listener.accept().await.unwrap();
        let mut second = accept_async(socket).await.unwrap();
        second.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let (mut fresh, _) = listener.accept().await.unwrap();
        let n = fresh.read(&mut buf).await.unwrap();
        assert!(buf[..n].starts_with(b"GET /v1/api/capabilities "));
        fresh
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        let request = second.next().await.unwrap().unwrap().into_text().unwrap();
        assert_eq!(subscribe_from(&request).as_deref(), Some("42"));
        second
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        let _ = finished.await;
    });
    let mut config =
        SubscriptionConfig::new("messages", "SELECT * FROM messages").with_explicit_ack();
    let options = config.options.as_mut().unwrap();
    options.from = Some(VersionId::from(42));
    options.replay_pages = Some(true);
    let mut sub = timeout(DEADLINE, client.live_events_with_config(config))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Ack { .. }));
    client.disconnect().await;
    let _ = finish.send(());
    server.await.unwrap();
}

#[tokio::test]
async fn network_handoff_resumes_only_committed_progress_without_heartbeat() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = KalamLinkClient::builder()
        .base_url(format!("http://{}", listener.local_addr().unwrap()))
        .jwt_token("fixture")
        .timeouts(KalamLinkTimeouts {
            keepalive_interval: Duration::ZERO,
            ..Default::default()
        })
        .connection_options(ConnectionOptions::default().with_reconnect_delay_ms(30_000))
        .build()
        .unwrap();
    let host = client.clone();
    assert!(!host.notify_network_change(Some(vec!["wifi".into(), "vpn".into()])).unwrap());
    let (finish, finished) = oneshot::channel();
    let server = tokio::spawn(async move {
        let mut sockets = Vec::new();
        for expected in ["1", "10", "10"] {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(socket).await.unwrap();
            socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
            let request = socket.next().await.unwrap().unwrap().into_text().unwrap();
            assert_eq!(subscribe_from(&request).as_deref(), Some(expected));
            socket
                .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
                .await
                .unwrap();
            let first = if expected == "1" { 10 } else { 11 };
            for version in [first, first + 1] {
                let row = change_rows("messages", &[(version, "row")]);
                socket.send(Message::Text(row.to_string().into())).await.unwrap();
            }
            sockets.push(socket); // No close frame, ping timeout or EOF.
        }
        let _ = finished.await;
    });

    let mut sub = open_explicit(&client, "messages", Some(VersionId::from(1))).await;
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Ack { .. }));
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Insert { .. }));
    sub.acknowledge(VersionId::from(10)).await.unwrap();
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Insert { .. }));
    assert!(!host
        .notify_network_change(Some(vec!["vpn".into(), "wifi".into(), "wifi".into()]))
        .unwrap());
    assert!(host.notify_network_change(Some(vec!["mobile".into()])).unwrap());
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Ack { .. }));
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Insert { .. }));
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Insert { .. }));
    assert!(host.notify_network_change(Some(vec![])).unwrap());
    assert!(timeout(Duration::from_millis(100), sub.next()).await.is_err());
    assert!(!client.is_connected().await);
    assert!(host.notify_network_change(None).unwrap());
    assert!(matches!(next_event(&mut sub).await, ChangeEvent::Ack { .. }));
    client.disconnect().await;
    let _ = finish.send(());
    server.await.unwrap();
}

#[tokio::test]
async fn offline_start_waits_for_route_and_does_not_dial_after_shutdown() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    let slot = client.with_isolated_websocket(ConnectionOptions::default());
    assert!(client.notify_network_change(Some(vec![])).unwrap());
    let task = tokio::spawn(async move {
        slot.connect().await.unwrap();
        slot
    });
    let silence = Duration::from_millis(150);
    assert!(timeout(silence, listener.accept()).await.is_err());
    client.notify_network_change(Some(vec!["wifi".into()])).unwrap();
    let (socket, _) = timeout(DEADLINE, listener.accept()).await.unwrap().unwrap();
    let mut socket = accept_async(socket).await.unwrap();
    socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
    let slot = timeout(DEADLINE, task).await.unwrap().unwrap();
    slot.disconnect().await;
    client.notify_network_change(Some(vec!["mobile".into()])).unwrap();
    assert!(timeout(silence, listener.accept()).await.is_err());
}

#[tokio::test]
async fn repeated_reconnect_cycles_resume_only_committed_cursors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let commit_gates = Arc::new([
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
        Arc::new(Notify::new()),
    ]);
    let server_gates = Arc::clone(&commit_gates);
    let (done_tx, done_rx) = oneshot::channel::<Vec<Option<String>>>();
    let server = tokio::spawn(async move {
        let mut observed_from = Vec::new();
        for cycle in 0..3 {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(socket).await.unwrap();
            socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
            let subscribe = socket.next().await.unwrap().unwrap().into_text().unwrap();
            observed_from.push(subscribe_from(&subscribe));
            let committed = ((cycle + 1) * 10) as i64;
            socket
                .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
                .await
                .unwrap();
            socket
                .send(Message::Text(
                    change_rows("messages", &[(committed, "row")]).to_string().into(),
                ))
                .await
                .unwrap();
            timeout(DEADLINE, server_gates[cycle].notified()).await.unwrap();
            socket.close(None).await.unwrap();
        }
        let _ = done_tx.send(observed_from);
    });

    let client = build_client(url).await;
    let mut subscription = open_explicit(&client, "messages", Some(VersionId::from(1))).await;
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));

    for cycle in 0..3 {
        let event = next_event(&mut subscription).await;
        let ChangeEvent::Insert { rows, .. } = event else {
            panic!("expected insert on cycle {cycle}");
        };
        let seq = crate::seq_tracking::extract_max_seq(&rows).unwrap();
        subscription.acknowledge(seq).await.unwrap();
        commit_gates[cycle].notify_one();
        if cycle + 1 < 3 {
            assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
        }
    }

    let observed = timeout(DEADLINE, done_rx).await.unwrap().unwrap();
    assert_eq!(
        observed,
        vec![Some("1".into()), Some("10".into()), Some("20".into())],
        "each reconnect must carry only the last committed cursor"
    );
    subscription.close().await.unwrap();
    client.disconnect().await;
    server.abort();
}

#[tokio::test]
async fn disconnect_before_first_delivery_resubscribes_without_a_cursor() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (first_sub_tx, first_sub_rx) = oneshot::channel::<Option<String>>();
    let (second_sub_tx, second_sub_rx) = oneshot::channel::<Option<String>>();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let subscribe = socket.next().await.unwrap().unwrap().into_text().unwrap();
        first_sub_tx.send(subscribe_from(&subscribe)).unwrap();
        socket
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        // Slow first page: drop before any rows so there is nothing durable.
        sleep(Duration::from_millis(30)).await;
        socket.close(None).await.unwrap();

        let (resumed, _) = listener.accept().await.unwrap();
        let mut resumed = accept_async(resumed).await.unwrap();
        resumed.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let subscribe = resumed.next().await.unwrap().unwrap().into_text().unwrap();
        second_sub_tx.send(subscribe_from(&subscribe)).unwrap();
        resumed
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        while resumed.next().await.is_some() {}
    });

    let client = build_client(url).await;
    let mut subscription = open_explicit(&client, "messages", None).await;
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
    assert_eq!(timeout(DEADLINE, first_sub_rx).await.unwrap().unwrap(), None);
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
    assert_eq!(
        timeout(DEADLINE, second_sub_rx).await.unwrap().unwrap(),
        None,
        "no page was committed, so reconnect must not invent a resume cursor"
    );
    subscription.close().await.unwrap();
    client.disconnect().await;
    server.abort();
}

#[tokio::test]
async fn delayed_reconnect_replays_gap_from_committed_cursor() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let committed = Arc::new(Notify::new());
    let server_committed = Arc::clone(&committed);
    let (gap_tx, gap_rx) = oneshot::channel::<Option<String>>();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let _ = socket.next().await;
        socket
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        socket
            .send(Message::Text(change_rows("messages", &[(5, "five")]).to_string().into()))
            .await
            .unwrap();
        timeout(DEADLINE, server_committed.notified()).await.unwrap();
        socket.close(None).await.unwrap();

        // Model "internet still down" before accepting the next connection.
        sleep(Duration::from_millis(50)).await;
        let (resumed, _) = listener.accept().await.unwrap();
        let mut resumed = accept_async(resumed).await.unwrap();
        resumed.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let subscribe = resumed.next().await.unwrap().unwrap().into_text().unwrap();
        gap_tx.send(subscribe_from(&subscribe)).unwrap();
        resumed
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        resumed
            .send(Message::Text(
                change_rows("messages", &[(6, "six"), (7, "seven")]).to_string().into(),
            ))
            .await
            .unwrap();
        while resumed.next().await.is_some() {}
    });

    let client = build_client(url).await;
    let mut subscription = open_explicit(&client, "messages", Some(VersionId::from(1))).await;
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
    let first = next_event(&mut subscription).await;
    let ChangeEvent::Insert { rows, .. } = first else {
        panic!("expected committed insert");
    };
    subscription
        .acknowledge(crate::seq_tracking::extract_max_seq(&rows).unwrap())
        .await
        .unwrap();
    committed.notify_one();
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
    assert_eq!(timeout(DEADLINE, gap_rx).await.unwrap().unwrap(), Some("5".into()));
    let gap = next_event(&mut subscription).await;
    let ChangeEvent::Insert { rows, .. } = gap else {
        panic!("gap must replay");
    };
    assert_eq!(crate::seq_tracking::extract_max_seq(&rows), Some(VersionId::from(7)));
    subscription.close().await.unwrap();
    client.disconnect().await;
    server.abort();
}

#[tokio::test]
async fn independent_subscriptions_reconnect_with_their_own_cursors() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let both_committed = Arc::new(Notify::new());
    let server_committed = Arc::clone(&both_committed);
    let (resume_tx, resume_rx) = oneshot::channel::<HashMap<String, Option<String>>>();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();

        let mut subscribed = HashMap::new();
        while subscribed.len() < 2 {
            let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["type"] != "subscribe" {
                continue;
            }
            let id = value["subscription"]["id"].as_str().unwrap().to_string();
            socket
                .send(Message::Text(subscription_ack(&id, true, false).to_string().into()))
                .await
                .unwrap();
            let version = if id == "messages" { 7 } else { 70 };
            socket
                .send(Message::Text(change_rows(&id, &[(version, "row")]).to_string().into()))
                .await
                .unwrap();
            subscribed.insert(id, true);
        }
        timeout(DEADLINE, server_committed.notified()).await.unwrap();
        socket.close(None).await.unwrap();

        let (resumed, _) = listener.accept().await.unwrap();
        let mut resumed = accept_async(resumed).await.unwrap();
        resumed.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let mut resumes = HashMap::new();
        while resumes.len() < 2 {
            let text = resumed.next().await.unwrap().unwrap().into_text().unwrap();
            let value: Value = serde_json::from_str(&text).unwrap();
            if value["type"] != "subscribe" {
                continue;
            }
            let id = value["subscription"]["id"].as_str().unwrap().to_string();
            resumes.insert(
                id.clone(),
                value["subscription"]["options"]["from"].as_str().map(str::to_string),
            );
            resumed
                .send(Message::Text(subscription_ack(&id, true, false).to_string().into()))
                .await
                .unwrap();
        }
        resume_tx.send(resumes).unwrap();
        while resumed.next().await.is_some() {}
    });

    let client = build_client(url).await;
    let mut messages = open_explicit(&client, "messages", None).await;
    let mut conversations = open_explicit(&client, "conversations", None).await;
    assert!(matches!(next_event(&mut messages).await, ChangeEvent::Ack { .. }));
    assert!(matches!(next_event(&mut conversations).await, ChangeEvent::Ack { .. }));

    for subscription in [&mut messages, &mut conversations] {
        let event = next_event(subscription).await;
        let ChangeEvent::Insert { rows, .. } = event else {
            panic!("expected insert");
        };
        subscription
            .acknowledge(crate::seq_tracking::extract_max_seq(&rows).unwrap())
            .await
            .unwrap();
    }
    both_committed.notify_one();

    assert!(matches!(next_event(&mut messages).await, ChangeEvent::Ack { .. }));
    assert!(matches!(next_event(&mut conversations).await, ChangeEvent::Ack { .. }));
    let resumes = timeout(DEADLINE, resume_rx).await.unwrap().unwrap();
    assert_eq!(resumes.get("messages").and_then(Clone::clone).as_deref(), Some("7"));
    assert_eq!(resumes.get("conversations").and_then(Clone::clone).as_deref(), Some("70"));
    messages.close().await.unwrap();
    conversations.close().await.unwrap();
    client.disconnect().await;
    server.abort();
}

#[tokio::test]
async fn unacknowledged_live_change_is_redelivered_after_reconnect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (resume_tx, resume_rx) = oneshot::channel::<Option<String>>();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let _ = socket.next().await;
        socket
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        socket
            .send(Message::Text(change_rows("messages", &[(9, "nine")]).to_string().into()))
            .await
            .unwrap();
        // Drop before the client can ACK — received but not durable.
        sleep(Duration::from_millis(20)).await;
        socket.close(None).await.unwrap();

        let (resumed, _) = listener.accept().await.unwrap();
        let mut resumed = accept_async(resumed).await.unwrap();
        resumed.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let subscribe = resumed.next().await.unwrap().unwrap().into_text().unwrap();
        resume_tx.send(subscribe_from(&subscribe)).unwrap();
        resumed
            .send(Message::Text(subscription_ack("messages", true, false).to_string().into()))
            .await
            .unwrap();
        resumed
            .send(Message::Text(change_rows("messages", &[(9, "nine")]).to_string().into()))
            .await
            .unwrap();
        while resumed.next().await.is_some() {}
    });

    let client = build_client(url).await;
    let mut subscription = open_explicit(&client, "messages", Some(VersionId::from(1))).await;
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
    let first = next_event(&mut subscription).await;
    assert!(matches!(first, ChangeEvent::Insert { .. }));
    // Intentionally no acknowledge before the socket drops.
    assert!(matches!(next_event(&mut subscription).await, ChangeEvent::Ack { .. }));
    assert_eq!(
        timeout(DEADLINE, resume_rx).await.unwrap().unwrap(),
        Some("1".into()),
        "unacked delivery must not advance the native resume cursor"
    );
    let replayed = next_event(&mut subscription).await;
    let ChangeEvent::Insert { rows, .. } = replayed else {
        panic!("unacked row must be redelivered");
    };
    assert_eq!(crate::seq_tracking::extract_max_seq(&rows), Some(VersionId::from(9)));
    subscription.close().await.unwrap();
    client.disconnect().await;
    server.abort();
}

fn join_plan(id: &str, child: &str) -> Value {
    json!({"inner_join_v1": {"sources":[
        {"id":id, "primary_key":"id", "key":"id", "columns":{"title":"title"}},
        {"id":child,"primary_key":"id","key":"parent","parent":{"source":0,"column":"id"},"columns":{"message":"id"}}
    ]}})
}

fn join_batch(id: &str, rows: Value) -> Value {
    json!({
        "type":"initial_data_batch", "subscription_id":id, "rows":rows,
        "batch_control":{"batch_num":0,"has_more":false,"status":"ready"}
    })
}

#[tokio::test]
async fn joined_live_stream_resets_both_sides_on_one_gap() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        for generation in 1..=2 {
            let request = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let registration: Value = serde_json::from_str(&request).unwrap();
            assert_eq!(registration["type"], "subscribe");
            assert_eq!(registration["client_join_v1"], true);
            assert_eq!(subscribe_from(&request), None);
            let id = registration["subscription"]["id"].as_str().unwrap();
            let right = format!("right-{generation}");
            let control = join_plan(id, &right);
            for frame in [
                control,
                subscription_ack(id, true, false),
                join_batch(id, json!([{"id":42,"title":generation}])),
                subscription_ack(&right, true, false),
                join_batch(&right, json!([{"id":generation,"parent":42}])),
            ] {
                socket.send(Message::Text(frame.to_string().into())).await.unwrap();
            }
            if generation == 1 {
                let gap = json!({"type":"error","subscription_id":right,"code":"DELIVERY_GAP","message":"gap"});
                socket.send(Message::Text(gap.to_string().into())).await.unwrap();
            }
            for source in [id, right.as_str()] {
                let raw = socket.next().await.unwrap().unwrap().into_text().unwrap();
                let stop: Value = serde_json::from_str(&raw).unwrap();
                assert_eq!(stop["type"], "unsubscribe");
                assert_eq!(stop["subscription_id"], source);
            }
        }
    });
    let mut sub = client
        .live(
            "SELECT a.title, b.id AS message FROM app.a a JOIN app.b b ON a.id = b.parent WHERE \
             a.id = 42",
        )
        .await
        .unwrap();
    for expected in 1..=2 {
        let event = timeout(DEADLINE, sub.next()).await.unwrap().unwrap().unwrap();
        let LiveRowsEvent::Rows { rows, .. } = event else {
            panic!("missing result")
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["title"].as_i64(), Some(expected));
        assert_eq!(rows[0]["message"].as_i64(), Some(expected));
    }
    sub.close().await.unwrap();
    timeout(DEADLINE, server).await.unwrap().unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn joined_recovery_ignores_late_final_root_page() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let read =
            |frame: Message| serde_json::from_str::<Value>(&frame.into_text().unwrap()).unwrap();
        let registration = read(socket.next().await.unwrap().unwrap());
        let id = registration["subscription"]["id"].as_str().unwrap();
        let mut page = join_batch(id, json!([{"id":42,"title":"old"}]));
        page["batch_control"] =
            json!({"batch_num":0,"has_more":true,"status":"loading","last_seq_id":"42"});
        for frame in [join_plan(id, "old-child"), page] {
            socket.send(Message::Text(frame.to_string().into())).await.unwrap();
        }
        let next = read(socket.next().await.unwrap().unwrap());
        assert_eq!(next["type"], "next_batch");
        let gap = json!({"type":"error","subscription_id":"old-child","code":"DELIVERY_GAP","message":"gap"});
        socket.send(Message::Text(gap.to_string().into())).await.unwrap();
        for expected in ["unsubscribe", "unsubscribe", "subscribe"] {
            assert_eq!(read(socket.next().await.unwrap().unwrap())["type"], expected);
        }
        for frame in [
            join_batch(id, json!([{"id":43,"title":"late"}])),
            join_plan(id, "new-child"),
            join_batch(id, json!([{"id":42,"title":"new"}])),
            join_batch("new-child", json!([{"id":8,"parent":42}])),
        ] {
            socket.send(Message::Text(frame.to_string().into())).await.unwrap();
        }
        for _ in 0..2 {
            assert_eq!(read(socket.next().await.unwrap().unwrap())["type"], "unsubscribe");
        }
    });
    let mut sub = client.live(
        "SELECT a.title, b.id AS message FROM app.a a JOIN app.b b ON a.id=b.parent WHERE a.id=42",
    ).await.unwrap();
    let event = timeout(DEADLINE, sub.next()).await.unwrap().unwrap().unwrap();
    let LiveRowsEvent::Rows { rows, .. } = event else {
        panic!("missing joined result")
    };
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["title"].as_str(), Some("new"));
    assert_eq!(rows[0]["message"].as_i64(), Some(8));
    sub.close().await.unwrap();
    timeout(DEADLINE, server).await.unwrap().unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn abandoned_join_after_ack_releases_every_route() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    let (requested, received) = oneshot::channel();
    let (allow_ack, ready) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let raw = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let registration: Value = serde_json::from_str(&raw).unwrap();
        let id = registration["subscription"]["id"].as_str().unwrap();
        requested.send(()).unwrap();
        ready.await.unwrap();
        let control = join_plan(id, "child");
        socket.send(Message::Text(control.to_string().into())).await.unwrap();
        for expected in [id, "child"] {
            let raw = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let stop: Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(stop["type"], "unsubscribe");
            assert_eq!(stop["subscription_id"], expected);
        }
    });

    // Stop polling the caller after its request is sent. The socket can
    // deliver a successful plan before the caller drops the future.
    let mut opening = Box::pin(client.live(
        "SELECT a.title, b.id AS message FROM app.a a JOIN app.b b ON a.id=b.parent WHERE a.id=42",
    ));
    tokio::select! {
        _ = &mut opening => panic!("unexpected early response"),
        result = timeout(DEADLINE, received) => result.unwrap().unwrap(),
    }
    allow_ack.send(()).unwrap();
    timeout(DEADLINE, async {
        while client.subscriptions().await.len() != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(opening);
    timeout(Duration::from_secs(2), server)
        .await
        .expect("orphaned JOIN routes")
        .unwrap();
    client.disconnect().await;
}

#[tokio::test]
async fn rejected_delta_snapshot_closes_the_group_without_partial_output() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = build_client(format!("http://{}", listener.local_addr().unwrap())).await;
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(socket).await.unwrap();
        socket.send(Message::Text(auth_message().to_string().into())).await.unwrap();
        let raw = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let registration: Value = serde_json::from_str(&raw).unwrap();
        let id = registration["subscription"]["id"].as_str().unwrap();
        let mut plan = join_plan(id, "messages");
        plan["inner_join_v1"]["sources"].as_array_mut().unwrap().push(json!({
            "id":"profiles","primary_key":"id","key":"id","parent":{"source":1,"column":"sender"},"columns":{"name":"name"}
        }));
        for frame in [
            plan,
            join_batch(id, json!([{"id":42,"title":"room"}])),
            join_batch("messages", json!([{"id":1,"parent":42,"sender":7}])),
            join_batch("profiles", json!([])),
        ] {
            socket.send(Message::Text(frame.to_string().into())).await.unwrap();
        }
        let read =
            |frame: Message| serde_json::from_str::<Value>(&frame.into_text().unwrap()).unwrap();
        let stop = read(socket.next().await.unwrap().unwrap());
        assert_eq!(stop["subscription_id"], "profiles");
        let initial = read(socket.next().await.unwrap().unwrap());
        let original = initial["subscription"]["id"].as_str().unwrap();
        assert_eq!(initial["join_lookup"]["primary_key"], "id");
        assert_eq!(initial["join_lookup"]["keys"], json!([7]));
        for frame in [
            join_batch(original, json!([{"id":7,"name":"seven"}])),
            json!({"type":"change","subscription_id":"messages","change_type":"insert",
                "rows":[{"id":2,"parent":42,"sender":15}]}),
        ] {
            socket.send(Message::Text(frame.to_string().into())).await.unwrap();
        }
        let combined = read(socket.next().await.unwrap().unwrap());
        assert!(combined["subscription"]["options"].is_null());
        let stop = read(socket.next().await.unwrap().unwrap());
        assert_eq!(stop["subscription_id"], original);
        let snapshot = read(socket.next().await.unwrap().unwrap());
        assert_eq!(snapshot["join_lookup"]["keys"], json!([15]));
        let live = combined["subscription"]["id"].as_str().unwrap();
        let delta = snapshot["subscription"]["id"].as_str().unwrap();
        let error = json!({"type":"error","subscription_id":delta,"code":"SUBSCRIPTION_LIMIT_EXCEEDED","message":"no slot"});
        for frame in [subscription_ack(live, true, false), error] {
            socket.send(Message::Text(frame.to_string().into())).await.unwrap();
        }
        let mut expected = HashSet::from([id, "messages", live, delta]);
        while !expected.is_empty() {
            let stop = read(socket.next().await.unwrap().unwrap());
            assert_eq!(stop["type"], "unsubscribe");
            let retired = stop["subscription_id"].as_str().unwrap();
            if retired != original {
                assert!(expected.remove(retired), "{retired}");
            }
        }
    });
    let mut sub = timeout(DEADLINE, client.live(
        "SELECT a.title, m.id AS message, p.name FROM app.a a JOIN app.messages m ON a.id=m.parent \
         JOIN app.profiles p ON m.sender=p.id WHERE a.id=42",
    )).await.unwrap().unwrap();
    let first = timeout(DEADLINE, sub.next()).await.unwrap().unwrap().unwrap();
    assert!(matches!(first,LiveRowsEvent::Rows {rows,..} if rows.len()==1));
    let error = timeout(DEADLINE, sub.next()).await.unwrap().unwrap().unwrap_err();
    assert!(error.to_string().contains("no slot"), "{error}");
    assert!(sub.next().await.is_none());
    timeout(DEADLINE, server).await.unwrap().unwrap();
    client.disconnect().await;
}
