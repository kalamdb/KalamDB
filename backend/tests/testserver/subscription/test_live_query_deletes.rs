//! Integration test for Live Query DELETE detection via WebSocket

use kalam_client::models::{ChangeEvent, ResponseStatus};
use tokio::time::Duration;

use super::test_support::consolidated_helpers::unique_namespace;

/// Test DELETE detection
#[tokio::test]
async fn test_live_query_detects_deletes() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("test_deletes");
    let table = "records";

    // Setup namespace and table as root
    let resp = server.execute_sql(&format!("CREATE SCHEMA {}", ns)).await?;
    assert_eq!(resp.status, ResponseStatus::Success);

    let resp = server
        .execute_sql(&format!(
            "CREATE TABLE {}.{} (
                            id TEXT PRIMARY KEY,
                            data TEXT
                        ) WITH (
                            TYPE = 'USER',
                            STORAGE_ID = 'local'
                        )",
            ns, table
        ))
        .await?;
    assert_eq!(resp.status, ResponseStatus::Success);

    // Insert rows
    for i in 0..5 {
        let resp = server
            .execute_sql(&format!(
                "INSERT INTO {}.{} (id, data) VALUES ('rec{}', 'Data {}')",
                ns, table, i, i
            ))
            .await?;
        assert_eq!(resp.status, ResponseStatus::Success);
    }

    // Connect using the kalam-client SDK
    let client = server.link_client("root");

    let sql = format!("SELECT * FROM {}.{}", ns, table);
    let mut subscription = client.live_events(&sql).await.expect("Failed to subscribe");

    // Consume Initial Data
    let mut initial_count = 0;
    let timeout = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(timeout);

    loop {
        tokio::select! {
             event = subscription.next() => {
                match event {
                    Some(Ok(ChangeEvent::InitialDataBatch { rows, batch_control, .. })) => {
                        initial_count += rows.len();
                        if !batch_control.has_more {
                            break;
                        }
                    }
                    Some(Ok(ChangeEvent::Ack { .. })) => {}
                    Some(Ok(_)) => {}
                    Some(Err(e)) => panic!("Error receiving initial data: {:?}", e),
                    None => panic!("Stream ended before initial data"),
                }
             }
             _ = &mut timeout => panic!("Timed out waiting for initial data"),
        }
    }
    assert_eq!(initial_count, 5, "Should have 5 initial rows");

    // Delete one row
    let resp = server
        .execute_sql(&format!("DELETE FROM {}.{} WHERE id = 'rec2'", ns, table))
        .await?;
    assert_eq!(resp.status, ResponseStatus::Success);

    // Receive DELETE notification
    let timeout = tokio::time::sleep(Duration::from_secs(5));
    tokio::pin!(timeout);

    loop {
        tokio::select! {
            event = subscription.next() => {
                match event {
                    Some(Ok(ChangeEvent::Delete { old_rows, .. })) => {
                        assert!(!old_rows.is_empty());
                        let old_row = &old_rows[0];
                        assert_eq!(old_row.get("id").and_then(|v| v.as_str()), Some("rec2"));
                        return Ok(());
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => panic!("Error receiving delete: {:?}", e),
                    None => panic!("Stream ended before delete"),
                }
            }
            _ = &mut timeout => panic!("Timed out waiting for delete"),
        }
    }
}

/// A filtered stream subscription gets a DELETE only for removed events it can see.
#[tokio::test]
async fn test_filtered_stream_subscription_detects_deletes() -> anyhow::Result<()> {
    let server = super::test_support::http_server::get_global_server().await;
    let ns = unique_namespace("test_stream_deletes");
    for sql in [
        format!("CREATE SCHEMA {ns}"),
        format!(
            "CREATE TABLE {ns}.events (id TEXT, kind TEXT) WITH (TYPE = 'STREAM', TTL_SECONDS = \
             3600)"
        ),
        format!("INSERT INTO {ns}.events (id, kind) VALUES ('e1', 'noise')"),
        format!("INSERT INTO {ns}.events (id, kind) VALUES ('e1', 'signal')"),
    ] {
        let resp = server.execute_sql(&sql).await?;
        assert_eq!(resp.status, ResponseStatus::Success, "{sql}: {:?}", resp.error);
    }

    let client = server.link_client("root");
    let mut subscription = client
        .live_events(&format!("SELECT * FROM {ns}.events WHERE kind = 'signal'"))
        .await
        .expect("Failed to subscribe");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match subscription.next().await.expect("subscription open").expect("initial data") {
                ChangeEvent::InitialDataBatch { batch_control, .. } if !batch_control.has_more => {
                    break
                },
                _ => {},
            }
        }
    })
    .await
    .expect("Timed out waiting for initial data");

    for kind in ["noise", "signal"] {
        let resp = server
            .execute_sql(&format!("DELETE FROM {ns}.events WHERE kind = '{kind}'"))
            .await?;
        assert_eq!(resp.status, ResponseStatus::Success, "{:?}", resp.error);
    }

    let old_rows = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let ChangeEvent::Delete { old_rows, .. } =
                subscription.next().await.expect("subscription open").expect("delete event")
            {
                break old_rows;
            }
        }
    })
    .await
    .expect("Timed out waiting for delete");
    assert_eq!(old_rows.len(), 1);
    assert_eq!(old_rows[0].get("kind").and_then(|value| value.as_str()), Some("signal"));
    assert_eq!(old_rows[0].get("id").and_then(|value| value.as_str()), Some("e1"));
    Ok(())
}
