//! Planted-bug tests: enable a debug-only failpoint and assert that the
//! corresponding invariant check actually fails.

#![cfg(unix)]

use std::time::Duration;

use anyhow::Result;
use kalam_client::models::ResponseStatus;

use super::support::{
    arm_failpoints, build_client, build_user_client, count_rows, exec_ok, execute_sql_allow_error,
    find_manifest_files, reserve_local_port, response_rows, spawn_server, unique_name,
    wait_for_child_exit, wait_for_flush_job, wait_until_sql_ready, write_config_file,
};

async fn setup_table(
    client: &kalam_client::KalamLinkClient,
    namespace: &str,
    table: &str,
) -> Result<()> {
    exec_ok(client, &format!("CREATE SCHEMA {}", namespace)).await?;
    exec_ok(
        client,
        &format!(
            "CREATE TABLE {}.{} (id BIGINT PRIMARY KEY, payload TEXT) WITH (TYPE='SHARED', \
             FLUSH_POLICY='rows:1000')",
            namespace, table
        ),
    )
    .await?;
    Ok(())
}

async fn insert_n(
    client: &kalam_client::KalamLinkClient,
    namespace: &str,
    table: &str,
    n: i64,
) -> Result<()> {
    for id in 1..=n {
        exec_ok(
            client,
            &format!(
                "INSERT INTO {}.{} (id, payload) VALUES ({}, 'p-{}')",
                namespace, table, id, id
            ),
        )
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn planted_drop_row_on_flush_is_detected_by_count_invariant() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("plant_drop");
    let table = "events";

    let mut baseline = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    insert_n(&client, &namespace, table, 8).await?;
    exec_ok(&client, &format!("STORAGE FLUSH TABLE {}.{}", namespace, table)).await?;
    wait_for_flush_job(&client, &namespace, table).await?;
    anyhow::ensure!(count_rows(&client, &namespace, table).await? == 8);
    baseline.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(baseline.child_mut(), Duration::from_secs(10)).await?;

    let planted_dir = tempfile::tempdir()?;
    let planted_port = reserve_local_port()?;
    let planted_data = planted_dir.path().join("data");
    let planted_config = write_config_file(planted_dir.path(), planted_port, &planted_data)?;
    let planted_url = format!("http://127.0.0.1:{planted_port}");
    let planted_ns = unique_name("plant_drop_bug");
    let mut planted = spawn_server(&planted_config, Some("drop_row_on_flush"))?;
    wait_until_sql_ready(&planted_url, Duration::from_secs(25)).await?;
    let planted_client = build_client(&planted_url)?;
    setup_table(&planted_client, &planted_ns, table).await?;
    insert_n(&planted_client, &planted_ns, table, 8).await?;
    let flush = planted_client
        .execute_query(&format!("STORAGE FLUSH TABLE {}.{}", planted_ns, table), None, None, None)
        .await?;
    let flush_settled = wait_for_flush_job(&planted_client, &planted_ns, table).await;
    let observed = count_rows(&planted_client, &planted_ns, table).await.unwrap_or(-1);
    anyhow::ensure!(
        observed != 8 || flush.status != ResponseStatus::Success || flush_settled.is_err(),
        "drop_row_on_flush was not detected: flush={:?} count={observed}",
        flush.status
    );
    planted.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(planted.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn planted_corrupt_manifest_is_detected_after_restart() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("plant_manifest");
    let table = "events";

    let mut first = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    insert_n(&client, &namespace, table, 6).await?;
    arm_failpoints(&config_path, "corrupt_manifest")?;
    let _ =
        execute_sql_allow_error(&client, &format!("STORAGE FLUSH TABLE {}.{}", namespace, table))
            .await?;
    let _ = wait_for_flush_job(&client, &namespace, table).await;
    let manifest = find_manifest_files(&data_path)
        .into_iter()
        .find(|path| {
            path.to_string_lossy().contains(&namespace) && path.to_string_lossy().contains(table)
        })
        .ok_or_else(|| anyhow::anyhow!("manifest.json missing after planted corrupt flush"))?;
    let raw = std::fs::read_to_string(&manifest)?;
    anyhow::ensure!(
        serde_json::from_str::<serde_json::Value>(&raw).is_err(),
        "corrupt_manifest failpoint did not write invalid JSON: {raw}"
    );
    first.kill_with_signal(libc::SIGKILL);
    wait_for_child_exit(first.child_mut(), Duration::from_secs(10)).await?;

    let mut second = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let recovered = build_client(&base_url)?;
    let raw_after = std::fs::read_to_string(&manifest).unwrap_or_default();
    anyhow::ensure!(
        serde_json::from_str::<serde_json::Value>(&raw_after).is_err(),
        "corrupt manifest was repaired or replaced during restart: {raw_after}"
    );
    let resp = execute_sql_allow_error(
        &recovered,
        &format!("SELECT COUNT(*) AS cnt FROM {}.{}", namespace, table),
    )
    .await?;
    anyhow::ensure!(
        resp.is_err() || resp.as_ref().ok().and_then(|ok| ok.get_i64("cnt")) != Some(6),
        "corrupt manifest.json was still on disk after restart, but queries did not detect it: {:?}",
        resp
    );
    exec_ok(&recovered, "SELECT 1 AS ok").await?;
    second.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(second.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn planted_wrong_permission_check_is_detected_by_system_table_denial() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");

    let mut baseline = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let root = build_client(&base_url)?;
    exec_ok(&root, "CREATE USER 'robust_user' WITH PASSWORD 'SecurePass123!' ROLE user").await?;
    let user_id = response_rows(
        &exec_ok(&root, "SELECT user_id FROM system.users WHERE user_id IS NOT NULL").await?,
    )
    .into_iter()
    .find_map(|row| {
        row.get("user_id")
            .and_then(|value| value.as_str().map(ToOwned::to_owned))
            .filter(|id| id != "root" && id != "system")
    })
    .unwrap_or_else(|| "robust_user".to_string());
    let user = build_user_client(&base_url, &user_id)?;
    let denied = execute_sql_allow_error(&user, "SELECT user_id FROM system.users").await?;
    anyhow::ensure!(
        denied.is_err(),
        "baseline permission check must deny system.users for a regular user"
    );
    baseline.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(baseline.child_mut(), Duration::from_secs(10)).await?;

    let planted_dir = tempfile::tempdir()?;
    let planted_port = reserve_local_port()?;
    let planted_data = planted_dir.path().join("data");
    let planted_config = write_config_file(planted_dir.path(), planted_port, &planted_data)?;
    let planted_url = format!("http://127.0.0.1:{planted_port}");
    let mut planted = spawn_server(&planted_config, Some("wrong_permission_check"))?;
    wait_until_sql_ready(&planted_url, Duration::from_secs(25)).await?;
    let planted_root = build_client(&planted_url)?;
    exec_ok(
        &planted_root,
        "CREATE USER 'robust_user' WITH PASSWORD 'SecurePass123!' ROLE user",
    )
    .await?;
    let planted_user_id = response_rows(
        &exec_ok(&planted_root, "SELECT user_id FROM system.users WHERE user_id IS NOT NULL")
            .await?,
    )
    .into_iter()
    .find_map(|row| {
        row.get("user_id")
            .and_then(|value| value.as_str().map(ToOwned::to_owned))
            .filter(|id| id != "root" && id != "system")
    })
    .unwrap_or_else(|| "robust_user".to_string());
    let planted_user = build_user_client(&planted_url, &planted_user_id)?;
    let leaked = execute_sql_allow_error(&planted_user, "SELECT user_id FROM system.users").await?;
    anyhow::ensure!(
        leaked.is_ok(),
        "wrong_permission_check was not detected: regular user still denied: {:?}",
        leaked.err()
    );
    planted.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(planted.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(90000)]
async fn planted_drop_acked_write_is_detected_by_read_after_insert() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("plant_drop_ack");
    let table = "events";

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    arm_failpoints(&config_path, "drop_acked_write")?;
    let insert = execute_sql_allow_error(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'ghost')", namespace, table),
    )
    .await?;
    let observed = count_rows(&client, &namespace, table).await.unwrap_or(-1);
    anyhow::ensure!(
        insert.is_err() || observed != 1,
        "drop_acked_write was not detected: insert succeeded and the row is visible"
    );
    server.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(90000)]
async fn planted_skip_wal_fsync_hides_injected_fsync_error() -> Result<()> {
    let fail_dir = tempfile::tempdir()?;
    let fail_port = reserve_local_port()?;
    let fail_data = fail_dir.path().join("data");
    let fail_config = write_config_file(fail_dir.path(), fail_port, &fail_data)?;
    let fail_url = format!("http://127.0.0.1:{fail_port}");
    let mut fail_server = spawn_server(&fail_config, None)?;
    wait_until_sql_ready(&fail_url, Duration::from_secs(25)).await?;
    let fail_client = build_client(&fail_url)?;
    let namespace = unique_name("plant_wal");
    let table = "events";
    setup_table(&fail_client, &namespace, table).await?;
    arm_failpoints(&fail_config, "wal_fsync_error")?;
    let failed = execute_sql_allow_error(
        &fail_client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'wal')", namespace, table),
    )
    .await?;
    anyhow::ensure!(failed.is_err(), "wal_fsync_error must reject the write, got success");
    fail_server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(fail_server.child_mut(), Duration::from_secs(10)).await?;

    let skip_dir = tempfile::tempdir()?;
    let skip_port = reserve_local_port()?;
    let skip_data = skip_dir.path().join("data");
    let skip_config = write_config_file(skip_dir.path(), skip_port, &skip_data)?;
    let skip_url = format!("http://127.0.0.1:{skip_port}");
    let mut skip_server = spawn_server(&skip_config, None)?;
    wait_until_sql_ready(&skip_url, Duration::from_secs(25)).await?;
    let skip_client = build_client(&skip_url)?;
    let skip_ns = unique_name("plant_wal_skip");
    setup_table(&skip_client, &skip_ns, table).await?;
    arm_failpoints(&skip_config, "wal_fsync_error,skip_wal_fsync")?;
    let skipped = execute_sql_allow_error(
        &skip_client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'wal')", skip_ns, table),
    )
    .await?;
    anyhow::ensure!(
        skipped.is_ok(),
        "skip_wal_fsync should hide the injected fsync error so the planted bug is observable: {:?}",
        skipped.err()
    );
    skip_server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(skip_server.child_mut(), Duration::from_secs(10)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(90000)]
async fn planted_parse_accept_invalid_is_detected_by_sql_error() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    let baseline = execute_sql_allow_error(&client, "SELECT FROM").await?;
    anyhow::ensure!(baseline.is_err(), "baseline server must reject invalid SQL");

    arm_failpoints(&config_path, "parse_accept_invalid")?;
    let planted = execute_sql_allow_error(&client, "SELECT FROM").await?;
    anyhow::ensure!(
        planted.is_ok(),
        "parse_accept_invalid was not detected: invalid SQL still failed: {:?}",
        planted.err()
    );
    server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn planted_subscribe_accept_join_is_detected_by_live_query_rejection() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("plant_join");

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, "messages").await?;
    exec_ok(
        &client,
        &format!(
            "CREATE TABLE {}.users (id BIGINT PRIMARY KEY, payload TEXT) WITH (TYPE='SHARED', \
             FLUSH_POLICY='rows:1000')",
            namespace
        ),
    )
    .await?;
    let join_sql = format!(
        "SELECT * FROM {0}.messages INNER JOIN {0}.users ON {0}.messages.id = {0}.users.id",
        namespace
    );
    let baseline = client.live_events(&join_sql).await;
    anyhow::ensure!(baseline.is_err(), "baseline live query must reject JOIN SQL");

    arm_failpoints(&config_path, "subscribe_accept_join")?;
    let planted = client.live_events(&join_sql).await;
    anyhow::ensure!(
        planted.is_ok(),
        "subscribe_accept_join was not detected: JOIN subscription still rejected: {:?}",
        planted.err()
    );
    server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn planted_live_drop_event_is_detected_by_subscription_invariant() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("plant_live_drop");
    let table = "events";

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    let sql = format!("SELECT * FROM {}.{}", namespace, table);
    let mut subscription = client.live_events(&sql).await?;
    arm_failpoints(&config_path, "live_drop_event")?;
    exec_ok(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'dropped')", namespace, table),
    )
    .await?;
    anyhow::ensure!(count_rows(&client, &namespace, table).await? == 1);

    let mut saw_insert = false;
    let timeout = tokio::time::sleep(Duration::from_secs(4));
    tokio::pin!(timeout);
    loop {
        tokio::select! {
            event = subscription.next() => {
                if matches!(event, Some(Ok(kalam_client::models::ChangeEvent::Insert { .. }))) {
                    saw_insert = true;
                    break;
                }
            }
            _ = &mut timeout => break,
        }
    }
    anyhow::ensure!(
        !saw_insert,
        "live_drop_event was not detected: the subscriber still received the insert"
    );
    server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn planted_live_skip_filter_is_detected_by_where_subscription() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("plant_live_filter");
    let table = "events";

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    let sql = format!("SELECT * FROM {}.{} WHERE id = 1", namespace, table);
    let mut subscription = client.live_events(&sql).await?;
    arm_failpoints(&config_path, "live_skip_filter")?;
    exec_ok(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (2, 'hidden')", namespace, table),
    )
    .await?;

    let mut saw_hidden = false;
    let timeout = tokio::time::sleep(Duration::from_secs(4));
    tokio::pin!(timeout);
    loop {
        tokio::select! {
            event = subscription.next() => {
                if matches!(event, Some(Ok(kalam_client::models::ChangeEvent::Insert { .. }))) {
                    saw_hidden = true;
                    break;
                }
            }
            _ = &mut timeout => break,
        }
    }
    anyhow::ensure!(
        saw_hidden,
        "live_skip_filter was not detected: the WHERE subscription still hid the unmatched row"
    );
    server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;
    Ok(())
}
