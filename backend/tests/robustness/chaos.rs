//! Chaos tests: SIGKILL during writes/flush, repeated restart, live queries,
//! and Raft leader loss.

#![cfg(unix)]

use std::time::Duration;

use anyhow::Result;
use kalam_client::models::{ChangeEvent, ResponseStatus};
use tokio::time::sleep;

use super::support::{
    build_client, count_rows, exec_ok, reserve_local_port, response_rows, spawn_server,
    unique_name, wait_for_child_exit, wait_until_sql_ready, write_cluster_config_file,
    write_config_file,
};

async fn setup_shared_table(
    client: &kalam_client::KalamLinkClient,
    namespace: &str,
    table: &str,
) -> Result<()> {
    exec_ok(client, &format!("CREATE SCHEMA {}", namespace)).await?;
    exec_ok(
        client,
        &format!(
            "CREATE TABLE {}.{} (id BIGINT PRIMARY KEY, payload TEXT) WITH (TYPE='SHARED', \
             FLUSH_POLICY='rows:20')",
            namespace, table
        ),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn chaos_sigkill_during_writes_preserves_acked_rows() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");

    let mut first = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    let namespace = unique_name("chaos_write");
    let table = "events";
    setup_shared_table(&client, &namespace, table).await?;

    let mut acked = 0i64;
    for id in 1..=40 {
        exec_ok(
            &client,
            &format!(
                "INSERT INTO {}.{} (id, payload) VALUES ({}, 'row-{}')",
                namespace, table, id, id
            ),
        )
        .await?;
        acked += 1;
        if id == 17 {
            first.kill_with_signal(libc::SIGKILL);
            wait_for_child_exit(first.child_mut(), Duration::from_secs(10)).await?;
            break;
        }
    }

    let mut second = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let recovered = build_client(&base_url)?;
    let observed = count_rows(&recovered, &namespace, table).await?;
    anyhow::ensure!(
        observed == acked,
        "acked writes lost after SIGKILL: expected {acked}, got {observed}"
    );
    exec_ok(&recovered, "SELECT 1 AS ok").await?;
    second.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(second.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(180000)]
async fn chaos_repeated_crash_restart_keeps_consistent_data() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("chaos_repeat");
    let table = "events";
    let mut expected = 0i64;

    for round in 0..3 {
        let mut server = spawn_server(&config_path, None)?;
        wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
        let client = build_client(&base_url)?;
        if round == 0 {
            setup_shared_table(&client, &namespace, table).await?;
        } else {
            let observed = count_rows(&client, &namespace, table).await?;
            anyhow::ensure!(
                observed == expected,
                "round {round} recovered {observed} rows, expected {expected}"
            );
        }

        for offset in 1..=8 {
            let id = expected + offset;
            exec_ok(
                &client,
                &format!(
                    "INSERT INTO {}.{} (id, payload) VALUES ({}, 'r{round}-{id}')",
                    namespace, table, id
                ),
            )
            .await?;
        }
        expected += 8;
        if round == 1 {
            let _ = client
                .execute_query(
                    &format!("STORAGE FLUSH TABLE {}.{}", namespace, table),
                    None,
                    None,
                    None,
                )
                .await;
            sleep(Duration::from_millis(30)).await;
        }
        server.kill_with_signal(libc::SIGKILL);
        wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;
    }

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let client = build_client(&base_url)?;
    let observed = count_rows(&client, &namespace, table).await?;
    anyhow::ensure!(observed == expected, "final count {observed} != {expected}");
    server.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn chaos_kill_during_flush_recovers_visible_rows() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");

    let mut first = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    let namespace = unique_name("chaos_flush");
    let table = "events";
    setup_shared_table(&client, &namespace, table).await?;

    for id in 1..=30 {
        exec_ok(
            &client,
            &format!(
                "INSERT INTO {}.{} (id, payload) VALUES ({}, 'flush-{}')",
                namespace, table, id, id
            ),
        )
        .await?;
    }
    let flush = client
        .execute_query(&format!("STORAGE FLUSH TABLE {}.{}", namespace, table), None, None, None)
        .await?;
    anyhow::ensure!(flush.status == ResponseStatus::Success, "flush command failed");
    sleep(Duration::from_millis(15)).await;
    first.kill_with_signal(libc::SIGKILL);
    wait_for_child_exit(first.child_mut(), Duration::from_secs(10)).await?;

    let mut second = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let recovered = build_client(&base_url)?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(count) = count_rows(&recovered, &namespace, table).await {
            if count == 30 {
                break;
            }
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("row count did not recover to 30 after flush crash");
        }
        sleep(Duration::from_millis(200)).await;
    }
    second.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(second.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn chaos_live_subscription_recovers_after_restart() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");

    let mut first = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    let namespace = unique_name("chaos_live");
    let table = "events";
    setup_shared_table(&client, &namespace, table).await?;
    exec_ok(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'before')", namespace, table),
    )
    .await?;

    let sql = format!("SELECT * FROM {}.{}", namespace, table);
    let mut subscription = client.live_events(&sql).await?;
    exec_ok(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (2, 'during')", namespace, table),
    )
    .await?;
    let mut saw_insert = false;
    let timeout = sleep(Duration::from_secs(8));
    tokio::pin!(timeout);
    loop {
        tokio::select! {
            event = subscription.next() => {
                if matches!(event, Some(Ok(ChangeEvent::Insert { .. }))) {
                    saw_insert = true;
                    break;
                }
            }
            _ = &mut timeout => break,
        }
    }
    anyhow::ensure!(saw_insert, "live subscription did not observe the pre-crash insert");

    first.kill_with_signal(libc::SIGKILL);
    wait_for_child_exit(first.child_mut(), Duration::from_secs(10)).await?;

    let mut second = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let recovered = build_client(&base_url)?;
    anyhow::ensure!(count_rows(&recovered, &namespace, table).await? == 2);

    let mut subscription = recovered.live_events(&sql).await?;
    exec_ok(
        &recovered,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (3, 'after')", namespace, table),
    )
    .await?;
    let mut recovered_insert = false;
    let timeout = sleep(Duration::from_secs(8));
    tokio::pin!(timeout);
    loop {
        tokio::select! {
            event = subscription.next() => {
                if matches!(event, Some(Ok(ChangeEvent::Insert { .. } | ChangeEvent::InitialDataBatch { .. }))) {
                    recovered_insert = true;
                    break;
                }
            }
            _ = &mut timeout => break,
        }
    }
    anyhow::ensure!(recovered_insert, "live subscription did not recover after restart");
    anyhow::ensure!(count_rows(&recovered, &namespace, table).await? == 3);
    second.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(second.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(180000)]
async fn chaos_raft_leader_sigkill_elects_new_leader_and_keeps_acked_rows() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let cluster_id = unique_name("chaos_cluster");
    let mut nodes = Vec::new();
    for node_id in 1u64..=3 {
        nodes.push((
            node_id,
            reserve_local_port()?,
            reserve_local_port()?,
            temp_dir.path().join(format!("node{node_id}")),
        ));
    }
    let peers: Vec<(u64, u16, u16)> =
        nodes.iter().map(|(id, api, rpc, _)| (*id, *rpc, *api)).collect();

    let mut guards = Vec::new();
    for (node_id, api_port, rpc_port, dir) in &nodes {
        fs_create(dir)?;
        let config =
            write_cluster_config_file(dir, *node_id, *api_port, *rpc_port, &peers, &cluster_id)?;
        guards.push(spawn_server(&config, None)?);
    }

    let urls: Vec<String> =
        nodes.iter().map(|(_, api, _, _)| format!("http://127.0.0.1:{api}")).collect();
    let node_urls: Vec<(u64, String)> = nodes
        .iter()
        .map(|(id, api, _, _)| (*id, format!("http://127.0.0.1:{api}")))
        .collect();
    for url in &urls {
        wait_until_sql_ready(url, Duration::from_secs(40)).await?;
    }

    let leader_idx = wait_for_leader(&node_urls, Duration::from_secs(30)).await?;
    let leader = build_client(&urls[leader_idx])?;
    let namespace = unique_name("chaos_raft");
    let table = "events";
    setup_shared_table(&leader, &namespace, table).await?;
    for id in 1..=12 {
        exec_ok(
            &leader,
            &format!(
                "INSERT INTO {}.{} (id, payload) VALUES ({}, 'raft-{}')",
                namespace, table, id, id
            ),
        )
        .await?;
    }

    guards[leader_idx].kill_with_signal(libc::SIGKILL);
    wait_for_child_exit(guards[leader_idx].child_mut(), Duration::from_secs(10)).await?;

    let survivor_nodes: Vec<(u64, String)> = node_urls
        .iter()
        .enumerate()
        .filter(|(idx, _)| *idx != leader_idx)
        .map(|(_, node)| node.clone())
        .collect();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    let mut observed = None;
    let mut new_leader = None;
    while tokio::time::Instant::now() < deadline {
        if let Ok(idx) = wait_for_leader(&survivor_nodes, Duration::from_secs(5)).await {
            let client = build_client(&survivor_nodes[idx].1)?;
            if let Ok(count) = count_rows(&client, &namespace, table).await {
                observed = Some(count);
                new_leader = Some(client);
                break;
            }
        }
        sleep(Duration::from_millis(200)).await;
    }
    let observed = observed.ok_or_else(|| anyhow::anyhow!("no surviving leader served reads"))?;
    let new_leader = new_leader.expect("leader client");
    anyhow::ensure!(observed == 12, "acked raft writes lost after leader kill: {observed}");
    exec_ok(
        &new_leader,
        &format!(
            "INSERT INTO {}.{} (id, payload) VALUES (13, 'after-failover')",
            namespace, table
        ),
    )
    .await?;
    anyhow::ensure!(count_rows(&new_leader, &namespace, table).await? == 13);

    for guard in &mut guards {
        guard.kill_with_signal(libc::SIGTERM);
    }
    Ok(())
}

fn fs_create(dir: &std::path::Path) -> Result<()> {
    std::fs::create_dir_all(dir)?;
    Ok(())
}

async fn wait_for_leader(nodes: &[(u64, String)], timeout: Duration) -> Result<usize> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        for (_, url) in nodes {
            let client = build_client(url)?;
            if let Ok(resp) = client
                .execute_query("SELECT node_id, role FROM system.cluster", None, None, None)
                .await
            {
                if resp.status == ResponseStatus::Success {
                    let leader_id = response_rows(&resp).into_iter().find_map(|row| {
                        let role = row.get("role").and_then(|value| value.as_str())?;
                        if !role.to_lowercase().contains("leader") {
                            return None;
                        }
                        row.get("node_id").and_then(|value| {
                            value.as_i64().or_else(|| value.as_str()?.parse().ok())
                        })
                    });
                    if let Some(leader_id) = leader_id {
                        if let Some(idx) =
                            nodes.iter().position(|(node_id, _)| *node_id == leader_id as u64)
                        {
                            return Ok(idx);
                        }
                    }
                }
            }
        }
        if tokio::time::Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for a Raft leader");
        }
        sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "slow randomized chaos; run with --run-ignored ignored-only"]
#[ntest::timeout(240000)]
async fn chaos_randomized_kill_delays_under_write_load() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("chaos_rand");
    let table = "events";
    let mut expected = 0i64;
    let mut rng = 17u64;

    for round in 0..4 {
        let mut server = spawn_server(&config_path, Some("random_delay"))?;
        wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
        let client = build_client(&base_url)?;
        if round == 0 {
            setup_shared_table(&client, &namespace, table).await?;
        }
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
        let kill_after = 3 + (rng % 6) as i64;
        for _ in 0..kill_after {
            expected += 1;
            exec_ok(
                &client,
                &format!(
                    "INSERT INTO {}.{} (id, payload) VALUES ({}, 'rand-{}')",
                    namespace, table, expected, expected
                ),
            )
            .await?;
        }
        server.kill_with_signal(libc::SIGKILL);
        wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;
    }

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let client = build_client(&base_url)?;
    anyhow::ensure!(count_rows(&client, &namespace, table).await? == expected);
    server.kill_with_signal(libc::SIGTERM);
    Ok(())
}
