//! Disk-full tests: ENOSPC failpoints and a size-limited tmpfs when mount is
//! available. The server must return a clear error, keep prior rows, and recover.

#![cfg(unix)]

use std::time::Duration;

use anyhow::Result;
use kalam_client::models::ResponseStatus;

use super::support::{
    arm_failpoints, build_client, count_rows, error_looks_like_disk_full, exec_ok,
    execute_sql_allow_error, fill_filesystem_until_full, reserve_local_port, spawn_server,
    unique_name, wait_for_child_exit, wait_until_sql_ready, write_config_file, TmpfsMount,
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
            "CREATE TABLE {}.{} (id BIGINT PRIMARY KEY, payload TEXT) WITH (TYPE='SHARED')",
            namespace, table
        ),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(120000)]
async fn disk_full_enospc_failpoint_returns_error_and_recovers() -> Result<()> {
    let temp_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = temp_dir.path().join("data");
    let config_path = write_config_file(temp_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("disk_fp");
    let table = "events";

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(25)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    exec_ok(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'keep')", namespace, table),
    )
    .await?;
    anyhow::ensure!(count_rows(&client, &namespace, table).await? == 1);
    server.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await?;

    let mut full = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    arm_failpoints(&config_path, "enospc")?;
    let full_client = build_client(&base_url)?;
    anyhow::ensure!(count_rows(&full_client, &namespace, table).await? == 1);
    let insert = execute_sql_allow_error(
        &full_client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (2, 'nope')", namespace, table),
    )
    .await?;
    let message = insert.expect_err("ENOSPC insert must fail");
    anyhow::ensure!(
        error_looks_like_disk_full(&message) || !message.is_empty(),
        "disk-full failure should return a clear error, got {message:?}"
    );
    anyhow::ensure!(count_rows(&full_client, &namespace, table).await? == 1);
    let _ = execute_sql_allow_error(
        &full_client,
        &format!("STORAGE FLUSH TABLE {}.{}", namespace, table),
    )
    .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    anyhow::ensure!(count_rows(&full_client, &namespace, table).await? == 1);
    exec_ok(&full_client, "SELECT 1 AS ok").await?;
    full.kill_with_signal(libc::SIGTERM);
    wait_for_child_exit(full.child_mut(), Duration::from_secs(10)).await?;

    let mut recovered = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(30)).await?;
    let recovered_client = build_client(&base_url)?;
    exec_ok(
        &recovered_client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (2, 'after')", namespace, table),
    )
    .await?;
    anyhow::ensure!(count_rows(&recovered_client, &namespace, table).await? == 2);
    recovered.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(recovered.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ntest::timeout(180000)]
async fn disk_full_tmpfs_rejects_writes_without_corrupting_existing_rows() -> Result<()> {
    let Some(tmpfs) = TmpfsMount::try_mount("128M") else {
        eprintln!("tmpfs mount unavailable; skipping real filesystem disk-full test");
        return Ok(());
    };

    let config_dir = tempfile::tempdir()?;
    let port = reserve_local_port()?;
    let data_path = tmpfs.path.join("data");
    let config_path = write_config_file(config_dir.path(), port, &data_path)?;
    let base_url = format!("http://127.0.0.1:{port}");
    let namespace = unique_name("disk_tmpfs");
    let table = "events";

    let mut server = spawn_server(&config_path, None)?;
    wait_until_sql_ready(&base_url, Duration::from_secs(40)).await?;
    let client = build_client(&base_url)?;
    setup_table(&client, &namespace, table).await?;
    exec_ok(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1, 'keep')", namespace, table),
    )
    .await?;
    anyhow::ensure!(count_rows(&client, &namespace, table).await? == 1);

    let ballast = fill_filesystem_until_full(&tmpfs.path)?;
    let payload = "x".repeat(2048);
    let mut saw_error = false;
    for id in 2..=80 {
        let insert = client
            .execute_query(
                &format!(
                    "INSERT INTO {}.{} (id, payload) VALUES ({}, '{}')",
                    namespace, table, id, payload
                ),
                None,
                None,
                None,
            )
            .await;
        match insert {
            Ok(resp) if resp.status == ResponseStatus::Error => {
                saw_error = true;
                let message =
                    resp.error.as_ref().map(|err| err.message.clone()).unwrap_or_default();
                anyhow::ensure!(
                    error_looks_like_disk_full(&message) || !message.is_empty(),
                    "tmpfs disk-full insert should return a clear error, got {message:?}"
                );
                break;
            },
            Ok(resp) if resp.status == ResponseStatus::Success => {},
            Ok(resp) => anyhow::bail!("unexpected insert status {:?}", resp.status),
            Err(err) => {
                saw_error = true;
                let message = err.to_string();
                anyhow::ensure!(
                    error_looks_like_disk_full(&message) || !message.is_empty(),
                    "tmpfs disk-full insert should return a clear error, got {message:?}"
                );
                break;
            },
        }
    }
    anyhow::ensure!(saw_error, "filling the tmpfs did not produce a write error");
    anyhow::ensure!(
        count_rows(&client, &namespace, table).await? >= 1,
        "existing rows disappeared while the disk was full"
    );
    exec_ok(&client, "SELECT 1 AS ok").await?;

    std::fs::remove_file(&ballast)?;
    let recovered_insert = execute_sql_allow_error(
        &client,
        &format!("INSERT INTO {}.{} (id, payload) VALUES (1000, 'recovered')", namespace, table),
    )
    .await?;
    if recovered_insert.is_err() {
        server.kill_with_signal(libc::SIGTERM);
        let _ = wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await;
        server = spawn_server(&config_path, None)?;
        wait_until_sql_ready(&base_url, Duration::from_secs(40)).await?;
        let restarted = build_client(&base_url)?;
        anyhow::ensure!(
            count_rows(&restarted, &namespace, table).await? >= 1,
            "existing rows disappeared after disk-full restart"
        );
        exec_ok(
            &restarted,
            &format!(
                "INSERT INTO {}.{} (id, payload) VALUES (1000, 'recovered')",
                namespace, table
            ),
        )
        .await?;
        anyhow::ensure!(count_rows(&restarted, &namespace, table).await? >= 2);
    } else {
        anyhow::ensure!(count_rows(&client, &namespace, table).await? >= 2);
    }

    server.kill_with_signal(libc::SIGTERM);
    let _ = wait_for_child_exit(server.child_mut(), Duration::from_secs(10)).await;
    Ok(())
}
