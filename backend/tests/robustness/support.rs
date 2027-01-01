//! Shared helpers for chaos, planted-bug, and disk-full server tests.

#![cfg(unix)]

use std::{
    fs,
    io::Write,
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::Duration,
};

use std::collections::HashMap;

use anyhow::{Context, Result};
use kalam_client::{
    models::{QueryResponse, ResponseStatus},
    AuthProvider, KalamCellValue, KalamLinkClient, KalamLinkTimeouts,
};
use kalamdb_commons::{Role, UserId};
use tokio::time::{sleep, Instant};

pub const ROOT_PASSWORD: &str = "kalamdb123";
pub const JWT_SECRET: &str = "robustness-jwt-secret-at-least-32-characters";

pub struct ProcessGuard {
    child: Option<Child>,
}

impl ProcessGuard {
    pub fn new(child: Child) -> Self {
        Self { child: Some(child) }
    }

    pub fn child_mut(&mut self) -> &mut Child {
        self.child.as_mut().expect("child process should be present")
    }

    pub fn kill_with_signal(&mut self, signal: i32) {
        if let Some(child) = self.child.as_mut() {
            if matches!(child.try_wait(), Ok(None)) {
                unsafe {
                    libc::kill(child.id() as i32, signal);
                }
            }
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        let Some(child) = self.child.as_mut() else {
            return;
        };
        if matches!(child.try_wait(), Ok(None)) {
            unsafe {
                libc::kill(child.id() as i32, libc::SIGTERM);
            }
            for _ in 0..20 {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    return;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            unsafe {
                libc::kill(child.id() as i32, libc::SIGKILL);
            }
            let _ = child.wait();
        }
    }
}

pub fn reserve_local_port() -> Result<u16> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    Ok(listener.local_addr()?.port())
}

pub fn write_config_file(base_dir: &Path, port: u16, data_path: &Path) -> Result<PathBuf> {
    let logs_path = base_dir.join("logs");
    let config_path = base_dir.join("server.toml");
    fs::create_dir_all(&logs_path)?;
    fs::create_dir_all(data_path)?;
    let config = format!(
        r#"[server]
host = "127.0.0.1"
port = {port}

[storage]
data_path = "{data_path}"

[limits]

[logging]
logs_path = "{logs_path}"
log_to_console = false

[performance]

[auth]
root_password = "{root_password}"
jwt_secret = "{jwt_secret}"

[auth.local]
enabled = true

[shutdown.flush]
timeout = 5
"#,
        port = port,
        data_path = data_path.display(),
        logs_path = logs_path.display(),
        root_password = ROOT_PASSWORD,
        jwt_secret = JWT_SECRET,
    );
    fs::write(&config_path, config)?;
    Ok(config_path)
}

pub fn write_cluster_config_file(
    base_dir: &Path,
    node_id: u64,
    api_port: u16,
    rpc_port: u16,
    peers: &[(u64, u16, u16)],
    cluster_id: &str,
) -> Result<PathBuf> {
    let data_path = base_dir.join("data");
    let logs_path = base_dir.join("logs");
    let config_path = base_dir.join("server.toml");
    fs::create_dir_all(&logs_path)?;
    fs::create_dir_all(&data_path)?;

    let mut peer_toml = String::new();
    for (peer_id, peer_rpc, peer_api) in peers {
        if *peer_id == node_id {
            continue;
        }
        peer_toml.push_str(&format!(
            r#"
[[cluster.peers]]
node_id = {peer_id}
rpc_addr = "127.0.0.1:{peer_rpc}"
api_addr = "http://127.0.0.1:{peer_api}"
"#
        ));
    }

    let config = format!(
        r#"[server]
host = "127.0.0.1"
port = {api_port}

[storage]
data_path = "{data_path}"

[limits]

[logging]
logs_path = "{logs_path}"
log_to_console = false

[performance]

[auth]
root_password = "{root_password}"
jwt_secret = "{jwt_secret}"

[auth.local]
enabled = true

[cluster]
cluster_id = "{cluster_id}"
node_id = {node_id}
rpc_addr = "127.0.0.1:{rpc_port}"
api_addr = "http://127.0.0.1:{api_port}"
user_shards = 1
shared_shards = 1
heartbeat_interval_ms = 50
election_timeout_ms = [150, 300]
{peer_toml}
"#,
        api_port = api_port,
        data_path = data_path.display(),
        logs_path = logs_path.display(),
        root_password = ROOT_PASSWORD,
        jwt_secret = JWT_SECRET,
        cluster_id = cluster_id,
        node_id = node_id,
        rpc_port = rpc_port,
        peer_toml = peer_toml,
    );
    fs::write(&config_path, config)?;
    Ok(config_path)
}

pub fn failpoint_file_for(config_path: &Path) -> PathBuf {
    config_path.parent().unwrap_or_else(|| Path::new(".")).join("failpoints")
}

pub fn arm_failpoints(config_path: &Path, names: &str) -> Result<()> {
    fs::write(failpoint_file_for(config_path), names)?;
    Ok(())
}

pub fn spawn_server(config_path: &Path, failpoints: Option<&str>) -> Result<ProcessGuard> {
    let failpoint_file = failpoint_file_for(config_path);
    if let Some(parent) = failpoint_file.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&failpoint_file, failpoints.unwrap_or(""))?;

    let log_dir = config_path.parent().unwrap_or_else(|| Path::new(".")).join("logs");
    fs::create_dir_all(&log_dir)?;
    let stderr = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_dir.join("server.stderr"))?;

    let mut command = Command::new(env!("CARGO_BIN_EXE_kalamdb-server"));
    command
        .arg(config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr));
    for key in [
        "KALAMDB_SERVER_HOST",
        "KALAMDB_SERVER_PORT",
        "KALAMDB_ENABLE_PGWIRE",
        "KALAMDB_PGWIRE_HOST",
        "KALAMDB_PGWIRE_PORT",
        "KALAMDB_ENABLE_PG_EXTENSION",
        "KALAMDB_GRPC_HOST",
        "KALAMDB_GRPC_PORT",
        "KALAMDB_FAILPOINT",
        "KALAMDB_FAILPOINT_FILE",
    ] {
        command.env_remove(key);
    }
    command.env("KALAMDB_FAILPOINT_FILE", &failpoint_file);
    if let Some(failpoints) = failpoints {
        command.env("KALAMDB_FAILPOINT", failpoints);
    }
    let child = command.spawn().context("failed to spawn kalamdb-server")?;
    Ok(ProcessGuard::new(child))
}

pub fn build_client(base_url: &str) -> Result<KalamLinkClient> {
    let (token, _claims) = kalamdb_auth::providers::jwt_auth::create_and_sign_token(
        &UserId::root(),
        &Role::System,
        None,
        Some(1),
        JWT_SECRET,
    )
    .context("failed to create root JWT token")?;
    KalamLinkClient::builder()
        .base_url(base_url)
        .auth(AuthProvider::jwt_token(token))
        .timeouts(KalamLinkTimeouts::fast())
        .build()
        .context("failed to build test client")
}

pub fn build_user_client(base_url: &str, user_id: &str) -> Result<KalamLinkClient> {
    let (token, _claims) = kalamdb_auth::providers::jwt_auth::create_and_sign_token(
        &UserId::new(user_id),
        &Role::User,
        None,
        Some(1),
        JWT_SECRET,
    )
    .context("failed to create user JWT token")?;
    KalamLinkClient::builder()
        .base_url(base_url)
        .auth(AuthProvider::jwt_token(token))
        .timeouts(KalamLinkTimeouts::fast())
        .build()
        .context("failed to build user test client")
}

pub async fn wait_until_sql_ready(base_url: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        let client = build_client(base_url)?;
        if let Ok(resp) = client.execute_query("SELECT 1 AS ok", None, None, None).await {
            if resp.status == ResponseStatus::Success {
                return Ok(());
            }
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for SQL readiness at {}", base_url);
        }
        sleep(Duration::from_millis(100)).await;
    }
}

pub async fn wait_for_child_exit(child: &mut Child, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if child.try_wait()?.is_some() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for child process exit");
        }
        sleep(Duration::from_millis(100)).await;
    }
}

pub async fn exec_ok(
    client: &KalamLinkClient,
    sql: &str,
) -> Result<kalam_client::models::QueryResponse> {
    let resp = client.execute_query(sql, None, None, None).await?;
    anyhow::ensure!(resp.status == ResponseStatus::Success, "SQL failed: {sql}: {:?}", resp.error);
    Ok(resp)
}

/// SQL failures may arrive as `ResponseStatus::Error` or as an HTTP client error.
pub async fn execute_sql_allow_error(
    client: &KalamLinkClient,
    sql: &str,
) -> Result<std::result::Result<QueryResponse, String>> {
    match client.execute_query(sql, None, None, None).await {
        Ok(resp) if resp.status == ResponseStatus::Success => Ok(Ok(resp)),
        Ok(resp) => {
            let message = resp
                .error
                .as_ref()
                .map(|err| err.message.clone())
                .unwrap_or_else(|| format!("{:?}", resp.status));
            Ok(Err(message))
        },
        Err(err) => Ok(Err(err.to_string())),
    }
}

pub fn find_manifest_files(root: &Path) -> Vec<PathBuf> {
    fn recurse(dir: &Path, out: &mut Vec<PathBuf>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                recurse(&path, out);
            } else if path.file_name().and_then(|name| name.to_str()) == Some("manifest.json") {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    recurse(root, &mut out);
    out
}

pub async fn count_rows(client: &KalamLinkClient, namespace: &str, table: &str) -> Result<i64> {
    let resp =
        exec_ok(client, &format!("SELECT COUNT(*) AS cnt FROM {}.{}", namespace, table)).await?;
    resp.get_i64("cnt")
        .ok_or_else(|| anyhow::anyhow!("COUNT(*) did not return cnt"))
}

pub fn response_rows(resp: &QueryResponse) -> Vec<HashMap<String, KalamCellValue>> {
    let Some(result) = resp.results.first() else {
        return Vec::new();
    };
    let Some(rows) = &result.rows else {
        return Vec::new();
    };
    rows.iter()
        .map(|row| {
            let mut map = HashMap::new();
            for (idx, field) in result.schema.iter().enumerate() {
                if let Some(value) = row.get(idx) {
                    map.insert(field.name.clone(), value.clone());
                }
            }
            map
        })
        .collect()
}

pub async fn wait_for_flush_job(
    client: &KalamLinkClient,
    namespace: &str,
    table: &str,
) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let resp = client
            .execute_query(
                "SELECT job_type, status, parameters FROM system.jobs WHERE job_type = 'flush'",
                None,
                None,
                None,
            )
            .await?;
        if resp.status == ResponseStatus::Success {
            if let Some(job) = response_rows(&resp).into_iter().find(|row| {
                row.get("parameters")
                    .and_then(|value| value.as_str())
                    .map(|params| params.contains(namespace) && params.contains(table))
                    .unwrap_or(false)
            }) {
                let status = job.get("status").and_then(|value| value.as_str()).unwrap_or("");
                if status == "completed" {
                    return Ok(());
                }
                if status == "failed" {
                    anyhow::bail!("flush job failed for {namespace}.{table}");
                }
            }
        }
        if Instant::now() >= deadline {
            anyhow::bail!("timed out waiting for flush job for {namespace}.{table}");
        }
        sleep(Duration::from_millis(50)).await;
    }
}

pub fn unique_name(prefix: &str) -> String {
    format!(
        "{}_{}",
        prefix,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_millis()
    )
}

pub struct TmpfsMount {
    pub path: PathBuf,
}

impl TmpfsMount {
    pub fn try_mount(size: &str) -> Option<Self> {
        let path = std::env::temp_dir().join(format!(
            "kalamdb-tmpfs-{}-{}",
            std::process::id(),
            unique_name("mnt")
        ));
        fs::create_dir_all(&path).ok()?;
        if mount_tmpfs(&path, size).is_ok() {
            Some(Self { path })
        } else {
            let _ = fs::remove_dir_all(&path);
            None
        }
    }
}

impl Drop for TmpfsMount {
    fn drop(&mut self) {
        let _ = umount_tmpfs(&self.path);
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn mount_tmpfs(path: &Path, size: &str) -> Result<()> {
    let status = Command::new("mount")
        .args(["-t", "tmpfs", "-o", &format!("size={size}"), "tmpfs"])
        .arg(path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if matches!(status, Ok(s) if s.success()) {
        return Ok(());
    }
    let status = Command::new("sudo")
        .args([
            "-n",
            "mount",
            "-t",
            "tmpfs",
            "-o",
            &format!("size={size}"),
            "tmpfs",
        ])
        .arg(path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .context("sudo mount tmpfs")?;
    anyhow::ensure!(status.success(), "failed to mount tmpfs at {}", path.display());
    let _ = Command::new("sudo").args(["-n", "chmod", "1777"]).arg(path).status();
    Ok(())
}

fn umount_tmpfs(path: &Path) -> Result<()> {
    let status = Command::new("umount").arg(path).status();
    if matches!(status, Ok(s) if s.success()) {
        return Ok(());
    }
    let _ = Command::new("sudo").args(["-n", "umount"]).arg(path).status();
    Ok(())
}

pub fn fill_filesystem_until_full(dir: &Path) -> Result<PathBuf> {
    let ballast = dir.join("kalamdb-diskfull-ballast.bin");
    let mut file = fs::File::create(&ballast)?;
    let chunk = vec![0u8; 64 * 1024];
    loop {
        match file.write_all(&chunk) {
            Ok(()) => {},
            Err(err)
                if err.kind() == std::io::ErrorKind::StorageFull
                    || err.raw_os_error() == Some(28) =>
            {
                break;
            },
            Err(err) => return Err(err.into()),
        }
    }
    let _ = file.sync_all();
    Ok(ballast)
}

pub fn error_looks_like_disk_full(message: &str) -> bool {
    let lower = message.to_lowercase();
    lower.contains("no space")
        || lower.contains("enospc")
        || lower.contains("disk full")
        || lower.contains("storage full")
        || lower.contains("quota")
        || lower.contains("os error 28")
}
