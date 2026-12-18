//! PG wire helpers for flush jobs and result grids.

use std::{fs, path::Path, time::Duration};

use anyhow::{bail, Context, Result};
use tokio::time::{sleep, Instant};
use tokio_postgres::{Client, SimpleQueryMessage};

use crate::workload::{INDEX_FLUSH_KEY, INDEX_TABLE, SCALE_FLUSH_KEY, SCALE_TABLE};

const JOB_APPEAR_WAIT: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug)]
pub struct FlushReport {
    pub seconds: f64,
    pub message: String,
    pub parquet_files: u64,
}

#[derive(Debug)]
struct JobSnap {
    id: String,
    status: String,
    message: String,
}

#[derive(Default)]
struct Grid {
    columns: Vec<String>,
    rows: Vec<Vec<Option<String>>>,
}

pub struct TableFlush {
    pub dirty: bool,
    /// Last live primary key that must be readable after the flush. Empty when
    /// the only pending writes are tombstones from rows inserted and deleted
    /// in this checkpoint.
    pub live_key: Option<i64>,
}

pub async fn flush_dirty(
    client: &Client,
    main: TableFlush,
    index: TableFlush,
    data_dir: &Path,
    timeout: Duration,
) -> Result<FlushReport> {
    let started = Instant::now();
    let mut messages = Vec::new();
    if main.dirty {
        let message =
            flush_table(client, SCALE_TABLE, SCALE_FLUSH_KEY, main.live_key, data_dir, timeout)
                .await?;
        messages.push(format!("{SCALE_TABLE}: {message}"));
    }
    if index.dirty {
        let message =
            flush_table(client, INDEX_TABLE, INDEX_FLUSH_KEY, index.live_key, data_dir, timeout)
                .await?;
        messages.push(format!("{INDEX_TABLE}: {message}"));
    }
    let parquet_files = count_parquet(data_dir)?;
    Ok(FlushReport {
        seconds: started.elapsed().as_secs_f64(),
        message: messages.join("; "),
        parquet_files,
    })
}

async fn before_deadline<T>(
    deadline: Instant,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::time::timeout_at(deadline, fut)
        .await
        .map_err(|_| anyhow::anyhow!("timed out waiting for a flush query"))?
}

async fn flush_table(
    client: &Client,
    qualified: &str,
    idempotency_key: &str,
    lookup_key: Option<i64>,
    data_dir: &Path,
    timeout: Duration,
) -> Result<String> {
    check_key(idempotency_key)?;
    let deadline = Instant::now() + timeout;
    let before_files = count_parquet(data_dir)?;
    let before_id = before_deadline(deadline, latest_job(client, idempotency_key))
        .await?
        .map(|job| job.id);

    let mut attempt = 0u32;
    let job = loop {
        attempt += 1;
        before_deadline(deadline, async {
            client
                .simple_query(&format!("STORAGE FLUSH TABLE {qualified}"))
                .await
                .with_context(|| format!("STORAGE FLUSH TABLE {qualified}"))?;
            Ok(())
        })
        .await?;
        match wait_for_job(client, idempotency_key, before_id.as_deref(), deadline).await? {
            Some(job) => break job,
            None => {
                let files = count_parquet(data_dir)?;
                if files > before_files {
                    break JobSnap {
                        id: String::new(),
                        status: "completed".to_string(),
                        message: "parquet file appeared before the job row".to_string(),
                    };
                }
                if attempt == 3 || Instant::now() >= deadline {
                    bail!(
                        "flush of {qualified} did not start after {attempt} attempts (no job and \
                         no new parquet file)"
                    );
                }
                println!("  flush {qualified}: no job yet, retry {attempt}");
                sleep(POLL_INTERVAL).await;
            },
        }
    };

    let status = job.status.to_ascii_lowercase();
    if let Some(lookup_key) = lookup_key {
        if status == "skipped" {
            bail!("flush of {qualified} was skipped ({})", job.message);
        }
        if flushed_row_count(&job.message) == Some(0) {
            bail!("flush of {qualified} wrote 0 rows ({})", job.message);
        }
        wait_for_parquet(data_dir, before_files, deadline).await?;
        wait_for_key(client, qualified, lookup_key, deadline).await?;
    } else if status == "failed" || status == "cancelled" {
        bail!("flush of {qualified} finished with status {status} ({})", job.message);
    }
    if job.id.is_empty() {
        Ok(job.message)
    } else {
        Ok(format!("{} [{}]", job.message, job.id))
    }
}

async fn wait_for_job(
    client: &Client,
    idempotency_key: &str,
    before_id: Option<&str>,
    deadline: Instant,
) -> Result<Option<JobSnap>> {
    let appear_deadline = (Instant::now() + JOB_APPEAR_WAIT).min(deadline);
    let mut saw_new_job = false;
    loop {
        if let Some(job) = before_deadline(deadline, latest_job(client, idempotency_key)).await? {
            if before_id != Some(job.id.as_str()) {
                saw_new_job = true;
                match job.status.to_ascii_lowercase().as_str() {
                    "failed" | "cancelled" => {
                        bail!(
                            "flush job {} finished with status {} ({})",
                            job.id,
                            job.status,
                            job.message
                        );
                    },
                    "completed" | "skipped" => return Ok(Some(job)),
                    _ => {},
                }
            }
        }
        if !saw_new_job && Instant::now() >= appear_deadline {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            bail!("timed out waiting for flush job {idempotency_key}");
        }
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_parquet(data_dir: &Path, before_files: u64, deadline: Instant) -> Result<()> {
    loop {
        let files = count_parquet(data_dir)?;
        if files > before_files {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("timed out waiting for a new parquet file (still {files})");
        }
        sleep(POLL_INTERVAL).await;
    }
}

async fn wait_for_key(client: &Client, qualified: &str, key: i64, deadline: Instant) -> Result<()> {
    let sql = format!("SELECT a FROM {qualified} WHERE a = {key}");
    loop {
        let messages = before_deadline(deadline, async {
            client
                .simple_query(&sql)
                .await
                .with_context(|| format!("lookup {qualified} a={key}"))
        })
        .await?;
        let grid = grid_from_messages(&messages)?;
        if !grid.rows.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("timed out waiting for {qualified} key {key} to become visible after flush");
        }
        sleep(POLL_INTERVAL).await;
    }
}

async fn latest_job(client: &Client, idempotency_key: &str) -> Result<Option<JobSnap>> {
    let sql = format!(
        "SELECT job_id, status, message FROM system.jobs WHERE idempotency_key = \
         '{idempotency_key}' ORDER BY created_at DESC LIMIT 1"
    );
    let messages = client.simple_query(&sql).await.context("query system.jobs")?;
    let grid = grid_from_messages(&messages)?;
    if grid.rows.is_empty() {
        return Ok(None);
    }
    let id = required_cell(&grid, "job_id")?;
    let status = required_cell(&grid, "status")?;
    let message = optional_cell(&grid, "message").unwrap_or_default();
    Ok(Some(JobSnap {
        id,
        status,
        message,
    }))
}

fn required_cell(grid: &Grid, name: &str) -> Result<String> {
    let Some(index) = column_index(grid, name) else {
        bail!("column {name} missing from [{}]", grid.columns.join(", "));
    };
    let cell = grid.rows[0].get(index).and_then(|value| value.as_deref()).unwrap_or_default();
    if cell.is_empty() {
        bail!("column {name} is empty");
    }
    Ok(cell.to_string())
}

fn optional_cell(grid: &Grid, name: &str) -> Option<String> {
    let index = column_index(grid, name)?;
    grid.rows[0].get(index).and_then(|value| value.clone())
}

fn column_index(grid: &Grid, name: &str) -> Option<usize> {
    grid.columns.iter().position(|column| column.eq_ignore_ascii_case(name))
}

fn grid_from_messages(messages: &[SimpleQueryMessage]) -> Result<Grid> {
    let mut grid = Grid::default();
    let mut pending: Option<Vec<String>> = None;
    let mut rows = Vec::new();
    for message in messages {
        match message {
            SimpleQueryMessage::RowDescription(columns) => {
                if pending.is_some() {
                    bail!("row description arrived before the previous result completed");
                }
                pending = Some(columns.iter().map(|column| column.name().to_string()).collect());
                rows.clear();
            },
            SimpleQueryMessage::Row(row) => {
                let names = pending.as_ref().context("data row arrived without a description")?;
                let mut cells = Vec::with_capacity(names.len());
                for index in 0..names.len() {
                    cells.push(row.try_get(index).context("read result cell")?.map(str::to_string));
                }
                rows.push(cells);
            },
            SimpleQueryMessage::CommandComplete(_) => {
                if let Some(columns) = pending.take() {
                    grid.columns = columns;
                    grid.rows = std::mem::take(&mut rows);
                }
            },
            _ => bail!("unexpected simple query message"),
        }
    }
    if pending.is_some() {
        bail!("result rows were not followed by command completion");
    }
    Ok(grid)
}

pub fn count_parquet(dir: &Path) -> Result<u64> {
    fn walk(path: &Path, count: &mut u64) -> Result<()> {
        if !path.exists() {
            return Ok(());
        }
        for entry in fs::read_dir(path).with_context(|| format!("read {}", path.display()))? {
            let child = entry?.path();
            if child.is_dir() {
                if child.file_name().and_then(|name| name.to_str()) == Some("rocksdb") {
                    continue;
                }
                walk(&child, count)?;
                continue;
            }
            if child.extension().and_then(|ext| ext.to_str()) == Some("parquet") {
                *count += 1;
            }
        }
        Ok(())
    }

    let mut count = 0;
    walk(dir, &mut count)?;
    Ok(count)
}

fn check_key(key: &str) -> Result<()> {
    if key.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-') {
        Ok(())
    } else {
        bail!("unexpected flush key {key}");
    }
}

pub fn flushed_row_count(message: &str) -> Option<u64> {
    let start = message.find('(')?;
    let digits: String =
        message[start + 1..].chars().take_while(|ch| ch.is_ascii_digit()).collect();
    digits.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_flushed_row_count_from_the_job_message() {
        let message = "Flushed bench.speed successfully (1200 rows, 1 files)";
        assert_eq!(flushed_row_count(message), Some(1200));
        assert_eq!(flushed_row_count("Storage flush skipped: no pending writes"), None);
    }
}
