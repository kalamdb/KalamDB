//! Time the pgwire speed scripts while a shared table grows and flushes to Parquet.
//!
//! `bench.speed` is a shared table with `FLUSH_POLICY = rows:N`. The loader
//! writes `N` rows into hot storage. Insert, select, update, and delete then
//! run against the primary keys inserted in that checkpoint, so those
//! statements read the hot rows. `STORAGE FLUSH` moves the loaded batch to
//! Parquet before the next chunk.

mod pg;
mod workload;

use std::{
    collections::BTreeMap,
    env, fs,
    path::Path,
    process::ExitCode,
    time::{Duration, Instant},
};

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use tokio_postgres::{Config, NoTls};
use workload::{INDEX_TABLE, PHASE_IDS, SCALE_TABLE};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProbeCounts {
    inserts: u64,
    txn_inserts: u64,
    indexed_inserts: u64,
    selects: u64,
    updates: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct TestTiming {
    id: String,
    name: String,
    seconds: f64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Checkpoint {
    loaded_rows: u64,
    rows_before_probes: u64,
    hot_rows: u64,
    indexed_rows_before_probes: u64,
    load_rows: u64,
    load_seconds: f64,
    tests: Vec<TestTiming>,
    flush_seconds: f64,
    flush_message: String,
    parquet_files: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct TimingFile {
    label: String,
    target_rows: u64,
    flush_rows: u64,
    batch_size: u64,
    probes: ProbeCounts,
    checkpoints: Vec<Checkpoint>,
}

struct Args {
    url: String,
    out: std::path::PathBuf,
    data_dir: std::path::PathBuf,
    label: String,
    target_rows: u64,
    flush_rows: u64,
    batch_size: u64,
    flush_timeout: Duration,
    probes: ProbeCounts,
}

struct Scale {
    next_main: i64,
    next_idx: i64,
    main_rows: u64,
    idx_rows: u64,
    loaded_rows: u64,
    main_flushed: u64,
    main_dirty: bool,
    idx_dirty: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error:#}");
            ExitCode::from(1)
        },
    }
}

async fn run() -> Result<()> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("run") => execute(parse_run_args(args)?).await,
        Some("report") => {
            let path = args.next().context("missing timings json")?;
            print_saved(Path::new(&path))
        },
        _ => bail!("{}", usage()),
    }
}

fn usage() -> &'static str {
    "usage:\n  \
     shared-tier-speed run --url URL --out FILE --data-dir DIR\n  \
     [--target-rows N|smoke|50m|100m|200m|250m|1b] [--flush-rows N]\n  \
     [--batch-size N] [--flush-timeout-secs N] [--label TEXT]\n  \
     [--inserts N] [--txn-inserts N] [--indexed-inserts N]\n  \
     [--selects N] [--updates N]\n  \
     shared-tier-speed report <timings.json>"
}

async fn execute(args: Args) -> Result<()> {
    let checkpoints = args.target_rows.div_ceil(args.flush_rows) + 1;
    let probe_inserts = checkpoints * (args.probes.inserts + args.probes.txn_inserts);
    println!("shared tier speed");
    println!("table={SCALE_TABLE} SHARED FLUSH_POLICY=rows:{}", args.flush_rows);
    println!("indexed={INDEX_TABLE} SHARED FLUSH_POLICY=rows:{}", args.flush_rows);
    println!(
        "target_rows={} flush_every={} batch_size={} checkpoints={}",
        args.target_rows, args.flush_rows, args.batch_size, checkpoints
    );
    println!(
        "probes: 1 x{} inserts, 2 x{} transactional inserts, 3 x{} indexed inserts, 4 x{} \
         latest-row selects, 8 x{} latest-row updates, 12 deletes those inserted rows",
        args.probes.inserts,
        args.probes.txn_inserts,
        args.probes.indexed_inserts,
        args.probes.selects,
        args.probes.updates
    );
    println!("probe insert statements on {SCALE_TABLE}: {probe_inserts}");
    println!("protocol=pgwire simple query; one connection; one script per test");

    let config: Config = args.url.parse().context("parse postgres url")?;
    let (client, connection) = config.connect(NoTls).await.context("pgwire connect")?;
    tokio::spawn(async move {
        if let Err(error) = connection.await {
            eprintln!("pgwire connection closed: {error}");
        }
    });

    for sql in workload::setup_sql(args.flush_rows) {
        client
            .simple_query(&sql)
            .await
            .with_context(|| format!("setup failed: {sql}"))?;
    }

    let mut scale = Scale::new();
    let run_started = Instant::now();
    let mut report = TimingFile {
        label: args.label.clone(),
        target_rows: args.target_rows,
        flush_rows: args.flush_rows,
        batch_size: args.batch_size,
        probes: args.probes.clone(),
        checkpoints: Vec::new(),
    };

    let baseline = take_checkpoint(&client, &args, &mut scale, 0, 0.0).await?;
    report.checkpoints.push(baseline);
    write_report(&args.out, &report)?;

    while scale.loaded_rows < args.target_rows {
        let chunk = (args.target_rows - scale.loaded_rows).min(args.flush_rows);
        let started = Instant::now();
        load_chunk(&client, &mut scale, chunk, args.batch_size).await?;
        let load_seconds = started.elapsed().as_secs_f64();
        let checkpoint = take_checkpoint(&client, &args, &mut scale, chunk, load_seconds).await?;
        report.checkpoints.push(checkpoint);
        write_report(&args.out, &report)?;
        let done = scale.loaded_rows as f64;
        let fraction = done / args.target_rows as f64;
        if fraction > 0.0 {
            let elapsed = run_started.elapsed().as_secs_f64();
            let eta_min = elapsed * (1.0 - fraction) / fraction / 60.0;
            println!(
                "  progress {}/{} rows, {:.1} min elapsed, about {:.0} min left",
                scale.loaded_rows, args.target_rows, elapsed / 60.0, eta_min
            );
        }
    }

    print_report(&report);
    println!("wrote {}", args.out.display());
    Ok(())
}

fn parse_run_args(cli: impl Iterator<Item = String>) -> Result<Args> {
    let flags = parse_flags(cli)?;
    let flush_rows = parse_rows(&flag_or(&flags, "flush-rows", "100000"), "flush-rows")?;
    if flush_rows >= 1_000_000 {
        bail!("flush-rows must be less than 1000000");
    }
    let batch_size = parse_u64(&flag_or(&flags, "batch-size", "500"), "batch-size")?;
    if batch_size > 5_000 {
        bail!("batch-size must be at most 5000");
    }
    let probes = ProbeCounts {
        inserts: parse_u64(&flag_or(&flags, "inserts", "1000"), "inserts")?,
        txn_inserts: parse_u64(&flag_or(&flags, "txn-inserts", "25000"), "txn-inserts")?,
        indexed_inserts: parse_u64(
            &flag_or(&flags, "indexed-inserts", "25000"),
            "indexed-inserts",
        )?,
        selects: parse_u64(&flag_or(&flags, "selects", "100"), "selects")?,
        updates: parse_u64(&flag_or(&flags, "updates", "1000"), "updates")?,
    };
    let timeout_secs =
        parse_u64(&flag_or(&flags, "flush-timeout-secs", "1800"), "flush-timeout-secs")?;
    Ok(Args {
        url: flag(&flags, "url")?.to_string(),
        out: flag(&flags, "out")?.into(),
        data_dir: flag(&flags, "data-dir")?.into(),
        label: flag_or(&flags, "label", "shared-tier").to_string(),
        target_rows: parse_rows(&flag(&flags, "target-rows")?, "target-rows")?,
        flush_rows,
        batch_size,
        flush_timeout: Duration::from_secs(timeout_secs),
        probes,
    })
}

fn parse_flags(cli: impl Iterator<Item = String>) -> Result<BTreeMap<String, String>> {
    let mut flags = BTreeMap::new();
    let mut cli = cli.peekable();
    while let Some(arg) = cli.next() {
        let Some(name) = arg.strip_prefix("--") else {
            bail!("unexpected argument {arg}");
        };
        if name.is_empty() {
            bail!("missing flag name");
        }
        let value = cli.next().with_context(|| format!("missing value for --{name}"))?;
        flags.insert(name.to_string(), value);
    }
    if flags.is_empty() {
        bail!("{}", usage());
    }
    Ok(flags)
}

fn flag<'a>(flags: &'a BTreeMap<String, String>, name: &str) -> Result<&'a str> {
    flags.get(name).map(String::as_str).with_context(|| format!("missing --{name}"))
}

fn flag_or<'a>(flags: &'a BTreeMap<String, String>, name: &str, default: &'a str) -> &'a str {
    flags.get(name).map(String::as_str).unwrap_or(default)
}

fn parse_rows(text: &str, name: &str) -> Result<u64> {
    let compact: String = text.trim().chars().filter(|ch| *ch != '_').collect();
    let lower = compact.to_ascii_lowercase();
    if lower == "smoke" {
        return Ok(3_000);
    }
    let (number, factor) = if let Some(prefix) = lower.strip_suffix('m') {
        (prefix, 1_000_000u64)
    } else if let Some(prefix) = lower.strip_suffix('b') {
        (prefix, 1_000_000_000u64)
    } else {
        (lower.as_str(), 1u64)
    };
    if number.is_empty() || !number.chars().all(|ch| ch.is_ascii_digit()) {
        bail!("{name} '{text}' is not a number, smoke, 50m, 100m, 200m, 250m, or 1b");
    }
    let value: u64 = number.parse().with_context(|| format!("{name} {text}"))?;
    let rows = value.checked_mul(factor).with_context(|| format!("{name} overflows"))?;
    if rows == 0 {
        bail!("{name} must be greater than 0");
    }
    Ok(rows)
}

fn parse_u64(text: &str, name: &str) -> Result<u64> {
    let compact: String = text.chars().filter(|ch| *ch != '_').collect();
    let value: u64 =
        compact.parse().with_context(|| format!("{name} '{text}' is not an integer"))?;
    if value == 0 {
        bail!("{name} must be greater than 0");
    }
    Ok(value)
}

impl Scale {
    fn new() -> Self {
        Self {
            next_main: 1,
            next_idx: 1,
            main_rows: 0,
            idx_rows: 0,
            loaded_rows: 0,
            main_flushed: 0,
            main_dirty: false,
            idx_dirty: false,
        }
    }
}

async fn take_checkpoint(
    client: &tokio_postgres::Client,
    args: &Args,
    scale: &mut Scale,
    load_rows: u64,
    load_seconds: f64,
) -> Result<Checkpoint> {
    let rows_before_probes = scale.main_rows;
    let hot_rows = scale.main_rows - scale.main_flushed;
    let indexed_rows_before_probes = scale.idx_rows;
    println!(
        "checkpoint loaded={} rows={} hot={} indexed={}",
        scale.loaded_rows, rows_before_probes, hot_rows, indexed_rows_before_probes
    );
    if load_rows > 0 {
        println!("  load {load_rows} rows in {load_seconds:.3}s");
    }
    let live_key = if scale.main_rows > scale.main_flushed {
        Some(scale.next_main - 1)
    } else {
        None
    };
    let tests = run_probes(client, scale, &args.probes).await?;
    let flush = flush_scale(client, args, scale, live_key).await?;
    println!(
        "  flush {:8.3}s  parquet={}  {}",
        flush.seconds, flush.parquet_files, flush.message
    );
    Ok(Checkpoint {
        loaded_rows: scale.loaded_rows,
        rows_before_probes,
        hot_rows,
        indexed_rows_before_probes,
        load_rows,
        load_seconds,
        tests,
        flush_seconds: flush.seconds,
        flush_message: flush.message,
        parquet_files: flush.parquet_files,
    })
}

async fn load_chunk(
    client: &tokio_postgres::Client,
    scale: &mut Scale,
    rows: u64,
    batch: u64,
) -> Result<()> {
    let mut left = rows;
    let mut cursor = scale.next_main;
    let batches = rows.div_ceil(batch).max(1);
    let step = (batches / 10).max(1);
    let mut finished = 0u64;
    while left > 0 {
        let count = left.min(batch);
        let sql = workload::insert_batch(SCALE_TABLE, cursor, count);
        client
            .simple_query(&sql)
            .await
            .with_context(|| format!("bulk insert at a={cursor} rows={count}"))?;
        cursor += i64::try_from(count).context("bulk insert row count")?;
        left -= count;
        finished += 1;
        if batches >= 10 && finished % step == 0 {
            println!("    loaded {}/{} rows", rows - left, rows);
        }
    }
    scale.next_main = cursor;
    scale.main_rows += rows;
    scale.loaded_rows += rows;
    scale.main_dirty = true;
    Ok(())
}

async fn run_probes(
    client: &tokio_postgres::Client,
    scale: &mut Scale,
    probes: &ProbeCounts,
) -> Result<Vec<TestTiming>> {
    let mut tests = Vec::with_capacity(PHASE_IDS.len());
    let probe_from = scale.next_main;

    let name = phase_name("1", probes);
    let sql = workload::insert_script(SCALE_TABLE, scale.next_main, probes.inserts, false);
    tests.push(time_script(client, "1", name, sql).await?);
    scale.next_main += i64::try_from(probes.inserts).context("insert count")?;
    scale.main_rows += probes.inserts;
    scale.main_dirty = true;

    let name = phase_name("2", probes);
    let sql = workload::insert_script(SCALE_TABLE, scale.next_main, probes.txn_inserts, true);
    tests.push(time_script(client, "2", name, sql).await?);
    scale.next_main += i64::try_from(probes.txn_inserts).context("transaction insert count")?;
    scale.main_rows += probes.txn_inserts;
    scale.main_dirty = true;

    let indexed_from = scale.next_idx;
    let name = phase_name("3", probes);
    let sql = workload::insert_script(INDEX_TABLE, scale.next_idx, probes.indexed_inserts, true);
    tests.push(time_script(client, "3", name, sql).await?);
    scale.next_idx += i64::try_from(probes.indexed_inserts).context("indexed insert count")?;
    scale.idx_rows += probes.indexed_inserts;
    scale.idx_dirty = true;

    let probe_rows = u64::try_from(scale.next_main - probe_from).context("probe row count")?;
    let recent = probes.selects.min(probe_rows);
    let recent_start = scale.next_main - i64::try_from(recent).context("recent row count")?;
    let select_name = format!("{recent} SELECTs of the latest rows");
    let select_sql = workload::select_latest_script(SCALE_TABLE, recent_start, recent);
    tests.push(time_script(client, "4", select_name, select_sql).await?);

    let update_rows = probes.updates.min(probe_rows);
    let update_start = scale.next_main - i64::try_from(update_rows).context("update row count")?;
    let update_name = format!("{update_rows} UPDATEs of the latest rows");
    let update_sql = workload::update_latest_script(SCALE_TABLE, update_start, update_rows);
    tests.push(time_script(client, "8", update_name, update_sql).await?);

    let delete_name = format!("{probe_rows} DELETEs of the latest rows");
    let delete_sql = workload::delete_latest_script(SCALE_TABLE, probe_from, probe_rows);
    tests.push(time_script(client, "12", delete_name, delete_sql).await?);
    scale.main_rows -= probe_rows;

    let indexed_rows = u64::try_from(scale.next_idx - indexed_from).context("indexed row count")?;
    if indexed_rows > 0 {
        let cleanup = workload::delete_latest_script(INDEX_TABLE, indexed_from, indexed_rows);
        client
            .simple_query(&cleanup)
            .await
            .context("delete indexed probe rows")?;
        scale.idx_rows -= indexed_rows;
        scale.idx_dirty = true;
    }
    Ok(tests)
}

async fn time_script(
    client: &tokio_postgres::Client,
    id: &str,
    name: String,
    sql: String,
) -> Result<TestTiming> {
    let started = Instant::now();
    client.simple_query(&sql).await.with_context(|| format!("test {id} ({name})"))?;
    let seconds = started.elapsed().as_secs_f64();
    println!("  {id:>2} {name:<46} {seconds:8.3}s");
    Ok(TestTiming {
        id: id.to_string(),
        name,
        seconds,
    })
}

async fn flush_scale(
    client: &tokio_postgres::Client,
    args: &Args,
    scale: &mut Scale,
    live_key: Option<i64>,
) -> Result<pg::FlushReport> {
    let report = pg::flush_dirty(
        client,
        pg::TableFlush {
            dirty: scale.main_dirty,
            live_key,
        },
        pg::TableFlush {
            dirty: scale.idx_dirty,
            live_key: None,
        },
        &args.data_dir,
        args.flush_timeout,
    )
    .await?;
    if scale.main_dirty {
        scale.main_flushed = scale.main_rows;
        scale.main_dirty = false;
    }
    scale.idx_dirty = false;
    Ok(report)
}

fn phase_name(id: &str, probes: &ProbeCounts) -> String {
    match id {
        "1" => format!("{} INSERTs", probes.inserts),
        "2" => format!("{} INSERTs in a transaction", probes.txn_inserts),
        "3" => format!("{} INSERTs into an indexed table", probes.indexed_inserts),
        "4" => format!("{} SELECTs of the latest rows", probes.selects),
        "8" => format!("{} UPDATEs of the latest rows", probes.updates),
        "12" => "DELETEs of the latest rows".to_string(),
        other => other.to_string(),
    }
}

fn write_report(path: &Path, file: &TimingFile) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_string_pretty(file)?;
    fs::write(path, body + "\n").with_context(|| format!("write {}", path.display()))?;
    Ok(())
}

fn print_saved(path: &Path) -> Result<()> {
    let text = fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let file: TimingFile =
        serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))?;
    print_report(&file);
    Ok(())
}

fn print_report(file: &TimingFile) {
    println!();
    println!(
        "target={} flush_every={} batch={}",
        file.target_rows, file.flush_rows, file.batch_size
    );
    if let Some(first) = file.checkpoints.first() {
        for test in &first.tests {
            println!("  {:>2} {}", test.id, test.name);
        }
    }
    println!();
    println!(
        "{:>10} {:>10} {:>10} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8} {:>8}",
        "loaded", "rows", "hot", "files", "load_s", "flush_s", "t1", "t2", "t3", "t4", "t8", "t12"
    );
    for checkpoint in &file.checkpoints {
        println!(
            "{:10} {:10} {:10} {:8} {:8.3} {:8.3} {:8.3} {:8.3} {:8.3} {:8.3} {:8.3} {:8.3}",
            checkpoint.loaded_rows,
            checkpoint.rows_before_probes,
            checkpoint.hot_rows,
            checkpoint.parquet_files,
            checkpoint.load_seconds,
            checkpoint.flush_seconds,
            test_seconds(checkpoint, "1"),
            test_seconds(checkpoint, "2"),
            test_seconds(checkpoint, "3"),
            test_seconds(checkpoint, "4"),
            test_seconds(checkpoint, "8"),
            test_seconds(checkpoint, "12"),
        );
    }
    print_change(file);
    println!();
}

fn print_change(file: &TimingFile) {
    let (Some(first), Some(last)) = (file.checkpoints.first(), file.checkpoints.last()) else {
        return;
    };
    if file.checkpoints.len() < 2 {
        return;
    }
    println!();
    println!(
        "change from {} rows to {} rows, last/first",
        first.rows_before_probes, last.rows_before_probes
    );
    if let Some(loaded) = file.checkpoints.iter().find(|checkpoint| checkpoint.loaded_rows > 0) {
        println!(
            "from the first loaded checkpoint ({} rows) to the last ({} rows)",
            loaded.rows_before_probes, last.rows_before_probes
        );
        for id in ["1", "2", "4", "8", "12"] {
            let start = test_seconds(loaded, id);
            let end = test_seconds(last, id);
            let ratio = if start > 0.0 {
                format!("{:.2}x", end / start)
            } else {
                "—".to_string()
            };
            println!("  {id:>2} {start:8.3}s -> {end:8.3}s  {ratio:>8}");
        }
    }
    for id in PHASE_IDS {
        let start = test_seconds(first, id);
        let end = test_seconds(last, id);
        let ratio = if start > 0.0 {
            format!("{:.2}x", end / start)
        } else {
            "—".to_string()
        };
        println!("  {id:>2} {start:8.3}s -> {end:8.3}s  {ratio:>8}");
    }
}

fn test_seconds(checkpoint: &Checkpoint, id: &str) -> f64 {
    checkpoint
        .tests
        .iter()
        .find(|test| test.id == id)
        .map(|test| test.seconds)
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_presets_cover_the_planned_targets() {
        assert_eq!(parse_rows("smoke", "target-rows").unwrap(), 3_000);
        assert_eq!(parse_rows("50m", "target-rows").unwrap(), 50_000_000);
        assert_eq!(parse_rows("100m", "target-rows").unwrap(), 100_000_000);
        assert_eq!(parse_rows("200m", "target-rows").unwrap(), 200_000_000);
        assert_eq!(parse_rows("250m", "target-rows").unwrap(), 250_000_000);
        assert_eq!(parse_rows("1b", "target-rows").unwrap(), 1_000_000_000);
        assert_eq!(parse_rows("100_000", "flush-rows").unwrap(), 100_000);
        assert!(parse_rows("0", "target-rows").is_err());
        assert!(parse_rows("soon", "target-rows").is_err());
    }
}
