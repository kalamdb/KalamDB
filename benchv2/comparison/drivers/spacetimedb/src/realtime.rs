use std::collections::HashSet;
use std::env;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context};
use comparison_common::message_data;
use serde_json::{json, Value};
use spacetimedb_sdk::{DbContext, Event, Table};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout, timeout_at, Instant as Deadline};

use super::module_bindings::{Message, MessageTableAccess, SubscriptionHandle};
use super::{connect_one, dispatch_insert, DbConnection};

const TIMEOUT: Duration = Duration::from_secs(15);
const DRAIN: Duration = Duration::from_millis(250);

enum Notice {
    History(usize, Vec<Message>, Instant, Instant),
    Insert(usize, Message, Instant, Instant),
    Failed(String),
}

fn setting(name: &str, default: usize, min: usize, max: usize) -> anyhow::Result<usize> {
    let value = match env::var(name) {
        Ok(raw) => {
            ensure!(raw.bytes().all(|byte| byte.is_ascii_digit()), "invalid {name}");
            raw.parse::<usize>().with_context(|| format!("invalid {name}"))?
        },
        Err(env::VarError::NotPresent) => default,
        Err(error) => return Err(error).with_context(|| format!("invalid {name}")),
    };
    ensure!((min..=max).contains(&value), "{name} must be in {min}..={max}");
    Ok(value)
}

fn verify_row(row: &Message) -> anyhow::Result<()> {
    ensure!(
        row.owner == "user1" && row.room == "room0" && row.data == message_data(row.id),
        "wrong subscription payload: {row:?}"
    );
    Ok(())
}

fn subscribe(
    base: &str,
    index: usize,
    notices: mpsc::UnboundedSender<Notice>,
) -> anyhow::Result<(DbConnection, SubscriptionHandle)> {
    let connection = connect_one(base)?;
    let connected = Instant::now();
    let inserts = notices.clone();
    connection.db.message().on_insert(move |ctx, row| {
        if !matches!(&ctx.event, Event::SubscribeApplied) {
            let received = Instant::now();
            // The SDK updates the local table before invoking the insert callback.
            let cached = ctx.db.message().id().find(&row.id);
            if cached.as_ref() != Some(row) {
                let _ = inserts.send(Notice::Failed(format!(
                    "missing or incorrect cache entry for {}",
                    row.id
                )));
                return;
            }
            let _ = inserts.send(Notice::Insert(index, row.clone(), received, Instant::now()));
        }
    });
    let errors = notices.clone();
    let subscription = connection
        .subscription_builder()
        .on_applied(move |ctx| {
            let rows = Table::iter(&ctx.db.message()).collect();
            let _ = notices.send(Notice::History(index, rows, connected, Instant::now()));
        })
        .on_error(move |_ctx, error| {
            let _ = errors.send(Notice::Failed(format!("subscriber {index}: {error:?}")));
        })
        .subscribe("SELECT * FROM message WHERE room = 'room0'");
    Ok((connection, subscription))
}

fn summary(samples: &mut [Duration]) -> Value {
    if samples.is_empty() {
        return Value::Null;
    }
    samples.sort_unstable();
    let percentile =
        |p: f64| samples[(samples.len() as f64 * p).floor() as usize].as_secs_f64() * 1000.0;
    json!({ "count": samples.len(), "p50_ms": percentile(0.50), "p95_ms": percentile(0.95) })
}

pub(super) async fn run(base: &str) -> anyhow::Result<()> {
    let history = setting("REALTIME_HISTORY", 20, 0, 499)?;
    let messages = setting("REALTIME_MESSAGES", 100, 1, 500 - history)?;
    let subscribers = setting("REALTIME_SUBSCRIBERS", 16, 1, 128)?;
    let interval = Duration::from_millis(setting("REALTIME_INTERVAL_MS", 50, 0, 60_000)? as u64);
    let expected = messages * subscribers;
    let mut connection_latencies = Vec::with_capacity(subscribers);
    let mut after_connect = Vec::with_capacity(subscribers);
    let mut write_start_span = None;
    let mut first_delivery = None;
    let mut fanout = vec![None::<(Instant, Instant)>; messages];
    let mut cache_latencies = Vec::with_capacity(expected);
    let mut cached_rows = 0;
    let mut delivery_time = Duration::ZERO;
    let mut cache_time = Duration::ZERO;
    let mut history_latencies = Vec::with_capacity(subscribers);
    let mut write_latencies = Vec::with_capacity(messages);
    let mut deliveries = Vec::with_capacity(expected);
    let mut duplicates = 0;

    println!(
        "{}",
        json!({
            "workload": "realtime-v2", "system": "spacetimedb", "history": history,
            "messages": messages, "subscribers": subscribers, "interval_ms": interval.as_millis() as u64,
            "delivery_timeout_ms": TIMEOUT.as_millis() as u64, "drain_ms": DRAIN.as_millis() as u64,
        })
    );

    let result = async {
        let writer_base = base.to_owned();
        let opening = tokio::task::spawn_blocking(move || connect_one(&writer_base));
        let writer = timeout(TIMEOUT, opening)
            .await
            .context("writer setup timed out")?
            .context("writer setup task failed")??;
        timeout(TIMEOUT, async {
            for sequence in 0..history {
                dispatch_insert(&writer, sequence as i64)?.await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("history seed timed out")??;

        let (notices, mut receiver) = mpsc::unbounded_channel();
        let mut connecting = JoinSet::new();
        let mut opened = Vec::with_capacity(subscribers);
        for index in 0..subscribers {
            let subscriber_base = base.to_owned();
            let notices = notices.clone();
            opened.push(Instant::now());
            connecting.spawn_blocking(move || subscribe(&subscriber_base, index, notices));
        }
        drop(notices);

        let history_deadline = Deadline::now() + TIMEOUT;
        let mut connections = Vec::with_capacity(subscribers);
        while let Some(connection) = timeout_at(history_deadline, connecting.join_next())
            .await
            .context("subscriber connection timed out")?
        {
            connections.push(connection??);
        }
        let mut initialized = vec![false; subscribers];
        for _ in 0..subscribers {
            let notice = timeout_at(history_deadline, receiver.recv())
                .await
                .context("initial history timed out")?
                .context("subscriber channel closed")?;
            match notice {
                Notice::History(index, rows, connected, received) => {
                    ensure!(
                        !initialized[index] && rows.len() == history,
                        "wrong initial history for subscriber {index}"
                    );
                    let mut keys = HashSet::new();
                    for row in &rows {
                        verify_row(row)?;
                        ensure!(
                            (0..history as i64).contains(&row.id) && keys.insert(row.id),
                            "wrong history row {row:?}"
                        );
                    }
                    initialized[index] = true;
                    connection_latencies.push(connected.duration_since(opened[index]));
                    history_latencies.push(received.duration_since(opened[index]));
                    after_connect.push(received.duration_since(connected));
                },
                Notice::Failed(error) => bail!("{error}"),
                Notice::Insert(..) => bail!("received a live insert before the write phase"),
            }
        }

        let mut started = Vec::with_capacity(messages);
        let mut writes = JoinSet::new();
        for offset in 0..messages {
            if offset > 0 && !interval.is_zero() {
                sleep(interval).await;
            }
            let sent = Instant::now();
            started.push(sent);
            let ack = dispatch_insert(&writer, (history + offset) as i64)?;
            writes.spawn(async move {
                ack.await?;
                Ok::<_, anyhow::Error>(sent.elapsed())
            });
        }
        write_start_span = Some(started[messages - 1].duration_since(started[0]));
        let delivery_deadline = Deadline::now() + TIMEOUT;
        let mut delivered = vec![vec![false; messages]; subscribers];
        let mut drain_deadline = None;
        let read_deliveries = async {
            loop {
                if deliveries.len() == expected && drain_deadline.is_none() {
                    drain_deadline = Some(Deadline::now() + DRAIN);
                }
                match timeout_at(drain_deadline.unwrap_or(delivery_deadline), receiver.recv()).await
                {
                    Err(_) => break,
                    Ok(Some(Notice::Insert(index, row, received, cached))) => {
                        verify_row(&row)?;
                        ensure!(
                            (history as i64..(history + messages) as i64).contains(&row.id),
                            "unexpected live message {row:?}"
                        );
                        let offset = row.id as usize - history;
                        if delivered[index][offset] {
                            duplicates += 1;
                        } else {
                            delivered[index][offset] = true;
                            let (first, last) = fanout[offset].get_or_insert((received, received));
                            *first = (*first).min(received);
                            *last = (*last).max(received);
                            let elapsed = received.duration_since(started[0]);
                            first_delivery =
                                Some(first_delivery.map_or(elapsed, |t: Duration| t.min(elapsed)));
                            delivery_time = delivery_time.max(received.duration_since(started[0]));
                            cache_time = cache_time.max(cached.duration_since(started[0]));
                            cache_latencies.push(cached.duration_since(started[offset]));
                            deliveries.push(
                                received
                                    .checked_duration_since(started[offset])
                                    .context("received a message before it was sent")?,
                            );
                        }
                    },
                    Ok(Some(Notice::Failed(error))) => bail!("{error}"),
                    Ok(Some(Notice::History(..))) => bail!("unexpected second snapshot"),
                    Ok(None) => bail!("subscriber channel closed"),
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let read_acknowledgments = async {
            while let Some(write) = timeout_at(delivery_deadline, writes.join_next())
                .await
                .context("write acknowledgments timed out")?
            {
                write_latencies.push(write??);
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::try_join!(read_deliveries, read_acknowledgments)?;
        ensure!(
            connections.iter().all(|(connection, _)| connection.is_active()),
            "subscriber disconnected"
        );
        for (connection, _subscription) in connections {
            let table = connection.db.message();
            let total = history + messages;
            ensure!(table.count() == total as u64, "wrong final cache size");
            for id in 0..total as i64 {
                let row = table.id().find(&id).context("missing cached row")?;
                verify_row(&row)?;
                cached_rows += 1;
            }
            let _ = connection.disconnect();
        }
        let _ = writer.disconnect();
        ensure!(
            deliveries.len() == expected && duplicates == 0,
            "realtime delivery counts failed verification"
        );
        Ok::<_, anyhow::Error>(())
    }
    .await;

    let mut spans: Vec<_> = fanout
        .into_iter()
        .flatten()
        .map(|(first, last)| last.duration_since(first))
        .collect();
    println!(
        "{}",
        json!({
            "after_connect_latency": summary(&mut after_connect),
            "write_start_span_ms": write_start_span.map(|d| d.as_secs_f64() * 1000.0),
            "first_delivery_ms": first_delivery.map(|d| d.as_secs_f64() * 1000.0),
            "fanout_span": summary(&mut spans),
            "connection_latency": summary(&mut connection_latencies),
            "cache_latency": summary(&mut cache_latencies),
            "cached": cache_latencies.len(),
            "cached_rows": cached_rows,
            "delivery_ms": (!delivery_time.is_zero()).then_some(delivery_time.as_secs_f64() * 1000.0),
            "cache_ms": (!cache_time.is_zero()).then_some(cache_time.as_secs_f64() * 1000.0),
            "deliveries_per_second": (!delivery_time.is_zero()).then(|| deliveries.len() as f64 / delivery_time.as_secs_f64()),
            "cached_per_second": (!cache_time.is_zero()).then(|| cache_latencies.len() as f64 / cache_time.as_secs_f64()),
            "history_latency": summary(&mut history_latencies),
            "write_ack_latency": summary(&mut write_latencies),
            "delivery_latency": summary(&mut deliveries),
            "expected": expected, "received": deliveries.len(), "missed": expected - deliveries.len(),
            "duplicates": duplicates,
        })
    );
    result?;
    println!("verified=true");
    Ok(())
}
