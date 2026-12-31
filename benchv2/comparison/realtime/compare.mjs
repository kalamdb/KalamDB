import assert from "node:assert/strict";
import { readFileSync } from "node:fs";

const files = process.argv.slice(2);
assert.ok(files.length, "provide at least one realtime-v2 log");

function load(file) {
  const lines = readFileSync(file, "utf8").trimEnd().split(/\r?\n/);
  assert.ok(lines.at(-1).startsWith("# finished=") && lines.at(-2) === "verified=true",
    `incomplete or unverified run: ${file}`);
  const [config, metrics] = lines.filter(line => line.startsWith("{")).map(line => JSON.parse(line));
  const { system, subscribers, messages, history, workload } = config;
  assert.equal(workload, "realtime-v2");
  const expected = messages * subscribers;
  for (const count of [metrics.expected, metrics.received, metrics.cached,
    metrics.delivery_latency.count, metrics.cache_latency.count]) assert.equal(count, expected);
  assert.equal(metrics.cached_rows, expected + history * subscribers);
  assert.equal(metrics.duplicates, 0);
  assert.equal(metrics.missed, 0);
  assert.equal(metrics.connection_latency.count, subscribers);
  assert.equal(metrics.history_latency.count, subscribers);
  assert.equal(metrics.write_ack_latency.count, messages);
  const label = metrics.writer_transport === "http2" ? `${system} (HTTP/2)` : system;
  return { system: label, config, metrics };
}

const runs = files.map(load);
const settings = runs[0].config;
for (const { config } of runs) {
  // Rust and Node serialize object keys in different orders.
  assert.deepEqual({ ...config, system: undefined }, { ...settings, system: undefined },
    "cannot compare different workload settings");
}

const pair = sample => `${sample.p50_ms.toFixed(3)} / ${sample.p95_ms.toFixed(3)}`;
const row = cells => console.log(`| ${cells.join(" | ")} |`);
console.log(`\n${settings.subscribers} subscribers, ${settings.history} history rows each, ` +
  `${settings.messages} inserts, ${settings.interval_ms} ms interval. Latencies in ms (p50 / p95).\n`);
row(["System", "Connect", "History ready", "Write ack", "Delivered", "Cached"]);
row(["---", "---:", "---:", "---:", "---:", "---:"]);
for (const { system, metrics: m } of runs) {
  row([system, pair(m.connection_latency), pair(m.history_latency), pair(m.write_ack_latency),
    pair(m.delivery_latency), pair(m.cache_latency)]);
}
console.log("");
row(["System", "Expected", "Delivered", "Cached", "Final rows", "Delivery ms", "Cache ms", "Delivered/s", "Cached/s"]);
row(["---", "---:", "---:", "---:", "---:", "---:", "---:", "---:", "---:"]);
for (const { system, metrics: m } of runs) {
  row([system, m.expected, m.received, m.cached, m.cached_rows, m.delivery_ms.toFixed(2),
    m.cache_ms.toFixed(2), m.deliveries_per_second.toFixed(1), m.cached_per_second.toFixed(1)]);
}

// Older realtime-v2 logs predate the phase measurements.
if (runs.every(({ metrics }) => metrics.fanout_span && metrics.after_connect_latency)) {
  console.log("");
  row(["System", "After connect p50 / p95", "Write start span", "First delivery", "Fanout span p50 / p95"]);
  row(["---", "---:", "---:", "---:", "---:"]);
  for (const { system, metrics: m } of runs) {
    row([system, pair(m.after_connect_latency), m.write_start_span_ms.toFixed(3),
      m.first_delivery_ms.toFixed(3), pair(m.fanout_span)]);
  }
}

const staged = runs.filter(({ metrics }) => metrics.registration_latency);
if (staged.length) {
  console.log("");
  row(["System", "Open to auth p50 / p95", "Subscribe to ack p50 / p95",
    "Ack to history p50 / p95", "Live frames"]);
  row(["---", "---:", "---:", "---:", "---:"]);
  for (const { system, metrics: m } of staged) {
    for (const sample of [m.socket_auth_latency, m.registration_latency, m.initial_batch_latency]) {
      assert.equal(sample.count, settings.subscribers);
    }
    row([system, pair(m.socket_auth_latency), pair(m.registration_latency),
      pair(m.initial_batch_latency), m.change_frames]);
  }
}

const native = runs.filter(({ metrics }) => metrics.transport);
if (native.length) {
  console.log("");
  row(["System", "HTTP", "SQL requests", "SQL connections", "Peak concurrent SQL",
    "WebSockets", "Replay probes", "Probe connections", "Live insert events"]);
  row(["---", "---:", "---:", "---:", "---:", "---:", "---:", "---:", "---:"]);
  for (const { system, metrics: m } of native) {
    const t = m.transport;
    assert.equal(t.websockets, settings.subscribers);
    assert.equal(t.sql, 2 + settings.history + settings.messages);
    if (t.http === "2") assert.equal(t.sql_connections, 1);
    assert.ok(m.change_frames > 0 && m.change_frames <= m.received);
    row([system, t.http, t.sql, t.sql_connections, t.max_parallel_sql,
      t.websockets, t.capabilities ?? "n/a", t.capability_connections ?? "n/a", m.change_frames]);
  }
}

const diagnostics = native.filter(({ metrics }) => metrics.transport.phases);
if (diagnostics.length) {
  console.log("\nTLS proxy timings in ms (p50 / p95). Socket bytes are independent of Dart row validation.\n");
  row(["System", "TCP accept to upgrade request", "Upgrade to first server bytes",
    "Upgrade to first client data", "Client data to reply", "SQL to first socket bytes",
    "SQL to all sockets", "SQL to response headers"]);
  row(["---", "---:", "---:", "---:", "---:", "---:", "---:", "---:"]);
  for (const { system, metrics: m } of diagnostics) {
    const p = m.transport.phases;
    const timing = (sample, count) => sample?.count === count ? pair(sample) : "n/a";
    row([system, timing(p.accept_to_upgrade, settings.subscribers),
      timing(p.upgrade_to_first_bytes, settings.subscribers),
      timing(p.upgrade_to_client_data, settings.subscribers),
      timing(p.client_data_to_reply, settings.subscribers),
      timing(p.sql_to_first_socket, settings.messages), timing(p.sql_to_all_sockets, settings.messages),
      timing(p.sql_to_response_headers, settings.messages)]);
  }
}
