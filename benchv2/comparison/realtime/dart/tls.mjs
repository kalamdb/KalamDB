// A local TLS terminator for the real SDK. Both frontend protocols use the
// same HTTP/2 upstream. WebSocket upgrades are passed through byte for byte.
import { readFileSync, writeFileSync } from "node:fs";
import { createSecureServer, connect } from "node:http2";
import { createServer } from "node:https";
import { createConnection } from "node:net";

const [originPort, mode] = process.argv.slice(2);
const tls = { key: readFileSync("server.key"), cert: readFileSync("server.pem") };
const edge = mode === "http1" ? createServer({ ...tls, ALPNProtocols: ["http/1.1"] })
  : createSecureServer({ ...tls, allowHTTP1: true });
const upstream = connect(`http://127.0.0.1:${originPort}`);
const connections = new Set();
const versions = new Set();
let sql = 0, websockets = 0, active = 0, concurrent = 0;

// The first acknowledged subscription on a legacy server needs discovery.
// Count these connections separately from the SQL writer and its pool.
const probes = new Set();
let capabilities = 0;
const accepts = new Map();
const phases = {};
const measure = (key, start) => (phases[key] ??= []).push(performance.now() - start);
// With 50 ms spacing the driver sends exactly one insert per interval.
// Socket data times are diagnostics only. Dart checks actual rows and IDs.
// Discard ambiguous timings if two writes overlap or fan-out is incomplete.
const paced = Number(process.env.REALTIME_INTERVAL_MS ?? 50) === 50;
let overlap = false;
let write;
edge.on("connection", socket => {
  const port = socket.remotePort;
  accepts.set(port, performance.now());
  socket.once("close", () => accepts.delete(port));
});
function diagnostics() {
  return Object.fromEntries(Object.entries(phases).map(([key, values]) => {
    values.sort((a, b) => a - b);
    const quantile = q => Number(values[Math.floor(values.length * q)].toFixed(3));
    return [key, { count: values.length, p50_ms: quantile(.5), p95_ms: quantile(.95) }];
  }));
}

edge.on("request", (req, res) => {
  if (req.url === "/_bench") {
    if (overlap || write?.pending) {
      delete phases.sql_to_first_socket;
      delete phases.sql_to_all_sockets;
    }
    res.end(JSON.stringify({
      sql, websockets, http: [...versions].join(","),
      sql_connections: connections.size, max_parallel_sql: concurrent,
      capabilities, capability_connections: probes.size, phases: diagnostics(),
    }));
    return;
  }
  const query = req.url === "/v1/api/sql";
  const connection = req.httpVersionMajor === 2 ? req.stream.session : req.socket;
  if (req.url === "/v1/api/capabilities") {
    probes.add(connection);
    capabilities++;
  }
  if (query) {
    connections.add(connection);
    versions.add(req.httpVersionMajor === 2 ? "2" : "1.1");
    sql++;
    concurrent = Math.max(concurrent, ++active);
    res.on("finish", () => active--);
  }
  const started = performance.now();
  const live = query && paced && websockets > 0;
  if (live) {
    if (active > 1 || write?.pending) overlap = true;
    write = { started, pending: websockets };
  }
  const headers = { ":method": req.method, ":path": req.url };
  for (const name of ["authorization", "content-type", "accept", "content-length"]) {
    if (req.headers[name]) headers[name] = req.headers[name];
  }
  const stream = upstream.request(headers);
  stream.on("error", () => res.destroy());
  stream.on("response", reply => {
    if (live) measure("sql_to_response_headers", started);
    res.writeHead(reply[":status"], { "content-type": reply["content-type"] || "application/json" });
    stream.pipe(res);
  });
  req.pipe(stream);
});
edge.on("upgrade", (req, socket, head) => {
  websockets++;
  const upgrade = performance.now();
  const accepted = accepts.get(socket.remotePort);
  if (accepted != null) measure("accept_to_upgrade", accepted);

  const backend = createConnection(Number(originPort), "127.0.0.1");
  backend.once("data", () => measure("upgrade_to_first_bytes", upgrade));
  socket.once("data", () => {
    const subscribe = performance.now();
    measure("upgrade_to_client_data", upgrade);
    backend.once("data", () => measure("client_data_to_reply", subscribe));
  });
  if (paced) {
    let last;
    backend.on("data", () => {
      if (!write || last === write) return;
      last = write;
      if (write.pending === websockets) measure("sql_to_first_socket", write.started);
      if (--write.pending === 0) measure("sql_to_all_sockets", write.started);
    });
  }
  backend.on("error", () => socket.destroy());
  socket.on("error", () => backend.destroy());
  socket.on("close", () => backend.destroy());
  backend.on("close", () => socket.destroy());
  backend.write(`GET ${req.url} HTTP/1.1\r\n`);
  for (let i = 0; i < req.rawHeaders.length; i += 2) {
    backend.write(`${req.rawHeaders[i]}: ${req.rawHeaders[i+1]}\r\n`);
  }
  backend.write("\r\n");
  if (head.length) backend.write(head);
  socket.pipe(backend).pipe(socket);
});
edge.listen(0, "127.0.0.1", () => writeFileSync("port", String(edge.address().port)));
