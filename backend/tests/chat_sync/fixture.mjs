// Standalone release check. Only starts and tests a fresh loopback KalamDB.
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { gunzipSync } from 'node:zlib';
import { once } from 'node:events';

const binary = process.argv[2];
if (!binary) throw Error('Usage: node backend/tests/chat_sync/check.mjs <path-to-kalamdb-server>');
const scratch = await mkdtemp(join(tmpdir(), 'masky-kalam-'));
const portPicker = createServer().listen(0, '127.0.0.1');
await once(portPicker, 'listening');
const port = portPicker.address().port;
const api = 'http://127.0.0.1:' + port;
portPicker.close();
const password = 'Local-' + randomBytes(20).toString('hex');
// Synthetic accounts on a private loopback server share a single source IP.
const loadSettings =
  ['--progress', '--load', '--reconnect', '--storage-sync', '--join'].includes(process.argv[3])
    ? `
[auth.local]
bcrypt_cost = 4
[rate_limit]
max_auth_requests_per_ip_per_sec = 3000
max_connections_per_ip = 3000
max_requests_per_ip_per_sec = 10000
max_queries_per_sec = 5000
${process.argv[3] === '--join' ? 'max_subscriptions_per_user = 12' : ''}
`
    : '';
await writeFile(
  join(scratch, 'server.toml'),
  `[server]
host = "127.0.0.1"
port = ${port}
workers = 3
[storage]
data_path = "./data"
[postgres_wire]
enabled = false
[limits]
[performance]
[logging]
logs_path = "./logs"
${process.argv[3] === '--progress' ? '[security.sync_only]\nmasky = ["shared_conversation_users"]' : ''}
[security.server_write_only]
masky = ["test_user", "test_stream"]
[security.cors]
allowed_origins = ["${api}"]
${loadSettings}
`,
);
const secret = randomBytes(48).toString('hex');
let server;
let exited;
function launch() {
  server = spawn(resolve(binary), ['server.toml'], {
    cwd: scratch,
    stdio: 'ignore',
    env: {
      PATH: process.env.PATH,
      HOME: scratch,
      KALAMDB_ROOT_PASSWORD: password,
      KALAMDB_JWT_SECRET: secret,
    },
  });
  exited = once(server, 'exit').catch(() => null);
}
launch();
const tokens = new Map();
const sockets = new Set();
const debug = (...args) => {
  if (process.env.PROBE_DEBUG) console.log(...args);
};

async function post(endpoint, payload, user) {
  const headers = { 'content-type': 'application/json' };
  if (user) headers.authorization = 'Bearer ' + tokens.get(user);
  const response = await fetch(api + '/v1/api/' + endpoint, {
    method: 'POST',
    headers,
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(8000),
  });
  return response.json();
}
async function login(user) {
  const result = await post('auth/login', { user, password });
  if (!result.access_token) throw Error('Login failed for ' + user);
  tokens.set(user, result.access_token);
}
async function sql(query, user = 'root') {
  const result = await post('sql', { sql: query }, user);
  if (result.status !== 'success')
    throw Error(JSON.stringify(result.error ?? result).replaceAll(password, '***'));
  return result.results?.[0];
}
async function waitFor(condition, label, ms = 4000) {
  const until = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > until) throw Error('Timed out: ' + label);
    await sleep(25);
  }
}
async function connect(user, consume) {
  const socket = new WebSocket(api.replace('http:', 'ws:') + '/v1/ws');
  sockets.add(socket);
  const events = [];
  const send = (msg) => socket.send(JSON.stringify(msg));
  socket.onopen = () =>
    send({
      type: 'authenticate',
      method: 'jwt',
      token: tokens.get(user),
      protocol: { serialization: 'json', compression: 'gzip' },
    });
  socket.binaryType = 'arraybuffer';
  socket.onerror = () => events.push({ type: 'socket_error' });
  socket.onmessage = ({ data }) => {
    try {
      if (typeof data !== 'string')
        data = new TextDecoder().decode(new Uint8Array(data)[0] === 31 ? gunzipSync(data) : data);
      if (!data.startsWith('{')) {
        debug('other frame', data.slice(0, 60));
        return;
      }
      const event = JSON.parse(data);
      if (consume?.(event)) return;
      events.push(event);
      if (event.subscription_id) debug(user, data);
    } catch {
      events.push({ type: 'invalid_frame' });
      socket.close();
    }
  };
  socket.onclose = () => {
    events.push({ type: 'closed' });
    sockets.delete(socket);
  };
  await waitFor(() => events.some((e) => e.type === 'auth_success' && e.role === 'user'), 'user auth');
  return { events, send, socket };
}
async function subscribe(client, id, query, options = {}) {
  client.send({ type: 'subscribe', subscription: { id, sql: query, options } });
  const feed = () => client.events.filter((e) => e.subscription_id === id);
  await waitFor(() => feed().some((e) => ['subscription_ack', 'error'].includes(e.type)), id);
  if (!feed().some((e) => e.type === 'error')) {
    await waitFor(() => feed().some((e) => e.type === 'initial_data_batch'), id + ' initial data');
  }
  return feed;
}
async function addUser(name) {
  if (!/^[a-z][a-z0-9_]*$/.test(name)) throw Error('Invalid fixture user');
  await sql(`CREATE USER '${name}' WITH PASSWORD '${password}' ROLE user`);
  await login(name);
}
async function seed() {
  await login('root');
  await sql('CREATE SCHEMA masky');
  for (const name of ['alice', 'bob', 'cora', 'dana']) {
    await addUser(name);
  }
  await sql(`CREATE TABLE masky.shared_conversation_users (
    user_id TEXT, conversation_id TEXT, member_role TEXT NOT NULL,
    PRIMARY KEY (user_id, conversation_id)) WITH (TYPE='SHARED')`);
  await sql(`CREATE TABLE masky.shared_conversations (
    conversation_id TEXT PRIMARY KEY, title TEXT, latest_message_id TEXT,
    preview TEXT, message_revision BIGINT, members_revision BIGINT) WITH (TYPE='SHARED')`);
  await sql(`CREATE TABLE masky.shared_messages (
    message_id TEXT PRIMARY KEY, conversation_id TEXT NOT NULL, body TEXT,
    message_revision BIGINT) WITH (TYPE='SHARED')`);
  for (const table of ['shared_conversations', 'shared_messages', 'shared_conversation_users']) {
    await sql(`CREATE POLICY read_${table} ON masky.${table} FOR SELECT TO user
      USING (conversation_id IN (SELECT conversation_id FROM masky.shared_conversation_users WHERE user_id = CURRENT_USER))`);
  }
  await sql(`INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role)
    VALUES ('alice','direct','member'), ('alice','group1','admin'), ('bob','direct','member'),
    ('bob','group1','member'), ('cora','group1','member'), ('dana','other','admin')`);
  for (const id of ['direct', 'group1', 'other']) {
    await sql(`INSERT INTO masky.shared_conversations (conversation_id,title,latest_message_id,preview,message_revision,members_revision)
      VALUES ('${id}','${id}','${id}1','seed-${id}',1,1)`);
    await sql(`INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision)
      VALUES ('${id}1','${id}','seed-${id}',1)`);
  }
}
const inbox = 'SELECT * FROM masky.shared_conversations';
const thread = "SELECT * FROM masky.shared_messages WHERE conversation_id = 'group1'";
async function publish(id, n) {
  await sql(`INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision)
    VALUES ('${id}${n}','${id}','body-${id}-${n}',${n})`);
  await sql(`UPDATE masky.shared_conversations SET latest_message_id='${id}${n}',
    preview='body-${id}-${n}', message_revision=${n} WHERE conversation_id='${id}'`);
}

async function ready() {
  for (let i = 0; i < 300; i++) {
    if (!server.pid || server.exitCode !== null || server.signalCode !== null)
      throw Error('Server exited during startup. Check your binary and configuration.');
    if (await fetch(api + '/v1/api/healthcheck').then((r) => r.ok).catch(() => false)) return;
    await sleep(100);
  }
  throw Error('Server failed health check');
}

async function stop() {
  for (const socket of sockets) socket.close();
  const child = server;
  if (child.exitCode === null && child.signalCode === null) child.kill('SIGTERM');
  const force = setTimeout(() => child.kill('SIGKILL'), 15000);
  await exited;
  clearTimeout(force);
}

async function restart() {
  await stop();
  if (server.signalCode === 'SIGKILL') throw Error('Graceful restart timed out');
  launch();
  await ready();
  for (const user of tokens.keys()) await login(user);
}

export async function isolated(verify) {
  try {
    await ready();
    await seed();
    await verify({ api, scratch, token: tokens.get('alice'), pid: server.pid, restart });
    if ([...sockets].some((s) => s.readyState === WebSocket.CONNECTING))
      throw Error('Subscription startup unfinished');
  } finally {
    await stop();
    await rm(scratch, { recursive: true, force: true });
  }
}
export { sql, post, waitFor, connect, subscribe, inbox, thread, publish, addUser };
