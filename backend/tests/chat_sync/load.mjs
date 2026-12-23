// Single-host diagnostic for an isolated server. Only churn changes the roster after attach.
import { execFileSync } from 'node:child_process';
import { setTimeout as sleep } from 'node:timers/promises';

const [count, groups, samples] = process.argv.slice(4, 7).map(Number);
if (
  process.argv[3] !== '--load' ||
  ![count, groups, samples].every(Number.isSafeInteger) ||
  count < 8 ||
  count > 1024 ||
  groups < 2 ||
  groups > 96 ||
  samples < 10 ||
  samples > 200
)
  throw Error('Use --load 256 16 50 [index]');
const command = process.env.KALAMDB_LOAD_SYNC === '1' ? 'sync' : 'subscribe';
const indexed = process.argv[7] === 'index';
const unrelated = Number(process.argv[8] ?? 0);
const selected = process.argv[9] ?? 'wide';
if (
  !Number.isSafeInteger(unrelated) ||
  unrelated < 0 ||
  unrelated > 25000 ||
  !['wide', 'narrow'].includes(selected)
)
  throw Error('Invalid extra rows or open room');
const mode = process.argv[10] ?? 'serial';
if (
  !['serial', 'burst', 'churn', 'rooms', 'slow'].includes(mode) ||
  !['index', 'pk'].includes(process.argv[7] ?? 'pk')
)
  throw Error('Invalid trial mode or index');
const people = Array.from({ length: count }, (_, i) => 'tester' + i);
const common = ['wide', 'idle', ...Array.from({ length: groups - 2 }, (_, i) => 'room' + i)];
const rows = (i) => (i < 4 ? [...common, 'narrow'] : common);
// Exercise many simultaneous open rooms, with disjoint sets of active readers.
if (mode === 'rooms' && count % groups !== 0) throw Error('Use an even distribution of readers per room');
const { addUser, connect, inbox, isolated, sql, subscribe, waitFor } = await import('./fixture.mjs');
const activeRooms = [...common];
function watched(i) {
  if (mode === 'slow') return i < 4 ? 'narrow' : i < 8 ? 'wide' : 'idle';
  if (mode === 'rooms') return activeRooms[i % groups];
  return i < 4 ? selected : 'idle';
}
const clients = [];
const quant = (a, p) => Number([...a].sort((x, y) => x - y)[Math.ceil(a.length * p) - 1].toFixed(2));
const stats = (a) => ({ p50: quant(a, 0.5), p95: quant(a, 0.95) });
let seq = 10,
  fault;
const pending = new Map();
let candidates = 0, deliveries = 0;
async function chunks(array, size, action) {
  for (let i = 0; i < array.length; i += size)
    await Promise.all(array.slice(i, i + size).map((item, j) => action(item, i + j)));
}
function onEvent(i, e) {
  if (e.type === 'error') fault = JSON.stringify(e);
  if (e.type !== 'change') return false;
  for (const row of e.rows ?? []) {
    const key = Number(row.message_revision);
    const run = pending.get(key);
    if (
      !run ||
      (['rooms', 'slow'].includes(mode) ? watched(i) !== run.room : i >= run.expected) ||
      run.got.has(i) ||
      row.conversation_id !== run.room ||
      e.subscription_id !== run.id
    ) {
      fault = 'unexpected or duplicate delivery to ' + i + ' on ' + e.subscription_id + ' revision ' + key;
      continue;
    }
    run.got.add(i);
    deliveries++;
    if (run.got.size === run.expected) {
      run.elapsed = performance.now() - run.start;
      run.finish();
    }
  }
  return true;
}
async function prepare() {
  if (indexed)
    await sql(
      'CREATE INDEX idx_members_principal ON masky.shared_conversation_users (user_id,conversation_id)',
    );
  await chunks(people, 8, addUser);
  for (const room of [...common, 'narrow']) {
    await sql(
      `INSERT INTO masky.shared_conversations (conversation_id,title,latest_message_id,preview,message_revision,members_revision) VALUES ('${room}','${room}','seed','hello',1,1)`,
    );
    await sql(
      `INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision) VALUES ('${room}','${room}','hello',1)`,
    );
  }
  // Real shared tables contain many rows the requesting principal cannot read.
  for (let start = 0; start < unrelated; start += 100) {
    const batch = Array.from(
      { length: Math.min(100, unrelated - start) },
      (_, j) => "('foreign" + (start + j) + "','foreign','m1','foreign',1,1)",
    );
    await sql(
      'INSERT INTO masky.shared_conversations (conversation_id,title,latest_message_id,preview,message_revision,members_revision) VALUES ' +
        batch.join(','),
    );
  }
  const memberships = people.flatMap((name, i) =>
    rows(i).map((room) => "('" + name + "','" + room + "','member')"),
  );
  for (let i = 0; i < memberships.length; i += 150)
    await sql(
      'INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ' +
        memberships.slice(i, i + 150).join(','),
    );
  console.log(
    'prepared',
    JSON.stringify({ count, groups, samples, indexed, unrelated, selected, rows: memberships.length }),
  );
}
async function attach(n) {
  const lat = [],
    start = performance.now();
  await chunks(people.slice(clients.length, n), 8, async (name) => {
    const i = Number(name.slice(6));
    const c = await connect(name, (e) => onEvent(i, e));
    const room = watched(i);
    const begin = performance.now();
    for (const [id, query] of [
      ['list', inbox],
      ['open', "SELECT * FROM masky.shared_messages WHERE conversation_id = '" + room + "'"],
    ]) {
      await new Promise((ok, fail) => {
        const timeout = setTimeout(
          () => fail(Error('initial batch timeout ' + name + ' ' + id + ' ' + fault)),
          15000,
        );
        function listener() {
          if (fault) {
            clearTimeout(timeout);
            fail(Error(fault));
            return;
          }
          const batch = c.events.at(-1);
          if (batch?.type !== 'initial_data_batch' || batch.subscription_id !== id) return;
          c.socket.removeEventListener('message', listener);
          clearTimeout(timeout);
          if (command === 'sync' && !c.events.some(e => e.subscription_id === id &&
            e.type === 'subscription_ack' && e.sync_mode === 'replace' && e.sync_token)) {
            fail(Error('missing initial sync acknowledgement ' + name));
            return;
          }
          const got = batch.rows
            .map((row) => row.conversation_id)
            .sort()
            .join(',');
          if (batch.batch_control.has_more || got !== (id === 'list' ? rows(i) : [room]).sort().join(','))
            fail(Error('bad snapshot ' + i + ' ' + id + ' ' + got.slice(0, 90)));
          else ok();
        }
        c.socket.addEventListener('message', listener);
        c.send({ type: command, subscription: { id, sql: query, options: { batch_size: 128 } } });
      });
    }
    lat.push(performance.now() - begin);
    clients[i] = c;
  });
  console.log('attach', JSON.stringify({ n, wall: Math.round(performance.now() - start), ...stats(lat) }));
}
function usage(pid) {
  const [rss, stamp] = execFileSync('ps', ['-p', String(pid), '-o', 'rss=,time='], { encoding: 'utf8' })
    .trim()
    .split(/\s+/);
  return {
    mb: Math.round(Number(rss) / 1024),
    cpu: stamp.split(':').reduce((a, b) => a * 60 + Number(b), 0),
  };
}
async function update(id, room, insert = false) {
  const n = ++seq;
  const record = {
    id,
    room,
    got: new Set(),
    expected: mode === 'rooms' ? count / groups : id === 'list' && room === 'wide' ? clients.length : 4,
  };
  // Count eligible primary subscriptions from the fixture's key sets.
  // This excludes server-internal work and the two diagnostic readers.
  candidates += record.expected;
  const complete = new Promise((ok) => (record.finish = ok));
  pending.set(n, record);
  const query = insert
    ? `INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision) VALUES ('new${n}','${room}','new message',${n})`
    : id === 'list'
      ? `UPDATE masky.shared_conversations SET message_revision=${n},latest_message_id='msg${n}',preview='hello from release check' WHERE conversation_id='${room}'`
      : `UPDATE masky.shared_messages SET message_revision=${n},body='message edit ${n}' WHERE message_id='${room}'`;
  record.start = performance.now();
  const deadline = setTimeout(() => {
    fault ??= 'missing delivery ' + record.got.size + '/' + record.expected + ' ' + id + ' ' + room;
    record.finish();
  }, 5000);
  await Promise.all([sql(query), complete]).finally(() => clearTimeout(deadline));
  pending.delete(n);
  if (fault) throw Error(fault);
  return record.elapsed;
}
async function measure(pid, id, room, burst = false) {
  for (let i = 0; i < 4; i++) await update(id, room, burst);
  const before = usage(pid),
    lat = [],
    start = performance.now();
  await chunks(Array.from({ length: samples }), burst ? 8 : 1, async () =>
    lat.push(await update(id, room, burst)),
  );
  const wall = performance.now() - start,
    after = usage(pid);
  if (fault || clients.some((c) => c.socket.readyState !== WebSocket.OPEN))
    throw Error(fault || 'unexpected disconnect');
  console.log(
    'trial',
    JSON.stringify({
      n: clients.length,
      id,
      room,
      burst,
      ...stats(lat),
      wall: Math.round(wall),
      cpuMS: Math.round((after.cpu - before.cpu) * 1000),
      rss: after.mb,
    }),
  );
}
// One intentionally slow application queue and one disconnected reader.
// Compare both with exact expected revisions, independently of the live clients.
async function slowReader(pid) {
  const query = "SELECT * FROM masky.shared_messages WHERE conversation_id = 'narrow'";
  const detached = await connect(people[1]);
  const checkpoint = (await subscribe(detached, 'resume', query))().at(-1).batch_control;
  detached.socket.close();
  const slow = await connect(people[0]);
  await subscribe(slow, 'slow', query);
  const expected = new Set();
  const observed = new Set();
  const lag = [];
  const started = performance.now();
  const before = usage(pid);
  let backlog = 0, peak = 0, queue = Promise.resolve();
  function collect(seen, row) {
    const key = Number(row.message_revision);
    if (row.conversation_id !== 'narrow' || !expected.has(key) || seen.has(key))
      throw Error('Forbidden or duplicate revision ' + key);
    seen.add(key);
  }
  slow.socket.addEventListener('message', () => {
    const e = slow.events.at(-1);
    if (e?.type !== 'change' || e.subscription_id !== 'slow') return;
    for (const row of e.rows) {
      const queued = performance.now();
      peak = Math.max(peak, ++backlog);
      queue = queue.then(async () => {
        await sleep(8);
        collect(observed, row);
        lag.push(performance.now() - queued);
        backlog--;
      });
    }
  });
  const latency = [];
  for (let wave = 0; wave < samples; wave++) {
    await chunks(Array.from({length: 8}), 8, async (_, i) => {
      const room = i % 2 ? 'narrow' : 'wide';
      if (room === 'narrow') expected.add(seq + 1);
      latency.push(await update('open', room, true));
    });
  }
  const resumed = await connect(people[1]);
  const replay = await subscribe(resumed, 'resume', query, {
    from: checkpoint.last_seq_id, version_domain: checkpoint.version_domain,
    replay_pages: true, batch_size: 32,
  });
  let pages = 1;
  while (replay().at(-1)?.batch_control?.status !== 'replay_ready') {
    const last = replay().at(-1)?.batch_control;
    if (!last?.has_more || ++pages > samples * 8) throw Error('Replay failed to advance');
    const count = replay().length;
    resumed.send({type: 'next_batch', subscription_id: 'resume', last_seq_id: last.last_seq_id});
    await waitFor(() => replay().slice(count).some(e => ['initial_data_batch','error'].includes(e.type)), 'page');
  }
  const recovered = new Set();
  for (const event of replay()) {
    if (event.type === 'initial_data_batch' && event.rows?.length) throw Error('Unexpected snapshot');
    if (event.type === 'change') for (const row of event.rows) collect(recovered, row);
  }
  await waitFor(() => observed.size === expected.size && backlog === 0, 'queue drain', 30000);
  await queue;
  if (recovered.size !== expected.size || fault || slow.socket.readyState !== WebSocket.OPEN ||
      clients.some(c => c.socket.readyState !== WebSocket.OPEN)) throw Error(fault || 'Gap or disconnect');
  const after = usage(pid);
  console.log('slow', JSON.stringify({
    writes: latency.length, live: stats(latency), eligibleLive: latency.length * 4,
    slow: observed.size, replayed: recovered.size, pages, peak, queueMS: stats(lag),
    elapsedMS: Math.round(performance.now() - started),
    cpuMS: Math.round((after.cpu - before.cpu) * 1000), rssStart: before.mb, rssEnd: after.mb,
  }));
}
await isolated(async ({ pid }) => {
  await prepare();
  const baseline = usage(pid);
  console.log('baseline', { command, ...baseline });
  for (const n of mode === 'serial' ? [...new Set([8, Math.min(count, 64), count])] : [count]) {
    await attach(n);
    await sleep(300);
    const resident = usage(pid).mb;
    console.log('attached', JSON.stringify({
      command, clients: n, subscriptions: n * 2, rssMiB: resident, deltaMiB: resident - baseline.mb,
    }));
    if (mode === 'slow') {
      await slowReader(pid);
      continue;
    }
    if (mode === 'rooms') {
      // Warm every room. Then issue eight independent writes per wave.
      for (const room of activeRooms) await update('open', room, true);
      const start = performance.now();
      const before = usage(pid);
      const latencies = [];
      let maxRSS = before.mb;
      for (let wave = 0; wave < samples; wave++) {
        await chunks(activeRooms, 8, async (room) => latencies.push(await update('open', room, true)));
        if (wave % 10 === 0) maxRSS = Math.max(maxRSS, usage(pid).mb);
      }
      const wall = performance.now() - start;
      const after = usage(pid);
      if (fault || clients.some((c) => c.socket.readyState !== WebSocket.OPEN))
        throw Error(fault || 'disconnected');
      console.log(
        'rooms',
        JSON.stringify({
          n,
          groups,
          readers: count / groups,
          writes: latencies.length,
          ...stats(latencies),
          p99: quant(latencies, 0.99),
          wall: Math.round(wall),
          cpuMS: Math.round((after.cpu - before.cpu) * 1000),
          rssStart: before.mb,
          rssEnd: after.mb,
          maxRSS: Math.max(maxRSS, after.mb),
        }),
      );
      continue;
    }
    if (mode === 'burst') {
      await measure(pid, 'open', selected, true);
      continue;
    }
    if (mode === 'churn') {
      await update('list', 'wide');
      console.log('all', n, 'received baseline');
      await sql(
        "INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ('cora','other','member')",
      );
      await sleep(1000);
      try {
        await update('list', 'wide');
        console.log('all', n, 'received update after unrelated grant');
      } finally {
        const read = await sql(inbox + " WHERE conversation_id='wide'", people[0]);
        console.log('after grant', {
          open: clients.filter((c) => c.socket.readyState === WebSocket.OPEN).length,
          errors: clients.filter((c) =>
            c.events.some((e) => ['error', 'socket_error', 'invalid_frame'].includes(e.type)),
          ).length,
          latestVisibleToFirstUser: JSON.stringify(read).includes('msg' + seq),
        });
      }
      continue;
    }
    for (const [id, room] of [
      ['list', 'narrow'],
      ['open', selected],
      ['list', 'wide'],
    ])
      await measure(pid, id, room);
  }
  await sleep(400);
  if (fault) throw Error(fault);
  if (candidates !== deliveries) throw Error('Missing primary deliveries');
  console.log('verified', seq - 10, 'updates', { candidates, deliveries });
});
