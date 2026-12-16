import { setTimeout as sleep } from 'node:timers/promises';
import { sql, post, connect, subscribe, waitFor, inbox, thread, publish, isolated } from './fixture.mjs';
import { reconnect } from './reconnect.mjs';
import { coldRestart } from './sdk.mjs';
import { largeList } from './large-list.mjs';
const changes = (feed) => feed().filter((e) => e.type === 'change');
const snapshot = (feed) =>
  feed()
    .filter((e) => e.type === 'initial_data_batch')
    .flatMap((e) => e.rows);
const ids = (rows) =>
  rows
    .map((r) => r.conversation_id)
    .sort()
    .join(',');
function check(label, passed) {
  console.log(passed ? 'PASS' : 'FAIL', label);
  if (!passed) process.exitCode = 1;
}
async function denyWrite(table, statement) {
  const out = await post('sql', { sql: statement }, 'alice');

  check(
    'ordinary user cannot write ' + table,
    out.status === 'error' &&
      /permission|denied|unauthorized|policy|access|rls|forbidden/i.test(JSON.stringify(out)),
  );
}
async function drainReplay(client, id, query, options) {
  const feed = await subscribe(client, id, query, options);
  let previous = options.from;
  while (true) {
    const last = feed().at(-1);
    if (last.type === 'error' || last.batch_control?.status === 'replay_ready') return feed;
    if (!last.batch_control?.has_more) throw Error('Invalid replay boundary');
    const cursor = last.batch_control.last_seq_id;
    if (cursor == null || BigInt(cursor) <= BigInt(previous)) throw Error('Replay cursor stalled');
    previous = cursor;
    const count = feed().length;
    client.send({ type: 'next_batch', subscription_id: id, last_seq_id: last.batch_control.last_seq_id });
    await waitFor(
      () =>
        feed()
          .slice(count)
          .some((e) => e.type === 'initial_data_batch' || e.type === 'error'),
      id + ' next page',
    );
  }
}

async function checkSubscriptions() {
  const alice = await connect('alice'),
    dana = await connect('dana');
  const list = await subscribe(alice, 'inbox', inbox);
  const outside = await subscribe(dana, 'outside', inbox);
  const open = await subscribe(alice, 'thread', thread);
  const roster = "SELECT * FROM masky.shared_conversation_users WHERE conversation_id = 'group1'";
  check(
    'one list with direct and group only',
    ids(snapshot(list)) === 'direct,group1' && ids(snapshot(outside)) === 'other',
  );
  check(
    'three-person roster protected',
    (await sql(roster, 'alice')).row_count === 3 && (await sql(roster, 'dana')).row_count === 0,
  );
  check('only selected thread visible', ids(snapshot(open)) === 'group1');
  const checkpoint = open().find((e) => e.type === 'initial_data_batch').batch_control;
  await publish('group1', 2);
  await publish('direct', 2);
  await publish('other', 2);
  await waitFor(
    () => changes(list).length >= 2 && changes(outside).length && changes(open).length,
    'summary and message updates',
  );
  await sleep(300);
  check(
    'RLS summary updates',
    ids(changes(list).flatMap((e) => e.rows)) === 'direct,group1' &&
      changes(list).every((e) =>
        e.rows.every(
          (r) =>
            r.preview === 'body-' + r.conversation_id + '-2' &&
            r.latest_message_id === r.conversation_id + '2',
        ),
      ) &&
      ids(changes(outside).flatMap((e) => e.rows)) === 'other',
  );
  check('one filtered message feed', ids(changes(open).flatMap((e) => e.rows)) === 'group1');
  await sql(
    "UPDATE masky.shared_messages SET body='edited', message_revision=3 WHERE message_id='group12'",
  );
  await sql("DELETE FROM masky.shared_messages WHERE message_id='group11'");
  const resume = {
    from: checkpoint.last_seq_id,
    version_domain: checkpoint.version_domain,
    replay_pages: true,
    batch_size: 2,
  };
  const second = await connect('alice');
  const replay = await drainReplay(second, 'replay', thread, resume);
  check(
    'complete filtered replay with insert, edit, delete',
    changes(replay).every((e) => (e.rows ?? e.old_values).every((r) => r.conversation_id === 'group1')) &&
      changes(replay)
        .map((e) => e.change_type)
        .join(',') === 'insert,update,delete' &&
      replay().at(-1)?.batch_control?.status === 'replay_ready',
  );
  const cold = await subscribe(second, 'cold', thread, {
    from: checkpoint.last_seq_id,
    replay_pages: true,
  });
  check(
    'a numeric cursor alone cannot establish history identity',
    cold().some((event) => event.code === 'CURSOR_EXPIRED'),
  );
  console.log(
    'Resume without domain:',
    cold()
      .map((e) => e.code ?? e.type)
      .join(','),
  );
  second.socket.close();
  await checkContinuity(alice, list, open);
  alice.socket.close();
  dana.socket.close();
  await checkGrants(roster, resume);
  await checkWrites();
  await checkSummarySnapshot();
}
async function checkContinuity(alice, list, open) {
  await sql(
    "INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ('cora','other','member')",
  );
  await publish('direct', 3);
  await publish('group1', 4);
  await sleep(2000);
  await publish('direct', 4);
  await publish('group1', 5);
  await sleep(3500);
  console.log(
    'After unrelated grant:',
    'list',
    changes(list).map((e) => e.rows[0].latest_message_id),
    'thread',
    changes(open)
      .flatMap((e) => e.rows ?? [])
      .map((r) => r.message_id),
    'signals',
    alice.events
      .filter((e) => ['closed', 'error', 'socket_error'].includes(e.type))
      .map((e) => e.code ?? e.type),
  );
  const control = await sql(inbox, 'alice');
  check(
    'fresh read sees both latest summaries',
    JSON.stringify(control).includes('body-group1-5') && JSON.stringify(control).includes('body-direct-4'),
  );
  const updated = (feed, field, id) => changes(feed).some((e) => e.rows?.some((r) => r[field] === id));
  check(
    'unaffected list continues after unrelated grant',
    updated(list, 'latest_message_id', 'direct4') && updated(list, 'latest_message_id', 'group15'),
  );
  check('unaffected thread continues after unrelated grant', updated(open, 'message_id', 'group15'));
  check(
    'unaffected feeds stay connected',
    alice.socket.readyState === WebSocket.OPEN &&
      !alice.events.some((e) => ['closed', 'error', 'invalid_frame', 'socket_error'].includes(e.type)),
  );
}
async function checkGrants(roster, resume) {
  const fresh = await connect('alice');
  const before = await subscribe(fresh, 'before', inbox);
  const active = await subscribe(fresh, 'active', thread);
  check(
    'rebound feeds see current state',
    ids(snapshot(before)) === 'direct,group1' && snapshot(active).some((r) => r.message_id === 'group15'),
  );
  await sql(
    "DELETE FROM masky.shared_conversation_users WHERE user_id='alice' AND conversation_id='group1'",
  );
  await publish('group1', 6);
  await publish('direct', 5);
  await sleep(800);
  check(
    'revoke blocks live, query and roster reads',
    !JSON.stringify([changes(before), changes(active)]).includes('body-group1-6') &&
      (await sql(thread, 'alice')).row_count === 0 &&
      (await sql(roster, 'alice')).row_count === 0,
  );
  check(
    'stale bindings explicitly signal recovery on the next affected write',
    [before, active].every((feed) => feed().some((e) => e.type === 'error' && e.code === 'DELIVERY_GAP')),
  );
  fresh.socket.close();
  const rebind = await connect('alice');
  const after = await subscribe(rebind, 'after', inbox);
  check('rebind after removal', ids(snapshot(after)) === 'direct');
  const stale = await drainReplay(rebind, 'stale', thread, resume);
  check(
    'revoked cursor reveals no content',
    !changes(stale).length &&
      !snapshot(stale).length &&
      (stale().at(-1)?.batch_control?.status === 'replay_ready' || stale().at(-1)?.type === 'error'),
  );
  await sql(
    "INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ('alice','group1','member')",
  );
  rebind.socket.close();
  const again = await connect('alice');
  const granted = await subscribe(again, 'granted', inbox);
  check('fresh list after grant without new message', ids(snapshot(granted)) === 'direct,group1');
  const old = await subscribe(again, 'history', thread);
  console.log(
    'Membership-only RLS: earlier messages visible',
    snapshot(old).length,
    'earlier preview visible',
    snapshot(granted).some((r) => r.preview === 'body-group1-6'),
  );
  // Current membership alone grants full history. Check a separate grant-scoped schema too.
  check('ordinary membership retains full history', snapshot(old).length === 4);
  again.socket.close();
  await checkGrantHistory();
}
async function checkGrantHistory() {
  await sql(
    "CREATE TABLE masky.access_periods (user_id TEXT, period TEXT, PRIMARY KEY (user_id,period)) WITH (TYPE='SHARED')",
  );
  await sql(
    "CREATE TABLE masky.history (id TEXT PRIMARY KEY, conversation_id TEXT, period TEXT, body TEXT) WITH (TYPE='SHARED')",
  );
  await sql(
    'CREATE POLICY periods ON masky.history FOR SELECT TO user USING (period IN (SELECT period FROM masky.access_periods WHERE user_id = CURRENT_USER))',
  );
  await sql(
    "INSERT INTO masky.history (id,conversation_id,period,body) VALUES ('old','group1','g1-before','private'),('current','group1','g1-now','visible')",
  );
  await sql(
    "INSERT INTO masky.access_periods (user_id,period) VALUES ('alice','g1-now'),('bob','g1-before'),('bob','g1-now')",
  );
  await sql(
    "CREATE TABLE masky.previews (conversation_id TEXT PRIMARY KEY, period TEXT, preview TEXT) WITH (TYPE='SHARED')",
  );
  await sql(
    'CREATE POLICY visible_previews ON masky.previews FOR SELECT TO user USING (period IN (SELECT period FROM masky.access_periods WHERE user_id = CURRENT_USER))',
  );
  await sql(
    "INSERT INTO masky.previews (conversation_id,period,preview) VALUES ('group1','g1-before','old preview')",
  );
  const previews = 'SELECT * FROM masky.previews';
  check(
    'pre-grant preview withheld despite group membership',
    (await sql(previews, 'alice')).row_count === 0 && (await sql(previews, 'bob')).row_count === 1,
  );
  const query = "SELECT * FROM masky.history WHERE conversation_id='group1'";
  const alice = await connect('alice');
  const feed = await subscribe(alice, 'periods', query);
  const previewFeed = await subscribe(alice, 'previews', previews);
  await sql(
    "UPDATE masky.previews SET period='g1-now',preview='new preview' WHERE conversation_id='group1'",
  );
  await waitFor(() => changes(previewFeed).length, 'authorized preview');
  check(
    'new preview appears without leaking the previous preview',
    changes(previewFeed)[0].rows[0].preview === 'new preview' &&
      !JSON.stringify(previewFeed()).includes('old preview'),
  );
  check(
    'new member gets only current grant',
    snapshot(feed).length === 1 && snapshot(feed)[0].id === 'current',
  );
  check('existing member retains older history', (await sql(query, 'bob')).row_count === 2);
  await sql("UPDATE masky.history SET body='old edit' WHERE id='old'");
  await sql("UPDATE masky.history SET body='visible edit' WHERE id='current'");
  await waitFor(() => changes(feed).length, 'period updates');
  check(
    'editing pre-grant content cannot expose it',
    changes(feed).length === 1 && changes(feed)[0].rows[0].body === 'visible edit',
  );
  await sql("DELETE FROM masky.access_periods WHERE user_id='alice'");
  check('revoked grant denies current and old history', (await sql(query, 'alice')).row_count === 0);
  alice.socket.close();
}
async function checkWrites() {
  await denyWrite(
    'shared roster',
    "INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ('alice','other','member')",
  );
  await denyWrite(
    'SHARED',
    "INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision) VALUES ('client','group1','fixture',6)",
  );
  await sql("CREATE TABLE masky.personal (id TEXT PRIMARY KEY) WITH (TYPE='USER')");
  await sql("INSERT INTO masky.personal (id) VALUES ('ok')", 'alice');
  check(
    'unlisted personal tables retain ordinary writes',
    (await sql('SELECT * FROM masky.personal', 'alice')).row_count === 1,
  );
  for (const kind of ['USER', 'STREAM']) {
    await sql(
      `CREATE TABLE masky.test_${kind.toLowerCase()} (id TEXT PRIMARY KEY, body TEXT) WITH (TYPE='${kind}'${kind === 'STREAM' ? ', TTL_SECONDS=60' : ''})`,
    );
    const target = 'masky.test_' + kind.toLowerCase();
    await sql('INSERT INTO ' + target + " (id,body) VALUES ('server','fixture')");
    if (kind === 'USER') {
      await denyWrite('USER update', "UPDATE masky.test_user SET body='tampered' WHERE id='server'");
      await denyWrite('USER delete', "DELETE FROM masky.test_user WHERE id='server'");
    }
    await denyWrite(
      kind,
      `INSERT INTO masky.test_${kind.toLowerCase()} (id,body) VALUES ('client','fixture')`,
    );
  }
}

async function checkSummarySnapshot() {
  const query = 'SELECT title FROM masky.shared_conversations WHERE _deleted = false';
  const summaries = await sql(query, 'alice');
  check(
    'summary projection respects current roster',
    summaries.row_count === 2 && !JSON.stringify(summaries).includes('seed-other'),
  );
  const onlyDirect = await sql(query + " AND title='direct'", 'alice');
  check(
    'additional summary filters remain in force',
    onlyDirect.row_count === 1 && JSON.stringify(onlyDirect).includes('direct'),
  );
  await sql("DELETE FROM masky.shared_conversations WHERE conversation_id='direct'");
  const after = await connect('alice');
  const fresh = await subscribe(after, 'without_deleted', inbox);
  if (fresh().some((e) => e.type === 'error')) throw Error(JSON.stringify(fresh().at(-1)));
  check('a deleted summary stays absent from the membership snapshot', ids(snapshot(fresh)) === 'group1');
  const tombstones = await sql(
    'SELECT conversation_id FROM masky.shared_conversations WHERE _deleted=true',
    'alice',
  );
  check(
    'explicit authorized tombstone queries still work',
    tombstones.row_count === 1 && JSON.stringify(tombstones).includes('direct'),
  );
}

// Run with --insert-replay. Exceed both cache budgets while disconnected.
// Include rows visible to Alice outside her filter and rows hidden by RLS.
async function checkInsertReplay() {
  const original = await connect('alice');
  const feed = await subscribe(original, 'saved', thread);
  const cursor = feed().find((e) => e.type === 'initial_data_batch').batch_control;
  original.socket.close();
  await waitFor(() => original.socket.readyState === WebSocket.CLOSED, 'disconnect');
  const expected = new Set();
  const body = 'x'.repeat(512);
  for (let i = 0; i < 17000; i += 100) {
    const values = Array.from({ length: 100 }, (_, j) => {
      const id = i + j;
      const group = id % 17 === 0 ? 'other' : id % 19 === 0 ? 'direct' : 'group1';
      if (group === 'group1') expected.add('missed-' + id);
      return `('missed-${id}','${group}','${body}',${id + 2})`;
    });
    await sql(`INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision)
      VALUES ${values.join(',')}`);
  }
  const client = await connect('alice');
  const result = await drainReplay(client, 'catchup', thread, {
    from: cursor.last_seq_id,
    version_domain: cursor.version_domain,
    replay_pages: true,
    batch_size: 97,
  });
  const pages = result().filter((event) => event.type === 'initial_data_batch');
  check('replay finishes across many batches', pages.length > 100 &&
    pages.at(-1).batch_control.status === 'replay_ready' && !snapshot(result).length);
  let version = BigInt(cursor.last_seq_id);
  let count = 0;
  for (const event of result()) {
    if (event.type === 'initial_data_batch') {
      if (count > 97) throw Error('Oversized page');
      count = 0;
    }
    if (event.type !== 'change') continue;
    if (event.change_type !== 'insert') throw Error('Unexpected mutation');
    for (const row of event.rows) {
      if (row.conversation_id !== 'group1' || !expected.delete(row.message_id))
        throw Error('Wrong scope or duplicate message');
      if (BigInt(row._version) <= version) throw Error('Out-of-order replay');
      version = BigInt(row._version);
      count++;
    }
  }
  check('all visible messages returned exactly once', expected.size === 0);
  await publish('group1', 90001);
  await waitFor(() => changes(result).some((e) =>
    e.rows?.some((row) => row.message_id === 'group190001')), 'live after insert replay');
}

// Exceed the shared replay byte budget without relying on the event-count cap.
async function checkEviction() {
  const initial = await connect('alice');
  const feed = await subscribe(initial, 'saved', thread);
  const cursor = feed().find((e) => e.type === 'initial_data_batch').batch_control;
  const pad = 'x'.repeat(48 * 1024);
  await sql("DELETE FROM masky.shared_messages WHERE message_id='group11'");
  for (let i = 0; i < 192; i++) {
    // Exercise the byte limit without exceeding the normal per-user write rate.
    if (i % 32 === 0) await sleep(1050);
    await sql(
      "INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision) VALUES ('foreign" +
        i +
        "','other','" +
        pad +
        "'," +
        (i + 2) +
        ')',
    );
  }
  await publish('group1', 2);
  await waitFor(
    () => changes(feed).some((e) => e.rows?.[0]?.message_id === 'group12'),
    'post-eviction live marker',
  );
  check(
    'other conversations exhaust shared retention without exposing their content',
    changes(feed).every((e) => (e.rows ?? e.old_values).every((r) => r.conversation_id === 'group1')),
  );
  const fresh = await connect('alice');
  const old = await subscribe(fresh, 'old', thread, {
    from: cursor.last_seq_id,
    version_domain: cursor.version_domain,
    replay_pages: true,
  });
  check(
    'evicted replay explicitly expires',
    old().some((e) => e.code === 'CURSOR_EXPIRED') && !snapshot(old).length && !changes(old).length,
  );
  const reset = await subscribe(fresh, 'reset', thread);
  check(
    'authorized replacement after expiry excludes deleted and foreign rows',
    snapshot(reset).length === 1 && snapshot(reset)[0].message_id === 'group12',
  );
}

const [, , , sdkDir, library] = process.argv;
await isolated(async (ctx) => {
  if (sdkDir === '--insert-replay') await checkInsertReplay();
  else if (sdkDir === '--eviction') await checkEviction();
  else if (sdkDir === '--large-list') await largeList();
  else if (sdkDir === '--reconnect') await reconnect(ctx, library, process.argv[5]);
  else if (sdkDir && library) await coldRestart(ctx, sdkDir, library);
  else if (sdkDir) throw Error('Provide both SDK directory and native library');
  else await checkSubscriptions();
});
