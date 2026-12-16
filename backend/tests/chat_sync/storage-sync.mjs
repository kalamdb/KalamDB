// node backend/tests/chat_sync/check.mjs <kalamdb-server> --storage-sync
import assert from 'node:assert/strict';
import { readdirSync } from 'node:fs';
import { connect, sql, thread, waitFor } from './fixture.mjs';
import { beginSync, stagePage } from './sync-state.mjs';

const next = async (client, id, offset) => {
  let result;
  await waitFor(() => {
    result = client.events.slice(offset).find((event) =>
      event.type === 'closed' || event.type === 'error' ||
      (event.subscription_id === id && event.type === 'initial_data_batch'));
    return result;
  }, id + ' batch', 60000);
  return result;
};

async function sync(client, id, query, saved, batchSize, onFirst) {
  const options = { batch_size: batchSize };
  if (saved?.from) Object.assign(options, { from: saved.from, version_domain: saved.domain });
  let offset = client.events.length;
  client.send({ type: 'sync', sync_token: saved?.token, subscription: { id, sql: query, options } });
  let stage;
  for (;;) {
    const page = await next(client, id, offset);
    assert.equal(page.type, 'initial_data_batch', JSON.stringify(page.message ?? page.type));
    assert.ok(page.rows.length <= batchSize);
    const ack = client.events.find((e) => e.subscription_id === id && e.type === 'subscription_ack');
    stage ??= beginSync(saved, ack);
    stagePage(stage, page);
    if (stage.ready) return stage;
    if (stage.pages === 1 && onFirst) await onFirst();
    offset = client.events.length;
    client.send({ type: 'next_batch', subscription_id: id, last_seq_id: stage.from });
  }
}

async function checkUserSync() {
  await sql("CREATE TABLE masky.notes (message_id TEXT PRIMARY KEY, body TEXT) WITH (TYPE='USER')");
  const query = 'SELECT message_id, body FROM masky.notes';
  await sql("INSERT INTO masky.notes (message_id,body) VALUES ('a','one'),('b','two')", 'alice');
  await sql("INSERT INTO masky.notes (message_id,body) VALUES ('a','private')", 'bob');
  const alice = await connect('alice');
  const saved = await sync(alice, 'personal', query, null, 1);
  assert.equal(saved.pages, 2);
  assert.equal(saved.rows.get('a').body, 'one');
  const empty = await sync(alice, 'unchanged', query, saved, 1);
  assert.equal(empty.mode, 'merge');
  assert.equal(empty.received, 0);
  assert.equal(empty.from, saved.from);
  alice.socket.close();
  await waitFor(() => alice.socket.readyState === WebSocket.CLOSED, 'personal offline');

  const bob = await connect('bob');
  const foreign = await sync(bob, 'foreign', query, saved, 1);
  assert.equal(foreign.mode, 'replace');
  assert.equal(foreign.rows.size, 1);
  assert.equal(foreign.rows.get('a').body, 'private');
  bob.socket.close();
  await sql("UPDATE masky.notes SET body='three' WHERE message_id='b'", 'alice');
  const back = await connect('alice');
  const edit = await sync(back, 'edit', query, empty, 1);
  assert.equal(edit.mode, 'merge');
  assert.equal(edit.received, 1);
  assert.equal(edit.rows.get('b').body, 'three');
  back.socket.close();
  await waitFor(() => back.socket.readyState === WebSocket.CLOSED, 'edit offline');
  await sql("DELETE FROM masky.notes WHERE message_id='a'", 'alice');
  const last = await connect('alice');
  const deleted = await sync(last, 'deleted', query, edit, 1);
  assert.equal(deleted.mode, 'replace');
  assert.deepEqual([...deleted.rows.keys()], ['b']);
  last.socket.close();
  // The SQL result cap can hide the lookahead for a full 1,000-row page.
  // One existing row plus exactly 1,000 new ones must yield a second page.
  for (let i = 0; i < 1000; i += 250) {
    const values = Array.from({ length: 250 }, (_, j) => `('note-${i+j}','body')`);
    await sql('INSERT INTO masky.notes (message_id,body) VALUES ' + values.join(','), 'alice');
  }
  const full = await connect('alice');
  const boundary = await sync(full, 'boundary', 'SELECT * FROM masky.notes', null, 1000);
  assert.equal(boundary.pages, 2);
  assert.equal(boundary.rows.size, 1001);
  assert.equal(boundary.rows.get('note-999')._version, boundary.from);
  full.socket.close();
  console.log('PASS USER isolation, empty checkpoint, offline edit, deletion and 1,001-row boundary');
}

export async function checkStorageSync({ restart, scratch }) {
  await checkUserSync();
  const first = await connect('alice');
  const bob = await connect('bob');
  const insert = (values) => sql(
    'INSERT INTO masky.shared_messages (message_id, conversation_id, body, message_revision) VALUES ' + values);
  await insert("('edited','group1','original',1),('gone','group1','remove',1),('moved','group1','move',1)");
  // Leave the original values in Parquet, then overwrite/delete them in hot storage.
  await sql('STORAGE FLUSH TABLE masky.shared_messages');
  await waitFor(() => readdirSync(scratch, { recursive: true }).some(path =>
    path.includes('masky') && path.includes('shared_messages') && path.endsWith('.parquet')),
    'cold shared_messages parquet', 60000);
  const saved = await sync(first, 'before', thread, null, 2);
  const priorBob = await sync(bob, 'before', thread, null, 2);
  assert.equal(saved.rows.size, 4);
  assert.ok(saved.domain);
  first.socket.close();
  bob.socket.close();
  await waitFor(() => [first, bob].every((c) => c.socket.readyState === WebSocket.CLOSED), 'offline');

  // Span more than one raw scan window without an authorized match.
  await insert(Array.from({ length: 260 }, (_, i) =>
    `('invisible-${i}','other','hidden',1)`).join(','));
  await insert("('incremental','group1','one new row',1)");
  await insert("('unrelated-tail','other','hidden',1)");
  const warm = await connect('alice');
  const delta = await sync(warm, 'warm', thread, saved, 2);
  assert.equal(delta.mode, 'merge');
  assert.equal(delta.received, 1);
  assert.equal(delta.rows.size, 5);
  assert.equal(delta.rows.get('incremental')._version, delta.from);
  const direct = "SELECT * FROM masky.shared_messages WHERE conversation_id = 'direct'";
  const changedQuery = await sync(warm, 'different', direct, delta, 2);
  assert.equal(changedQuery.mode, 'replace');
  assert.deepEqual([...changedQuery.rows.keys()], ['direct1']);
  const stale = await sync(warm, 'wrong-cursor', thread, { ...delta, from: saved.from }, 2);
  assert.equal(stale.mode, 'replace');
  assert.equal(stale.received, 5);
  const missingDomain = await sync(warm, 'missing-domain', thread, { ...delta, domain: undefined }, 2);
  assert.equal(missingDomain.mode, 'replace');
  assert.equal(missingDomain.received, 5);
  warm.socket.close();
  await sql("UPDATE masky.shared_messages SET body='intermediate' WHERE message_id='edited'");
  await sql("UPDATE masky.shared_messages SET body='final' WHERE message_id='edited'");
  await sql("DELETE FROM masky.shared_messages WHERE message_id='gone'");
  await sql("UPDATE masky.shared_messages SET conversation_id='direct' WHERE message_id='moved'");
  const afterDelete = await connect('alice');
  const replaced = await sync(afterDelete, 'removed', thread, delta, 2);
  assert.equal(replaced.mode, 'replace');
  assert.equal(replaced.rows.size, 3);
  assert.equal(replaced.rows.get('edited').body, 'final');
  assert.ok(!replaced.rows.has('gone') && !replaced.rows.has('moved'));
  afterDelete.socket.close();
  const member = await connect('bob');
  const beforeRevoke = await sync(member, 'member', thread, priorBob, 2);
  assert.equal(beforeRevoke.rows.size, 3);
  member.socket.close();
  await waitFor(() => member.socket.readyState === WebSocket.CLOSED, 'member offline');
  await sql("DELETE FROM masky.shared_conversation_users WHERE conversation_id='group1' AND user_id='bob'");
  // No message write or server restart can mask a missed RLS-only invalidation here.
  const removed = await connect('bob');
  const noAccess = await sync(removed, 'no-access', thread, beforeRevoke, 2);
  assert.equal(noAccess.mode, 'replace');
  assert.equal(noAccess.rows.size, 0);
  removed.socket.close();
  await insert("('private','other','hidden',1),('outside','direct','outside',1)");
  // Establish a checkpoint under the current policy generation.
  const beforeBulk = await connect('alice');
  const checkpoint = await sync(beforeBulk, 'checkpoint', thread, null, 2);
  assert.equal(checkpoint.rows.size, 3);
  beforeBulk.socket.close();
  await waitFor(() => beforeBulk.socket.readyState === WebSocket.CLOSED, 'before bulk');
  console.log('PASS SHARED Parquet, offline changes, filter exit and membership revocation');
  for (let i = 0; i < 100000; i += 250) {
    await insert(Array.from({ length: 250 }, (_, j) =>
      `('msg-${i+j}','group1','payload-${i+j}',2)`).join(','));
  }
  const bulk = await connect('alice');
  console.log('Inserted 100k rows offline, starting incremental sync');
  const merged = await sync(bulk, 'bulk', thread, checkpoint, 1000);
  assert.equal(merged.mode, 'merge');
  assert.equal(merged.received, 100000);
  assert.equal(merged.rows.size, 100003);
  assert.equal(merged.pages, 100);
  console.log('PASS 100k incremental sync', merged.pages, 'pages');
  bulk.socket.close();
  await restart();

  const revoked = await connect('bob');
  const cleared = await sync(revoked, 'revoked', thread, priorBob, 97);
  assert.equal(cleared.mode, 'replace');
  assert.equal(cleared.rows.size, 0, 'empty authoritative result clears prior membership');
  assert.equal(cleared.from, undefined);
  revoked.socket.close();

  const client = await connect('alice');
  const resumed = await sync(client, 'after', thread, merged, 1000, async () => {
    await insert("('during','group1','live only',1)");
  });
  assert.equal(resumed.mode, 'replace');
  assert.equal(resumed.pages, 101);
  assert.equal(resumed.rows.size, 100003);
  const byId = resumed.rows;
  assert.equal(byId.get('edited').body, 'final');
  assert.equal(byId.get('group11').body, 'seed-group1');
  for (const id of ['gone', 'moved', 'outside', 'private', 'during']) assert.ok(!byId.has(id));
  for (let i = 0; i < 100000; i++) assert.equal(byId.get('msg-' + i)?.body, 'payload-' + i);
  const live = () => client.events.filter(e => e.subscription_id === 'after' && e.type === 'change');
  await waitFor(() => live().some(e => e.rows?.some(r => r.message_id === 'during')), 'live handoff');
  assert.equal(live().length, 1);
  assert.ok(client.events.indexOf(live()[0]) > client.events.findIndex(
    e => e.subscription_id === 'after' && e.type === 'initial_data_batch' && !e.batch_control.has_more));
  client.socket.close();

  // Revoke membership between pages. Never mark a partially authorized set ready.
  const changing = await connect('alice');
  changing.send({ type: 'sync', subscription: { id: 'changing', sql: thread, options: { batch_size: 1 } } });
  const page = await next(changing, 'changing', 0);
  assert.equal(page.batch_control.has_more, true);
  const offset = changing.events.length;
  await sql("DELETE FROM masky.shared_conversation_users WHERE conversation_id='group1' AND user_id='alice'");
  changing.send({ type: 'next_batch', subscription_id: 'changing', last_seq_id: page.batch_control.last_seq_id });
  const failure = await next(changing, 'changing', offset);
  assert.equal(failure.type, 'error');
  assert.ok(['CURSOR_EXPIRED', 'DELIVERY_GAP'].includes(failure.code));
  console.log('PASS 100k storage sync after restart, updates, deletes, filter exit, RLS and live handoff');
}
