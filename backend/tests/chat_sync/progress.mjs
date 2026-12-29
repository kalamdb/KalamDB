// node backend/tests/chat_sync/progress.mjs <absolute-server-binary> --progress
import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { connect, inbox, isolated, publish, sql, subscribe, thread, waitFor } from './fixture.mjs';

// Roster state must never be reconstructed through a list of past reads.
async function roster(client, id, checkpoint) {
  const options = { batch_size: 200 };
  if (checkpoint)
    Object.assign(options, { from: checkpoint.from, version_domain: checkpoint.domain });
  client.send({
    type: 'sync',
    sync_token: checkpoint?.token,
    subscription: { id, sql: members, options },
  });
  const feed = () => client.events.filter((e) => e.subscription_id === id);
  await waitFor(
    () => feed().some((e) => e.type === 'initial_data_batch' || e.type === 'error'),
    id,
  );
  assert.equal(gaps(feed), 0);
  const batch = feed().find((e) => e.type === 'initial_data_batch').batch_control;
  const ack = feed().find((e) => e.type === 'subscription_ack');
  assert.equal(batch.has_more, false);
  assert.ok(ack.sync_token);
  return Object.assign(feed, {
    checkpoint: {
      from: batch.last_seq_id,
      domain: ack.batch_control.version_domain,
      token: ack.sync_token,
    },
  });
}

const table = 'masky.shared_conversation_users';
const members = 'SELECT * FROM ' + table;
const seat = "user_id = 'alice' AND conversation_id = 'group1'";
const initial = (feed) =>
  feed()
    .filter((e) => e.type === 'initial_data_batch')
    .flatMap((e) => e.rows);
const changes = (feed) =>
  feed()
    .filter((e) => e.type === 'change')
    .flatMap((e) => e.rows ?? []);
const gaps = (feed) => feed().filter((e) => e.type === 'error').length;
const reporter = (row) => row.user_id === 'alice' && row.conversation_id === 'group1';
const number = (x) => (x == null ? null : Number(x));
const position = (row) => [
  number(row.last_delivered_sequence),
  number(row.last_read_sequence),
  number(row.progress_version),
];

async function attach() {
  const client = await connect('alice');
  const feeds = await Promise.all(
    [inbox, members, thread].map((q, i) =>
      q === members
        ? roster(client, 'feed' + i)
        : subscribe(client, 'feed' + i, q, { batch_size: 200 }),
    ),
  );
  assert.deepEqual(
    feeds.map((f) => initial(f).length),
    [2, 5, 100],
  );
  return feeds;
}

await isolated(async () => {
  for (const column of [
    'last_delivered_sequence',
    'last_read_sequence',
    'progress_version',
    'visibility_epoch',
  ]) {
    await sql('ALTER TABLE ' + table + ' ADD COLUMN ' + column + ' BIGINT');
  }
  await sql('UPDATE ' + table + ' SET progress_version=0, visibility_epoch=1 WHERE ' + seat);
  await sql(
    'INSERT INTO masky.shared_messages (message_id,conversation_id,body,message_revision) VALUES ' +
      Array.from(
        { length: 99 },
        (_, i) => "('group1" + (i + 2) + "','group1','fixture'," + (i + 2) + ')',
      ).join(','),
  );
  const sessions = [await attach(), await attach()];
  const peer = await roster(await connect('cora'), 'peer');
  const outside = await roster(await connect('dana'), 'outsider');
  const legacy = await connect('bob');
  const unsafeInitial = await subscribe(legacy, 'history', members);
  const history = unsafeInitial().find((e) => e.type === 'initial_data_batch')?.batch_control;
  const domain = unsafeInitial().find((e) => e.type === 'subscription_ack')?.batch_control
    .version_domain;
  legacy.socket.close();
  const offline = await connect('bob');
  const before = await roster(offline, 'offline');
  const cursor = before.checkpoint;
  assert.equal(initial(before).length, 5);
  offline.socket.close();
  const replay = async () => roster(await connect('bob'), 'resume', cursor);
  for (const [version, read] of [
    [1, 35],
    [1, 35],
    [2, 100],
  ]) {
    await sql(
      'UPDATE ' +
        table +
        ' SET last_delivered_sequence=100,last_read_sequence=' +
        read +
        ',progress_version=' +
        version +
        ' WHERE ' +
        seat +
        ' AND progress_version < ' +
        version,
    );
    await waitFor(() => changes(peer).length >= version, 'peer progress');
  }
  assert.deepEqual(changes(peer).map(position), [
    [100, 35, 1],
    [100, 100, 2],
  ]);
  assert.equal(changes(outside).length, 0);
  assert.equal(
    initial(outside).some((r) => r.conversation_id === 'group1'),
    false,
  );
  await sleep(200);
  for (const [list, , open] of sessions)
    assert.equal(changes(list).length + changes(open).length, 0);
  await publish('group1', 101);
  await publish('direct', 2);
  for (const feeds of sessions) {
    await waitFor(
      () => feeds.every((f, i) => gaps(f) || changes(f).length >= [2, 2, 1][i]),
      'reporter continuity',
    );
  }
  const counts = sessions.map((feeds) => feeds.map((f) => [changes(f).length, gaps(f)]));
  console.log('Reporter [rows,gaps] for list,roster,thread', JSON.stringify(counts));
  const resumed = await replay();
  const fresh = await roster(await connect('bob'), 'fresh');
  assert.deepEqual(
    position(initial(resumed).find(reporter)),
    position(initial(fresh).find(reporter)),
  );
  await sql(
    'UPDATE ' +
      table +
      ' SET last_read_sequence=NULL,progress_version=3,visibility_epoch=2 WHERE ' +
      seat,
  );
  await waitFor(() => changes(peer).length >= 3, 'privacy reset');
  assert.deepEqual(position(changes(peer)[2]), [100, null, 3]);
  assert.equal(
    peer()
      .filter((e) => e.type === 'change')
      .slice(2)
      .flatMap((e) => e.old_values ?? [])
      .filter((r) => r.last_read_sequence != null).length,
    0,
  );
  const reset = await replay();
  const stale = reset()
    .flatMap((e) => [...(e.rows ?? []), ...(e.old_values ?? [])])
    .filter((r) => r.last_read_sequence != null);
  console.log('Previous read images on old cursor after withdrawal:', stale.length);
  assert.equal(changes(outside).length, 0);
  assert.equal(
    position(initial(await roster(await connect('bob'), 'current')).find(reporter))[1],
    null,
  );
  assert.deepEqual(position(initial(reset).find(reporter)), [100, null, 3]);

  console.log('Denied fresh historical feed:', gaps(unsafeInitial));
  const old = await subscribe(await connect('bob'), 'legacy', members, {
    from: history?.last_seq_id ?? cursor.from,
    version_domain: domain ?? cursor.domain,
    replay_pages: true,
    batch_size: 100,
  });
  console.log(
    'Rejected historical subscription:',
    gaps(old),
    'old row images:',
    changes(old).length,
  );
  const unsafe = old()
    .flatMap((e) => [...(e.rows ?? []), ...(e.old_values ?? [])])
    .filter((r) => r.last_read_sequence != null);
  console.log('Revoked values in historical frames:', unsafe.length);
  await sql('DELETE FROM ' + table + ' WHERE ' + seat);
  assert.equal((await sql(thread, 'alice')).row_count, 0);
  await publish('group1', 102);
  for (const feeds of sessions) {
    await waitFor(() => gaps(feeds[2]) > 0, 'revoked thread invalidation');
    assert.equal(changes(feeds[2]).length, 1);
  }
  await sql(
    'INSERT INTO ' +
      table +
      " (user_id,conversation_id,member_role) VALUES ('alice','group1','member')",
  );
  assert.equal(
    initial(await subscribe(await connect('alice'), 'regrant', thread, { batch_size: 200 })).length,
    102,
  );
  for (const count of counts)
    assert.deepEqual(count, [
      [2, 0],
      [2, 0],
      [1, 0],
    ]);
  assert.equal(unsafe.length, 0);
  assert.equal(gaps(unsafeInitial), 1);
  assert.equal(initial(unsafeInitial).length, 0);
  assert.equal(gaps(old), 1);
  assert.equal(initial(old).length + changes(old).length, 0);
  assert.equal(
    stale.length,
    0,
    'an unsafe historical cursor must not expose withdrawn read positions',
  );
});
