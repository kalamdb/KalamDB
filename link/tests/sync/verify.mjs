// node link/tests/sync/verify.mjs target/debug/kalamdb-server --storage-sync
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { isolated, sql, waitFor } from '../../../backend/tests/chat_sync/fixture.mjs';
import { Auth, createClient } from '../../sdks/typescript/client/dist/src/index.js';

async function checkShared(sdk, scratch) {
  if (scratch) await waitFor(() => existsSync(resolve(scratch, sdk)), sdk + ' subscriptions', 30000);
  const { rows } = await sql('SELECT connection_id, subscription_id FROM system.live');
  assert.equal(rows.length, 3, JSON.stringify(rows));
  assert.equal(new Set(rows.map(row => row[1])).size, 3, JSON.stringify(rows));
  assert.equal(new Set(rows.map(row => row[0])).size, 1, JSON.stringify(rows));
  console.log('PASS', sdk, 'two syncs and one live query on one server connection');
  if (scratch) writeFileSync(resolve(scratch, sdk + '-checked'), 'done');
}

function run(cwd, command, args, api, token, scratch) {
  return new Promise((accept, reject) => {
    const child = spawn(command, args, {
      cwd, stdio: 'inherit', timeout: 120000,
      env: { ...process.env, KALAM_SYNC_URL: api, KALAM_SYNC_TOKEN: token, KALAM_SYNC_SCRATCH: scratch,
        KALAM_LINK_TEST_LIBRARY: process.env.KALAM_LINK_TEST_LIBRARY ?? resolve('target/debug/libkalam_link_dart.dylib') },
    });
    child.on('error', reject);
    child.on('exit', code => code === 0 ? accept() : reject(Error(command + ' exited ' + code)));
  });
}

await isolated(async ({ api, token, scratch, restart }) => {
  await sql("CREATE TABLE masky.notes (message_id TEXT PRIMARY KEY, body TEXT) WITH (TYPE='USER')");
  await sql("INSERT INTO masky.notes (message_id,body) VALUES ('a','one'),('b','two')", 'alice');
  await sql("INSERT INTO masky.notes (message_id,body) VALUES ('a','private')", 'bob');
  await sql("INSERT INTO masky.shared_messages (message_id, conversation_id, body, message_revision) VALUES ('a','group1','one',1),('b','group1','two',1)");
  await sql("CREATE TABLE masky.paged (message_id TEXT PRIMARY KEY, body TEXT) WITH (TYPE='USER')");
  const total = Number(process.env.KALAM_SYNC_ROWS ?? '1001');
  assert.ok(Number.isInteger(total) && total > 100 && total <= 20000);
  for (let i = 0; i < total; i += 100) {
    const values = Array.from({ length: Math.min(total - i, 100) }, (_, n) => "('id-" + (i+n) + "', 'page')");
    await sql('INSERT INTO masky.paged (message_id,body) VALUES ' + values.join(','), 'alice');
  }
  const client = createClient({ url: api, authProvider: async () => Auth.jwt(token),
    wasmUrl: readFileSync('link/sdks/typescript/client/wasm/kalam_client_bg.wasm') });
  try {
    for (const query of ['SELECT * FROM masky.notes', 'SELECT * FROM masky.shared_messages WHERE message_id IN (\'a\',\'b\')']) {
      let checkpoint;
      for (const mode of ['replace', 'merge']) {
        const rows = [];
        const previous = checkpoint;
        for await (const event of client.sync(query, { batchSize: 1, checkpoint, signal: AbortSignal.timeout(10000) })) {
          if (event.type === 'subscription_ack') assert.equal(event.sync_mode, mode);
          if (event.type !== 'initial_data_batch') continue;
          assert.ok(event.rows.length <= 1);
          rows.push(...event.rows);
          assert.equal(Boolean(event.checkpoint), !event.batch_control.has_more);
          if (event.checkpoint) {
            assert.equal(event.checkpoint.from, checkpoint?.from ?? rows.at(-1)._version);
            checkpoint = event.checkpoint;
            break;
          }
        }
        assert.ok(checkpoint && checkpoint !== previous);
        assert.deepEqual(rows.map(r => r.body).sort(), mode === 'replace' ? ['one','two'] : []);
      }
    }
    let count = 0;
    for await (const event of client.sync('SELECT * FROM masky.paged', { batchSize: 100, signal: AbortSignal.timeout(30000) })) {
      if (event.type !== 'initial_data_batch') continue;
      count += event.rows.length;
      if (event.checkpoint) break;
    }
    assert.equal(count, total);
    const changes = [];
    const stop = await client.liveEvents('SELECT * FROM masky.notes', event => {
      if (event.type === 'change') changes.push(event);
    });
    const controller = new AbortController();
    const other = client.sync('SELECT * FROM masky.notes', { subscriptionId: 'other', batchSize: 1, signal: controller.signal });
    assert.equal((await other.next()).value.sync_mode, 'replace');
    assert.equal((await other.next()).value.batch_control.has_more, true);
    const live = client.sync('SELECT * FROM masky.notes', { signal: AbortSignal.timeout(10000) });
    try {
      assert.equal((await live.next()).value.sync_mode, 'replace');
      const ready = (await live.next()).value;
      assert.ok(ready.checkpoint);
      await assert.rejects(client.sync('SELECT * FROM masky.notes', { subscriptionId: 'other' }).next(), /already in use/);
      await checkShared('TypeScript');
      assert.equal(client.getSubscriptionCount(), 3);
      controller.abort();
      await waitFor(() => client.getSubscriptionCount() === 2, 'paused sync cancelled', 3000);
      const reused = client.sync('SELECT * FROM masky.notes', { subscriptionId: 'other' });
      assert.equal((await reused.next()).value.sync_mode, 'replace');
      await other.return();
      assert.ok((await reused.next()).value.checkpoint);
      await reused.return();
      const compareChange = async (kind, syncKind, body) => {
        const event = (await live.next()).value;
        await waitFor(() => changes.length > 0, 'matching live event');
        const change = changes.shift();
        assert.equal(event.type, 'change');
        assert.equal(change.change_type, kind);
        assert.equal(event.change_type, syncKind);
        const field = kind === 'delete' ? 'old_values' : 'rows';
        const row = event[field][0];
        const ordinary = change[field][0];
        assert.equal(row.message_id, 'ts');
        assert.equal(row.message_id, ordinary.message_id.asString());
        assert.equal(row._version, ordinary._version.asString());
        if (body) assert.equal(row.body, body);
        assert.equal(event.checkpoint, undefined);
      };
      await sql("INSERT INTO masky.notes (message_id,body) VALUES ('ts','live')", 'alice');
      await compareChange('insert', 'insert', 'live');
      await sql("UPDATE masky.notes SET body='edited' WHERE message_id='ts'", 'alice');
      await compareChange('update', 'insert', 'edited');
      await sql("DELETE FROM masky.notes WHERE message_id='ts'", 'alice');
      await compareChange('delete', 'delete');
    } finally {
      await live.return();
      await stop();
    }
    console.log('PASS TypeScript USER and SHARED sync and live handoff');
  } finally {
    await client.shutdown();
  }
  await Promise.all([checkShared('Rust', scratch), run('.', 'cargo', ['nextest', 'run', '-p', 'link-common', '--features', 'tokio-runtime,auth-flows',
    '--test', 'result_sync', '--run-ignored', 'only'], api, token, scratch)]);
  await Promise.all([checkShared('Python', scratch), run('link/sdks/python', '.venv/bin/python', ['-m', 'tests.test_result_sync'], api, token, scratch)]);
  const flutter = run('link/sdks/dart/sync', 'flutter', ['test', '--no-pub', 'test/e2e/result_sync_test.dart', '-r', 'expanded'], api, token, scratch);
  const server = async () => {
    await checkShared('Dart', scratch);
    await waitFor(() => existsSync(resolve(scratch, 'restart')), 'Dart ready to reconnect', 30000);
    await restart();
    await sql("UPDATE masky.notes SET body='after-restart' WHERE message_id='b'", 'alice');
    await checkShared('Dart-reconnected', scratch);
    await waitFor(() => existsSync(resolve(scratch, 'revoke')), 'Dart SHARED ready', 65000);
    await sql("DELETE FROM masky.shared_conversation_users WHERE conversation_id='group1' AND user_id='alice'");
    writeFileSync(resolve(scratch, 'revoked'), 'done');
  };
  await Promise.all([flutter, server()]);
});
