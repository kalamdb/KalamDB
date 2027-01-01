// node link/tests/join/verify.mjs target/debug/kalamdb-server --join
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { isolated, sql, waitFor } from '../../../backend/tests/chat_sync/fixture.mjs';

const query = 'SELECT m.body, p.label FROM masky.rooms r JOIN masky.posts m ON r.id=m.room_id JOIN masky.authors p ON m.sender=p.id WHERE r.id=42';
const sdks = (process.env.KALAM_JOIN_SDKS ?? 'typescript,python,dart').split(',');
const dist = resolve(process.env.KALAM_JOIN_TS_DIST ?? 'link/sdks/typescript/client/dist');

// Run this same client code in Node and (optionally) real Chromium.
async function openClient({ api, token, query, moduleUrl, report }) {
  const { Auth, createClient } = await import(moduleUrl);
  const client = createClient({ url: api, authProvider: async () => Auth.jwt(token) });
  try {
    const stop = await client.live(query, rows => {
      const snapshot = rows.map(row => [row.body.asString(), row.label.asString()]).sort();
      (report ?? globalThis.report)(snapshot);
    }, { batchSize: 1, onError: e => console.error('live error', e) });
    return {
      cancel: async () => { await stop(); return client.getSubscriptionCount(); },
      close: () => client.shutdown(),
    };
  } catch (error) {
    await client.shutdown();
    throw error;
  }
}

async function typescript(sdk, { api, token, scratch }) {
  let step = 0;
  const report = rows => writeFileSync(resolve(scratch, sdk + '-' + step++), JSON.stringify(rows));
  let browser;
  let client;
  try {
    if (sdk === 'browser') {
      const { chromium } = await import(pathToFileURL(resolve(dist, '../node_modules/playwright/index.mjs')));
      browser = await chromium.launch({ executablePath: process.env.KALAM_JOIN_CHROMIUM });
      const page = await browser.newPage();
      page.on('pageerror', error => console.error(error));
      page.on('console', msg => {
        if (msg.type() === 'error') console.error(msg.text().replaceAll(token, '[redacted]'));
      });
      await page.exposeFunction('report', report);
      await page.route(api + '/sdk/**', route => {
        const name = new URL(route.request().url()).pathname.slice('/sdk/'.length);
        const path = resolve(dist, name);
        if (!path.startsWith(dist + '/') || !/\.(js|wasm)$/.test(name)) return route.abort();
        return route.fulfill({ path, contentType: name.endsWith('.wasm') ? 'application/wasm' : 'text/javascript' });
      });
      await page.goto(api + '/v1/api/healthcheck');
      const handle = await page.evaluateHandle(openClient, { api, token, query, moduleUrl: api + '/sdk/src/index.js' });
      client = { cancel: () => handle.evaluate(c => c.cancel()), close: () => handle.evaluate(c => c.close()) };
    } else {
      client = await openClient({api, token, query, report, moduleUrl: pathToFileURL(resolve(dist, 'src/index.js')).href});
    }
    await waitFor(() => existsSync(resolve(scratch, 'cancel')), 'cancel', 60000);
    assert.equal(await client.cancel(), 0);
    writeFileSync(resolve(scratch, sdk + '-closed'), '');
    await waitFor(() => existsSync(resolve(scratch, 'done')), 'done', 10000);
  } finally {
    try { await client?.close(); } finally { await browser?.close(); }
  }
}

function native(sdk, {api, token, scratch}) {
  const python = sdk === 'python';
  assert.ok(python || sdk === 'dart');
  return new Promise((accept, reject) => {
    const child = spawn(python ? 'link/sdks/python/.venv/bin/python' : 'flutter',
      python ? ['link/tests/join/verify.py'] : ['test','--no-pub','test/e2e/subscription/join_test.dart','-r','expanded'], {
        cwd: python ? '.' : 'link/sdks/dart/link', stdio: 'inherit', timeout: 80000,
        env: { ...process.env, KALAM_JOIN_URL: api, KALAM_JOIN_TOKEN: token, KALAM_JOIN_SQL: query,
          KALAM_JOIN_SCRATCH: scratch, KALAM_LINK_TEST_LIBRARY: process.env.KALAM_LINK_TEST_LIBRARY ?? resolve('target/debug/libkalam_link_dart.dylib') },
      });
    child.once('error', reject);
    child.once('exit', code => code === 0 ? accept() : reject(Error(sdk + ' exited ' + code)));
  });
}

async function verify({ scratch, restart }) {
  let step = 0;
  async function expectSnapshot() {
    const expected = (await sql(query, 'alice')).rows.sort();
    for (const sdk of sdks) {
      const file = resolve(scratch, sdk + '-' + step);
      await waitFor(() => existsSync(file), sdk + ' step ' + step, 20000);
      assert.deepEqual(JSON.parse(readFileSync(file, 'utf8')), expected, sdk + ' step ' + step);
    }
    console.log('PASS', sdks.join(', '), 'step', step++, 'matches SQL');
  }
  await expectSnapshot();
  await sql("UPDATE masky.authors SET label='renamed' WHERE id=7");
  await expectSnapshot();
  await sql("INSERT INTO masky.posts VALUES (4,42,15,'d')", 'alice');
  await expectSnapshot();
  // Every SDK needs three persistent routes and, during replacement, one temporary slot.
  for (let attempt = 0; attempt <= 100; ++attempt) {
    const { rows } = await sql("SELECT subscription_id FROM system.live WHERE namespace_id='masky'");
    if (rows.length === 3 * sdks.length) break;
    assert.ok(attempt < 100, 'temporary routes not released');
    await sleep(25);
  }
  await restart();
  await expectSnapshot();
  await sql("DELETE FROM masky.authors WHERE id=7");
  await expectSnapshot();
  await sql("UPDATE masky.posts SET sender=15 WHERE id=3", 'alice');
  await expectSnapshot();
  // Revoke and restore SHARED access without editing the USER rows.
  await sql("UPDATE masky.authors SET owner_id='bob' WHERE id=15");
  await expectSnapshot();
  await sql("UPDATE masky.authors SET owner_id='alice' WHERE id=15");
  await expectSnapshot();
  await sql("UPDATE masky.posts SET sender=NULL WHERE id=3", 'alice');
  await expectSnapshot();
  await sql("DELETE FROM masky.rooms WHERE id=42", 'alice');
  await expectSnapshot();
  await sql("INSERT INTO masky.rooms VALUES (42)", 'alice');
  await expectSnapshot();
  writeFileSync(resolve(scratch, 'cancel'), '');
  for (const sdk of sdks) await waitFor(() => existsSync(resolve(scratch, sdk + '-closed')), sdk + ' close', 5000);
  for (let tries = 0; tries < 100; ++tries) {
    const { rows } = await sql("SELECT subscription_id FROM system.live WHERE namespace_id='masky'");
    if (!rows.length) {
      console.log('PASS all routes released while connections remain open');
      return;
    }
    await sleep(25);
  }
  assert.fail('leaked subscription');
}

await isolated(async context => {
  await sql("CREATE TABLE masky.rooms (id INT PRIMARY KEY) WITH (TYPE='USER')");
  await sql("CREATE TABLE masky.posts (id INT PRIMARY KEY, room_id INT, sender INT, body TEXT) WITH (TYPE='USER')");
  await sql("CREATE TABLE masky.authors (id INT PRIMARY KEY, label TEXT, owner_id TEXT) WITH (TYPE='SHARED')");
  await sql("CREATE POLICY author_read ON masky.authors FOR SELECT TO user USING (owner_id = CURRENT_USER)");
  await sql("INSERT INTO masky.rooms VALUES (42)", 'alice');
  await sql("INSERT INTO masky.posts VALUES (1,42,7,'a'),(2,42,7,'b'),(3,42,9,'c')", 'alice');
  await sql("INSERT INTO masky.authors VALUES (7,'first','alice'),(9,'second','alice'),(15,'third','alice')");
  const clients = sdks.map(sdk => ['typescript', 'browser'].includes(sdk) ? typescript(sdk, context) : native(sdk, context));
  const run = verify(context).finally(() => writeFileSync(resolve(context.scratch, 'done'), ''));
  await Promise.all([run, ...clients]);
});
