// macOS arm64, Node 22+, Flutter, Xcode, one booted iPhone and kalam on PATH.
// Executes the real CLI template. No test code or credentials are built into it.
import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';

const read = (path) => (existsSync(path) ? readFileSync(path, 'utf8') : '');
const sim = (...args) =>
  execFileSync('xcrun', ['simctl', ...args], { encoding: 'utf8' });
const phones = Object.values(
  JSON.parse(sim('list', 'devices', 'booted', '-j')).devices,
)
  .flat()
  .filter((device) => device.name.startsWith('iPhone'));
assert.equal(
  phones.length,
  1,
  'Boot one iPhone simulator before running this test',
);
const device = phones[0].udid;
const cwd = mkdtempSync('/private/tmp/kalame2e-');
const name = 'chat' + process.pid;
const bundle = 'com.example.' + name;
const server = createServer();
await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
const url = 'http://localhost:' + server.address().port;
await new Promise((resolve) => server.close(resolve));
const processes = [];
function run(command, ...args) {
  const child = spawn(command, args, {
    cwd,
    detached: true,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  processes.push(child);
  let log = '';
  for (const stream of [child.stdout, child.stderr])
    stream.on('data', (data) => (log += data));
  return () => log;
}
function kalam(...args) {
  return execFileSync('kalam', args, {
    cwd,
    encoding: 'utf8',
    timeout: 180000,
    stdio: 'pipe',
  });
}
async function wait(label, check, seconds = 60) {
  const deadline = Date.now() + seconds * 1000;
  do {
    const value = await check();
    if (value) return value;
    await sleep(500);
  } while (Date.now() < deadline);
  throw Error('Timed out waiting for ' + label);
}

// Use Flutter's debug service to drive the same callbacks the user invokes.
// Look up the mounted State again after every cold launch.
async function connect(log) {
  const uri = await wait(
    'Flutter launch',
    () => {
      assert(
        !log().includes('plugins do not support Swift Package Manager'),
        'SwiftPM fallback',
      );
      return log().match(
        /Dart VM Service .*? (http:\/\/127\.0\.0\.1:\d+\/\S*)/,
      )?.[1];
    },
    240,
  );
  const socket = new WebSocket(uri.replace('http:', 'ws:') + 'ws');
  await new Promise((resolve, reject) => {
    socket.onopen = resolve;
    socket.onerror = () => reject(Error('Flutter debugger unavailable'));
  });
  let id = 0;
  async function rpc(method, params = {}) {
    const request = ++id;
    const reply = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(Error(method + ' timeout')), 15000);
      socket.onmessage = (event) => {
        const data = JSON.parse(event.data);
        if (data.id !== request) return;
        clearTimeout(timer);
        resolve(data);
      };
      socket.send(
        JSON.stringify({ jsonrpc: '2.0', id: request, method, params }),
      );
    });
    // Evaluation errors can contain the password expression.
    if (reply.error || reply.result.type === 'Error')
      throw Error(method + ' failed');
    return reply.result;
  }
  const isolateId = (await rpc('getVM')).isolates.find((i) =>
    i.name.startsWith('main'),
  ).id;
  const lib = (await rpc('getIsolate', { isolateId })).rootLib;
  const { classes } = await rpc('getObject', { isolateId, objectId: lib.id });
  async function state(name) {
    const objectId = classes.find((c) => c.name === name).id;
    return wait(name, async () => {
      const { instances } = await rpc('getInstances', {
        isolateId,
        objectId,
        limit: 10,
      });
      for (const { id: targetId } of instances) {
        const evaluate = async (expression) =>
          (await rpc('evaluate', { isolateId, targetId, expression }))
            .valueAsString;
        if ((await evaluate('mounted')) === 'true') return evaluate;
      }
    });
  }
  const login = await state('_StarterState');
  const password = read(cwd + '/.env')
    .match(/^KALAM_PASSWORD=(.+)$/m)[1]
    .replace(/^["']|["']$/g, '');
  await login('open(' + JSON.stringify(password) + ')');
  const chat = await state('_ChatState');
  return {
    close: () => socket.close(),
    async send(text) {
      await chat('composer.text=' + JSON.stringify(text));
      await chat('submit()');
    },
    async expectRow(text, status) {
      const check = '(context as Element).toStringDeep()';
      await wait(
        text + ' ' + status,
        async () =>
          (await chat(
            check +
              '.contains("' +
              text +
              '") && ' +
              check +
              '.contains("' +
              status +
              '")',
          )) === 'true',
      );
      console.log(text, status);
    },
  };
}

process.chdir(cwd);
let app;
let initialized = false;
let passed = false;
const sql = (statement) => kalam('-c', statement);
function count(n) {
  assert.match(
    sql('SELECT ' + name + '.count_messages()'),
    new RegExp('│ +' + n + ' +│'),
  );
}
try {
  console.log('Generating', cwd, 'on', phones[0].name);
  kalam(
    'init',
    '--yes',
    '--name',
    name,
    '--languages',
    'dart,typescript',
    '--server-url',
    url,
  );
  initialized = true;
  const dev = run('kalam', 'dev', '--agent');
  app = await connect(() => dev() + read('kalam/cli/logs/kalam.log'));
  assert.match(
    read(
      'ios/Flutter/ephemeral/Packages/FlutterGeneratedPluginSwiftPackage/Package.swift',
    ),
    /"kalam-link"/,
  );
  count(0);
  // kalam down also ends the dev supervisor and its Flutter child. Run
  // the exact same installed build independently for network testing.
  app.close();
  kalam('down');
  await wait(
    'dev shutdown',
    () => processes[0].exitCode !== null || processes[0].signalCode,
  );
  const launch = () =>
    connect(
      run(
        'flutter',
        'run',
        '--no-pub',
        '-d',
        device,
        '--use-application-binary=build/ios/iphonesimulator/Runner.app',
      ),
    );
  kalam('up');
  app = await launch();
  count(0);
  kalam('down');
  async function offline() {
    await assert.rejects(fetch(url, { signal: AbortSignal.timeout(2000) }));
  }
  await offline();
  console.log('Sending while offline');
  await app.send('Offline note');
  await app.expectRow('Offline note', 'Pending');
  app.close();
  sim('terminate', device, bundle);
  console.log('Cold restart while offline');
  app = await launch();
  await offline();
  await app.expectRow('Offline note', 'Pending');
  kalam('up');
  await app.expectRow('Offline note', 'Synced');
  count(1);
  const rows = () => sql('SELECT id, body FROM ' + name + '.messages');
  const id = rows().match(/([0-9a-f-]{36}) +│ +Offline note/)[1];
  sql('CALL ' + name + ".send_message('" + id + "', 'Offline note')");
  count(1);
  assert.equal(rows().split(id).length, 2);
  await app.send('Online note');
  await wait('online row', () => rows().includes('Online note'));
  count(2);
  sql('CALL ' + name + ".send_message('incoming', 'Server note')");
  await app.expectRow('Server note', 'Synced');
  count(3);
  console.log(
    'PASS: offline restart, reconnect, duplicate replay, online send and realtime delivery',
  );
  passed = true;
} finally {
  app?.close();
  for (const child of processes) {
    if (child.exitCode === null) {
      try {
        process.kill(-child.pid, 'SIGINT');
      } catch {}
    }
  }
  if (initialized) {
    try {
      kalam('down');
    } catch {}
    try {
      sim('uninstall', device, bundle);
    } catch {}
  }
  if (passed) {
    process.chdir('/private/tmp');
    rmSync(cwd, { recursive: true, force: true });
  } else console.error('Inspect private project logs in', cwd);
}
