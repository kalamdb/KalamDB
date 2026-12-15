import { createServer as tcpServer, connect } from 'node:net';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { publish, sql } from './fixture.mjs';
import { seedLargeList } from './large-list.mjs';
import { runFlutter } from './sdk.mjs';

// Gate new TCP connections until the writes made during the outage are committed.
export async function reconnect(ctx, sdk, library) {
  const large = process.env.TEST_LARGE_LIST === '1';
  if (large) await seedLargeList();
  const host = '127.0.0.1';
  const sockets = new Set();
  const tunnels = new Map();
  const key = randomUUID();
  let gate = Promise.resolve();
  let round = 1;
  let attempts = 0;
  let rejectNext = false;
  const proxy = tcpServer(async (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => socket.destroy());
    await gate;
    if (socket.destroyed) return;
    attempts++;
    if (rejectNext) {
      rejectNext = false;
      socket.destroy();
      return;
    }
    const upstream = connect(Number(new URL(ctx.api).port), host);
    tunnels.set(socket, upstream);
    socket.on('close', () => tunnels.delete(socket));
    socket.on('end', () => socket.destroy());
    upstream.on('error', () => socket.destroy());
    socket.on('close', () => upstream.destroy());
    upstream.on('close', () => socket.destroy());
    socket.pipe(upstream).pipe(socket);
  });
  const control = createServer(async (req, res) => {
    if (req.headers.authorization !== key || !['/drop', '/pause', '/live', '/filtered', '/outage', '/silent', '/hint'].includes(req.url)) {
      res.writeHead(403).end();
      return;
    }
    let release;
    try {
      if (req.url === '/silent' || req.url === '/hint') {
        if (!tunnels.size) throw Error('no connection to stall');
        for (const [client, server] of tunnels) {
          client.unpipe(server);
          server.unpipe(client);
          client.resume();
          server.resume();
        }
      }
      if (req.url === '/filtered') {
        await publish('other', 1000);
        res.end(String(round));
        return;
      }
      if (req.url === '/drop' || req.url === '/outage') {
        rejectNext = req.url === '/outage';
        if (!sockets.size) throw Error('no live connection to interrupt');
        gate = new Promise((resolve) => (release = resolve));
        for (const s of sockets) s.destroy();
      }
      round++;
      if (round === 2) {
        await sql("INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ('cora','other','member')");
      }
      await publish('other', round);
      if (large) {
        await publish('chat0', round);
        await publish('chat499', round);
      }
      await publish('direct', round);
      await publish('group1', round);
      res.end(String(round));
    } catch (error) {
      res.writeHead(500).end(String(error));
    } finally {
      release?.();
    }
  });
  await once(proxy.listen(0, host), 'listening');
  await once(control.listen(0, host), 'listening');
  try {
    await runFlutter(ctx, sdk, library, 'reconnect', {
      API: 'http://' + host + ':' + proxy.address().port,
      CONTROL: 'http://' + host + ':' + control.address().port,
      KEY: key,
    });
    console.log('TCP connections including capability requests:', attempts);
  } finally {
    control.close();
    proxy.close();
    for (const socket of sockets) socket.destroy();
  }
}
