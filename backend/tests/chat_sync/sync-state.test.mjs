import test from 'node:test';
import assert from 'node:assert/strict';
import { applyChange, beginSync, stagePage } from './sync-state.mjs';

function page(rows, more = false) {
  return { rows, batch_control: {
    last_seq_id: rows.at(-1)?._version, has_more: more, status: more ? 'loading' : 'ready',
  } };
}
const ack = sync_mode => ({ sync_mode, sync_token: 'ticket', batch_control: {} });
const row = (key, version) => ({ message_id: String(key), _version: String(version) });

test('100k versions above JS safe integer range survive checkpoint, merge and replacement', () => {
  const start = 9007199254741000n;
  const state = beginSync(null, ack('replace'));
  for (let i = 0; i < 100000; i += 997) {
    const data = Array.from({ length: Math.min(997, 100000 - i) }, (_, j) =>
      row(i+j, start + BigInt((i+j) * 3)));
    stagePage(state, page(data, i + data.length < 100000));
  }
  assert.equal(state.ready, true);
  assert.equal(state.rows.size, 100000);
  const saved = { from: state.from, rows: new Map(JSON.parse(JSON.stringify([...state.rows]))) };
  const delta = beginSync(saved, ack('merge'));
  const edit = row(1, BigInt(state.from) + 2n);
  stagePage(delta, page([edit]));
  applyChange(delta.rows, row(1, BigInt(state.from) + 1n));
  assert.equal(delta.rows.size, 100000);
  assert.equal(delta.rows.get('1'), edit);
  applyChange(delta.rows, row(1, BigInt(state.from) + 3n), true);
  assert.ok(!delta.rows.has('1'));
  const fresh = beginSync(saved, ack('replace'));
  stagePage(fresh, page([row(2, 22)], true));
  assert.equal(saved.rows.size, 100000);
  assert.equal(fresh.ready, false);
  stagePage(fresh, page([row(3, 33)]));
  assert.deepEqual([...fresh.rows.keys()], ['2', '3']);
  const revoked = beginSync(saved, ack('replace'));
  stagePage(revoked, page([]));
  assert.equal(revoked.rows.size, 0);
  assert.equal(revoked.ready, true);
});

test('reject incomplete, duplicate or backwards pages', () => {
  const stage = data => stagePage(beginSync(null, ack('replace')), data);
  assert.throws(() => beginSync(null, ack('merge')), /mode/);
  assert.throws(() => stage(page([row(1, 9), row(2, 9)])), /increasing/);
  assert.throws(() => stage(page([], true)), /Invalid page/);
  assert.throws(() => stage(page([row(1, 15), row(2, 11)])), /increasing/);
});
