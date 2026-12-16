import type { KalamClient } from '../wasm/kalam_client.js';
import type { ServerMessage, VersionDomain } from './types.js';

export interface SyncCheckpoint {
  sync_token: string;
  from?: string;
  version_domain?: VersionDomain;
}

export interface SyncOptions {
  subscriptionId?: string;
  batchSize?: number;
  checkpoint?: SyncCheckpoint;
  signal?: AbortSignal;
}

export type SyncEvent =
  | (Extract<ServerMessage, { type: 'subscription_ack' }> & {
      sync_mode: 'merge' | 'replace';
      sync_token: string;
    })
  | (Extract<ServerMessage, { type: 'initial_data_batch' }> & { checkpoint?: SyncCheckpoint })
  | Extract<ServerMessage, { type: 'change' }>;

// Reserve sync requests across this client's streams. Leave headroom in
// the server's default 50-message window for live queries and heartbeats.
const budgets = new WeakMap<KalamClient, { start: number; used: number }>();

async function reserveFrame(client: KalamClient): Promise<void> {
  while (true) {
    const now = performance.now();
    const budget = budgets.get(client);
    if (!budget || now - budget.start >= 1000) {
      budgets.set(client, { start: now, used: 1 });
      return;
    }
    if (budget.used < 36) {
      budget.used++;
      return;
    }
    await new Promise(resolve => setTimeout(resolve, 1001 - (now - budget.start)));
  }
}

/** Request a page only when the reader has finished staging its predecessor. */
export async function* syncResult(
  client: KalamClient, sql: string, options: SyncOptions,
): AsyncGenerator<SyncEvent> {
  const { subscriptionId, batchSize = 1000, checkpoint: saved, signal } = options;
  if (subscriptionId === '' || !Number.isSafeInteger(batchSize) || batchSize < 1) {
    throw Error('Invalid sync options');
  }
  const pending: string[] = [];
  let buffered = 0;
  let wake: (() => void) | undefined;
  let failure: Error | undefined;
  let removed = false;
  let id: string | undefined;
  let ready = false;
  // A reader may be suspended at yield indefinitely. Release the registration
  // immediately on abort or overflow, without waiting for its next pull.
  const close = async () => {
    pending.length = buffered = 0;
    if (id && !removed) {
      removed = true;
      await client.unsubscribe(id);
    }
  };
  const abort = () => {
    wake?.();
    void close().catch(() => {});
  };
  const receive = (raw: string | null) => {
    if (raw == null) {
      // The shared manager has already discarded this registration. A new
      // stream may now own the same id, so skip the stale unsubscribe.
      removed = true;
      failure ??= Error('DELIVERY_GAP: sync registration closed');
      pending.length = buffered = 0;
    } else if (!failure) {
      if (pending.length >= 32 || (buffered += raw.length) > 64 * 1024 * 1024) {
        failure = Error('DELIVERY_GAP: sync delivery buffer full');
        abort();
      } else {
        pending.push(raw);
      }
    }
    wake?.();
  };
  signal?.addEventListener('abort', abort);
  try {
    await reserveFrame(client);
    if (signal?.aborted) return;
    id = await client.sync(sql, JSON.stringify({
      batch_size: batchSize, from: saved?.from,
      version_domain: saved?.from ? saved.version_domain : undefined,
    }), receive, subscriptionId, saved?.sync_token);
    while (!signal?.aborted) {
      if (!pending.length && !failure) {
        await new Promise<void>((resolve, reject) => {
          const timer = ready ? undefined : setTimeout(() => reject(Error('Sync page timed out')), 60000);
          wake = () => { clearTimeout(timer); resolve(); };
        });
        wake = undefined;
      }
      if (signal?.aborted) return;
      if (failure) throw failure;
      const raw = pending.shift()!;
      buffered -= raw.length;
      const event = JSON.parse(raw) as SyncEvent | Extract<ServerMessage, {type: 'error'}>;
      if (event.type === 'error') throw Error(event.code + ' ' + event.message);
      if (event.subscription_id !== id) throw Error('Unexpected sync frame');
      // Native and WASM use the same cursor validator. Pull only after the
      // caller has staged this page, keeping a slow reader off the socket loop.
      const more = event.type === 'initial_data_batch' && event.batch_control.has_more;
      if (event.type === 'initial_data_batch') ready = !more;
      yield event;
      if (more && !failure && !signal?.aborted) {
        await reserveFrame(client);
        if (!signal?.aborted && !failure) client.requestNextBatch(id);
      }
    }
  } finally {
    signal?.removeEventListener('abort', abort);
    await close();
  }
}
