// Each subscription owns its own result. Never publish a partially loaded snapshot.
export function beginSync(saved, ack) {
  if (ack.sync_mode !== 'replace' && (ack.sync_mode !== 'merge' || !saved))
    throw Error('Unexpected sync mode');
  if (!ack.sync_token) throw Error('Missing sync token');
  const merge = ack.sync_mode === 'merge';
  return {
    mode: ack.sync_mode,
    token: ack.sync_token,
    domain: ack.batch_control.version_domain,
    from: merge ? saved.from : undefined,
    rows: merge ? new Map(saved.rows) : new Map(),
    received: 0,
    pages: 0,
    ready: false,
  };
}

// Keep the greatest version per primary key, including on live delivery.
export function applyChange(rows, row, deleted = false) {
  const key = row.message_id;
  if (!key || !row._version) throw Error('Missing identity');
  const current = rows.get(key);
  if (current && BigInt(current._version) >= BigInt(row._version)) return;
  if (deleted) rows.delete(key);
  else rows.set(key, row);
}

export function stagePage(stage, { rows, batch_control: batch }) {
  if (stage.ready) throw Error('Sync already complete');
  for (const row of rows) {
    if (typeof row._version !== 'string' || BigInt(row._version) <= BigInt(stage.from ?? 0))
      throw Error('Missing or non-increasing version');
    applyChange(stage.rows, row);
    stage.from = row._version;
    stage.received++;
  }
  if (batch.last_seq_id !== stage.from || (batch.has_more && !rows.length))
    throw Error('Invalid page boundary');
  if (!batch.has_more && batch.status !== 'ready') throw Error('Incomplete sync');
  stage.ready = !batch.has_more;
  stage.pages++;
}
