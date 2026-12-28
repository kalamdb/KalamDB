import { setTimeout as sleep } from 'node:timers/promises';
import { sql, connect, subscribe, waitFor, inbox, publish } from './fixture.mjs';

export async function seedLargeList() {
  for (let i = 0; i < 500; i += 50) {
    const ids = Array.from({ length: 50 }, (_, j) => 'chat' + (i + j));
    await sql(
      'INSERT INTO masky.shared_conversation_users (user_id,conversation_id,member_role) VALUES ' +
        ids.map((id) => "('alice','" + id + "','member')").join(','),
    );
    await sql(
      'INSERT INTO masky.shared_conversations (conversation_id,title,latest_message_id,preview,message_revision,members_revision) VALUES ' +
        ids.map((id) => "('" + id + "','" + id + "','m1','test',1,1)").join(','),
    );
  }
}

export async function largeList() {
  await seedLargeList();
  const client = await connect('alice');
  const feed = await subscribe(client, 'all', inbox, { batch_size: 64 });
  for (let i = 0; i < 20; i++) {
    const last = feed().at(-1);
    if (!last.batch_control?.has_more) break;
    const count = feed().length;
    client.send({
      type: 'next_batch',
      subscription_id: 'all',
      last_seq_id: last.batch_control.last_seq_id,
    });
    await waitFor(() => feed().length > count, 'next');
  }
  const all = feed()
    .flatMap((e) => e.rows ?? [])
    .map((r) => r.conversation_id);
  console.log(
    'list rows',
    all.length,
    'distinct',
    new Set(all).size,
    'outsider?',
    all.includes('other'),
    'pages',
    feed().length - 1,
  );
  if (all.length !== 502 || new Set(all).size !== 502 || all.includes('other'))
    throw Error('list incomplete');
  await publish('chat0', 2);
  await publish('chat499', 2);
  await publish('other', 2);
  await sleep(900);
  const changes = feed()
    .filter((e) => e.type === 'change')
    .flatMap((e) => e.rows)
    .map((r) => r.conversation_id)
    .sort();
  console.log('updates', changes);
  if (changes.join(',') !== 'chat0,chat499') throw Error('updates missing');
}
