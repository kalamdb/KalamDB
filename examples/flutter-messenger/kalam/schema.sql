-- Kalam Chat • Run ./run.sh server to install or refresh this demo.
CREATE SCHEMA IF NOT EXISTS chat;

-- Messages survive disconnects and are visible to the sender and recipient.
CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  sender TEXT NOT NULL,
  recipient TEXT NOT NULL,
  body TEXT NOT NULL,
  sent_ms BIGINT NOT NULL
) WITH (TYPE='SHARED');

-- Typing and presence expire in the recipient’s STREAM partition.
CREATE TABLE IF NOT EXISTS signals (
  id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,
  at_ms BIGINT NOT NULL
) WITH (TYPE='STREAM', TTL_SECONDS=20);

CREATE OR REPLACE PROCEDURE chat.send_message(message_id TEXT NOT NULL, author TEXT NOT NULL, content TEXT NOT NULL, created_ms BIGINT NOT NULL)
LANGUAGE JAVASCRIPT SECURITY DEFINER AS $$
  if (!['maya', 'sam'].includes(ctx.actor.id) || ctx.actor.id !== input.author)
    throw new Error('Unknown sender');
  if (!input.content.trim() || input.content.length > 4000) throw new Error('Invalid message');
  const peer = ctx.actor.id === 'maya' ? 'sam' : 'maya';
  await ctx.db.execute(
    'INSERT INTO chat.messages (id, sender, recipient, body, sent_ms) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO NOTHING',
    [input.message_id, ctx.actor.id, peer, input.content, input.created_ms]
  );
$$;

CREATE OR REPLACE PROCEDURE chat.signal(event_id TEXT NOT NULL, state TEXT NOT NULL, sent BIGINT NOT NULL)
LANGUAGE JAVASCRIPT SECURITY DEFINER AS $$
  if (!['here', 'away', 'typing', 'stop'].includes(input.state)) throw new Error('Unknown event');
  const sql = ctx.actor.id === 'maya'
    ? "EXECUTE AS USER 'sam' (INSERT INTO chat.signals (id, kind, at_ms) VALUES ($1, $2, $3))"
    : "EXECUTE AS USER 'maya' (INSERT INTO chat.signals (id, kind, at_ms) VALUES ($1, $2, $3))";
  if (!['maya', 'sam'].includes(ctx.actor.id)) throw new Error('Not a participant');
  await ctx.db.execute(sql, [input.event_id, input.state, input.sent]);
$$;

-- Clients write through the two procedures above.
GRANT EXECUTE ON PROCEDURE chat.send_message TO user;
GRANT EXECUTE ON PROCEDURE chat.signal TO user;

-- The launcher handles each @once block separately on repeat runs.
-- @once Read your outgoing messages
CREATE POLICY outgoing ON chat.messages FOR SELECT TO user USING (sender = CURRENT_USER);

-- @once Read messages addressed to you
CREATE POLICY incoming ON chat.messages FOR SELECT TO user USING (recipient = CURRENT_USER);

-- @once Local demo account for the iPhone
CREATE USER 'maya' WITH PASSWORD 'MayaDemo2026!' ROLE user;

-- @once Local demo account for Android
CREATE USER 'sam' WITH PASSWORD 'SamDemo2026!' ROLE user;
