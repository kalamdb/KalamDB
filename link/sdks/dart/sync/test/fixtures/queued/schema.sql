CREATE TABLE messages (
  id TEXT PRIMARY KEY,
  body TEXT NOT NULL
) WITH (TYPE='USER');

CREATE PROCEDURE chat.send_message(message_id TEXT NOT NULL, content TEXT NOT NULL)
LANGUAGE SQL
AS $$
  INSERT INTO chat.messages (id, body) VALUES (message_id, content)
  ON CONFLICT (id) DO NOTHING
$$;

CREATE FUNCTION chat.count_messages()
RETURNS BIGINT LANGUAGE SQL
AS $$ SELECT COUNT(*) FROM chat.messages $$;
