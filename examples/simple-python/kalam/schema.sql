-- schema.sql is the single source of truth for this project's tables.
-- Run `kalam schema gen --languages python` to regenerate generated/kalam.py.

CREATE SCHEMA IF NOT EXISTS simple_python;

CREATE TYPE simple_python.note_state AS ENUM ('draft', 'published');

CREATE TABLE simple_python.notes (
  id BIGINT PRIMARY KEY DEFAULT SNOWFLAKE_ID(),
  author TEXT NOT NULL,
  body TEXT NOT NULL,
  state note_state NOT NULL,
  tags TEXT[],
  created_at TIMESTAMP NOT NULL DEFAULT NOW()
) WITH (TYPE='SHARED');
