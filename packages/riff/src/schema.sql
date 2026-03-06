-- Riff: partitioned append-only log with consumer groups. Independent of the jobs schema.

CREATE TABLE IF NOT EXISTS riff_topics (
  name       text PRIMARY KEY CHECK (name ~ '^[a-zA-Z0-9_.-]{1,100}$'),
  partitions integer NOT NULL CHECK (partitions BETWEEN 1 AND 256),
  created_at timestamptz NOT NULL DEFAULT now()
);

-- next_offset is the append cursor. Locking this row serialises producers on one partition.
CREATE TABLE IF NOT EXISTS riff_partitions (
  topic       text NOT NULL REFERENCES riff_topics(name),
  partition   integer NOT NULL,
  next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
  PRIMARY KEY (topic, partition)
);

CREATE TABLE IF NOT EXISTS riff_records (
  topic      text NOT NULL,
  partition  integer NOT NULL,
  "offset"   bigint NOT NULL CHECK ("offset" >= 0),
  key        text,
  value      jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (topic, partition, "offset"),
  FOREIGN KEY (topic, partition) REFERENCES riff_partitions(topic, partition)
);

CREATE OR REPLACE FUNCTION riff_records_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'riff_records are append-only (INV-R3)' USING ERRCODE = 'check_violation';
END $$;
DROP TRIGGER IF EXISTS riff_records_append_only ON riff_records;
CREATE TRIGGER riff_records_append_only BEFORE UPDATE OR DELETE ON riff_records FOR EACH ROW EXECUTE FUNCTION riff_records_append_only();

CREATE TABLE IF NOT EXISTS riff_groups (
  group_id   text NOT NULL,
  topic      text NOT NULL REFERENCES riff_topics(name),
  generation integer NOT NULL DEFAULT 0,
  session_ms integer NOT NULL DEFAULT 10000 CHECK (session_ms >= 50),
  PRIMARY KEY (group_id, topic)
);

CREATE TABLE IF NOT EXISTS riff_members (
  group_id       text NOT NULL,
  topic          text NOT NULL,
  member_id      text NOT NULL,
  last_heartbeat timestamptz NOT NULL DEFAULT now(),
  joined_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (group_id, topic, member_id),
  FOREIGN KEY (group_id, topic) REFERENCES riff_groups(group_id, topic)
);

CREATE TABLE IF NOT EXISTS riff_assignments (
  group_id  text NOT NULL,
  topic     text NOT NULL,
  partition integer NOT NULL,
  member_id text NOT NULL,
  PRIMARY KEY (group_id, topic, partition),
  FOREIGN KEY (group_id, topic, member_id) REFERENCES riff_members(group_id, topic, member_id) ON DELETE CASCADE
);

-- next_offset: the next offset the group will read (last processed + 1).
CREATE TABLE IF NOT EXISTS riff_commits (
  group_id    text NOT NULL,
  topic       text NOT NULL,
  partition   integer NOT NULL,
  next_offset bigint NOT NULL CHECK (next_offset >= 0),
  generation  integer NOT NULL,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (group_id, topic, partition)
);
