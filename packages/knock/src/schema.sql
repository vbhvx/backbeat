-- Knock: webhook endpoints, events, deliveries and attempts. Requires the core schema (bb_jobs).

CREATE TABLE IF NOT EXISTS knock_endpoints (
  id           text PRIMARY KEY,
  url          text NOT NULL CHECK (url ~ '^https?://'),
  secret       text NOT NULL CHECK (length(secret) >= 32),
  event_types  text[] NOT NULL DEFAULT ARRAY['*'],
  enabled      boolean NOT NULL DEFAULT true,
  max_attempts integer NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 50),
  timeout_ms   integer NOT NULL DEFAULT 10000 CHECK (timeout_ms BETWEEN 100 AND 60000),
  backoff      jsonb NOT NULL DEFAULT '{"kind":"exponential","baseMs":5000,"capMs":3600000,"jitter":"full"}'::jsonb,
  description  text,
  created_at   timestamptz NOT NULL DEFAULT now()
);

-- body is the exact JSON text that is signed and sent on every attempt (INV-12).
CREATE TABLE IF NOT EXISTS knock_events (
  id         text PRIMARY KEY,
  type       text NOT NULL CHECK (type ~ '^[a-z0-9_.-]{1,100}$'),
  body       text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS knock_events_created ON knock_events (created_at DESC);

CREATE OR REPLACE FUNCTION knock_events_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'knock_events are immutable (INV-16)' USING ERRCODE = 'check_violation';
END $$;
DROP TRIGGER IF EXISTS knock_events_immutable ON knock_events;
CREATE TRIGGER knock_events_immutable BEFORE UPDATE ON knock_events FOR EACH ROW EXECUTE FUNCTION knock_events_immutable();

CREATE TABLE IF NOT EXISTS knock_deliveries (
  id          text PRIMARY KEY,
  event_id    text NOT NULL REFERENCES knock_events(id),
  endpoint_id text NOT NULL REFERENCES knock_endpoints(id),
  job_id      bigint NOT NULL REFERENCES bb_jobs(id),
  replays     integer NOT NULL DEFAULT 0,
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (event_id, endpoint_id)
);
CREATE INDEX IF NOT EXISTS knock_deliveries_endpoint ON knock_deliveries (endpoint_id, created_at DESC);
CREATE INDEX IF NOT EXISTS knock_deliveries_job ON knock_deliveries (job_id);

-- Append-only log of HTTP attempts (INV-16: replay adds rows, never rewrites them).
CREATE TABLE IF NOT EXISTS knock_attempts (
  id           bigserial PRIMARY KEY,
  delivery_id  text NOT NULL REFERENCES knock_deliveries(id),
  job_id       bigint NOT NULL,
  job_attempt  integer NOT NULL,
  status_code  integer,
  duration_ms  integer NOT NULL,
  error        text,
  response     text,
  signature_ts bigint NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS knock_attempts_delivery ON knock_attempts (delivery_id, id);

CREATE OR REPLACE FUNCTION knock_attempts_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'knock_attempts is append-only (INV-16)' USING ERRCODE = 'check_violation';
END $$;
DROP TRIGGER IF EXISTS knock_attempts_append_only ON knock_attempts;
CREATE TRIGGER knock_attempts_append_only BEFORE UPDATE ON knock_attempts FOR EACH ROW EXECUTE FUNCTION knock_attempts_append_only();
