-- Railyard: tasks assigned to workers under leases with fencing tokens. Independent of the jobs schema.

-- One sequence for every assignment: tokens are globally increasing, so per task they strictly increase (INV-Y2).
CREATE SEQUENCE IF NOT EXISTS ry_fence_seq;

CREATE TABLE IF NOT EXISTS ry_workers (
  id             text PRIMARY KEY,
  capacity       integer NOT NULL CHECK (capacity BETWEEN 1 AND 1000),
  last_heartbeat timestamptz NOT NULL DEFAULT now(),
  registered_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ry_tasks (
  id               bigserial PRIMARY KEY,
  kind             text NOT NULL,
  payload          jsonb NOT NULL DEFAULT '{}'::jsonb,
  state            text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'assigned', 'succeeded', 'failed')),
  attempts         integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts     integer NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
  lease_ms         integer NOT NULL DEFAULT 10000 CHECK (lease_ms >= 50),
  retry_delay_ms   integer NOT NULL DEFAULT 0 CHECK (retry_delay_ms >= 0),
  run_at           timestamptz NOT NULL DEFAULT now(),
  assigned_worker  text,
  fence_token      bigint,
  lease_expires_at timestamptz,
  idempotency_key  text UNIQUE,
  result           jsonb,
  last_error       text,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  finished_at      timestamptz,
  CHECK (attempts <= max_attempts),
  CHECK ((state = 'assigned') = (assigned_worker IS NOT NULL AND fence_token IS NOT NULL AND lease_expires_at IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ry_tasks_pending ON ry_tasks (run_at, id) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS ry_tasks_lease ON ry_tasks (lease_expires_at) WHERE state = 'assigned';
CREATE INDEX IF NOT EXISTS ry_tasks_worker ON ry_tasks (assigned_worker) WHERE state = 'assigned';

-- INV-Y8: succeeded and failed are final; pending <-> assigned only through the allowed paths.
CREATE OR REPLACE FUNCTION ry_tasks_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.state IN ('succeeded', 'failed') AND (NEW.state <> OLD.state OR NEW.result IS DISTINCT FROM OLD.result) THEN
    RAISE EXCEPTION 'task % is % and cannot change (INV-Y8)', OLD.id, OLD.state USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.state <> OLD.state AND NOT (
       (OLD.state = 'pending'  AND NEW.state = 'assigned') OR
       (OLD.state = 'assigned' AND NEW.state IN ('pending', 'succeeded', 'failed'))) THEN
    RAISE EXCEPTION 'illegal task transition % -> %', OLD.state, NEW.state USING ERRCODE = 'check_violation';
  END IF;
  IF NEW.fence_token IS NOT NULL AND OLD.fence_token IS NOT NULL AND NEW.fence_token < OLD.fence_token THEN
    RAISE EXCEPTION 'fencing token moved backward (INV-Y2)' USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS ry_tasks_transition ON ry_tasks;
CREATE TRIGGER ry_tasks_transition BEFORE UPDATE ON ry_tasks FOR EACH ROW EXECUTE FUNCTION ry_tasks_transition();

-- One row per assignment: who held the task, under which token, and how it ended.
CREATE TABLE IF NOT EXISTS ry_attempts (
  task_id     bigint NOT NULL REFERENCES ry_tasks(id),
  attempt     integer NOT NULL,
  worker      text NOT NULL,
  fence_token bigint NOT NULL,
  outcome     text NOT NULL DEFAULT 'running' CHECK (outcome IN ('running', 'succeeded', 'failed', 'lease_expired')),
  error       text,
  assigned_at timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  PRIMARY KEY (task_id, attempt)
);

-- A protected resource that honours fencing tokens (INV-Y4).
CREATE TABLE IF NOT EXISTS ry_resources (
  key        text PRIMARY KEY,
  last_token bigint NOT NULL,
  value      jsonb,
  updated_at timestamptz NOT NULL DEFAULT now()
);
