-- Backbeat core schema: the job queue. Idempotent (safe to run on every start).

CREATE TABLE IF NOT EXISTS bb_queues (
  name        text PRIMARY KEY CHECK (name ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
  paused      boolean NOT NULL DEFAULT false,
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS bb_jobs (
  id               bigserial PRIMARY KEY,
  queue            text NOT NULL CHECK (queue ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
  kind             text NOT NULL CHECK (length(kind) BETWEEN 1 AND 128),
  payload          jsonb NOT NULL DEFAULT '{}'::jsonb,
  priority         integer NOT NULL DEFAULT 0,
  state            text NOT NULL DEFAULT 'available'
                     CHECK (state IN ('available', 'running', 'succeeded', 'dead', 'cancelled')),
  run_at           timestamptz NOT NULL DEFAULT now(),
  attempts         integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
  max_attempts     integer NOT NULL DEFAULT 5 CHECK (max_attempts >= 1),
  attempt_budget   integer NOT NULL DEFAULT 5 CHECK (attempt_budget >= 1),
  backoff          jsonb NOT NULL DEFAULT '{"kind":"exponential","baseMs":1000,"capMs":300000,"jitter":"full"}'::jsonb,
  visibility_ms    integer NOT NULL DEFAULT 30000 CHECK (visibility_ms BETWEEN 100 AND 86400000),
  lease_token      uuid,
  lease_owner      text,
  lease_expires_at timestamptz,
  idempotency_key  text CHECK (idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 255),
  result           jsonb,
  last_error       text,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  started_at       timestamptz,
  finished_at      timestamptz,
  CONSTRAINT bb_jobs_attempts_le_max CHECK (attempts <= max_attempts),
  -- INV-1: a job holds a lease if and only if it is running.
  CONSTRAINT bb_jobs_lease_iff_running CHECK ((state = 'running') = (lease_token IS NOT NULL AND lease_expires_at IS NOT NULL)),
  CONSTRAINT bb_jobs_idem UNIQUE (queue, idempotency_key)
);

CREATE INDEX IF NOT EXISTS bb_jobs_claim ON bb_jobs (queue, priority DESC, run_at, id) WHERE state = 'available';
CREATE INDEX IF NOT EXISTS bb_jobs_lease ON bb_jobs (lease_expires_at) WHERE state = 'running';
CREATE INDEX IF NOT EXISTS bb_jobs_dead ON bb_jobs (queue, finished_at DESC) WHERE state = 'dead';
CREATE INDEX IF NOT EXISTS bb_jobs_finished ON bb_jobs (finished_at) WHERE state IN ('succeeded', 'cancelled');
CREATE INDEX IF NOT EXISTS bb_jobs_queue_id ON bb_jobs (queue, id DESC);

-- INV-8: the job state machine, enforced in the database so no code path (or operator) can skip it.
CREATE OR REPLACE FUNCTION bb_jobs_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.attempts < OLD.attempts THEN
    RAISE EXCEPTION 'bb_jobs %: attempts may not decrease (% -> %)', OLD.id, OLD.attempts, NEW.attempts
      USING ERRCODE = 'check_violation';
  END IF;
  IF OLD.state = NEW.state THEN
    IF OLD.state IN ('succeeded', 'cancelled') THEN
      RAISE EXCEPTION 'bb_jobs %: % is terminal', OLD.id, OLD.state USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
  END IF;
  IF (OLD.state = 'available' AND NEW.state IN ('running', 'cancelled'))
     OR (OLD.state = 'running' AND NEW.state IN ('succeeded', 'available', 'dead'))
     OR (OLD.state = 'dead' AND NEW.state IN ('available', 'cancelled')) THEN
    RETURN NEW;
  END IF;
  RAISE EXCEPTION 'bb_jobs %: illegal transition % -> %', OLD.id, OLD.state, NEW.state
    USING ERRCODE = 'check_violation';
END $$;

DROP TRIGGER IF EXISTS bb_jobs_transition ON bb_jobs;
CREATE TRIGGER bb_jobs_transition BEFORE UPDATE ON bb_jobs
  FOR EACH ROW EXECUTE FUNCTION bb_jobs_transition();

-- One row per claim. The attempt number is the job's attempts counter at claim time.
CREATE TABLE IF NOT EXISTS bb_attempts (
  job_id      bigint NOT NULL REFERENCES bb_jobs(id) ON DELETE CASCADE,
  attempt     integer NOT NULL CHECK (attempt >= 1),
  worker      text NOT NULL,
  lease_token uuid NOT NULL,
  outcome     text NOT NULL DEFAULT 'running' CHECK (outcome IN ('running', 'succeeded', 'failed', 'lease_expired', 'lease_lost')),
  error       text,
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  PRIMARY KEY (job_id, attempt)
);

CREATE TABLE IF NOT EXISTS bb_schedules (
  name        text PRIMARY KEY CHECK (name ~ '^[a-z0-9][a-z0-9._-]{0,62}$'),
  queue       text NOT NULL,
  kind        text NOT NULL,
  payload     jsonb NOT NULL DEFAULT '{}'::jsonb,
  cron        text,
  every_ms    integer CHECK (every_ms IS NULL OR every_ms >= 1000),
  enabled     boolean NOT NULL DEFAULT true,
  next_run_at timestamptz NOT NULL,
  last_run_at timestamptz,
  last_job_id bigint,
  created_at  timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT bb_schedules_one_rule CHECK ((cron IS NULL) <> (every_ms IS NULL))
);
