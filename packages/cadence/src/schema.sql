-- Cadence: workflow runs and their steps. Requires the core schema (bb_jobs).

CREATE TABLE IF NOT EXISTS cadence_runs (
  id              text PRIMARY KEY,
  workflow        text NOT NULL,
  input           jsonb NOT NULL DEFAULT 'null'::jsonb,
  graph           jsonb NOT NULL,            -- snapshot of {step: deps[]} at start time
  state           text NOT NULL DEFAULT 'running' CHECK (state IN ('running', 'succeeded', 'failed', 'cancelled')),
  output          jsonb,
  error           text,
  idempotency_key text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  finished_at     timestamptz,
  UNIQUE (workflow, idempotency_key)
);
CREATE INDEX IF NOT EXISTS cadence_runs_created ON cadence_runs (created_at DESC);
CREATE INDEX IF NOT EXISTS cadence_runs_running ON cadence_runs (state) WHERE state = 'running';

CREATE TABLE IF NOT EXISTS cadence_steps (
  run_id      text NOT NULL REFERENCES cadence_runs(id) ON DELETE CASCADE,
  step        text NOT NULL,
  deps        text[] NOT NULL DEFAULT '{}',
  state       text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'queued', 'succeeded', 'dead', 'cancelled')),
  job_id      bigint REFERENCES bb_jobs(id),
  output      jsonb,
  executions  integer NOT NULL DEFAULT 0,  -- how many times the step function started (at-least-once)
  finished_at timestamptz,
  PRIMARY KEY (run_id, step),
  CHECK (state <> 'pending' OR job_id IS NULL),
  CHECK (state IN ('pending', 'cancelled') OR job_id IS NOT NULL)
);
CREATE INDEX IF NOT EXISTS cadence_steps_job ON cadence_steps (job_id);
CREATE INDEX IF NOT EXISTS cadence_steps_queued ON cadence_steps (state) WHERE state IN ('queued', 'dead');

-- INV-19: a step's output is written once; a succeeded step never changes again.
CREATE OR REPLACE FUNCTION cadence_steps_guard() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF OLD.state = 'succeeded' AND (NEW.state <> 'succeeded' OR NEW.output IS DISTINCT FROM OLD.output) THEN
    RAISE EXCEPTION 'cadence step %/% already succeeded', OLD.run_id, OLD.step USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS cadence_steps_guard ON cadence_steps;
CREATE TRIGGER cadence_steps_guard BEFORE UPDATE ON cadence_steps FOR EACH ROW EXECUTE FUNCTION cadence_steps_guard();
