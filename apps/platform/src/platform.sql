-- Platform tables used by the demo handlers and the failure drills (not part of the libraries).
CREATE TABLE IF NOT EXISTS drill_effects (
  job_id   bigint NOT NULL,
  worker   text NOT NULL,
  attempt  integer NOT NULL,
  at       timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS drill_effects_job ON drill_effects (job_id);
