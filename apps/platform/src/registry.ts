import { createCadence, type Cadence } from "@backbeat/cadence";
import type { Pool } from "@backbeat/core";
import { demoWorkflows } from "./demo/handlers.js";

/** The API and the workers must agree on workflow definitions; both build them here. */
export function buildCadence(pool: Pool): Cadence {
  return createCadence(pool, demoWorkflows(pool), { concurrency: Number(process.env.CADENCE_CONCURRENCY ?? 8) });
}
