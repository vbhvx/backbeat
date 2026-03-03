/**
 * Workflow graph validation (INV-17). A graph maps each step to the steps it depends on.
 * Returns a topological order (Kahn's algorithm, ties broken by name so it is deterministic).
 */
export class GraphError extends Error {
  readonly code = "VALIDATION";
  constructor(message: string) {
    super(message);
    this.name = "GraphError";
  }
}

export const STEP_NAME = /^[a-z][a-z0-9_-]{0,62}$/;

export function validateGraph(graph: Record<string, readonly string[]>): string[] {
  const steps = Object.keys(graph);
  if (steps.length === 0) throw new GraphError("a workflow needs at least one step");
  if (steps.length > 200) throw new GraphError("a workflow may have at most 200 steps");
  for (const s of steps) {
    if (!STEP_NAME.test(s)) throw new GraphError(`bad step name "${s}"`);
    const deps = graph[s]!;
    if (new Set(deps).size !== deps.length) throw new GraphError(`step "${s}" lists a dependency twice`);
    for (const d of deps) {
      if (d === s) throw new GraphError(`step "${s}" depends on itself`);
      if (!(d in graph)) throw new GraphError(`step "${s}" depends on unknown step "${d}"`);
    }
  }
  const indegree = new Map(steps.map((s) => [s, graph[s]!.length]));
  const dependents = new Map<string, string[]>(steps.map((s) => [s, []]));
  for (const s of steps) for (const d of graph[s]!) dependents.get(d)!.push(s);
  const ready = steps.filter((s) => indegree.get(s) === 0).sort();
  const order: string[] = [];
  while (ready.length) {
    const s = ready.shift()!;
    order.push(s);
    for (const t of dependents.get(s)!) {
      const n = indegree.get(t)! - 1;
      indegree.set(t, n);
      if (n === 0) {
        ready.push(t);
        ready.sort();
      }
    }
  }
  if (order.length !== steps.length) {
    const stuck = steps.filter((s) => !order.includes(s)).sort();
    throw new GraphError(`workflow has a cycle through: ${stuck.join(", ")}`);
  }
  return order;
}

/** Steps nothing depends on: their outputs form the run's output. */
export function sinks(graph: Record<string, readonly string[]>): string[] {
  const used = new Set(Object.values(graph).flat());
  return Object.keys(graph).filter((s) => !used.has(s)).sort();
}
