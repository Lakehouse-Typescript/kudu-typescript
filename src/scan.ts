import { normalize, type Schema } from "./schema.js";
import {
  check,
  type Cell,
  type Predicate,
  type Row,
  type ScanOptions,
} from "./types.js";

// Bound the Cartesian product of IN lists. Larger scans keep the range plan.
const MAX_POINTS = 256;

/** Validate every predicate and bound before pruning any tablets. */
export function planScan(schema: Schema, options: ScanOptions) {
  const { predicates = [] } = options;
  check(Array.isArray(predicates), "Expected an array of predicates");
  const filters = Array.from(predicates, (p: Predicate) => ({
    test: schema.predicate(p),
    column: p.column,
  }));
  const bounds = schema.scanBounds(options);
  const points = pointKeys(schema, predicates, bounds, filters);
  return { ...bounds, points };
}

// An empty map means no match. Undefined keeps the regular range scan.
function pointKeys(
  schema: Schema,
  predicates: readonly Predicate[],
  { lo, hi, equal }: ReturnType<Schema["scanBounds"]>,
  filters: { column: string; test: (value: Cell) => boolean }[],
) {
  const choices = new Map<string, readonly Cell[]>();
  for (const p of predicates) {
    if (p.op !== "in") {
      continue;
    }
    if (!p.values.length) {
      return new Map<number, string[]>();
    }
    if (
      schema.keys.has(p.column) &&
      p.values.length < (choices.get(p.column)?.length ?? Infinity)
    ) {
      choices.set(p.column, p.values);
    }
  }
  if (!choices.size) {
    return;
  }
  let count = 1;
  const dimensions = [];
  for (const name of schema.keys) {
    const values = Object.hasOwn(equal, name)
      ? [equal[name]]
      : choices.get(name);
    if (!values || count * values.length > MAX_POINTS) {
      return;
    }
    const column = schema.column(name);
    dimensions.push({ name, values: values.map((v) => normalize(column, v)) });
    count *= values.length;
  }

  const points = new Map<number, string[]>();
  const keyFilters = filters.filter((f) => schema.keys.has(f.column));
  const seen = new Set<string>();
  const row: Row = Object.create(null);
  for (let i = 0; i < count; i++) {
    let n = i;
    for (const { name, values } of dimensions) {
      row[name] = values[n % values.length];
      n = Math.floor(n / values.length);
    }
    if (!keyFilters.every(({ column, test }) => test(row[column]))) {
      continue;
    }
    const key = schema.candidateKey(row);
    if (
      key === undefined ||
      key < lo ||
      (hi !== undefined && key >= hi) ||
      seen.has(key)
    ) {
      continue;
    }
    seen.add(key);
    const index = schema.route(row, key);
    if (!points.has(index)) {
      points.set(index, []);
    }
    points.get(index)!.push(key);
  }
  for (const keys of points.values()) {
    keys.sort();
  }
  return points;
}
