import { check, lowerBound, natural, record } from "./types.js";
import type {
  Cell,
  Column,
  HashPartition,
  Mutation,
  Predicate,
  Row,
  ScanOptions,
  TableInfo,
  TableSpec,
  TabletInfo,
} from "./types.js";

const MIN_DATE = -719162;
const widths = {
  int8: 1,
  int16: 2,
  int32: 4,
  int64: 8,
  unixtime_micros: 8,
  date: 4,
  float: 4,
  double: 8,
  bool: 1,
  decimal: 16,
  binary: 0,
  string: 0,
  varchar: 0,
};
export function width(c: Column) {
  if (c.type === "decimal")
    return c.precision! <= 9 ? 4 : c.precision! <= 18 ? 8 : 16;
  return widths[c.type];
}
function utf8(s: string): boolean {
  return typeof s === "string" && !/[\uD800-\uDFFF]/u.test(s);
}
function identifier(s: string) {
  check(
    utf8(s) && s.length > 0 && !s.includes("\0") && Buffer.byteLength(s) <= 256,
    "Expected a name of 1 to 256 UTF-8 bytes",
  );
}
export function normalize(c: Column, v: Cell): Cell {
  if (v === null && c.nullable) return null;
  switch (c.type) {
    case "string":
    case "varchar":
      if (
        typeof v === "string" &&
        utf8(v) &&
        Buffer.byteLength(v) <= 65536 &&
        (c.type === "string" || [...v].length <= c.length!)
      )
        return v;
      break;
    case "binary":
      if (v instanceof Uint8Array && v.byteLength <= 65536)
        return Uint8Array.from(v);
      break;
    case "bool":
      if (typeof v === "boolean") return v;
      break;
    case "double":
    case "float":
      if (typeof v === "number") {
        const f = c.type === "float" ? Math.fround(v) : v;
        if (Number.isFinite(f)) return f === 0 ? 0 : f;
      }
      break;
    case "decimal":
      if (
        typeof v === "bigint" &&
        (v < 0n ? -v : v) < 10n ** BigInt(c.precision!)
      )
        return v;
      break;
    case "int64":
    case "unixtime_micros":
      if (typeof v === "number" && Number.isSafeInteger(v)) v = BigInt(v);
      if (typeof v === "bigint" && BigInt.asIntN(64, v) === v) return v;
      break;
    case "date":
      if (natural(v, MIN_DATE, 2932896)) return v || 0;
      break;
    default: {
      const limit = 2 ** (8 * width(c) - 1);
      if (natural(v, -limit, limit - 1)) return v || 0;
    }
  }
  check(false, `Invalid ${c.type} value for ${c.name}`);
}

// Bias signed integers and escape embedded zeros between variable-sized key components.
function encodePart(c: Column, value: Cell, last: boolean): Buffer {
  const bytes = width(c);
  if (bytes) {
    const n = BigInt(value as number | bigint) + (1n << BigInt(bytes * 8 - 1));
    return Buffer.from(n.toString(16).padStart(bytes * 2, "0"), "hex");
  }
  const raw =
    typeof value === "string"
      ? Buffer.from(value)
      : Buffer.from(value as Uint8Array);
  if (last) return raw;
  const parts: number[] = [];
  for (const b of raw) {
    parts.push(b);
    if (!b) parts.push(1);
  }
  parts.push(0, 0);
  return Buffer.from(parts);
}

// Kudu partitions use the unsigned remainder of MurmurHash64A.
function hash64(bytes: Buffer, seed: number): bigint {
  const m = 0xc6a4a7935bd1e995n;
  const mult = (x: bigint) => BigInt.asUintN(64, x * m);
  const mix = (x: bigint) => x ^ (x >> 47n);
  let h = BigInt(seed) ^ mult(BigInt(bytes.length));
  let i = 0;
  for (; i + 8 <= bytes.length; i += 8)
    h = mult(h ^ mult(mix(mult(bytes.readBigUInt64LE(i)))));
  if (i < bytes.length) {
    for (let j = i; j < bytes.length; j++)
      h ^= BigInt(bytes[j]) << BigInt(8 * (j - i));
    h = mult(h);
  }
  return mix(mult(mix(h)));
}
export function compare(a: Cell, b: Cell): number {
  if (a === b) return 0;
  if (a === null) return -1;
  if (b === null) return 1;
  if (typeof a === "string")
    return Buffer.compare(Buffer.from(a), Buffer.from(b as string));
  if (a instanceof Uint8Array) return Buffer.compare(a, b as Uint8Array);
  return a < b ? -1 : 1;
}

function equalities(predicates: readonly Predicate[]) {
  const equal: Row = Object.create(null);
  for (const p of predicates) if (p.op === "eq") equal[p.column] = p.value;
  return equal;
}

// Carry across ff bytes, keeping the width so e.g. int32 > -1 starts at 0.
// An all-ff prefix has no finite upper bound.
function prefixEnd(prefix: Buffer) {
  const end = Buffer.from(prefix);
  for (let i = end.length - 1; i >= 0; i--) {
    end[i]++;
    if (end[i] !== 0) {
      return end.toString("hex");
    }
  }
}

// The next string or binary value appends a zero byte. It is escaped before
// another key component, and stored literally for the final component.
function afterPart(column: Column, part: Buffer, last: boolean) {
  if (width(column)) {
    return prefixEnd(part);
  }
  if (last) {
    return part.toString("hex") + "00";
  }
  return part.toString("hex", 0, part.length - 2) + "00010000";
}

export class Schema {
  readonly columns = new Map<string, Column>();
  readonly splits: string[] = [];
  readonly keys: Set<string>;
  readonly count: number;

  constructor(readonly spec: TableSpec) {
    check(record(spec), "Expected a table definition");
    identifier(spec.name);
    check(
      Array.isArray(spec.columns) && natural(spec.columns.length, 1, 1024),
      "Expected 1 to 1024 columns",
    );
    check(
      Array.isArray(spec.primaryKey) && spec.primaryKey.length > 0,
      "A primary key is required",
    );
    this.keys = new Set(spec.primaryKey);
    check(this.keys.size === spec.primaryKey.length, "Duplicate key column");
    for (const c of spec.columns as readonly Column[]) {
      check(record(c), "Expected a column definition");
      identifier(c.name);
      check(!this.columns.has(c.name), `Duplicate column ${c.name}`);
      check(
        typeof c.type === "string" && Object.hasOwn(widths, c.type),
        "Unknown column type",
      );
      check(
        c.nullable === undefined || typeof c.nullable === "boolean",
        "Invalid nullability",
      );
      if (c.type === "varchar")
        check(natural(c.length, 1, 65535), "A varchar length is required");
      if (c.type === "decimal")
        check(
          natural(c.precision, 1, 38) && natural(c.scale, 0, c.precision),
          "Invalid decimal precision or scale",
        );
      if (this.keys.has(c.name))
        check(
          !c.nullable &&
            !["bool", "float", "double"].includes(c.type) &&
            c.default === undefined,
          `Invalid key column ${c.name}`,
        );
      if (c.default !== undefined) normalize(c, c.default);
      this.columns.set(c.name, c);
    }
    for (const name of this.keys) this.column(name);
    check(
      spec.splits === undefined || Array.isArray(spec.splits),
      "Expected an array of range splits",
    );
    for (const split of spec.splits ?? []) {
      const key = this.key(split);
      check(
        !this.splits.length || this.splits.at(-1)! < key,
        "Range splits must increase strictly",
      );
      this.splits.push(key);
    }
    let count = this.splits.length + 1;
    const assigned = new Set<string>();
    check(
      spec.hash === undefined || Array.isArray(spec.hash),
      "Expected an array of hash partitions",
    );
    for (const h of spec.hash ?? []) {
      check(
        record(h) &&
          natural(h.buckets, 2) &&
          (h.seed === undefined || natural(h.seed, 0, 0xffffffff)) &&
          Array.isArray(h.columns) &&
          h.columns.length,
        "Invalid hash partition",
      );
      for (const col of h.columns) {
        check(
          this.keys.has(col) && !assigned.has(col),
          "Hash columns must be distinct key columns",
        );
        assigned.add(col);
      }
      count *= h.buckets;
    }
    check(count <= 4096, "A table supports up to 4096 tablets");
    this.count = count;
  }

  column(name: string) {
    const c = this.columns.get(name);
    check(c, `Unknown column ${String(name)}`);
    return c;
  }
  projection(names?: readonly string[]): readonly string[] {
    if (names === undefined) return [...this.columns.keys()];
    check(
      Array.isArray(names) && new Set(names).size === names.length,
      "Expected distinct column names",
    );
    for (const name of names) this.column(name);
    return names;
  }
  private encoded(row: Row, columns: readonly string[], complete = true) {
    return Buffer.concat(
      columns.map((name, i) => {
        const c = this.column(name);
        check(Object.hasOwn(row, name), `Missing key column ${name}`);
        return encodePart(
          c,
          normalize(c, row[name]),
          complete && i === columns.length - 1,
        );
      }),
    );
  }
  // Complete a partial lower bound so a split at its first possible key
  // excludes the tablet immediately to its left.
  private minimumSuffix(start: number) {
    const names = this.spec.primaryKey;
    let suffix = "";
    for (let i = start; i < names.length; i++) {
      const c = this.column(names[i]);
      if (c.type === "date" || c.type === "decimal") {
        const min =
          c.type === "date" ? MIN_DATE : 1n - 10n ** BigInt(c.precision!);
        suffix += encodePart(c, min, false).toString("hex");
      } else {
        // Biased integer minima and empty variable-sized components are zero-filled.
        suffix += "00".repeat(width(c) || (i === names.length - 1 ? 0 : 2));
      }
    }
    return suffix;
  }
  /** Intersect explicit bounds with the contiguous part of the key predicates. */
  scanBounds({ lower, upper, predicates = [] }: ScanOptions) {
    let lo = lower === undefined ? "" : this.key(lower);
    let hi = upper === undefined ? undefined : this.key(upper);
    const raise = (key: string) => {
      if (key > lo) {
        lo = key;
      }
    };
    const cap = (key?: string) => {
      if (key !== undefined && (hi === undefined || key < hi)) {
        hi = key;
      }
    };
    const equal = equalities(predicates);
    if (!predicates.length) {
      return { lo, hi, equal };
    }
    const names = this.spec.primaryKey;
    let count = 0;
    while (count < names.length && Object.hasOwn(equal, names[count])) {
      count++;
    }
    if (count === names.length) {
      const key = this.candidateKey(equal);
      if (key === undefined) {
        return { lo: "", hi: "", equal };
      }
      raise(key);
      cap(key + "00");
      return { lo, hi, equal };
    }
    const bytes = this.encoded(equal, names.slice(0, count), false);
    const prefix = bytes.toString("hex");
    if (count) {
      raise(prefix + this.minimumSuffix(count));
      cap(prefixEnd(bytes));
    }
    const column = this.column(names[count]);
    const last = count === names.length - 1;
    for (const p of predicates) {
      if (
        p.column !== column.name ||
        (p.op !== "gt" && p.op !== "gte" && p.op !== "lt" && p.op !== "lte")
      ) {
        continue;
      }
      const part = encodePart(column, normalize(column, p.value), last);
      const edge =
        p.op === "gt" || p.op === "lte"
          ? afterPart(column, part, last)
          : part.toString("hex");
      if (edge === undefined) {
        // Above the largest value is empty. At most that value adds no bound.
        if (p.op === "gt") {
          return { lo: "", hi: "", equal };
        }
      } else if (p.op === "gt" || p.op === "gte") {
        raise(prefix + edge + this.minimumSuffix(count + 1));
      } else {
        cap(prefix + edge);
      }
    }
    return { lo, hi, equal };
  }
  key(row: Row, allowValues = false) {
    check(
      record(row) &&
        (allowValues || Object.keys(row).every((n) => this.keys.has(n))),
      "Expected only primary key columns",
    );
    const key = this.candidateKey(row);
    check(key !== undefined, "Primary key exceeds 16384 bytes");
    return key;
  }
  // Valid predicate operands can combine into a key too long to store.
  candidateKey(row: Row) {
    const bytes = this.encoded(row, this.spec.primaryKey);
    return bytes.length <= 16384 ? bytes.toString("hex") : undefined;
  }
  private bucket(row: Row, h: HashPartition) {
    return Number(
      hash64(this.encoded(row, h.columns), h.seed ?? 0) % BigInt(h.buckets),
    );
  }
  select(equal: Row) {
    const hash = (this.spec.hash ?? []).map((h) =>
      h.columns.every((k) => Object.hasOwn(equal, k))
        ? this.bucket(equal, h)
        : undefined,
    );
    return (tablet: TabletInfo) =>
      hash.every(
        (bucket, i) => bucket === undefined || tablet.buckets[i] === bucket,
      );
  }
  route(row: Row, key = this.key(row, true)) {
    let bucket = 0;
    for (const h of this.spec.hash ?? [])
      bucket = bucket * h.buckets + this.bucket(row, h);
    return (
      bucket * (this.splits.length + 1) +
      lowerBound(this.splits, (k) => k <= key)
    );
  }
  table(id: string, members: string[]): TableInfo {
    const replicationFactor = this.spec.replicationFactor ?? members.length;
    check(
      natural(replicationFactor, 1, members.length),
      "Replication factor exceeds cluster membership or is invalid",
    );
    const tablets: TabletInfo[] = Array.from({ length: this.count }, (_, i) => {
      const range = i % (this.splits.length + 1);
      let q = Math.floor(i / (this.splits.length + 1));
      const buckets: number[] = [];
      for (const h of [...(this.spec.hash ?? [])].reverse()) {
        buckets.unshift(q % h.buckets);
        q = Math.floor(q / h.buckets);
      }
      const voters = Array.from(
        { length: replicationFactor },
        (_, j) => members[(i + j) % members.length],
      );
      return { id: `${id}.${i}`, voters, range, buckets };
    });
    return { ...this.spec, id, replicationFactor, tablets };
  }
  mutation(op: Mutation) {
    check(
      record(op) && ["insert", "upsert", "update", "delete"].includes(op.type),
      "Invalid mutation",
    );
    const row = op.type === "delete" || op.type === "update" ? op.key : op.row;
    const key = this.key(row, op.type === "insert" || op.type === "upsert");
    const changes =
      op.type === "delete" ? {} : op.type === "update" ? op.changes : op.row;
    check(record(changes), "Expected a row");
    if (op.type === "update")
      check(Object.keys(changes).length > 0, "An update requires changes");
    const cells = new Map<string, Cell>();
    for (const [name, value] of Object.entries(changes)) {
      check(
        op.type !== "update" || !this.keys.has(name),
        "Primary key columns are immutable",
      );
      cells.set(name, normalize(this.column(name), value));
    }
    return { key, index: this.route(row, key), cells };
  }
  predicate(p: Predicate): (value: Cell) => boolean {
    check(record(p), "Invalid predicate");
    const c = this.column(p.column);
    if (p.op === "isNull") return (v) => v === null;
    if (p.op === "isNotNull") return (v) => v !== null;
    const operand = (x: Cell) => {
      check(x !== null, "Use isNull to match nulls");
      return normalize(c, x);
    };
    if (p.op === "in") {
      check(Array.isArray(p.values), "Expected predicate values");
      const values = Array.from(p.values, operand).sort(compare);
      return (v) =>
        v !== null &&
        compare(
          values[lowerBound(values, (x) => compare(x, v) < 0)] ?? null,
          v,
        ) === 0;
    }
    check(
      "value" in p && ["eq", "ne", "gt", "gte", "lt", "lte"].includes(p.op),
      "Unknown predicate",
    );
    const target = operand(p.value);
    return (v) => {
      if (v === null) return false;
      const n = compare(v, target);
      switch (p.op) {
        case "eq":
          return n === 0;
        case "ne":
          return n !== 0;
        case "gt":
          return n > 0;
        case "gte":
          return n >= 0;
        case "lt":
          return n < 0;
        default:
          return n <= 0;
      }
    };
  }
}

export function encodePrimaryKey(spec: TableSpec, key: Row): Uint8Array {
  return Uint8Array.from(Buffer.from(new Schema(spec).key(key), "hex"));
}
