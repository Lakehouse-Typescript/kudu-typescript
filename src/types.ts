export type Cell = null | boolean | number | bigint | string | Uint8Array;
export type Row = Record<string, Cell>;
export type ColumnType =
  | "int8"
  | "int16"
  | "int32"
  | "int64"
  | "float"
  | "double"
  | "bool"
  | "string"
  | "varchar"
  | "binary"
  | "date"
  | "unixtime_micros"
  | "decimal";
export interface Column {
  name: string;
  type: ColumnType;
  nullable?: boolean;
  default?: Cell;
  length?: number;
  precision?: number;
  scale?: number;
}
export interface HashPartition {
  columns: readonly string[];
  buckets: number;
  seed?: number;
}
export interface TableSpec {
  name: string;
  columns: readonly Column[];
  primaryKey: readonly string[];
  /** Full keys. Each split begins a new inclusive range. */
  splits?: readonly Row[];
  hash?: readonly HashPartition[];
  replicationFactor?: number;
}
export interface TabletInfo {
  id: string;
  voters: readonly string[];
  range: number;
  buckets: readonly number[];
}
export interface TableInfo extends TableSpec {
  id: string;
  tablets: readonly TabletInfo[];
  replicationFactor: number;
}
export type Mutation =
  | { type: "insert" | "upsert"; row: Row }
  | { type: "update"; key: Row; changes: Row }
  | { type: "delete"; key: Row };

export type Predicate =
  | {
      column: string;
      op: "eq" | "ne" | "gt" | "gte" | "lt" | "lte";
      value: Cell;
    }
  | { column: string; op: "in"; values: readonly Cell[] }
  | { column: string; op: "isNull" | "isNotNull" };

export interface Snapshot {
  readonly tableId: string;
  readonly revisions: readonly number[];
}
export interface ReadOptions {
  snapshot?: Snapshot;
  columns?: readonly string[];
}
export interface ScanOptions extends ReadOptions {
  /** Inclusive lower bound and exclusive upper bound. */
  lower?: Row;
  upper?: Row;
  predicates?: readonly Predicate[];
  limit?: number;
  batchSize?: number;
}
export interface WriteOptions {
  /** Reuse the same ID and payload to retry an ambiguous write. */
  requestId?: string;
}
export interface WriteResult {
  tabletId: string;
  revision: number;
  rows: number;
}
export interface TabletStats {
  tabletId: string;
  revision: number;
  historyFloor: number;
  liveRows: number;
  indexedKeys: number;
  baseCells: number;
  deltaCells: number;
  columnBytes: number;
}
export type ErrorCode =
  | "INVALID_ARGUMENT"
  | "ALREADY_PRESENT"
  | "NOT_FOUND"
  | "SNAPSHOT_TOO_OLD"
  | "WRONG_TABLET"
  | "NOT_LEADER"
  | "UNAVAILABLE"
  | "CLOSED"
  | "CORRUPTION"
  | "IO_ERROR"
  | "LOCKED"
  | "UNAUTHORIZED"
  | "CONFLICT";

export class KuduError extends Error {
  override name = "KuduError";
  constructor(
    readonly code: ErrorCode,
    message: string,
    readonly leader?: string,
  ) {
    super(message);
  }
}
export function check(
  condition: unknown,
  message: string,
  code: ErrorCode = "INVALID_ARGUMENT",
): asserts condition {
  if (!condition) throw new KuduError(code, message);
}
export function record(value: unknown): value is Record<string, unknown> {
  return (
    value !== null &&
    typeof value === "object" &&
    (Object.getPrototypeOf(value) === Object.prototype ||
      Object.getPrototypeOf(value) === null)
  );
}
export function natural(
  value: unknown,
  min = 0,
  max = Number.MAX_SAFE_INTEGER,
): value is number {
  return (
    typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value >= min &&
    value <= max
  );
}
export function lowerBound<T>(
  items: ArrayLike<T>,
  before: (item: T) => boolean,
  lo = 0,
  hi = items.length,
): number {
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    if (before(items[mid])) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

export interface RaftStatus {
  group: string;
  node: string;
  role: "leader" | "candidate" | "follower";
  term: number;
  leader?: string;
  lastIndex: number;
  commitIndex: number;
  appliedIndex: number;
  checkpointIndex: number;
  healthy: boolean;
}

export interface ConnectOptions {
  clusterId: string;
  nodes: Record<string, string>;
  clientToken: string;
  timeoutMs?: number;
  rpcTimeoutMs?: number;
}
