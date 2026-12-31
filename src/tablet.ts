import { VersionedColumn, type Page } from "./column.js";
import { type Schema, normalize } from "./schema.js";
import {
  check,
  lowerBound,
  natural,
  type Cell,
  type Row,
  type Mutation,
  type Predicate,
  type TabletStats,
  type WriteResult,
} from "./types.js";

export interface TabletImage {
  keys: string[];
  columns: [string, Page][];
  revision: number;
  floor: number;
  rows: number;
}
export interface ScanRequest {
  lower?: Row;
  upper?: Row;
  after?: string;
  at: number;
  columns?: readonly string[];
  predicates?: readonly Predicate[];
  /** Sorted candidate keys for this tablet. The original filters still apply. */
  pointKeys?: readonly string[];
  size: number;
}
export interface ScanPage {
  items: { key: string; row: Row }[];
  more: boolean;
}

interface Change {
  present: boolean;
  existed: boolean;
  cells: Map<string, Cell>;
}

export class Tablet {
  private columns = new Map<string, VersionedColumn>();
  private ordinals = new Map<string, number>();
  private keys: string[] = [];
  private pending = new Set<string>();
  private base?: TabletImage;
  private rows = 0;
  private floor = 0;
  revision = 0;

  constructor(
    readonly schema: Schema,
    readonly index: number,
    readonly id: string,
    image?: TabletImage,
  ) {
    const pages = new Map(image?.columns);
    this.columns.set(
      "",
      new VersionedColumn({ name: "", type: "bool" }, pages.get("")),
    );
    for (const [name, c] of schema.columns)
      this.columns.set(name, new VersionedColumn(c, pages.get(name)));
    if (image) {
      this.base = image;
      this.keys = image.keys;
      this.ordinals = new Map(image.keys.map((key, i) => [key, i]));
      this.revision = image.revision;
      this.floor = image.floor;
      this.rows = image.rows;
    }
  }
  private at(revision = this.revision) {
    check(natural(revision, 0, this.revision), "Invalid or future revision");
    check(
      revision >= this.floor,
      "Snapshot predates the retained history",
      "SNAPSHOT_TOO_OLD",
    );
    return revision;
  }
  private live(key: string, at: number) {
    return this.columns.get("")!.read(key, this.ordinals.get(key), at) === true;
  }
  private sorted() {
    if (this.pending.size) {
      this.keys = this.keys.concat([...this.pending]).sort();
      this.pending.clear();
    }
    return this.keys;
  }

  write(ops: readonly Mutation[], revision: number): WriteResult {
    check(
      Array.isArray(ops) && natural(ops.length, 1, 100000),
      "Expected 1 to 100000 mutations",
    );
    const staged = new Map<string, Change>();
    for (const op of ops) {
      const { key, index, cells } = this.schema.mutation(op);
      check(
        index === this.index,
        "Mutation belongs to another tablet",
        "WRONG_TABLET",
      );
      let change = staged.get(key);
      if (!change) {
        const present = this.live(key, this.revision);
        change = { existed: present, present, cells: new Map() };
        staged.set(key, change);
      }
      if (op.type === "insert")
        check(!change.present, "Primary key already exists", "ALREADY_PRESENT");
      if (op.type === "update" || op.type === "delete")
        check(change.present, "Primary key does not exist", "NOT_FOUND");
      if (op.type === "delete") {
        change.present = false;
        change.cells.clear();
        continue;
      }
      if (!change.present) {
        for (const [name, c] of this.schema.columns)
          if (!cells.has(name)) {
            check(
              c.default !== undefined || c.nullable,
              `Missing value for ${name}`,
            );
            cells.set(name, normalize(c, c.default ?? null));
          }
      }
      for (const [name, value] of cells)
        if (!change.present || !this.schema.keys.has(name))
          change.cells.set(name, value);
      change.present = true;
    }
    // Only publish once every operation has seen and validated its predecessors.
    for (const [key, change] of staged) {
      if (change.present !== change.existed) {
        if (
          change.present &&
          !this.ordinals.has(key) &&
          !this.columns.get("")!.hasAfter(key, undefined, 0)
        )
          this.pending.add(key);
        this.columns.get("")!.append(key, revision, change.present);
        this.rows += change.present ? 1 : -1;
      }
      for (const [name, v] of change.cells)
        this.columns.get(name)!.append(key, revision, v);
    }
    this.revision = revision;
    return { tabletId: this.id, revision, rows: ops.length };
  }
  private project(key: string, at: number, names: readonly string[]) {
    const id = this.ordinals.get(key);
    return Object.fromEntries(
      names.map((name) => [name, this.columns.get(name)!.read(key, id, at)!]),
    ) as Row;
  }
  get(row: Row, columns?: readonly string[], revision?: number) {
    const at = this.at(revision);
    const key = this.schema.key(row);
    check(
      this.schema.route(row, key) === this.index,
      "Key belongs to another tablet",
      "WRONG_TABLET",
    );
    const projection = this.schema.projection(columns);
    return this.live(key, at) ? this.project(key, at, projection) : null;
  }
  scan(q: ScanRequest): ScanPage {
    const at = this.at(q.at);
    check(natural(q.size, 1, 65536), "Invalid page size");
    check(
      q.after === undefined || typeof q.after === "string",
      "Invalid scan cursor",
    );
    check(
      q.predicates === undefined || Array.isArray(q.predicates),
      "Expected an array of predicates",
    );
    check(
      q.pointKeys === undefined ||
        (Array.isArray(q.pointKeys) &&
          q.pointKeys.every(
            (key, i, keys) =>
              typeof key === "string" && (i === 0 || keys[i - 1] < key),
          )),
      "Expected sorted, distinct scan keys",
    );
    const projection = this.schema.projection(q.columns);
    const filters = Array.from(q.predicates ?? [], (p) => ({
      test: this.schema.predicate(p),
      col: this.columns.get(p.column)!,
    }));
    const { lo, hi } = this.schema.scanBounds(q);
    const keys = q.pointKeys ?? this.sorted();
    const items: ScanPage["items"] = [];
    const start = lowerBound(
      keys,
      (key) => key < lo || (q.after !== undefined && key <= q.after),
    );
    let bytes = 0;
    for (let i = start; i < keys.length; i++) {
      const key = keys[i];
      if (hi !== undefined && key >= hi) break;
      if (!this.live(key, at)) continue;
      const ordinal = this.ordinals.get(key);
      if (!filters.every(({ test, col }) => test(col.read(key, ordinal, at)!)))
        continue;
      if (items.length === q.size || bytes >= 4 * 1024 * 1024)
        return { items, more: true };
      const row = this.project(key, at, projection);
      items.push({ key, row });
      bytes += key.length;
      for (const value of Object.values(row))
        bytes +=
          typeof value === "string"
            ? Buffer.byteLength(value)
            : value instanceof Uint8Array
              ? value.length
              : 8;
    }
    return { items, more: false };
  }
  compact(before?: number) {
    if (before !== undefined) this.floor = this.at(before);
    return this.image();
  }
  image(): TabletImage {
    if (this.base?.revision === this.revision && this.base.floor === this.floor)
      return this.base;
    const alive = new Set<string>();
    const life = this.columns.get("")!;
    const keys = this.sorted().filter((key) => {
      if (this.live(key, this.floor)) {
        alive.add(key);
        return true;
      }
      return life.hasAfter(key, this.ordinals.get(key), this.floor);
    });
    const columns: TabletImage["columns"] = [];
    const sameKeys =
      this.base?.floor === this.floor && keys.length === this.ordinals.size;
    for (const [name, column] of this.columns) {
      const reuse = sameKeys && column.count === 0 && column.page;
      columns.push([
        name,
        reuse || column.merge(keys, this.ordinals, this.floor, alive),
      ]);
    }
    this.ordinals = new Map(keys.map((key, i) => [key, i]));
    this.keys = keys;
    return (this.base = {
      revision: this.revision,
      floor: this.floor,
      rows: this.rows,
      keys,
      columns,
    });
  }
  stats(): TabletStats {
    let baseCells = 0,
      deltaCells = 0,
      columnBytes = 0;
    for (const column of this.columns.values()) {
      deltaCells += column.count;
      if (column.page) {
        baseCells += column.page.timestamps.length;
        for (const buf of Object.values(column.page))
          columnBytes += buf?.byteLength ?? 0;
      }
    }
    return {
      tabletId: this.id,
      revision: this.revision,
      historyFloor: this.floor,
      liveRows: this.rows,
      indexedKeys: this.keys.length + this.pending.size,
      baseCells,
      deltaCells,
      columnBytes,
    };
  }
}
