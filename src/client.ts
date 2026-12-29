import { randomUUID } from "node:crypto";
import { CATALOG, validateId, type Request, type Route } from "./protocol.js";
import { Replica } from "./replica.js";
import { Schema } from "./schema.js";
import { Remote } from "./transport.js";
import type { ScanPage } from "./tablet.js";
import {
  check,
  natural,
  KuduError,
  type ConnectOptions,
  type Mutation,
  type Row,
  type Snapshot,
  type ScanOptions,
  type ReadOptions,
  type TableInfo,
  type TableSpec,
  type TabletStats,
  type WriteOptions,
  type WriteResult,
} from "./types.js";

export interface OpenOptions {
  directory?: string;
  checkpointEntries?: number;
}
export type BatchResult = { indexes: number[] } & (
  { result: WriteResult } | { error: KuduError }
);

export class KuduClient {
  private constructor(
    private route: Route,
    private voters: string[],
  ) {}
  static open(options: OpenOptions = {}): KuduClient {
    const members = ["local"];
    const replica = new Replica(
      "local",
      members,
      "embedded",
      options.directory,
      {
        heartbeatMs: 50,
        electionMs: 300,
        checkpointEntries: options.checkpointEntries ?? 2048,
      },
      async () => {
        throw new KuduError("UNAVAILABLE", "No remote voters");
      },
    );
    const route: Route = {
      async call(group, _voters, request) {
        return structuredClone(
          await replica.execute(group, structuredClone(request)),
        );
      },
      close() {
        replica.close();
      },
    };
    return new KuduClient(route, members);
  }
  static connect(options: ConnectOptions) {
    const remote = new Remote(options);
    return new KuduClient(remote, remote.members);
  }
  async createTable(spec: TableSpec): Promise<KuduTable> {
    new Schema(spec);
    const info = await this.route.call(CATALOG, this.voters, {
      kind: "create",
      spec,
      id: randomUUID().replaceAll("-", ""),
      requestId: randomUUID(),
    });
    return KuduTable.fromMetadata(this.route, info as TableInfo);
  }
  async openTable(name: string): Promise<KuduTable> {
    const info = await this.route.call(CATALOG, this.voters, {
      kind: "describe",
      name,
    });
    return KuduTable.fromMetadata(this.route, info as TableInfo);
  }
  async listTables(): Promise<string[]> {
    return (await this.route.call(CATALOG, this.voters, {
      kind: "list",
    })) as string[];
  }
  close() {
    this.route.close();
  }
  [Symbol.dispose]() {
    this.close();
  }
}

interface Cursor {
  page: ScanPage;
  index: number;
  pos: number;
}
const current = (c: Cursor) => c.page.items[c.pos];
function siftDown(heap: Cursor[], i: number) {
  while (2 * i + 1 < heap.length) {
    let child = 2 * i + 1;
    if (
      child + 1 < heap.length &&
      current(heap[child + 1]).key < current(heap[child]).key
    )
      child++;
    if (current(heap[i]).key <= current(heap[child]).key) break;
    [heap[child], heap[i]] = [heap[i], heap[child]];
    i = child;
  }
}

export class KuduTable {
  private schema: Schema;
  /** @internal */
  static fromMetadata(route: Route, metadata: TableInfo) {
    return new KuduTable(route, metadata);
  }
  private constructor(
    private route: Route,
    private metadata: TableInfo,
  ) {
    this.schema = new Schema(metadata);
  }
  get info(): TableInfo {
    return structuredClone(this.metadata);
  }
  private call<T>(i: number, request: Request) {
    const { id, voters } = this.metadata.tablets[i];
    return this.route.call(id, voters, request) as Promise<T>;
  }
  private index(key: Row) {
    return this.schema.route(key, this.schema.key(key));
  }
  tabletFor(key: Row) {
    return structuredClone(this.metadata.tablets[this.index(key)]);
  }
  insert(row: Row, options?: WriteOptions) {
    return this.write([{ type: "insert", row }], options);
  }
  upsert(row: Row, options?: WriteOptions) {
    return this.write([{ type: "upsert", row }], options);
  }
  update(key: Row, changes: Row, options?: WriteOptions) {
    return this.write([{ type: "update", key, changes }], options);
  }
  delete(key: Row, options?: WriteOptions) {
    return this.write([{ type: "delete", key }], options);
  }

  private group(ops: readonly Mutation[]) {
    check(
      Array.isArray(ops) && ops.length > 0,
      "Expected a non-empty mutation list",
    );
    const groups = new Map<number, number[]>();
    for (let i = 0; i < ops.length; i++) {
      const { index } = this.schema.mutation(ops[i]);
      if (!groups.has(index)) groups.set(index, []);
      groups.get(index)!.push(i);
    }
    return groups;
  }
  /** Publish a batch atomically within one tablet. */
  async write(
    operations: readonly Mutation[],
    options: WriteOptions = {},
  ): Promise<WriteResult> {
    const groups = this.group(operations);
    check(
      groups.size === 1,
      "Atomic writes must target one tablet",
      "WRONG_TABLET",
    );
    const requestId = options.requestId ?? randomUUID();
    validateId(requestId);
    return this.call(groups.keys().next().value!, {
      kind: "write",
      operations,
      requestId,
    });
  }
  /** Group by tablet and return each independent outcome in first-seen order. */
  async writeMany(
    operations: readonly Mutation[],
    options: WriteOptions = {},
  ): Promise<BatchResult[]> {
    const groups = this.group(operations);
    const requestId = options.requestId ?? randomUUID();
    validateId(requestId);
    return Promise.all(
      [...groups].map(async ([i, indexes]) => {
        try {
          const result = await this.call<WriteResult>(i, {
            kind: "write",
            operations: indexes.map((n) => operations[n]),
            requestId,
          });
          return { indexes, result };
        } catch (error) {
          if (!(error instanceof KuduError)) throw error;
          return { indexes, error };
        }
      }),
    );
  }

  private validate(snapshot?: Snapshot) {
    if (snapshot !== undefined)
      check(
        snapshot &&
          snapshot.tableId === this.metadata.id &&
          Array.isArray(snapshot.revisions) &&
          snapshot.revisions.length === this.schema.count &&
          this.metadata.tablets.every((_, i) => natural(snapshot.revisions[i])),
        "Invalid snapshot for this table",
      );
  }
  private async cut(indices: number[]): Promise<number[]> {
    const collect = (hold?: string, release?: string) =>
      Promise.all(
        indices.map((i) =>
          this.call<number>(i, { kind: "revision", hold, release }),
        ),
      );
    let first = await collect();
    if (indices.length <= 1) return first;
    // Monotonic revisions in two identical collections coexist between rounds.
    for (let attempt = 0; attempt < 8; attempt++) {
      const id = attempt < 3 ? undefined : randomUUID();
      if (id) first = await collect(id);
      const second = await collect(undefined, id);
      if (first.every((v, i) => v === second[i])) return first;
      first = second;
    }
    throw new KuduError(
      "UNAVAILABLE",
      "Could not obtain a stable snapshot during concurrent writes",
    );
  }
  async snapshot(): Promise<Snapshot> {
    const revisions = await this.cut(this.metadata.tablets.map((_, i) => i));
    return Object.freeze({
      tableId: this.metadata.id,
      revisions: Object.freeze(revisions),
    });
  }
  async get(key: Row, options: ReadOptions = {}): Promise<Row | null> {
    const i = this.index(key);
    this.validate(options.snapshot);
    this.schema.projection(options.columns);
    return this.call(i, {
      kind: "get",
      key,
      columns: options.columns,
      at: options.snapshot?.revisions[i],
    });
  }

  /** Merge sorted pages from selected tablets at one stable cut. */
  async *rows(options: ScanOptions = {}): AsyncGenerator<Row> {
    const {
      lower,
      upper,
      columns,
      predicates,
      snapshot,
      batchSize = 256,
      limit = Number.MAX_SAFE_INTEGER,
    } = structuredClone(options);
    this.validate(snapshot);
    check(
      natural(limit) && natural(batchSize, 1, 65536),
      "Invalid scan limit or batch size",
    );
    this.schema.projection(columns);
    check(
      predicates === undefined || Array.isArray(predicates),
      "Expected an array of predicates",
    );
    for (const p of predicates ?? []) this.schema.predicate(p);
    const lo = lower === undefined ? "" : this.schema.key(lower);
    const hi = upper === undefined ? undefined : this.schema.key(upper);
    if (!limit || (hi !== undefined && lo >= hi)) return;
    const { splits } = this.schema;
    const selected = this.schema.select(predicates ?? []);
    const indices = this.metadata.tablets.flatMap((tablet, i) => {
      if (!selected(tablet, i)) return [];
      const { range } = tablet;
      if (range < splits.length && splits[range] <= lo) return [];
      if (hi !== undefined && range > 0 && splits[range - 1] >= hi) return [];
      return [i];
    });
    const revisions = snapshot
      ? indices.map((i) => snapshot.revisions[i])
      : await this.cut(indices);
    const page = (index: number, after?: string) =>
      this.call<ScanPage>(indices[index], {
        kind: "scan",
        scan: {
          at: revisions[index],
          lower,
          upper,
          columns,
          predicates,
          size: Math.min(limit, batchSize),
          after,
        },
      });
    const heap: Cursor[] = (
      await Promise.all(
        indices.map(async (_, index) => ({
          index,
          pos: 0,
          page: await page(index),
        })),
      )
    ).filter((c) => c.page.items.length);
    for (let i = (heap.length >> 1) - 1; i >= 0; i--) siftDown(heap, i);
    let count = 0;
    while (heap.length) {
      const head = heap[0];
      const { key, row } = current(head);
      yield row;
      if (++count >= limit) return;
      if (++head.pos === head.page.items.length) {
        if (head.page.more) {
          head.page = await page(head.index, key);
          head.pos = 0;
        } else {
          const last = heap.pop()!;
          if (heap.length) heap[0] = last;
        }
      }
      siftDown(heap, 0);
    }
  }
  async scan(options?: ScanOptions): Promise<Row[]> {
    const output: Row[] = [];
    for await (const row of this.rows(options)) output.push(row);
    return output;
  }
  async stats(): Promise<TabletStats[]> {
    return Promise.all(
      this.metadata.tablets.map((_, i) =>
        this.call<TabletStats>(i, { kind: "stats" }),
      ),
    );
  }
  /** Build packed column pages. Supply a snapshot to discard older history. */
  async compact(options: { before?: Snapshot } = {}): Promise<TabletStats[]> {
    this.validate(options.before);
    if (options.before) {
      const revisions = [...options.before.revisions];
      const stats = await this.stats();
      for (const [i, stat] of stats.entries()) {
        check(
          revisions[i] <= stat.revision,
          "Cannot prune at a future revision",
        );
        check(
          revisions[i] >= stat.historyFloor,
          "Snapshot predates the retained history",
          "SNAPSHOT_TOO_OLD",
        );
      }
      options = { before: { tableId: this.metadata.id, revisions } };
    }
    return Promise.all(
      this.metadata.tablets.map((_, i) =>
        this.call<TabletStats>(i, {
          kind: "compact",
          before: options.before?.revisions[i],
          requestId: randomUUID(),
        }),
      ),
    );
  }
}
