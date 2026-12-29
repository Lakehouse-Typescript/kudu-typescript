import { createHash } from "node:crypto";
import { serialize, deserialize } from "node:v8";
import {
  check,
  KuduError,
  natural,
  record,
  type Mutation,
  type Row,
  type TableInfo,
  type TableSpec,
  type TabletStats,
  type WriteResult,
} from "./types.js";
import type { StateMachine } from "./raft.js";
import { Schema } from "./schema.js";
import {
  Tablet,
  type ScanPage,
  type ScanRequest,
  type TabletImage,
} from "./tablet.js";

export const CATALOG = "catalog";
export type Command = { requestId: string } & (
  | { kind: "create"; spec: TableSpec; id: string }
  | { kind: "write"; operations: readonly Mutation[] }
  | { kind: "compact"; before?: number }
);
export interface Proposal {
  command: Command;
  digest: string;
}
export type Query =
  | { kind: "describe"; name: string }
  | { kind: "list" }
  | { kind: "revision"; hold?: string; release?: string }
  | { kind: "stats" }
  | { kind: "get"; key: Row; columns?: readonly string[]; at?: number }
  | { kind: "scan"; scan: ScanRequest };
export type Request = Command | Query;
type Outcome = TableInfo | WriteResult | TabletStats;
export type Response = Outcome | string[] | number | Row | null | ScanPage;
export interface Route {
  call(
    group: string,
    voters: readonly string[],
    request: Request,
  ): Promise<Response>;
  close(): void;
}
export type Result =
  { value: Outcome } | { error: Pick<KuduError, "code" | "message"> };
interface Receipt {
  fingerprint: string;
  result: Result;
}
interface Image {
  receipts: Map<string, Receipt>;
  tables?: TableInfo[];
  tablet?: TabletImage;
}

export function encode(value: unknown): string {
  return JSON.stringify(value, function (k, v) {
    const source = this[k];
    if (typeof source === "bigint") return "\0i" + source;
    if (source instanceof Uint8Array)
      return "\0b" + Buffer.from(source).toString("base64");
    if (typeof v === "string" && v.startsWith("\0")) return "\0" + v;
    if (typeof v === "number")
      check(Number.isFinite(v), "Expected a finite number");
    return v;
  });
}
export function decode(text: string) {
  return JSON.parse(text, (_, v) => {
    if (typeof v !== "string" || !v.startsWith("\0")) return v;
    if (v[1] === "\0") return v.slice(1);
    if (v[1] === "i") return BigInt(v.slice(2));
    if (v[1] === "b") return Uint8Array.from(Buffer.from(v.slice(2), "base64"));
    check(false, "Invalid encoded value");
  });
}
export function prepare(command: Command): Proposal {
  validateId(command.requestId);
  const canonical = (v: unknown, depth = 0): unknown => {
    check(depth <= 12, "Unexpected command nesting");
    if (Array.isArray(v)) return v.map((item) => canonical(item, depth + 1));
    if (record(v))
      return Object.fromEntries(
        Object.keys(v)
          .sort()
          .map((k) => [k, canonical(v[k], depth + 1)]),
      );
    check(
      v == null ||
        typeof v === "boolean" ||
        typeof v === "string" ||
        typeof v === "number" ||
        typeof v === "bigint" ||
        v instanceof Uint8Array,
      "Invalid command value",
    );
    return v;
  };
  const digest = createHash("sha256")
    .update(encode(canonical(command)))
    .digest("hex");
  return { command, digest };
}
export function validateId(id: string) {
  check(
    typeof id === "string" && id.length > 0 && id.length <= 256,
    "Expected a request ID of 1 to 256 characters",
  );
}

export class Machine implements StateMachine<Proposal, Result> {
  private tables = new Map<string, TableInfo>();
  private receipts = new Map<string, Receipt>();
  checkpointRequested = false;
  constructor(
    private members: string[],
    private onTable: (table: TableInfo) => void,
    private tablet?: Tablet,
  ) {}

  query(q: Query): Response {
    if (q.kind === "list" || q.kind === "describe") {
      check(!this.tablet, "Use the catalog", "WRONG_TABLET");
      if (q.kind === "list") return [...this.tables.keys()].sort();
      const table = this.tables.get(q.name);
      check(table, "Table does not exist", "NOT_FOUND");
      return table;
    }
    check(this.tablet, "Use a tablet", "WRONG_TABLET");
    switch (q.kind) {
      case "revision":
        return this.tablet.revision;
      case "stats":
        return this.tablet.stats();
      case "get":
        return this.tablet.get(q.key, q.columns, q.at);
      case "scan":
        check(record(q.scan), "Invalid scan");
        return this.tablet.scan(q.scan);
      default:
        check(false, "Unknown query");
    }
  }

  private execute(c: Command, index: number): Outcome {
    if (c.kind === "create") {
      check(!this.tablet, "Use the catalog", "WRONG_TABLET");
      check(
        typeof c.id === "string" && /^[a-f0-9]{32}$/.test(c.id),
        "Invalid table ID",
      );
      const table = new Schema(c.spec).table(c.id, this.members);
      check(
        !this.tables.has(table.name),
        "Table already exists",
        "ALREADY_PRESENT",
      );
      for (const other of this.tables.values())
        check(
          other.id !== table.id,
          "Table ID already exists",
          "ALREADY_PRESENT",
        );
      return table;
    }
    check(this.tablet, "Use a tablet", "WRONG_TABLET");
    if (c.kind === "write") return this.tablet.write(c.operations, index);
    check(
      c.kind === "compact" && (c.before === undefined || natural(c.before)),
      "Invalid compaction",
    );
    this.tablet.compact(c.before);
    this.checkpointRequested = true;
    return this.tablet.stats();
  }

  apply({ command, digest }: Proposal, index: number): Result {
    const id = command.requestId;
    const prior = this.receipts.get(id);
    if (prior)
      return prior.fingerprint === digest
        ? prior.result
        : {
            error: {
              code: "CONFLICT",
              message: "Request ID reused with a different payload",
            },
          };
    let result: Result;
    try {
      result = { value: this.execute(command, index) };
    } catch (error) {
      if (
        !(error instanceof KuduError) ||
        error.code === "CORRUPTION" ||
        error.code === "IO_ERROR"
      )
        throw error;
      result = { error: { code: error.code, message: error.message } };
    }
    if (command.kind === "create" && "value" in result) {
      const table = result.value as TableInfo;
      this.tables.set(table.name, table);
      this.onTable(table);
    }
    this.receipts.set(id, { fingerprint: digest, result });
    if (this.receipts.size > 4096)
      this.receipts.delete(this.receipts.keys().next().value!);
    return result;
  }

  snapshot(): Buffer {
    const data: Image = this.tablet
      ? { tablet: this.tablet.image(), receipts: this.receipts }
      : { tables: [...this.tables.values()], receipts: this.receipts };
    return serialize(data);
  }
  restore(image: Buffer) {
    const data: Image = deserialize(image);
    this.receipts = data.receipts;
    if (this.tablet) {
      check(data.tablet, "Expected a tablet image", "CORRUPTION");
      const { schema, index, id } = this.tablet;
      this.tablet = new Tablet(schema, index, id, data.tablet);
    } else {
      check(data.tables, "Expected a catalog image", "CORRUPTION");
      this.tables.clear();
      for (const table of data.tables) {
        this.tables.set(table.name, table);
        this.onTable(table);
      }
    }
  }
}
