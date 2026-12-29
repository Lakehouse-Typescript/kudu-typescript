import { Directory } from "./journal.js";
import {
  CATALOG,
  Machine,
  validateId,
  type Proposal,
  prepare,
  type Request,
  type Response,
  type Result,
} from "./protocol.js";
import { Raft, type Timing, type Transport } from "./raft.js";
import { Schema } from "./schema.js";
import { Tablet } from "./tablet.js";
import { check, KuduError, natural, record, type TableInfo } from "./types.js";

interface Group {
  machine: Machine;
  raft: Raft<Proposal, Result>;
}

export class Replica {
  private directory?: Directory;
  private groups = new Map<string, Group>();
  private timer?: NodeJS.Timeout;
  private closed = false;

  constructor(
    readonly id: string,
    private members: string[],
    clusterId: string,
    directory: string | undefined,
    private timing: Timing,
    private send: Transport<Proposal>,
  ) {
    check(
      natural(timing.heartbeatMs, 5) &&
        natural(timing.electionMs, timing.heartbeatMs * 3),
      "Election timeout must be at least three heartbeat intervals",
    );
    check(natural(timing.checkpointEntries, 1), "Invalid checkpoint interval");
    if (directory !== undefined)
      this.directory = new Directory(
        directory,
        JSON.stringify([clusterId, id, members]),
      );
    try {
      this.openGroup(CATALOG, members);
      if (members.length > 1) {
        this.timer = setInterval(
          () => {
            for (const g of this.groups.values()) g.raft.tick();
          },
          Math.max(5, Math.floor(timing.heartbeatMs / 2)),
        );
      }
    } catch (e) {
      this.close();
      throw e;
    }
  }
  private attach(table: TableInfo) {
    const schema = new Schema(table);
    table.tablets.forEach(({ id, voters }, i) => {
      if (voters.includes(this.id) && !this.groups.has(id))
        this.openGroup(id, voters, new Tablet(schema, i, id));
    });
  }
  private openGroup(group: string, voters: readonly string[], tablet?: Tablet) {
    const machine = new Machine(
      this.members,
      (table) => this.attach(table),
      tablet,
    );
    const raft = new Raft(
      group,
      this.id,
      voters,
      machine,
      this.send,
      this.timing,
      this.directory,
    );
    this.groups.set(group, { raft, machine });
  }
  status() {
    return [...this.groups.values()].map((g) => g.raft.status());
  }
  private local(group: string) {
    check(!this.closed, "Replica is closed", "CLOSED");
    const g = this.groups.get(group);
    check(g, "Tablet has not opened on this node", "UNAVAILABLE");
    return g;
  }
  receive(group: string, rpc: Parameters<Transport<Proposal>>[2]) {
    return this.local(group).raft.receive(rpc);
  }
  async execute(group: string, request: Request): Promise<Response> {
    const { raft, machine } = this.local(group);
    check(record(request), "Expected a command");
    if (
      request.kind === "create" ||
      request.kind === "write" ||
      request.kind === "compact"
    ) {
      const result = await raft.propose(prepare(request));
      if ("error" in result)
        throw new KuduError(result.error.code, result.error.message);
      return result.value;
    }
    if (request.kind === "revision") {
      if (request.hold !== undefined) {
        validateId(request.hold);
        raft.hold(request.hold);
      }
      try {
        return await raft.read(() => machine.query(request));
      } finally {
        if (request.release !== undefined) raft.release(request.release);
      }
    }
    return raft.read(() => machine.query(request));
  }
  close() {
    this.closed = true;
    clearInterval(this.timer);
    for (const { raft } of this.groups.values()) raft.close();
    this.directory?.close();
  }
}
