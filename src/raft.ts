import type { RaftStatus } from "./types.js";
import { crc32 } from "node:zlib";
import { performance } from "node:perf_hooks";
import {
  Journal,
  type Checkpoint,
  type Directory,
  type Entry,
} from "./journal.js";
import { check, KuduError, natural } from "./types.js";

export interface StateMachine<T, R> {
  apply(command: T, index: number): R;
  snapshot(): Buffer;
  restore(image: Buffer): void;
  checkpointRequested?: boolean;
}
const CHUNK = 1024 * 1024;
interface Incoming {
  from: string;
  term: number;
  index: number;
  checksum: number;
  offset: number;
  chunks: Uint8Array[];
}
type Message<T> = { term: number; from: string } & (
  | { kind: "vote" | "preVote"; last: number; lastTerm: number }
  | {
      kind: "append";
      prev: number;
      prevTerm: number;
      entries: Entry<T>[];
      commit: number;
    }
  | {
      kind: "install";
      base: Checkpoint;
      offset: number;
      size: number;
      checksum: number;
    }
);
export interface Reply {
  term: number;
  ok: boolean;
  next?: number;
}
export type Transport<T> = (
  peer: string,
  group: string,
  rpc: Message<T>,
) => Promise<Reply>;
export interface Timing {
  electionMs: number;
  heartbeatMs: number;
  checkpointEntries: number;
}

function majority(calls: Promise<boolean>[], needed: number): Promise<boolean> {
  return new Promise((resolve) => {
    let possible = calls.length;
    if (needed === 0) resolve(true);
    for (const call of calls)
      void call
        .catch(() => false)
        .then((ok) => {
          if (ok && --needed === 0) resolve(true);
          if (--possible < needed) resolve(false);
        });
  });
}

/** A fixed-membership Raft group. All local state changes run synchronously between RPCs. */
export class Raft<T, R> {
  private readonly log: Journal<T>;
  private role: RaftStatus["role"] = "follower";
  private leader?: string;
  private readonly peers: string[];
  private readonly needed: number;
  private deadline = 0;
  private contact = -Infinity;
  private heartbeat = 0;
  private sending = false;
  private round = 0;
  private closed = false;
  private fault = false;
  private applied = 0;
  private incoming?: Incoming;
  private installs = new Map<string, Promise<boolean>>();
  private next = new Map<string, number>();
  private match = new Map<string, number>();
  private pending = new Map<number, { result?: R }>();
  private holds = new Map<string, NodeJS.Timeout>();
  private wake?: () => void;
  private resumed?: Promise<void>;
  private queue: Promise<void> = Promise.resolve();

  constructor(
    readonly group: string,
    readonly node: string,
    voters: readonly string[],
    private machine: StateMachine<T, R>,
    private send: Transport<T>,
    private timing: Timing,
    directory?: Directory,
  ) {
    this.peers = voters.filter((id) => id !== node);
    this.needed = Math.floor(voters.length / 2);
    this.log = new Journal(group, directory);
    try {
      if (this.log.base) this.machine.restore(this.log.base.image);
      this.applied = this.log.baseIndex;
      this.applyThrough(this.log.commit);
      this.resetTimeout();
      if (!this.peers.length) {
        this.log.ballot(this.log.term + 1, node);
        this.becomeLeader();
        this.applyThrough(this.log.last);
      }
    } catch (error) {
      this.log.close();
      throw error;
    }
  }

  status(): RaftStatus {
    return {
      group: this.group,
      node: this.node,
      role: this.role,
      term: this.log.term,
      leader: this.leader,
      lastIndex: this.log.last,
      commitIndex: this.log.commit,
      appliedIndex: this.applied,
      checkpointIndex: this.log.baseIndex,
      healthy: this.healthy,
    };
  }
  private get healthy() {
    return !this.closed && !this.fault && this.log.healthy;
  }
  private checkOpen() {
    check(!this.closed, "Replica is closed", "CLOSED");
    check(this.healthy, "Replica requires recovery", "IO_ERROR");
  }
  private resetTimeout() {
    this.deadline =
      performance.now() + this.timing.electionMs * (1 + Math.random());
  }
  private follower(term: number, leader?: string) {
    if (leader !== this.leader || term !== this.log.term)
      this.incoming = undefined;
    if (term > this.log.term) this.log.ballot(term, null);
    this.releaseAll();
    this.role = "follower";
    this.leader = leader;
    this.round++;
  }
  private acceptLeader(from: string) {
    this.follower(this.log.term, from);
    this.contact = performance.now();
    this.resetTimeout();
  }
  private becomeLeader() {
    this.role = "leader";
    this.leader = this.node;
    this.installs.clear();
    this.incoming = undefined;
    this.next.clear();
    this.match.clear();
    for (const peer of this.peers) this.next.set(peer, this.log.last + 1);
    // A current-term no-op establishes the committed prefix before serving reads.
    this.log.append([{ index: this.log.last + 1, term: this.log.term }]);
    this.heartbeat = 0;
  }
  private applyThrough(index: number) {
    this.log.advance(index);
    try {
      while (this.applied < index) {
        const entry = this.log.at(this.applied + 1)!;
        if (entry.command !== undefined) {
          const result = this.machine.apply(entry.command, entry.index);
          const waiter = this.pending.get(entry.index);
          if (waiter) waiter.result = result;
        }
        this.applied++;
      }
      if (
        this.machine.checkpointRequested ||
        this.applied - this.log.baseIndex >= this.timing.checkpointEntries
      ) {
        this.log.checkpoint({
          index: this.applied,
          term: this.log.termAt(this.applied),
          image: this.machine.snapshot(),
        });
        this.machine.checkpointRequested = false;
      }
    } catch (error) {
      this.fault = true;
      throw error;
    }
  }

  receive(rpc: Message<T>): Reply {
    this.checkOpen();
    check(this.peers.includes(rpc.from), "Unknown voter", "UNAUTHORIZED");
    const reply = (ok: boolean, next?: number) => ({
      term: this.log.term,
      ok,
      next,
    });
    const log = this.log;
    if (rpc.term < log.term) return reply(false);
    if (rpc.kind !== "preVote" && rpc.term > log.term) this.follower(rpc.term);
    switch (rpc.kind) {
      case "preVote":
      case "vote": {
        const lastTerm = log.termAt(log.last);
        const fresh =
          rpc.lastTerm > lastTerm ||
          (rpc.lastTerm === lastTerm && rpc.last >= log.last);
        if (rpc.kind === "preVote")
          return reply(
            fresh &&
              rpc.term > log.term &&
              this.role !== "leader" &&
              performance.now() - this.contact >= this.timing.electionMs,
          );
        if (!fresh || (log.vote !== null && log.vote !== rpc.from))
          return reply(false);
        if (log.vote !== rpc.from) log.ballot(log.term, rpc.from);
        this.resetTimeout();
        return reply(true);
      }
      case "install": {
        this.acceptLeader(rpc.from);
        const { base, offset, size, checksum } = rpc;
        if (base.index <= log.commit) return reply(true, log.commit + 1);
        check(
          base.image instanceof Uint8Array &&
            base.image.length <= CHUNK &&
            natural(offset, 0, size - base.image.length),
          "Invalid checkpoint chunk",
        );
        if (offset === 0)
          this.incoming = {
            from: rpc.from,
            term: rpc.term,
            index: base.index,
            offset,
            checksum,
            chunks: [],
          };
        const transfer = this.incoming;
        if (
          !transfer ||
          transfer.from !== rpc.from ||
          transfer.term !== rpc.term ||
          transfer.index !== base.index ||
          transfer.checksum !== checksum ||
          transfer.offset !== offset
        )
          return reply(false);
        transfer.chunks.push(base.image);
        transfer.offset += base.image.length;
        if (transfer.offset < size) return reply(true);
        this.incoming = undefined;
        const image = Buffer.concat(transfer.chunks);
        check(
          crc32(image) === checksum,
          "Checkpoint checksum mismatch",
          "CORRUPTION",
        );
        try {
          log.checkpoint({ ...base, image });
          this.machine.restore(image);
          this.applied = base.index;
        } catch (error) {
          this.fault = true;
          throw error;
        }
        return reply(true, log.commit + 1);
      }
      case "append": {
        this.acceptLeader(rpc.from);
        if (rpc.prev < log.baseIndex) return reply(false, log.baseIndex + 1);
        if (rpc.prev > log.last) return reply(false, log.last + 1);
        if (log.termAt(rpc.prev) !== rpc.prevTerm) {
          let first = rpc.prev;
          while (
            first > log.baseIndex + 1 &&
            log.termAt(first - 1) === log.termAt(rpc.prev)
          )
            first--;
          return reply(false, first);
        }
        const start = rpc.entries.findIndex(
          (e) => log.termAt(e.index) !== e.term,
        );
        if (start !== -1) log.append(rpc.entries.slice(start));
        const through = rpc.prev + rpc.entries.length;
        const commit = Math.min(through, rpc.commit);
        if (commit > log.commit) this.applyThrough(commit);
        return reply(true, through + 1);
      }
    }
  }

  private async request(peer: string, rpc: Message<T>) {
    const response = await this.send(peer, this.group, rpc);
    this.checkOpen();
    if (response.term > this.log.term) this.follower(response.term);
    return response;
  }
  tick() {
    if (!this.healthy || !this.peers.length) return;
    const now = performance.now();
    if (this.role === "leader") {
      if (now >= this.heartbeat && !this.sending) {
        this.heartbeat = now + this.timing.heartbeatMs;
        this.sending = true;
        void this.confirm(this.log.term)
          .catch(() => {})
          .finally(() => {
            this.sending = false;
          });
      }
    } else if (now >= this.deadline) {
      this.resetTimeout();
      void this.campaign().catch(() => {});
    }
  }
  private async campaign() {
    const epoch = ++this.round;
    const term = this.log.term + 1;
    const poll = (kind: "preVote" | "vote") =>
      majority(
        this.peers.map(
          async (peer) =>
            (
              await this.request(peer, {
                kind,
                from: this.node,
                term,
                last: this.log.last,
                lastTerm: this.log.termAt(this.log.last),
              })
            ).ok,
        ),
        this.needed,
      );
    if (!(await poll("preVote")) || epoch !== this.round || !this.healthy)
      return;
    this.role = "candidate";
    this.leader = undefined;
    this.log.ballot(term, this.node);
    this.resetTimeout();
    if (
      !(await poll("vote")) ||
      epoch !== this.round ||
      this.log.term !== term ||
      !this.healthy
    )
      return;
    this.becomeLeader();
    this.tick();
  }
  private isLeader(term: number) {
    return this.healthy && this.role === "leader" && this.log.term === term;
  }
  private requireLeader(term = this.log.term) {
    this.checkOpen();
    if (!this.isLeader(term))
      throw new KuduError(
        "NOT_LEADER",
        `No local leadership for ${this.group}`,
        this.leader,
      );
  }

  private async install(peer: string, term: number, base: Checkpoint) {
    const size = base.image.length;
    const checksum = crc32(base.image);
    for (let offset = 0; offset < size; offset += CHUNK) {
      if (!this.isLeader(term)) return false;
      const image = base.image.subarray(offset, offset + CHUNK);
      const reply = await this.request(peer, {
        kind: "install",
        term,
        from: this.node,
        base: { ...base, image },
        offset,
        size,
        checksum,
      });
      if (!reply.ok || !this.isLeader(term)) return false;
      if (reply.next !== undefined) return true;
    }
    return false;
  }

  private async replicate(
    peer: string,
    term: number,
    target: number,
  ): Promise<boolean> {
    const log = this.log;
    while (this.isLeader(term)) {
      const next = this.next.get(peer)!;
      const prev = next - 1;
      let response: Reply;
      let through: number;
      if (next <= log.baseIndex) {
        // Only one transfer per follower. A concurrent read still sends a
        // fresh heartbeat after it joins an older transfer.
        const running = this.installs.get(peer);
        if (running) {
          if (!(await running)) return false;
          continue;
        }
        const base = log.base!;
        through = base.index;
        const task = this.install(peer, term, base);
        this.installs.set(peer, task);
        try {
          if (!(await task)) return false;
          response = { ok: true, term };
        } finally {
          if (this.installs.get(peer) === task) this.installs.delete(peer);
        }
      } else {
        const entries = log.slice(next, 64);
        through = prev + entries.length;
        response = await this.request(peer, {
          kind: "append",
          term,
          from: this.node,
          prev,
          prevTerm: log.termAt(prev),
          entries,
          commit: log.commit,
        });
      }
      if (!this.isLeader(term)) return false;
      const matched = this.match.get(peer) ?? 0;
      if (response.ok) {
        this.match.set(peer, Math.max(matched, through));
        this.next.set(peer, Math.max(matched, through) + 1);
        if (through >= target) return true;
      } else if (this.next.get(peer) === next) {
        const retry = Math.max(
          matched + 1,
          Math.min(response.next ?? prev, log.last + 1),
        );
        if (retry === next) return false;
        this.next.set(peer, retry);
      }
    }
    return false;
  }
  private async confirm(term: number) {
    this.requireLeader(term);
    const target = this.log.last;
    // Each read needs fresh replies, even when match indices already cover the log.
    if (this.needed) {
      const ok = await majority(
        this.peers.map((peer) => this.replicate(peer, term, target)),
        this.needed,
      );
      this.requireLeader(term);
      check(ok, "A voting majority is unavailable", "UNAVAILABLE");
    }
    if (target > this.log.commit && this.log.termAt(target) === term) {
      this.applyThrough(target);
      this.heartbeat = 0;
    }
  }

  async read<U>(query: () => U): Promise<U> {
    const term = this.log.term;
    await this.confirm(term);
    this.requireLeader(term);
    return query();
  }

  // Under sustained writes the snapshot reader may need a brief gap between
  // proposals. Quorum reads still verify the cut even if a hold expires early.
  hold(id: string) {
    this.requireLeader();
    if (this.holds.has(id)) return;
    if (!this.holds.size)
      this.resumed = new Promise<void>((resolve) => {
        this.wake = resolve;
      });
    this.holds.set(
      id,
      setTimeout(() => this.release(id), 1000),
    );
  }
  release(id: string) {
    clearTimeout(this.holds.get(id));
    this.holds.delete(id);
    if (!this.holds.size) {
      this.wake?.();
      this.resumed = undefined;
      this.wake = undefined;
    }
  }
  private releaseAll() {
    for (const id of this.holds.keys()) this.release(id);
  }

  propose(command: T): Promise<R> {
    const term = this.log.term;
    const write = async () => {
      this.requireLeader(term);
      if (this.log.last > this.log.commit) await this.confirm(term);
      this.requireLeader(term);
      while (this.resumed) {
        await this.resumed;
        this.requireLeader(term);
      }
      const index = this.log.last + 1;
      const waiter: { result?: R } = {};
      this.pending.set(index, waiter);
      try {
        this.log.append([{ index, term, command }]);
        await this.confirm(term);
        this.requireLeader(term);
        check(
          this.applied >= index,
          "Proposal has not committed",
          "UNAVAILABLE",
        );
        return waiter.result!;
      } finally {
        this.pending.delete(index);
      }
    };
    const task = this.queue.then(write);
    this.queue = task.then(
      () => {},
      () => {},
    );
    return task;
  }
  close() {
    this.closed = true;
    this.releaseAll();
    this.round++;
    this.log.close();
  }
}
