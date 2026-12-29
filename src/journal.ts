import { spawnSync } from "node:child_process";
import {
  closeSync,
  existsSync,
  fsyncSync,
  ftruncateSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  writeSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { deserialize, serialize } from "node:v8";
import { crc32 } from "node:zlib";
import { check, KuduError, natural } from "./types.js";

const MAGIC = 0x4b545301;
const HEADER = 16;
function writeAll(fd: number, bytes: Buffer) {
  let offset = 0;
  while (offset < bytes.length) {
    const n = writeSync(fd, bytes, offset);
    check(n > 0, "Short write", "IO_ERROR");
    offset += n;
  }
}

function frame(record: unknown): Buffer {
  const body = serialize(record);
  const head = Buffer.alloc(HEADER);
  head.writeUInt32BE(MAGIC);
  head.writeUInt32BE(body.byteLength, 4);
  head.writeUInt32BE(crc32(body), 8);
  head.writeUInt32BE(crc32(head.subarray(0, 12)), 12);
  return Buffer.concat([head, body]);
}
function readFrame(bytes: Buffer, pos: number) {
  if (bytes.length - pos < HEADER) return;
  check(
    bytes.readUInt32BE(pos) === MAGIC &&
      bytes.readUInt32BE(pos + 12) === crc32(bytes.subarray(pos, pos + 12)),
    `Invalid journal header at ${pos}`,
    "CORRUPTION",
  );
  const end = pos + HEADER + bytes.readUInt32BE(pos + 4);
  if (end > bytes.length) return;
  const body = bytes.subarray(pos + HEADER, end);
  check(
    bytes.readUInt32BE(pos + 8) === crc32(body),
    `Invalid journal checksum at ${pos}`,
    "CORRUPTION",
  );
  return { value: deserialize(body), end };
}

function replace(path: string, record: unknown) {
  const tmp = path + ".tmp";
  const fd = openSync(tmp, "w", 0o600);
  try {
    writeAll(fd, frame(record));
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  renameSync(tmp, path);
  const dir = openSync(dirname(path), "r");
  try {
    fsyncSync(dir);
  } finally {
    closeSync(dir);
  }
}

/** An inherited file descriptor holds the advisory lock until close or process exit. */
export class Directory {
  readonly path: string;
  private fd?: number;
  constructor(path: string, identity: string) {
    check(
      typeof path === "string" && path.length > 0,
      "Expected a data directory",
    );
    this.path = resolve(path);
    mkdirSync(this.path, { recursive: true, mode: 0o700 });
    this.fd = openSync(this.path, "r");
    try {
      const lock = spawnSync("flock", ["-n", "-x", "3"], {
        stdio: ["ignore", "ignore", "pipe", this.fd],
      });
      check(lock.status !== 1, "Data directory is in use", "LOCKED");
      check(lock.status === 0, "Directory locking requires flock", "IO_ERROR");
      const file = join(this.path, "identity");
      if (!existsSync(file)) {
        check(
          !readdirSync(this.path).some(
            (f) => f.endsWith(".wal") || f.endsWith(".ready"),
          ),
          "Missing directory identity",
          "CORRUPTION",
        );
        replace(file, identity);
      }
      const bytes = readFileSync(file);
      const saved = readFrame(bytes, 0);
      check(saved?.end === bytes.length, "Damaged identity file", "CORRUPTION");
      check(
        saved.value === identity,
        "Directory belongs to a different cluster, voter set or node",
        "CONFLICT",
      );
    } catch (error) {
      this.close();
      throw error;
    }
  }
  close() {
    if (this.fd !== undefined) closeSync(this.fd);
    this.fd = undefined;
  }
}

export interface Entry<T> {
  index: number;
  term: number;
  command?: T;
}
export interface Checkpoint {
  index: number;
  term: number;
  image: Buffer;
}
interface State<T> {
  group: string;
  term: number;
  vote: string | null;
  commit: number;
  base?: Checkpoint;
  log: Entry<T>[];
}
type Update<T> =
  | { term: number; vote: string | null }
  | { append: Entry<T>[] }
  | { commit: number };

/** A checkpoint and its WAL share one file so recovery sees exactly one generation. */
export class Journal<T> {
  private fd?: number;
  private readonly path?: string;
  private state: State<T>;
  private failed = false;

  constructor(group: string, directory?: Directory) {
    this.state = { group, term: 0, vote: null, commit: 0, log: [] };
    if (!directory) return;
    const path = (this.path = join(directory.path, group + ".wal"));
    // Mark a journal as initialized before this member can cast its first vote.
    // An existing voter must never silently bootstrap with an empty log.
    const ready = path + ".ready";
    if (!existsSync(path)) {
      check(!existsSync(ready), "Missing journal for " + group, "CORRUPTION");
      replace(path, this.state);
    }
    if (!existsSync(ready)) replace(ready, group);
    const bytes = readFileSync(path);
    const head = readFrame(bytes, 0);
    check(
      head && head.value?.group === group,
      "Missing or mismatched journal checkpoint",
      "CORRUPTION",
    );
    this.state = head.value;
    let pos = head.end;
    while (pos < bytes.length) {
      const next = readFrame(bytes, pos);
      if (!next) break;
      this.update(next.value);
      pos = next.end;
    }
    check(
      natural(this.commit, this.baseIndex, this.last) &&
        natural(this.term, this.termAt(this.last)),
      "Invalid persisted log bounds",
      "CORRUPTION",
    );
    this.fd = openSync(path, "a");
    try {
      if (pos < bytes.length) {
        ftruncateSync(this.fd, pos);
        fsyncSync(this.fd);
      }
    } catch (e) {
      this.close();
      throw e;
    }
  }
  get term() {
    return this.state.term;
  }
  get vote() {
    return this.state.vote;
  }
  get commit() {
    return this.state.commit;
  }
  get base() {
    return this.state.base;
  }
  get baseIndex() {
    return this.base?.index ?? 0;
  }
  get last() {
    return this.baseIndex + this.state.log.length;
  }
  get healthy() {
    return !this.failed;
  }
  termAt(index: number): number {
    return index === this.baseIndex
      ? (this.base?.term ?? 0)
      : (this.at(index)?.term ?? -1);
  }
  at(index: number): Entry<T> | undefined {
    return this.state.log[index - this.baseIndex - 1];
  }
  slice(start: number, limit: number) {
    const from = start - this.baseIndex - 1;
    const entries = this.state.log.slice(from, from + limit);
    if (entries.length > 1) {
      let bytes = 0;
      for (let i = 0; i < entries.length; i++) {
        bytes += serialize(entries[i]).length;
        if (bytes > 16 * 1024 * 1024) return entries.slice(0, Math.max(1, i));
      }
    }
    return entries;
  }
  private update(record: Update<T>) {
    if ("term" in record) {
      this.state.term = record.term;
      this.state.vote = record.vote;
    } else if ("commit" in record) this.state.commit = record.commit;
    else {
      this.state.log.length = record.append[0].index - this.baseIndex - 1;
      for (const entry of record.append) this.state.log.push(entry);
    }
  }
  private persist(work: () => void) {
    check(!this.failed, "Journal is unavailable", "IO_ERROR");
    try {
      work();
    } catch (e) {
      this.failed = true;
      throw new KuduError("IO_ERROR", `Journal write failed. ${String(e)}`);
    }
  }
  private save(record: Update<T>) {
    this.persist(() => {
      if (this.fd !== undefined) {
        writeAll(this.fd, frame(record));
        fsyncSync(this.fd);
      }
      this.update(record);
    });
  }
  ballot(term: number, vote: string | null) {
    this.save({ term, vote });
  }
  append(entries: Entry<T>[]) {
    check(
      entries.length > 0 &&
        entries[0].index > this.commit &&
        entries[0].index <= this.last + 1,
      "Invalid log suffix",
      "CORRUPTION",
    );
    this.save({ append: entries });
  }
  advance(commit: number) {
    check(
      natural(commit, this.commit, this.last),
      "Invalid commit index",
      "CORRUPTION",
    );
    if (commit > this.commit) this.save({ commit });
  }
  checkpoint(base: Checkpoint) {
    const matching = this.termAt(base.index) === base.term;
    check(
      base.index >= this.commit,
      "Checkpoint would roll back committed entries",
      "CORRUPTION",
    );
    const log = matching
      ? this.state.log.slice(base.index - this.baseIndex)
      : [];
    const next = { ...this.state, commit: base.index, base, log };
    this.persist(() => {
      if (this.path) {
        replace(this.path, next);
        this.close();
        this.fd = openSync(this.path, "a");
      }
      this.state = next;
    });
  }
  close() {
    if (this.fd !== undefined) closeSync(this.fd);
    this.fd = undefined;
  }
}
