import { lowerBound, type Cell, type Column } from "./types.js";
import { width } from "./schema.js";

interface Version {
  at: number;
  value: Cell;
}
/** The ranges in offsets refer to runs of versions for a single key. */
export interface Page {
  offsets: Uint32Array;
  timestamps: Float64Array;
  nulls: Uint8Array;
  data: Buffer;
  positions?: Uint32Array;
  dictionary?: Uint32Array;
}

function fixed(data: Buffer, pos: number, c: Column, v: Cell) {
  switch (c.type) {
    case "float":
      data.writeFloatLE(v as number, pos);
      break;
    case "double":
      data.writeDoubleLE(v as number, pos);
      break;
    case "bool":
      data[pos] = v ? 1 : 0;
      break;
    case "decimal":
    case "int64":
    case "unixtime_micros": {
      const n = v as bigint;
      const size = width(c);
      if (size === 4) data.writeInt32LE(Number(n), pos);
      else if (size === 8) data.writeBigInt64LE(n, pos);
      else {
        data.writeBigUInt64LE(BigInt.asUintN(64, n), pos);
        data.writeBigInt64LE(n >> 64n, pos + 8);
      }
      break;
    }
    default:
      data.writeIntLE(v as number, pos, width(c));
  }
}

function unpack(page: Page, i: number, c: Column): Cell {
  if ((page.nulls[i >>> 3] & (1 << (i & 7))) !== 0) return null;
  const { data, positions, dictionary } = page;
  const size = width(c);
  const pos = i * size;
  switch (c.type) {
    case "string":
    case "varchar":
    case "binary": {
      const index = dictionary ? dictionary[i] : i;
      const begin = positions![index],
        end = positions![index + 1];
      return c.type === "binary"
        ? Uint8Array.from(data.subarray(begin, end))
        : data.toString("utf8", begin, end);
    }
    case "float":
      return data.readFloatLE(pos);
    case "double":
      return data.readDoubleLE(pos);
    case "bool":
      return data[pos] !== 0;
    case "decimal":
    case "int64":
    case "unixtime_micros": {
      if (size === 4) return BigInt(data.readInt32LE(pos));
      if (size === 8) return data.readBigInt64LE(pos);
      return (data.readBigInt64LE(pos + 8) << 64n) | data.readBigUInt64LE(pos);
    }
    default:
      return data.readIntLE(pos, width(c));
  }
}

function pack(c: Column, offsets: Uint32Array, versions: Version[]): Page {
  const length = versions.length;
  const stride = width(c);
  const timestamps = new Float64Array(length);
  const nulls = new Uint8Array(Math.ceil(length / 8));
  const data = Buffer.alloc(length * stride);
  const unique = new Map<string, number>();
  for (let i = 0; i < length; i++) {
    const { at, value } = versions[i];
    timestamps[i] = at;
    if (value === null) nulls[i >>> 3] |= 1 << (i & 7);
    else if (stride) fixed(data, i * stride, c, value);
    else if (typeof value === "string" && !unique.has(value))
      unique.set(value, unique.size);
  }
  if (stride) return { offsets, timestamps, nulls, data };
  const useDictionary = c.type !== "binary" && unique.size * 2 < length;
  const values = useDictionary
    ? [...unique.keys()]
    : versions.map((v) => v.value);
  const dictionary = useDictionary
    ? Uint32Array.from(versions, (v) => unique.get(v.value as string) ?? 0)
    : undefined;
  const positions = new Uint32Array(values.length + 1);
  const chunks: Buffer[] = [];
  for (let i = 0; i < values.length; i++) {
    const v = values[i];
    const chunk =
      typeof v === "string"
        ? Buffer.from(v)
        : Buffer.from((v ?? []) as Uint8Array);
    positions[i + 1] = positions[i] + chunk.length;
    chunks.push(chunk);
  }
  return {
    offsets,
    timestamps,
    nulls,
    data: Buffer.concat(chunks),
    positions,
    dictionary,
  };
}

export class VersionedColumn {
  private delta = new Map<string, Version[]>();
  count = 0;
  constructor(
    readonly column: Column,
    public page?: Page,
  ) {}

  append(key: string, at: number, value: Cell) {
    const list = this.delta.get(key);
    if (list) list.push({ at, value });
    else this.delta.set(key, [{ at, value }]);
    this.count++;
  }
  read(key: string, ordinal: number | undefined, at: number): Cell | undefined {
    const list = this.delta.get(key);
    if (list && list[0].at <= at)
      return list[lowerBound(list, (v) => v.at <= at) - 1].value;
    const page = this.page;
    if (!page || ordinal === undefined) return;
    const start = page.offsets[ordinal],
      end = page.offsets[ordinal + 1];
    const i = lowerBound(page.timestamps, (t) => t <= at, start, end);
    if (i > start) return unpack(page, i - 1, this.column);
  }

  /** Keep one anchor value at the history floor for rows alive at that revision. */
  merge(
    keys: string[],
    ordinals: Map<string, number>,
    floor: number,
    alive: Set<string>,
  ) {
    const offsets = new Uint32Array(keys.length + 1);
    const versions: Version[] = [];
    const base = this.page;
    for (let i = 0; i < keys.length; i++) {
      const key = keys[i],
        ordinal = ordinals.get(key);
      let anchor: Version | undefined;
      if (base && ordinal !== undefined) {
        const start = base.offsets[ordinal],
          end = base.offsets[ordinal + 1];
        const j = lowerBound(base.timestamps, (t) => t <= floor, start, end);
        if (j > start && alive.has(key))
          anchor = {
            at: base.timestamps[j - 1],
            value: unpack(base, j - 1, this.column),
          };
        if (j < end && anchor) {
          versions.push(anchor);
          anchor = undefined;
        }
        for (let n = j; n < end; n++)
          versions.push({
            at: base.timestamps[n],
            value: unpack(base, n, this.column),
          });
      }
      const tail = this.delta.get(key);
      if (tail) {
        const j = lowerBound(tail, (v) => v.at <= floor);
        if (j && alive.has(key)) anchor = tail[j - 1];
        if (anchor) versions.push(anchor);
        for (let n = j; n < tail.length; n++) versions.push(tail[n]);
      } else if (anchor) versions.push(anchor);
      offsets[i + 1] = versions.length;
    }
    this.page = pack(this.column, offsets, versions);
    this.delta.clear();
    this.count = 0;
    return this.page;
  }
  hasAfter(key: string, ordinal: number | undefined, at: number) {
    if ((this.delta.get(key)?.at(-1)?.at ?? 0) > at) return true;
    if (!this.page || ordinal === undefined) return false;
    const { offsets, timestamps } = this.page;
    const end = offsets[ordinal + 1];
    return end > offsets[ordinal] && timestamps[end - 1] > at;
  }
}
