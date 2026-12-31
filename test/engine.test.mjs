import test from "node:test";
import assert from "node:assert/strict";
import { KuduClient, encodePrimaryKey, KuduError } from "kudu-typescript";
import { directory, orders } from "./helpers.mjs";

function embedded(t, options) {
  const client = KuduClient.open(options);
  t.after(() => client.close());
  return client;
}

test("key bytes and multidimensional hash buckets match Apache Kudu Java TestKeyEncoding", async (t) => {
  const spec = {
    name: "keys",
    columns: [
      { name: "a", type: "int32" },
      { name: "b", type: "string" },
      { name: "c", type: "string" },
    ],
    primaryKey: ["a", "b", "c"],
    hash: [
      { columns: ["a", "b"], buckets: 32 },
      { columns: ["c"], buckets: 32, seed: 42 },
    ],
  };
  const table = await embedded(t).createTable(spec);
  for (const [a, b, c, buckets, hex] of [
    [0, "", "", [0, 20], "800000000000"],
    [1, "", "", [5, 20], "800000010000"],
    [0, "b", "c", [26, 29], "8000000062000063"],
    [1, "b", "c", [0, 29], "8000000162000063"],
  ]) {
    assert.equal(
      Buffer.from(encodePrimaryKey(spec, { a, b, c })).toString("hex"),
      hex,
    );
    assert.deepEqual(table.tabletFor({ a, b, c }).buckets, buckets);
  }
  assert.equal(
    Buffer.from(encodePrimaryKey(spec, { a: -1, b: "a\0", c: "\0" })).toString(
      "hex",
    ),
    "7fffffff610001000000",
  );
});

test("catalog and schema validate key, column, default, partition and replication constraints", async (t) => {
  const db = embedded(t);
  for (const invalid of [
    { name: "" },
    { primaryKey: [] },
    { primaryKey: ["no"] },
    { primaryKey: ["id", "id"] },
    { columns: [{ name: "id", type: "bool" }] },
    { columns: [{ name: "id", type: "string", nullable: true }] },
    { columns: [{ name: "id", type: "int64", default: 1n }] },
    { columns: [...orders.columns, ...orders.columns] },
    { columns: [{ name: "id", type: "decimal", precision: 9, scale: 10 }] },
    { columns: [{ name: "id", type: "varchar" }] },
    { columns: [{ name: "id", type: "int" }] },
    { splits: [{ id: 2 }, { id: 1 }] },
    { splits: [{ id: 1 }, { id: 1 }] },
    { hash: [{ columns: ["city"], buckets: 3 }] },
    {
      hash: [
        { columns: ["id"], buckets: 2 },
        { columns: ["id"], buckets: 3 },
      ],
    },
    { replicationFactor: 2 },
    { replicationFactor: 0 },
    { hash: [{ columns: ["id"], buckets: 8192 }] },
  ])
    await assert.rejects(db.createTable({ ...orders, ...invalid }), {
      code: "INVALID_ARGUMENT",
    });
  assert.deepEqual(await db.listTables(), []);
  const spec = structuredClone(orders);
  const table = await db.createTable(spec);
  const exposed = table.info;
  exposed.tablets[0].id = "changed";
  spec.columns[0].name = "x";
  await table.insert({ id: 1 });
  assert.deepEqual(await db.listTables(), ["orders"]);
  await assert.rejects(db.createTable(orders), { code: "ALREADY_PRESENT" });
  await assert.rejects(db.openTable("missing"), { code: "NOT_FOUND" });
  const second = await db.openTable("orders");
  assert.deepEqual(await second.get({ id: 1 }), {
    id: 1,
    city: null,
    units: 1n,
  });
  db.close();
  await assert.rejects(table.get({ id: 1 }), { code: "CLOSED" });
  await assert.rejects(db.listTables(), { code: "CLOSED" });
});

test("typed cells round trip through column pages and restart, including nulls and dictionary values", async (t) => {
  const options = { directory: directory(t), checkpointEntries: 100 };
  const spec = {
    name: "types",
    primaryKey: ["n"],
    columns: [
      { name: "n", type: "int8" },
      { name: "s", type: "int16" },
      { name: "m", type: "int32" },
      { name: "l", type: "int64" },
      { name: "v", type: "varchar", length: 2 },
      { name: "f", type: "float" },
      { name: "d", type: "double" },
      { name: "b", type: "bool" },
      { name: "day", type: "date" },
      { name: "stamp", type: "unixtime_micros" },
      { name: "data", type: "binary" },
      { name: "text", type: "string", nullable: true },
      { name: "cost", type: "decimal", precision: 9, scale: 2 },
      { name: "large", type: "decimal", precision: 18, scale: 3 },
      { name: "huge", type: "decimal", precision: 38, scale: 0 },
    ],
  };
  const db = embedded(t, options);
  const table = await db.createTable(spec);
  const original = {
    n: -128,
    s: -32768,
    m: -2147483648,
    l: -(1n << 63n),
    v: "😀a",
    f: Math.fround(1 / 3),
    d: Math.PI,
    b: false,
    day: -719162,
    stamp: (1n << 63n) - 1n,
    data: Uint8Array.of(255, 0, 1),
    text: null,
    cost: -999999999n,
    large: 999999999999999999n,
    huge: -(10n ** 38n - 1n),
  };
  const rows = Array.from({ length: 22 }, (_, i) => ({
    ...structuredClone(original),
    n: -128 + i,
    l: i % 2 ? (1n << 63n) - 1n : original.l,
    large: i % 2 ? -original.large : original.large,
    huge: [original.huge, -original.huge, -1n, 0n, (1n << 64n) + 1n][i % 5],
    text: i % 3 ? "a\0é" : null,
    b: i % 2 === 0,
  }));
  await table.write(rows.map((row) => ({ type: "insert", row })));
  const expected = structuredClone(rows);
  rows[0].data[0] = 5;
  const first = await table.get({ n: -128 });
  first.data[0] = 77;
  assert.deepEqual(await table.scan(), expected);
  const [stats] = await table.compact();
  assert.equal(stats.baseCells, rows.length * (spec.columns.length + 1));
  assert.equal(stats.deltaCells, 0);
  assert.ok(stats.columnBytes > 0);
  await table.update({ n: -128 }, { text: "x" });
  assert.equal((await table.stats())[0].deltaCells, 1);
  expected[0].text = "x";
  db.close();
  const reopened = await embedded(t, options).openTable("types");
  assert.deepEqual(await reopened.scan({ batchSize: 3 }), expected);
  for (const values of [
    { s: -32769 },
    { n: 128 },
    { m: 2147483648 },
    { l: 2n ** 63n },
    { v: "abc" },
    { v: "\ud800" },
    { f: 1e100 },
    { d: Infinity },
    { d: NaN },
    { b: 0 },
    { stamp: Number.MAX_SAFE_INTEGER + 1 },
    { day: 2932897 },
    { cost: 1000000000n },
    { text: undefined },
    { data: [1, 2] },
    { data: new Uint8Array(65537) },
  ]) {
    await assert.rejects(reopened.upsert({ ...original, ...values }), {
      code: "INVALID_ARGUMENT",
    });
  }
});

test("same-tablet writes stage all changes, deduplicate retries and enforce key immutability", async (t) => {
  const table = await embedded(t).createTable(orders);
  const before = await table.snapshot();
  const result = await table.write([
    { type: "insert", row: { id: 1, city: "A" } },
    { type: "update", key: { id: 1 }, changes: { units: 10 } },
    { type: "upsert", row: { id: 2, units: 2 } },
  ]);
  assert.equal(result.rows, 3);
  assert.deepEqual(await table.scan({ snapshot: before }), []);
  const after = await table.snapshot();
  for (const op of [
    { type: "update", key: { id: 1 }, changes: { id: 2 } },
    { type: "update", key: { id: 1 }, changes: {} },
    { type: "delete", key: { id: 1, city: "A" } },
    { type: "insert", row: { city: "C" } },
    { type: "insert", row: { id: 8, foo: 1 } },
    { type: "upsert", row: { id: 9, units: null } },
  ])
    await assert.rejects(table.write([op]), { code: "INVALID_ARGUMENT" });
  await assert.rejects(
    table.write([
      { type: "delete", key: { id: 1 } },
      { type: "insert", row: { id: 2 } },
    ]),
    { code: "ALREADY_PRESENT" },
  );
  assert.deepEqual(await table.snapshot(), after);
  const id = { requestId: "op-5" };
  await assert.rejects(table.update({ id: 7 }, { city: "A" }, id), {
    code: "NOT_FOUND",
  });
  await table.insert({ id: 7 });
  await assert.rejects(table.update({ id: 7 }, { city: "A" }, id), {
    code: "NOT_FOUND",
  });
  const retry = { requestId: "op-6" };
  const updated = await table.upsert({ id: 1, city: "B" }, retry);
  assert.deepEqual(await table.upsert({ city: "B", id: 1 }, retry), updated);
  await assert.rejects(table.delete({ id: 1 }, retry), { code: "CONFLICT" });
  assert.deepEqual(await table.get({ id: 1 }), {
    id: 1,
    city: "B",
    units: 10n,
  });
  await table.write([
    { type: "delete", key: { id: 1 } },
    { type: "insert", row: { id: 1 } },
  ]);
  assert.deepEqual(await table.get({ id: 1 }), {
    id: 1,
    city: null,
    units: 1n,
  });
  assert.deepEqual(await table.get({ id: 1 }, { snapshot: after }), {
    id: 1,
    city: "A",
    units: 10n,
  });
  await assert.rejects(table.delete({ id: -1 }), { code: "NOT_FOUND" });
});

test("mixed-tablet batch reports partial outcomes and snapshot reads use ordered projected pages", async (t) => {
  const table = await embedded(t).createTable({
    ...orders,
    splits: [{ id: -5 }, { id: 5 }],
  });
  const op = (id) => ({
    type: "insert",
    row: { id, city: id % 2 ? "Oslo" : null, units: id },
  });
  await assert.rejects(table.write([op(1), op(5)]), { code: "WRONG_TABLET" });
  await table.insert({ id: 0 });
  const outcomes = await table.writeMany([op(-9), op(0), op(1), op(10)]);
  assert.equal(outcomes.length, 3);
  assert.ok(outcomes[1].error instanceof KuduError);
  assert.deepEqual(outcomes[1].indexes, [1, 2]);
  assert.equal(await table.get({ id: 1 }), null);
  await table.writeMany(
    Array.from({ length: 21 }, (_, i) => ({ ...op(10 - i), type: "upsert" })),
  );
  const snap = await table.snapshot();
  const cursor = table.rows({
    batchSize: 1,
    columns: ["id"],
    lower: { id: -8 },
    upper: { id: 8 },
  });
  const output = [(await cursor.next()).value];
  await table.delete({ id: 7 });
  await table.insert({ id: 20 });
  await table.compact();
  for await (const row of cursor) output.push(row);
  assert.deepEqual(
    output,
    Array.from({ length: 16 }, (_, i) => ({ id: i - 8 })),
  );
  assert.deepEqual(
    await table.scan({
      columns: ["id"],
      batchSize: 1,
      snapshot: snap,
      predicates: [
        { column: "units", op: "gte", value: 1 },
        { column: "units", op: "lt", value: 8 },
        { column: "city", op: "isNotNull" },
        { column: "id", op: "in", values: [7, 1, 5, 5, 9] },
      ],
      limit: 2,
    }),
    [{ id: 1 }, { id: 5 }],
  );
  assert.equal(
    (
      await table.scan({
        predicates: [{ column: "city", op: "isNull" }],
        snapshot: snap,
      })
    ).length,
    11,
  );
  assert.equal(
    (
      await table.scan({
        predicates: [{ column: "city", op: "ne", value: "Paris" }],
        snapshot: snap,
      })
    ).length,
    10,
  );
  assert.deepEqual(await table.scan({ columns: [], limit: 3 }), [{}, {}, {}]);
  assert.deepEqual(await table.scan({ limit: 0 }), []);
  for (const bad of [
    { columns: ["other"] },
    { batchSize: 0 },
    { predicates: [{ column: "city", op: "eq", value: null }] },
    { snapshot: { ...snap, tableId: "foreign" } },
    { snapshot: { ...snap, revisions: [999, 999, 999] } },
    { limit: -1 },
  ])
    await assert.rejects(table.scan(bad), { code: "INVALID_ARGUMENT" });
});

test("UTF-8 order, binary suffixes, compound lower bounds and hash merge preserve distinct keys", async (t) => {
  const db = embedded(t);
  const table = await db.createTable({
    name: "mixed",
    columns: [
      { name: "k", type: "string" },
      { name: "v", type: "binary" },
      { name: "name", type: "string" },
    ],
    primaryKey: ["k", "v"],
    hash: [{ columns: ["v"], buckets: 4 }],
    splits: [{ k: "x", v: new Uint8Array() }],
  });
  const rows = ["", "a", "a\0", "a\0a", "x", "\uE000", "😀"].flatMap((k) =>
    [[], [0], [1, 0], [255]].map((bytes) => ({
      k,
      v: Uint8Array.from(bytes),
      name: k,
    })),
  );
  await table.writeMany(
    rows.toReversed().map((row) => ({ type: "insert", row })),
  );
  assert.deepEqual(await table.scan({ batchSize: 1 }), rows);
  assert.deepEqual(
    await table.scan({
      batchSize: 2,
      lower: { k: "a", v: Uint8Array.of(1, 0) },
      upper: { k: "x", v: new Uint8Array() },
    }),
    rows.slice(6, 16),
  );
  assert.deepEqual(
    await table.scan({
      predicates: [
        { column: "k", op: "gt", value: "\uE000" },
        { column: "v", op: "lte", value: Uint8Array.of(0) },
      ],
    }),
    rows.slice(24, 26),
  );
  await assert.rejects(table.get({ k: "a" }), { code: "INVALID_ARGUMENT" });
  const snapshot = await table.snapshot();
  await table.delete({ k: "a\0", v: Uint8Array.of(0) });
  await table.compact();
  const eq = (column, value) => ({ column, op: "eq", value });
  for (const k of new Set(rows.map((row) => row.k))) {
    const predicates = [eq("k", k)];
    assert.deepEqual(
      await table.scan({ predicates, snapshot, batchSize: 1 }),
      rows.filter((row) => row.k === k),
    );
    assert.deepEqual(
      await table.scan({
        predicates: [eq("v", new Uint8Array()), ...predicates],
        snapshot,
      }),
      rows.filter((row) => row.k === k && row.v.length === 0),
    );
  }
  assert.deepEqual(
    await table.scan({
      predicates: [eq("k", "a\0")],
      lower: { k: "a\0", v: Uint8Array.of(0) },
      upper: { k: "a\0", v: Uint8Array.of(255) },
      batchSize: 1,
    }),
    [rows[10]],
  );
  assert.deepEqual(
    await table.scan({ predicates: [eq("k", "a"), eq("k", "x")] }),
    [],
  );
  assert.deepEqual(
    await table.scan({ predicates: [eq("v", Uint8Array.of(255))] }),
    rows.filter((row) => row.v[0] === 255),
  );
  // An empty final component immediately precedes a literal zero byte.
  assert.deepEqual(
    await table.scan({
      snapshot,
      batchSize: 1,
      predicates: [
        { column: "v", op: "gt", value: new Uint8Array() },
        eq("k", "a\0"),
        { column: "v", op: "lte", value: Uint8Array.of(0) },
      ],
    }),
    [rows[9]],
  );
  assert.deepEqual(
    await table.scan({
      snapshot,
      lower: { k: "a", v: Uint8Array.of(1, 0) },
      upper: { k: "x", v: new Uint8Array() },
      predicates: [
        { column: "k", op: "gt", value: "a" },
        { column: "k", op: "lte", value: "a\0" },
      ],
      batchSize: 1,
    }),
    rows.slice(8, 12),
  );
});

test("IN scans only require history on tablets with candidate keys", async (t) => {
  const table = await embedded(t).createTable({
    ...orders,
    splits: [{ id: 0 }, { id: 10 }],
  });
  await table.insert({ id: -1 });
  await table.insert({ id: 10 });
  const snapshot = await table.snapshot();
  await table.insert({ id: 5 });
  await table.compact({ before: await table.snapshot() });
  const scan = (values, options) =>
    table.scan({
      columns: ["id"],
      predicates: [{ column: "id", op: "in", values }],
      snapshot,
      batchSize: 1,
      ...options,
    });
  assert.deepEqual(await scan([10, -1, 10]), [{ id: -1 }, { id: 10 }]);
  assert.deepEqual(await scan([5, 10], { lower: { id: 10 } }), [{ id: 10 }]);
  assert.deepEqual(await scan([]), []);
  await assert.rejects(scan([5]), { code: "SNAPSHOT_TOO_OLD" });
  await assert.rejects(scan([], { upper: {} }), { code: "INVALID_ARGUMENT" });
  await assert.rejects(scan([null]), { code: "INVALID_ARGUMENT" });
  await assert.rejects(scan(Array(1)), { code: "INVALID_ARGUMENT" });
  for (const predicates of [[null], Array(1)]) {
    await assert.rejects(table.scan({ predicates }), {
      code: "INVALID_ARGUMENT",
    });
  }
});

test("compound IN scans deduplicate typed keys and retain predicates across pages", async (t) => {
  const table = await embedded(t).createTable({
    name: "samples",
    primaryKey: ["site", "seq"],
    columns: [
      { name: "site", type: "binary" },
      { name: "seq", type: "int64" },
      { name: "label", type: "string" },
    ],
    hash: [{ columns: ["site", "seq"], buckets: 2 }],
  });
  const a = Uint8Array.of(0);
  const b = Uint8Array.of(0, 1);
  const rows = [a, b].flatMap((site) =>
    [1n, 2n, 3n].map((seq) => ({ site, seq, label: `${site.length}/${seq}` })),
  );
  await table.writeMany(rows.map((row) => ({ type: "insert", row })));
  const snapshot = await table.snapshot();
  await table.delete({ site: a, seq: 2n });
  await table.compact();
  const predicates = [
    { column: "seq", op: "in", values: [3n, 1, 2, 1n, 4] },
    { column: "site", op: "in", values: [b, a, Uint8Array.of(0)] },
    { column: "label", op: "ne", value: "2/2" },
  ];
  const options = { predicates, columns: ["label"], batchSize: 1 };
  assert.deepEqual(await table.scan({ ...options, snapshot, limit: 4 }), [
    { label: "1/1" },
    { label: "1/2" },
    { label: "1/3" },
    { label: "2/1" },
  ]);
  assert.deepEqual(
    await table.scan({
      ...options,
      predicates: [...predicates, { column: "site", op: "eq", value: a }],
      upper: { site: a, seq: 3n },
    }),
    [{ label: "1/1" }],
  );
  assert.deepEqual(
    await table.scan({
      ...options,
      predicates: [
        ...predicates,
        { column: "seq", op: "in", values: [4, 3] },
        { column: "seq", op: "lt", value: 4 },
      ],
    }),
    [{ label: "1/3" }, { label: "2/3" }],
  );
  // Neither a partial key nor a large product can be expanded into a short
  // list of point lookups. Both must still find every matching row.
  const seq = {
    column: "seq",
    op: "in",
    values: Array.from({ length: 129 }, (_, i) => i + 1),
  };
  for (const filters of [[seq], [seq, predicates[1]]]) {
    assert.deepEqual(
      await table.scan({ predicates: filters, snapshot, batchSize: 1 }),
      rows,
    );
  }
});

test("oversized predicate keys cannot match but explicit bounds must be valid keys", async (t) => {
  const table = await embedded(t).createTable({
    name: "strings",
    primaryKey: ["id"],
    columns: [{ name: "id", type: "string" }],
  });
  const id = "x".repeat(16385);
  await table.insert({ id: "ok" });
  assert.deepEqual(
    await table.scan({ predicates: [{ column: "id", op: "eq", value: id }] }),
    [],
  );
  assert.deepEqual(
    await table.scan({
      predicates: [{ column: "id", op: "in", values: [id, "ok"] }],
    }),
    [{ id: "ok" }],
  );
  await assert.rejects(table.scan({ lower: { id } }), {
    code: "INVALID_ARGUMENT",
  });
});

test("key ranges intersect explicit bounds and stop at signed integer limits", async (t) => {
  const table = await embedded(t).createTable({
    name: "limits",
    columns: [{ name: "id", type: "int8" }],
    primaryKey: ["id"],
    splits: [{ id: 0 }, { id: 127 }],
  });
  const rows = [-128, -1, 0, 1, 126, 127].map((id) => ({ id }));
  await table.writeMany(rows.map((row) => ({ type: "insert", row })));
  const scan = (conditions, bounds) =>
    table.scan({
      batchSize: 1,
      predicates: conditions.map(([op, value]) => ({
        column: "id",
        op,
        value,
      })),
      ...bounds,
    });
  assert.deepEqual(await scan([["gt", 127]]), []);
  assert.deepEqual(await scan([["lte", 127]]), rows);
  assert.deepEqual(await scan([["lt", -128]]), []);
  assert.deepEqual(
    await scan([
      ["gte", 0],
      ["lt", 0],
    ]),
    [],
  );
  assert.deepEqual(
    await scan(
      [
        ["gt", -1],
        ["gte", -128],
        ["lt", 127],
      ],
      {
        lower: { id: 1 },
        upper: { id: 126 },
      },
    ),
    [{ id: 1 }],
  );
});
