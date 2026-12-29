import test from "node:test";
import assert from "node:assert/strict";
import {
  appendFileSync,
  readFileSync,
  writeFileSync,
  truncateSync,
  statSync,
} from "node:fs";
import { join } from "node:path";
import { spawnSync } from "node:child_process";
import { KuduClient } from "kudu-typescript";
import { directory, orders } from "./helpers.mjs";

test("seeded differential MVCC history across flushes, restarts, deletes and anchored pruning", async (t) => {
  const options = { directory: directory(t), checkpointEntries: 31 };
  let db = KuduClient.open(options);
  t.after(() => db.close());
  let table = await db.createTable({
    ...orders,
    splits: [{ id: 8 }],
    hash: [{ columns: ["id"], buckets: 3, seed: 22 }],
  });
  let seed = 0x741933;
  const next = (max) => {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
    return (seed >>> 8) % max;
  };
  const model = new Map();
  const current = () =>
    structuredClone([...model.values()].sort((a, b) => a.id - b.id));
  let snapshots = [{ snapshot: await table.snapshot(), rows: [] }];
  for (let step = 1; step <= 1200; step++) {
    const id = next(32);
    const old = model.get(id);
    const city = next(4) ? String(next(7)) : null;
    const units = BigInt(next(100000));
    switch (next(6)) {
      case 0:
        if (!old)
          await assert.rejects(table.delete({ id }), { code: "NOT_FOUND" });
        else {
          await table.delete({ id });
          model.delete(id);
        }
        break;
      case 1:
        if (old)
          await assert.rejects(table.insert({ id }), {
            code: "ALREADY_PRESENT",
          });
        else {
          await table.insert({ id, city });
          model.set(id, { id, city, units: 1n });
        }
        break;
      case 2:
        if (old) {
          await table.update({ id }, { units });
          model.set(id, { ...old, units });
        } else
          await assert.rejects(table.update({ id }, { city }), {
            code: "NOT_FOUND",
          });
        break;
      case 3:
        if (old) {
          await table.write([
            { type: "delete", key: { id } },
            { type: "insert", row: { id, units } },
          ]);
          model.set(id, { id, city: null, units });
          break;
        }
      // fall through to create the missing key
      case 4:
        await table.upsert({ id, units, city });
        model.set(id, { id, units, city });
        break;
      default:
        await table.upsert({ id, city });
        model.set(id, { id, city, units: old?.units ?? 1n });
    }
    if (step % 17 === 0)
      snapshots.push({ snapshot: await table.snapshot(), rows: current() });
    if (step % 37 === 0) await table.compact();
    if (step % 109 === 0) {
      db.close();
      db = KuduClient.open(options);
      table = await db.openTable("orders");
    }
    if (step % 143 === 0) {
      const cut = Math.floor(snapshots.length / 2);
      snapshots = snapshots.slice(cut);
      await table.compact({ before: snapshots[0].snapshot });
    }
    if (step % 13 === 0) {
      assert.deepEqual(
        await table.scan({ batchSize: 1 + next(6) }),
        current(),
        `step ${step}`,
      );
      const { snapshot, rows } = snapshots[next(snapshots.length)];
      assert.deepEqual(
        await table.scan({ snapshot, batchSize: 2 }),
        rows,
        `historical step ${step}`,
      );
      assert.deepEqual(
        await table.get({ id }, { snapshot }),
        rows.find((r) => r.id === id) ?? null,
      );
    }
  }
  for (const { snapshot, rows } of snapshots)
    assert.deepEqual(await table.scan({ snapshot }), rows);
});

test("history floor preserves anchors, removes dead keys, and persists the oldest readable revision", async (t) => {
  const options = { directory: directory(t), checkpointEntries: 1 };
  let db = KuduClient.open(options);
  t.after(() => db.close());
  let table = await db.createTable(orders);
  const old = await table.snapshot();
  for (let id = 0; id < 10; id++) await table.insert({ id, city: "initial" });
  for (let id = 0; id < 5; id++) await table.delete({ id });
  const before = await table.snapshot();
  await table.update({ id: 8 }, { city: "one" });
  await table.insert({ id: 2, city: "again" });
  await table.update({ id: 8 }, { units: 999 });
  const [stats] = await table.compact({ before });
  assert.equal(stats.indexedKeys, 6);
  assert.equal(stats.liveRows, 6);
  assert.equal(stats.baseCells, 26);
  db.close();
  db = KuduClient.open(options);
  table = await db.openTable("orders");
  await assert.rejects(table.scan({ snapshot: old }), {
    code: "SNAPSHOT_TOO_OLD",
  });
  assert.equal(await table.get({ id: 2 }, { snapshot: before }), null);
  assert.equal((await table.get({ id: 2 })).city, "again");
  assert.deepEqual(await table.get({ id: 8 }, { snapshot: before }), {
    id: 8,
    city: "initial",
    units: 1n,
  });
  assert.deepEqual(await table.get({ id: 8 }), {
    id: 8,
    city: "one",
    units: 999n,
  });
  assert.equal((await table.stats())[0].historyFloor, before.revisions[0]);
});

test("recovery repairs torn WAL tails, rejects checksum damage and releases locks on errors", async (t) => {
  const options = { directory: directory(t) };
  let db = KuduClient.open(options);
  const table = await db.createTable(orders);
  assert.throws(() => KuduClient.open(options), { code: "LOCKED" });
  const first = await table.insert({ id: 1, city: "A" }, { requestId: "once" });
  const path = join(options.directory, table.info.tablets[0].id + ".wal");
  const before = statSync(path).size;
  await table.update({ id: 1 }, { city: "B" });
  db.close();
  truncateSync(path, before + 19);
  db = KuduClient.open(options);
  const recovered = await db.openTable("orders");
  assert.equal((await recovered.get({ id: 1 })).city, "A");
  assert.deepEqual(
    await recovered.insert({ id: 1, city: "A" }, { requestId: "once" }),
    first,
  );
  db.close();
  appendFileSync(path, Buffer.from([0x4b, 0x54, 0x53]));
  db = KuduClient.open(options);
  db.close();
  const good = readFileSync(path);
  for (const index of [0, 8, good.length - 1]) {
    const damaged = Buffer.from(good);
    damaged[index] ^= 0xff;
    writeFileSync(path, damaged);
    assert.throws(() => KuduClient.open(options), { code: "CORRUPTION" });
  }
  writeFileSync(path, good);
  db = KuduClient.open(options);
  db.close();
});

test("an abrupt process exit releases the data lock and preserves acknowledged WAL writes", async (t) => {
  const dir = directory(t);
  const child = spawnSync(process.execPath, [
    "--input-type=module",
    "-e",
    `
    import {KuduClient} from "kudu-typescript";
    const db=KuduClient.open({directory:process.argv[1]});
    const table=await db.createTable({name:"t",columns:[{name:"id",type:"int32"}],primaryKey:["id"]});
    await table.insert({id:3});
    process.kill(process.pid,"SIGKILL");
  `,
    dir,
  ]);
  assert.equal(child.signal, "SIGKILL", child.stderr.toString());
  const db = KuduClient.open({ directory: dir });
  t.after(() => db.close());
  assert.deepEqual(await (await db.openTable("t")).scan(), [{ id: 3 }]);
});

test("concurrent clients serialize conflicting inserts and repeated requests survive checkpoint replay", async (t) => {
  const options = { directory: directory(t), checkpointEntries: 9 };
  let db = KuduClient.open(options);
  t.after(() => db.close());
  const table = await db.createTable(orders);
  const inserts = await Promise.allSettled(
    Array.from({ length: 32 }, (_, i) => table.insert({ id: 1, units: i })),
  );
  assert.equal(inserts.filter((r) => r.status === "fulfilled").length, 1);
  assert.ok(
    inserts
      .filter((r) => r.status === "rejected")
      .every((r) => r.reason.code === "ALREADY_PRESENT"),
  );
  const retry = () =>
    table.update({ id: 1 }, { city: "NYC" }, { requestId: "one" });
  const results = await Promise.all(Array.from({ length: 20 }, retry));
  assert.ok(results.every((r) => r.revision === results[0].revision));
  await table.update({ id: 1 }, { city: "Seoul" });
  db.close();
  db = KuduClient.open(options);
  const other = await db.openTable("orders");
  assert.deepEqual(
    await other.update({ id: 1 }, { city: "NYC" }, { requestId: "one" }),
    results[0],
  );
  assert.equal((await other.get({ id: 1 })).city, "Seoul");
});

test("a consistent snapshot makes progress under a continuous queue of concurrent writes", async (t) => {
  const db = KuduClient.open();
  t.after(() => db.close());
  const table = await db.createTable({ ...orders, splits: [{ id: 0 }] });
  const pending = Array.from({ length: 2000 }, (_, i) =>
    table.upsert({ id: i % 2 ? 1 : -1, units: i }),
  );
  const cuts = await Promise.all(
    Array.from({ length: 3 }, () => table.snapshot()),
  );
  await Promise.all(pending);
  for (const snapshot of cuts) {
    const first = await table.scan({ snapshot });
    assert.equal(first.length, 2);
    assert.equal(first[0].units, 2n * BigInt(snapshot.revisions[0] - 2));
    assert.equal(first[1].units, 2n * BigInt(snapshot.revisions[1] - 2) + 1n);
    assert.deepEqual(await table.scan({ snapshot }), first);
  }
});

test("previously initialized voter journals and cluster identity cannot be silently recreated", async (t) => {
  const { unlinkSync } = await import("node:fs");
  for (const part of ["identity", "catalog", "tablet"]) {
    const options = { directory: directory(t) };
    const db = KuduClient.open(options);
    const table = await db.createTable(orders);
    await table.insert({ id: 1 });
    const file =
      part === "identity"
        ? "identity"
        : (part === "catalog" ? "catalog" : table.info.tablets[0].id) + ".wal";
    db.close();
    unlinkSync(join(options.directory, file));
    assert.throws(() => KuduClient.open(options), { code: "CORRUPTION" });
  }
});

test("invalid nested metadata is rejected before it can enter the durable log", async (t) => {
  const options = { directory: directory(t) };
  let db = KuduClient.open(options);
  t.after(() => db.close());
  const circular = structuredClone(orders);
  circular.extra = circular;
  await assert.rejects(db.createTable(circular), { code: "INVALID_ARGUMENT" });
  await db.createTable(orders);
  db.close();
  db = KuduClient.open(options);
  assert.deepEqual(await db.listTables(), ["orders"]);
});
