import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:net";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { KuduClient } from "kudu-typescript";
import { nodeStatus } from "kudu-typescript/server";
import { directory, eventually, orders } from "./helpers.mjs";

async function addresses(ids) {
  const servers = ids.map(() => createServer());
  try {
    await Promise.all(
      servers.map(
        (s) =>
          new Promise((resolve, reject) =>
            s.on("error", reject).listen(0, "127.0.0.1", resolve),
          ),
      ),
    );
    return Object.fromEntries(
      ids.map((id, i) => [id, "http://127.0.0.1:" + servers[i].address().port]),
    );
  } finally {
    await Promise.all(
      servers.map((s) => new Promise((resolve) => s.close(resolve))),
    );
  }
}

async function cluster(t) {
  const root = directory(t);
  const ids = ["east", "west", "north"];
  const config = {
    nodes: await addresses(ids),
    clusterId: randomUUID(),
    clientToken: randomUUID(),
    rpcTimeoutMs: 1000,
    timeoutMs: 8000,
  };
  const peerToken = randomUUID();
  const processes = new Map();
  const stop = async (id, signal = "SIGKILL") => {
    const child = processes.get(id);
    if (!child) return;
    processes.delete(id);
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit");
    child.kill(signal);
    await exited;
  };
  const start = async (id) => {
    const path = join(root, id + ".json");
    writeFileSync(
      path,
      JSON.stringify({
        ...config,
        id,
        directory: join(root, id),
        peerToken,
        electionMs: 220,
        heartbeatMs: 45,
        checkpointEntries: 6,
      }),
    );
    const child = spawn(process.execPath, ["dist/cli.js", "server", path], {
      stdio: ["ignore", "pipe", "pipe"],
    });
    processes.set(id, child);
    let stderr = "";
    child.stderr.on("data", (data) => {
      stderr += data;
    });
    await new Promise((resolve, reject) => {
      child.on("error", reject);
      child.once("exit", () => reject(new Error(`${id} exited. ${stderr}`)));
      child.stdout.once("data", resolve);
    });
  };
  const status = (id, group) =>
    nodeStatus(config, id).then((list) => list.find((s) => s.group === group));
  const leader = async (group) =>
    eventually(async () => {
      const reports = await Promise.all(
        [...processes.keys()].map((id) => status(id, group)),
      );
      const found = reports.filter((s) => s?.role === "leader");
      if (
        found.length === 1 &&
        reports.every((s) => s?.healthy && s.leader === found[0].node)
      )
        return found[0].node;
    });
  const client = KuduClient.connect(config);
  t.after(async () => {
    client.close();
    await Promise.all(ids.map((id) => stop(id, "SIGTERM")));
  });
  await Promise.all(ids.map(start));
  return { ids, client, start, stop, leader, status, config };
}

test(
  "independent servers elect a replacement, install a compacted tablet, and recover after a full cold start",
  { timeout: 30000 },
  async (t) => {
    const { ids, client, start, stop, leader, status, config } =
      await cluster(t);
    const table = await client.createTable({
      ...orders,
      splits: [{ id: 0 }],
      columns: [
        ...orders.columns,
        { name: "data", type: "binary", nullable: true },
      ],
    });
    const original = {
      id: 3,
      city: "\0i123",
      units: 9007199254740995n,
      data: Uint8Array.of(0, 1, 128, 255),
    };
    const receipt = await table.insert(original, { requestId: "retry" });
    await table.insert({ id: -5 });
    const snapshot = await table.snapshot();
    const group = table.tabletFor({ id: 3 }).id;
    const first = await leader(group);
    await stop(first);
    const next = await leader(group);
    assert.notEqual(next, first);
    assert.deepEqual(
      await table.insert(original, { requestId: "retry" }),
      receipt,
    );
    assert.deepEqual(await table.get({ id: 3 }), original);
    for (let n = 0; n < 15; n++)
      await table.update({ id: 3 }, { city: String(n) });
    await table.compact();
    const checkpoint = (await status(next, group)).checkpointIndex;
    await start(first);
    await eventually(async () => {
      const g = await status(first, group);
      return (
        g?.checkpointIndex >= checkpoint && g.appliedIndex > receipt.revision
      );
    });
    await stop(next);
    assert.deepEqual(await table.get({ id: 3 }), { ...original, city: "14" });
    assert.deepEqual(await table.get({ id: 3 }, { snapshot }), original);
    await Promise.all(ids.map((id) => stop(id)));
    await Promise.all(ids.map(start));
    const recovered = await client.openTable("orders");
    assert.deepEqual(await recovered.get({ id: 3 }, { snapshot }), original);
    assert.deepEqual(
      await recovered.scan({ columns: ["id", "city"], batchSize: 1 }),
      [
        { id: -5, city: null },
        { id: 3, city: "14" },
      ],
    );
    assert.deepEqual(
      await recovered.insert(original, { requestId: "retry" }),
      receipt,
    );
    await assert.rejects(
      nodeStatus({ ...config, clientToken: "other" }, first),
      { code: "UNAUTHORIZED" },
    );
    await assert.rejects(nodeStatus({ ...config, clusterId: "other" }, first), {
      code: "CONFLICT",
    });
  },
);

test(
  "a minority can neither acknowledge a write nor serve a latest read, and its conflicting suffix is replaced",
  { timeout: 25000 },
  async (t) => {
    const { ids, client, start, stop, leader, status, config } =
      await cluster(t);
    const table = await client.createTable(orders);
    await table.insert({ id: 1, city: "Paris" });
    const group = table.info.tablets[0].id;
    const first = await leader(group);
    const others = ids.filter((id) => id !== first);
    const impatient = KuduClient.connect({
      ...config,
      timeoutMs: 400,
      rpcTimeoutMs: 120,
    });
    t.after(() => impatient.close());
    const handle = await impatient.openTable("orders");
    await eventually(async () =>
      (await Promise.all(ids.map((id) => status(id, group)))).every(
        (g) => g.commitIndex >= 2,
      ),
    );
    await Promise.all(others.map((id) => stop(id)));
    await assert.rejects(handle.update({ id: 1 }, { city: "lost" }), {
      code: "UNAVAILABLE",
    });
    await assert.rejects(handle.get({ id: 1 }), { code: "UNAVAILABLE" });
    const former = await status(first, group);
    assert.ok(former.lastIndex > former.commitIndex);
    await stop(first);
    await Promise.all(others.map(start));
    await leader(group);
    assert.equal((await table.get({ id: 1 })).city, "Paris");
    await table.update({ id: 1 }, { city: "Oslo" });
    await start(first);
    await eventually(
      async () => (await status(first, group))?.appliedIndex > former.lastIndex,
    );
    assert.equal((await table.get({ id: 1 })).city, "Oslo");
  },
);

test(
  "replication factor controls placement and disjoint single-voter tablets stay independent",
  { timeout: 20000 },
  async (t) => {
    const { ids, client, start, stop, status } = await cluster(t);
    const table = await client.createTable({
      ...orders,
      splits: [{ id: 0 }, { id: 20 }],
      replicationFactor: 1,
    });
    await table.insert({ id: -1 });
    await table.insert({ id: 10 });
    const a = table.tabletFor({ id: -1 });
    const b = table.tabletFor({ id: 10 });
    assert.notEqual(a.voters[0], b.voters[0]);
    await eventually(
      async () => (await status(b.voters[0], b.id))?.role === "leader",
    );
    for (const id of ids.filter((id) => !b.voters.includes(id)))
      assert.equal(await status(id, b.id), undefined);
    const hashed = await client.createTable({
      ...orders,
      name: "hashed",
      replicationFactor: 1,
      hash: [{ columns: ["id"], buckets: 3 }],
    });
    let id = 1;
    while (hashed.tabletFor({ id }).voters[0] === a.voters[0]) id++;
    await hashed.insert({ id });
    const first = { station: "A\0", sample: -128 };
    const readings = await client.createTable({
      name: "readings",
      columns: [
        { name: "station", type: "string" },
        { name: "sample", type: "int8" },
      ],
      primaryKey: ["station", "sample"],
      splits: [first],
      replicationFactor: 1,
    });
    await readings.insert(first);
    await stop(a.voters[0]);
    // Both the negative range and one of the hash buckets are offline.
    assert.deepEqual(
      await table.scan({
        predicates: [{ column: "id", op: "in", values: [20, 10, 10] }],
        columns: ["id"],
      }),
      [{ id: 10 }],
    );
    assert.deepEqual(
      await hashed.scan({
        predicates: [{ column: "id", op: "in", values: [id] }],
        columns: ["id"],
      }),
      [{ id }],
    );
    assert.deepEqual(
      await hashed.scan({
        predicates: [{ column: "id", op: "eq", value: id }],
        columns: ["id"],
      }),
      [{ id }],
    );
    assert.deepEqual(
      await table.scan({
        lower: { id: 0 },
        upper: { id: 20 },
        columns: ["id"],
      }),
      [{ id: 10 }],
    );
    // The negative range is offline. Equivalent predicates must not need it.
    for (const [left, low, right, high] of [
      ["gte", 0, "lt", 20],
      ["gt", -1, "lte", 19],
    ]) {
      assert.deepEqual(
        await table.scan({
          predicates: [
            { column: "id", op: left, value: low },
            { column: "id", op: right, value: high },
          ],
          columns: ["id"],
        }),
        [{ id: 10 }],
      );
    }
    for (const [op, value] of [
      ["eq", "A\0"],
      ["gt", "A"],
    ]) {
      assert.deepEqual(
        await readings.scan({ predicates: [{ column: "station", op, value }] }),
        [first],
      );
    }
    await start(a.voters[0]);
    assert.deepEqual(await table.scan({ columns: ["id"] }), [
      { id: -1 },
      { id: 10 },
    ]);
  },
);
