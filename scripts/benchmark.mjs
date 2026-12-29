import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { performance } from "node:perf_hooks";
import { KuduClient } from "kudu-typescript";

const count = Number(process.argv[2] ?? 10000);
assert.ok(Number.isSafeInteger(count) && count > 0 && count <= 1000000);
const directory = mkdtempSync(join(tmpdir(), "kudu-bench-"));
let db = KuduClient.open({ directory });
async function measure(task, run) {
  const begin = performance.now();
  const result = await run();
  console.log(task, Math.round(performance.now() - begin) + " ms");
  return result;
}
try {
  const table = await db.createTable({
    name: "events",
    primaryKey: ["id"],
    columns: [
      { name: "id", type: "int32" },
      { name: "status", type: "string" },
      { name: "amount", type: "int64" },
      { name: "detail", type: "string" },
    ],
    hash: [{ columns: ["id"], buckets: 4 }],
  });
  const bulk = async (n, make) => {
    for (let offset = 0; offset < n; offset += 1000) {
      const results = await table.writeMany(
        Array.from({ length: Math.min(1000, n - offset) }, (_, i) =>
          make(i + offset),
        ),
      );
      for (const batch of results) if (batch.error) throw batch.error;
    }
  };
  console.log(count, "rows in four durable tablets");
  await measure("Insert", () =>
    bulk(count, (id) => ({
      type: "insert",
      row: { id, status: "open", amount: BigInt(id), detail: "event-" + id },
    })),
  );
  const snapshot = await table.snapshot();
  await measure("Pack columns", () => table.compact());
  const updates = Math.ceil(count / 10);
  await measure("Update every tenth row", () =>
    bulk(updates, (i) => ({
      type: "update",
      key: { id: 10 * i },
      changes: { status: "paid" },
    })),
  );
  const stats = await table.stats();
  assert.equal(
    stats.reduce((n, s) => n + s.deltaCells, 0),
    updates,
  );
  await measure("Projected scan", async () => {
    let total = 0n;
    for await (const row of table.rows({
      columns: ["amount"],
      predicates: [{ column: "status", op: "eq", value: "paid" }],
    }))
      total += row.amount;
    assert.equal(total, 5n * BigInt(updates) * BigInt(updates - 1));
  });
  await measure("Checkpoint and reopen", async () => {
    await table.compact();
    db.close();
    db = KuduClient.open({ directory });
  });
  const recovered = await db.openTable("events");
  await measure("Historical scan", async () => {
    let seen = 0;
    for await (const row of recovered.rows({
      snapshot,
      columns: ["id", "status"],
    })) {
      assert.equal(row.id, seen++);
      assert.equal(row.status, "open");
    }
    assert.equal(seen, count);
  });
} finally {
  db.close();
  rmSync(directory, { recursive: true, force: true });
}
