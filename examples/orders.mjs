// Run `npm run demo` from the repository root.

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { KuduClient } from "kudu-typescript";

const directory = mkdtempSync(join(tmpdir(), "kudu-orders-"));
let db = KuduClient.open({ directory });
try {
  const table = await db.createTable({
    name: "orders",
    primaryKey: ["id"],
    columns: [
      { name: "id", type: "int32" },
      { name: "city", type: "string" },
      { name: "units", type: "int64" },
    ],
    splits: [{ id: 100 }],
  });
  const batches = await table.writeMany([
    { type: "insert", row: { id: 101, city: "Paris", units: 3n } },
    { type: "insert", row: { id: 42, city: "Oslo", units: 5n } },
  ]);
  for (const batch of batches) if ("error" in batch) throw batch.error;
  const before = await table.snapshot();
  await table.update({ id: 42 }, { units: 8n });
  await table.delete({ id: 101 });
  await table.compact();
  db.close();

  db = KuduClient.open({ directory });
  const reopened = await db.openTable("orders");
  const original = await reopened.scan({ snapshot: before });
  const current = await reopened.scan();
  assert.deepEqual(
    original.map((r) => r.units),
    [5n, 3n],
  );
  assert.deepEqual(current, [{ id: 42, city: "Oslo", units: 8n }]);
  console.log("Snapshot", original);
  console.log("Current", current);
} finally {
  db.close();
  rmSync(directory, { recursive: true, force: true });
}
