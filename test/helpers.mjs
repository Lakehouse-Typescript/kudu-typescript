import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

export function directory(t) {
  const path = mkdtempSync(join(tmpdir(), "kudu-test-"));
  t.after(() => rmSync(path, { recursive: true, force: true }));
  return path;
}
export const orders = {
  name: "orders",
  columns: [
    { name: "id", type: "int32" },
    { name: "city", type: "string", nullable: true },
    { name: "units", type: "int64", default: 1n },
  ],
  primaryKey: ["id"],
};
export async function eventually(fn, timeout = 8000) {
  const start = Date.now();
  let last;
  do {
    try {
      const value = await fn();
      if (value) return value;
    } catch (e) {
      last = e;
    }
    await delay(20);
  } while (Date.now() - start < timeout);
  throw last ?? new Error("Condition did not converge");
}
