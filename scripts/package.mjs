import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
const cwd = mkdtempSync(join(tmpdir(), "kudu-package-"));
const run = (bin, ...args) =>
  execFileSync(bin, args, { cwd, encoding: "utf8", timeout: 60000 }).trim();
try {
  const [packed] = JSON.parse(
    execFileSync(
      "npm",
      ["pack", "--json", "--ignore-scripts", "--pack-destination", cwd],
      { encoding: "utf8" },
    ),
  );
  assert.ok(packed.files.some((f) => f.path === "dist/index.d.ts"));
  assert.ok(
    packed.files.every(
      (f) => !f.path.startsWith("test/") && !f.path.startsWith("src/"),
    ),
  );
  writeFileSync(
    join(cwd, "package.json"),
    JSON.stringify({ name: "example", type: "module" }),
  );
  run(
    "npm",
    "install",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    "--offline",
    "./" + packed.filename,
  );
  writeFileSync(
    join(cwd, "consumer.ts"),
    `
    import { KuduClient, type Snapshot, type TableSpec } from 'kudu-typescript';
    import { startKuduServer, type KuduServer } from 'kudu-typescript/server';
    const start: (...args:Parameters<typeof startKuduServer>)=>Promise<KuduServer> = startKuduServer;
    const db = KuduClient.open();
    const spec: TableSpec = {name:'events', columns:[{name:'id', type:'int64'}], primaryKey:['id']};
    const table = await db.createTable(spec);
    await table.insert({id:33n});
    const snapshot: Snapshot = await table.snapshot();
    if ((await table.get({id:33n},{snapshot}))?.id !== 33n) throw Error("read");
    if (typeof start !== "function") throw Error("server export");
    db.close();
  `,
  );
  run(
    resolve("node_modules/.bin/tsc"),
    "--module",
    "nodenext",
    "--target",
    "es2023",
    "--lib",
    "es2023,esnext.disposable",
    "--strict",
    "consumer.ts",
  );
  run(process.execPath, "consumer.js");
  const examples = "node_modules/kudu-typescript/examples/";
  const cli = "node_modules/.bin/kudu-ts";
  const db = "--dir=" + join(cwd, "demo");
  assert.match(run(process.execPath, examples + "orders.mjs"), /Current/);
  run(process.execPath, examples + "cluster-config.mjs", "nodes");
  assert.ok(run(cli, "--help").includes("scan"));
  run(cli, "create", db, examples + "schema.json");
  run(cli, "write", db, "orders", examples + "mutations.json");
  assert.deepEqual(
    JSON.parse(run("node_modules/.bin/kudu-typescript", "tables", db)),
    ["orders"],
  );
  assert.deepEqual(
    run(cli, "scan", db, "orders")
      .split("\n")
      .map((line) => JSON.parse(line).units),
    [8, 3],
  );
  assert.equal(
    JSON.parse(run(cli, "snapshot", db, "orders")).revisions.length,
    2,
  );
  assert.equal(JSON.parse(run(cli, "compact", db, "orders")).length, 2);
  console.log(
    `Verified ${packed.filename} (${packed.size} bytes), declarations, both exports, examples and CLI commands.`,
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
