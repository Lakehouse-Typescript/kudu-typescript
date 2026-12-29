#!/usr/bin/env node
import { readFileSync } from "node:fs";
import { KuduClient } from "./client.js";
import { decode, encode } from "./protocol.js";
import { nodeStatus, startKuduServer, type ServerOptions } from "./server.js";
import { check, KuduError } from "./types.js";

const usage = `Usage
  kudu-ts server NODE.json
  kudu-ts status CLIENT.json
  kudu-ts tables CLIENT.json
  kudu-ts create CLIENT.json SPEC.json
  kudu-ts write CLIENT.json TABLE MUTATIONS.json
  kudu-ts scan CLIENT.json TABLE [OPTIONS.json]
  kudu-ts snapshot CLIENT.json TABLE
  kudu-ts compact CLIENT.json TABLE

Use --dir=PATH in place of CLIENT.json to open an embedded database.`;
function json(path: string) {
  check(!!path, "Expected a JSON file path");
  return decode(readFileSync(path, "utf8"));
}
function print(value: unknown) {
  process.stdout.write(encode(value) + "\n");
}
async function main([action, path, name, file]: string[]) {
  if (!action || action === "--help" || action === "-h") {
    console.log(usage);
    return;
  }
  check(path, usage);
  if (action === "server") {
    const options: ServerOptions = json(path);
    const server = await startKuduServer(options);
    const stop = async () => {
      await server.close();
    };
    process.once("SIGTERM", stop);
    process.once("SIGINT", stop);
    print({ ready: options.id, origin: options.nodes[options.id] });
    return;
  }
  if (action === "status") {
    const options = json(path);
    await Promise.all(
      Object.keys(options.nodes).map(async (id) => {
        try {
          print({ id, groups: await nodeStatus(options, id) });
        } catch (e) {
          print({ id, error: String(e) });
          process.exitCode = 1;
        }
      }),
    );
    return;
  }
  check(
    ["create", "tables", "snapshot", "compact", "scan", "write"].includes(
      action,
    ),
    usage,
  );
  const client = path.startsWith("--dir=")
    ? KuduClient.open({ directory: path.slice(6) })
    : KuduClient.connect(json(path));
  try {
    if (action === "create") {
      print((await client.createTable(json(name))).info);
      return;
    }
    if (action === "tables") {
      print(await client.listTables());
      return;
    }
    check(name, usage);
    const table = await client.openTable(name);
    if (action === "snapshot") print(await table.snapshot());
    if (action === "compact") print(await table.compact());
    if (action === "scan")
      for await (const row of table.rows(file ? json(file) : {})) print(row);
    if (action === "write")
      for (const batch of await table.writeMany(json(file))) {
        if ("error" in batch) {
          process.exitCode = 1;
          print({
            indexes: batch.indexes,
            code: batch.error.code,
            message: batch.error.message,
          });
        } else print(batch);
      }
  } finally {
    client.close();
  }
}
main(process.argv.slice(2)).catch((e) => {
  console.error(e instanceof KuduError ? `${e.code} ${e.message}` : String(e));
  process.exitCode = 1;
});
