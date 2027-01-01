#!/usr/bin/env node
import { createRequire } from "node:module";
import { readFileSync } from "node:fs";
import { KuduClient } from "./client.js";
import { decode, encode } from "./protocol.js";
import { nodeStatus, startKuduServer, type ServerOptions } from "./server.js";
import { check, KuduError } from "./types.js";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === "kudu-typescript" ? invokedName : "kudu-ts";

const usage = `Usage:
  ${cliName} server NODE.json
  ${cliName} status CLIENT.json
  ${cliName} tables CLIENT.json
  ${cliName} create CLIENT.json SPEC.json
  ${cliName} write CLIENT.json TABLE MUTATIONS.json
  ${cliName} scan CLIENT.json TABLE [OPTIONS.json]
  ${cliName} snapshot CLIENT.json TABLE
  ${cliName} compact CLIENT.json TABLE

Options:
  -h, --help  Show this help
  --version   Print the installed version

Use --dir=PATH for embedded table commands. Status reads a cluster configuration.

Example:
  ${cliName} tables --dir=./warehouse`;
function json(path: string) {
  check(!!path, "Expected a JSON file path");
  return decode(readFileSync(path, "utf8"));
}
function print(value: unknown) {
  process.stdout.write(encode(value) + "\n");
}
async function main([action, path, name, file]: string[]) {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as {
      version: string;
    };
    console.log(version);
    return;
  }
  if (!action || action === "--help" || action === "-h") {
    console.log(usage);
    return;
  }
  check(
    !action.startsWith("-"),
    `Unknown option ${action}. Run ${cliName} --help for usage.`,
  );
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
