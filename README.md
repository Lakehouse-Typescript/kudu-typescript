# Kudu TypeScript - Update columnar tables by key and read snapshots

Store changing records in typed columns, update rows by primary key, and read a consistent snapshot while writes continue. Use the same TypeScript client with an embedded database or a cluster of Node.js servers.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Storage and operations guide](https://github.com/Lakehouse-Typescript/kudu-typescript/blob/main/GUIDE.md) · [Feature reference](https://github.com/Lakehouse-Typescript/kudu-typescript/blob/main/FEATURES.md) · [Runnable example](examples/orders.mjs) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Use Node.js 22.15 or later. Disk storage uses a local Linux filesystem and `flock` from util-linux. The engine uses Node.js built-ins at runtime.

```sh
npm ci
npm run demo
```

The example writes two orders in separate tablets, captures a snapshot, changes one order and deletes the other. It compacts and reopens the database before reading both views.

```text
Snapshot [ { id: 42, city: 'Oslo', units: 5n }, { id: 101, city: 'Paris', units: 3n } ]
Current [ { id: 42, city: 'Oslo', units: 8n } ]
```

## Update by key

After `npm run build`, run this as an ES module in the repository.

```js
import { KuduClient } from "kudu-typescript";

const db = KuduClient.open();
try {
  const orders = await db.createTable({
    name: "orders",
    columns: [
      { name: "id", type: "int32" },
      { name: "city", type: "string" },
      { name: "units", type: "int64" },
    ],
    primaryKey: ["id"],
    splits: [{ id: 100 }],
  });

  await orders.insert({ id: 42, city: "Oslo", units: 5n });
  const snapshot = await orders.snapshot();
  await orders.update({ id: 42 }, { units: 8n });

  console.log(await orders.get({ id: 42 }, { snapshot })); // 5n units
  console.log(await orders.scan({ columns: ["id", "units"] })); // 8n units
} finally {
  db.close();
}
```

For durable storage, open with `KuduClient.open({ directory: "./shop" })`. Use `await db.openTable("orders")` on later connections. A primary key stays fixed for the lifetime of the row.

## Run three servers

Generate credentials and a separate data directory path for each node. The example uses loopback ports 17400 through 17402. Run each server command in its own terminal after the build.

```sh
node examples/cluster-config.mjs demo-cluster
node dist/cli.js server demo-cluster/north.json
node dist/cli.js server demo-cluster/east.json
node dist/cli.js server demo-cluster/west.json
```

Use a fourth terminal to create, populate and scan the table.

```sh
node dist/cli.js create demo-cluster/client.json examples/schema.json
node dist/cli.js write demo-cluster/client.json orders examples/mutations.json
node dist/cli.js scan demo-cluster/client.json orders
node dist/cli.js status demo-cluster/client.json
```

Each tablet elects a leader independently. With three voters, two servers can keep the table available through a single server outage. A returning replica catches up from the log or a columnar checkpoint.

## Scope

This independent engine implements Kudu-style tables and tablet replication in TypeScript. Its data directory, snapshot tokens, and HTTP protocol belong to this package. It uses static voter sets and keeps each replica's working data in memory. Use a private network or an encrypted tunnel for the HTTP endpoints.

The [guide](GUIDE.md) covers atomic write boundaries, retries, history retention, cluster configuration, and recovery. The [feature reference](FEATURES.md) lists supported types and comparison checks against Apache Kudu.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `kudu-ts`.

Run `node dist/cli.js tables --dir=./warehouse` to list tables in an embedded database. For a cluster, put the client JSON path in place of `--dir=./warehouse`.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `kudu-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `kudu-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/kudu-ts" --version
```

## Development

| Command | What it runs |
| --- | --- |
| `npm test` | Build, engine tests, recovery after interruptions, multi-process cluster |
| `npm run test:cluster` | Three independent server processes with failover and cold starts |
| `npm run test:package` | Offline installation, TypeScript consumer, CLI and examples |
| `npm run test:reference` | Key and partition comparison with the Apache Kudu Java client |
| `npm run benchmark -- 30000` | Durable writes, sparse updates, scans and recovery |
| `npm run typecheck` and `npm run lint` | Strict TypeScript and formatting checks |
