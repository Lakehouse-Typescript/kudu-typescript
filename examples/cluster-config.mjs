import { randomUUID } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";

const root = resolve(process.argv[2] ?? "demo-cluster");
const base = Number(process.argv[3] ?? 17400);
const ids = ["north", "east", "west"];
const nodes = Object.fromEntries(
  ids.map((id, i) => [id, "http://127.0.0.1:" + (base + i)]),
);
const config = { clusterId: randomUUID(), nodes, clientToken: randomUUID() };
const peerToken = randomUUID();
mkdirSync(root, { mode: 0o700 });
function save(name, value) {
  writeFileSync(
    join(root, name + ".json"),
    JSON.stringify(value, null, 2) + "\n",
    { mode: 0o600, flag: "wx" },
  );
}
save("client", config);
for (const id of ids)
  save(id, { ...config, id, peerToken, directory: join(root, id) });
console.log("Created client and server configurations in", root);
