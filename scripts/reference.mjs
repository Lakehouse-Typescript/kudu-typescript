import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, delimiter } from "node:path";
import assert from "node:assert/strict";
import { encodePrimaryKey, KuduClient } from "kudu-typescript";

const root = mkdtempSync(join(tmpdir(), "kudu-reference-"));
function artifact(path, checksum) {
  const name = path.split("/").at(-1);
  const file = join(process.env.KUDU_REFERENCE_DIR ?? root, name);
  if (!process.env.KUDU_REFERENCE_DIR)
    execFileSync("curl", [
      "-fsSL",
      "--max-time",
      "90",
      "-o",
      file,
      "https://repo.maven.apache.org/maven2/" + path,
    ]);
  assert.equal(
    createHash("sha256").update(readFileSync(file)).digest("hex"),
    checksum,
    name,
  );
  return file;
}
const db = KuduClient.open();
try {
  const cp = [
    root,
    artifact(
      "org/apache/kudu/kudu-client/1.18.3/kudu-client-1.18.3.jar",
      "fd2e38214205acc5cb06c749a76c47572434e9c76533121073405fb7ea364ad3",
    ),
    artifact(
      "org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar",
      "d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0",
    ),
  ].join(delimiter);
  execFileSync("javac", [
    "-encoding",
    "UTF-8",
    "-cp",
    cp,
    "-d",
    root,
    "scripts/KeyReference.java",
  ]);
  const output = execFileSync(
    "java",
    ["-cp", cp, "org.apache.kudu.client.KeyReference"],
    { encoding: "utf8", maxBuffer: 4 * 1024 * 1024 },
  );
  const spec = {
    name: "reference",
    columns: [
      { name: "tenant", type: "int32" },
      { name: "label", type: "string" },
      { name: "counter", type: "int64" },
      { name: "suffix", type: "binary" },
    ],
    primaryKey: ["tenant", "label", "counter", "suffix"],
    hash: [
      { columns: ["tenant", "label"], buckets: 11, seed: 42 },
      { columns: ["counter", "suffix"], buckets: 7, seed: 937 },
    ],
  };
  const table = await db.createTable(spec);
  const lines = output.trim().split("\n");
  assert.equal(lines.length, 2048);
  for (const line of lines) {
    const [tenant, label, counter, suffix, key, a, b] = line.split("\t");
    const row = {
      tenant: Number(tenant),
      label: Buffer.from(label, "base64").toString(),
      counter: BigInt(counter),
      suffix: Buffer.from(suffix, "base64"),
    };
    assert.equal(Buffer.from(encodePrimaryKey(spec, row)).toString("hex"), key);
    assert.deepEqual(table.tabletFor(row).buckets, [Number(a), Number(b)]);
  }
  console.log(
    "Matched 2048 composite primary keys and 4096 hash buckets against Apache Kudu Java 1.18.3.",
  );
} finally {
  db.close();
  rmSync(root, { recursive: true, force: true });
}
