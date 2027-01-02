import assert from "node:assert/strict";
import { test } from "node:test";
import { serialize, deserialize } from "node:v8";
import { majority } from "../dist/quorum.js";
import { Raft } from "../dist/raft.js";
import { Directory } from "../dist/journal.js";
import { directory, eventually } from "./helpers.mjs";

test("quorum resolves when the available votes already decide it", async () => {
  assert.equal(await majority([], 0), true);
  assert.equal(await majority([], 1), false);
  assert.equal(await majority([new Promise(() => {})], 2), false);
  assert.equal(await majority([Promise.resolve(true), Promise.reject(new Error("offline"))], 1), true);
});

class History {
  entries = [];
  apply(command, index) {
    this.entries.push(command);
    return index;
  }
  snapshot() {
    return serialize(this.entries);
  }
  restore(image) {
    this.entries = deserialize(image);
  }
}
const timing = { electionMs: 100, heartbeatMs: 20, checkpointEntries: 4 };

test("term and one vote per term survive restart, stale logs and out-of-order messages are rejected", (t) => {
  const dir = directory(t);
  const data = new Directory(dir, "test");
  const machine = new History();
  const open = () =>
    new Raft(
      "ballots",
      "c",
      ["a", "b", "c"],
      machine,
      async () => assert.fail(),
      timing,
      data,
    );
  let node = open();
  t.after(() => {
    node.close();
    data.close();
  });
  const vote = { kind: "vote", from: "a", term: 3, last: 0, lastTerm: 0 };
  assert.ok(node.receive(vote).ok);
  node.close();
  node = open();
  assert.equal(node.receive({ ...vote, from: "b" }).ok, false);
  assert.equal(node.receive({ ...vote, term: 2 }).term, 3);
  const append = {
    kind: "append",
    from: "a",
    term: 3,
    prev: 0,
    prevTerm: 0,
    commit: 0,
    entries: [
      { index: 1, term: 3, command: "one" },
      { index: 2, term: 3, command: "abandoned" },
    ],
  };
  assert.ok(node.receive(append).ok);
  assert.deepEqual(machine.entries, []);
  assert.equal(
    node.receive({ ...vote, from: "b", term: 4, last: 10, lastTerm: 2 }).ok,
    false,
  );
  assert.equal(node.receive({ ...append, commit: 2 }).ok, false);
  assert.ok(
    node.receive({ ...vote, from: "b", term: 5, last: 2, lastTerm: 4 }).ok,
  );
  const msg = {
    ...append,
    from: "b",
    term: 5,
    prev: 1,
    prevTerm: 3,
    commit: 2,
    entries: [],
  };
  assert.equal(node.receive({ ...msg, prevTerm: 2 }).ok, false);
  assert.ok(node.receive(msg).ok);
  assert.deepEqual(machine.entries, ["one"]);
  assert.ok(
    node.receive({ ...msg, entries: [{ index: 2, term: 5, command: "two" }] })
      .ok,
  );
  assert.deepEqual(machine.entries, ["one", "two"]);
  assert.ok(node.receive(msg).ok);
  assert.deepEqual(machine.entries, ["one", "two"]);
  assert.equal(node.status().commitIndex, 2);
});

test(
  "five voters repair a live partition and retry an interrupted multi-chunk checkpoint",
  { timeout: 15000 },
  async (t) => {
    const ids = ["a", "b", "c", "d", "e"];
    const state = new Map(ids.map((id) => [id, new History()]));
    const nodes = new Map();
    let minority = new Set();
    let stalled;
    let failures = 0;
    let chunks = 0;
    const send = async (peer, group, rpc) => {
      assert.equal(group, "events");
      if (minority.has(peer) !== minority.has(rpc.from))
        throw new Error("partition");
      if (peer === stalled && rpc.kind === "install") {
        chunks++;
        if (rpc.offset > 0 && failures === 0) {
          failures++;
          throw new Error("transfer interrupted");
        }
      }
      return nodes.get(peer).receive(rpc);
    };
    for (const id of ids)
      nodes.set(id, new Raft("events", id, ids, state.get(id), send, timing));
    const timer = setInterval(() => {
      for (const node of nodes.values()) node.tick();
    }, 10);
    t.after(() => {
      clearInterval(timer);
      for (const n of nodes.values()) n.close();
    });
    function findLeader(names) {
      return eventually(() => {
        const leaders = names.filter(
          (id) => nodes.get(id).status().role === "leader",
        );
        if (
          leaders.length === 1 &&
          names.every((id) => nodes.get(id).status().leader === leaders[0])
        )
          return leaders[0];
      });
    }
    const original = await findLeader(ids);
    const old = nodes.get(original);
    await old.propose("start");
    await eventually(() =>
      [...state.values()].every((s) => s.entries[0] === "start"),
    );
    stalled = ids.find((id) => id !== original);
    minority = new Set([original, stalled]);
    await assert.rejects(old.propose("uncommitted"), { code: "UNAVAILABLE" });
    const replacement = await findLeader(ids.filter((id) => !minority.has(id)));
    const primary = nodes.get(replacement);
    const payload = "z".repeat(2 * 1024 * 1024 + 50);
    for (const event of [
      payload,
      "second",
      "third",
      "fourth",
      "fifth",
      "sixth",
    ])
      await primary.propose(event);
    await assert.rejects(
      old.read(() => state.get(original).entries),
      { code: "UNAVAILABLE" },
    );
    assert.deepEqual(state.get(original).entries, ["start"]);
    minority.clear();
    await eventually(() =>
      ids.every((id) => state.get(id).entries.length === 7),
    );
    assert.equal(failures, 1);
    assert.ok(chunks >= 5);
    for (const id of ids)
      assert.deepEqual(state.get(id).entries, [
        "start",
        payload,
        "second",
        "third",
        "fourth",
        "fifth",
        "sixth",
      ]);
    assert.equal(await findLeader(ids), replacement);
    await assert.rejects(old.propose("stale"), { code: "NOT_LEADER" });
  },
);
