import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { canaryBroken, readPathOf, rulesDeleted, settledCounts, shapingBroken, tornDown } from "../shaping.ts";

const counts = (sent: number, accepted: number, unshaped: number) => ({ sent, accepted, unshaped });
const PROXIED = { emulated: true, byUrls: false };
const BY_URLS = { emulated: true, byUrls: true };

test("a run whose every connection to the store went through toxiproxy, as many accepted as sent, is shaped", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(0, 0, 0) };
  assert.equal(shapingBroken("s3-standard", before, { "n1 agent": counts(14, 14, 0), "n1 node": counts(17, 17, 0) }, BY_URLS), null);
  // Its restores read through the agents' proxy: the node's own sent nothing, as it need not.
  assert.equal(shapingBroken("s3-standard", before, { "n1 agent": counts(14, 14, 0), "n1 node": counts(0, 0, 0) }, PROXIED), null);
  // Nothing counted, nor asked, where the profile is not emulated.
  assert.equal(shapingBroken("local", {}, {}, { emulated: false, byUrls: true }), null);
});

test("a run with a connection to the store that toxiproxy never saw, on any node or namespace, is not shaped, and says where", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(0, 0, 0) };
  assert.equal(
    shapingBroken("s3-standard", before, { "n1 agent": counts(14, 14, 0), "n1 node": counts(0, 0, 17) }, PROXIED),
    "the store was reached other than through s3-standard's toxiproxy: n1 node: 17 connections to the store unshaped, 0 sent to toxiproxy, 0 accepted by it",
  );
});

test("a run whose connections sent to toxiproxy it did not all accept, or more, is not shaped", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(5, 5, 0) };
  assert.match(shapingBroken("s3-express", before, { "n1 agent": counts(14, 13, 0), "n1 node": counts(5, 5, 0) }, PROXIED) ?? "", /n1 agent: 0 connections to the store unshaped, 4 sent to toxiproxy, 3 accepted by it/u);
  assert.match(shapingBroken("s3-express", before, { "n1 agent": counts(11, 11, 0), "n1 node": counts(5, 6, 0) }, PROXIED) ?? "", /n1 node: 0 connections to the store unshaped, 0 sent to toxiproxy, 1 accepted by it/u);
});

test("a run that sent toxiproxy nothing where it must have, or whose counts count nothing, is not shaped: the agents' saves always, the nodes' own reads where restores read by URLs", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(5, 5, 0) };
  assert.equal(
    shapingBroken("s3-standard", before, before, PROXIED),
    "the store was reached other than through s3-standard's toxiproxy: no node agent sent toxiproxy a connection, as every run's saves upload through it",
  );
  assert.equal(
    shapingBroken("s3-standard", before, { "n1 agent": counts(12, 12, 0), "n1 node": counts(5, 5, 0) }, BY_URLS),
    "the store was reached other than through s3-standard's toxiproxy: no node sent toxiproxy a connection of its own, as every run's restores from the bucket read the store by URLs from there",
  );
  // Counted on no node at all, on an emulated profile: nothing shaped.
  assert.match(shapingBroken("s3-express", {}, {}, BY_URLS) ?? "", /no node agent sent toxiproxy a connection.*no node sent toxiproxy a connection of its own/u);
  // Of two nodes, one restoring: the run's.
  const two = { ...before, "n2 agent": counts(0, 0, 0), "n2 node": counts(0, 0, 0) };
  assert.equal(shapingBroken("s3-standard", two, { ...two, "n1 agent": counts(12, 12, 0), "n1 node": counts(7, 7, 0) }, BY_URLS), null);
});

test("what was counted before the run is not the run's", () => {
  const before = { "n1 agent": counts(1, 1, 0), "n1 node": counts(3, 2, 4) };
  assert.equal(shapingBroken("s3-standard", before, { "n1 agent": counts(2, 2, 0), "n1 node": counts(5, 4, 4) }, BY_URLS), null);
});

test("the canary shows the count of connections around toxiproxy counting only where it moved by one in each namespace, and nothing went to toxiproxy for it", () => {
  const before = { "n1 agent": counts(4, 4, 0), "n1 node": counts(0, 0, 0) };
  assert.equal(canaryBroken(before, { "n1 agent": counts(4, 4, 1), "n1 node": counts(0, 0, 1) }), null);
  // Not counted, as where another rule decides before the count's.
  assert.equal(
    canaryBroken(before, { "n1 agent": counts(4, 4, 1), "n1 node": counts(0, 0, 0) }),
    "the canary's connections around toxiproxy were not counted as one each: n1 node: 0 connections unshaped, 0 sent to toxiproxy, 0 accepted by it",
  );
  // Counted twice, as a SYN sent again is; or sent to toxiproxy.
  assert.match(canaryBroken(before, { "n1 agent": counts(4, 4, 2), "n1 node": counts(0, 0, 1) }) ?? "", /n1 agent: 2 connections unshaped/u);
  assert.match(canaryBroken(before, { "n1 agent": counts(5, 5, 1), "n1 node": counts(0, 0, 1) }) ?? "", /n1 agent: 1 connections unshaped, 1 sent to toxiproxy, 1 accepted by it/u);
});

test("a toxiproxy's connections sent and accepted are read at once: a connection being made as they are read is waited out, and they agree", async () => {
  // A connection sent as accepted is first read, and accepted only after sent is read; then quiet.
  const acceptedReads = [4, 5, 5, 5];
  const sentReads = [5, 5];
  const read = { accepted: async () => acceptedReads.shift() ?? 5, sent: async () => sentReads.shift() ?? 5 };
  assert.deepEqual(await settledCounts(read, 5000, 1), { sent: 5, accepted: 5 });
  assert.deepEqual(acceptedReads, []);
  // Never agreeing within the bound, as of connections without end: the last read.
  let n = 0;
  const busy = { accepted: async () => n, sent: async () => (n += 1) };
  const settled = await settledCounts(busy, 50, 5);
  assert.equal(settled.sent, settled.accepted);
  assert.ok(n > 1);
});

test("the restores of a release read the store by URLs only where the agents are told the first release that does, and it is at or past it", () => {
  assert.equal(readPathOf("", "20261102.0-eaucoin.11"), "proxy");
  assert.equal(readPathOf("20261102.0-eaucoin.11", "20261102.0-eaucoin.10"), "proxy");
  assert.equal(readPathOf("20261102.0-eaucoin.11", "20261102.0-eaucoin.11"), "presigned");
  assert.equal(readPathOf("20261102.0-eaucoin.11", "20261102.0-eaucoin.12"), "presigned");
});

test("the rules of a comment are deleted one by one until none is left, and the loop fails at once where a deletion does", () => {
  const bin = mkdtempSync(join(tmpdir(), "bench-iptables-"));
  try {
    // An iptables that lists two rules of the comment and deletes them, or, where told, deletes none.
    const rules = join(bin, "rules");
    writeFileSync(rules, "2\n");
    writeFileSync(join(bin, "iptables"), `#!/bin/sh
n=$(cat "${rules}")
case "$*" in
  *" -L "*) i=1; while [ "$i" -le "$n" ]; do echo "$i ACCEPT tcp -- 0.0.0.0/0 0.0.0.0/0 /* bench-x */"; i=$((i + 1)); done ;;
  *" -D "*) [ -e "${bin}/refuse" ] && exit 1; echo $((n - 1)) > "${rules}" ;;
esac
`, { mode: 0o755 });
    const run = () => spawnSync("sh", ["-c", rulesDeleted("mangle", "POSTROUTING", "bench-x")], { env: { ...process.env, PATH: `${bin}:${process.env["PATH"]}` }, timeout: 5000 });
    const deleted = run();
    assert.deepEqual([deleted.status, readFileSync(rules, "utf8")], [0, "0\n"]);
    writeFileSync(rules, "1\n");
    writeFileSync(join(bin, "refuse"), "");
    const refused = run();
    assert.equal(refused.error, undefined, "the loop did not end");
    assert.equal(refused.status, 1);
  } finally {
    rmSync(bin, { recursive: true, force: true });
  }
});

test("what shaped the store is taken off after the teardown whatever came of it", async () => {
  const done: string[] = [];
  await assert.rejects(tornDown(async () => {
    done.push("teardown");
    throw new Error("the teardown failed");
  }, async () => void done.push("unshaped")), /the teardown failed/u);
  assert.deepEqual(done, ["teardown", "unshaped"]);
});
