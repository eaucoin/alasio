import assert from "node:assert/strict";
import { test } from "node:test";

import { shapingBroken } from "../shaping.ts";

const counts = (sent: number, accepted: number, unshaped: number) => ({ sent, accepted, unshaped });

test("a run whose every connection to the store went through toxiproxy, as many accepted as sent, is shaped", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(0, 0, 0) };
  assert.equal(shapingBroken("s3-standard", before, { "n1 agent": counts(14, 14, 0), "n1 node": counts(17, 17, 0) }), null);
  // Nothing counted where the profile is not emulated.
  assert.equal(shapingBroken("local", {}, {}), null);
});

test("a run with a connection to the store that toxiproxy never saw, on any node or namespace, is not shaped, and says where", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(0, 0, 0) };
  assert.equal(
    shapingBroken("s3-standard", before, { "n1 agent": counts(14, 14, 0), "n1 node": counts(0, 0, 17) }),
    "the store was reached other than through s3-standard's toxiproxy: n1 node: 17 connections to the store unshaped, 0 sent to toxiproxy, 0 accepted by it",
  );
});

test("a run whose connections sent to toxiproxy it did not all accept, or more, is not shaped", () => {
  const before = { "n1 agent": counts(10, 10, 0), "n1 node": counts(5, 5, 0) };
  assert.match(shapingBroken("s3-express", before, { "n1 agent": counts(14, 13, 0), "n1 node": counts(5, 5, 0) }) ?? "", /n1 agent: 0 connections to the store unshaped, 4 sent to toxiproxy, 3 accepted by it/u);
  assert.match(shapingBroken("s3-express", before, { "n1 agent": counts(10, 10, 0), "n1 node": counts(5, 6, 0) }) ?? "", /n1 node: 0 connections to the store unshaped, 0 sent to toxiproxy, 1 accepted by it/u);
});

test("what was counted before the run is not the run's", () => {
  const before = { "n1 node": counts(3, 2, 4) };
  assert.equal(shapingBroken("s3-standard", before, { "n1 node": counts(5, 4, 4) }), null);
});
