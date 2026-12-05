import assert from "node:assert/strict";
import { test } from "node:test";

import { makeClears } from "../src/node-agent/clears.ts";

test("a watch of a workspace's cache says whether it was cleared since the watch began, whatever another watch began since says, and of that workspace alone", () => {
  const clears = makeClears();
  const first = clears.watch("main/fs-abc");
  const other = clears.watch("main/fs-other");
  assert.equal(first.cleared(), false);
  clears.cleared("main/fs-abc");
  const second = clears.watch("main/fs-abc");
  assert.deepEqual([first.cleared(), second.cleared(), other.cleared()], [true, false, false]);
  clears.cleared("main/fs-abc");
  assert.deepEqual([first.cleared(), second.cleared()], [true, true]);
});

test("the clears of a workspace's cache are counted only while it is watched: none kept of a workspace once its last watch is done, however often a watch says it is", () => {
  const clears = makeClears();
  // Unwatched, a clear is counted of nothing.
  clears.cleared("main/fs-abc");
  assert.equal(clears.counted(), 0);
  const first = clears.watch("main/fs-abc");
  const second = clears.watch("main/fs-abc");
  clears.cleared("main/fs-abc");
  assert.equal(clears.counted(), 1);
  first.done();
  first.done();
  // Watched still by the second, which saw the clear.
  assert.deepEqual([clears.counted(), second.cleared()], [1, true]);
  second.done();
  assert.equal(clears.counted(), 0);
  // A watch begun anew counts from then.
  assert.equal(clears.watch("main/fs-abc").cleared(), false);
});
