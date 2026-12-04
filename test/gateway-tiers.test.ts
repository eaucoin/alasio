import assert from "node:assert/strict";
import { test } from "node:test";

import { gapBin, gapCounts, SAMPLE_IDLE_GAPS, SEED_GAPS, seeded } from "../src/gateway/gaps.ts";
import { holdOf, type HoldInputs, longerThan, makeTierInputs, MAX_PRESSURE, overBudget, pressureOf, SEED_WASTED_SHARE, T1_THAW_MS, T3_RESTORE_MS, TRIGGER_BYTES, WAIT_WORTH } from "../src/gateway/tiers.ts";

// The gateway's tier policy, as numbers: what a frozen session's hold comes to of its memory, its conversation's gaps, its
// node's memory and its promotes.

const MiB = 1024 ** 2;
const GiB = 1024 ** 3;
const minutes = (ms: number) => Math.round((ms / 60_000) * 10) / 10;

/** A 512 MiB frozen session's inputs, idle for 5 min already, its conversation's gaps the seed alone, on a node with room to spare, promoting none. */
const inputs = (given: Partial<HoldInputs> = {}): HoldInputs => ({
  bytes: 512 * MiB,
  gaps: seeded(null),
  floorMs: 5 * 60_000,
  releasedWaitMs: T3_RESTORE_MS,
  pressure: 1,
  wastedShare: null,
  promoteHoldMs: 120_000,
  ...given,
});

test("a conversation's idle gaps are counted in the bins of 5, 15 and 30 min, 1, 2, 6 and 24 h, and seeded with a sample of idle gaps, counted for 20", () => {
  assert.deepEqual([gapBin(0), gapBin(299_999), gapBin(300_000), gapBin(1_800_000), gapBin(86_400_000), gapBin(1e12)], [0, 0, 1, 3, 7, 7]);
  assert.deepEqual(gapCounts([60_000, 600_000, 600_000, 7 * 3_600_000, -1, Number.NaN]), [1, 2, 0, 0, 0, 0, 1, 0]);
  // The sample: 129 idle gaps, 33 % under 5 min, 26 % over 6 h.
  assert.equal(SAMPLE_IDLE_GAPS.reduce((sum, count) => sum + count, 0), 129);
  const seed = seeded(null);
  assert.equal(Math.round(seed.reduce((sum, count) => sum + count, 0)), SEED_GAPS);
  assert.equal(Math.round(longerThan(seed, 5 * 60_000) * 100), 67);
  assert.equal(Math.round(longerThan(seed, 6 * 3_600_000) * 100), 26);
  // A conversation's own gaps outweigh the seed once it has had as many.
  assert.deepEqual(seeded([0, 100, 0, 0, 0, 0, 0, 0]).map(Math.round), [7, 102, 1, 2, 1, 2, 4, 1]);
});

test("a frozen session's hold comes of the ski-rental break-even point, its memory's rent against a restore's wait, and of its conversation's gaps: with the seed alone, a large session is released at its floor, as its gaps past 5 min mostly run long; a small one is held into the 5-30 min valley; one whose own gaps are mostly 5-15 min is held past them", () => {
  // The break-even point of a 512 MiB session, as WAIT_WORTH is calibrated: half an hour.
  const large = holdOf(inputs());
  assert.equal(minutes(large.breakEvenMs), 30);
  assert.equal(large.buy, WAIT_WORTH * (T3_RESTORE_MS - T1_THAW_MS));
  // The seed: of gaps past 5 min, 75 % run past 30 min, so holding a 512 MiB session costs more than it gains.
  assert.equal(minutes(large.holdMs), 5);
  // A 128 MiB session's break-even point is 2 h: held to the end of the valley's 15-30 min bin, short of it.
  const small = holdOf(inputs({ bytes: 128 * MiB }));
  assert.equal(minutes(small.breakEvenMs), 120);
  assert.ok(small.holdMs > 15 * 60_000 && small.holdMs <= 30 * 60_000, `held ${minutes(small.holdMs)} min`);
  // A conversation whose own gaps are mostly 5-15 min: its 512 MiB session held past them, within its break-even point.
  const habitual = holdOf(inputs({ gaps: seeded([0, 100, 0, 0, 0, 0, 0, 0]) }));
  assert.ok(habitual.holdMs >= 15 * 60_000 && habitual.holdMs <= habitual.breakEvenMs, `held ${minutes(habitual.holdMs)} min`);
  // Released cold, its next turn waits longer: held longer.
  assert.ok(holdOf(inputs({ bytes: 128 * MiB, releasedWaitMs: 3_440 })).breakEvenMs > small.breakEvenMs);
});

test("a frozen session is never held for less than its floor, releaseAfter, however its node's pressure or its gaps say", () => {
  for (const pressure of [1, 4, MAX_PRESSURE]) {
    for (const bytes of [64 * MiB, 512 * MiB, 4 * GiB]) {
      const hold = holdOf(inputs({ bytes, pressure, gaps: seeded([0, 0, 0, 0, 0, 0, 0, 1_000]) }));
      assert.ok(hold.holdMs >= 5 * 60_000, `${bytes} bytes at pressure ${pressure} held ${minutes(hold.holdMs)} min`);
    }
  }
  // A floor of none, as a test's, holds it for its break-even point at most.
  assert.ok(holdOf(inputs({ floorMs: 0, bytes: 4 * GiB, pressure: MAX_PRESSURE })).holdMs <= 60_000);
});

test("a node's memory raises the rent as its budget fills and as its available memory nears the trigger above kubelet's soft eviction threshold; a node over its budget, or under the trigger, is over budget", () => {
  const roomy = { availableBytes: 12 * GiB, budgetBytes: 6 * GiB, budgetedBytes: 0 };
  assert.equal(pressureOf(null), 1);
  assert.equal(pressureOf(roomy), 1);
  assert.equal(pressureOf({ ...roomy, budgetedBytes: 3 * GiB }), 2);
  assert.equal(pressureOf({ ...roomy, budgetedBytes: 6 * GiB }), MAX_PRESSURE);
  assert.equal(pressureOf({ ...roomy, availableBytes: TRIGGER_BYTES + 2 * GiB }), 3);
  assert.equal(pressureOf({ ...roomy, availableBytes: TRIGGER_BYTES }), MAX_PRESSURE);
  // Under pressure, the break-even point comes sooner.
  assert.equal(minutes(holdOf(inputs({ pressure: 2 })).breakEvenMs), 15);
  assert.equal(overBudget(roomy), false);
  assert.equal(overBudget({ ...roomy, budgetedBytes: 6 * GiB + 1 }), true);
  assert.equal(overBudget({ ...roomy, availableBytes: TRIGGER_BYTES - 1 }), true);
  // The trigger sits above kubelet's soft eviction threshold, 1536 MiB, by a sandbox's request.
  assert.equal(TRIGGER_BYTES, 2 * GiB);
});

test("a wasted promote is charged to a session's release: the buy grows by the memory a promote holds for nothing, as often as its conversation's promotes are wasted, so its hold grows with them", () => {
  const tiers = makeTierInputs();
  assert.equal(tiers.wastedShareOf("main", "fs-a"), SEED_WASTED_SHARE);
  for (let n = 0; n < 10; n += 1) tiers.promoted("main", "fs-a", true);
  const wasteful = tiers.wastedShareOf("main", "fs-a");
  assert.ok(wasteful > 0.6, `${wasteful}`);
  for (let n = 0; n < 30; n += 1) tiers.promoted("main", "fs-b", false);
  assert.ok(tiers.wastedShareOf("main", "fs-b") < 0.1);
  const none = holdOf(inputs({ bytes: 128 * MiB }));
  const charged = holdOf(inputs({ bytes: 128 * MiB, wastedShare: wasteful }));
  assert.equal(Math.round(charged.buy - none.buy), Math.round(wasteful * 128 * MiB * 120));
  assert.ok(charged.breakEvenMs > none.breakEvenMs);
  // Gaps, as alasio's hints tell them, read seeded.
  tiers.setGaps("main", "fs-a", [0, 100, 0, 0, 0, 0, 0, 0]);
  assert.deepEqual(tiers.gapsOf("main", "fs-a"), seeded([0, 100, 0, 0, 0, 0, 0, 0]));
  assert.deepEqual(tiers.gapsOf("main", "fs-c"), seeded(null));
});
