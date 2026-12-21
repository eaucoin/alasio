import assert from "node:assert/strict";
import { test } from "node:test";

import { gapBin, gapCounts, SAMPLE_IDLE_GAPS, SEED_GAPS, seeded } from "../src/gateway/gaps.ts";
import { EXPECTED_RATIO, holdOf, type HoldInputs, makeTierInputs, MAX_PRESSURE, overBudget, pressureOf, reclaimedHoldOf, reclaimOf, SEED_WASTED_SHARE, T1_THAW_MS, T3_RESTORE_MS, T4_RESTORE_MS, TRIGGER_BYTES, WAIT_WORTH, ZSWAP_FAULT_BYTES_PER_MS } from "../src/gateway/tiers.ts";

// The gateway's tier policy, as numbers: what a frozen session's hold comes to of its memory, its conversation's gaps, its
// node's memory and its promotes.

const MiB = 1024 ** 2;
const GiB = 1024 ** 3;
const minutes = (ms: number) => Math.round((ms / 60_000) * 10) / 10;

/** A 512 MiB frozen session's inputs, its floor 5 min, on a node with room to spare, promoting none. */
const inputs = (given: Partial<HoldInputs> = {}): HoldInputs => ({
  bytes: 512 * MiB,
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
  assert.deepEqual(seed.map((count) => Math.round(count * 10) / 10), [6.5, 2.2, 1.2, 1.7, 1.2, 2, 4.2, 0.9]);
  // A conversation's own gaps outweigh the seed once it has had as many.
  assert.deepEqual(seeded([0, 100, 0, 0, 0, 0, 0, 0]).map(Math.round), [7, 102, 1, 2, 1, 2, 4, 1]);
});

test("a frozen session is held exactly until its idle time passes the break-even point, its memory's rent against a restore's wait, absent pressure, the 2-competitive rule; however its conversation's gaps run, which no hold of the rule shortens", () => {
  // The break-even point of a 512 MiB session, as WAIT_WORTH is calibrated: half an hour, and held so, though the sample's gaps
  // past 5 min mostly run past half an hour.
  const large = holdOf(inputs());
  assert.equal(large.buy, WAIT_WORTH * (T3_RESTORE_MS - T1_THAW_MS));
  assert.equal(large.breakEvenMs, (large.buy / large.rent) * 1000);
  assert.deepEqual([minutes(large.breakEvenMs), minutes(large.holdMs)], [30, 30]);
  // Its rent against its memory: a quarter of it, four times as long.
  assert.deepEqual([minutes(holdOf(inputs({ bytes: 128 * MiB })).holdMs), minutes(holdOf(inputs({ bytes: 1024 * MiB })).holdMs)], [120, 15]);
  // Released cold, its next turn waits longer: held longer.
  assert.equal(minutes(holdOf(inputs({ releasedWaitMs: 3_440 })).holdMs), 49.4);
});

test("a frozen session is never held for less than its floor, releaseAfter, however its node's pressure says", () => {
  for (const pressure of [1, 4, MAX_PRESSURE]) {
    for (const bytes of [64 * MiB, 512 * MiB, 4 * GiB]) {
      const hold = holdOf(inputs({ bytes, pressure }));
      assert.equal(hold.holdMs, Math.max(5 * 60_000, hold.breakEvenMs), `${bytes} bytes at pressure ${pressure}`);
      assert.ok(hold.holdMs >= 5 * 60_000);
    }
  }
  // A floor of none, as a test's, holds it for its break-even point.
  const none = holdOf(inputs({ floorMs: 0, bytes: 4 * GiB, pressure: MAX_PRESSURE }));
  assert.equal(none.holdMs, none.breakEvenMs);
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

test("a frozen session is reclaimed once its idle time passes its next turn's faulting back, priced as a wait is, over the rent reclaiming saves: sooner under pressure and at a better ratio, whatever its size at a ratio held", () => {
  const mib512 = reclaimOf({ bytes: 512 * 1024 ** 2, pressure: 1 });
  assert.equal(Math.round(mib512.faultMs), Math.round((512 * 1024 ** 2) / ZSWAP_FAULT_BYTES_PER_MS));
  // The rule: buy (its wait's worth) over rent saved (what it no longer holds, at its pressure).
  assert.equal(mib512.reclaimAfterMs, ((WAIT_WORTH * mib512.faultMs) / ((512 * 1024 ** 2) * (1 - 1 / EXPECTED_RATIO))) * 1000);
  // About 27 minutes for any size, at the expected ratio and no pressure.
  assert.ok(Math.abs(reclaimOf({ bytes: 2 * 1024 ** 3, pressure: 1 }).reclaimAfterMs - mib512.reclaimAfterMs) < 1);
  assert.ok(mib512.reclaimAfterMs > 26 * 60_000 && mib512.reclaimAfterMs < 28 * 60_000, String(mib512.reclaimAfterMs));
  assert.ok(reclaimOf({ bytes: 512 * 1024 ** 2, pressure: 4 }).reclaimAfterMs < mib512.reclaimAfterMs / 3.9);
  assert.ok(reclaimOf({ bytes: 512 * 1024 ** 2, pressure: 1, ratio: 4 }).reclaimAfterMs < mib512.reclaimAfterMs);
});

test("a reclaimed session is held as priced at what it holds compressed, its next turn's wait once released less its faulting back, and never shorter than were it not reclaimed", () => {
  const inputs: HoldInputs = { bytes: 512 * 1024 ** 2, floorMs: 0, releasedWaitMs: T4_RESTORE_MS, pressure: 1, wastedShare: null, promoteHoldMs: 0 };
  const unreclaimed = holdOf(inputs);
  const reclaimed = reclaimedHoldOf(inputs, { movedBytes: 512 * 1024 ** 2, zswapBytes: 128 * 1024 ** 2 }, unreclaimed);
  const priced = holdOf({ ...inputs, bytes: 128 * 1024 ** 2, releasedWaitMs: T4_RESTORE_MS - (512 * 1024 ** 2) / ZSWAP_FAULT_BYTES_PER_MS });
  assert.deepEqual(reclaimed, priced);
  assert.ok(reclaimed.holdMs > unreclaimed.holdMs);
  // A reclaim that took almost nothing, its wait's faulting back all but its whole restore's: held as were it not.
  assert.deepEqual(reclaimedHoldOf({ ...inputs, releasedWaitMs: 1_000 }, { movedBytes: 512 * 1024 ** 2, zswapBytes: 510 * 1024 ** 2 }, holdOf({ ...inputs, releasedWaitMs: 1_000 })), holdOf({ ...inputs, releasedWaitMs: 1_000 }));
});
