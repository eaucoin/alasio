/**
 * The sandbox gateway's tier policy: how long a frozen session (T1, ./sessions.ts) is held before it
 * is released into its snapshot (T3, or T4 where its node keeps no image of it), where the gateway
 * freezes idle sessions. It replaces the fixed time a frozen session was kept, and never releases a
 * session sooner than a gateway that freezes none would: never before `releaseAfter`.
 *
 * - The rule: ski rental, priced in byte-seconds. Holding a frozen session costs what it holds of
 *   its node for as long as it is held (rent, `bytes × pressure` a second): its memory, as its pod's
 *   cgroup counts it, or its pod's memory request where that is more, as the request is the node's
 *   room no other pod may take (./sessions.ts). Releasing it costs its next turn the wait of a
 *   restore rather than a thaw (buy), WAIT_WORTH for each millisecond of it, and, where the gateway
 *   promotes sessions, the memory a promote of it holds for nothing as often as a promote of the
 *   conversation's is wasted: its session restored and held for PROMOTE_HOLD_MS, no bind claiming it
 *   (./promotes.ts). A session is held until its idle time passes the break-even point, buy / rent,
 *   and released then, never less than `releaseAfter` (the floor) nor more than `frozenHoldMax`.
 *   At a rent that holds still, whenever its next turn comes, the rule pays at most twice what one
 *   told that time ahead would (2-competitive, and tight). The bound is of that rent alone: the
 *   break-even point is reckoned anew at the rent of each look, not of the rent accrued, so a rent
 *   that moves as its node's pressure does bounds it no more as stated; and its idle time counts
 *   from its last request, the minutes it ran idle before its freeze among it.
 * - Node memory raises the rent: the agent of the session's node says what is available, and the
 *   budget of what is held ahead of a session's need (half the memory running sessions leave)
 *   and what is (GET /memory). The rent grows as the budget fills, and as what is
 *   available nears TRIGGER_BYTES, above kubelet's soft eviction threshold, so the break-even point
 *   comes sooner.
 * - Where memory runs short, the budget overrides the rule: a node over its budget, or with less
 *   than TRIGGER_BYTES available, has its oldest frozen session released at once, however long its
 *   break-even point is yet, so the policy demotes before kubelet evicts; and a bind that finds no
 *   node with room for its pod's request, or a pod Pending for want of memory, has the oldest
 *   frozen session released first (./sessions.ts). Those releases are the memory constraint's, not
 *   the ski rental's, and void its bound for the sessions they take.
 * - The gaps: each conversation's idle gaps, as alasio counts them and tells the gateway with its
 *   turns' hints (./gaps.ts), seeded with a sample of idle gaps, are logged with each decision:
 *   kept for the decision log, from which a learned policy may later be fitted; no hold depends on them.
 *
 * - Reclaim, where the gateway reclaims frozen sessions (sessions.reclaim): a frozen session's memory
 *   moved into zswap on its node, compressed in RAM (../node-agent/freeze.ts reclaim), so it holds
 *   its compressed size rather than its whole, at the price of its next turn's faulting its pages
 *   back (ZSWAP_FAULT_BYTES_PER_MS) beside its thaw. The same rule, a rung down: a frozen session is
 *   reclaimed once its idle time passes that price over the rent reclaiming saves (reclaimOf), at
 *   EXPECTED_RATIO until its reclaim says what its pages take; and, reclaimed, is held until its
 *   idle time passes its own break-even, priced at what it holds compressed and its next turn's wait
 *   once released less a reclaimed thaw's, never sooner than were it not reclaimed (holdOf of both,
 *   the longer), within the floor and the cap. Its Lease stays T1, its reclaim marked beside it
 *   (../binder/bindings.ts RECLAIMED_ANNOTATION).
 *
 * Each decision is logged with what it was made of, and counted by its tier and what it did
 * (TIER_DECISIONS): T0's `freeze` and `release`; T1's `hold`, `reclaim`, `release`, `budget`
 * (released as its node is over its budget) and `room` (released for a pod's room).
 */
import { NODE_MEMORY_SOFT_EVICTION_BYTES } from "../node-agent/names.ts";
import { meter } from "../telemetry/index.ts";
import { seeded } from "./gaps.ts";

/** The count of the tier policy's decisions, as the module says. */
export const TIER_DECISIONS = "alasio.gateway.tier_decisions";
const decisions = meter.createCounter(TIER_DECISIONS, {
  description: "The tier policy's decisions, by the tier of the session decided of (T0, T1) and what it did: freeze or release of T0; hold, reclaim, release, budget or room of T1",
});

/** A decision of the policy, as TIER_DECISIONS counts it. */
export type TierDecision = { readonly tier: "T0"; readonly decision: "freeze" | "release" } | { readonly tier: "T1"; readonly decision: "hold" | "reclaim" | "release" | "budget" | "room" };

/** Counts `decision`. */
export const counted = ({ tier, decision }: TierDecision): void => decisions.add(1, { "alasio.gateway.tier": tier, "alasio.gateway.tier.decision": decision });

/**
 * The wait a frozen session's next turn has for it, added to a running one's: its thaw through
 * containerd's task API, as its node's agent answered it in an end-to-end freeze in CI:
 * 48 ms.
 */
export const T1_THAW_MS = 48;
/**
 * The wait a session released into its snapshot, its image kept on its node, adds to its next
 * turn: alasio's benchmark's turn replay at 10.0.23 (bench/alasio, local store, the idle/16
 * fixture, the model's first answer taking 3 s, 20 runs), T3's added latency, p50.
 */
export const T3_RESTORE_MS = 2_110;
/** The same of one whose image is in the store alone, restored cold: the same turn replay's T4 added latency, p50. */
export const T4_RESTORE_MS = 3_440;

/** How long a 512 MiB frozen session, on a node under no pressure, is held at its break-even point: the half hour a frozen session was first held for. */
const CALIBRATED_HOLD_S = 30 * 60;
const CALIBRATED_BYTES = 512 * 1024 ** 2;
/**
 * What a millisecond of a turn's wait is worth in memory held, in byte-seconds: as much as makes
 * a 512 MiB frozen session, on a node under no pressure, break even at half an hour, against a
 * warm restore's wait.
 */
export const WAIT_WORTH = (CALIBRATED_HOLD_S * CALIBRATED_BYTES) / (T3_RESTORE_MS - T1_THAW_MS);

/**
 * What a node's available memory is kept above, as its agent says it: kubelet's soft eviction
 * threshold and a sandbox's request, so a node's frozen sessions are released before kubelet
 * evicts what runs.
 */
export const TRIGGER_BYTES = NODE_MEMORY_SOFT_EVICTION_BYTES + 512 * 1024 ** 2;

/**
 * The share of a conversation's promotes wasted, its session restored and claimed by no bind,
 * before any of its own is known: a sample's turns that made no call of a session, 43 of 127
 * (34 %), counted for SEED_PROMOTES.
 */
export const SEED_WASTED_SHARE = 43 / 127;
/** How many promotes the seed's share counts for, against a conversation's own outcomes. */
export const SEED_PROMOTES = 10;

/** What a node's agent says of its memory that the policy reads (../sandbox/node-agents.ts NodeMemoryView). */
export interface NodePressure {
  readonly availableBytes: number;
  readonly budgetBytes: number;
  readonly budgetedBytes: number;
}

/** Whether `node` is over its budget of what is held ahead, or has less than TRIGGER_BYTES available: its oldest frozen session is released. */
export const overBudget = ({ availableBytes, budgetBytes, budgetedBytes }: NodePressure): boolean => budgetedBytes > budgetBytes || availableBytes < TRIGGER_BYTES;

/** The most the rent of memory held on a node is raised: a node over its budget has its oldest frozen session released instead (overBudget). */
export const MAX_PRESSURE = 20;

/**
 * How much the rent of memory held on `node` is raised: 1 on a node with room to spare, or where
 * its agent cannot say; as its budget fills, 1 / the share of it left; as its available memory
 * nears TRIGGER_BYTES, the budget over what is left above it; MAX_PRESSURE at most.
 */
export const pressureOf = (node: NodePressure | null): number => {
  if (node === null) return 1;
  if (node.budgetBytes <= 0) return MAX_PRESSURE;
  const left = 1 - node.budgetedBytes / node.budgetBytes;
  const above = node.availableBytes - TRIGGER_BYTES;
  const raised = Math.max(1, left > 0 ? 1 / left : MAX_PRESSURE, above > 0 ? node.budgetBytes / above : MAX_PRESSURE);
  return Math.min(MAX_PRESSURE, raised);
};

/** What a frozen session's hold is reckoned of. */
export interface HoldInputs {
  /** Its memory, as its pod's cgroup counts it. */
  readonly bytes: number;
  /** The least it is held for: `releaseAfter`. */
  readonly floorMs: number;
  /** The wait its next turn has once it is released: T3_RESTORE_MS, or T4_RESTORE_MS where its node keeps no image of it. */
  readonly releasedWaitMs: number;
  /** How much its node's pressure raises its rent (pressureOf). */
  readonly pressure: number;
  /** The share of its conversation's promotes wasted, where the gateway promotes sessions; null where it does not. */
  readonly wastedShare: number | null;
  /** How long a promote's session is held for its bind. */
  readonly promoteHoldMs: number;
}

/** A frozen session's hold, as the module says, in milliseconds of idleness, and what it was reckoned of. */
export interface Hold {
  /** How long it is held: its break-even point, never less than the floor. */
  readonly holdMs: number;
  /** The break-even point: buy / rent. */
  readonly breakEvenMs: number;
  /** Its rent, in bytes held a second, and its buy, in byte-seconds. */
  readonly rent: number;
  readonly buy: number;
}

/** A frozen session's hold, as the module says. */
export const holdOf = ({ bytes, floorMs, releasedWaitMs, pressure, wastedShare, promoteHoldMs }: HoldInputs): Hold => {
  const rent = Math.max(1, bytes) * pressure;
  const buy = WAIT_WORTH * Math.max(0, releasedWaitMs - T1_THAW_MS) + (wastedShare ?? 0) * Math.max(1, bytes) * (promoteHoldMs / 1000);
  const breakEvenMs = (buy / rent) * 1000;
  return { holdMs: Math.max(floorMs, breakEvenMs), breakEvenMs, rent, buy };
};

/** How fast a reclaimed session's pages come back from zswap as its thawed sandbox touches them: 0.58 GB/s, as measured on the box's kernel (E8). */
export const ZSWAP_FAULT_BYTES_PER_MS = 0.58e9 / 1000;
/** What a sandbox's memory takes compressed in zswap, its pages' size over it, taken as so before its reclaim says: lz4's, conservatively. */
export const EXPECTED_RATIO = 2;

/** When a frozen session, of `bytes` on a node whose rent `pressure` raises, is reclaimed, as the module says, and what its next turn's faulting back adds to its wait, in ms. */
export const reclaimOf = ({ bytes, pressure, ratio = EXPECTED_RATIO }: { readonly bytes: number; readonly pressure: number; readonly ratio?: number }): { readonly reclaimAfterMs: number; readonly faultMs: number } => {
  const faultMs = Math.max(1, bytes) / ZSWAP_FAULT_BYTES_PER_MS;
  const saved = Math.max(1, bytes - bytes / Math.max(1, ratio)) * pressure;
  return { reclaimAfterMs: ((WAIT_WORTH * faultMs) / saved) * 1000, faultMs };
};

/**
 * The hold of a reclaimed session, as the module says: what holdOf says of it priced at `zswapBytes`, what it holds
 * compressed, its next turn's wait once released less a reclaimed thaw's (faulting `movedBytes` back), and never shorter than
 * `unreclaimed`, its hold were it not reclaimed.
 */
export const reclaimedHoldOf = (inputs: HoldInputs, { movedBytes, zswapBytes }: { readonly movedBytes: number; readonly zswapBytes: number }, unreclaimed: Hold): Hold => {
  const faultMs = movedBytes / ZSWAP_FAULT_BYTES_PER_MS;
  const reclaimed = holdOf({ ...inputs, bytes: Math.max(1, zswapBytes + Math.max(0, inputs.bytes - movedBytes)), releasedWaitMs: Math.max(T1_THAW_MS, inputs.releasedWaitMs - faultMs) });
  return reclaimed.holdMs >= unreclaimed.holdMs ? reclaimed : unreclaimed;
};

/** A session's place in the inputs the gateway keeps of it: its namespace and its workspace. */
const slotOf = (namespace: string, volumeId: string): string => `${namespace}/${volumeId}`;

/** How many sessions' inputs the gateway keeps at most, the least recently told let go first. */
export const INPUTS_KEPT = 10_000;

/**
 * What the gateway keeps of each session for the policy, in memory alone, forgotten as it starts
 * again: its conversation's gaps, as alasio last told them with its hint, and how its promotes came
 * out. No message's content, nor anything of a turn but how long its conversation idled before it.
 */
export interface TierInputs {
  readonly setGaps: (namespace: string, volumeId: string, gaps: readonly number[]) => void;
  readonly promoted: (namespace: string, volumeId: string, wasted: boolean) => void;
  /** The session's conversation's gaps, seeded (./gaps.ts seeded). */
  readonly gapsOf: (namespace: string, volumeId: string) => number[];
  /** The share of the session's promotes wasted, seeded with SEED_WASTED_SHARE. */
  readonly wastedShareOf: (namespace: string, volumeId: string) => number;
}

/** The gateway's tier inputs, as TierInputs says. */
export const makeTierInputs = (): TierInputs => {
  const gaps = new Map<string, readonly number[]>();
  const promotes = new Map<string, { readonly bound: number; readonly wasted: number }>();
  const kept = <V>(map: Map<string, V>, slot: string, value: V) => {
    map.delete(slot);
    map.set(slot, value);
    for (const [oldest] of map) {
      if (map.size <= INPUTS_KEPT) break;
      map.delete(oldest);
    }
  };
  return {
    setGaps: (namespace, volumeId, counts) => kept(gaps, slotOf(namespace, volumeId), [...counts]),
    promoted: (namespace, volumeId, wasted) => {
      const slot = slotOf(namespace, volumeId);
      const was = promotes.get(slot) ?? { bound: 0, wasted: 0 };
      kept(promotes, slot, wasted ? { ...was, wasted: was.wasted + 1 } : { ...was, bound: was.bound + 1 });
    },
    gapsOf: (namespace, volumeId) => seeded(gaps.get(slotOf(namespace, volumeId)) ?? null),
    wastedShareOf: (namespace, volumeId) => {
      const { bound, wasted } = promotes.get(slotOf(namespace, volumeId)) ?? { bound: 0, wasted: 0 };
      return (wasted + SEED_WASTED_SHARE * SEED_PROMOTES) / (bound + wasted + SEED_PROMOTES);
    },
  };
};
