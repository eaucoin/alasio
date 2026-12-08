/**
 * The gaps between a conversation's turns, which the sandbox gateway's tier policy (./tiers.ts)
 * logs with each of its decisions, where it freezes idle sessions: kept for the decision log, from
 * which a learned policy may later be fitted; no hold depends on them. Each idle gap, from a turn's
 * end to the next turn's start, counted in GAP_BINS, as alasio counts a conversation's from its
 * prompts' starts and ends and tells the gateway with each turn's hint (./promotes.ts). Gaps alone:
 * no message's content, nor when any was sent, only how long each idle gap lasted, binned.
 */

/** The upper bounds of the bins of an idle gap, in milliseconds, each bin's lower bound the one before's, the first's 0; the last bin, past the last bound, open. */
export const GAP_BINS_MS = [5 * 60_000, 15 * 60_000, 30 * 60_000, 60 * 60_000, 2 * 3_600_000, 6 * 3_600_000, 24 * 3_600_000] as const;

/** How many bins a conversation's gaps are counted in: one more than GAP_BINS_MS's bounds. */
export const GAP_BIN_COUNT = GAP_BINS_MS.length + 1;

/**
 * A sample of idle gaps between messages, in GAP_BINS: 129 gaps from a turn's end to the next
 * turn's start, 33 % under 5 min, a median of about 30 min, 26 % over 6 h. Every conversation's
 * gaps are seeded with these (SEED_GAPS).
 */
export const SAMPLE_IDLE_GAPS: readonly number[] = [42, 14, 8, 11, 8, 13, 27, 6];

/** How many gaps the seed counts for in a conversation's histogram: its own gaps outweigh it once it has had as many. */
export const SEED_GAPS = 20;

/** The bin of a gap of `ms`. */
export const gapBin = (ms: number): number => {
  const index = GAP_BINS_MS.findIndex((bound) => ms < bound);
  return index === -1 ? GAP_BINS_MS.length : index;
};

/** `gaps`, each in milliseconds, counted in GAP_BINS. */
export const gapCounts = (gaps: readonly number[]): number[] => {
  const counts = Array.from({ length: GAP_BIN_COUNT }, () => 0);
  for (const gap of gaps) if (Number.isFinite(gap) && gap >= 0) counts[gapBin(gap)] = (counts[gapBin(gap)] ?? 0) + 1;
  return counts;
};

/** Whether `value` is a conversation's gaps as GAP_BINS count them: a count, a whole number of none or more, for each bin. */
export const isGapCounts = (value: unknown): value is readonly number[] =>
  Array.isArray(value) && value.length === GAP_BIN_COUNT && value.every((count) => Number.isSafeInteger(count) && (count as number) >= 0);

/** A conversation's gaps `own`, as GAP_BINS count them, with the seed counted for SEED_GAPS beside them: the histogram the tier policy reads. */
export const seeded = (own: readonly number[] | null): number[] => {
  const seedTotal = SAMPLE_IDLE_GAPS.reduce((sum, count) => sum + count, 0);
  return SAMPLE_IDLE_GAPS.map((count, bin) => (count / seedTotal) * SEED_GAPS + (own?.[bin] ?? 0));
};
