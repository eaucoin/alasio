/**
 * The folders this repository is moving out of, held to the checks they were written under. A
 * step counts their lines, so that what is new goes where every rule holds. Once they are gone
 * this goes with them.
 */

/** Each folder being moved out of, and the most lines of TypeScript it may hold. */
export const MOVING: Readonly<Record<string, number>> = {
  bench: 4874,
  cli: 40_910,
  neon: 13_192,
  src: 56_170,
  test: 76_540,
  tooling: 289,
  webhook: 505,
};

/** What is wrong with `lines`, those each folder holds now. */
export const movingProblems = (
  lines: Readonly<Record<string, number>>,
  most: Readonly<Record<string, number>> = MOVING,
): ReadonlyArray<string> =>
  Object.entries(most).flatMap(([folder, limit]) => {
    const now = lines[folder] ?? 0;
    return now > limit
      ? [
          `${folder}/ holds ${now} lines of TypeScript, more than the ${limit} it held: put what is new in a packages-* directory`,
        ]
      : [];
  });
