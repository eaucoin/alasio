/**
 * What a job runs, from its environment: its cases, how each is saved and restored, and whether it also runs
 * unsaved. The runner systems' harnesses read the same.
 *
 *   BENCH_CASES    fixture/size words, a size a number or a range of them (cell-programs/1-20); all of cases.json if empty
 *   BENCH_CONTROL  the runs that have an instance beside them that is never saved, asked the same: none, first or all (none)
 *   BENCH_RETURNS  the restores of a run's save: both, warm, cold, or one of the two in turn, alternate (both)
 *   BENCH_FIRST    the number of the first run, where a job adds runs to another's (1)
 *   BENCH_MINUTES  how long after it began the job begins its last case, so that it ends within a runner's time (no limit)
 *   BENCH_COLD     the cold restores of a system that has two ways: both, fetch or lazy (both)
 */
import { readFileSync } from "node:fs";

export interface Case {
  readonly fixture: string;
  readonly size_mib: number;
}

/** The calls between two saves of a long session, and how many saves it has; its last calls run once it is restored. */
const LONG_SESSION_SAVES = 19;
/** How often an instance is set up at most, a new one each time, before its case is one the system cannot set up. */
export const SETUP_TRIES = 3;

export function casesOf(environment: NodeJS.ProcessEnv): Case[] {
  const asked = (environment["BENCH_CASES"] ?? "").split(/[\s,]+/u).filter(Boolean);
  if (asked.length === 0) return JSON.parse(readFileSync(new URL("./cases.json", import.meta.url), "utf8")) as Case[];
  return asked.flatMap((each) => {
    const [, fixture = "", from = "", to = from] = /^([a-z0-9-]+)\/(\d+)(?:-(\d+))?$/u.exec(each) ?? [];
    if (fixture === "") throw new Error(`BENCH_CASES: ${each} is not fixture/size`);
    return Array.from({ length: Number(to) - Number(from) + 1 }, (_, index) => ({ fixture, size_mib: Number(from) + index }));
  });
}

/** How many live saves a run of the case takes, the session's next calls run after each. */
export const liveSavesOf = ({ fixture }: Case): number => (fixture === "long-session" ? LONG_SESSION_SAVES : 1);
/** How many times over a run of the case is saved and restored, each save of the sandbox the last restore left; 0 for the others. */
export const cyclesOf = ({ fixture, size_mib }: Case): number => (fixture === "ladder-cycles" ? size_mib : 0);

/** Each case of each of `runs` runs, every case of a run before the next run's first, until the job's time is up. */
export function* roundsOf<T>(environment: NodeJS.ProcessEnv, runs: number, cases: readonly T[]): Generator<{ readonly run: number; readonly asked: T }> {
  const from = Number(environment["BENCH_FIRST"] || 1);
  const minutes = Number(environment["BENCH_MINUTES"] || Infinity);
  for (let run = from; run < from + runs; run++) {
    for (const asked of cases) {
      if (process.uptime() > minutes * 60) {
        console.log(`the job's time is up before run ${run} of ${JSON.stringify(asked)}`);
        return;
      }
      yield { run, asked };
    }
  }
}

export const hasControl = (environment: NodeJS.ProcessEnv, run: number): boolean => {
  const asked = environment["BENCH_CONTROL"] || "none";
  return asked === "all" || (asked === "first" && run === 1);
};

export function returnsOf(environment: NodeJS.ProcessEnv, { size_mib }: Case, run: number): { readonly warm: boolean; readonly cold: boolean } {
  const asked = environment["BENCH_RETURNS"] || "both";
  if (asked === "alternate") return (size_mib + run) % 2 === 0 ? { warm: true, cold: false } : { warm: false, cold: true };
  return { warm: asked !== "cold", cold: asked !== "warm" };
}

export const coldsOf = (environment: NodeJS.ProcessEnv): { readonly fetch: boolean; readonly lazy: boolean } => {
  const asked = environment["BENCH_COLD"] || "both";
  return { fetch: asked !== "lazy", lazy: asked !== "fetch" };
};
