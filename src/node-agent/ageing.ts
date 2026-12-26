/**
 * The ageing of the memory of the sandboxes bound to sessions, on a node whose agent reclaims
 * them once frozen (./freeze.ts reclaim), so that what a reclaim leaves in memory is what the
 * session used last.
 *
 * The kernel tells which pages of a cgroup were used later than others by their generation
 * (the multi-gen LRU), and makes a new one only as it looks for memory to take: pages a session
 * touched an hour ago and a second ago are the same to it where nothing asked in between. A
 * reclaim then takes of both alike, and the next turn waits for the disk, seconds of it after a
 * turn that went over all of its memory. So while a sandbox works the agent has the kernel make
 * a new generation of it every PERIOD_MS: what is touched after is younger than what was not.
 * A sandbox works where its pod's cgroup used at least WORKED_USEC of processor since it was
 * last looked at; one that does not is left as it is, however long, as is one frozen, so what
 * its session used last stays the youngest. Making one has the kernel walk the sandbox's page
 * tables, some 15 ms a GiB of them; one is made again no sooner than COST times what the last
 * took.
 *
 * It asks through the kernel's debugfs (sys/kernel/debug/lru_gen), of every cgroup of the pod. On
 * a node without it, or whose kernel has the multi-gen LRU off, nothing is aged, said once: a
 * reclaim then keeps what the kernel finds.
 */
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

import { Effect, Schedule, type Scope } from "effect";

import { podCgroup, statOf } from "./memory.ts";

/** How often a sandbox that works is aged, at most. */
export const PERIOD_MS = 1_000;
/** How often the node's bound sandboxes are looked up. */
const LOOKED_UP_MS = 5_000;
/** The processor time a sandbox uses between two looks, at least, for it to have worked: more than an idle one's own. */
export const WORKED_USEC = 20_000;
/** How many times what a sandbox's ageing took passes before the next: at most a fiftieth of a processor. */
const COST = 50;

/** Where the kernel says and takes the generations of every cgroup, under a node's root. */
const LRU_GEN = join("sys", "kernel", "debug", "lru_gen");
/** Whether its multi-gen LRU is on: a mask, 0 where it is off. */
const ENABLED = join("sys", "kernel", "mm", "lru_gen", "enabled");

const text = (path: string): Promise<string | null> => readFile(path, "utf8").catch(() => null);

/**
 * What makes a new generation of each cgroup at or under `cgroup` (its path from the cgroups'
 * root), a line each: `+ <memcg> <node> <newest generation> <anonymous too> <though it has as many as it may>`,
 * from what lru_gen says: `memcg <id> <path>`, its ` node <id>`s, and each one's generations, a line each, oldest first.
 */
export function agedBy(said: string, cgroup: string): readonly string[] {
  const asks: string[] = [];
  let memcg: string | null = null;
  let node: string | null = null;
  let newest: string | null = null;
  const ended = () => {
    if (memcg !== null && node !== null && newest !== null) asks.push(`+ ${memcg} ${node} ${newest} 1 1`);
    newest = null;
  };
  for (const line of said.split("\n")) {
    const [first = "", second = "", third = ""] = line.trim().split(/\s+/u);
    if (first === "memcg") {
      ended();
      node = null;
      memcg = third === cgroup || third.startsWith(`${cgroup}/`) ? second : null;
    } else if (first === "node") {
      ended();
      node = second;
    } else if (memcg !== null && /^\d+$/u.test(first)) newest = first;
  }
  ended();
  return asks;
}

/** The cgroups of the pods bound to sessions on the node, by the tokens written beside them under `attachRoot` (./workspaces.ts), their uids by the directories of their logs. */
export async function boundCgroups(nodeRoot: string, attachRoot: string): Promise<readonly string[]> {
  const cgroups = join(nodeRoot, "sys", "fs", "cgroup");
  const logs = await readdir(join(nodeRoot, "var", "log", "pods")).catch(() => [] as string[]);
  const found: string[] = [];
  for (const namespace of await readdir(attachRoot).catch(() => [] as string[])) {
    for (const pod of await readdir(join(attachRoot, namespace)).catch(() => [] as string[])) {
      if ((await text(join(attachRoot, namespace, pod, "token"))) === null) continue;
      const named = `${namespace}_${pod}_`;
      const uid = logs.find((directory) => directory.startsWith(named))?.slice(named.length);
      const cgroup = uid === undefined ? null : await podCgroup(cgroups, uid);
      if (cgroup !== null) found.push(cgroup.slice(cgroups.length));
    }
  }
  return found;
}

/** A sandbox as it was last looked at. */
interface Looked {
  readonly usage: number;
  /** When it may be aged again. */
  readonly next: number;
}

/** What keepAged is given: the node's root as the agent sees it, where its pods' tokens are, and, for a test, its period. */
export interface AgeingOptions {
  readonly nodeRoot: string;
  readonly attachRoot: string;
  readonly periodMs?: number;
}

/** Ages the sandboxes bound to sessions as they work, as the module says, for as long as the scope is open. */
export const keepAged = Effect.fnUntraced(function*({ nodeRoot, attachRoot, periodMs = PERIOD_MS }: AgeingOptions): Effect.fn.Return<void, never, Scope.Scope> {
  const lruGen = join(nodeRoot, LRU_GEN);
  const enabled = (yield* Effect.promise(() => text(join(nodeRoot, ENABLED))))?.trim() ?? null;
  if (enabled === null || Number(enabled) === 0 || (yield* Effect.promise(() => text(lruGen))) === null) {
    return yield* Effect.logWarning(
      `the memory of sessions' sandboxes is not aged as they work, as ${enabled === null || Number(enabled) === 0 ? "the node's kernel has its multi-gen LRU off" : `${LRU_GEN} of the node cannot be read`}: what a reclaim of one leaves in memory may not be what its session used last`,
    );
  }
  let looked = new Map<string, Looked>();
  let cgroups: readonly string[] = [];
  let lookedUpAt = Number.NEGATIVE_INFINITY;
  let refused = false;
  const look = Effect.gen(function*() {
    const now = performance.now();
    if (now - lookedUpAt >= Math.min(LOOKED_UP_MS, periodMs * 5)) {
      cgroups = yield* Effect.promise(() => boundCgroups(nodeRoot, attachRoot));
      lookedUpAt = now;
      looked = new Map([...looked].filter(([cgroup]) => cgroups.includes(cgroup)));
    }
    const working: { readonly cgroup: string; readonly usage: number }[] = [];
    for (const cgroup of cgroups) {
      const usage = statOf(yield* Effect.promise(() => text(join(nodeRoot, "sys", "fs", "cgroup", cgroup, "cpu.stat"))), "usage_usec");
      if (usage === null) continue;
      const before = looked.get(cgroup);
      if (before === undefined) looked.set(cgroup, { usage, next: 0 });
      // What it used while it may not be aged yet counts to the look after.
      else if (now < before.next) continue;
      else if (usage - before.usage >= WORKED_USEC) working.push({ cgroup, usage });
      else looked.set(cgroup, { ...before, usage });
    }
    if (working.length === 0) return;
    const said = yield* Effect.promise(() => text(lruGen));
    for (const { cgroup, usage } of working) {
      const began = performance.now();
      for (const ask of agedBy(said ?? "", cgroup)) {
        // One of a cgroup gone since, or that the kernel aged itself since, is refused, and asked anew at the next look.
        const failed = yield* Effect.promise(() => writeFile(lruGen, ask, { flag: "r+" }).then(() => null, (error: NodeJS.ErrnoException) => error));
        if (failed !== null && (failed.code === "EPERM" || failed.code === "EACCES") && !refused) {
          refused = true;
          yield* Effect.logWarning(`the node's kernel refuses to age the memory of sessions' sandboxes (${failed.message}): what a reclaim of one leaves in memory may not be what its session used last`);
        }
      }
      const ended = performance.now();
      looked.set(cgroup, { usage, next: ended + (ended - began) * COST });
    }
  });
  yield* Effect.forkScoped(Effect.repeat(look, Schedule.spaced(periodMs)));
});
