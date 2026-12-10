/**
 * The node's pods kept off swap, as the node agent keeps them: each pod's cgroup and each of its
 * containers' (a gVisor sandbox's pod sandbox scope among them, which its session's memory is
 * charged to), their memory.swap.max at 0, and their memory.zswap.writeback at 0 where the kernel
 * has one, so that what a pod holds is never written to a swap device the node may have, nor
 * compressed into zswap's pool on its way there. Every pod's, sessions', harnesses' and folders'
 * alike, and the platform's with them: none of them needs swap, which a node of alasio's runs
 * with none of unless an operator adds it, and the kernel would otherwise let any of them swap
 * where the node has some (swap.max is `max` as systemd and kubelet make a pod's cgroup).
 *
 * Through systemd, where kubelet's cgroup driver is systemd's (a pod's cgroup a slice, each of
 * its containers' a scope, each a transient unit): `systemctl set-property --runtime <unit>
 * MemorySwapMax=0` (and MemoryZSwapWriteback=no), run on the node (./host.ts), which systemd
 * writes as the unit's own setting, a drop-in beside its transient unit file, and so keeps
 * through a daemon-reload, which writes every unit's cgroup anew from its settings, and removes
 * with the unit. Not by writing the cgroup's file, which the next daemon-reload would undo. A
 * systemd before 256 knows no MemoryZSwapWriteback, and so never writes memory.zswap.writeback:
 * there the file itself is written. Under cgroupfs's driver, as a node in Docker runs kubelet
 * (../../cli/src/cluster/docker.ts), no manager writes a pod's cgroup after kubelet made it, and
 * the files are written. Of each, the value read back after, as the kernel says it is in force.
 *
 * As it first sees a pod's cgroup, as kubelet makes it (a watch of the directories it makes them
 * in), and again at each sweep, every SWAP_SWEEP_MS, of every cgroup whose value is not 0: what
 * systemd or anything else changed back is changed again. The window before the first is the
 * watch's latency and one systemctl's run; a pod's containers' cgroups are first seen at the
 * sweep after, the pod's own limiting them meanwhile, as swap.max bounds a cgroup's descendants
 * too. Pages swapped out before (on a node whose swap was added under running pods) stay swapped
 * until they are touched: the limit keeps more from going there, it takes none back.
 */
import { watch } from "node:fs";
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";

import { Effect, type Scope } from "effect";

import { meter } from "../telemetry/index.ts";
import type { HostCommands } from "./host.ts";

/** How often every pod's cgroup is looked at again. */
export const SWAP_SWEEP_MS = 10_000;

/** The first systemd that knows MemoryZSwapWriteback. */
export const SYSTEMD_ZSWAP_WRITEBACK_SINCE = 256;

/** Of a pod, its own cgroup, or one of its containers'. */
export type CgroupKind = "pod" | "container";

/** A cgroup of a pod's: where it is, as the agent sees it, its unit's name (its directory's), and what it is of the pod. */
export interface PodCgroup {
  readonly path: string;
  readonly unit: string;
  readonly kind: CgroupKind;
}

/** How kubelet makes its pods' cgroups: as systemd's units, or as directories of its own. */
export type CgroupDriver = "systemd" | "cgroupfs";

/** The directories kubelet makes the pods' cgroups in under the cgroup root `cgroups`, of `driver`: its top's and its QoS classes'. */
export const podParents = (cgroups: string, driver: CgroupDriver): readonly string[] =>
  driver === "systemd"
    ? [join(cgroups, "kubepods.slice"), ...["burstable", "besteffort"].map((qos) => join(cgroups, "kubepods.slice", `kubepods-${qos}.slice`))]
    : [join(cgroups, "kubepods"), ...["burstable", "besteffort"].map((qos) => join(cgroups, "kubepods", qos))];

/** A directory's subdirectories' names, none where it cannot be read. */
const subdirectories = async (path: string): Promise<readonly string[]> =>
  (await readdir(path, { withFileTypes: true }).catch(() => [])).filter((entry) => entry.isDirectory()).map((entry) => entry.name);

/** The driver kubelet makes the pods' cgroups under `cgroups` with, as their top's name says; null where neither is there. */
export async function cgroupDriver(cgroups: string): Promise<CgroupDriver | null> {
  const top = await subdirectories(cgroups);
  return top.includes("kubepods.slice") ? "systemd" : top.includes("kubepods") ? "cgroupfs" : null;
}

/**
 * Every pod's cgroup under the cgroup root `cgroups`, as kubelet makes them with `driver`
 * (../node-agent/memory.ts podCgroup), and each of its containers': under systemd's,
 * `kubepods[-<qos>]-pod<uid>.slice`, its containers' its `.scope`s; under cgroupfs's,
 * `pod<uid>`, its containers' each directory in it.
 */
export async function podCgroups(cgroups: string, driver: CgroupDriver): Promise<readonly PodCgroup[]> {
  const found: PodCgroup[] = [];
  const isPod = (name: string) => (driver === "systemd" ? /^kubepods(?:-[a-z]+)?-pod[0-9a-f_]+\.slice$/u : /^pod[0-9a-f-]+$/u).test(name);
  for (const parent of podParents(cgroups, driver)) {
    for (const name of (await subdirectories(parent)).filter(isPod)) {
      const path = join(parent, name);
      found.push({ path, unit: name, kind: "pod" });
      for (const child of (await subdirectories(path)).filter((each) => driver === "cgroupfs" || each.endsWith(".scope"))) {
        found.push({ path: join(path, child), unit: child, kind: "container" });
      }
    }
  }
  return found;
}

/** A cgroup's file's text, trimmed; null where it is not there. */
const valueOf = (path: string): Promise<string | null> => readFile(path, "utf8").then((read) => read.trim(), () => null);

/**
 * What of the cgroup at `path` still lets it swap: its memory.swap.max, where it is not 0; its
 * memory.zswap.writeback, where the kernel has one and it is not 0. Null where its cgroup is gone.
 */
export async function swapOpen(path: string): Promise<{ readonly swap: boolean; readonly writeback: boolean } | null> {
  const swap = await valueOf(join(path, "memory.swap.max"));
  if (swap === null) return null;
  const writeback = await valueOf(join(path, "memory.zswap.writeback"));
  return { swap: swap !== "0", writeback: writeback !== null && writeback !== "0" };
}

/** systemd's version, of the first line `systemctl --version` prints (`systemd 257 (257.9-1)`); null where it says none. */
export const systemdVersion = (said: string): number | null => {
  const version = /^systemd ([0-9]+)\b/u.exec(said)?.[1];
  return version === undefined ? null : Number(version);
};

const limits = meter.createCounter("alasio.node_agent.swap.limits", {
  description:
    "The node agent's limits of its node's pods' cgroups off swap (memory.swap.max and memory.zswap.writeback at 0), by what the cgroup is of its pod (pod, container) and outcome: limited, or failed, its value not 0 as read back after",
  unit: "{cgroup}",
});

/** The node's pods kept off swap; see makeSwapless. */
export interface Swapless {
  /** Looks at every pod's cgroup once, limiting each that may swap, as the module says. */
  readonly sweep: Effect.Effect<void>;
}

/**
 * Keeps the pods off swap, as the module says, of the node whose filesystem is at `nodeRoot`, its
 * commands run by `host`; the sweep forked into the scope, every `sweepMs` and as a pod's cgroup
 * is made, unless `sweeping` is false, as the tests run its sweep themselves.
 */
export const makeSwapless = Effect.fnUntraced(function*({ nodeRoot, host, sweepMs = SWAP_SWEEP_MS, sweeping = true }: {
  readonly nodeRoot: string;
  readonly host: HostCommands;
  readonly sweepMs?: number;
  readonly sweeping?: boolean;
}): Effect.fn.Return<Swapless, never, Scope.Scope> {
  const cgroups = join(nodeRoot, "sys", "fs", "cgroup");
  /** Whether systemd sets memory.zswap.writeback, as its version says (SYSTEMD_ZSWAP_WRITEBACK_SINCE); asked once. */
  let systemdWriteback: boolean | null = null;
  /** The cgroups the last sweep could not limit, each warned of once until it is limited or gone. */
  let unlimited = new Set<string>();

  /** `property` of `unit` set through systemd, as the module says; what it said where it failed. */
  const setProperty = (unit: string, property: string): Effect.Effect<string | null> =>
    host.run(["systemctl", "set-property", "--runtime", unit, property]).pipe(
      Effect.map((ran) => (ran.exitCode === 0 ? null : (ran.stderr.trim() || `exit status ${ran.exitCode}`))),
      Effect.catch((error) => Effect.succeed(error.message)),
    );
  /** The file `name` of the cgroup at `path` written 0; what it said where it failed. */
  const write = (path: string, name: string): Effect.Effect<string | null> =>
    Effect.promise(() => writeFile(join(path, name), "0").then(() => null, (cause: unknown) => (cause instanceof Error ? cause.message : String(cause))));

  /** The cgroup `cgroup` limited off swap, under `driver`, where it may swap: whether it is limited as read back, or gone. */
  const limit = (cgroup: PodCgroup, driver: CgroupDriver): Effect.Effect<"limited" | "already" | "failed" | "gone"> =>
    Effect.gen(function*() {
      const open = yield* Effect.promise(() => swapOpen(cgroup.path));
      if (open === null) return "gone";
      if (!open.swap && !open.writeback) return "already";
      if (driver === "systemd" && open.writeback && systemdWriteback === null) {
        const said = yield* host.run(["systemctl", "--version"]).pipe(Effect.map((ran) => ran.stdout), Effect.orElseSucceed(() => ""));
        systemdWriteback = (systemdVersion(said) ?? 0) >= SYSTEMD_ZSWAP_WRITEBACK_SINCE;
      }
      const failures = [
        open.swap ? yield* (driver === "systemd" ? setProperty(cgroup.unit, "MemorySwapMax=0") : write(cgroup.path, "memory.swap.max")) : null,
        open.writeback ? yield* (driver === "systemd" && systemdWriteback ? setProperty(cgroup.unit, "MemoryZSwapWriteback=no") : write(cgroup.path, "memory.zswap.writeback")) : null,
      ].filter((failure): failure is string => failure !== null);
      const after = yield* Effect.promise(() => swapOpen(cgroup.path));
      if (after === null) return "gone";
      if (!after.swap && !after.writeback) return "limited";
      if (!unlimited.has(cgroup.path)) {
        const left = [after.swap ? "memory.swap.max" : null, after.writeback ? "memory.zswap.writeback" : null].filter((each) => each !== null).join(" and ");
        yield* Effect.logWarning(`could not keep ${cgroup.unit}, a ${cgroup.kind}'s cgroup, off swap: its ${left} is not 0${failures.length === 0 ? "" : ` (${failures.join("; ")})`}; tried again at each sweep`);
      }
      return "failed";
    });

  const sweep: Effect.Effect<void> = Effect.gen(function*() {
    const driver = yield* Effect.promise(() => cgroupDriver(cgroups));
    if (driver === null) return;
    const found = yield* Effect.promise(() => podCgroups(cgroups, driver));
    const failed = new Set<string>();
    let limited = 0;
    for (const cgroup of found) {
      const outcome = yield* limit(cgroup, driver);
      if (outcome === "limited" || outcome === "failed") limits.add(1, { "alasio.node_agent.cgroup.kind": cgroup.kind, "alasio.node_agent.swap.outcome": outcome });
      if (outcome === "limited") limited += 1;
      if (outcome === "failed") failed.add(cgroup.path);
    }
    unlimited = failed;
    if (limited > 0) yield* Effect.logDebug(`kept ${limited} of the node's pods' cgroups off swap`);
  });

  if (sweeping) {
    /** Ends the sweep's wait at once, as a pod's cgroup is made; set while it waits. */
    let wake: (() => void) | null = null;
    /** Whether a cgroup was made as the sweep ran, which it then runs again for at once. */
    let made = false;
    const driver = yield* Effect.promise(() => cgroupDriver(cgroups));
    // inotify of the directories kubelet makes the pods' cgroups in: a mkdir's event, as systemd or kubelet makes one.
    const watchers = driver === null ? [] : podParents(cgroups, driver).flatMap((parent) => {
      try {
        const watcher = watch(parent, () => {
          made = true;
          wake?.();
        });
        watcher.on("error", () => watcher.close());
        return [watcher];
      } catch {
        return [];
      }
    });
    yield* Effect.addFinalizer(() => Effect.sync(() => watchers.forEach((watcher) => watcher.close())));
    const nap = Effect.callback<void>((resume) => {
      if (made) return void resume(Effect.void);
      const woken = () => {
        clearTimeout(timer);
        wake = null;
        resume(Effect.void);
      };
      const timer = setTimeout(woken, sweepMs);
      wake = woken;
      return Effect.sync(() => {
        clearTimeout(timer);
        wake = null;
      });
    });
    yield* Effect.forkScoped(Effect.forever(Effect.sync(() => (made = false)).pipe(Effect.andThen(sweep), Effect.andThen(nap))));
  }
  return { sweep };
});
