/**
 * What the node's memory holds, as its node agent reads it: each gVisor sandbox's, by the tier of
 * its pod (`bound`, T0, to a session or harness's binding, its workspace's token written beside it;
 * `frozen`, T1, its containers paused (./freeze.ts), which holds all it held, parked ahead of its
 * session's next turn; a `standby`, which a restore may claim, found by its shim's socket, as runsc
 * lists none of a standby's containers, created and none started; or `free`, a pool's pod waiting
 * for a binding). A pod a binding holds has its tier as its binding's Lease says it, where the
 * agent is given the Leases (../binder/bindings.ts TIER_ANNOTATION: T1 frozen, else bound), with
 * the Lease's version, and a Lease that says otherwise than the agent's own record of what it
 * froze, paused, is logged; otherwise as that record, and its token, say. Each as its pod's cgroup counts it (memory.current, and of it
 * its anonymous and file-backed memory, memory.stat; and what the node's swap holds of
 * it, memory.swap.current), and of it what its MemoryFile holds, the memfd its Sentry keeps all of
 * its application's memory in, its page cache and its tmpfs with it (memory.stat's shmem), the
 * rest being the sandbox's own: its Sentry's, its gofer's and its shims' (overhead). So counted,
 * its application's memory is the Sentry's own accounting of it, which no process's RSS in the
 * sandbox is, as each counts the pages it shares once more. Beside them the node's memory, as its
 * /proc/meminfo says, and the agent's own, its cgroup's, split as a sandbox's is: its anonymous
 * memory, which only the agent's own work holds, and its page cache, which the kernel takes back
 * as the agent nears its limit; and its cgroup's events.
 *
 * And the budget of what is held ahead of a session's need, the frozen sandboxes, standbys and
 * free pods: half of what the node's memory leaves once kubelet's reservations
 * (NODE_MEMORY_RESERVED_BYTES), its soft eviction threshold (NODE_MEMORY_SOFT_EVICTION_BYTES) and
 * the bound sandboxes are counted, so that what is held ahead is given up before kubelet evicts
 * what runs, with as much again to spare. A frozen sandbox is held ahead, within the budget, and
 * not bound: it runs nothing until it is thawed.
 *
 * All of it as the agent's gauges (observeNodeMemory), read as metrics are exported, and as
 * nodeMemory answers it, which the agent serves (`GET /memory`). A pod whose cgroup cannot be
 * found is counted for what is known of it.
 */
import { readdir, readFile } from "node:fs/promises";
import { join } from "node:path";

import type { BatchObservableResult } from "@opentelemetry/api";
import { Effect, type Scope } from "effect";

import { type BindingLease, frozen as frozenLease } from "../binder/bindings.ts";
import { STANDBY_ANNOTATION, STANDBY_SOCKETS } from "../kube/sandbox-shape.ts";
import { meter } from "../telemetry/index.ts";
import { frozenOf } from "./freeze.ts";
import { NODE_MEMORY_RESERVED_BYTES, NODE_MEMORY_SOFT_EVICTION_BYTES } from "./names.ts";
import type { ListedContainer, Runsc } from "./runsc.ts";

/** The tier of a sandbox's pod, as the module says. */
export type SandboxTier = "bound" | "frozen" | "standby" | "free";
export const TIERS: readonly SandboxTier[] = ["bound", "frozen", "standby", "free"];
/** The tiers of the sandboxes held ahead of a session's need, within the budget. */
const HELD_AHEAD: readonly SandboxTier[] = ["frozen", "standby", "free"];

/** What a sandbox holds of the node's memory, in bytes, as the module says. */
export interface SandboxMemory {
  readonly namespace: string;
  readonly pod: string;
  readonly tier: SandboxTier;
  /** The version of its binding's Lease its tier was read from; null where none was. */
  readonly leaseVersion: string | null;
  /**
   * Its pod's cgroup's: all of it; its anonymous and file-backed memory; of the file-backed, its
   * MemoryFile's (shmem); and what the node's swap holds of it. Null where its cgroup was not found.
   */
  readonly bytes: number | null;
  readonly anonBytes: number | null;
  readonly fileBytes: number | null;
  readonly shmemBytes: number | null;
  readonly swapBytes: number | null;
  /** Of the overhead, its gofers' own (goferOf); null where none was found or read. */
  readonly goferBytes: number | null;
}

/** How often the kernel has said the agent's cgroup reached its memory.high, its memory.max, ran out of memory, and killed in it so (memory.events). */
export interface MemoryEvents {
  readonly high: number;
  readonly max: number;
  readonly oom: number;
  readonly oomKill: number;
}

/** The node's memory and its sandboxes', in bytes, as the module says. */
export interface NodeMemory {
  readonly totalBytes: number;
  readonly availableBytes: number;
  /**
   * The agent's own, as its cgroup counts it: all of it; its anonymous memory, which the kernel
   * reclaims none of without swap; its page cache, mostly its store proxy's reads, of it what is
   * active and inactive, and dirty; and its cgroup's events. Null where they cannot be read.
   */
  readonly agentBytes: number | null;
  readonly agentAnonBytes: number | null;
  readonly agentFileBytes: number | null;
  readonly agentActiveFileBytes: number | null;
  readonly agentInactiveFileBytes: number | null;
  readonly agentDirtyBytes: number | null;
  readonly agentEvents: MemoryEvents | null;
  /** What may be held ahead of a session's need, and what is. */
  readonly budgetBytes: number;
  readonly budgetedBytes: number;
  readonly sandboxes: readonly SandboxMemory[];
}

/** What nodeMemory reads the node with. */
export interface MemoryOptions {
  readonly runsc: Pick<Runsc, "containers">;
  /** Where the node's filesystem is, as the agent sees it: its cgroups under sys/fs/cgroup, its /proc/meminfo. */
  readonly nodeRoot: string;
  /** Where its pods' directories are (./workspaces.ts), each bound one's with its binding's token. */
  readonly attachRoot: string;
  /** Where the agent records the sandboxes it froze (./freeze.ts frozenOf); none frozen where not given. */
  readonly frozenDir?: string | undefined;
  /** The binding Leases of a namespace, which say the tiers of the pods they hold; null where they cannot be read. None read where not given. */
  readonly leases?: ((namespace: string) => Effect.Effect<readonly BindingLease[] | null>) | undefined;
  /** Where the agent's process says its cgroup is (its /proc/self/cgroup), and where it sees the cgroups' root. */
  readonly ownProc?: string;
  readonly ownCgroups?: string;
}

/** Where a process says its cgroup is. */
const OWN_PROC = "/proc/self/cgroup";
/** Where a container sees the cgroups' root (cgroup v2). */
const OWN_CGROUPS = "/sys/fs/cgroup";

const POD_NAMESPACE = "io.kubernetes.cri.sandbox-namespace";
const POD_NAME = "io.kubernetes.cri.sandbox-name";
const POD_UID = "io.kubernetes.cri.sandbox-uid";

/** A file's text, or null where it cannot be read. */
const text = (path: string): Promise<string | null> => readFile(path, "utf8").catch(() => null);

/** A cgroup's file of one number, or null. */
export const numberIn = async (path: string): Promise<number | null> => {
  const read = (await text(path))?.trim();
  return read !== undefined && /^[0-9]+$/u.test(read) ? Number(read) : null;
};

/** The value of `key` in a file of `key value` lines (memory.stat), or null. */
export function statOf(stat: string | null, key: string): number | null {
  const line = stat?.split("\n").find((each) => each.startsWith(`${key} `));
  const value = line?.slice(key.length + 1).trim();
  return value !== undefined && /^[0-9]+$/u.test(value) ? Number(value) : null;
}

/** The value, in bytes, of `key` of /proc/meminfo's text (`MemAvailable:  123 kB`), or null. */
export function meminfoOf(meminfo: string | null, key: string): number | null {
  const value = new RegExp(`^${key}:\\s+([0-9]+) kB$`, "mu").exec(meminfo ?? "")?.[1];
  return value === undefined ? null : Number(value) * 1024;
}

/**
 * The cgroup of the pod `uid` under the node's cgroup root `cgroups`, as kubelet makes it: under
 * systemd's driver, `kubepods.slice/kubepods[-<qos>].slice/kubepods[-<qos>]-pod<uid, its dashes
 * underscores>.slice`; under cgroupfs's, `kubepods[/<qos>]/pod<uid>`. Null where none is there.
 */
export async function podCgroup(cgroups: string, uid: string): Promise<string | null> {
  const underscored = uid.replaceAll("-", "_");
  const candidates = [
    join(cgroups, "kubepods.slice", `kubepods-pod${underscored}.slice`),
    ...["burstable", "besteffort"].map((qos) => join(cgroups, "kubepods.slice", `kubepods-${qos}.slice`, `kubepods-${qos}-pod${underscored}.slice`)),
    join(cgroups, "kubepods", `pod${uid}`),
    ...["burstable", "besteffort"].map((qos) => join(cgroups, "kubepods", qos, `pod${uid}`)),
  ];
  for (const candidate of candidates) if ((await numberIn(join(candidate, "memory.current"))) !== null) return candidate;
  return null;
}

/** The agent's own memory, as NodeMemory says it. */
export type OwnMemory = { readonly [K in "agentBytes" | "agentAnonBytes" | "agentFileBytes" | "agentActiveFileBytes" | "agentInactiveFileBytes" | "agentDirtyBytes" | "agentEvents"]: NodeMemory[K] };

/**
 * The memory of the agent's own cgroup, as `proc` (its /proc/self/cgroup, `0::<path>`) names it
 * under the cgroups' root `cgroups`: of the path as it is, where the agent shares the node's
 * cgroup namespace, or of the root itself, where its own namespace's root is its cgroup. None
 * where neither is read.
 */
export async function ownMemory(proc: string, cgroups: string): Promise<OwnMemory> {
  const path = /^0::(\/.*)$/mu.exec((await text(proc)) ?? "")?.[1];
  const own = path !== undefined && (await numberIn(join(cgroups, path, "memory.current"))) !== null ? join(cgroups, path) : cgroups;
  const bytes = await numberIn(join(own, "memory.current"));
  const [stat, events] = bytes === null ? [null, null] : await Promise.all([text(join(own, "memory.stat")), text(join(own, "memory.events"))]);
  const event = (key: string) => statOf(events, key) ?? 0;
  return {
    agentBytes: bytes,
    agentAnonBytes: statOf(stat, "anon"),
    agentFileBytes: statOf(stat, "file"),
    agentActiveFileBytes: statOf(stat, "active_file"),
    agentInactiveFileBytes: statOf(stat, "inactive_file"),
    agentDirtyBytes: statOf(stat, "file_dirty"),
    agentEvents: events === null ? null : { high: event("high"), max: event("max"), oom: event("oom"), oomKill: event("oom_kill") },
  };
}

/** What runsc names a gofer's process, its argv[0], beside its sandbox's runsc-sandbox. */
const GOFER = "runsc-gofer";

/**
 * What the gofers of the sandbox whose pod's cgroup is `cgroup` hold, a gofer to each of its
 * containers: their processes, among those of the cgroup and of its children (its pod sandbox's
 * scope), named so, as the node's processes say under `proc`; of each, its proportional set size
 * (smaps_rollup's Pss), so the runsc binary it maps with its sandbox is counted once between them.
 * Null where none is found or read.
 */
export async function goferOf(cgroup: string, proc: string): Promise<number | null> {
  const children = (await readdir(cgroup, { withFileTypes: true }).catch(() => [])).filter((entry) => entry.isDirectory()).map((entry) => join(cgroup, entry.name));
  let held: number | null = null;
  for (const dir of [cgroup, ...children]) {
    for (const pid of ((await text(join(dir, "cgroup.procs"))) ?? "").split("\n").filter((each) => /^[0-9]+$/u.test(each))) {
      if ((await text(join(proc, pid, "cmdline")))?.split("\0")[0] !== GOFER) continue;
      const pss = /^Pss:\s+([0-9]+) kB$/mu.exec((await text(join(proc, pid, "smaps_rollup"))) ?? "")?.[1];
      if (pss !== undefined) held = (held ?? 0) + Number(pss) * 1024;
    }
  }
  return held;
}

/** Where kubelet keeps each pod's logs on its node, in a directory named `<namespace>_<pod>_<uid>`. */
const POD_LOGS = join("var", "log", "pods");

/**
 * The node's standbys, under its root `nodeRoot`: each by its shim's socket in STANDBY_SOCKETS,
 * `<namespace>.<pod>.sock` (standbySocket), not its containers' beside it; its pod's uid by the
 * directory kubelet keeps its logs in; of those whose pod's cgroup under `cgroups` is there, as a
 * socket a standby left as it went may outlive it.
 */
export async function standbysOf(nodeRoot: string, cgroups: string): Promise<readonly { readonly uid: string; readonly namespace: string; readonly pod: string }[]> {
  const sockets = await readdir(join(nodeRoot, STANDBY_SOCKETS)).catch(() => [] as string[]);
  const logs = await readdir(join(nodeRoot, POD_LOGS)).catch(() => [] as string[]);
  const found = [];
  for (const socket of sockets) {
    const named = /^([a-z0-9-]+)\.([a-z0-9-]+)\.sock$/u.exec(socket);
    if (!named) continue;
    const [, namespace = "", pod = ""] = named;
    const uid = logs.find((dir) => dir.startsWith(`${namespace}_${pod}_`))?.slice(`${namespace}_${pod}_`.length);
    if (uid !== undefined && (await podCgroup(cgroups, uid)) !== null) found.push({ uid, namespace, pod });
  }
  return found;
}

/** A sandbox's memory, as the module says, with its pod's cgroup, under the node's cgroup root as the agent sees it; null where it was not found. */
export interface SandboxCgroup extends SandboxMemory {
  readonly cgroup: string | null;
}

/**
 * The node's sandboxes' memory, and their pods' cgroups, as the module says; of each only what its
 * cgroup holds where `split` is false, its memory.stat not read, as each read of it has the kernel
 * gather its counts from every processor.
 */
export const sandboxesOf = ({ runsc, nodeRoot, attachRoot, frozenDir, leases }: Pick<MemoryOptions, "runsc" | "nodeRoot" | "attachRoot" | "frozenDir" | "leases">, split = true): Effect.Effect<readonly SandboxCgroup[]> =>
  Effect.gen(function*() {
    const cgroups = join(nodeRoot, "sys", "fs", "cgroup");
    const listed = yield* runsc.containers.pipe(
      Effect.catch((error) => Effect.as(Effect.logWarning(`the node's sandboxes' memory could not be read, as runsc could not list them: ${error.message}`), [] as readonly ListedContainer[])),
    );
    // Each pod's containers, by its uid, of the pods some container of which runs, or which the agent froze, a container of
    // which runsc holds paused: not one paused as a restore's is until its resume, which the agent froze none of.
    const pods = new Map<string, ListedContainer[]>();
    for (const container of listed) {
      const uid = container.annotations[POD_UID];
      if (uid !== undefined) pods.set(uid, [...(pods.get(uid) ?? []), container]);
    }
    // Each namespace's binding Leases, read once, where they are given.
    const leasesIn = new Map<string, readonly BindingLease[] | null>();
    const leaseOf = (namespace: string, pod: string) =>
      Effect.gen(function*() {
        if (!leases) return null;
        if (!leasesIn.has(namespace)) leasesIn.set(namespace, yield* leases(namespace));
        return leasesIn.get(namespace)?.find(({ spec }) => spec?.holderIdentity === pod) ?? null;
      });
    const found = yield* Effect.forEach([...pods], ([uid, containers]) =>
      Effect.gen(function*() {
        const [first] = containers;
        const namespace = first?.annotations[POD_NAMESPACE] ?? "";
        const pod = first?.annotations[POD_NAME] ?? "";
        const frozen = frozenDir !== undefined && containers.some(({ status }) => status === "paused") && (yield* Effect.promise(() => frozenOf(frozenDir, namespace, pod))).length > 0;
        if (!frozen && !containers.some(({ status }) => status === "running")) return [];
        const bound = (yield* Effect.promise(() => text(join(attachRoot, namespace, pod, "token")))) !== null;
        const lease = yield* leaseOf(namespace, pod);
        // As its binding's Lease says, where one holds it; a Lease that says otherwise than the agent froze it, logged.
        if (lease) {
          const leaseVersion = lease.metadata?.resourceVersion ?? null;
          const tier: SandboxTier = frozenLease(lease) ? "frozen" : "bound";
          if ((tier === "frozen") !== frozen) yield* saidOnce(`${namespace}/${pod}@${leaseVersion}`, `the Lease of ${namespace}/${pod}'s binding, at version ${leaseVersion}, says it is ${tier}, but its sandbox is ${frozen ? "paused, as the agent froze it" : "not paused"}`);
          return [{ uid, namespace, pod, tier, leaseVersion }];
        }
        const tier: SandboxTier = frozen ? "frozen" : bound ? "bound" : containers.some(({ annotations }) => annotations[STANDBY_ANNOTATION] !== undefined) ? "standby" : "free";
        return [{ uid, namespace, pod, tier, leaseVersion: null }];
      }));
    const running = found.flat();
    // And the standbys, which runsc lists none of, their shims having booted their sandboxes with none of their containers
    // started: each by its shim's socket, of those whose pod's cgroup is there.
    const standbys = yield* Effect.forEach((yield* Effect.promise(() => standbysOf(nodeRoot, cgroups))).filter(({ uid }) => !pods.has(uid)), (standby) =>
      Effect.map(Effect.promise(() => text(join(attachRoot, standby.namespace, standby.pod, "token"))), (token): typeof running[number] => ({ ...standby, tier: token === null ? "standby" : "bound", leaseVersion: null })));
    const sandboxes = yield* Effect.forEach([...running, ...standbys], ({ uid, namespace, pod, tier, leaseVersion }) =>
      Effect.gen(function*() {
        const cgroup = yield* Effect.promise(() => podCgroup(cgroups, uid));
        const stat = cgroup === null || !split ? null : yield* Effect.promise(() => text(join(cgroup, "memory.stat")));
        return {
          namespace,
          pod,
          tier,
          leaseVersion,
          bytes: cgroup === null ? null : yield* Effect.promise(() => numberIn(join(cgroup, "memory.current"))),
          anonBytes: statOf(stat, "anon"),
          fileBytes: statOf(stat, "file"),
          shmemBytes: statOf(stat, "shmem"),
          // A kernel without swap's accounting counts none.
          swapBytes: cgroup === null || !split ? null : (yield* Effect.promise(() => numberIn(join(cgroup, "memory.swap.current")))) ?? 0,
          goferBytes: cgroup === null || !split ? null : yield* Effect.promise(() => goferOf(cgroup, join(nodeRoot, "proc"))),
          cgroup,
        } satisfies SandboxCgroup;
      }), { concurrency: 4 });
    return sandboxes.toSorted((a, b) => `${a.namespace}/${a.pod}`.localeCompare(`${b.namespace}/${b.pod}`));
  });

/** The node's memory and its sandboxes', as the module says. */
export const nodeMemory = ({ runsc, nodeRoot, attachRoot, frozenDir, leases, ownProc = OWN_PROC, ownCgroups = OWN_CGROUPS }: MemoryOptions): Effect.Effect<NodeMemory> =>
  Effect.gen(function*() {
    const sandboxes = (yield* sandboxesOf({ runsc, nodeRoot, attachRoot, frozenDir, leases })).map(({ cgroup: _cgroup, ...memory }) => memory);
    const meminfo = yield* Effect.promise(() => text(join(nodeRoot, "proc", "meminfo")));
    const totalBytes = meminfoOf(meminfo, "MemTotal") ?? 0;
    const sum = (tiers: readonly SandboxTier[]) => sandboxes.filter((sandbox) => tiers.includes(sandbox.tier)).reduce((held, { bytes }) => held + (bytes ?? 0), 0);
    return {
      totalBytes,
      availableBytes: meminfoOf(meminfo, "MemAvailable") ?? 0,
      ...(yield* Effect.promise(() => ownMemory(ownProc, ownCgroups))),
      budgetBytes: Math.max(0, Math.floor((totalBytes - NODE_MEMORY_RESERVED_BYTES - NODE_MEMORY_SOFT_EVICTION_BYTES - sum(["bound"])) / 2)),
      budgetedBytes: sum(HELD_AHEAD),
      sandboxes,
    };
  });

/** The parts of the sandboxes' memory the gauges say, as the module says. */
export type MemoryPart = "cgroup" | "anon" | "file" | "memoryfile" | "overhead" | "swap" | "gofer";

/** What the sandboxes of a tier hold, as the gauges say it: how many, their memory by part, and the newest version of the Leases their tier was read from, if any. */
export interface TierMemory {
  readonly sandboxes: number;
  readonly memory: Readonly<Record<MemoryPart, number>>;
  readonly leaseVersion: string | null;
}

/** `sandboxes`'s memory summed by their tier, every tier said, as the gauges say it and the benchmark's restores record it. */
export const memoryByTier = (sandboxes: readonly SandboxMemory[]): Readonly<Record<SandboxTier, TierMemory>> =>
  Object.fromEntries(TIERS.map((tier) => {
    const of = sandboxes.filter((sandbox) => sandbox.tier === tier);
    const total = (part: (sandbox: SandboxMemory) => number | null, among: readonly SandboxMemory[] = of) => among.reduce((sum, sandbox) => sum + (part(sandbox) ?? 0), 0);
    const split = of.filter(({ bytes, shmemBytes }) => bytes !== null && shmemBytes !== null);
    const versions = of.flatMap(({ leaseVersion }) => (leaseVersion === null ? [] : [leaseVersion]));
    return [tier, {
      sandboxes: of.length,
      memory: {
        cgroup: total(({ bytes }) => bytes),
        anon: total(({ anonBytes }) => anonBytes),
        file: total(({ fileBytes }) => fileBytes),
        memoryfile: total(({ shmemBytes }) => shmemBytes, split),
        overhead: total(({ bytes, shmemBytes }) => (bytes ?? 0) - (shmemBytes ?? 0), split),
        swap: total(({ swapBytes }) => swapBytes),
        gofer: total(({ goferBytes }) => goferBytes),
      },
      // The newest, as the API server's versions of one kind grow: by their length, then as text.
      leaseVersion: versions.toSorted((a, b) => a.length - b.length || a.localeCompare(b)).at(-1) ?? null,
    }];
  })) as Record<SandboxTier, TierMemory>;

/** The mismatches of a Lease's tier and the agent's own record said, by pod and Lease version, the oldest let go first: each said once. */
const said = new Set<string>();
/** How many said mismatches are kept. */
const SAID_KEPT = 1_000;
/** Logs `message` once for `key`. */
const saidOnce = (key: string, message: string): Effect.Effect<void> =>
  Effect.suspend(() => {
    if (said.has(key)) return Effect.void;
    said.add(key);
    for (const oldest of said) {
      if (said.size <= SAID_KEPT) break;
      said.delete(oldest);
    }
    return Effect.logWarning(message);
  });

const sandboxMemory = meter.createObservableGauge("alasio.node_agent.sandboxes.memory", {
  description:
    "The memory the node's gVisor sandboxes hold, by their pods' tier (bound, T0; frozen, T1; standby; free), as their binding's Lease says it, and by part: as their pods' cgroups count it (cgroup); of it anonymous (anon) and file-backed (file); their MemoryFiles', their applications' memory with its page cache and tmpfs (memoryfile), and the rest, their Sentries', gofers' and shims' (overhead), of it their gofers' own, as their proportional set size (gofer); and what the node's swap holds of them (swap)",
  unit: "By",
});
const sandboxCount = meter.createObservableGauge("alasio.node_agent.sandboxes", {
  description: "The node's gVisor sandboxes that run, or are frozen, by their pods' tier (bound, T0; frozen, T1; standby; free), as their binding's Lease says it",
  unit: "{sandbox}",
});
const sandboxLeases = meter.createObservableGauge("alasio.node_agent.sandboxes.lease_version", {
  description:
    "The newest version of the binding Leases the tiers of the node's sandboxes were read from, by tier (bound, T0; frozen, T1; standby; free), 0 where none was: a tier the gauges say of a Lease older than one the gateway wrote is one the agent has not read yet",
  unit: "{version}",
});
const nodeTotal = meter.createObservableGauge("alasio.node.memory.total", { description: "The node's memory, as its /proc/meminfo says (MemTotal)", unit: "By" });
const nodeAvailable = meter.createObservableGauge("alasio.node.memory.available", { description: "The node's memory available, as its /proc/meminfo says (MemAvailable)", unit: "By" });
const agentMemory = meter.createObservableGauge("alasio.node_agent.memory", {
  description: "The node agent's own memory, as its cgroup counts it, by part: all of it (cgroup); of it anonymous (anon), which the kernel reclaims none of without swap, and file-backed (file), its page cache, which the kernel reclaims as the agent nears its limit",
  unit: "By",
});
const agentEvents = meter.createObservableCounter("alasio.node_agent.memory.events", {
  description: "How often the kernel has said the node agent's cgroup reached its memory.high (high) or its limit (max), ran out of memory (oom), and killed in it so (oom_kill), as its memory.events says",
  unit: "{event}",
});
const budget = meter.createObservableGauge("alasio.node_agent.memory.budget", {
  description: "What of the node's memory may be held ahead of a session's need: half of what kubelet's reservations, its soft eviction threshold and the bound sandboxes leave",
  unit: "By",
});
const budgeted = meter.createObservableGauge("alasio.node_agent.memory.budgeted", { description: "What of the node's memory is held ahead of a session's need: its frozen sandboxes', its standbys' and its free pods'", unit: "By" });

/** Observes nodeMemory's as the agent's gauges, read as metrics are exported, for as long as the scope is open: the Leases' versions where it reads them alone. */
export const observeNodeMemory = (options: MemoryOptions): Effect.Effect<void, never, Scope.Scope> =>
  Effect.gen(function*() {
    // The gauges are read as metrics are exported, outside every fiber of the agent's.
    const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
    const gauges = [sandboxMemory, sandboxCount, sandboxLeases, nodeTotal, nodeAvailable, agentMemory, agentEvents, budget, budgeted];
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        const observe = (result: BatchObservableResult) =>
          runPromise(Effect.map(nodeMemory(options), (memory) => {
            for (const [tier, { sandboxes, memory: parts, leaseVersion }] of Object.entries(memoryByTier(memory.sandboxes))) {
              result.observe(sandboxCount, sandboxes, { "alasio.sandbox.tier": tier });
              // The API server's versions are etcd's revisions, numbers, as its text says them; said where Leases are read alone.
              if (options.leases) result.observe(sandboxLeases, Number(leaseVersion ?? 0) || 0, { "alasio.sandbox.tier": tier });
              for (const [part, bytes] of Object.entries(parts)) result.observe(sandboxMemory, bytes, { "alasio.sandbox.tier": tier, "alasio.memory.part": part });
            }
            result.observe(nodeTotal, memory.totalBytes);
            result.observe(nodeAvailable, memory.availableBytes);
            const own: Readonly<Record<string, number | null>> = { cgroup: memory.agentBytes, anon: memory.agentAnonBytes, file: memory.agentFileBytes };
            for (const [part, bytes] of Object.entries(own)) if (bytes !== null) result.observe(agentMemory, bytes, { "alasio.memory.part": part });
            const events: Readonly<Record<string, number>> = memory.agentEvents === null ? {} : { high: memory.agentEvents.high, max: memory.agentEvents.max, oom: memory.agentEvents.oom, oom_kill: memory.agentEvents.oomKill };
            for (const [event, count] of Object.entries(events)) result.observe(agentEvents, count, { "alasio.memory.event": event });
            result.observe(budget, memory.budgetBytes);
            result.observe(budgeted, memory.budgetedBytes);
          }));
        meter.addBatchObservableCallback(observe, gauges);
        return observe;
      }),
      (observe) => Effect.sync(() => meter.removeBatchObservableCallback(observe, gauges)),
    );
  });
