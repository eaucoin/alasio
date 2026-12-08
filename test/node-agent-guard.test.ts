/**
 * The node agent's guard of its node's memory (src/node-agent/guard.ts): each bound sandbox's
 * cgroup limited to what it holds and its headroom of what the node has left, killing as a group;
 * the sandbox that grew the most ended as the node comes near its end, and none where none grew,
 * or where other pods took the most of what the node lost, the want another pod's; never its pod's
 * own cgroup written to; on a stand-in of runsc and of the node's cgroups and /proc/meminfo.
 */
import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { Effect, Exit, Scope } from "effect";

import {
  aboveRoom,
  END_WINDOW_MS,
  GROWN_BYTES,
  GROWTH_WINDOW_MS,
  type Guarded,
  guardNodeMemory,
  guardOnce,
  guardPlan,
  GuardRecords,
  newGuardState,
  Restores,
  SANDBOX_MEMORY_HEADROOM_BYTES,
  SANDBOX_MEMORY_LIMITED_BELOW_BYTES,
  SANDBOX_MEMORY_SLACK_BYTES,
  sandboxCgroup,
} from "../src/node-agent/guard.ts";
import { NODE_MEMORY_SOFT_EVICTION_BYTES, RUNSC_ROOT } from "../src/node-agent/names.ts";
import { makeRunsc } from "../src/node-agent/runsc.ts";
import { fakeReleases } from "./support/fake-runsc.ts";

const RELEASE = "20261102.0-eaucoin.10";
const MIB = 1024 ** 2;
const GIB = 1024 ** 3;

/** A sandbox as the guard plans for it, its pod's and its own cgroup's holding the same, grown by `grown` over the guard's window, by `grownRecently` (all of it unless said) over its last 2 s. */
const sandbox = (key: string, tier: Guarded["tier"], bytes: number, grown = 0, grownRecently = grown): Guarded => ({ key, tier, bytes, scopeBytes: bytes, grown, grownRecently });

test("each bound sandbox may grow by what the node has left, up to 1 GiB, the slack at the least, unlimited where its share is ample, and those not bound are left as they are", () => {
  const sandboxes = [sandbox("a", "bound", 3 * GIB), sandbox("b", "bound", GIB), sandbox("free", "free", 30 * MIB), sandbox("standby", "standby", 20 * MIB)];
  // Each one's share no less than SANDBOX_MEMORY_LIMITED_BELOW_BYTES: none limited.
  const roomy = guardPlan(2 * SANDBOX_MEMORY_LIMITED_BELOW_BYTES, 6 * GIB, sandboxes, false, 0);
  assert.deepEqual([...roomy.limits], [["a", null], ["b", null]]);
  assert.equal(roomy.end, null);
  // Each one's share less, 768 MiB: limited, but each may still take a sudden 1 GiB the node has room for.
  const less = guardPlan(1.5 * GIB, 6 * GIB, sandboxes, false, 0);
  assert.deepEqual([...less.limits], [["a", 3 * GIB + SANDBOX_MEMORY_HEADROOM_BYTES], ["b", GIB + SANDBOX_MEMORY_HEADROOM_BYTES]]);
  assert.equal(SANDBOX_MEMORY_HEADROOM_BYTES, GIB);
  // Less left than that: what is left.
  assert.equal(guardPlan(0.5 * GIB, 6 * GIB, sandboxes, false, 0).limits.get("a"), 3.5 * GIB);
  // Little left: the slack, so that a sandbox that frees as it writes is not ended by its own cgroup.
  const tight = guardPlan(100 * MIB, SANDBOX_MEMORY_SLACK_BYTES, sandboxes, false, 0);
  assert.deepEqual([...tight.limits], [["a", 3 * GIB + SANDBOX_MEMORY_SLACK_BYTES], ["b", GIB + SANDBOX_MEMORY_SLACK_BYTES]]);
  assert.equal(tight.end, null);
  // None left, as kubelet's soft eviction threshold is passed: the slack still.
  assert.equal(guardPlan(-GIB, SANDBOX_MEMORY_SLACK_BYTES, sandboxes, false, 0).limits.get("a"), 3 * GIB + SANDBOX_MEMORY_SLACK_BYTES);
});

test("as the node comes near its end, the sandbox that grew the most is ended, not the largest, and none more while one ended is there or was just ended", () => {
  const sandboxes = [sandbox("a", "bound", 3 * GIB, 100 * MIB), sandbox("b", "bound", GIB, 512 * MIB), sandbox("c", "bound", 2 * GIB, GROWN_BYTES), sandbox("free", "free", 30 * MIB)];
  // The room falling by what they grew.
  const plan = guardPlan(0, SANDBOX_MEMORY_SLACK_BYTES - 1, sandboxes, false, 100 * MIB + 512 * MIB + GROWN_BYTES);
  assert.deepEqual([plan.end, plan.foreign], ["b", false]);
  assert.deepEqual([guardPlan(0, -GIB, sandboxes, true, 0).end, guardPlan(0, -GIB, sandboxes, true, 0).foreign], [null, false]);
  // Room enough before kubelet evicts at once: none, however much one grew.
  assert.deepEqual([guardPlan(0, SANDBOX_MEMORY_SLACK_BYTES, sandboxes, false, 0).end, guardPlan(0, SANDBOX_MEMORY_SLACK_BYTES, sandboxes, false, 0).foreign], [null, false]);
});

test("a frozen sandbox is limited as a bound one is, its share counted among theirs, but never ended as the one grown, as it cannot grow frozen", () => {
  const sandboxes = [sandbox("a", "bound", GIB, GROWN_BYTES), sandbox("f", "frozen", 3 * GIB, 2 * GIB), sandbox("free", "free", 30 * MIB)];
  // Two shares of 768 MiB: each limited, the frozen one among them.
  const less = guardPlan(1.5 * GIB, 6 * GIB, sandboxes, false, 0);
  assert.deepEqual([...less.limits], [["a", GIB + SANDBOX_MEMORY_HEADROOM_BYTES], ["f", 3 * GIB + SANDBOX_MEMORY_HEADROOM_BYTES]]);
  // Near its end, the room falling by what they grew: the bound one that grew is ended, never the frozen one that grew more.
  const near = guardPlan(0, SANDBOX_MEMORY_SLACK_BYTES - 1, sandboxes, false, GROWN_BYTES + 2 * GIB);
  assert.deepEqual([near.end, near.foreign], ["a", false]);
  // The frozen one alone grown: none ended.
  const frozenAlone = guardPlan(0, SANDBOX_MEMORY_SLACK_BYTES - 1, [sandbox("a", "bound", GIB), sandbox("f", "frozen", 3 * GIB, 2 * GIB)], false, 2 * GIB);
  assert.equal(frozenAlone.end, null);
});

test("as the node comes near its end, a sandbox that grew is ended only where the sandboxes took the most of what the node lost, not where another pod took more", () => {
  // B's REPL took 1.5 GiB as the node lost 7 GiB: another pod took the most, and none is ended.
  const besideAnother = guardPlan(-GIB, -GIB, [sandbox("a", "bound", 100 * MIB), sandbox("b", "bound", 1.6 * GIB, 1.5 * GIB)], false, 7 * GIB);
  assert.deepEqual([besideAnother.end, besideAnother.foreign, besideAnother.sandboxesTook, besideAnother.othersTook], [null, true, 1.5 * GIB, 5.5 * GIB]);
  // A took 1.9 GiB of the 2 GiB the node lost: A is ended.
  const itself = guardPlan(-GIB, -GIB, [sandbox("a", "bound", 2 * GIB, 1.9 * GIB), sandbox("b", "bound", 1.6 * GIB)], false, 2 * GIB);
  assert.deepEqual([itself.end, itself.foreign], ["a", false]);
  // Half each: the sandboxes' the cause still.
  assert.equal(guardPlan(-GIB, -GIB, [sandbox("a", "bound", 2 * GIB, GIB)], false, 2 * GIB).end, "a");
  // B filled 1.5 GiB 3 s ago, and grew none since, as another pod takes 1.6 GiB of the room in its last 2 s: none ended.
  const besideAnotherSince = guardPlan(-GIB, -GIB, [sandbox("a", "bound", 100 * MIB), sandbox("b", "bound", 1.6 * GIB, 1.5 * GIB, 4 * MIB)], false, 1.6 * GIB);
  assert.deepEqual([besideAnotherSince.end, besideAnotherSince.foreign], [null, true]);
  // A grows at 800 MiB a second, the room falling by as much: A is ended, however the room fell before.
  const growing = guardPlan(-GIB, -GIB, [sandbox("a", "bound", 2.1 * GIB, 2 * GIB, 1.6 * GIB), sandbox("b", "bound", 1.6 * GIB, 1.5 * GIB, 0)], false, 1.6 * GIB);
  assert.deepEqual([growing.end, growing.foreign], ["a", false]);
  // The room no longer falling: none ended, nor the want said another pod's.
  const still = guardPlan(-GIB, -GIB, [sandbox("a", "bound", 2.1 * GIB, 2 * GIB, 0)], false, 0);
  assert.deepEqual([still.end, still.foreign], [null, false]);
});

test("as the node comes near its end with no sandbox grown into it, the want another pod's, none is ended, however large", () => {
  const sandboxes = [sandbox("a", "bound", 6 * GIB, GROWN_BYTES - 1), sandbox("b", "bound", GIB), sandbox("free", "free", 30 * MIB)];
  const plan = guardPlan(-GIB, -GIB, sandboxes, false, 0);
  assert.deepEqual([plan.end, plan.foreign], [null, true]);
  // Its limits still set, as for any want.
  assert.equal(plan.limits.get("a"), 6 * GIB + SANDBOX_MEMORY_SLACK_BYTES);
  assert.deepEqual([guardPlan(0, -GIB, [], false, 0).end, guardPlan(0, -GIB, [], false, 0).foreign], [null, true]);
});

test("a sandbox's processes are found in the one cgroup of its pod's that holds them, its pod sandbox's scope; none where its pod's own holds any, or none of its cgroups does, or more than one", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-guard-scope-"));
  try {
    const pod = join(root, "kubepods-burstable-pod1a2b.slice");
    for (const scope of ["cri-containerd-0a.scope", "cri-containerd-1b.scope"]) mkdirSync(join(pod, scope), { recursive: true });
    writeFileSync(join(pod, "cgroup.procs"), "");
    writeFileSync(join(pod, "cri-containerd-0a.scope", "cgroup.procs"), "");
    writeFileSync(join(pod, "cri-containerd-1b.scope", "cgroup.procs"), "");
    assert.equal(await sandboxCgroup(pod), null);
    writeFileSync(join(pod, "cri-containerd-1b.scope", "cgroup.procs"), "101\n102\n");
    assert.equal(await sandboxCgroup(pod), join(pod, "cri-containerd-1b.scope"));
    writeFileSync(join(pod, "cgroup.procs"), "100\n");
    assert.equal(await sandboxCgroup(pod), null);
    writeFileSync(join(pod, "cgroup.procs"), "");
    writeFileSync(join(pod, "cri-containerd-0a.scope", "cgroup.procs"), "103\n");
    assert.equal(await sandboxCgroup(pod), null);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("what the cgroups above the pods have left is the least of each's limit less what it holds but its clean page cache, one without a limit counting none", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-guard-above-"));
  try {
    const qos = join(root, "kubepods.slice", "kubepods-burstable.slice");
    const pod = join(qos, "kubepods-burstable-pod1a2b.slice");
    mkdirSync(pod, { recursive: true });
    writeFileSync(join(root, "kubepods.slice", "memory.max"), `${12 * GIB}\n`);
    writeFileSync(join(root, "kubepods.slice", "memory.current"), `${8 * GIB}\n`);
    writeFileSync(join(qos, "memory.max"), "max\n");
    writeFileSync(join(qos, "memory.current"), `${7 * GIB}\n`);
    assert.equal(await aboveRoom(root, [pod]), 4 * GIB);
    writeFileSync(join(qos, "memory.max"), `${9 * GIB}\n`);
    assert.equal(await aboveRoom(root, [pod]), 2 * GIB);
    // Its clean page cache is room, as the kernel reclaims it first; not what is dirty or being written back.
    writeFileSync(join(root, "kubepods.slice", "memory.max"), `${20 * GIB}\n`);
    writeFileSync(join(qos, "memory.stat"), `anon ${4 * GIB}\nfile ${3 * GIB}\nactive_file ${GIB}\ninactive_file ${2 * GIB}\nfile_dirty ${512 * MIB}\nfile_writeback ${256 * MIB}\nshmem 0\n`);
    assert.equal(await aboveRoom(root, [pod]), 2 * GIB + 3 * GIB - 768 * MIB);
    assert.equal(await aboveRoom(root, []), Number.POSITIVE_INFINITY);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

/** A node of the test's own: its runsc's stand-in, its cgroups and /proc/meminfo, and its pods' directories. */
function guardedNode() {
  const root = mkdtempSync(join(tmpdir(), "alasio-guard-"));
  const releases = fakeReleases(root, [RELEASE]);
  const nodeRoot = join(root, "node");
  const attachRoot = join(root, "attach");
  const cgroups = join(nodeRoot, "sys", "fs", "cgroup");
  const qos = join(cgroups, "kubepods.slice", "kubepods-burstable.slice");
  mkdirSync(join(nodeRoot, "proc"), { recursive: true });
  /** The node's memory available, and what the pods' QoS class's cgroup holds of its limit. */
  const memory = (available: number, held: number, max: number) => {
    writeFileSync(join(nodeRoot, "proc", "meminfo"), `MemTotal:       ${16 * 1024 * 1024} kB\nMemAvailable:    ${available / 1024} kB\n`);
    mkdirSync(qos, { recursive: true });
    writeFileSync(join(qos, "memory.current"), `${held}\n`);
    writeFileSync(join(qos, "memory.max"), `${max}\n`);
  };
  /** A pod of the sessions' namespace, of the uid `uid`, holding `bytes`, its sandbox's processes in its pod sandbox's scope; bound where said. */
  const pod = (name: string, uid: string, bytes: number, bound: boolean) => {
    releases.runs(`${name}-pause`, RELEASE, "alasio-sessions", name, true, [], uid);
    releases.rooted(`${name}-pause`);
    releases.runs(`${name}-bayma`, RELEASE, "alasio-sessions", name, true, [], uid);
    const dir = join(qos, `kubepods-burstable-pod${uid.replaceAll("-", "_")}.slice`);
    mkdirSync(join(dir, "cri-containerd-pause.scope"), { recursive: true });
    writeFileSync(join(dir, "memory.current"), `${bytes}\n`);
    writeFileSync(join(dir, "memory.stat"), `anon ${bytes}\nfile 0\nshmem 0\n`);
    writeFileSync(join(dir, "cgroup.procs"), "");
    writeFileSync(join(dir, "cri-containerd-pause.scope", "cgroup.procs"), "4242\n");
    writeFileSync(join(dir, "cri-containerd-pause.scope", "memory.current"), `${bytes - MIB}\n`);
    writeFileSync(join(dir, "cri-containerd-pause.scope", "memory.max"), "max\n");
    writeFileSync(join(dir, "cri-containerd-pause.scope", "memory.oom.group"), "0\n");
    if (bound) {
      mkdirSync(join(attachRoot, "alasio-sessions", name), { recursive: true });
      writeFileSync(join(attachRoot, "alasio-sessions", name, "token"), "a binding's token");
    }
    return dir;
  };
  /** Where the agent records what it froze (src/node-agent/freeze.ts). */
  const frozenDir = join(root, "frozen");
  /** Freezes the pod `name`, as the agent does: its containers paused, as runsc holds them, and recorded frozen. */
  const froze = (name: string) => {
    for (const container of [`${name}-pause`, `${name}-bayma`]) releases.held(container, "paused");
    mkdirSync(frozenDir, { recursive: true });
    writeFileSync(join(frozenDir, `alasio-sessions_${name}.json`), JSON.stringify({ containers: [`${name}-pause`, `${name}-bayma`], state: "frozen", at: Date.now() }));
  };
  const runsc = makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE });
  const read = (path: string) => (existsSync(path) ? readFileSync(path, "utf8").trim() : null);
  return { root, releases, nodeRoot, attachRoot, frozenDir, runsc, memory, pod, froze, read, done: () => rmSync(root, { recursive: true, force: true }) };
}

test("a look limits each bound sandbox's scope to what it holds and its share, killing as a group, lifts the limit as the share grows ample, and leaves a free pod's as kubelet made it", async () => {
  const node = guardedNode();
  try {
    // 9 GiB available, 1.5 GiB of it kubelet's soft eviction threshold's; the pods' class 1.5 GiB under its limit: 1.5 GiB left.
    node.memory(9 * GIB, 5 * GIB, 6.5 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", 2 * GIB, true);
    const b = node.pod("sandboxes-none-1bbb", "bbbb-0002", GIB, true);
    const free = node.pod("sandboxes-none-2ccc", "cccc-0003", 30 * MIB, false);
    const records = new GuardRecords();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, records }, newGuardState()));
    await look();
    const scope = (pod: string, file: string) => node.read(join(pod, "cri-containerd-pause.scope", file));
    // Each one's share 768 MiB: each may grow by 1 GiB, the room holding as much.
    assert.deepEqual([scope(a, "memory.max"), scope(a, "memory.oom.group")], [String(2 * GIB - MIB + GIB), "1"]);
    assert.deepEqual([scope(b, "memory.max"), scope(b, "memory.oom.group")], [String(GIB - MIB + GIB), "1"]);
    assert.deepEqual([scope(free, "memory.max"), scope(free, "memory.oom.group")], ["max", "0"]);
    // What it set kept for the gateway to say.
    assert.deepEqual(records.all().map(({ pod, limitBytes, endedBytes }) => [pod, limitBytes, endedBytes]), [["sandboxes-none-0aaa", 3 * GIB - MIB, null], ["sandboxes-none-1bbb", 2 * GIB - MIB, null]]);
    // Where the node's memory available is the least: 512 MiB over the soft eviction threshold.
    node.memory(0.5 * GIB + NODE_MEMORY_SOFT_EVICTION_BYTES, 5 * GIB, 16 * GIB);
    await look();
    assert.equal(scope(a, "memory.max"), String(2 * GIB - MIB + 0.5 * GIB));
    // Room enough that each one's share is ample: no limit, killing as a group still.
    node.memory(9 * GIB, 5 * GIB, 16 * GIB);
    await look();
    assert.deepEqual([scope(a, "memory.max"), scope(a, "memory.oom.group"), scope(b, "memory.max")], ["max", "1", "max"]);
    assert.equal(records.all().find(({ pod }) => pod === "sandboxes-none-0aaa")?.limitBytes, null);
    // None ended while there is room, and nothing written to a pod's own cgroup.
    assert.deepEqual([a, b, free].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill")), node.read(join(pod, "memory.max"))]), Array(9).fill(null));
  } finally {
    node.done();
  }
});

test("a look keeps a sandbox the agent froze, its containers paused, in its view, and limits its scope as a bound one's, its share among theirs", async () => {
  const node = guardedNode();
  try {
    // 1.5 GiB left: two shares of 768 MiB.
    node.memory(9 * GIB, 5 * GIB, 6.5 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", 2 * GIB, true);
    const f = node.pod("sandboxes-none-1fff", "ffff-0002", GIB, true);
    node.froze("sandboxes-none-1fff");
    const records = new GuardRecords();
    await Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, frozenDir: node.frozenDir, records }, newGuardState()));
    const scope = (pod: string, file: string) => node.read(join(pod, "cri-containerd-pause.scope", file));
    assert.deepEqual([scope(a, "memory.max"), scope(f, "memory.max"), scope(f, "memory.oom.group")], [String(2 * GIB - MIB + GIB), String(GIB - MIB + GIB), "1"]);
    assert.deepEqual(records.all().map(({ pod }) => pod).toSorted(), ["sandboxes-none-0aaa", "sandboxes-none-1fff"]);
  } finally {
    node.done();
  }
});

test("as the node's pods come near their limit with no sandbox grown, the want another pod's, the looks end none; once one grows, they end its scope's processes whole, it alone, and none more for a while", async () => {
  const node = guardedNode();
  try {
    node.memory(9 * GIB, 8 * GIB - 100 * MIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", 5 * GIB, true);
    const b = node.pod("sandboxes-none-1bbb", "bbbb-0002", GIB, true);
    const records = new GuardRecords();
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, records }, state));
    const kills = () => [a, b].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill"))]);
    for (let each = 0; each < 3; each += 1) await look();
    assert.deepEqual(kills(), [null, null, null, null]);
    // The smaller grows by 512 MiB, the class past its limit by as much: it alone ended, by its scope, its pod's own cgroup not written to.
    writeFileSync(join(b, "cri-containerd-pause.scope", "memory.current"), `${1.5 * GIB}\n`);
    node.memory(9 * GIB, 8 * GIB + 412 * MIB, 8 * GIB);
    await look();
    assert.deepEqual(kills(), [null, null, null, "1"]);
    assert.equal(records.all().find(({ pod }) => pod === "sandboxes-none-1bbb")?.endedBytes, GIB);
    // Its memory not yet freed at the next look, it is not ended again, nor another for it.
    rmSync(join(b, "cri-containerd-pause.scope", "cgroup.kill"));
    await look();
    assert.deepEqual(kills(), [null, null, null, null]);
    // Gone, the larger grown since, with the node still near its end: none while the room is measured anew.
    node.releases.died("sandboxes-none-1bbb-pause");
    node.releases.died("sandboxes-none-1bbb-bayma");
    writeFileSync(join(a, "cri-containerd-pause.scope", "memory.current"), `${6 * GIB}\n`);
    node.memory(9 * GIB, 9 * GIB + 412 * MIB, 8 * GIB);
    await look();
    assert.deepEqual(kills(), [null, null, null, null]);
    // Once that while is over, it is ended.
    state.lastEndAt -= END_WINDOW_MS;
    await look();
    assert.deepEqual(kills(), [null, "1", null, null]);
  } finally {
    node.done();
  }
});

test("as the node's pods come near their limit, a sandbox that grew as another pod took far more of what the node lost is not ended, the want the other's; once the sandboxes take the most, the one grown is", async () => {
  const node = guardedNode();
  try {
    // 2 GiB left under the pods' class's limit.
    node.memory(9 * GIB, 6 * GIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", GIB, true);
    const b = node.pod("sandboxes-none-1bbb", "bbbb-0002", GIB, true);
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot }, state));
    const kills = () => [a, b].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill"))]);
    await look();
    // B grows by 512 MiB as the class comes within 100 MiB of its limit: the node lost 1.9 GiB, another pod 1.4 GiB of it.
    writeFileSync(join(b, "cri-containerd-pause.scope", "memory.current"), `${1.5 * GIB}\n`);
    node.memory(9 * GIB, 8 * GIB - 100 * MIB, 8 * GIB);
    for (let each = 0; each < 3; each += 1) await look();
    assert.deepEqual(kills(), [null, null, null, null]);
    // B grows by 3 GiB more, the class past its limit by as much: the sandboxes took the most, and B is ended.
    writeFileSync(join(b, "cri-containerd-pause.scope", "memory.current"), `${4.5 * GIB}\n`);
    node.memory(9 * GIB, 11 * GIB - 100 * MIB, 8 * GIB);
    await look();
    assert.deepEqual(kills(), [null, null, null, "1"]);
  } finally {
    node.done();
  }
});

test("as the node's pods come near their limit, a sandbox growing now as the room falls by as much is ended, though another pod took GiBs of the room 5 s before", async () => {
  const node = guardedNode();
  try {
    // 4 GiB left under the pods' class's limit.
    node.memory(9 * GIB, 4 * GIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", GIB, true);
    const b = node.pod("sandboxes-none-1bbb", "bbbb-0002", GIB, true);
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot }, state));
    const kills = () => [a, b].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill"))]);
    await look();
    // Another pod takes 3.5 GiB: 512 MiB left.
    node.memory(9 * GIB, 7.5 * GIB, 8 * GIB);
    await look();
    // As if 5 s had gone by since.
    state.rooms = state.rooms.map(({ at, room }) => ({ at: at - 5_000, room }));
    for (const [key, seen] of state.seen) state.seen.set(key, seen.map(({ at, bytes }) => ({ at: at - 5_000, bytes })));
    await look();
    // A grows by 1 GiB, the class past its limit by 512 MiB: A is ended.
    writeFileSync(join(a, "cri-containerd-pause.scope", "memory.current"), `${2 * GIB}\n`);
    node.memory(9 * GIB, 8.5 * GIB, 8 * GIB);
    await look();
    assert.deepEqual(kills(), [null, "1", null, null]);
  } finally {
    node.done();
  }
});

test("as the node's pods come near their limit, a sandbox filling its memory from its image as it is restored is not ended, the want another pod's; growth past what its restore brings in is", async () => {
  const node = guardedNode();
  try {
    node.memory(9 * GIB, 8 * GIB - 100 * MIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", 100 * MIB, true);
    const b = node.pod("sandboxes-none-1bbb", "bbbb-0002", 100 * MIB, false);
    const restores = new Restores();
    // A restore's pod, from images of 2 GiB together; a standby, its image's bytes not known.
    restores.restoring("alasio-sessions", "sandboxes-none-0aaa", 2 * GIB);
    restores.restoring("alasio-sessions", "sandboxes-none-1bbb", null);
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, restores }, state));
    const kills = () => [a, b].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill"))]);
    await look();
    // Each filled from its image: the one to its image's bytes and its sandbox's own, the other by 3 GiB.
    writeFileSync(join(a, "cri-containerd-pause.scope", "memory.current"), `${2 * GIB + SANDBOX_MEMORY_SLACK_BYTES}\n`);
    writeFileSync(join(b, "cri-containerd-pause.scope", "memory.current"), `${3 * GIB}\n`);
    for (let each = 0; each < 3; each += 1) await look();
    assert.deepEqual(kills(), [null, null, null, null]);
    // Past it by GROWN_BYTES, the room falling by as much: the restored one's own growth, it alone ended.
    writeFileSync(join(a, "cri-containerd-pause.scope", "memory.current"), `${2 * GIB + SANDBOX_MEMORY_SLACK_BYTES + GROWN_BYTES}\n`);
    node.memory(9 * GIB, 8 * GIB - 100 * MIB + GROWN_BYTES, 8 * GIB);
    await look();
    assert.deepEqual(kills(), [null, "1", null, null]);
  } finally {
    node.done();
  }
});

test("as the node's pods come near their limit, a sandbox growing into it as another restores faster beside it is ended, not the one restored: the room falls by a restore's fill as by any growth", async () => {
  const node = guardedNode();
  try {
    // 2 GiB left under the pods' class's limit.
    node.memory(9 * GIB, 6 * GIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", GIB, true);
    const r = node.pod("sandboxes-none-1rrr", "rrrr-0002", 100 * MIB, true);
    const restores = new Restores();
    restores.restoring("alasio-sessions", "sandboxes-none-1rrr", 2 * GIB);
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, restores }, state));
    const kills = () => [a, r].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill"))]);
    await look();
    // Within the same 2 s, A grows by 1 GiB and R fills from its image to its image's bytes and its sandbox's own, the room falling by both: the class past its limit.
    const fill = 2 * GIB + SANDBOX_MEMORY_SLACK_BYTES - (100 * MIB - MIB);
    writeFileSync(join(a, "cri-containerd-pause.scope", "memory.current"), `${2 * GIB - MIB}\n`);
    writeFileSync(join(r, "cri-containerd-pause.scope", "memory.current"), `${2 * GIB + SANDBOX_MEMORY_SLACK_BYTES}\n`);
    node.memory(9 * GIB, 6 * GIB + GIB + fill, 8 * GIB);
    await look();
    assert.deepEqual(kills(), [null, "1", null, null]);
  } finally {
    node.done();
  }
});

test("as the node's pods come near their limit, a sandbox restoring alone as another pod takes the room is not ended, its fill no growth of its own", async () => {
  const node = guardedNode();
  try {
    node.memory(9 * GIB, 6 * GIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", GIB, true);
    const r = node.pod("sandboxes-none-1rrr", "rrrr-0002", 100 * MIB, true);
    const restores = new Restores();
    restores.restoring("alasio-sessions", "sandboxes-none-1rrr", 2 * GIB);
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, restores }, state));
    const kills = () => [a, r].flatMap((pod) => [node.read(join(pod, "cgroup.kill")), node.read(join(pod, "cri-containerd-pause.scope", "cgroup.kill"))]);
    await look();
    // R fills from its image as another pod takes 1 GiB: the class past its limit, by no sandbox's growth of its own.
    const fill = 2 * GIB + SANDBOX_MEMORY_SLACK_BYTES - (100 * MIB - MIB);
    writeFileSync(join(r, "cri-containerd-pause.scope", "memory.current"), `${2 * GIB + SANDBOX_MEMORY_SLACK_BYTES}\n`);
    node.memory(9 * GIB, 6 * GIB + fill + GIB, 8 * GIB);
    for (let each = 0; each < 3; each += 1) await look();
    assert.deepEqual(kills(), [null, null, null, null]);
  } finally {
    node.done();
  }
});

test("a sandbox is counted as restored from when the agent says so until GROWTH_WINDOW_MS after it has read its images, and forgotten where it never does", () => {
  const restores = new Restores();
  const now = Date.now();
  assert.equal(restores.floorOf("alasio-sessions/a", now), null);
  restores.restoring("alasio-sessions", "a", GIB);
  restores.restoring("alasio-sessions", "b", null);
  assert.deepEqual([restores.floorOf("alasio-sessions/a", now), restores.floorOf("alasio-sessions/b", now)], [GIB + SANDBOX_MEMORY_SLACK_BYTES, Number.POSITIVE_INFINITY]);
  restores.read("alasio-sessions", "a");
  assert.equal(restores.floorOf("alasio-sessions/a", Date.now() + GROWTH_WINDOW_MS - 1_000), GIB + SANDBOX_MEMORY_SLACK_BYTES);
  assert.equal(restores.floorOf("alasio-sessions/a", Date.now() + GROWTH_WINDOW_MS + 1_000), null);
  assert.equal(restores.floorOf("alasio-sessions/b", Date.now() + 11 * 60_000), null);
});

test("a sandbox whose pod's own cgroup holds processes is left unguarded: nothing written to its pod's cgroup nor its scope, however it grows", async () => {
  const node = guardedNode();
  try {
    node.memory(9 * GIB, 8 * GIB - 100 * MIB, 8 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", 5 * GIB, true);
    writeFileSync(join(a, "cgroup.procs"), "4243\n");
    const state = newGuardState();
    const look = () => Effect.runPromise(guardOnce({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot }, state));
    await look();
    writeFileSync(join(a, "cri-containerd-pause.scope", "memory.current"), `${6 * GIB}\n`);
    await look();
    assert.deepEqual(
      ["cgroup.kill", "memory.max", "memory.oom.group", "cri-containerd-pause.scope/cgroup.kill", "cri-containerd-pause.scope/memory.oom.group"].map((file) => node.read(join(a, file))),
      [null, null, null, null, "0"],
    );
    assert.equal(node.read(join(a, "cri-containerd-pause.scope", "memory.max")), "max");
  } finally {
    node.done();
  }
});

test("the node's memory is guarded look after look for as long as the agent runs, a sandbox bound since limited", async () => {
  const node = guardedNode();
  const scope = Effect.runSync(Scope.make());
  try {
    node.memory(9 * GIB, 5 * GIB, 5.5 * GIB);
    const a = node.pod("sandboxes-none-0aaa", "aaaa-0001", 2 * GIB, false);
    await Effect.runPromise(guardNodeMemory({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, everyMs: 20 }).pipe(Scope.provide(scope)));
    mkdirSync(join(node.attachRoot, "alasio-sessions", "sandboxes-none-0aaa"), { recursive: true });
    writeFileSync(join(node.attachRoot, "alasio-sessions", "sandboxes-none-0aaa", "token"), "a binding's token");
    const limited = () => node.read(join(a, "cri-containerd-pause.scope", "memory.max")) !== "max";
    for (const deadline = Date.now() + 5_000; !limited() && Date.now() < deadline;) await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(node.read(join(a, "cri-containerd-pause.scope", "memory.max")), String(2 * GIB - MIB + 0.5 * GIB));
  } finally {
    await Effect.runPromise(Scope.close(scope, Exit.void));
    node.done();
  }
});

test("what the cgroups above the pods hold that the kernel reclaims is read at most every 2 s, as its read is the kernel's work, and at the next look once one has reached its limit since", async () => {
  const node = guardedNode();
  const scope = Effect.runSync(Scope.make());
  try {
    node.memory(9 * GIB, 5 * GIB, 8 * GIB);
    const events = join(node.nodeRoot, "sys", "fs", "cgroup", "kubepods.slice", "kubepods-burstable.slice", "memory.events");
    writeFileSync(events, "low 0\nhigh 0\nmax 0\noom 0\n");
    node.pod("sandboxes-none-0aaa", "aaaa-0001", 2 * GIB, true);
    let reads = 0;
    const reclaimable = async () => ((reads += 1), 0);
    await Effect.runPromise(guardNodeMemory({ runsc: node.runsc, nodeRoot: node.nodeRoot, attachRoot: node.attachRoot, everyMs: 20, reclaimable }).pipe(Scope.provide(scope)));
    await new Promise((resolve) => setTimeout(resolve, 600));
    assert.equal(reads, 1);
    // It reached its limit: read again at the next look, then not again while it reaches it no more.
    writeFileSync(events, "low 0\nhigh 0\nmax 3\noom 0\n");
    await new Promise((resolve) => setTimeout(resolve, 600));
    assert.equal(reads, 2);
  } finally {
    await Effect.runPromise(Scope.close(scope, Exit.void));
    node.done();
  }
});
