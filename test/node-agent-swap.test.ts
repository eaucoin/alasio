/**
 * The node's pods kept off swap (src/node-agent/swap.ts): on a cgroup tree of its own, as kubelet
 * makes it under systemd's driver or cgroupfs's, a systemctl of the test's setting a unit's
 * property by writing its cgroup's file, as systemd does.
 */
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { Effect, Logger } from "effect";

import type { HostCommands } from "../src/node-agent/host.ts";
import { majorMinor } from "../src/node-agent/reclaim.ts";
import { cgroupDriver, makeSwapless, podCgroups, podNamespaces, systemdVersion } from "../src/node-agent/swap.ts";

const UID = "0b6e4c1a_2f3d_4e5f_8a9b_0c1d2e3f4a5b";
/** alasio's namespaces, as an installation names them to the agent. */
const NAMESPACES = ["alasio", "alasio-sessions", "alasio-host"];

/** A node's filesystem, its cgroups' root, and a cgroup made under it, its swap's files as given; where it is. */
function node() {
  const root = mkdtempSync(join(tmpdir(), "alasio-swap-"));
  const cgroups = join(root, "sys", "fs", "cgroup");
  const cgroup = (path: string, { swap = "max", writeback = "1" as string | null } = {}) => {
    const at = join(cgroups, path);
    mkdirSync(at, { recursive: true });
    writeFileSync(join(at, "memory.swap.max"), `${swap}\n`);
    if (writeback !== null) writeFileSync(join(at, "memory.zswap.writeback"), `${writeback}\n`);
    return at;
  };
  const read = (path: string, file: string) => readFileSync(join(cgroups, path, file), "utf8").trim();
  /** The directory kubelet keeps the logs of the pod `uid` of `namespace` in. */
  const logs = (namespace: string, uid: string, pod = "a-pod") => mkdirSync(join(root, "var", "log", "pods", `${namespace}_${pod}_${uid.replaceAll("_", "-")}`), { recursive: true });
  return { root, cgroups, cgroup, read, logs, remove: () => rmSync(root, { recursive: true, force: true }) };
}

/**
 * A node's commands: `systemctl --version` saying `version`; `systemctl set-property --runtime <unit> <property>` writing the
 * unit's cgroup's file, wherever it is under `cgroups`, as systemd does, unless `refuses` says the property is refused. What
 * ran, each a line.
 */
function systemd(cgroups: string, { version = 257, refuses = (_property: string): boolean => false } = {}) {
  const ran: string[] = [];
  const find = (unit: string, under = cgroups): string | null => {
    for (const entry of readdirSync(under, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      if (entry.name === unit) return join(under, unit);
      const deeper = find(unit, join(under, entry.name));
      if (deeper) return deeper;
    }
    return null;
  };
  const host: HostCommands = {
    run: (command) =>
      Effect.sync(() => {
        ran.push(command.join(" "));
        if (command.join(" ") === "systemctl --version") return { exitCode: 0, stdout: `systemd ${version} (${version}.1-1)\n+PAM +AUDIT\n`, stderr: "" };
        const [, , , unit = "", property = ""] = command;
        if (refuses(property)) return { exitCode: 1, stdout: "", stderr: `Failed to set unit properties on ${unit}: Unknown assignment: ${property}` };
        const path = find(unit);
        if (path === null) return { exitCode: 1, stdout: "", stderr: `Unit ${unit} not found.` };
        if (property === "MemorySwapMax=0") writeFileSync(join(path, "memory.swap.max"), "0\n");
        if (property === "MemoryZSwapWriteback=no") writeFileSync(join(path, "memory.zswap.writeback"), "0\n");
        return { exitCode: 0, stdout: "", stderr: "" };
      }),
    inNetwork: () => Effect.die("not the swap's"),
  };
  return { host, ran: () => ran.splice(0) };
}

const sweepOnce = (root: string, host: HostCommands) =>
  Effect.runPromise(Effect.scoped(Effect.gen(function*() {
    const swapless = yield* makeSwapless({ nodeRoot: root, host, namespaces: NAMESPACES, sweeping: false });
    yield* swapless.sweep;
  })));

test("under systemd's driver, every pod's slice and its containers' scopes are limited off swap through systemd, as runtime settings of their units; a cgroup already off swap, or of no pod's, is left as it is", async () => {
  const at = node();
  try {
    at.cgroup("kubepods.slice");
    at.cgroup("kubepods.slice/kubepods-burstable.slice");
    at.cgroup("kubepods.slice/kubepods-besteffort.slice");
    const burstable = `kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${UID}.slice`;
    at.cgroup(burstable);
    at.cgroup(`${burstable}/cri-containerd-${"a".repeat(64)}.scope`);
    const guaranteed = "kubepods.slice/kubepods-pod1a2b3c4d_0000_1111_2222_333344445555.slice";
    at.cgroup(guaranteed, { swap: "0", writeback: "0" });
    at.cgroup("system.slice/k3s.service");
    at.logs("alasio-sessions", UID);
    at.logs("alasio", "1a2b3c4d_0000_1111_2222_333344445555");
    const { host, ran } = systemd(at.cgroups);
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), [
      "systemctl --version",
      `systemctl set-property --runtime kubepods-burstable-pod${UID}.slice MemorySwapMax=0`,
      `systemctl set-property --runtime kubepods-burstable-pod${UID}.slice MemoryZSwapWriteback=no`,
      `systemctl set-property --runtime cri-containerd-${"a".repeat(64)}.scope MemorySwapMax=0`,
      `systemctl set-property --runtime cri-containerd-${"a".repeat(64)}.scope MemoryZSwapWriteback=no`,
    ]);
    for (const path of [burstable, `${burstable}/cri-containerd-${"a".repeat(64)}.scope`]) {
      assert.deepEqual([at.read(path, "memory.swap.max"), at.read(path, "memory.zswap.writeback")], ["0", "0"]);
    }
    // The slices above the pods', and what is no pod's, as they were.
    assert.equal(at.read("kubepods.slice/kubepods-burstable.slice", "memory.swap.max"), "max");
    assert.equal(at.read("system.slice/k3s.service", "memory.swap.max"), "max");
    // Looked at again: nothing to do.
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), []);
  } finally {
    at.remove();
  }
});

test("a pod's cgroup changed back, as a daemon-reload of a systemd that kept no setting of it would, is limited again at the next sweep", async () => {
  const at = node();
  try {
    const pod = `kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod${UID}.slice`;
    at.cgroup(pod, { writeback: null });
    at.logs("alasio-sessions", UID);
    const { host, ran } = systemd(at.cgroups);
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), [`systemctl set-property --runtime kubepods-besteffort-pod${UID}.slice MemorySwapMax=0`]);
    writeFileSync(join(at.cgroups, pod, "memory.swap.max"), "max\n");
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), [`systemctl set-property --runtime kubepods-besteffort-pod${UID}.slice MemorySwapMax=0`]);
    assert.equal(at.read(pod, "memory.swap.max"), "0");
  } finally {
    at.remove();
  }
});

test("under a systemd before 256, which knows no MemoryZSwapWriteback and so never writes it, memory.zswap.writeback is written itself", async () => {
  const at = node();
  try {
    const pod = `kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${UID}.slice`;
    at.cgroup(pod);
    at.logs("alasio-host", UID);
    const { host, ran } = systemd(at.cgroups, { version: 255 });
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), ["systemctl --version", `systemctl set-property --runtime kubepods-burstable-pod${UID}.slice MemorySwapMax=0`]);
    assert.deepEqual([at.read(pod, "memory.swap.max"), at.read(pod, "memory.zswap.writeback")], ["0", "0"]);
  } finally {
    at.remove();
  }
});

test("a cgroup systemd does not limit is counted failed and warned of once, its value read back, and tried again at each sweep", async () => {
  const at = node();
  try {
    const pod = `kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${UID}.slice`;
    at.cgroup(pod, { writeback: null });
    at.logs("alasio", UID);
    const { host, ran } = systemd(at.cgroups, { refuses: (property) => property === "MemorySwapMax=0" });
    const logged: string[] = [];
    const logger = Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))]);
    await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      const swapless = yield* makeSwapless({ nodeRoot: at.root, host, namespaces: NAMESPACES, sweeping: false });
      yield* swapless.sweep;
      yield* swapless.sweep;
    })).pipe(Effect.provide(logger)));
    assert.equal(ran().length, 2);
    assert.deepEqual(logged.filter((line) => line.startsWith("could not keep")), [
      `could not keep kubepods-burstable-pod${UID}.slice, a pod's cgroup, off swap: its memory.swap.max is not 0 (Failed to set unit properties on kubepods-burstable-pod${UID}.slice: Unknown assignment: MemorySwapMax=0); tried again at each sweep`,
    ]);
    assert.equal(at.read(pod, "memory.swap.max"), "max");
  } finally {
    at.remove();
  }
});

test("under cgroupfs's driver, which no manager writes a pod's cgroup after, each pod's cgroup and its containers' have their files written, no command run", async () => {
  const at = node();
  try {
    const pod = `kubepods/burstable/pod${UID.replaceAll("_", "-")}`;
    at.cgroup(pod);
    at.cgroup(`${pod}/${"b".repeat(64)}`);
    at.cgroup("kubepods/besteffort");
    at.logs("alasio-branch-fix-sessions", UID);
    const { host, ran } = systemd(at.cgroups);
    assert.equal(await cgroupDriver(at.cgroups), "cgroupfs");
    assert.deepEqual((await podCgroups(at.cgroups, "cgroupfs")).map(({ unit, kind }) => [unit, kind]), [[`pod${UID.replaceAll("_", "-")}`, "pod"], ["b".repeat(64), "container"]]);
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), []);
    for (const path of [pod, `${pod}/${"b".repeat(64)}`]) assert.deepEqual([at.read(path, "memory.swap.max"), at.read(path, "memory.zswap.writeback")], ["0", "0"]);
  } finally {
    at.remove();
  }
});

test("a pod's cgroup is limited as kubelet makes it, not at the next sweep alone", async () => {
  const at = node();
  try {
    at.cgroup("kubepods.slice/kubepods-burstable.slice");
    at.cgroup("kubepods.slice/kubepods-besteffort.slice");
    mkdirSync(join(at.root, "var", "log", "pods"), { recursive: true });
    const { host } = systemd(at.cgroups);
    await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      yield* makeSwapless({ nodeRoot: at.root, host, namespaces: NAMESPACES, sweepMs: 10 * 60_000 });
      yield* Effect.sleep(200);
      const pod = at.cgroup(`kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${UID}.slice`, { writeback: null });
      // Its namespace known once kubelet makes its logs' directory, as it starts its sandbox, after its cgroup.
      yield* Effect.sleep(300);
      assert.equal(readFileSync(join(pod, "memory.swap.max"), "utf8").trim(), "max");
      at.logs("alasio-sessions", UID);
      const seen = Date.now();
      while (readFileSync(join(pod, "memory.swap.max"), "utf8").trim() !== "0") {
        assert.ok(Date.now() - seen < 5_000, "the pod's cgroup was not limited within 5 s of its making");
        yield* Effect.sleep(50);
      }
    })));
  } finally {
    at.remove();
  }
});

test("the pods of namespaces not alasio's, as another workload's on a node alasio shares, and those whose namespace is not known yet, are left as they are; a branch environment's are alasio's", async () => {
  const at = node();
  try {
    const pod = (uid: string) => `kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${uid}.slice`;
    const [other, unknown, branch] = ["1111", "2222", "3333"].map((each) => `${each}aaaa_0000_1111_2222_333344445555`) as [string, string, string];
    for (const uid of [other, unknown, branch]) at.cgroup(pod(uid), { writeback: null });
    at.logs("monitoring", other);
    at.logs("alasio-branch-fix", branch);
    assert.deepEqual([...(await podNamespaces(at.root)).entries()].sort(), [[other.replaceAll("_", "-"), "monitoring"], [branch.replaceAll("_", "-"), "alasio-branch-fix"]].sort());
    const { host, ran } = systemd(at.cgroups);
    await sweepOnce(at.root, host);
    assert.deepEqual(ran(), [`systemctl set-property --runtime kubepods-burstable-pod${branch}.slice MemorySwapMax=0`]);
    assert.deepEqual([other, unknown].map((uid) => at.read(pod(uid), "memory.swap.max")), ["max", "max"]);
  } finally {
    at.remove();
  }
});

test("a pod's cgroups a reclaim of its frozen sandbox holds open to swap are left be, its thaw closing them; the rest limited as ever", async () => {
  const at = node();
  try {
    const pod = `kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${UID}.slice`;
    at.cgroup(pod, { writeback: null });
    at.cgroup(`${pod}/cri-containerd-${"a".repeat(64)}.scope`, { writeback: null });
    at.logs("alasio-sessions", UID);
    const { host, ran } = systemd(at.cgroups);
    await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      const swapless = yield* makeSwapless({ nodeRoot: at.root, host, namespaces: NAMESPACES, sweeping: false, opened: async () => new Set([`kubepods-burstable-pod${UID}.slice`]) });
      yield* swapless.sweep;
    })));
    assert.deepEqual(ran(), [`systemctl set-property --runtime cri-containerd-${"a".repeat(64)}.scope MemorySwapMax=0`]);
    assert.equal(at.read(pod, "memory.swap.max"), "max");
  } finally {
    at.remove();
  }
});

test("a pod's cgroup a reclaim opens as the sweep runs, its record written after the sweep began, is left be: what is open is read again just before each cgroup is limited", async () => {
  const at = node();
  try {
    const pod = `kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${UID}.slice`;
    at.cgroup(pod, { writeback: null });
    at.logs("alasio-sessions", UID);
    const { host, ran } = systemd(at.cgroups);
    // Open to the sweep's first look none; then, as a reclaim records it and opens it, the pod's slice.
    let looks = 0;
    const opened = async () => (looks++ === 0 ? new Set<string>() : new Set([`kubepods-burstable-pod${UID}.slice`]));
    await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      const swapless = yield* makeSwapless({ nodeRoot: at.root, host, namespaces: NAMESPACES, sweeping: false, opened });
      yield* swapless.sweep;
    })));
    assert.deepEqual(ran(), []);
    assert.equal(at.read(pod, "memory.swap.max"), "max");
  } finally {
    at.remove();
  }
});

test("a device's major:minor is read from a stat's rdev as Linux packs it", () => {
  assert.equal(majorMinor((253 << 8) | 0), "253:0");
  assert.equal(majorMinor((8 << 8) | 17), "8:17");
  assert.equal(majorMinor(((259 & 0xfff) << 8) | (300 & 0xff) | ((300 & ~0xff) << 12)), "259:300");
});

test("systemd's version is read from the first line systemctl --version prints", () => {
  assert.equal(systemdVersion("systemd 257 (257.9-1~deb13u1)\n+PAM +AUDIT"), 257);
  assert.equal(systemdVersion("systemd 255 (255.4-1ubuntu8.6)\n"), 255);
  assert.equal(systemdVersion(""), null);
});
