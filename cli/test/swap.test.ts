/**
 * alasio's swap for frozen sessions (cli/src/cluster/swap.ts): its script's checks and start on
 * a machine of the test's, its commands fakes that say what they were given; its steps as root
 * on a fake machine; and how `alasio up` plans them.
 */
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";

import { NodeServices } from "@effect/platform-node";
import { Effect, Layer, Logger, Result } from "effect";

import { planSwap } from "../src/cluster/host.ts";
import { Machine } from "../src/cluster/machine.ts";
import { type NodeStep, performNodeStep, RemoveNode } from "../src/cluster/node.ts";
import { HIBERNATE_TARGETS, roomToRemove, SWAP_PATHS, SWAP_SCRIPT, swapDigest, swapFiles } from "../src/cluster/swap.ts";
import { SWAP_FILE, SWAP_UUID, swapScript } from "../src/cluster/swap-script.ts";
import { SWAP_UUID as AGENT_SWAP_UUID } from "../../src/node-agent/reclaim.ts";
import { installConfigOf } from "../src/config.ts";
import { FakeMachine } from "./support/fake-machine.ts";

/**
 * A machine for the script: its /sys, /proc and /var/lib under a directory of the test's, on a disk, not memory (the script
 * reads its filesystem's type), and its commands fakes, each saying what it was given, a line each, in `ran`, and dmsetup
 * what it read on its standard input in `table`; as a kernel 6.12 with zswap on, systemd 257, no swap on and room to spare.
 */
function scriptMachine(t: TestContext) {
  const base = join(homedir(), ".cache", "alasio-test");
  mkdirSync(base, { recursive: true });
  const root = mkdtempSync(join(base, "swap-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const bin = join(root, "bin");
  const fake = join(root, "fake");
  mkdirSync(bin);
  mkdirSync(fake);
  const write = (path: string, content: string) => {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), content);
  };
  write("/sys/module/zswap/parameters/enabled", "Y\n");
  // The host's slices as their drop-ins make them, the rest as the kernel does.
  for (const [slice, swap] of [["system.slice", "0"], ["user.slice", "0"], ["init.scope", "max"], ["kubepods.slice", "max"]] as const) {
    write(`/sys/fs/cgroup/${slice}/memory.swap.max`, `${swap}\n`);
  }
  write("/proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n");
  write("/proc/cmdline", "BOOT_IMAGE=/vmlinuz root=/dev/vda4 ro quiet\n");
  write("/sys/kernel/kexec_crash_loaded", "0\n");
  write("/sys/block/loop7/loop/dio", "1\n");
  mkdirSync(join(root, "var", "lib"), { recursive: true });
  const fakes: Record<string, string> = {
    // systemd: set-property writes the controls it is given, as systemd realises a unit's cgroup.
    systemctl: `case "$1" in
  set-property) shift 2; unit=$1; shift
    for p in "$@"; do case "$p" in
      MemorySwapMax=0) echo 0 > "${root}/sys/fs/cgroup/$unit/memory.swap.max" ;;
    esac; done ;;
esac`,
    modprobe: `[ ! -e ${fake}/no-modules ]`,
    dmsetup: `case "$1" in
  info) [ -e ${fake}/mapped ] || exit 1; case "$*" in *uuid*) echo " $(cat ${fake}/uuid 2>/dev/null || echo CRYPT-PLAIN-alasio-swap)" ;; *) echo " 253:0" ;; esac ;;
  table) echo "0 4194304 crypt aes-xts-plain64 $(cat ${fake}/shown-key 2>/dev/null || printf '0%.0s' $(seq 128)) 0 7:0 0" ;;
  create) cat > ${fake}/table; touch ${fake}/mapped ;;
  # As a mapping udev still probes after the swap's close: busy until udev has settled, unless retried.
  remove) if [ -e ${fake}/settled ] || [ "$2" = --retry ]; then rm -f ${fake}/mapped; else echo "device-mapper: remove ioctl on $2  failed: Device or resource busy" >&2; exit 1; fi ;;
esac`,
    udevadm: `[ "$1" != settle ] || touch ${fake}/settled`,
    losetup: `case "$1" in
  -j) [ -e ${fake}/looped ] && echo "/dev/loop7: []: (${root}${SWAP_FILE})" || true ;;
  --find) touch ${fake}/looped; echo /dev/loop7 ;;
  -d) rm -f ${fake}/looped ;;
esac`,
    mkswap: "true",
    // As /proc/swaps names the mapping, its dm device; a block device of 253:0 (fd:0), as stat says it.
    swapon: `echo "/dev/dm-0 partition 2097148 0 -2" >> "${root}/proc/swaps"; echo "fd 0" > ${fake}/block-dm-0`,
    swapoff: "true",
    fallocate: `: > "$3"`,
    // Of a filesystem, its type and room as the test says; of a block device the test made, its type and major:minor; anything
    // else, as stat says.
    stat: `if [ "$1" = -f ]; then case "$3" in
  %T) cat ${fake}/fs-type 2>/dev/null || echo ext2/ext3 ;;
  *) echo "$(cat ${fake}/free-blocks 2>/dev/null || echo 100000000) * 4096" ;;
esac; elif [ "$1" = -L ] && [ -e "${fake}/block-$(basename "$4")" ]; then read -r major minor < "${fake}/block-$(basename "$4")"; case "$3" in
  %F) echo "block special file" ;;
  %t) echo "$major" ;;
  %T) echo "$minor" ;;
esac; else exec /usr/bin/stat "$@"; fi`,
  };
  for (const [name, body] of Object.entries(fakes)) {
    writeFileSync(join(bin, name), `#!/bin/bash\necho "${name} $*" >> ${fake}/ran\n${body}\n`);
    chmodSync(join(bin, name), 0o755);
  }
  const script = join(root, "alasio-swap");
  writeFileSync(script, swapScript(), { mode: 0o755 });
  const run = (verb: string) => {
    const ran = spawnSync("bash", [script, verb], { encoding: "utf8", env: { PATH: `${bin}:/usr/bin:/bin`, ALASIO_SWAP_ROOT: root } });
    return { code: ran.status, stdout: ran.stdout, stderr: ran.stderr };
  };
  const ran = () => (existsSync(join(fake, "ran")) ? readFileSync(join(fake, "ran"), "utf8").trim().split("\n") : []);
  const set = (name: string, value = "") => writeFileSync(join(fake, name), value);
  const read = (path: string) => readFileSync(join(root, path), "utf8").trim();
  return { root, run, ran, set, write, read, table: () => readFileSync(join(fake, "table"), "utf8") };
}

test("the mapping the script makes is the one the node agent takes for alasio's swap, by its uuid", () => {
  assert.equal(SWAP_UUID, AGENT_SWAP_UUID);
});

test("the script's check refuses, saying why and changing nothing, a kernel whose cgroups do not limit swap, a missing module, another swap, a crash kernel, a filesystem not ext4 or xfs, or too little room; and passes a machine that has all it needs", (t) => {
  const refusals: [string, (at: ReturnType<typeof scriptMachine>) => void, RegExp][] = [
    ["no swap limit", (at) => rmSync(join(at.root, "sys/fs/cgroup/system.slice/memory.swap.max")), /^the kernel's cgroups have no memory\.swap\.max$/u],
    ["no modules", (at) => at.set("no-modules"), /^the kernel cannot load loop and dm_crypt$/u],
    ["a swap file", (at) => at.write("/proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n/swap.img\tfile\t4194300\t0\t-2\n"), /^another swap is active/u],
    ["crashkernel", (at) => at.write("/proc/cmdline", "BOOT_IMAGE=/vmlinuz crashkernel=256M ro\n"), /^a crash kernel is set/u],
    ["kdump", (at) => at.write("/sys/kernel/kexec_crash_loaded", "1\n"), /^a crash kernel is set/u],
    ["tmpfs", (at) => at.set("fs-type", "tmpfs"), / is on tmpfs, not ext4 or xfs/u],
    ["btrfs", (at) => at.set("fs-type", "btrfs"), / is on btrfs, not ext4 or xfs/u],
    ["no room", (at) => at.set("free-blocks", "1000"), / has 4096000 bytes free, less than the device's 8589934592 and 10737418240 beside it$/u],
  ];
  for (const [what, make, said] of refusals) {
    const at = scriptMachine(t);
    make(at);
    const checked = at.run("check");
    assert.equal(checked.code, 1, `${what}: ${checked.stdout}${checked.stderr}`);
    assert.match(checked.stdout.trim(), said, what);
    assert.ok(!existsSync(join(at.root, "var/lib/alasio")), `${what}: the check made the swap's directory`);
    assert.ok(!at.ran().some((line) => /^(dmsetup create|losetup --find|fallocate|swapon|mkswap)/u.test(line)), `${what}: ${at.ran().join("\n")}`);
  }
  const at = scriptMachine(t);
  const passed = at.run("check");
  assert.equal(passed.code, 0, passed.stdout + passed.stderr);
  // Its own swap, on already, matched by its mapping's major:minor, is no other; another device's is.
  const on = scriptMachine(t);
  on.set("mapped");
  on.write("/proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n/dev/dm-0\tpartition\t2097148\t0\t-2\n");
  on.write("/dev/dm-0", "");
  on.set("block-dm-0", "fd 0");
  assert.equal(on.run("check").code, 0);
  on.set("block-dm-0", "fd 1");
  assert.match(on.run("check").stdout, /^another swap is active/u);
});

test("the script's start turns zswap off and init.scope off swap, then makes the device over a loop by direct I/O under a key given on dmsetup's standard input alone, and turns the swap on last", (t) => {
  const at = scriptMachine(t);
  const started = at.run("start");
  assert.equal(started.code, 0, started.stdout + started.stderr);
  assert.equal(at.read("/sys/module/zswap/parameters/enabled"), "N");
  assert.equal(at.read("/sys/fs/cgroup/init.scope/memory.swap.max"), "0");
  const ran = at.ran();
  const index = (pattern: RegExp) => ran.findIndex((line) => pattern.test(line));
  const init = index(/^systemctl set-property --runtime init\.scope MemorySwapMax=0$/u);
  assert.ok(init >= 0 && index(/^losetup --find --show --direct-io=on --nooverlap /u) > init, ran.join("\n"));
  assert.ok(index(/^dmsetup create alasio-swap --uuid CRYPT-PLAIN-alasio-swap$/u) > index(/^losetup --find/u), ran.join("\n"));
  assert.ok(index(/^swapon --priority -2 \/dev\/mapper\/alasio-swap$/u) === ran.length - 1 || index(/^swapon/u) > index(/^mkswap/u), ran.join("\n"));
  // The table on dmsetup's standard input, its key of 64 random bytes in hex; no command was given it as an argument.
  const table = /^0 (\d+) crypt aes-xts-plain64 ([0-9a-f]{128}) 0 \/dev\/loop7 0\n$/u.exec(at.table());
  assert.ok(table, at.table());
  assert.ok(!ran.some((line) => line.includes(table[2] ?? "-")), "the key was given to a command as an argument");
  // Run again, as it is at the next boot of a machine whose device is up: nothing made again.
  const again = at.run("start");
  assert.equal(again.code, 0, again.stdout + again.stderr);
  assert.equal(at.ran().filter((line) => /^(dmsetup create|swapon)/u.test(line)).length, 2, at.ran().join("\n"));
});

test("a start cut short once its mapping was made, before its swap was made or turned on, is carried through by the next: its swap made on the mapping and turned on, no mapping made again", (t) => {
  const at = scriptMachine(t);
  at.set("mapped");
  at.set("looped");
  const started = at.run("start");
  assert.equal(started.code, 0, started.stdout + started.stderr);
  const ran = at.ran();
  assert.ok(!ran.some((line) => line.startsWith("dmsetup create")), ran.join("\n"));
  const made = ran.indexOf("mkswap /dev/mapper/alasio-swap");
  assert.ok(made >= 0 && ran.indexOf("swapon --priority -2 /dev/mapper/alasio-swap") > made, ran.join("\n"));
});

test("the script's verify, the gate once the swap is on, passes as it started it, and refuses, saying which, where zswap is on, the key shows, the mapping is not alasio's, its loop does no direct I/O, or a slice of the host's may swap after a daemon-reload", (t) => {
  const on = () => {
    const at = scriptMachine(t);
    assert.equal(at.run("start").code, 0);
    return at;
  };
  const passing = on();
  const verified = passing.run("verify");
  assert.equal(verified.code, 0, verified.stdout + verified.stderr);
  assert.ok(passing.ran().includes("systemctl daemon-reload"), passing.ran().join("\n"));
  const refusals: [string, (at: ReturnType<typeof scriptMachine>) => void, RegExp][] = [
    ["zswap on", (at) => at.write("/sys/module/zswap/parameters/enabled", "Y\n"), /^zswap is on$/u],
    ["key shown", (at) => at.set("shown-key", "ab".repeat(64)), /shows its key$/u],
    ["not alasio's", (at) => at.set("uuid", "LVM-other"), /is not alasio's encrypted one$/u],
    ["buffered", (at) => at.write("/sys/block/loop7/loop/dio", "0\n"), /^alasio's swap is over no loop device of direct I\/O$/u],
    ["host swaps", (at) => at.write("/sys/fs/cgroup/user.slice/memory.swap.max", "max\n"), /^user\.slice\/memory\.swap\.max is not 0 after a daemon-reload$/u],
  ];
  for (const [what, make, said] of refusals) {
    const at = on();
    make(at);
    const refused = at.run("verify");
    assert.equal(refused.code, 1, what);
    assert.match(refused.stdout.trim(), said, what);
  }
});

test("a swap turned on whose gate does not hold is turned off and removed again at once, its files, masks and stamp with it, saying why", async (t) => {
  const { machine, perform } = rig(t);
  machine.swapVerify = { exitCode: 1, stdout: "user.slice/memory.swap.max is not 0 after a daemon-reload\n" };
  assert.equal(await perform({ _tag: "ConfigureSwap" }), "alasio's swap for frozen sessions was turned on, but its checks did not hold, so it was turned off and removed again: user.slice/memory.swap.max is not 0 after a daemon-reload");
  for (const path of SWAP_PATHS) assert.ok(!machine.has(path), path);
  assert.deepEqual([...machine.masked], []);
  assert.equal(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}").swap, undefined);
  assert.notEqual(machine.swap.active, "active");
});

test("the script's stop turns the swap off, removes its mapping once udev has settled from the swap's close, and while it is busy, then lets its loop go", (t) => {
  const at = scriptMachine(t);
  assert.equal(at.run("start").code, 0);
  const stopped = at.run("stop");
  assert.equal(stopped.code, 0, stopped.stdout + stopped.stderr);
  const ran = at.ran();
  const index = (pattern: RegExp) => ran.findIndex((line) => pattern.test(line));
  assert.ok(index(/^swapoff \/dev\/mapper\/alasio-swap$/u) >= 0, ran.join("\n"));
  assert.ok(index(/^udevadm settle/u) > index(/^swapoff/u), ran.join("\n"));
  assert.ok(index(/^dmsetup remove --retry alasio-swap$/u) > index(/^udevadm settle/u), ran.join("\n"));
  assert.ok(index(/^losetup -d \/dev\/loop7$/u) > index(/^dmsetup remove/u), ran.join("\n"));
});

test("a loop without direct I/O is let go, and the script's start refused", (t) => {
  const buffered = scriptMachine(t);
  buffered.write("/sys/block/loop7/loop/dio", "0\n");
  const refused = buffered.run("start");
  assert.equal(refused.code, 1);
  assert.match(refused.stdout, /the loop device over .* does not do direct I\/O/u);
  assert.ok(buffered.ran().includes("losetup -d /dev/loop7"));
  assert.ok(!buffered.ran().some((line) => /^(dmsetup create|swapon)/u.test(line)));
});

/** A fake machine, and a way to do a step on it as root. */
function rig(t: TestContext) {
  const directory = mkdtempSync(join(homedir(), ".cache", "alasio-test", "swap-node-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const machine = new FakeMachine(join(directory, "machine"));
  machine.write("/proc/meminfo", "MemTotal:       16000000 kB\nMemAvailable:    8000000 kB\nSwapTotal:       8388604 kB\nSwapFree:        8000000 kB\n");
  const perform = (step: NodeStep) =>
    Effect.runPromise(
      performNodeStep(step).pipe(
        Effect.match({ onFailure: (error) => error.message, onSuccess: () => null }),
        Effect.provide(Layer.mergeAll(Layer.succeed(Machine, { platform: "linux", arch: "x64", root: machine.root }), machine.layer, NodeServices.layer)),
        Effect.provide(Logger.layer([])),
      ),
    );
  return { machine, perform };
}

test("configuring the swap is refused, nothing written, as its check refuses; else its files written, the hibernate targets masked but those masked already, the service enabled and started, and the stamp records what it masked", async (t) => {
  const { machine, perform } = rig(t);
  machine.swapCheck = { exitCode: 1, stdout: "another swap is active (/proc/swaps), which sessions' memory could be written to in the clear: turn it off first\n" };
  assert.equal(await perform({ _tag: "ConfigureSwap" }), "alasio's swap for frozen sessions was not turned on, nothing changed: another swap is active (/proc/swaps), which sessions' memory could be written to in the clear: turn it off first");
  for (const path of SWAP_PATHS) assert.ok(!machine.has(path), path);
  assert.deepEqual(machine.commands().filter((line) => !line.startsWith("bash ") && line !== "systemctl --version"), []);

  machine.swapCheck = { exitCode: 0, stdout: "" };
  machine.masked.add("hibernate.target");
  machine.ran.length = 0;
  assert.equal(await perform({ _tag: "ConfigureSwap" }), null);
  for (const [path, content] of swapFiles()) assert.equal(machine.read(path), content, path);
  assert.match(machine.read(SWAP_SCRIPT) ?? "", /^#!\/bin\/bash\n/u);
  assert.deepEqual(machine.commands().filter((line) => line.startsWith("systemctl ") && !/^systemctl (--version|is-enabled)/u.test(line)), [
    "systemctl mask hybrid-sleep.target suspend-then-hibernate.target",
    "systemctl daemon-reload",
    "systemctl enable alasio-swap.service",
    "systemctl start alasio-swap.service",
  ]);
  assert.deepEqual(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}").swap, { digest: swapDigest(), masked: ["hybrid-sleep.target", "suspend-then-hibernate.target"] });
  assert.equal(machine.swap.active, "active");
});

test("a swap whose service does not start leaves a stamp recording what it masked: turned off after, nothing of it is left, no file and no mask; turned on again after, the stamp still records the masks it made, which its removal then unmasks", async (t) => {
  const refusing = (machine: FakeMachine) => (ran: { command: string; args: readonly string[] }) =>
    ran.command === "systemctl" && ran.args[0] === "start" && ran.args[1] === "alasio-swap.service" ? "Job for alasio-swap.service failed: the loop device does not do direct I/O" : machine.act(ran as never);
  const stampOf = (machine: FakeMachine) => JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}");
  const ALL = ["hibernate.target", "hybrid-sleep.target", "suspend-then-hibernate.target"];
  // Then turned off.
  const off = rig(t);
  off.machine.onRun = refusing(off.machine);
  assert.match(await off.perform({ _tag: "ConfigureSwap" }) ?? "", /failed/u);
  assert.deepEqual(stampOf(off.machine).swap, { digest: swapDigest(), masked: ALL });
  off.machine.onRun = (ran) => off.machine.act(ran);
  const removal = planSwap({ reclaim: false, stamp: stampOf(off.machine), digest: swapDigest(), unit: off.machine.swap });
  assert.deepEqual(removal, [{ _tag: "RemoveSwap", force: false }]);
  for (const step of removal) assert.equal(await off.perform(step), null);
  for (const path of SWAP_PATHS) assert.ok(!off.machine.has(path), path);
  assert.deepEqual([...off.machine.masked], []);
  assert.equal(stampOf(off.machine).swap, undefined);
  // Then turned on again: its masks still its own.
  const on = rig(t);
  on.machine.onRun = refusing(on.machine);
  assert.match(await on.perform({ _tag: "ConfigureSwap" }) ?? "", /failed/u);
  on.machine.onRun = (ran) => on.machine.act(ran);
  assert.equal(await on.perform({ _tag: "ConfigureSwap" }), null);
  assert.deepEqual(stampOf(on.machine).swap, { digest: swapDigest(), masked: ALL });
  assert.equal(await on.perform({ _tag: "RemoveSwap", force: false }), null);
  assert.deepEqual([...on.machine.masked], []);
});

test("removing the swap is refused, nothing removed, where its pages would not fit back in memory; else it is turned off by its script first, its files and drop-ins removed, the targets it masked alone unmasked, and the stamp forgets it; RemoveNode removes it first whatever the room", async (t) => {
  const { machine, perform } = rig(t);
  machine.masked.add("hibernate.target");
  assert.equal(await perform({ _tag: "ConfigureSwap" }), null);
  machine.write("/proc/meminfo", "MemAvailable:    2000000 kB\nSwapTotal:       8388604 kB\nSwapFree:        7588604 kB\n");
  machine.ran.length = 0;
  const refused = await perform({ _tag: "RemoveSwap", force: false });
  assert.match(refused ?? "", /^alasio's swap holds 781 MiB of frozen sessions, and only 0 MiB is available/u);
  assert.deepEqual(machine.commands(), []);
  assert.ok(machine.has(SWAP_SCRIPT));

  machine.write("/proc/meminfo", "MemAvailable:    8000000 kB\nSwapTotal:       8388604 kB\nSwapFree:        7588604 kB\n");
  assert.equal(await perform({ _tag: "RemoveSwap", force: false }), null);
  assert.equal(machine.commands()[0], `bash ${SWAP_SCRIPT} stop`);
  for (const path of SWAP_PATHS) assert.ok(!machine.has(path), path);
  for (const directory of ["system.slice.d", "user.slice.d"]) assert.ok(!machine.has(`/etc/systemd/system/${directory}`), directory);
  assert.deepEqual([...machine.masked], ["hibernate.target"]);
  assert.equal(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}").swap, undefined);

  // RemoveNode, its swap on and no room: removed first, as every pod stops with k3s.
  const node = rig(t);
  assert.equal(await node.perform({ _tag: "ConfigureSwap" }), null);
  node.machine.write("/proc/meminfo", "MemAvailable:    100000 kB\nSwapTotal:       8388604 kB\nSwapFree:        7588604 kB\n");
  node.machine.ran.length = 0;
  assert.equal(await node.perform(RemoveNode.make({ swap: true })), null);
  assert.equal(node.machine.commands()[0], `bash ${SWAP_SCRIPT} stop`);
  for (const path of SWAP_PATHS) assert.ok(!node.machine.has(path), path);
  assert.deepEqual([...node.machine.masked], []);
});

test("alasio up configures the swap where reclaims are on and it is not there or not on, removes it first where what it is made of changed, never restarting it, and removes it where reclaims are off", () => {
  const digest = swapDigest();
  const active = { loaded: true, active: "active", enabled: true };
  const stamp = { swap: { digest, masked: [] } };
  assert.deepEqual(planSwap({ reclaim: false, stamp: null, digest, unit: { loaded: false, active: "inactive", enabled: false } }), []);
  // Its service there with no stamp, as one whose stamp went: removed all the same.
  assert.deepEqual(planSwap({ reclaim: false, stamp: null, digest, unit: active }), [{ _tag: "RemoveSwap", force: false }]);
  assert.deepEqual(planSwap({ reclaim: false, stamp, digest, unit: active }), [{ _tag: "RemoveSwap", force: false }]);
  assert.deepEqual(planSwap({ reclaim: true, stamp: null, digest, unit: active }), [{ _tag: "ConfigureSwap" }]);
  assert.deepEqual(planSwap({ reclaim: true, stamp, digest, unit: active }), []);
  assert.deepEqual(planSwap({ reclaim: true, stamp, digest, unit: { ...active, active: "failed" } }), [{ _tag: "ConfigureSwap" }]);
  assert.deepEqual(planSwap({ reclaim: true, stamp: { swap: { digest: "before", masked: [] } }, digest, unit: active }), [{ _tag: "RemoveSwap", force: false }, { _tag: "ConfigureSwap" }]);
});

test("the room to remove the swap is what its pages take back in memory, against what is available beside kubelet's eviction threshold and a margin", () => {
  assert.deepEqual(roomToRemove("MemAvailable:    4194304 kB\nSwapTotal:     8388604 kB\nSwapFree:     8081404 kB\n"), { fits: true, needBytes: 300 * 1024 ** 2, availableBytes: 2048 * 1024 ** 2 });
  assert.equal(roomToRemove("MemAvailable:    2097152 kB\nSwapTotal:     8388604 kB\nSwapFree:     7340028 kB\n").fits, false);
  assert.ok(HIBERNATE_TARGETS.length === 3);
});

test("sessions.reclaim is refused but where idle sessions are frozen, on a machine alasio installs k3s on itself, whose swap it sets up", () => {
  const of = (sessions: Record<string, unknown>, target: "host" | "docker" | "kubeconfig") => {
    const config = installConfigOf({ sessions }, { claude: false, target });
    return Result.isSuccess(config) ? config.success.sessions.reclaim : config.failure;
  };
  assert.equal(of({}, "host"), false);
  assert.equal(of({ freeze: true, reclaim: true }, "host"), true);
  assert.equal(of({ reclaim: true }, "host"), "install.sessions.reclaim must be false unless sessions.freeze is true: only a frozen session is reclaimed");
  for (const target of ["docker", "kubeconfig"] as const) {
    assert.equal(of({ freeze: true, reclaim: true }, target), "install.sessions.reclaim must be false unless alasio installs k3s on this machine (the host target), whose swap it sets up as root");
  }
});

test("at each boot the service runs before k3s, its modules loaded and the disks mounted first, under a key of its own each time, nothing kept of it: no crypttab, fstab or resume entry, and no stop that would pull the pages back", (t) => {
  const [unit = ""] = [...swapFiles()].filter(([path]) => path.endsWith("alasio-swap.service")).map(([, content]) => content);
  for (const line of ["After=local-fs.target systemd-modules-load.service", "Before=k3s.service", "WantedBy=multi-user.target", "TimeoutStopSec=10", `ExecStart=${SWAP_SCRIPT} start`]) assert.ok(unit.split("\n").includes(line), line);
  assert.ok(!/^ExecStop/mu.test(unit), unit);
  for (const path of SWAP_PATHS) assert.ok(!/^\/etc\/(crypttab|fstab)|resume/u.test(path), path);
  for (const [, content] of swapFiles()) assert.doesNotMatch(content, /resume=|crypttab/u);
  // Two boots: a mapping made anew each, under keys that differ.
  const at = scriptMachine(t);
  assert.equal(at.run("start").code, 0);
  const first = at.table();
  // The machine boots again: no mapping, no loop, no swap on.
  rmSync(join(at.root, "fake", "mapped"));
  rmSync(join(at.root, "fake", "looped"));
  at.write("/proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n");
  assert.equal(at.run("start").code, 0);
  const key = (table: string) => table.split(" ")[4];
  assert.notEqual(key(at.table()), key(first));
});
