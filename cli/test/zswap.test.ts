/**
 * alasio's swap for frozen sessions (cli/src/cluster/zswap.ts): its script's checks and start on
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

import { planZswap } from "../src/cluster/host.ts";
import { Machine } from "../src/cluster/machine.ts";
import { type NodeStep, performNodeStep, RemoveNode } from "../src/cluster/node.ts";
import { HIBERNATE_TARGETS, roomToRemove, ZSWAP_PATHS, ZSWAP_SCRIPT, zswapDigest, zswapFiles } from "../src/cluster/zswap.ts";
import { SWAP_FILE, SWAP_UUID, zswapScript } from "../src/cluster/zswap-script.ts";
import { SWAP_UUID as AGENT_SWAP_UUID } from "../../src/node-agent/reclaim.ts";
import { installConfigOf } from "../src/config.ts";
import { FakeMachine } from "./support/fake-machine.ts";

/**
 * A machine for the script: its /sys, /proc and /var/lib under a directory of the test's, on a disk, not memory (the script
 * reads its filesystem's type), and its commands fakes, each saying what it was given, a line each, in `ran`, and dmsetup
 * what it read on its standard input in `table`; as a kernel 6.12 with zswap, systemd 257, no swap on and room to spare.
 */
function scriptMachine(t: TestContext) {
  const base = join(homedir(), ".cache", "alasio-test");
  mkdirSync(base, { recursive: true });
  const root = mkdtempSync(join(base, "zswap-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const bin = join(root, "bin");
  const fake = join(root, "fake");
  mkdirSync(bin);
  mkdirSync(fake);
  const write = (path: string, content: string) => {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), content);
  };
  for (const [name, value] of Object.entries({ enabled: "N", compressor: "lzo", zpool: "zsmalloc", max_pool_percent: "20", shrinker_enabled: "N" })) {
    write(`/sys/module/zswap/parameters/${name}`, `${value}\n`);
  }
  // The host's slices as their drop-ins make them, the rest as the kernel does.
  for (const [slice, swap, writeback] of [["system.slice", "0", "0"], ["user.slice", "0", "0"], ["init.scope", "max", "1"], ["kubepods.slice", "max", "1"]] as const) {
    write(`/sys/fs/cgroup/${slice}/memory.zswap.writeback`, `${writeback}\n`);
    write(`/sys/fs/cgroup/${slice}/memory.swap.max`, `${swap}\n`);
  }
  write("/proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n");
  write("/proc/cmdline", "BOOT_IMAGE=/vmlinuz root=/dev/vda4 ro quiet\n");
  write("/sys/kernel/kexec_crash_loaded", "0\n");
  write("/sys/block/loop7/loop/dio", "1\n");
  mkdirSync(join(root, "var", "lib"), { recursive: true });
  const fakes: Record<string, string> = {
    // A cgroup made reads its zswap writeback as the kernel makes it: 1, of a kernel whose writeback holds of the hierarchy,
    // unless the test says the kernel takes its parent's.
    mkdir: `case "$1" in
  ${root}/sys/fs/cgroup/*) /bin/mkdir "$1" && if [ -e ${fake}/inherits ] || { [ -e ${fake}/inherits-kubepods ] && [[ "$1" == */kubepods.slice/* ]]; }; then cat "$(dirname "$1")/memory.zswap.writeback" > "$1/memory.zswap.writeback"; else echo 1 > "$1/memory.zswap.writeback"; fi; [ -e ${fake}/no-memory ] && rm "$1/memory.zswap.writeback" || true ;;
  *) exec /bin/mkdir "$@" ;;
esac`,
    rmdir: `case "$1" in
  ${root}/sys/fs/cgroup/*) rm -rf "$1" ;;
  *) exec /bin/rmdir "$@" ;;
esac`,
    // systemd: its version; set-property writes the controls it is given, as systemd realises a unit's cgroup.
    systemctl: `case "$1" in
  --version) echo "systemd $(cat ${fake}/systemd 2>/dev/null || echo 257) (257.9-1)"; echo "+PAM" ;;
  set-property) shift 2; unit=$1; shift
    for p in "$@"; do case "$p" in
      MemorySwapMax=0) echo 0 > "${root}/sys/fs/cgroup/$unit/memory.swap.max" ;;
      MemoryZSwapWriteback=no) echo 0 > "${root}/sys/fs/cgroup/$unit/memory.zswap.writeback" ;;
    esac; done ;;
  start) [ "$2" != kubepods.slice ] || [ -e ${fake}/systemd-old ] || [ -e ${fake}/drop-in-not-taken ] || echo 0 > "${root}/sys/fs/cgroup/kubepods.slice/memory.zswap.writeback" ;;
esac`,
    modprobe: `[ ! -e ${fake}/no-modules ] && { [ "$1" != zsmalloc ] || [ ! -e ${fake}/no-zsmalloc ]; }`,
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
  const script = join(root, "alasio-zswap");
  writeFileSync(script, zswapScript(), { mode: 0o755 });
  const run = (verb: string) => {
    const ran = spawnSync("bash", [script, verb], { encoding: "utf8", env: { PATH: `${bin}:/usr/bin:/bin`, ALASIO_ZSWAP_ROOT: root } });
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

test("the script's check refuses, saying why and changing nothing, a kernel whose writeback is not of the hierarchy, as a throwaway cgroup made under one at 0 reads 0, no zswap, a missing tool or module, another swap, a crash kernel, a filesystem not ext4 or xfs, or too little room; and passes a machine that has all it needs", (t) => {
  const refusals: [string, (at: ReturnType<typeof scriptMachine>) => void, RegExp][] = [
    ["per cgroup", (at) => at.set("inherits"), /^a cgroup made under alasio-zswap-check, whose zswap writeback is 0, reads 0, not 1: the kernel keeps writeback of each cgroup alone/u],
    ["no memory controller", (at) => at.set("no-memory"), /^a cgroup made under alasio-zswap-check, whose zswap writeback is 0, reads none, not 1/u],
    ["no zswap", (at) => rmSync(join(at.root, "sys/module/zswap/parameters/enabled")), /^the kernel has no zswap/u],
    ["no writeback", (at) => rmSync(join(at.root, "sys/fs/cgroup/system.slice/memory.zswap.writeback")), /^the kernel's cgroups have no memory\.zswap\.writeback$/u],
    ["no modules", (at) => at.set("no-modules"), /^the kernel cannot load loop, dm_crypt and lz4$/u],
    ["no zsmalloc", (at) => {
      at.write("/sys/module/zswap/parameters/zpool", "zbud\n");
      at.set("no-zsmalloc");
    }, /^the kernel has no zsmalloc, which zswap is to keep its pool in$/u],
    ["a swap file", (at) => at.write("/proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n/swap.img\tfile\t4194300\t0\t-2\n"), /^another swap is active/u],
    ["crashkernel", (at) => at.write("/proc/cmdline", "BOOT_IMAGE=/vmlinuz crashkernel=256M ro\n"), /^a crash kernel is set/u],
    ["kdump", (at) => at.write("/sys/kernel/kexec_crash_loaded", "1\n"), /^a crash kernel is set/u],
    ["tmpfs", (at) => at.set("fs-type", "tmpfs"), / is on tmpfs, not ext4 or xfs/u],
    ["btrfs", (at) => at.set("fs-type", "btrfs"), / is on btrfs, not ext4 or xfs/u],
    ["no room", (at) => at.set("free-blocks", "1000"), / has 4096000 bytes free, less than the device's 2147483648 and 10737418240 beside it$/u],
  ];
  for (const [what, make, said] of refusals) {
    const at = scriptMachine(t);
    make(at);
    const checked = at.run("check");
    assert.equal(checked.code, 1, `${what}: ${checked.stdout}${checked.stderr}`);
    assert.match(checked.stdout.trim(), said, what);
    assert.ok(!existsSync(join(at.root, "var/lib/alasio")), `${what}: the check made the swap's directory`);
    assert.ok(!existsSync(join(at.root, "sys/fs/cgroup/alasio-zswap-check")), `${what}: the check left its throwaway cgroup`);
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

test("the script's start sets zswap, then the writeback guard on the pods' and host's slices, then the device over a loop by direct I/O under a key given on dmsetup's standard input alone, and turns the swap on last", (t) => {
  const at = scriptMachine(t);
  const started = at.run("start");
  assert.equal(started.code, 0, started.stdout + started.stderr);
  assert.deepEqual(["enabled", "compressor", "max_pool_percent", "shrinker_enabled"].map((name) => at.read(`/sys/module/zswap/parameters/${name}`)), ["Y", "lz4", "20", "N"]);
  for (const control of ["kubepods.slice/memory.zswap.writeback", "system.slice/memory.zswap.writeback", "user.slice/memory.zswap.writeback", "init.scope/memory.zswap.writeback", "init.scope/memory.swap.max"]) {
    assert.equal(at.read(`/sys/fs/cgroup/${control}`), "0", control);
  }
  const ran = at.ran();
  const index = (pattern: RegExp) => ran.findIndex((line) => pattern.test(line));
  assert.ok(index(/^systemctl start kubepods\.slice$/u) >= 0, ran.join("\n"));
  assert.ok(index(/^systemctl set-property --runtime init\.scope MemorySwapMax=0 MemoryZSwapWriteback=no$/u) >= 0, ran.join("\n"));
  assert.ok(index(/^losetup --find --show --direct-io=on --nooverlap /u) > index(/^systemctl start kubepods\.slice$/u));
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

test("the script's start refuses, turning no swap on and mapping nothing, where kubepods.slice's writeback does not read 0 once systemd has started it, as where its drop-in was not taken", (t) => {
  const at = scriptMachine(t);
  at.set("drop-in-not-taken");
  const started = at.run("start");
  assert.equal(started.code, 1, started.stdout + started.stderr);
  assert.match(started.stdout, /kubepods\.slice\/memory\.zswap\.writeback is not 0/u);
  assert.ok(!at.ran().some((line) => /^(losetup --find|dmsetup create|mkswap|swapon)/u.test(line)), at.ran().join("\n"));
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

test("the script's verify, the gate once the swap is on, passes where the runbook's host checks hold, and refuses, saying which, where zswap is off, the key shows, the mapping is not alasio's, a control is not 0 after a daemon-reload, or the device was written more than its header page", (t) => {
  const on = () => {
    const at = scriptMachine(t);
    assert.equal(at.run("start").code, 0);
    at.write("/sys/block/dm-0/dm/name", "alasio-swap\n");
    at.write("/sys/block/dm-0/stat", "0 0 0 0 1 0 8 0 0 0 0\n");
    return at;
  };
  const passing = on();
  const verified = passing.run("verify");
  assert.equal(verified.code, 0, verified.stdout + verified.stderr);
  assert.ok(passing.ran().includes("systemctl daemon-reload"), passing.ran().join("\n"));
  const refusals: [string, (at: ReturnType<typeof scriptMachine>) => void, RegExp][] = [
    ["zswap off", (at) => at.write("/sys/module/zswap/parameters/enabled", "N\n"), /^zswap is not on with lz4$/u],
    ["key shown", (at) => at.set("shown-key", "ab".repeat(64)), /shows its key$/u],
    ["not alasio's", (at) => at.set("uuid", "LVM-other"), /is not alasio's encrypted one$/u],
    ["writeback", (at) => at.write("/sys/fs/cgroup/kubepods.slice/memory.zswap.writeback", "1\n"), /^kubepods\.slice\/memory\.zswap\.writeback is not 0 after a daemon-reload$/u],
    ["written", (at) => at.write("/sys/block/dm-0/stat", "0 0 0 0 9 0 72 0 0 0 0\n"), /was written 72 sectors, more than mkswap's header page$/u],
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
  machine.zswapVerify = { exitCode: 1, stdout: "kubepods.slice/memory.zswap.writeback is not 0 after a daemon-reload\n" };
  assert.equal(await perform({ _tag: "ConfigureZswap" }), "alasio's swap for frozen sessions was turned on, but its checks did not hold, so it was turned off and removed again: kubepods.slice/memory.zswap.writeback is not 0 after a daemon-reload");
  for (const path of ZSWAP_PATHS) assert.ok(!machine.has(path), path);
  assert.deepEqual([...machine.masked], []);
  assert.equal(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}").zswap, undefined);
  assert.notEqual(machine.zswap.active, "active");
});

test("the script's start refuses, turning no swap on, where systemd started kubepods.slice without its memory controller, so the guard cannot be set", (t) => {
  const at = scriptMachine(t);
  rmSync(join(at.root, "sys/fs/cgroup/kubepods.slice/memory.zswap.writeback"));
  at.set("systemd-old");
  const started = at.run("start");
  assert.equal(started.code, 1, started.stdout + started.stderr);
  assert.match(started.stdout, /^kubepods\.slice has no memory controller as systemd started it/mu);
  assert.ok(!at.ran().some((line) => /^(losetup --find|dmsetup create|mkswap|swapon)/u.test(line)), at.ran().join("\n"));
});

test("the script's stop turns the swap off, removes its mapping once udev has settled from the swap's close, and while it is busy, then lets its loop go and turns zswap off", (t) => {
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
  assert.equal(at.read("/sys/module/zswap/parameters/enabled"), "N");
});

test("under a systemd before 256, which never writes memory.zswap.writeback, the script writes it on every slice itself; a loop without direct I/O is let go and refused", (t) => {
  const old = scriptMachine(t);
  old.set("systemd", "255");
  old.set("systemd-old");
  // Its drop-ins set no writeback, as such a systemd knows none.
  for (const slice of ["system.slice", "user.slice"]) old.write(`/sys/fs/cgroup/${slice}/memory.zswap.writeback`, "1\n");
  const started = old.run("start");
  assert.equal(started.code, 0, started.stdout + started.stderr);
  for (const slice of ["kubepods.slice", "system.slice", "user.slice", "init.scope"]) assert.equal(old.read(`/sys/fs/cgroup/${slice}/memory.zswap.writeback`), "0", slice);
  assert.ok(old.ran().includes("systemctl set-property --runtime init.scope MemorySwapMax=0"), old.ran().join("\n"));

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
  const directory = mkdtempSync(join(homedir(), ".cache", "alasio-test", "zswap-node-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const machine = new FakeMachine(join(directory, "machine"));
  machine.write("/proc/meminfo", "MemTotal:       16000000 kB\nMemAvailable:    8000000 kB\nZswap:            100000 kB\nZswapped:         400000 kB\n");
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
  machine.zswapCheck = { exitCode: 1, stdout: "another swap is active (/proc/swaps), which sessions' memory could be written to in the clear: turn it off first\n" };
  assert.equal(await perform({ _tag: "ConfigureZswap" }), "alasio's swap for frozen sessions was not turned on, nothing changed: another swap is active (/proc/swaps), which sessions' memory could be written to in the clear: turn it off first");
  for (const path of ZSWAP_PATHS) assert.ok(!machine.has(path), path);
  assert.deepEqual(machine.commands().filter((line) => !line.startsWith("bash ") && line !== "systemctl --version"), []);

  machine.zswapCheck = { exitCode: 0, stdout: "" };
  machine.masked.add("hibernate.target");
  machine.ran.length = 0;
  assert.equal(await perform({ _tag: "ConfigureZswap" }), null);
  for (const [path, content] of zswapFiles(257)) assert.equal(machine.read(path), content, path);
  assert.match(machine.read(ZSWAP_SCRIPT) ?? "", /^#!\/bin\/bash\n/u);
  assert.deepEqual(machine.commands().filter((line) => line.startsWith("systemctl ") && !/^systemctl (--version|is-enabled)/u.test(line)), [
    "systemctl mask hybrid-sleep.target suspend-then-hibernate.target",
    "systemctl daemon-reload",
    "systemctl enable alasio-zswap.service",
    "systemctl start alasio-zswap.service",
  ]);
  assert.deepEqual(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}").zswap, { digest: zswapDigest(), masked: ["hybrid-sleep.target", "suspend-then-hibernate.target"] });
  assert.equal(machine.zswap.active, "active");
});

test("a swap whose service does not start leaves a stamp recording what it masked: turned off after, nothing of it is left, no file and no mask; turned on again after, the stamp still records the masks it made, which its removal then unmasks", async (t) => {
  const refusing = (machine: FakeMachine) => (ran: { command: string; args: readonly string[] }) =>
    ran.command === "systemctl" && ran.args[0] === "start" && ran.args[1] === "alasio-zswap.service" ? "Job for alasio-zswap.service failed: the loop device does not do direct I/O" : machine.act(ran as never);
  const stampOf = (machine: FakeMachine) => JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}");
  const ALL = ["hibernate.target", "hybrid-sleep.target", "suspend-then-hibernate.target"];
  // Then turned off.
  const off = rig(t);
  off.machine.onRun = refusing(off.machine);
  assert.match(await off.perform({ _tag: "ConfigureZswap" }) ?? "", /failed/u);
  assert.deepEqual(stampOf(off.machine).zswap, { digest: zswapDigest(), masked: ALL });
  off.machine.onRun = (ran) => off.machine.act(ran);
  const removal = planZswap({ reclaim: false, stamp: stampOf(off.machine), digest: zswapDigest(), unit: off.machine.zswap });
  assert.deepEqual(removal, [{ _tag: "RemoveZswap", force: false }]);
  for (const step of removal) assert.equal(await off.perform(step), null);
  for (const path of ZSWAP_PATHS) assert.ok(!off.machine.has(path), path);
  assert.deepEqual([...off.machine.masked], []);
  assert.equal(stampOf(off.machine).zswap, undefined);
  // Then turned on again: its masks still its own.
  const on = rig(t);
  on.machine.onRun = refusing(on.machine);
  assert.match(await on.perform({ _tag: "ConfigureZswap" }) ?? "", /failed/u);
  on.machine.onRun = (ran) => on.machine.act(ran);
  assert.equal(await on.perform({ _tag: "ConfigureZswap" }), null);
  assert.deepEqual(stampOf(on.machine).zswap, { digest: zswapDigest(), masked: ALL });
  assert.equal(await on.perform({ _tag: "RemoveZswap", force: false }), null);
  assert.deepEqual([...on.machine.masked], []);
});

test("removing the swap is refused, nothing removed, where its pages would not fit back in memory; else it is turned off by its script first, its files and drop-ins removed, the targets it masked alone unmasked, and the stamp forgets it; RemoveNode removes it first whatever the room", async (t) => {
  const { machine, perform } = rig(t);
  machine.masked.add("hibernate.target");
  assert.equal(await perform({ _tag: "ConfigureZswap" }), null);
  machine.write("/proc/meminfo", "MemAvailable:    2000000 kB\nZswap:            200000 kB\nZswapped:        1000000 kB\n");
  machine.ran.length = 0;
  const refused = await perform({ _tag: "RemoveZswap", force: false });
  assert.match(refused ?? "", /^alasio's swap holds 781 MiB more of reclaimed sessions than it takes compressed, and only 0 MiB is available/u);
  assert.deepEqual(machine.commands(), []);
  assert.ok(machine.has(ZSWAP_SCRIPT));

  machine.write("/proc/meminfo", "MemAvailable:    8000000 kB\nZswap:            200000 kB\nZswapped:        1000000 kB\n");
  assert.equal(await perform({ _tag: "RemoveZswap", force: false }), null);
  assert.equal(machine.commands()[0], `bash ${ZSWAP_SCRIPT} stop`);
  for (const path of ZSWAP_PATHS) assert.ok(!machine.has(path), path);
  for (const directory of ["system.slice.d", "user.slice.d", "kubepods.slice.d"]) assert.ok(!machine.has(`/etc/systemd/system/${directory}`), directory);
  assert.deepEqual([...machine.masked], ["hibernate.target"]);
  assert.equal(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "{}").zswap, undefined);

  // RemoveNode, its swap on and no room: removed first, as every pod stops with k3s.
  const node = rig(t);
  assert.equal(await node.perform({ _tag: "ConfigureZswap" }), null);
  node.machine.write("/proc/meminfo", "MemAvailable:    100000 kB\nZswap:            200000 kB\nZswapped:        1000000 kB\n");
  node.machine.ran.length = 0;
  assert.equal(await node.perform(RemoveNode.make({ zswap: true })), null);
  assert.equal(node.machine.commands()[0], `bash ${ZSWAP_SCRIPT} stop`);
  for (const path of ZSWAP_PATHS) assert.ok(!node.machine.has(path), path);
  assert.deepEqual([...node.machine.masked], []);
});

test("alasio up configures the swap where reclaims are on and it is not there or not on, removes it first where what it is made of changed, never restarting it, and removes it where reclaims are off", () => {
  const digest = zswapDigest();
  const active = { loaded: true, active: "active", enabled: true };
  const stamp = { zswap: { digest, masked: [] } };
  assert.deepEqual(planZswap({ reclaim: false, stamp: null, digest, unit: { loaded: false, active: "inactive", enabled: false } }), []);
  // Its service there with no stamp, as one whose stamp went: removed all the same.
  assert.deepEqual(planZswap({ reclaim: false, stamp: null, digest, unit: active }), [{ _tag: "RemoveZswap", force: false }]);
  assert.deepEqual(planZswap({ reclaim: false, stamp, digest, unit: active }), [{ _tag: "RemoveZswap", force: false }]);
  assert.deepEqual(planZswap({ reclaim: true, stamp: null, digest, unit: active }), [{ _tag: "ConfigureZswap" }]);
  assert.deepEqual(planZswap({ reclaim: true, stamp, digest, unit: active }), []);
  assert.deepEqual(planZswap({ reclaim: true, stamp, digest, unit: { ...active, active: "failed" } }), [{ _tag: "ConfigureZswap" }]);
  assert.deepEqual(planZswap({ reclaim: true, stamp: { zswap: { digest: "before", masked: [] } }, digest, unit: active }), [{ _tag: "RemoveZswap", force: false }, { _tag: "ConfigureZswap" }]);
});

test("the room to remove the swap is what its pages add back, their size less what they take compressed, against what is available beside kubelet's eviction threshold and a margin", () => {
  assert.deepEqual(roomToRemove("MemAvailable:    4194304 kB\nZswap:     102400 kB\nZswapped:     409600 kB\n"), { fits: true, needBytes: 300 * 1024 ** 2, availableBytes: 2048 * 1024 ** 2 });
  assert.equal(roomToRemove("MemAvailable:    2097152 kB\nZswap:     0 kB\nZswapped:     1048576 kB\n").fits, false);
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
  const [unit = ""] = [...zswapFiles(257)].filter(([path]) => path.endsWith("alasio-zswap.service")).map(([, content]) => content);
  for (const line of ["After=local-fs.target systemd-modules-load.service", "Before=k3s.service", "WantedBy=multi-user.target", "TimeoutStopSec=10", `ExecStart=${ZSWAP_SCRIPT} start`]) assert.ok(unit.split("\n").includes(line), line);
  assert.ok(!/^ExecStop/mu.test(unit), unit);
  for (const path of ZSWAP_PATHS) assert.ok(!/^\/etc\/(crypttab|fstab)|resume/u.test(path), path);
  for (const [, content] of zswapFiles(257)) assert.doesNotMatch(content, /resume=|crypttab/u);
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

test("the script's start proves the pods' slice's writeback holds of the cgroups kubelet makes under it, a throwaway made and removed there, and turns no swap on where it does not", (t) => {
  const at = scriptMachine(t);
  const started = at.run("start");
  assert.equal(started.code, 0, started.stdout);
  assert.ok(at.ran().includes(`mkdir ${at.root}/sys/fs/cgroup/kubepods.slice/alasio-zswap-proof`), at.ran().join("\n"));
  assert.ok(!existsSync(join(at.root, "sys/fs/cgroup/kubepods.slice/alasio-zswap-proof")));
  // A kernel that keeps each cgroup's alone, as the throwaway reads the slice's 0: refused before the device, no swap on.
  const old = scriptMachine(t);
  old.set("inherits-kubepods");
  const refused = old.run("start");
  assert.equal(refused.code, 1);
  assert.match(refused.stdout, /^a cgroup made under kubepods\.slice, whose zswap writeback is 0, reads 0, not 1/u);
  assert.ok(!old.ran().some((line) => /^(losetup --find|dmsetup create|swapon)/u.test(line)), old.ran().join("\n"));
});

test("a kernel whose zswap takes another pool by default has zsmalloc loaded, as a module or built in, and set; one whose zswap has no pool parameter keeps it in zsmalloc alone", (t) => {
  const other = scriptMachine(t);
  other.write("/sys/module/zswap/parameters/zpool", "zbud\n");
  assert.equal(other.run("start").code, 0);
  assert.ok(other.ran().includes("modprobe zsmalloc"), other.ran().join("\n"));
  assert.equal(other.read("/sys/module/zswap/parameters/zpool"), "zsmalloc");
  const none = scriptMachine(t);
  rmSync(join(none.root, "sys/module/zswap/parameters/zpool"));
  assert.equal(none.run("start").code, 0, none.run("start").stdout);
  assert.ok(!none.ran().includes("modprobe zsmalloc"));
});
