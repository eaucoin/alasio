import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, type StatsFs, statSync, symlinkSync, utimesSync, writeFileSync } from "node:fs";
import { hostname } from "node:os";
import { join, posix } from "node:path";
import { test } from "node:test";

import { Effect, Fiber } from "effect";

import pins from "../cluster/node/pins.json" with { type: "json" };
import { containerdFiles } from "../cli/src/cluster/k3s.ts";
import type { Manifest } from "../src/node-agent/agent.ts";
import { ATTACH_MOUNT, CONTAINERD } from "../src/node-agent/names.ts";
import { CHANGE_BOUNDS } from "../src/node-agent/server.ts";
import { runscFlags } from "../src/node-agent/runsc.ts";
import { ABANDONED_CLONE_AFTER_MS, CLONING_FILE, holdsQuota, lookOnNode, mountPoints, reaching, WorkspaceRefused } from "../src/node-agent/workspaces.ts";
import { TracingLayer } from "../src/telemetry/index.ts";
import { workspacesNode } from "./support/node-workspaces.ts";
import { childrenOf, endedSpan } from "./support/spans.ts";

const refusal = <A>(effect: Effect.Effect<A, unknown>) => Effect.runPromise(Effect.flip(effect)).then((error) => (error instanceof WorkspaceRefused ? error.status : error));

test("mountinfo's mount points are read with their escapes undone", () => {
  assert.deepEqual(mountPoints("36 35 98:0 /mnt1 /mnt/a\\040b rw - ext3 /dev/root rw\n37 35 0:50 / /var rw - tmpfs tmpfs rw\n"), ["/mnt/a b", "/var"]);
});

test("what is mounted is unreachable where reading it answers ENOTCONN or EIO, as FUSE answers of a mount whose process ended, and reachable otherwise, or where it does not answer in time", async () => {
  const failing = (code: string) => () => Promise.reject(Object.assign(new Error(code), { code }));
  assert.equal(await reaching(failing("ENOTCONN"))("/p"), false);
  assert.equal(await reaching(failing("EIO"))("/p"), false);
  assert.equal(await reaching(failing("EACCES"))("/p"), true);
  assert.equal(await reaching(() => Promise.resolve([]))("/p"), true);
  assert.equal(await reaching(() => new Promise(() => {}), 50)("/p"), true);
});

test("what is attached into a pod is looked at in the node's mount namespace, where its mount is, and unreachable as ls there says its mount is not connected, or fails to read it", async () => {
  const ran: string[] = [];
  const said = new Map([
    ["/attach/pool-0/ws", { exitCode: 0, stdout: "/attach/pool-0/ws\n", stderr: "" }],
    ["/attach/pool-1/ws", { exitCode: 1, stdout: "", stderr: "ls: /attach/pool-1/ws: Transport endpoint is not connected\n" }],
    ["/attach/pool-2/ws", { exitCode: 2, stdout: "", stderr: "ls: cannot access '/attach/pool-2/ws': Input/output error\n" }],
    ["/attach/pool-3/ws", { exitCode: 1, stdout: "", stderr: "ls: /attach/pool-3/ws: Permission denied\n" }],
  ]);
  const host = { run: (command: readonly string[]) => Effect.sync(() => (ran.push(command.join(" ")), said.get(command.at(-1) ?? "") ?? { exitCode: 0, stdout: "", stderr: "" })), inNetwork: () => Effect.die("nothing is run in the node's network") };
  const reaches = reaching(lookOnNode(host));
  assert.deepEqual(await Promise.all([0, 1, 2, 3].map((n) => reaches(`/attach/pool-${n}/ws`))), [true, false, false, true]);
  assert.equal(ran[0], "ls -d -- /attach/pool-0/ws");
});

test("the pods a workspace is attached into are listed each by whether it is reachable, and none other of the node's mounts", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-a");
    at.files("fs-b");
    at.pod("pool-0");
    at.pod("pool-1");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-a" }, "pool-0", "t", {}));
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-b" }, "pool-1", "t", {}));
    at.mounts.push(join(at.attachRoot, "main", "pool-1", "ws", "deeper"), join(at.root, "elsewhere", "ws"));
    at.unreachable.add("main/pool-1");
    assert.deepEqual(await Effect.runPromise(at.workspaces.attachments), [{ namespace: "main", pod: "pool-0", reachable: true }, { namespace: "main", pod: "pool-1", reachable: false }]);
  } finally {
    at.done();
  }
});

test("a pod attached before the node's mount started its mount process again is listed unreachable, as its sandbox's open files are known no more; one attached after it is not", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-a");
    at.files("fs-b");
    at.pod("pool-0");
    at.pod("pool-1");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-a" }, "pool-0", "t", {}));
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-b" }, "pool-1", "t", {}));
    // Never started again: both reachable.
    assert.deepEqual((await Effect.runPromise(at.workspaces.attachments)).map(({ reachable }) => reachable), [true, true]);
    // pool-0 attached a minute ago, pool-1 a second after the start again, recorded as the mount's script records it.
    const now = Date.now();
    const minuteAgo = new Date(now - 60_000);
    utimesSync(join(at.attachRoot, "main", "pool-0", "env"), minuteAgo, minuteAgo);
    utimesSync(join(at.attachRoot, "main", "pool-1", "env"), new Date(now + 1_000), new Date(now + 1_000));
    writeFileSync(join(at.root, "mount-restarts"), `${now - 120_000} juicefs[7] <ERROR>: mount process 8: signal: killed, will restart in 1 second\n${now} juicefs[7] <ERROR>: mount process 9: signal: killed, will restart in 1 second\n`);
    assert.deepEqual(await Effect.runPromise(at.workspaces.attachments), [{ namespace: "main", pod: "pool-0", reachable: false, restarted: true }, { namespace: "main", pod: "pool-1", reachable: true }]);
  } finally {
    at.done();
  }
});

test("pods of two namespaces sharing a name each have a directory of their own, each attached into and detached from apart", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-a");
    mkdirSync(join(at.workspacesRoot, "alasio-branch-try-sessions", "fs-a", "files", "workspace"), { recursive: true });
    at.pod("pool-0");
    at.pod("pool-0", "alasio-branch-try-sessions");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-a" }, "pool-0", "main-token", {}));
    await Effect.runPromise(at.workspaces.attach({ environment: "alasio-branch-try-sessions", workspace: "fs-a" }, "pool-0", "branch-token", {}));
    assert.deepEqual(at.mounts, [join(at.attachRoot, "main", "pool-0", "ws"), join(at.attachRoot, "alasio-branch-try-sessions", "pool-0", "ws")]);
    assert.deepEqual(
      ["main", "alasio-branch-try-sessions"].map((namespace) => readFileSync(join(at.attachRoot, namespace, "pool-0", "token"), "utf8")),
      ["main-token", "branch-token"],
    );
    await Effect.runPromise(at.workspaces.detach("alasio-branch-try-sessions", "pool-0", []));
    assert.deepEqual(at.mounts, [join(at.attachRoot, "main", "pool-0", "ws")]);
    assert.deepEqual((await Effect.runPromise(at.workspaces.attachments)).map(({ namespace, pod }) => `${namespace}/${pod}`), ["main/pool-0"]);
  } finally {
    at.done();
  }
});

test("a workspace is made with its quota, which is read back, its directories its agent's, JuiceFS told the metadata engine's password out of its arguments", async () => {
  const at = workspacesNode();
  try {
    const ref = { environment: "main", workspace: "fs-made" };
    await Effect.runPromise(at.workspaces.create(ref, 10 * 1024 ** 3 - 1));
    const files = join(at.workspacesRoot, "main", "fs-made", "files");
    for (const directory of [files, join(files, "workspace"), join(files, "home")]) assert.equal(statSync(directory).uid, process.getuid?.() ?? 1000, directory);
    assert.deepEqual(await Effect.runPromise(at.workspaces.quota(ref)), { capacityBytes: 10 * 1024 ** 3, usedBytes: 12 * 1024 ** 2 });
    // Made again: as it was, its quota set anew.
    await Effect.runPromise(at.workspaces.create(ref, 20 * 1024 ** 3));
    assert.deepEqual((await Effect.runPromise(at.workspaces.quota(ref)))?.capacityBytes, 20 * 1024 ** 3);
    assert.deepEqual(at.juicefsCalls(), [
      "quota set redis://valkey.alasio.svc:6379/1 --path /main/fs-made --capacity 10 META_PASSWORD=the password",
      "quota get redis://valkey.alasio.svc:6379/1 --path /main/fs-made META_PASSWORD=the password",
      "quota set redis://valkey.alasio.svc:6379/1 --path /main/fs-made --capacity 20 META_PASSWORD=the password",
      "quota get redis://valkey.alasio.svc:6379/1 --path /main/fs-made META_PASSWORD=the password",
    ]);
    // Of names that are none, or a quota that is none: refused, nothing made.
    assert.equal(await refusal(at.workspaces.create({ environment: "main", workspace: "../etc" }, 1024)), 400);
    assert.equal(await refusal(at.workspaces.create({ environment: "main", workspace: "fs-other" }, 0)), 400);
    assert.equal(existsSync(join(at.workspacesRoot, "main", "fs-other")), false);
    // Of one not there, none; of one there whose quota JuiceFS does not answer, its refusal, as the agent says it.
    assert.equal(await Effect.runPromise(at.workspaces.quota({ environment: "main", workspace: "fs-never" })), null);
    mkdirSync(join(at.workspacesRoot, "main", "fs-bare", "files"), { recursive: true });
    const unanswered = await Effect.runPromise(Effect.flip(at.workspaces.quota({ environment: "main", workspace: "fs-bare" })));
    assert.match(unanswered.message, /^juicefs quota get failed: no quota of \/main\/fs-bare$/u);
  } finally {
    at.done();
  }
});

test("a workspace is attached into a pod's directory with its binding's token beside it, and never into one that holds a mount", async () => {
  const at = workspacesNode();
  try {
    const files = at.files("fs-abc123");
    at.files("fs-def456");
    at.pod("pool-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "binding-token", { OTEL_EXPORTER_OTLP_ENDPOINT: "http://10.43.0.9:4318", OTEL_NOTE: "it's quoted" }));
    assert.deepEqual(at.mounts, [join(at.attachRoot, "main", "pool-0", "ws")]);
    assert.ok(at.ran.includes(`mount --bind ${files} ${join(at.attachRoot, "main", "pool-0", "ws")}`));
    // Its token written once its workspace is there, as its bayma starts, and a restore is restored, once it is.
    assert.deepEqual(at.tokenAtMount, [false]);
    const token = join(at.attachRoot, "main", "pool-0", "token");
    assert.equal(readFileSync(token, "utf8"), "binding-token");
    assert.equal(statSync(token).mode & 0o777, 0o400);
    // Its bayma's variables, as a shell reads them.
    const env = execFileSync("sh", ["-c", `. ${join(at.attachRoot, "main", "pool-0", "env")}; printf '%s|%s' "$OTEL_EXPORTER_OTLP_ENDPOINT" "$OTEL_NOTE"`], { encoding: "utf8" });
    assert.equal(env, "http://10.43.0.9:4318|it's quoted");
    // Another workspace into the same pod: refused, nothing mounted over the first.
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-def456" }, "pool-0", "other-token", {})), 409);
    assert.equal(at.mounts.length, 1);
    assert.equal(readFileSync(token, "utf8"), "binding-token");
  } finally {
    at.done();
  }
});

test("every file an attach writes beside a pod's workspace, written anew for each pod, is one a restore does not check, from the first gVisor release pinned that can spare it, so a sandbox saved as it held one open is restored", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    at.pod("pool-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "binding-token", { OTEL_NOTE: "pool-0" }));
    const written = readdirSync(join(at.attachRoot, "main", "pool-0")).filter((name) => name !== "ws").map((name) => posix.join(ATTACH_MOUNT, name));
    assert.ok(written.length > 0);
    const release = pins.gvisor.excludesFromRestoreValidationSince;
    const options = containerdFiles([release], { systemd: false, excludesFromRestoreValidationSince: release }).get(`${CONTAINERD}/runsc-${release.replaceAll(".", "-")}.toml`) ?? "";
    const excluded = runscFlags(options).find((flag) => flag.startsWith("--restore-validate-files-exclude="))?.split("=")[1]?.split(",") ?? [];
    assert.deepEqual(written.filter((path) => !excluded.includes(path)), [], `checked by a restore of ${release}: ${excluded.join(", ") || "no file spared"}`);
    // The workspace mounted beside them is checked still.
    assert.ok(!excluded.some((path) => path.startsWith(posix.join(ATTACH_MOUNT, "ws"))));
  } finally {
    at.done();
  }
});

test("a free pod of a harness pool is given its binding once, whole, its user's, beside nothing mounted; and detached, what was written for it goes", async () => {
  const at = workspacesNode();
  try {
    const owner = { uid: process.getuid?.() ?? 1000, gid: process.getgid?.() ?? 1000 };
    at.pod("harness-codex-0", "alasio");
    const directory = join(at.attachRoot, "alasio", "harness-codex-0");
    const binding = JSON.stringify({ conversationId: "telegram:41", token: "binding-token" });
    await Effect.runPromise(at.workspaces.bindFree("alasio", "harness-codex-0", owner, binding));
    const file = join(directory, "binding.json");
    assert.equal(readFileSync(file, "utf8"), binding);
    // Its directory one its user may pass through to its binding alone: listed, or written, by none but the agent.
    assert.deepEqual([statSync(file).mode & 0o777, statSync(file).uid, statSync(directory).mode & 0o777], [0o400, owner.uid, 0o711]);
    // Nothing staged left beside it.
    assert.deepEqual(readdirSync(directory), ["binding.json"]);
    // A pod serves one binding: another refused, the first kept.
    assert.equal(await refusal(at.workspaces.bindFree("alasio", "harness-codex-0", owner, "{}")), 409);
    assert.equal(readFileSync(file, "utf8"), binding);
    assert.deepEqual(readdirSync(directory), ["binding.json"]);
    // None where kubelet made no directory, nor where one holds a mount, nor as root, nor by names that are none.
    assert.equal(await refusal(at.workspaces.bindFree("alasio", "harness-codex-1", owner, binding)), 404);
    assert.equal(existsSync(join(at.attachRoot, "alasio", "harness-codex-1")), false);
    at.pod("harness-codex-2", "alasio");
    at.mounts.push(join(at.attachRoot, "alasio", "harness-codex-2", "ws"));
    assert.equal(await refusal(at.workspaces.bindFree("alasio", "harness-codex-2", owner, binding)), 409);
    assert.equal(existsSync(join(at.attachRoot, "alasio", "harness-codex-2", "binding.json")), false);
    at.pod("harness-codex-3", "alasio");
    assert.equal(await refusal(at.workspaces.bindFree("alasio", "harness-codex-3", { uid: 0, gid: 0 }, binding)), 400);
    assert.equal(await refusal(at.workspaces.bindFree("alasio", "../pool", owner, binding)), 400);
    // Detached once its pod is gone, it goes, and its directory.
    await Effect.runPromise(at.workspaces.detach("alasio", "harness-codex-0", []));
    assert.equal(existsSync(directory), false);
  } finally {
    at.done();
  }
});

test("an attach of a workspace there is not, or by names that are none, is refused", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    at.pod("pool-0");
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "t", { "NOT A NAME": "x" })), 400);
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-missing" }, "pool-0", "t", {})), 404);
    for (const [environment, workspace, pod] of [["main", "../etc", "pool-0"], ["Main", "fs-abc123", "pool-0"], ["main", "fs-abc123", "../pool"], ["main", "fs-abc123", "a/b"]] as const) {
      assert.equal(await refusal(at.workspaces.attach({ environment, workspace }, pod, "t", {})), 400, `${environment}/${workspace} into ${pod}`);
    }
    assert.deepEqual(at.mounts, []);
  } finally {
    at.done();
  }
});

test("a mount holds a directory's quota where a statfs of the directory says another size than of its root, as JuiceFS's client answers once it has loaded the quota", async () => {
  const sized = (sizes: Readonly<Record<string, number>>) => (path: string) =>
    sizes[path] === undefined ? Promise.reject(Object.assign(new Error(`${path}: no such file`), { code: "ENOENT" })) : Promise.resolve({ blocks: sizes[path], bsize: 4096 } as StatsFs);
  // Loaded: the directory's size is its quota's, 1 GiB, the root's its file system's, 1 PiB.
  assert.equal(await holdsQuota(sized({ "/w/main/fs-a": 262_144, "/w": 2 ** 38 }))("/w/main/fs-a", "/w"), true);
  // Not yet: the directory's is the root's.
  assert.equal(await holdsQuota(sized({ "/w/main/fs-a": 2 ** 38, "/w": 2 ** 38 }))("/w/main/fs-a", "/w"), false);
  // Neither read: not held.
  assert.equal(await holdsQuota(sized({ "/w": 2 ** 38 }))("/w/main/fs-a", "/w"), false);
});

test("a workspace is attached only once the node's mount holds its quota, waited for, and refused where it does not in time, nothing mounted", async () => {
  const at = workspacesNode({ quotaHeldWithinMs: 1_200 });
  try {
    const files = at.files("fs-abc123");
    at.files("fs-def456");
    at.pod("pool-0");
    at.pod("pool-1");
    at.unheld.add("fs-abc123");
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "t", {})), 503);
    assert.deepEqual(at.mounts, []);
    assert.equal(existsSync(join(at.attachRoot, "main", "pool-0", "token")), false);
    // The mount's own look, at the workspace's directory, which the quota is set on, beside the root.
    assert.equal(at.looks[0], `${join(files, "..")} ${at.workspacesRoot}`);
    // Held a moment after the attach began: attached then.
    at.unheld.add("fs-def456");
    setTimeout(() => at.unheld.delete("fs-def456"), 150);
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-def456" }, "pool-1", "t", {}));
    assert.deepEqual(at.mounts, [join(at.attachRoot, "main", "pool-1", "ws")]);
  } finally {
    at.done();
  }
});

test("a workspace made or forked just now is attached only once the node's mount holds its quota, so that its sandbox's first write is counted against it; refused where the mount does not within its bound", async () => {
  const at = workspacesNode({ quotaHeldWithinMs: 600 });
  try {
    const made = { environment: "main", workspace: "fs-made" };
    await Effect.runPromise(at.workspaces.create(made, 1024 ** 3));
    const fork = { environment: "main", workspace: "fs-fork" };
    await Effect.runPromise(at.workspaces.clone(made, fork, 1024 ** 3));
    at.pod("pool-0");
    at.pod("pool-1");
    // Its quota not loaded yet by the mount, as for a heartbeat after it was set: nothing is mounted for its sandbox to write
    // into meanwhile, the attach waiting until the mount holds it.
    for (const [ref, pod] of [[made, "pool-0"], [fork, "pool-1"]] as const) {
      at.unheld.add(ref.workspace);
      const attaching = Effect.runPromise(at.workspaces.attach(ref, pod, "t", {}));
      await new Promise((resolve) => setTimeout(resolve, 200));
      assert.deepEqual(at.mounts.filter((point) => point.includes(pod)), [], `${ref.workspace} was attached before the mount held its quota`);
      at.unheld.delete(ref.workspace);
      await attaching;
      assert.deepEqual(at.mounts.filter((point) => point.includes(pod)), [join(at.attachRoot, "main", pod, "ws")]);
    }
    // Not held within its bound: refused, nothing mounted.
    const other = { environment: "main", workspace: "fs-other" };
    await Effect.runPromise(at.workspaces.create(other, 1024 ** 3));
    at.pod("pool-2");
    at.unheld.add("fs-other");
    const asked = Date.now();
    assert.equal(await refusal(at.workspaces.attach(other, "pool-2", "t", {})), 503);
    assert.ok(Date.now() - asked >= 500, `the attach was refused after ${Date.now() - asked} ms`);
    assert.deepEqual(at.mounts.filter((point) => point.includes("pool-2")), []);
  } finally {
    at.done();
  }
});

test("an attach is traced, its wait for the node's mount to hold the workspace's quota a step of its own", async () => {
  const at = workspacesNode({ quotaHeldWithinMs: 1_200 });
  try {
    at.files("fs-def456");
    at.pod("pool-1");
    // Held a moment after the attach began.
    at.unheld.add("fs-def456");
    setTimeout(() => at.unheld.delete("fs-def456"), 150);
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-def456" }, "pool-1", "t", {}).pipe(Effect.provide(TracingLayer)));
    const attach = endedSpan("alasio.node_agent.attach");
    assert.deepEqual([attach.attributes["alasio.sandbox.name"], attach.attributes["k8s.pod.name"]], ["fs-def456", "pool-1"]);
    const [quota, ...others] = childrenOf(attach);
    assert.deepEqual([quota?.name, others.length], ["alasio.node_agent.attach.quota", 0]);
    const [seconds = 0, nanos = 0] = quota?.duration ?? [];
    assert.ok(seconds * 1000 + nanos / 1e6 >= 100, `its wait took ${seconds} s ${nanos} ns`);
  } finally {
    at.done();
  }
});

test("a file is written into a workspace only once the node's mount holds its quota, and refused at once where it does not, nothing written, to be asked again", async () => {
  const at = workspacesNode({ quotaHeldWithinMs: 1_200 });
  try {
    const files = at.files("fs-abc123");
    const ref = { environment: "main", workspace: "fs-abc123" };
    at.unheld.add("fs-abc123");
    const asked = Date.now();
    assert.equal(await refusal(at.workspaces.write(ref, "home/.alasio/received/1/photo.jpg", Buffer.from("jpg"))), 503);
    assert.ok(Date.now() - asked < 1_200);
    assert.equal(existsSync(join(files, "home", ".alasio")), false);
    at.unheld.delete("fs-abc123");
    await Effect.runPromise(at.workspaces.write(ref, "home/.alasio/received/1/photo.jpg", Buffer.from("jpg")));
    assert.equal(readFileSync(join(files, "home", ".alasio", "received", "1", "photo.jpg"), "utf8"), "jpg");
    // Into one not there, nothing waited for: refused as one not there is.
    at.unheld.add("fs-missing");
    const started = Date.now();
    assert.equal(await refusal(at.workspaces.write({ environment: "main", workspace: "fs-missing" }, "home/note", Buffer.from("x"))), 403);
    assert.ok(Date.now() - started < 1_200);
  } finally {
    at.done();
  }
});

test("a workspace is cloned into another, of any environment, its files' owners and modes kept, its quota its own; listed by environment; and deleted, its quota with it", async () => {
  const at = workspacesNode();
  try {
    const source = { environment: "main", workspace: "fs-source" };
    await Effect.runPromise(at.workspaces.create(source, 1024 ** 3));
    const sourceFiles = join(at.workspacesRoot, "main", "fs-source", "files");
    writeFileSync(join(sourceFiles, "workspace", "kept"), "from the source");
    chmodSync(join(sourceFiles, "workspace", "kept"), 0o640);
    const fork = { environment: "alasio-branch-try-sessions", workspace: "fs-source" };
    // Its quota found off once after its first repair, as the clone's counts settle.
    at.inconsistentChecks(1);
    await Effect.runPromise(at.workspaces.clone(source, fork, 3 * 1024 ** 3));
    const forked = join(at.workspacesRoot, "alasio-branch-try-sessions", "fs-source", "files", "workspace", "kept");
    assert.equal(readFileSync(forked, "utf8"), "from the source");
    assert.equal(statSync(forked).mode & 0o777, 0o640);
    assert.equal((await Effect.runPromise(at.workspaces.quota(fork)))?.capacityBytes, 3 * 1024 ** 3);
    // Of one not there, or into one there already: refused.
    assert.equal(await refusal(at.workspaces.clone({ environment: "main", workspace: "fs-never" }, { environment: "main", workspace: "fs-other" }, 1024)), 404);
    assert.equal(await refusal(at.workspaces.clone(source, fork, 1024)), 409);
    // Listed by environment, of what are workspaces' names alone; of one with none, none.
    mkdirSync(join(at.workspacesRoot, "main", ".partial"), { recursive: true });
    assert.deepEqual(await Effect.runPromise(at.workspaces.list("main")), ["fs-source"]);
    assert.deepEqual(await Effect.runPromise(at.workspaces.list("alasio-branch-try-sessions")), ["fs-source"]);
    assert.deepEqual(await Effect.runPromise(at.workspaces.list("elsewhere")), []);
    assert.equal(await refusal(at.workspaces.list("../etc")), 400);
    // Deleted, its quota with it; again, nothing.
    await Effect.runPromise(at.workspaces.remove(fork));
    assert.equal(existsSync(join(at.workspacesRoot, "alasio-branch-try-sessions", "fs-source")), false);
    await Effect.runPromise(at.workspaces.remove(fork));
    assert.ok(at.juicefsCalls().some((call) => call.startsWith("quota delete redis://valkey.alasio.svc:6379/1 --path /alasio-branch-try-sessions/fs-source ")));
    // Cloned, its quota set, then its usage counted anew until a check finds it holds.
    const cloned = at.juicefsCalls().findIndex((call) => call.startsWith(`clone --preserve ${sourceFiles} `));
    assert.ok(cloned >= 0);
    assert.deepEqual(at.juicefsCalls().slice(cloned + 1, cloned + 6).map((call) => call.split(" META_PASSWORD")[0]), [
      "quota set redis://valkey.alasio.svc:6379/1 --path /alasio-branch-try-sessions/fs-source --capacity 3",
      "quota check redis://valkey.alasio.svc:6379/1 --path /alasio-branch-try-sessions/fs-source --repair",
      "quota check redis://valkey.alasio.svc:6379/1 --path /alasio-branch-try-sessions/fs-source",
      "quota check redis://valkey.alasio.svc:6379/1 --path /alasio-branch-try-sessions/fs-source --repair",
      "quota check redis://valkey.alasio.svc:6379/1 --path /alasio-branch-try-sessions/fs-source",
    ]);
    assert.equal(readFileSync(join(sourceFiles, "workspace", "kept"), "utf8"), "from the source");
  } finally {
    at.done();
  }
});

test("an attach for a restore's pod yet to be made makes its directory, and attaches into it, but never for a pool's pod, nor into one there already, nor through a symlink", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    const ref = { environment: "main", workspace: "fs-abc123" };
    await Effect.runPromise(at.workspaces.attach(ref, "sandboxes-none-restore-0abc123", "t", {}, { made: true }));
    assert.deepEqual(at.mounts, [join(at.attachRoot, "main", "sandboxes-none-restore-0abc123", "ws")]);
    assert.equal(readFileSync(join(at.attachRoot, "main", "sandboxes-none-restore-0abc123", "token"), "utf8"), "t");
    // A pool's pod's, its directory kubelet's: refused by its name, nothing attached into it.
    at.pod("sandboxes-none-5d4f8b7c9-x2k8q");
    assert.equal(await refusal(at.workspaces.attach(ref, "sandboxes-none-5d4f8b7c9-x2k8q", "t", {}, { made: true })), 400);
    // A restore's there already, or a symlink to another's: refused, nothing attached.
    at.pod("sandboxes-none-restore-1abc123");
    symlinkSync(join(at.attachRoot, "main", "sandboxes-none-5d4f8b7c9-x2k8q"), join(at.attachRoot, "main", "sandboxes-none-restore-2abc123"));
    for (const pod of ["sandboxes-none-restore-1abc123", "sandboxes-none-restore-2abc123"]) assert.equal(await refusal(at.workspaces.attach(ref, pod, "t", {}, { made: true })), 409, pod);
    assert.equal(at.mounts.length, 1);
    assert.equal(existsSync(join(at.attachRoot, "main", "sandboxes-none-5d4f8b7c9-x2k8q", "token")), false);
  } finally {
    at.done();
  }
});

test("an attach into a pod's directory kubelet has not made, or that is no directory, is refused, and none is made", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "t", {})), 404);
    assert.equal(existsSync(join(at.attachRoot, "main", "pool-0")), false);
    // One whose name is a symlink, to a directory of another's.
    at.pod("pool-1");
    symlinkSync(join(at.attachRoot, "main", "pool-1"), join(at.attachRoot, "main", "pool-2"));
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-2", "t", {})), 404);
    assert.deepEqual([at.mounts, existsSync(join(at.attachRoot, "main", "pool-1", "token"))], [[], false]);
  } finally {
    at.done();
  }
});

test("a detach whose unmount did not take removes nothing of the pod's directory, the workspace's files beneath it whole; and one that did leaves what no attach wrote there, and the directory with it", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    at.pod("pool-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "t", {}));
    // The workspace's files, as the pod's directory shows them through its mount.
    const ws = join(at.attachRoot, "main", "pool-0", "ws");
    mkdirSync(join(ws, "workspace"), { recursive: true });
    writeFileSync(join(ws, "workspace", "precious"), "the user's");
    at.stuck.add(ws);
    assert.equal(await refusal(at.workspaces.detach("main", "pool-0", [])), 409);
    assert.equal(readFileSync(join(ws, "workspace", "precious"), "utf8"), "the user's");
    assert.ok(existsSync(join(at.attachRoot, "main", "pool-0", "token")));
    // Unmounted at last: what the attach wrote removed, what it did not left, and said.
    at.stuck.clear();
    rmSync(join(ws, "workspace"), { recursive: true });
    writeFileSync(join(at.attachRoot, "main", "pool-0", "stray"), "no attach wrote this");
    await Effect.runPromise(at.workspaces.detach("main", "pool-0", []));
    assert.deepEqual(readdirSync(join(at.attachRoot, "main", "pool-0")), ["stray"]);
    assert.equal(readFileSync(join(at.attachRoot, "main", "pool-0", "stray"), "utf8"), "no attach wrote this");
  } finally {
    at.done();
  }
});

test("a detach, by an agent started after the attach, unmounts what its own namespace copied of the pod's directory too, and removes it", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-again");
    at.pod("pool-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-again" }, "pool-0", "t", {}));
    // Its own namespace's copy, as its container was made after the attach.
    at.ownMounts.push(join(at.attachRoot, "main", "pool-0", "ws"));
    await Effect.runPromise(at.workspaces.detach("main", "pool-0", []));
    assert.deepEqual([at.mounts, at.ownMounts], [[], []]);
    assert.equal(existsSync(join(at.attachRoot, "main", "pool-0")), false);
  } finally {
    at.done();
  }
});

test("a detach is refused while the pod's sandbox runs, and once it has ended unmounts lazily all under its directory, deepest first, and removes it", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    at.pod("pool-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "pool-0", "t", {}));
    // A mount beneath, as a sandbox's own might leave one.
    at.mounts.push(join(at.attachRoot, "main", "pool-0", "ws", "workspace", "inner"));
    at.running.add("container-1");
    assert.equal(await refusal(at.workspaces.detach("main", "pool-0", ["container-0", "container-1"])), 409);
    assert.equal(at.mounts.length, 2);
    at.running.delete("container-1");
    await Effect.runPromise(at.workspaces.detach("main", "pool-0", ["container-0", "container-1"]));
    assert.deepEqual(at.ran.filter((command) => command.startsWith("umount")), [
      `umount -l ${join(at.attachRoot, "main", "pool-0", "ws", "workspace", "inner")}`,
      `umount -l ${join(at.attachRoot, "main", "pool-0", "ws")}`,
    ]);
    assert.deepEqual(at.mounts, []);
    assert.equal(existsSync(join(at.attachRoot, "main", "pool-0")), false);
  } finally {
    at.done();
  }
});

test("a workspace's file is read by its path from the workspace's root alone, never through a symlink, nor past its size", async () => {
  const at = workspacesNode();
  try {
    const files = at.files("fs-abc123");
    const ref = { environment: "main", workspace: "fs-abc123" };
    writeFileSync(join(files, "workspace", "out.png"), "png");
    mkdirSync(join(files, "workspace", "dir"));
    writeFileSync(join(at.root, "secret"), "secret");
    symlinkSync(join(at.root, "secret"), join(files, "workspace", "link"));
    symlinkSync(at.root, join(files, "workspace", "away"));
    assert.equal((await Effect.runPromise(at.workspaces.read(ref, "workspace/out.png", 100))).toString(), "png");
    assert.equal(await refusal(at.workspaces.read(ref, "workspace/link", 100)), 403);
    assert.equal(await refusal(at.workspaces.read(ref, "workspace/away/secret", 100)), 403);
    assert.equal(await refusal(at.workspaces.read(ref, "workspace/dir", 100)), 403);
    assert.equal(await refusal(at.workspaces.read(ref, "workspace/out.png", 2)), 413);
    assert.equal(await refusal(at.workspaces.read(ref, "workspace/missing", 100)), 404);
    for (const path of ["../../secret", "/etc/passwd", "workspace/../../x", "other/file", "workspace/"]) {
      assert.equal(await refusal(at.workspaces.read(ref, path, 100)), 400, path);
    }
  } finally {
    at.done();
  }
});

test("a file received is written into a workspace, its directories made, never through a symlink", async () => {
  const at = workspacesNode();
  try {
    const files = at.files("fs-abc123");
    const ref = { environment: "main", workspace: "fs-abc123" };
    await Effect.runPromise(at.workspaces.write(ref, "home/.alasio/received/1/photo.jpg", Buffer.from("jpg")));
    assert.equal(readFileSync(join(files, "home", ".alasio", "received", "1", "photo.jpg"), "utf8"), "jpg");
    symlinkSync(at.root, join(files, "home", "away"));
    assert.equal(await refusal(at.workspaces.write(ref, "home/away/planted", Buffer.from("x"))), 403);
    assert.equal(existsSync(join(at.root, "planted")), false);
    symlinkSync(join(at.root, "target"), join(files, "home", "file-link"));
    assert.equal(await refusal(at.workspaces.write(ref, "home/file-link", Buffer.from("x"))), 403);
    assert.equal(existsSync(join(at.root, "target")), false);
    assert.equal(await refusal(at.workspaces.write(ref, "../outside", Buffer.from("x"))), 400);
  } finally {
    at.done();
  }
});

test("a FIFO in a workspace is neither read nor written, nor waited on", async () => {
  const at = workspacesNode();
  try {
    const files = at.files("fs-abc123");
    const ref = { environment: "main", workspace: "fs-abc123" };
    execFileSync("mkfifo", [join(files, "workspace", "pipe")]);
    const started = Date.now();
    assert.equal(await refusal(at.workspaces.read(ref, "workspace/pipe", 100)), 403);
    assert.equal(await refusal(at.workspaces.write(ref, "workspace/pipe", Buffer.from("x"))), 403);
    assert.ok(Date.now() - started < 5_000);
  } finally {
    at.done();
  }
});

const RELEASE = "20260921.0-eaucoin.8";
const FIRST = "20261017T120000000Z-0000000a";
const SECOND = "20261017T130000000Z-0000000b";

/** The manifest of the snapshot `snapshot` of fs-released, compacted from `compactedFrom` where given, of one image of `digit`. */
const manifestOf = (snapshot: string, digit: string, compactedFrom?: string): Manifest => ({
  environment: "main",
  workspace: "fs-released",
  snapshot,
  release: RELEASE,
  cpuFeatures: [],
  podTemplate: {},
  layers: [{ digest: digit.repeat(64), files: [] }],
  bytes: 0,
  takenAt: "2026-10-17T12:00:00.000Z",
  pauseMs: 0,
  uploadMs: 0,
  ...(compactedFrom === undefined ? {} : { compactedFrom }),
});

test("a workspace records the snapshot it was released into beside its files, with its manifest, out of its sandbox's reach, replaced whole, with the memory limit its sandbox ran out of where it did, and none once cleared", async () => {
  const at = workspacesNode();
  try {
    const ref = { environment: "main", workspace: "fs-released" };
    const files = at.files("fs-released");
    const first = { snapshot: FIRST, release: RELEASE, manifest: manifestOf(FIRST, "a") };
    assert.equal(await Effect.runPromise(at.workspaces.released(ref)), null);
    await Effect.runPromise(at.workspaces.setReleased(ref, first));
    assert.deepEqual(await Effect.runPromise(at.workspaces.released(ref)), first);
    const second = { snapshot: SECOND, release: RELEASE, manifest: manifestOf(SECOND, "b"), memoryLimit: "4Gi" };
    await Effect.runPromise(at.workspaces.setReleased(ref, second));
    assert.deepEqual(await Effect.runPromise(at.workspaces.released(ref)), second);
    // Beside its files, which its sandbox sees, not among them; nothing staged left beside it.
    assert.deepEqual(readdirSync(join(files, "..")).sort(), ["files", "released.json"]);
    assert.deepEqual(readdirSync(files).sort(), ["home", "workspace"]);
    await Effect.runPromise(at.workspaces.setReleased(ref, null));
    assert.equal(await Effect.runPromise(at.workspaces.released(ref)), null);
    await Effect.runPromise(at.workspaces.setReleased(ref, null));
    // Of a workspace there is not, or by names that are none, refused; one whose record is none, or whose manifest is of
    // another snapshot or another workspace's, refused too.
    assert.equal(await refusal(at.workspaces.setReleased({ environment: "main", workspace: "fs-never" }, { ...first, manifest: { ...first.manifest, workspace: "fs-never" } })), 404);
    assert.equal(await refusal(at.workspaces.setReleased(ref, { ...first, manifest: { ...first.manifest, workspace: "fs-other" } })), 400);
    assert.equal(await refusal(at.workspaces.released({ environment: "main", workspace: "../etc" })), 400);
    writeFileSync(join(files, "..", "released.json"), "{\"snapshot\":\"../../x\"}");
    assert.equal(await refusal(at.workspaces.released(ref)), 500);
    writeFileSync(join(files, "..", "released.json"), JSON.stringify({ ...first, manifest: manifestOf(SECOND, "b") }));
    assert.equal(await refusal(at.workspaces.released(ref)), 500);
  } finally {
    at.done();
  }
});

test("a record of a release that a release before 10.0.26 left, of no manifest, is read with the bucket's of the workspace's current snapshot, where it is the one recorded or one compacted from it; as none where it is another; and refused, to ask again, while the bucket does not answer", async () => {
  const at = workspacesNode();
  try {
    const ref = { environment: "main", workspace: "fs-released" };
    const recorded = { snapshot: FIRST, release: RELEASE, memoryLimit: "4Gi" };
    writeFileSync(join(at.files("fs-released"), "..", "released.json"), JSON.stringify(recorded));
    const released = () => Effect.runPromise(at.workspaces.released(ref));
    assert.equal(await released(), null);
    at.bucket.current.set("fs-released", manifestOf(FIRST, "a"));
    assert.deepEqual(await released(), { ...recorded, manifest: manifestOf(FIRST, "a") });
    at.bucket.current.set("fs-released", manifestOf(SECOND, "b", FIRST));
    assert.deepEqual(await released(), { ...recorded, manifest: manifestOf(SECOND, "b", FIRST) });
    for (const other of [manifestOf(SECOND, "b"), { ...manifestOf(FIRST, "a"), release: "20260921.0-eaucoin.7" }]) {
      at.bucket.current.set("fs-released", other);
      assert.equal(await released(), null);
    }
    at.bucket.fails = true;
    assert.equal(await refusal(at.workspaces.released(ref)), 503);
  } finally {
    at.done();
  }
});

test("a workspace's record of its release is read with the compaction its node's agent recorded of that snapshot, whose manifest it restores; one of another snapshot, as a compaction of one it was released into before written late is, of another release or workspace, or no record of one, is read with none", async () => {
  const at = workspacesNode();
  try {
    const ref = { environment: "main", workspace: "fs-released" };
    const files = at.files("fs-released");
    const released = { snapshot: SECOND, release: RELEASE, manifest: manifestOf(SECOND, "b"), pod: "pool-0" };
    await Effect.runPromise(at.workspaces.setReleased(ref, released));
    // A compaction of the snapshot it was released into before, recorded after this release's record: of none it is released into.
    const late = { from: FIRST, manifest: manifestOf("20261017T123000000Z-0000000c", "c", FIRST) };
    await Effect.runPromise(at.workspaces.setCompacted(ref, late));
    assert.deepEqual(await Effect.runPromise(at.workspaces.released(ref)), released);
    // A compaction of this one: its manifest the compaction's, the rest the record's.
    const compacted = { from: SECOND, manifest: manifestOf("20261017T133000000Z-0000000d", "d", SECOND) };
    await Effect.runPromise(at.workspaces.setCompacted(ref, compacted));
    assert.deepEqual(await Effect.runPromise(at.workspaces.released(ref)), { ...released, manifest: compacted.manifest });
    assert.deepEqual(readdirSync(join(files, "..")).sort(), ["compacted.json", "files", "released.json"]);
    // Released into another since, the compaction is of none it is released into.
    const third = { snapshot: "20261017T140000000Z-0000000e", release: RELEASE, manifest: manifestOf("20261017T140000000Z-0000000e", "e") };
    await Effect.runPromise(at.workspaces.setReleased(ref, third));
    assert.deepEqual(await Effect.runPromise(at.workspaces.released(ref)), third);
    // One of another release, or another workspace's, or that is none, is read with none.
    await Effect.runPromise(at.workspaces.setReleased(ref, released));
    for (const written of [{ ...compacted, manifest: { ...compacted.manifest, release: "20260921.0-eaucoin.9" } }, { ...compacted, manifest: { ...compacted.manifest, workspace: "fs-other" } }, { from: SECOND }]) {
      writeFileSync(join(files, "..", "compacted.json"), JSON.stringify(written));
      assert.deepEqual(await Effect.runPromise(at.workspaces.released(ref)), released);
    }
    // Recorded of another workspace's compaction, or of one that is not compacted from the snapshot it names, refused.
    assert.equal(await refusal(at.workspaces.setCompacted(ref, { ...compacted, manifest: { ...compacted.manifest, workspace: "fs-other" } })), 400);
    assert.equal(await refusal(at.workspaces.setCompacted({ environment: "main", workspace: "fs-never" }, { ...compacted, manifest: { ...compacted.manifest, workspace: "fs-never" } })), 404);
  } finally {
    at.done();
  }
});

test("a clone that fails, or is interrupted, as it is made leaves nothing of its target, so that it is asked again as the first time", async () => {
  const at = workspacesNode();
  try {
    const source = { environment: "main", workspace: "fs-source" };
    await Effect.runPromise(at.workspaces.create(source, 1024 ** 3));
    writeFileSync(join(at.workspacesRoot, "main", "fs-source", "files", "workspace", "kept"), "from the source");
    const fork = { environment: "main", workspace: "fs-fork" };
    const target = join(at.workspacesRoot, "main", "fs-fork");
    const quotaOfFork = () => at.juicefsCalls().filter((call) => call.startsWith("quota delete redis://valkey.alasio.svc:6379/1 --path /main/fs-fork "));
    // Failing as it has begun: nothing of the target left, its quota deleted.
    at.clones("fails");
    assert.ok((await Effect.runPromise(Effect.exit(at.workspaces.clone(source, fork, 1024 ** 3))))._tag === "Failure");
    assert.equal(existsSync(target), false);
    assert.equal(quotaOfFork().length, 1);
    // Interrupted as it runs: nothing of the target left.
    at.clones("holds");
    await Effect.runPromise(Effect.gen(function*() {
      const cloning = yield* Effect.forkChild(at.workspaces.clone(source, fork, 1024 ** 3));
      while (!existsSync(join(target, "files"))) yield* Effect.sleep("20 millis");
      yield* Fiber.interrupt(cloning);
    }));
    assert.equal(existsSync(target), false);
    // Asked again: made whole, as the first time.
    at.clones("succeed");
    await Effect.runPromise(at.workspaces.clone(source, fork, 1024 ** 3));
    assert.equal(readFileSync(join(target, "files", "workspace", "kept"), "utf8"), "from the source");
    assert.equal((await Effect.runPromise(at.workspaces.quota(fork)))?.capacityBytes, 1024 ** 3);
  } finally {
    at.done();
  }
});

test("a clone's target an agent left half-made, as one killed as it cloned leaves, is made again; one another node's agent may clone still, or a workspace, is not", async () => {
  const at = workspacesNode();
  try {
    const source = { environment: "main", workspace: "fs-source" };
    await Effect.runPromise(at.workspaces.create(source, 1024 ** 3));
    writeFileSync(join(at.workspacesRoot, "main", "fs-source", "files", "workspace", "kept"), "from the source");
    /** `workspace`'s target left as an agent left it: marked as `node`'s clone since `atMs`, or, without a mark, empty; part of its files made. */
    const left = (workspace: string, mark: { readonly node: string; readonly atMs: number } | null) => {
      const target = join(at.workspacesRoot, "main", workspace);
      mkdirSync(target, { recursive: true });
      if (mark === null) return target;
      writeFileSync(join(target, CLONING_FILE), JSON.stringify(mark));
      mkdirSync(join(target, "files", "workspace"), { recursive: true });
      writeFileSync(join(target, "files", "workspace", "half"), "half of it");
      return target;
    };
    /** Cloned into `workspace`, made whole: its source's files, none of what was left, no mark, its quota set. */
    const cloned = async (workspace: string) => {
      const target = join(at.workspacesRoot, "main", workspace);
      await Effect.runPromise(at.workspaces.clone(source, { environment: "main", workspace }, 1024 ** 3));
      assert.equal(readFileSync(join(target, "files", "workspace", "kept"), "utf8"), "from the source");
      assert.equal(existsSync(join(target, "files", "workspace", "half")), false);
      assert.equal(existsSync(join(target, CLONING_FILE)), false);
      assert.equal((await Effect.runPromise(at.workspaces.quota({ environment: "main", workspace })))?.capacityBytes, 1024 ** 3);
    };
    const longAgo = Date.now() - ABANDONED_CLONE_AFTER_MS - 1_000;
    // Left empty, as an agent killed as it began leaves it.
    left("fs-empty", null);
    await cloned("fs-empty");
    // Marked by this node's agent, which clones it no more: as an agent killed as it cloned, and started again, leaves it.
    left("fs-killed", { node: hostname(), atMs: Date.now() });
    await cloned("fs-killed");
    // Marked by another node's agent longer ago than a clone may take: that agent is gone.
    left("fs-gone", { node: "node-other", atMs: longAgo });
    await cloned("fs-gone");
    // Marked by another node's agent lately, which may clone it still: refused, and left as it is; so too one in its last
    // seconds, its copy running to its change's bound, past the bound its quota's repairs are cut to.
    assert.ok(ABANDONED_CLONE_AFTER_MS > CHANGE_BOUNDS.operation);
    for (const [workspace, atMs] of [["fs-other", Date.now()], ["fs-other-late", Date.now() - CHANGE_BOUNDS.operation + 5_000]] as const) {
      const other = left(workspace, { node: "node-other", atMs });
      assert.equal(await refusal(at.workspaces.clone(source, { environment: "main", workspace }, 1024 ** 3)), 409, workspace);
      assert.equal(readFileSync(join(other, "files", "workspace", "half"), "utf8"), "half of it");
    }
    // A workspace, whole, unmarked: refused, as one there already.
    assert.equal(await refusal(at.workspaces.clone(source, { environment: "main", workspace: "fs-killed" }, 1024 ** 3)), 409);
    // Cloned by this agent now: refused, as another's clone of it runs.
    at.clones("holds");
    await Effect.runPromise(Effect.gen(function*() {
      const cloning = yield* Effect.forkChild(at.workspaces.clone(source, { environment: "main", workspace: "fs-now" }, 1024 ** 3));
      while (!existsSync(join(at.workspacesRoot, "main", "fs-now", "files"))) yield* Effect.sleep("20 millis");
      assert.equal(yield* Effect.promise(() => refusal(at.workspaces.clone(source, { environment: "main", workspace: "fs-now" }, 1024 ** 3))), 409);
      at.clones("succeed");
      yield* Fiber.join(cloning);
    }));
    assert.equal(readFileSync(join(at.workspacesRoot, "main", "fs-now", "files", "workspace", "kept"), "utf8"), "from the source");
  } finally {
    at.done();
  }
});

test("a clone whose quota cannot be counted anew once it is whole is kept, and succeeds, its count left to the daily quota check", async () => {
  const at = workspacesNode();
  try {
    const source = { environment: "main", workspace: "fs-source" };
    await Effect.runPromise(at.workspaces.create(source, 1024 ** 3));
    writeFileSync(join(at.workspacesRoot, "main", "fs-source", "files", "workspace", "kept"), "from the source");
    const fork = { environment: "main", workspace: "fs-fork" };
    at.checksFail(true);
    await Effect.runPromise(at.workspaces.clone(source, fork, 1024 ** 3));
    at.checksFail(false);
    assert.equal(readFileSync(join(at.workspacesRoot, "main", "fs-fork", "files", "workspace", "kept"), "utf8"), "from the source");
    assert.equal((await Effect.runPromise(at.workspaces.quota(fork)))?.capacityBytes, 1024 ** 3);
  } finally {
    at.done();
  }
});

test("a clone whose quota's repairs would run past its bound, as each check of a large tree may take JuiceFS's command's bound, ends within it, whole, its count left to the daily quota check", { timeout: 30_000 }, async () => {
  const at = workspacesNode({ cloneWithinMs: 1_000 });
  try {
    const source = { environment: "main", workspace: "fs-source" };
    await Effect.runPromise(at.workspaces.create(source, 1024 ** 3));
    writeFileSync(join(at.workspacesRoot, "main", "fs-source", "files", "workspace", "kept"), "from the source");
    const fork = { environment: "main", workspace: "fs-fork" };
    // Every check, its repairs' among them, held: as long as QUOTA_REPAIRS of them, each twice JuiceFS's bound, take.
    at.checksHold(true);
    const begun = Date.now();
    const cloned = Effect.runPromise(at.workspaces.clone(source, fork, 1024 ** 3)).then(() => Date.now() - begun);
    const tookMs = await Promise.race([cloned, new Promise<null>((resolve) => setTimeout(() => resolve(null), 5_000))]);
    at.checksHold(false);
    await cloned;
    assert.ok(tookMs !== null && tookMs >= 1_000, `the clone took ${tookMs} ms, against its bound of 1000 ms`);
    assert.equal(readFileSync(join(at.workspacesRoot, "main", "fs-fork", "files", "workspace", "kept"), "utf8"), "from the source");
    assert.equal(existsSync(join(at.workspacesRoot, "main", "fs-fork", CLONING_FILE)), false);
    assert.equal((await Effect.runPromise(at.workspaces.quota(fork)))?.capacityBytes, 1024 ** 3);
  } finally {
    at.done();
  }
});

test("nothing is made, cloned, attached or recorded where workspace storage is not mounted at the root, as for the moment its mount is handed over, nor written beneath it", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-there");
    at.pod("pool-0");
    at.storage.mounted = false;
    const ref = { environment: "main", workspace: "fs-new" };
    assert.equal(await refusal(at.workspaces.create(ref, 1024 ** 3)), 503);
    assert.equal(existsSync(join(at.workspacesRoot, "main", "fs-new")), false);
    assert.equal(await refusal(at.workspaces.clone({ environment: "main", workspace: "fs-there" }, ref, 1024 ** 3)), 503);
    assert.equal(await refusal(at.workspaces.attach({ environment: "main", workspace: "fs-there" }, "pool-0", "token", {})), 503);
    assert.deepEqual(at.mounts, []);
    const snapshot = "20261017T120000000Z-0000000a";
    const manifest = { environment: "main", workspace: "fs-there", snapshot, release: "r", cpuFeatures: [], podTemplate: {}, layers: [{ digest: "a".repeat(64), files: [] }], bytes: 0, takenAt: "2026-10-17T12:00:00.000Z", pauseMs: 0, uploadMs: 0 };
    assert.equal(await refusal(at.workspaces.setReleased({ environment: "main", workspace: "fs-there" }, { snapshot, release: "r", manifest })), 503);
    assert.equal(await refusal(at.workspaces.setCompacted({ environment: "main", workspace: "fs-there" }, { from: "20261017T110000000Z-00000009", manifest: { ...manifest, compactedFrom: "20261017T110000000Z-00000009" } })), 503);
    assert.deepEqual(at.juicefsCalls(), []);
    // Mounted again: made.
    at.storage.mounted = true;
    await Effect.runPromise(at.workspaces.create(ref, 1024 ** 3));
    assert.ok(existsSync(join(at.workspacesRoot, "main", "fs-new", "files", "workspace")));
  } finally {
    at.done();
  }
});

test("bayma of a bound pod of a pool on this node is told to go on with its stop, by its hook run in its container, and no other container nor pod's is", async () => {
  const at = workspacesNode();
  try {
    at.pod("pool-0", "alasio-sessions");
    const pod = (name: string, container = "bayma", namespace = "alasio-sessions") => ({ "io.kubernetes.cri.sandbox-namespace": namespace, "io.kubernetes.cri.sandbox-name": name, "io.kubernetes.cri.container-name": container });
    for (const [id, annotations] of [["c-bayma", pod("pool-0")], ["c-other", pod("pool-0", "sidecar")], ["c-elsewhere", pod("other-0")]] as const) {
      at.running.add(id);
      at.annotations.set(id, annotations);
    }
    const hook = ["node", "--no-memory-reducer", "--expose-gc", "/opt/bayma/bayma.js", "sandbox-hook", "stop", "--state-dir", "/attach/ws/home/.bayma"];
    const stop = (containerId: string, of = "pool-0", argv: readonly string[] = hook) => at.workspaces.stop({ namespace: "alasio-sessions", pod: of, containerId, hook: argv });
    await Effect.runPromise(stop("c-bayma"));
    assert.deepEqual(at.execs, [`r c-bayma ${hook.join(" ")}`]);
    // Not its pod's bayma; not the pod it says; of no pool here, as kubelet made it no directory; a hook but stop's; a container that runs not.
    assert.equal(await refusal(stop("c-other")), 403);
    assert.equal(await refusal(stop("c-bayma", "pool-1")), 403);
    assert.equal(await refusal(stop("c-elsewhere", "other-0")), 403);
    assert.equal(await refusal(stop("c-bayma", "pool-0", ["sh", "-c", "rm -rf /"])), 400);
    assert.equal(await refusal(stop("c-gone")), 404);
    assert.equal(at.execs.length, 1);
    // A hook that fails, its failure said.
    at.hooks.fail = true;
    assert.equal(await refusal(stop("c-bayma")), 502);
  } finally {
    at.done();
  }
});

test("the sandbox of a bound pod's bayma of a pool on this node is told to write its files through, by sync run in its container, and no other container nor pod's is", async () => {
  const at = workspacesNode();
  try {
    at.pod("pool-0", "alasio-sessions");
    const pod = (name: string, container = "bayma", namespace = "alasio-sessions") => ({ "io.kubernetes.cri.sandbox-namespace": namespace, "io.kubernetes.cri.sandbox-name": name, "io.kubernetes.cri.container-name": container });
    for (const [id, annotations] of [["c-bayma", pod("pool-0")], ["c-other", pod("pool-0", "sidecar")], ["c-elsewhere", pod("other-0")]] as const) {
      at.running.add(id);
      at.annotations.set(id, annotations);
    }
    const sync = (containerId: string, of = "pool-0") => at.workspaces.sync({ namespace: "alasio-sessions", pod: of, containerId });
    await Effect.runPromise(sync("c-bayma"));
    assert.deepEqual(at.execs, ["r c-bayma sync"]);
    // Not its pod's bayma; not the pod it says; of no pool here; a container that runs not.
    assert.equal(await refusal(sync("c-other")), 403);
    assert.equal(await refusal(sync("c-bayma", "pool-1")), 403);
    assert.equal(await refusal(sync("c-elsewhere", "other-0")), 403);
    assert.equal(await refusal(sync("c-gone")), 404);
    assert.equal(at.execs.length, 1);
    // One that fails, its failure said.
    at.hooks.fail = true;
    assert.equal(await refusal(sync("c-bayma")), 502);
  } finally {
    at.done();
  }
});

test("a sweep detaches the directory of each pod the cluster no longer has on the node, a session's workspace mounted into it or a harness's binding written for it alike, once it has not changed for its grace and no process of runsc's runs for its pod's containers; one whose pod is there, one changed lately, and one whose sandbox runs still are kept, the last detached once it has ended", async () => {
  const at = workspacesNode({ orphanGraceMs: 60_000 });
  try {
    const owner = { uid: process.getuid?.() ?? 1000, gid: process.getgid?.() ?? 1000 };
    at.files("fs-abc123");
    for (const pod of ["gone-0", "kept-0", "young-0", "running-0", "odd-0"]) {
      at.pod(pod);
      await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, pod, "t", {}));
    }
    at.pod("harness-codex-0", "alasio");
    await Effect.runPromise(at.workspaces.bindFree("alasio", "harness-codex-0", owner, "{}"));
    // What no attach wrote, in one of them.
    writeFileSync(join(at.attachRoot, "main", "odd-0", "other"), "");
    // Each but the young one last changed past its grace.
    const past = new Date(Date.now() - 120_000);
    for (const [namespace, pod] of [["main", "gone-0"], ["main", "kept-0"], ["main", "running-0"], ["main", "odd-0"], ["alasio", "harness-codex-0"]] as const) {
      const directory = join(at.attachRoot, namespace, pod);
      for (const name of readdirSync(directory)) if (name !== "ws") utimesSync(join(directory, name), past, past);
      utimesSync(directory, past, past);
    }
    // Its sandbox ending still, as kubelet ends a pod deleted with no grace after it has gone from the cluster: its pause
    // running on after its bayma ended; and another pod's, of the same name elsewhere, running on, which is no matter.
    const of = (pod: string, namespace = "main", type = "container") => ({ "io.kubernetes.cri.container-type": type, "io.kubernetes.cri.sandbox-namespace": namespace, "io.kubernetes.cri.sandbox-name": pod });
    at.annotations.set("container-0", of("running-0"));
    at.annotations.set("pause-0", of("running-0", "main", "sandbox"));
    at.annotations.set("other-0", of("gone-0", "other"));
    at.running.add("pause-0");
    at.running.add("other-0");
    // What the cluster has, of the namespaces whose pods were listed: none of another's, which is not swept.
    const present = new Map([["main", new Set(["kept-0"])], ["alasio", new Set<string>()]]);
    at.pod("unlisted-0", "other");
    utimesSync(join(at.attachRoot, "other", "unlisted-0"), past, past);
    const swept = await Effect.runPromise(at.workspaces.sweep(present));
    assert.deepEqual([[...swept.detached].sort(), swept.waiting], [["alasio/harness-codex-0", "main/gone-0", "main/odd-0"], ["main/running-0"]]);
    const there = (namespace: string, pod: string) => existsSync(join(at.attachRoot, namespace, pod));
    assert.deepEqual([there("main", "gone-0"), there("alasio", "harness-codex-0"), there("main", "kept-0"), there("main", "young-0"), there("main", "running-0")], [false, false, true, true, true]);
    // The odd one unmounted, its own file left, and left alone after.
    assert.deepEqual(readdirSync(join(at.attachRoot, "main", "odd-0")), ["other"]);
    assert.deepEqual(at.mounts.map((point) => point.split("/").at(-2)).sort(), ["kept-0", "running-0", "young-0"]);
    at.running.delete("pause-0");
    assert.deepEqual(await Effect.runPromise(at.workspaces.sweep(present)), { detached: ["main/running-0"], waiting: [] });
    assert.deepEqual(at.mounts.map((point) => point.split("/").at(-2)).sort(), ["kept-0", "young-0"]);
    // Nothing more, as long as the young one is young and the kept one's pod is there; nor ever of a namespace not listed.
    assert.deepEqual(await Effect.runPromise(at.workspaces.sweep(present)), { detached: [], waiting: [] });
    assert.equal(existsSync(join(at.attachRoot, "other", "unlisted-0")), true);
    assert.deepEqual([...await Effect.runPromise(at.workspaces.attachedNamespaces)].sort(), ["alasio", "main", "other"]);
  } finally {
    at.done();
  }
});

test("a sweep that cannot tell from runsc whether a pod gone runs still takes it to run, and detaches nothing of it until it can", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    at.pod("gone-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "gone-0", "t", {}));
    // Last changed past its grace, none as the node's clock may run behind its file system's.
    const directory = join(at.attachRoot, "main", "gone-0");
    const past = new Date(Date.now() - 120_000);
    for (const name of readdirSync(directory)) if (name !== "ws") utimesSync(join(directory, name), past, past);
    utimesSync(directory, past, past);
    at.runscFails.list = true;
    const present = new Map([["main", new Set<string>()]]);
    assert.deepEqual(await Effect.runPromise(at.workspaces.sweep(present)), { detached: [], waiting: ["main/gone-0"] });
    assert.equal(at.mounts.length, 1);
    at.runscFails.list = false;
    assert.deepEqual(await Effect.runPromise(at.workspaces.sweep(present)), { detached: ["main/gone-0"], waiting: [] });
    assert.deepEqual(at.mounts, []);
  } finally {
    at.done();
  }
});

test("a detach of a pod's directory that comes as a sweep detaches it waits for the sweep, then finds nothing to unmount, and both succeed", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    at.pod("gone-0");
    await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, "gone-0", "t", {}));
    // Last changed past its grace, none as the node's clock may run behind its file system's.
    const directory = join(at.attachRoot, "main", "gone-0");
    const past = new Date(Date.now() - 120_000);
    for (const name of readdirSync(directory)) if (name !== "ws") utimesSync(join(directory, name), past, past);
    utimesSync(directory, past, past);
    let release = () => {};
    at.unmounts.held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const unmounted = () => at.ran.filter((command) => command.startsWith("umount ")).length;
    // The sweep, as its pod has gone, unmounting what is attached into it...
    const sweeping = Effect.runPromise(at.workspaces.sweep(new Map([["main", new Set<string>()]])));
    while (unmounted() === 0) await new Promise((resolve) => setTimeout(resolve, 5));
    // ...as the gateway's detach comes, its binding released, its sandbox ended.
    const detaching = Effect.runPromise(at.workspaces.detach("main", "gone-0", ["c-gone"]));
    await new Promise((resolve) => setTimeout(resolve, 50));
    release();
    assert.deepEqual(await Promise.all([sweeping, detaching]), [{ detached: ["main/gone-0"], waiting: [] }, undefined]);
    assert.equal(unmounted(), 1);
    assert.equal(existsSync(directory), false);
  } finally {
    at.done();
  }
});

test("a mount point gone before its unmount came is taken as unmounted, as the node's mount table says after; one an unmount fails for that the table holds still fails the detach", async () => {
  const at = workspacesNode();
  try {
    at.files("fs-abc123");
    for (const pod of ["gone-0", "busy-0"]) {
      at.pod(pod);
      await Effect.runPromise(at.workspaces.attach({ environment: "main", workspace: "fs-abc123" }, pod, "t", {}));
    }
    let release = () => {};
    at.unmounts.held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const detaching = Effect.runPromise(at.workspaces.detach("main", "gone-0", []));
    while (!at.ran.includes(`umount -l ${join(at.attachRoot, "main", "gone-0", "ws")}`)) await new Promise((resolve) => setTimeout(resolve, 5));
    // Unmounted meanwhile, by another than this detach, whose umount then finds it not mounted.
    at.mounts.splice(at.mounts.indexOf(join(at.attachRoot, "main", "gone-0", "ws")), 1);
    release();
    await detaching;
    assert.equal(existsSync(join(at.attachRoot, "main", "gone-0")), false);
    at.busy.add(join(at.attachRoot, "main", "busy-0", "ws"));
    const failed = await Effect.runPromise(Effect.flip(at.workspaces.detach("main", "busy-0", [])));
    assert.match(failed.message, /target is busy/u);
    assert.equal(existsSync(join(at.attachRoot, "main", "busy-0", "token")), true);
  } finally {
    at.done();
  }
});
