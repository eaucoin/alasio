/**
 * The shard of the end-to-end run's suites (test/e2e/harness.ts) its environment selects,
 * and where it makes its cluster, as CI's end-to-end jobs select each; the lines of a node's
 * logs its failure dump keeps as errors; the configuration the
 * upgrade shard upgrades with; how each shard's installations scale alasio, and how the upgrade
 * shard wakes the release before's, and says whether it did; and the Telegram
 * stand-in's reading of what is sent it as a form, as Grafana sends its alerts; and the credentials
 * a failed command's error hides.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { alasioScaleOf, alasioWaking, benchCpuOf, benchMemoryOf, copyOnWriteOf, describeAlasioWaking, LOGGED_ERROR, runsShard, shardOf, SHARDS, targetOf, withoutBearers } from "./e2e/harness.ts";
import { overlaid } from "./e2e/release-config.ts";
import { createTelegramStub } from "./e2e/telegram-stub.ts";

test("ALASIO_E2E_SHARD names a shard of the suites, and every suite unset or empty", () => {
  assert.equal(shardOf("sessions"), "sessions");
  assert.equal(shardOf("workspaces"), "workspaces");
  assert.equal(shardOf("neon"), "neon");
  assert.equal(shardOf("telemetry"), "telemetry");
  assert.equal(shardOf("branches"), "branches");
  assert.equal(shardOf("scaling"), "scaling");
  assert.equal(shardOf("snapshots"), "snapshots");
  assert.equal(shardOf("upgrade"), "upgrade");
  assert.equal(shardOf("bench"), "bench");
  assert.equal(shardOf(undefined), undefined);
  assert.equal(shardOf(""), undefined);
});

test("a run of a shard runs its suites alone, and a run of none every suite but the snapshots, tiers, hold, soak, upgrade, agents, wake and bench shards'", () => {
  assert.deepEqual(SHARDS.filter((shard) => runsShard("neon", shard)), ["neon"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("snapshots", shard)), ["snapshots"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("tiers", shard)), ["tiers"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("hold", shard)), ["hold"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("soak", shard)), ["soak"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("upgrade", shard)), ["upgrade"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("agents", shard)), ["agents"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("wake", shard)), ["wake"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard("bench", shard)), ["bench"]);
  assert.deepEqual(SHARDS.filter((shard) => runsShard(undefined, shard)), ["sessions", "workspaces", "neon", "telemetry", "branches", "scaling"]);
});

test("a node's logs are read for its errors as k3s, containerd, stargz-snapshotter's daemon and kubelet log them, and for no other line", () => {
  const errors = [
    `time="2026-10-16T13:20:01Z" level=error msg="failed to get CA certs: Get \\"https://172.30.0.2:6443/cacerts\\": dial tcp 172.30.0.2:6443: connect: connection refused"`,
    `time="2026-10-16T13:20:01Z" level=fatal msg="Error: failed to start containerd"`,
    "E1016 13:20:01.123456     118 kubelet.go:2412] \"Container runtime network not ready\"",
    "F1016 13:20:01.123456     118 server.go:310] failed to run Kubelet",
    `{"error":"connection refused","level":"error","msg":"failed to restore remote snapshot","time":"2026-10-20T21:35:40Z"}`,
  ];
  const others = [
    `time="2026-10-16T13:20:01Z" level=info msg="Waiting for control-plane node to register"`,
    `time="2026-10-16T13:20:01Z" level=warning msg="Error ensuring node password secret"`,
    "I1016 13:20:01.123456     118 kubelet.go:2412] \"Starting kubelet\"",
    "W1016 13:20:01.123456     118 sysinfo.go:203] Nodes topology is not available",
    "I1016 13:20:01.123456     118 kuberuntime_manager.go:1050] \"Pulled\" image=\"registry.local/app:E2024\"",
    `{"level":"info","msg":"remote snapshot restored","time":"2026-10-20T21:35:41Z"}`,
  ];
  assert.deepEqual(errors.filter((line) => !LOGGED_ERROR.test(line)), []);
  assert.deepEqual(others.filter((line) => LOGGED_ERROR.test(line)), []);
});

test("BENCH_COW asks a run's cluster for copy-on-write saves when on, none when off, unset or empty, and refuses any other value", () => {
  assert.deepEqual([copyOnWriteOf("on"), copyOnWriteOf("off"), copyOnWriteOf(""), copyOnWriteOf(undefined)], [true, false, false, false]);
  assert.throws(() => copyOnWriteOf("yes"), /BENCH_COW is yes, not on or off/u);
});

test("BENCH_MEMORY gives the benchmark's instances its limit in Mi or Gi, 5Gi where unset or empty, and refuses any other value", () => {
  assert.deepEqual([benchMemoryOf("2Gi"), benchMemoryOf("1536Mi"), benchMemoryOf(""), benchMemoryOf(undefined)], ["2Gi", "1536Mi", "5Gi", "5Gi"]);
  for (const value of ["2G", "0Gi", "2.5Gi", "Gi", "2 Gi"]) assert.throws(() => benchMemoryOf(value), new RegExp(`BENCH_MEMORY is ${value.replace(".", "\\.")}, not a whole number of Mi or Gi`, "u"));
});

test("BENCH_CPU gives the benchmark's instances a whole number of CPUs, 2 where unset or empty, and refuses any other value", () => {
  assert.deepEqual([benchCpuOf("4"), benchCpuOf(""), benchCpuOf(undefined)], ["4", "2", "2"]);
  for (const value of ["0", "1.5", "2000m", "x"]) assert.throws(() => benchCpuOf(value), /not a whole number of CPUs/u);
});

test("a shard there is not is refused, with those there are", () => {
  assert.throws(() => shardOf("kubernetes"), { message: "ALASIO_E2E_SHARD is kubernetes, not one of sessions, workspaces, neon, telemetry, branches, scaling, snapshots, tiers, hold, soak, upgrade, agents, wake, bench" });
});

test("the upgrade shard's install configuration is laid over the one alasio init wrote, keeping what only that has", () => {
  const written = { host: { user: "1000:1000", home: "/home/operator" }, images: { alasio: { repository: "old", tag: "6.0.0" }, pullPolicy: "IfNotPresent" }, alasio: { env: { A: "1" } } };
  const release = { images: { alasio: { repository: "new", tag: "e2e" } }, alasio: { env: { B: "2" } }, sessions: { storage: { size: "1Gi" } } };
  assert.deepEqual(overlaid(written, release), {
    host: { user: "1000:1000", home: "/home/operator" },
    images: { alasio: { repository: "new", tag: "e2e" }, pullPolicy: "IfNotPresent" },
    alasio: { env: { A: "1", B: "2" } },
    sessions: { storage: { size: "1Gi" } },
  });
  assert.deepEqual(overlaid({ list: [1, 2] }, { list: [3] }), { list: [3] });
});

test("alasio runs under every suite that reaches its pod: fixed at one, or, at the default scale, the release before's let run past the end of any run", () => {
  for (const shard of [undefined, ...SHARDS.filter((name) => name !== "upgrade")]) assert.deepEqual(alasioScaleOf("release", shard).scaling, { min: 1, max: 1 }, shard);
  // The upgrade shard's at the default scale, the release before's and, as the cut-over carries what it has, this checkout's after it.
  const previous = alasioScaleOf("previous", "upgrade");
  assert.equal(previous.scaling, undefined);
  assert.deepEqual(alasioScaleOf("release", "upgrade"), {});
  assert.ok((previous.cooldownSeconds ?? 300) >= 24 * 60 * 60, `the release before's alasio sleeps ${previous.cooldownSeconds ?? 300} s after its last update`);
  // Back to none within the run where a suite lets it sleep.
  assert.deepEqual([alasioScaleOf("release", "agents").cooldownSeconds, alasioScaleOf("release", "wake").cooldownSeconds], [30, 30]);
});

test("the release before's alasio is woken where KEDA has put it to sleep, and waited for until KEDA has seen it active and a pod of it runs, as KEDA puts one never seen active to sleep whatever its cooldown", () => {
  // Asleep, as KEDA's first look put it: whether it ever saw it active or not.
  assert.equal(alasioWaking({ seenActive: false, replicas: 0, running: false }), "wake");
  assert.equal(alasioWaking({ seenActive: true, replicas: 0, running: false }), "wake");
  // Running, but never seen active: asleep at KEDA's next look, unless it sees it active then.
  assert.equal(alasioWaking({ seenActive: false, replicas: 1, running: true }), "wait");
  // Woken, its pod starting.
  assert.equal(alasioWaking({ seenActive: true, replicas: 1, running: false }), "wait");
  assert.equal(alasioWaking({ seenActive: true, replicas: 1, running: true }), "awake");
});

test("the upgrade shard says, every run, whether the release before's alasio was asleep and whether it woke it, so a run shows whether that path ran", () => {
  assert.equal(
    describeAlasioWaking({ replicas: 0, seenActive: false, wokenInMs: 41_250, waitedMs: 52_000 }),
    "the release before's alasio was asleep (0 replicas): woke it through /service in 41250 ms",
  );
  assert.equal(
    describeAlasioWaking({ replicas: 1, seenActive: true, wokenInMs: null, waitedMs: 120 }),
    "the release before's alasio was awake (1 replica): no wake needed, running within 120 ms",
  );
  assert.equal(
    describeAlasioWaking({ replicas: 1, seenActive: false, wokenInMs: 30_000, waitedMs: 45_000 }),
    "the release before's alasio was awake (1 replica), KEDA not yet having seen it active: woke it through /service in 30000 ms",
  );
});

test("ALASIO_E2E_TARGET makes the cluster in Docker unless it names the host, and refuses another", () => {
  assert.equal(targetOf(undefined), "docker");
  assert.equal(targetOf(""), "docker");
  assert.equal(targetOf("docker"), "docker");
  assert.equal(targetOf("host"), "host");
  assert.throws(() => targetOf("local"), { message: "ALASIO_E2E_TARGET is local, not host or docker" });
});

test("the Telegram stand-in records a form's fields as text, and its files by their size", async () => {
  const stub = createTelegramStub();
  await new Promise<void>((resolve) => stub.server.listen(0, "127.0.0.1", resolve));
  try {
    // A server listening on a TCP port has an address of its own.
    const base = `http://127.0.0.1:${(stub.server.address() as AddressInfo).port}`;
    const alert = new FormData();
    alert.set("chat_id", "1001");
    alert.set("text", "**Firing**: turns are failing");
    alert.set("parse_mode", "Markdown");
    assert.equal((await fetch(`${base}/bot123:token/sendMessage`, { method: "POST", body: alert })).status, 200);
    const photo = new FormData();
    photo.set("chat_id", "1002");
    photo.set("photo", new Blob([new Uint8Array(5)]), "graph.png");
    assert.equal((await fetch(`${base}/bot123:token/sendPhoto`, { method: "POST", body: photo })).status, 200);
    assert.deepEqual(stub.calls().calls.map(({ method, payload }) => [method, payload]), [
      ["sendMessage", { chat_id: "1001", text: "**Firing**: turns are failing", parse_mode: "Markdown" }],
      ["sendPhoto", { chat_id: "1002", multipartBytes: 5 }],
    ]);
  } finally {
    stub.server.close();
  }
});

test("the Telegram stand-in hands a release before the webhook's its updates by getUpdates, and refuses that once a webhook is registered, as Telegram does", async () => {
  const stub = createTelegramStub();
  await new Promise<void>((resolve) => stub.server.listen(0, "127.0.0.1", resolve));
  try {
    // A server listening on a TCP port has an address of its own.
    const base = `http://127.0.0.1:${(stub.server.address() as AddressInfo).port}`;
    const call = async (method: string, body: object) => {
      const answer = await fetch(`${base}/bot123:token/${method}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
      return { status: answer.status, body: (await answer.json()) as { result?: { update_id: number; message?: { text?: string } }[]; description?: string } };
    };
    await fetch(`${base}/control/message`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ text: "polled" }) });
    const polled = await call("getUpdates", { offset: 0, timeout: 1 });
    assert.deepEqual(polled.body.result?.map(({ message }) => message?.text), ["polled"]);
    // Confirmed by the next offset, and gone.
    assert.deepEqual((await call("getUpdates", { offset: (polled.body.result?.[0]?.update_id ?? 0) + 1, timeout: 0 })).body.result, []);
    // Unrecorded, as alasio's calls are what the tests read.
    assert.deepEqual(stub.calls().calls.map(({ method }) => method), []);
    assert.equal((await call("setWebhook", { url: "https://127.0.0.1:9/telegram/main/route", secret_token: "s" })).status, 200);
    const refused = await call("getUpdates", { offset: 0, timeout: 0 });
    assert.deepEqual([refused.status, refused.body.description], [409, "Conflict: can't use getUpdates method while webhook is active; use deleteWebhook to delete the webhook first"]);
  } finally {
    stub.server.close();
  }
});

test("the Telegram stand-in, started again on what it kept, has the webhook, the updates and the calls it had, as Telegram forgets nothing of a bot's", async () => {
  const dir = mkdtempSync(join(tmpdir(), "telegram-stub-"));
  const state = join(dir, "held.json");
  const started = async () => {
    const stub = createTelegramStub({ state });
    await new Promise<void>((resolve) => stub.server.listen(0, "127.0.0.1", resolve));
    // A server listening on a TCP port has an address of its own.
    const base = `http://127.0.0.1:${(stub.server.address() as AddressInfo).port}`;
    const call = async (method: string, body: object) => (await (await fetch(`${base}/bot123:token/${method}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) })).json()) as { result: { url?: string; pending_update_count?: number } };
    const queued = async (text: string) => ((await (await fetch(`${base}/control/message`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ text }) })).json()) as { message: { message_id: number } }).message;
    return { stub, call, queued };
  };
  try {
    const first = await started();
    // A webhook no one answers at, so what is queued waits.
    await first.call("setWebhook", { url: "https://127.0.0.1:9/telegram/main/route", secret_token: "s" });
    const before = await first.queued("before");
    first.stub.server.close();
    const again = await started();
    try {
      const info = await again.call("getWebhookInfo", {});
      assert.deepEqual([info.result.url, info.result.pending_update_count], ["https://127.0.0.1:9/telegram/main/route", 1]);
      assert.deepEqual(again.stub.calls().calls.map(({ method }) => method), ["setWebhook", "getWebhookInfo"]);
      assert.ok((await again.queued("after")).message_id > before.message_id);
    } finally {
      again.stub.server.close();
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a failed command's error hides a bearer credential and a signed token, and nothing else", () => {
  const signed = "eyJrZXkiOiJzZXNzaW9uZnM6ZnMtMSIsImV4cGlyZXMiOjF9.lI3d8sX6G-XrOuBM2K4QASSqcvqkoepdXerTlH0HHw0";
  assert.equal(
    withoutBearers(`node driver.mjs probe --header Authorization: Bearer ${signed} --session s exited with 1: failed`),
    "node driver.mjs probe --header Authorization: Bearer <hidden> --session s exited with 1: failed",
  );
  assert.equal(withoutBearers("curl -H 'authorization: bearer abc~+/=.def_-' x"), "curl -H 'authorization: bearer <hidden>' x");
  assert.equal(withoutBearers(`sh -c curl sh ${signed} /release in alasio/pod exited with 7`), "sh -c curl sh <hidden> /release in alasio/pod exited with 7");
  assert.equal(withoutBearers("node -e count in alasio/pod exited with 1: no such pod"), "node -e count in alasio/pod exited with 1: no such pod");
});
