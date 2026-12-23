/**
 * The node agent's freezes (src/node-agent/freeze.ts): a pod's sandbox paused and resumed through
 * containerd's task API, over its socket, a stand-in of containerd's serving it as containerd does,
 * its tasks' state runsc's stand-in's, and the events of each; and the agent's routes that ask them.
 * The stand-in reads and writes containerd's messages by a protobuf reader and writer of the test's
 * own, never the agent's, so a field the agent numbers wrongly is not read back as it wrote it.
 */
import { added, collected } from "./support/metrics.ts";
import { endedSpan } from "./support/spans.ts";

import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { afterEach, test } from "node:test";

import { Metadata, Server, ServerCredentials, type ServerUnaryCall, type ServerWritableStream } from "@grpc/grpc-js";
import { Effect, Exit, Fiber, Scope } from "effect";

import { envelopeOf, makeContainerdTasks, PAUSED_TOPIC, RESUMED_TOPIC } from "../src/node-agent/containerd.ts";
import { deletionBeganAt, evicting, FREEZES, type FreezesCluster, frozenOf, makeFreezes, observeReclaims, openedUnits, RECLAIMS, reclaimedOf, RESUME_TRIES } from "../src/node-agent/freeze.ts";
import type { HostCommands } from "../src/node-agent/host.ts";
import { RUNSC_ROOT } from "../src/node-agent/names.ts";
import { RECLAIM_SHORT_CHUNKS } from "../src/node-agent/reclaim.ts";
import { makeRunsc } from "../src/node-agent/runsc.ts";
import { serveNodeAgent } from "../src/node-agent/server.ts";
import type { NodeAgent } from "../src/node-agent/agent.ts";
import type { Workspaces } from "../src/node-agent/workspaces.ts";
import { TracingLayer } from "../src/telemetry/index.ts";
import { fakeReleases, POD_UID } from "./support/fake-runsc.ts";

const RELEASE = "20261102.0-eaucoin.10";
const NAMESPACE = "alasio-sessions";
const POD = "sandboxes-none-0aaa";

/** What each test opened, closed as it ends, however it came out. */
const closing: (() => Promise<void> | void)[] = [];
afterEach(async () => {
  for (const close of closing.splice(0).toReversed()) await close();
});

/** Protobuf as the test writes and reads it, of its own, for the stand-in of containerd: a varint, and length-delimited fields. */
const varint = (value: number): Buffer => {
  const bytes: number[] = [];
  for (let left = value; ; left = Math.floor(left / 128)) {
    if (left < 128) return Buffer.from([...bytes, left]);
    bytes.push((left % 128) + 128);
  }
};
const delimited = (field: number, value: string | Buffer): Buffer => {
  const bytes = typeof value === "string" ? Buffer.from(value) : value;
  return Buffer.concat([varint(field * 8 + 2), varint(bytes.length), bytes]);
};
/** The length-delimited fields of `message`, as text, by their numbers; varints read past. */
const read = (message: Buffer): Map<number, string[]> => {
  const fields = new Map<number, string[]>();
  let at = 0;
  const next = (): number => {
    let value = 0;
    for (let scale = 1; ; scale *= 128) {
      const byte = message[at++];
      assert.ok(byte !== undefined, "a varint is cut short");
      value += (byte % 128) * scale;
      if (byte < 128) return value;
    }
  };
  while (at < message.length) {
    const key = next();
    if (key % 8 === 0) {
      next();
      continue;
    }
    assert.equal(key % 8, 2, `field ${Math.floor(key / 8)} is of wire type ${key % 8}`);
    const length = next();
    fields.set(Math.floor(key / 8), [...(fields.get(Math.floor(key / 8)) ?? []), message.subarray(at, at + length).toString("utf8")]);
    at += length;
  }
  return fields;
};

/** The event `topic` of the container `id`, as containerd's Envelope holds it: its timestamp (1), namespace (2), topic (3), and an Any (4) of its event, whose container_id is its field 1. */
const envelope = (topic: string, id: string, type: string): Buffer =>
  Buffer.concat([
    delimited(1, Buffer.concat([varint(8), varint(9_999_999), varint(16), varint(123_456_789)])),
    delimited(2, "k8s.io"),
    delimited(3, topic),
    delimited(4, Buffer.concat([delimited(1, `containerd.events.${type}`), delimited(2, delimited(1, id))])),
  ]);

/**
 * A node of the test's own: runsc's stand-in, its pod's sandbox, of its pause container and its bayma's, both running; and a
 * stand-in of containerd on a socket, which pauses and resumes a task as runsc's state says it, and tells the events of each
 * to those subscribed to their topic, unless `silent`. A pause of a container in `failing` fails, refused, pausing nothing; one
 * in `late` pauses it, then answers past the agent's call's bound; one in `held` pauses it, then answers once `release` is
 * called, and a resume of one in `resumeHeld` so too; one of one in `resumeFailing` is refused, resuming nothing; a resume answers after `resumeMs`. Whether the agent's record of the pod was there as each pause was asked is kept
 * (`recordedAtPause`).
 */
async function freezingNode({ silent = false, failing = new Set<string>(), late = new Set<string>(), held = new Set<string>(), resumeHeld = new Set<string>(), resumeFailing = new Set<string>(), resumeMs = 0, callTimeoutMs = 300, cluster, reclaims }: { silent?: boolean; failing?: Set<string>; late?: Set<string>; held?: Set<string>; resumeHeld?: Set<string>; resumeFailing?: Set<string>; resumeMs?: number; callTimeoutMs?: number; cluster?: FreezesCluster; reclaims?: Parameters<typeof makeFreezes>[0]["reclaims"] } = {}) {
  const root = mkdtempSync(join(tmpdir(), "alasio-freeze-"));
  const releases = fakeReleases(root, [RELEASE]);
  for (const container of ["pause", "bayma"]) releases.runs(container, RELEASE, NAMESPACE, POD, true, []);
  releases.rooted("pause");
  const listed = makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE });
  // runsc as the agent asks it, its listings counted.
  let lists = 0;
  const runsc = { ...listed, containers: Effect.tap(listed.containers, () => Effect.sync(() => void (lists += 1))) };
  const socket = join(root, "containerd.sock");
  const dir = join(root, "frozen");
  const asked: string[] = [];
  const recordedAtPause: boolean[] = [];
  const answers: (() => void)[] = [];
  const subscribed = new Set<{ readonly call: ServerWritableStream<Buffer, Buffer>; readonly filters: string }>();
  const identity = (bytes: Buffer) => bytes;
  const method = (path: string, responseStream: boolean) => ({ path, requestStream: false, responseStream, requestSerialize: identity, requestDeserialize: identity, responseSerialize: identity, responseDeserialize: identity });
  const task = (name: "Pause" | "Resume", topic: string, type: string, status: string) => (call: ServerUnaryCall<Buffer, Buffer>, answer: (error: { code: number; details: string } | null, value?: Buffer) => void) => {
    // PauseTaskRequest and ResumeTaskRequest: container_id, field 1.
    const id = read(call.request).get(1)?.[0] ?? "";
    asked.push(`${name} ${id} in ${String(call.metadata.get("containerd-namespace")[0])}`);
    if (name === "Pause") recordedAtPause.push(existsSync(join(dir, `${NAMESPACE}_${POD}.json`)));
    if (name === "Pause" && failing.has(id)) return answer({ code: 2, details: `runsc could not pause ${id}` });
    if (name === "Resume" && resumeFailing.has(id)) return answer({ code: 2, details: `runsc could not resume ${id}` });
    // A resume of a task not paused refused, as runsc refuses it through the shim: NOT_FOUND where it is gone, FAILED_PRECONDITION where it runs.
    if (name === "Resume") {
      const now = releases.statusOf(id);
      if (now !== "paused") return answer(now === undefined ? { code: 5, details: `task ${id} not found` } : { code: 9, details: `cannot resume ${id}, ${now}` });
    }
    releases.held(id, status);
    if (!silent) for (const { call: each, filters } of subscribed) if (filters.includes(`topic=="${topic}"`)) each.write(envelope(topic, id, type));
    if (name === "Pause" && late.has(id)) return void setTimeout(() => answer(null, Buffer.alloc(0)), 1_000);
    if ((name === "Pause" && held.has(id)) || (name === "Resume" && resumeHeld.has(id))) return void answers.push(() => answer(null, Buffer.alloc(0)));
    if (name === "Resume" && resumeMs > 0) return void setTimeout(() => answer(null, Buffer.alloc(0)), resumeMs);
    answer(null, Buffer.alloc(0));
  };
  const server = new Server();
  server.addService({ Pause: method("/containerd.services.tasks.v1.Tasks/Pause", false), Resume: method("/containerd.services.tasks.v1.Tasks/Resume", false) }, {
    Pause: task("Pause", PAUSED_TOPIC, "TaskPaused", "paused"),
    Resume: task("Resume", RESUMED_TOPIC, "TaskResumed", "running"),
  });
  server.addService({ Subscribe: method("/containerd.services.events.v1.Events/Subscribe", true) }, {
    Subscribe: (call: ServerWritableStream<Buffer, Buffer>) => {
      // SubscribeRequest: its filters, field 1.
      const subscription = { call, filters: (read(call.request).get(1) ?? []).join(" ") };
      subscribed.add(subscription);
      call.sendMetadata(new Metadata());
      call.on("cancelled", () => subscribed.delete(subscription));
    },
  });
  await new Promise<void>((resolve, reject) => server.bindAsync(`unix://${socket}`, ServerCredentials.createInsecure(), (error) => (error ? reject(error) : resolve())));
  const scope = Effect.runSync(Scope.make());
  // A call of the task API bounded far below the agent's own, so one answered late is past it, unless said.
  const tasks = await Effect.runPromise(makeContainerdTasks({ socket, callTimeoutMs }).pipe(Scope.provide(scope)));
  /** The agent's freezes on this node, as an agent started anew makes them, its records read back. */
  const agent = (staleMs?: number, resumes = false, given = reclaims) =>
    makeFreezes({ runsc, tasks, dir, eventWaitMs: 500, ...(cluster ? { cluster } : {}), ...(staleMs === undefined ? {} : { staleMs }), ...(resumes ? { resumes } : {}), ...(given ? { reclaims: given } : {}) });
  const freezes = agent();
  const done = async () => {
    for (const answer of answers.splice(0)) answer();
    await Effect.runPromise(Scope.close(scope, Exit.void));
    server.forceShutdown();
    rmSync(root, { recursive: true, force: true });
  };
  closing.push(done);
  const statuses = async () => Object.fromEntries((await Effect.runPromise(listed.containers)).map(({ id, status: state }) => [id, state]));
  const answerHeld = () => {
    for (const answer of answers.splice(0)) answer();
  };
  return { releases, runsc, asked, recordedAtPause, freezes, agent, dir, statuses, answerHeld, lists: () => lists };
}

const asked = { namespace: NAMESPACE, pod: POD };

test("containerd's own TaskPaused and TaskResumed envelopes, as it writes them with their timestamps, are read for their topic, namespace and 64-character container id", () => {
  const id = "f3a1c0ffeec0ffeec0ffeec0ffeec0ffeec0ffeec0ffeec0ffeec0ffeec0ffee";
  /** Envelope: timestamp (1, a Timestamp of seconds 9999999 and nanos 123456789), namespace (2), topic (3), event (4, an Any). */
  const fixture = (topic: string, type: string, anyLength: string) =>
    Buffer.from(
      [
        "0a0a" + "08" + "fface204" + "10" + "959aef3a",
        "1206" + "6b38732e696f",
        topic,
        "22" + anyLength + type + "1242" + "0a40" + Buffer.from(id).toString("hex"),
      ].join(""),
      "hex",
    );
  const paused = fixture("1a0d" + "2f7461736b732f706175736564", "0a1c" + "636f6e7461696e6572642e6576656e74732e5461736b506175736564", "62");
  const resumed = fixture("1a0e" + "2f7461736b732f726573756d6564", "0a1d" + "636f6e7461696e6572642e6576656e74732e5461736b526573756d6564", "63");
  assert.deepEqual(envelopeOf(paused), { namespace: "k8s.io", topic: PAUSED_TOPIC, containerId: id });
  assert.deepEqual(envelopeOf(resumed), { namespace: "k8s.io", topic: RESUMED_TOPIC, containerId: id });
  // The test's own writer writes them byte for byte so.
  assert.deepEqual(envelope(PAUSED_TOPIC, id, "TaskPaused"), paused);
  assert.deepEqual(envelope(RESUMED_TOPIC, id, "TaskResumed"), resumed);
});

test("a freeze pauses each task of the pod's sandbox once, through containerd's task API in kubelet's namespace, and records its events and what it froze; its thaw resumes each once, its time recorded; asked again, each does nothing", async () => {
  const node = await freezingNode();
  const froze = await added(FREEZES, () => Effect.runPromise(node.freezes.freeze(asked)));
  assert.deepEqual(node.asked, ["Pause pause in k8s.io", "Pause bayma in k8s.io"]);
  assert.deepEqual(froze, { "alasio.node_agent.freeze.action=freeze,alasio.node_agent.freeze.events=seen": 1 });
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), ["pause", "bayma"]);
  // Frozen already: nothing more asked.
  await Effect.runPromise(node.freezes.freeze(asked));
  assert.equal(node.asked.length, 2);
  // Its events counted as they come, in the background; each task resumed straight away, runsc asked of none.
  const listedBefore = node.lists();
  const thawed = await added(FREEZES, async () => {
    await Effect.runPromise(node.freezes.thaw(asked).pipe(Effect.provide(TracingLayer)));
    await new Promise((resolve) => setTimeout(resolve, 100));
  });
  assert.equal(node.lists(), listedBefore, "the thaw listed runsc's containers before it resumed them");
  // The sandbox's own container first, which resumes the whole sandbox; then its other.
  assert.deepEqual(node.asked.slice(2), ["Resume pause in k8s.io", "Resume bayma in k8s.io"]);
  assert.deepEqual(thawed, { "alasio.node_agent.freeze.action=thaw,alasio.node_agent.freeze.events=seen": 1 });
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
  assert.equal(typeof endedSpan("alasio.node_agent.thaw").attributes["alasio.node_agent.thaw_ms"], "number");
  // Thawed already: nothing more asked.
  await Effect.runPromise(node.freezes.thaw(asked));
  assert.equal(node.asked.length, 4);
});

test("a thaw resumes the tasks of the pod's sandbox all at once, so it takes as long as the slowest resume, not their sum", async () => {
  const node = await freezingNode({ resumeMs: 1_000, callTimeoutMs: 5_000 });
  await Effect.runPromise(node.freezes.freeze(asked));
  const began = Date.now();
  await Effect.runPromise(node.freezes.thaw(asked));
  const thawedMs = Date.now() - began;
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  // One after the other, they would take 2 s at least.
  assert.ok(thawedMs < 1_800, `the thaw of two tasks, each resumed in 1 s, took ${thawedMs} ms`);
});

test("a thaw is through once the sandbox's own container is resumed, which resumes the whole sandbox; its others are resumed after, its record kept and its lock held until they are, so a freeze asked meanwhile waits", async () => {
  const node = await freezingNode({ resumeHeld: new Set(["bayma"]), callTimeoutMs: 5_000 });
  await Effect.runPromise(node.freezes.freeze(asked));
  // Through while bayma's resume is held: the pause container's resumed first, the sandbox's own.
  await Effect.runPromise(node.freezes.thaw(asked).pipe(Effect.timeout("2 seconds")));
  assert.deepEqual(node.asked.slice(2, 3), ["Resume pause in k8s.io"]);
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.ok(node.asked.includes("Resume bayma in k8s.io"), node.asked.join(", "));
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), ["pause", "bayma"]);
  // A freeze asked while bayma's resume is under way waits for it.
  const freezing = Effect.runPromise(node.freezes.freeze(asked));
  let froze = false;
  void freezing.then(() => void (froze = true));
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(froze, false, "a freeze ran while the thaw's other resumes were under way");
  node.answerHeld();
  await freezing;
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
});

test("a thaw whose sandbox's other containers cannot be resumed after its own, RESUME_TRIES times, ends the sandbox outright rather than leave it half paused, its record let go", async () => {
  const ended: string[] = [];
  const node = await freezingNode({
    resumeFailing: new Set(["bayma"]),
    cluster: { leases: () => Effect.succeed([{ name: "binding-a", version: "7", holder: POD, frozen: true }]), deleting: () => Effect.succeed("running" as const), end: (namespace, pod) => Effect.sync(() => void ended.push(`${namespace}/${pod}`)) },
  });
  await Effect.runPromise(node.freezes.freeze(asked));
  await Effect.runPromise(node.freezes.thaw(asked));
  for (const deadline = Date.now() + 5_000; ended.length === 0 && Date.now() < deadline;) await new Promise((resolve) => setTimeout(resolve, 50));
  assert.deepEqual(ended, [`${NAMESPACE}/${POD}`]);
  assert.equal(node.asked.filter((each) => each === "Resume bayma in k8s.io").length, RESUME_TRIES);
  for (const deadline = Date.now() + 2_000; (await frozenOf(node.dir, NAMESPACE, POD)).length > 0 && Date.now() < deadline;) await new Promise((resolve) => setTimeout(resolve, 50));
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
});

test("a sandbox paused as a restore's is until its resume, which the agent froze none of, is neither frozen nor thawed; and a pod with no sandbox here is none to freeze", async () => {
  const node = await freezingNode();
  for (const container of ["pause", "bayma"]) node.releases.held(container, "paused");
  const refused = await Effect.runPromise(Effect.flip(node.freezes.freeze(asked)));
  assert.equal(refused._tag, "NotFreezable");
  await Effect.runPromise(node.freezes.thaw(asked));
  assert.deepEqual(node.asked, []);
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  assert.equal((await Effect.runPromise(Effect.flip(node.freezes.freeze({ namespace: NAMESPACE, pod: "sandboxes-none-9zzz" }))))._tag, "NoSandbox");
  // Nor does its sweep thaw it: paused with no record, as a restore's is.
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [], ended: [], removed: [] });
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
});

test("a freeze records the pod before it pauses any of it; one whose pause fails, refused, resumes every task it was to pause, the one refused among them", async () => {
  const node = await freezingNode({ failing: new Set(["bayma"]) });
  const failed = await Effect.runPromise(Effect.flip(node.freezes.freeze(asked)));
  assert.equal(failed._tag, "ContainerdError");
  assert.deepEqual(node.recordedAtPause, [true, true]);
  assert.deepEqual(node.asked, ["Pause pause in k8s.io", "Pause bayma in k8s.io", "Resume bayma in k8s.io", "Resume pause in k8s.io"]);
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  // Its record kept, freezing, for the sweep, which, once it is stale, finds nothing paused and removes it.
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [`${NAMESPACE}/${POD}`], ended: [], removed: [] });
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
});

test("a pause containerd does, but answers past the agent's bound, fails the freeze, which resumes it and every other task of the pod", async () => {
  const node = await freezingNode({ late: new Set(["bayma"]) });
  const failed = await Effect.runPromise(Effect.flip(node.freezes.freeze(asked)));
  assert.equal(failed._tag, "ContainerdError");
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.deepEqual(node.asked, ["Pause pause in k8s.io", "Pause bayma in k8s.io", "Resume bayma in k8s.io", "Resume pause in k8s.io"]);
});

test("a freeze interrupted as its pause runs, as its caller gives it up, resumes every task it was to pause", async () => {
  const node = await freezingNode({ held: new Set(["bayma"]) });
  const freezing = Effect.runFork(node.freezes.freeze(asked));
  closing.push(() => Effect.runPromise(Fiber.interrupt(freezing)).then(() => {}));
  for (const deadline = Date.now() + 5_000; !node.asked.includes("Pause bayma in k8s.io"); await new Promise((resolve) => setTimeout(resolve, 10))) assert.ok(Date.now() < deadline, "the pause was never asked");
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  await Effect.runPromise(Fiber.interrupt(freezing));
  node.answerHeld();
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
});

test("an agent that ended mid-freeze leaves its record freezing, its pod paused: the sweep of the agent started again thaws it once the record is stale, never before", async () => {
  const node = await freezingNode();
  // As the agent that ended left it: its record written, its pod paused.
  for (const container of ["pause", "bayma"]) node.releases.held(container, "paused");
  mkdirSync(node.dir, { recursive: true });
  writeFileSync(join(node.dir, `${NAMESPACE}_${POD}.json`), JSON.stringify({ containers: ["pause", "bayma"], state: "freezing", at: Date.now() }));
  assert.deepEqual(await Effect.runPromise(node.agent(60_000).sweep), { thawed: [], ended: [], removed: [] });
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [`${NAMESPACE}/${POD}`], ended: [], removed: [] });
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
});

test("the sweep ends outright, never thawing it, a pod frozen whose pod has been deleting for its while, no gateway having thawed it; thaws one frozen whose binding's Lease says it runs, or holds it no more, once stale; removes the record of a pod gone; and leaves one its Lease says is frozen", async () => {
  const cluster = { deleting: "running" as number | "running" | "evicted", lease: { name: "binding-a", version: "7", holder: POD as string | null, frozen: true } };
  const ended: string[] = [];
  const node = await freezingNode({
    cluster: {
      leases: () => Effect.sync(() => [cluster.lease]),
      deleting: () => Effect.sync(() => cluster.deleting),
      end: (namespace, pod) => Effect.sync(() => void ended.push(`${namespace}/${pod}`)),
    },
  });
  const frozenAgain = () => Effect.runPromise(node.freezes.freeze({ ...asked, lease: { name: "binding-a", version: "7" } }));
  await frozenAgain();
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [], ended: [], removed: [] });
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  // Deleting a moment ago: left to a gateway that thaws it to save it.
  cluster.deleting = Date.now();
  assert.deepEqual(await Effect.runPromise(node.agent(60_000).sweep), { thawed: [], ended: [], removed: [] });
  // Deleting for its while, no gateway having thawed it: ended, never thawed, its record let go.
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [], ended: [`${NAMESPACE}/${POD}`], removed: [] });
  assert.deepEqual(ended, [`${NAMESPACE}/${POD}`]);
  assert.deepEqual(node.asked.filter((each) => each.startsWith("Resume")), []);
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
  // Its Lease saying it runs, as a gateway that counted its freeze failed marks it: thawed once stale.
  cluster.deleting = "running";
  for (const container of ["pause", "bayma"]) node.releases.held(container, "running");
  await frozenAgain();
  cluster.lease = { ...cluster.lease, frozen: false, version: "8" };
  assert.deepEqual(await Effect.runPromise(node.agent(60_000).sweep), { thawed: [], ended: [], removed: [] });
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [`${NAMESPACE}/${POD}`], ended: [], removed: [] });
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  // Its Lease holding another pod: thawed so too.
  cluster.lease = { name: "binding-a", version: "9", holder: POD, frozen: true };
  await Effect.runPromise(node.freezes.freeze({ ...asked, lease: { name: "binding-a", version: "9" } }));
  cluster.lease = { ...cluster.lease, holder: "another" };
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [`${NAMESPACE}/${POD}`], ended: [], removed: [] });
  // A record of a pod the node has no more: removed.
  mkdirSync(node.dir, { recursive: true });
  writeFileSync(join(node.dir, `${NAMESPACE}_sandboxes-none-gone.json`), JSON.stringify({ containers: ["gone"], state: "frozen", at: 0 }));
  assert.deepEqual(await Effect.runPromise(node.agent(0).sweep), { thawed: [], ended: [], removed: [`${NAMESPACE}/sandboxes-none-gone`] });
});

test("a freeze of its binding's Lease is refused, nothing paused, where the Lease moved since its gateway marked it, as another binder's bind moves it", async () => {
  const lease = { name: "binding-a", version: "7", holder: POD, frozen: true };
  const node = await freezingNode({ cluster: { leases: () => Effect.sync(() => [lease]), deleting: () => Effect.succeed("running" as const), end: () => Effect.void } });
  for (const given of [{ name: "binding-a", version: "6" }, { name: "binding-b", version: "7" }]) {
    const refused = await Effect.runPromise(Effect.flip(node.freezes.freeze({ ...asked, lease: given })));
    assert.equal(refused._tag, "NotFreezable", JSON.stringify(given));
  }
  lease.frozen = false;
  assert.equal((await Effect.runPromise(Effect.flip(node.freezes.freeze({ ...asked, lease: { name: "binding-a", version: "7" } }))))._tag, "NotFreezable");
  assert.deepEqual(node.asked, []);
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
});

test("events containerd does not tell within their wait are counted unseen, the freeze and thaw through all the same; the thaw through as containerd answers its resumes, never waiting on their events, which it counts after", async () => {
  const node = await freezingNode({ silent: true });
  const counted = await added(FREEZES, async () => {
    await Effect.runPromise(node.freezes.freeze(asked));
    const began = Date.now();
    await Effect.runPromise(node.freezes.thaw(asked));
    const thawedMs = Date.now() - began;
    assert.ok(thawedMs < 400, `the thaw waited ${thawedMs} ms, on events that never come`);
    // Its events' wait, of 500 ms, through in the background.
    await new Promise((resolve) => setTimeout(resolve, 700));
  });
  assert.deepEqual(counted, {
    "alasio.node_agent.freeze.action=freeze,alasio.node_agent.freeze.events=unseen": 1,
    "alasio.node_agent.freeze.action=thaw,alasio.node_agent.freeze.events=unseen": 1,
  });
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
});

test("the agent's API freezes and thaws a pod's sandbox as POST /freeze and POST /thaw ask, 404 for a pod with no sandbox here, 501 where it freezes none", async () => {
  const node = await freezingNode();
  const scope = Effect.runSync(Scope.make());
  closing.push(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  const serve = (freezes?: typeof node.freezes) =>
    Effect.runPromise(serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: {} as NodeAgent, workspaces: {} as Workspaces, ...(freezes ? { freezes } : {}) }).pipe(Scope.provide(scope)));
  const [{ port }, { port: none }] = [await serve(node.freezes), await serve()];
  const post = (at: number, path: string, body: unknown) =>
    fetch(`http://127.0.0.1:${at}${path}`, { method: "POST", headers: { authorization: "Bearer the token", "content-type": "application/json" }, body: JSON.stringify(body), signal: AbortSignal.timeout(10_000) }).then((response) => response.status);
  assert.equal(await post(port, "/freeze", asked), 204);
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  assert.equal(await post(port, "/thaw", asked), 204);
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.equal(await post(port, "/freeze", { namespace: NAMESPACE, pod: "sandboxes-none-9zzz" }), 404);
  assert.equal(await post(port, "/freeze", { namespace: NAMESPACE }), 400);
  assert.equal(await post(none, "/freeze", asked), 501);
});

test("an agent that freezes none, started where one that froze left a pod frozen, as its installation freezes no session since, resumes it by its sweep and keeps no record of it; it answers a thaw as through and refuses a freeze", async () => {
  const node = await freezingNode();
  await Effect.runPromise(node.freezes.freeze(asked));
  assert.deepEqual(await node.statuses(), { pause: "paused", bayma: "paused" });
  // Started anew, freezing none.
  const resuming = node.agent(undefined, true);
  assert.equal(resuming.freezing, false);
  assert.deepEqual(await Effect.runPromise(resuming.sweep), { thawed: [`${NAMESPACE}/${POD}`], ended: [], removed: [] });
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.equal(existsSync(join(node.dir, `${NAMESPACE}_${POD}.json`)), false);
  // Its API, and that of one with nothing an earlier agent froze: no freeze, and a thaw through, as nothing of theirs is frozen.
  const scope = Effect.runSync(Scope.make());
  closing.push(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  const serve = (freezes?: typeof resuming) =>
    Effect.runPromise(serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: {} as NodeAgent, workspaces: {} as Workspaces, ...(freezes ? { freezes } : {}) }).pipe(Scope.provide(scope)));
  const post = (at: number, path: string) =>
    fetch(`http://127.0.0.1:${at}${path}`, { method: "POST", headers: { authorization: "Bearer the token", "content-type": "application/json" }, body: JSON.stringify(asked), signal: AbortSignal.timeout(10_000) }).then((response) => response.status);
  for (const { port } of [await serve(resuming), await serve()]) assert.deepEqual([await post(port, "/freeze"), await post(port, "/thaw")], [501, 204]);
});

test("a pod's deletion began the grace its deletion was given before its deletionTimestamp, a shorter one than its spec's where a delete or an eviction asked one, else its spec's, else 30 s", () => {
  const at = 600_000;
  const ends = new Date(at).toISOString();
  assert.equal(deletionBeganAt({ metadata: { deletionTimestamp: ends, deletionGracePeriodSeconds: 20 }, spec: { terminationGracePeriodSeconds: 90 } }), at - 20_000);
  assert.equal(deletionBeganAt({ metadata: { deletionTimestamp: ends }, spec: { terminationGracePeriodSeconds: 90 } }), at - 90_000);
  assert.equal(deletionBeganAt({ metadata: { deletionTimestamp: ends } }), at - 30_000);
  assert.equal(deletionBeganAt({ metadata: {}, spec: { terminationGracePeriodSeconds: 90 } }), null);
});

test("the node agent's server, as an agent that freezes none loads it, loads neither containerd's client nor gRPC's; the client, loaded, loads gRPC", async () => {
  /** What of gRPC's, and of containerd's client, a process of its own loads as it imports `file`. */
  const loads = async (file: string): Promise<readonly string[]> => {
    const hooked = [
      `import { registerHooks } from "node:module";`,
      `const seen = new Set();`,
      `registerHooks({ resolve(specifier, context, next) { const resolved = next(specifier, context); seen.add(resolved.url); return resolved; } });`,
      `await import(process.argv[1]);`,
      `console.log(JSON.stringify([...seen].filter((url) => url.includes("/@grpc/") || url.endsWith("/containerd.ts"))));`,
    ].join("\n");
    const child = spawn(process.execPath, ["--input-type=module", "-e", hooked, pathToFileURL(file).href], { stdio: ["ignore", "pipe", "pipe"] });
    closing.push(() => void child.kill("SIGKILL"));
    let said = "";
    child.stdout.on("data", (chunk: Buffer) => void (said += chunk.toString()));
    child.stderr.on("data", (chunk: Buffer) => void (said += chunk.toString()));
    const code = await new Promise<number | null>((resolve) => child.once("close", resolve));
    assert.equal(code, 0, said);
    return JSON.parse(said.trim().split("\n").at(-1) ?? "[]") as string[];
  };
  const root = join(import.meta.dirname, "..", "src", "node-agent");
  assert.deepEqual(await loads(join(root, "server.ts")), []);
  assert.ok((await loads(join(root, "containerd.ts"))).some((url) => url.includes("/@grpc/grpc-js/")));
});

test("a frozen pod kubelet is ending, as its eviction does, with no deletion, is ended by the sweep at once, never thawed: kubelet's DisruptionTarget condition, or its phase Failed, says so", async () => {
  const ended: string[] = [];
  let state: "running" | "evicted" = "running";
  const node = await freezingNode({
    cluster: { leases: () => Effect.succeed([{ name: "binding-a", version: "7", holder: POD, frozen: true }]), deleting: () => Effect.sync(() => state), end: (namespace, pod) => Effect.sync(() => void ended.push(`${namespace}/${pod}`)) },
  });
  await Effect.runPromise(node.freezes.freeze({ ...asked, lease: { name: "binding-a", version: "7" } }));
  assert.deepEqual(await Effect.runPromise(node.agent(60_000).sweep), { thawed: [], ended: [], removed: [] });
  state = "evicted";
  assert.deepEqual(await Effect.runPromise(node.agent(60_000).sweep), { thawed: [], ended: [`${NAMESPACE}/${POD}`], removed: [] });
  assert.deepEqual(node.asked.filter((each) => each.startsWith("Resume")), []);
  assert.deepEqual(
    [
      evicting({ status: { phase: "Running", conditions: [{ type: "DisruptionTarget", status: "True" }] } }),
      evicting({ status: { phase: "Failed" } }),
      evicting({ status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } }),
    ],
    [true, true, false],
  );
});

/**
 * A node's filesystem for reclaims, under a directory of the test's: zswap on, alasio's swap mapped as dm-0 (253:0) over
 * loop7 by direct I/O, and the only swap on, as `deviceOf` reads /dev/dm-0; the pod's cgroup and its sandbox's scope, as
 * systemd makes them under kubepods.slice, whose writeback is off, holding `bytes`; and the node's commands, systemctl's
 * set-property writing the unit's memory.swap.max as systemd does, each command kept.
 */
function reclaimNode({ bytes = 4 * 1024 ** 2, refuses = false } = {}) {
  const root = mkdtempSync(join(tmpdir(), "alasio-reclaim-"));
  closing.push(() => rmSync(root, { recursive: true, force: true }));
  const write = (path: string, content: string) => {
    mkdirSync(join(root, path, ".."), { recursive: true });
    writeFileSync(join(root, path), content);
  };
  write("sys/module/zswap/parameters/enabled", "Y\n");
  write("sys/block/dm-0/dm/name", "alasio-swap\n");
  write("sys/block/dm-0/dm/uuid", "CRYPT-PLAIN-alasio-swap\n");
  write("sys/block/dm-0/dev", "253:0\n");
  mkdirSync(join(root, "sys/block/dm-0/slaves/loop7"), { recursive: true });
  write("sys/block/loop7/loop/dio", "1\n");
  write("proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n/dev/dm-0\tpartition\t2097148\t0\t-2\n");
  write("sys/fs/cgroup/kubepods.slice/memory.zswap.writeback", "0\n");
  write("sys/fs/cgroup/kubepods.slice/kubepods-burstable.slice/memory.zswap.writeback", "1\n");
  const slice = `sys/fs/cgroup/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod${POD_UID.replaceAll("-", "_")}.slice`;
  const scope = `${slice}/cri-containerd-pause.scope`;
  for (const path of [slice, scope]) {
    write(`${path}/memory.current`, `${bytes}\n`);
    write(`${path}/memory.swap.max`, "0\n");
    write(`${path}/memory.zswap.writeback`, "1\n");
  }
  write(`${slice}/memory.reclaim`, "");
  // Its statistics lag its own count of its swap: half of what was moved, a quarter of its size compressed.
  write(`${slice}/memory.stat`, `anon 1024\nzswap ${bytes / 8}\nzswapped ${bytes / 2}\n`);
  write(`${slice}/memory.swap.current`, `${bytes}\n`);
  const ran: string[] = [];
  const unitPath = (unit: string) => (unit.endsWith(".scope") ? scope : slice);
  const host: HostCommands = {
    run: (command) =>
      Effect.sync(() => {
        ran.push(command.join(" "));
        const [, , , unit = "", property = ""] = command;
        if (refuses) return { exitCode: 1, stdout: "", stderr: `Failed to set unit properties on ${unit}` };
        if (property === "MemorySwapMax=infinity") writeFileSync(join(root, unitPath(unit), "memory.swap.max"), "max\n");
        if (property === "MemorySwapMax=0") writeFileSync(join(root, unitPath(unit), "memory.swap.max"), "0\n");
        return { exitCode: 0, stdout: "", stderr: "" };
      }),
    inNetwork: () => Effect.die("not a reclaim's"),
  };
  const deviceOf = async (path: string) => (path.endsWith("/dev/dm-0") ? "253:0" : path.endsWith("/swap.img") ? null : "8:1");
  const read = (path: string) => readFileSync(join(root, path), "utf8").trim();
  return { root, write, read, ran, slice, scope, reclaims: { enabled: true, nodeRoot: root, host, deviceOf, chunkBytes: 1024 ** 2 } };
}

test("a frozen sandbox reclaimed: the node checked first, its record written, its pod's cgroup and its sandbox's opened to swap through systemd, what it holds asked of the kernel a chunk at a time, what zswap holds recorded and counted; the sweep of alasio's pods off swap leaves them be; its thaw resumes it first, then closes them again", async () => {
  const at = reclaimNode();
  const node = await freezingNode({ reclaims: at.reclaims });
  await Effect.runPromise(node.freezes.freeze(asked));
  const counted = await added(RECLAIMS, async () => {
    const outcome = await Effect.runPromise(node.freezes.reclaim(asked));
    assert.deepEqual(outcome, { outcome: "reclaimed", requestedBytes: 4 * 1024 ** 2, movedBytes: 4 * 1024 ** 2, zswapBytes: 1024 ** 2 });
  });
  assert.deepEqual(counted, { "alasio.node_agent.reclaim.outcome=reclaimed": 1 });
  const unit = `kubepods-burstable-pod${POD_UID.replaceAll("-", "_")}.slice`;
  assert.deepEqual(at.ran, [`systemctl set-property --runtime ${unit} MemorySwapMax=infinity`, "systemctl set-property --runtime cri-containerd-pause.scope MemorySwapMax=infinity"]);
  assert.equal(at.read(`${at.slice}/memory.reclaim`), String(1024 ** 2));
  assert.equal(await reclaimedOf(node.dir, NAMESPACE, POD), true);
  assert.deepEqual([...(await openedUnits(node.dir))], [unit, "cri-containerd-pause.scope"]);
  // Its gauges, as metrics are read: one sandbox reclaimed, its pages' size and compressed.
  observeReclaims(node.dir);
  const points = async (name: string) => Object.fromEntries((await collected(name)).filter(({ value }) => value > 0).map(({ attributes, value }) => [attributes, value]));
  assert.deepEqual(await points("alasio.node_agent.sandboxes.reclaimed"), { "alasio.node_agent.reclaim.state=reclaimed": 1 });
  assert.deepEqual(await points("alasio.node_agent.sandboxes.reclaimed.memory"), { "alasio.memory.part=moved": 4 * 1024 ** 2, "alasio.memory.part=zswap": 1024 ** 2 });
  // Reclaimed already: refused, nothing opened again.
  assert.match((await Effect.runPromise(Effect.flip(node.freezes.reclaim(asked)))).message, /is reclaimed already$/u);
  assert.equal(at.ran.length, 2);
  await Effect.runPromise(node.freezes.thaw(asked));
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.deepEqual(node.asked.slice(2), ["Resume pause in k8s.io", "Resume bayma in k8s.io"]);
  assert.deepEqual(at.ran.slice(2), [`systemctl set-property --runtime ${unit} MemorySwapMax=0`, "systemctl set-property --runtime cri-containerd-pause.scope MemorySwapMax=0"]);
  assert.deepEqual([at.read(`${at.slice}/memory.swap.max`), at.read(`${at.scope}/memory.swap.max`)], ["0", "0"]);
  assert.deepEqual([...(await openedUnits(node.dir))], []);
});

test("a reclaimed sandbox's cgroups are closed to swap again at the next sweep where zswap is turned off or another swap is turned on, counted and recorded, what zswap holds of it left there; while it all holds, the sweep leaves them open", async () => {
  for (const [what, make] of [
    ["zswap off", (at: ReturnType<typeof reclaimNode>) => at.write("sys/module/zswap/parameters/enabled", "N\n")],
    ["another swap", (at: ReturnType<typeof reclaimNode>) => at.write("proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n/dev/dm-0\tpartition\t2097148\t0\t-2\n/swap.img\tfile\t4194300\t0\t-1\n")],
  ] as const) {
    const at = reclaimNode();
    const node = await freezingNode({ reclaims: at.reclaims });
    await Effect.runPromise(node.freezes.freeze(asked));
    assert.equal((await Effect.runPromise(node.freezes.reclaim(asked))).outcome, "reclaimed", what);
    const unit = `kubepods-burstable-pod${POD_UID.replaceAll("-", "_")}.slice`;
    // All as it was: left open.
    await Effect.runPromise(node.freezes.sweep);
    assert.deepEqual([...(await openedUnits(node.dir))], [unit, "cri-containerd-pause.scope"], what);
    make(at);
    at.ran.splice(0);
    const counted = await added(RECLAIMS, () => Effect.runPromise(node.freezes.sweep).then(() => undefined));
    assert.deepEqual(counted, { "alasio.node_agent.reclaim.outcome=closed": 1 }, what);
    assert.deepEqual(at.ran, [`systemctl set-property --runtime ${unit} MemorySwapMax=0`, "systemctl set-property --runtime cri-containerd-pause.scope MemorySwapMax=0"], what);
    assert.deepEqual([at.read(`${at.slice}/memory.swap.max`), at.read(`${at.scope}/memory.swap.max`)], ["0", "0"], what);
    assert.deepEqual([...(await openedUnits(node.dir))], [], what);
    // Reclaimed still, as zswap holds what it took; its thaw resumes it, nothing to close.
    assert.equal(await reclaimedOf(node.dir, NAMESPACE, POD), true, what);
    at.ran.splice(0);
    await Effect.runPromise(node.freezes.thaw(asked));
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.deepEqual(at.ran, [], what);
  }
});

test("a reclaim is refused, nothing opened and its record as it was, where the agent reclaims none, has not frozen the pod, zswap is off, another swap is on, the loop is not by direct I/O, or a cgroup it would open writes back; and where systemd does not open one, both are closed again", async () => {
  const refusals: [string, (at: ReturnType<typeof reclaimNode>) => void, RegExp][] = [
    ["zswap off", (at) => at.write("sys/module/zswap/parameters/enabled", "N\n"), /zswap is not on$/u],
    ["another swap", (at) => at.write("proc/swaps", "Filename\tType\tSize\tUsed\tPriority\n/dev/dm-0\tpartition\t2097148\t0\t-2\n/swap.img\tfile\t4194300\t0\t-3\n"), /another swap is on, \/swap\.img/u],
    ["buffered", (at) => at.write("sys/block/loop7/loop/dio", "0\n"), /loop7, under alasio's swap, does not do direct I\/O$/u],
    ["crash kernel", (at) => at.write("sys/kernel/kexec_crash_loaded", "1\n"), /a crash kernel is loaded/u],
    ["not crypt", (at) => at.write("sys/block/dm-0/dm/uuid", "LVM-abc\n"), /the mapping named alasio-swap is not alasio's encrypted one: its uuid is LVM-abc/u],
    ["writeback", (at) => at.write("sys/fs/cgroup/kubepods.slice/memory.zswap.writeback", "1\n"), /the zswap writeback of kubepods\.slice\/.* is not off/u],
  ];
  for (const [what, make, said] of refusals) {
    const at = reclaimNode();
    make(at);
    const node = await freezingNode({ reclaims: at.reclaims });
    await Effect.runPromise(node.freezes.freeze(asked));
    assert.match((await Effect.runPromise(Effect.flip(node.freezes.reclaim(asked)))).message, said, what);
    assert.deepEqual(at.ran, [], what);
    assert.equal(await reclaimedOf(node.dir, NAMESPACE, POD), false, what);
  }
  const off = reclaimNode();
  const node = await freezingNode({ reclaims: { ...off.reclaims, enabled: false } });
  await Effect.runPromise(node.freezes.freeze(asked));
  assert.match((await Effect.runPromise(Effect.flip(node.freezes.reclaim(asked)))).message, /this node agent reclaims none/u);
  const unfrozen = reclaimNode();
  assert.match((await Effect.runPromise(Effect.flip((await freezingNode({ reclaims: unfrozen.reclaims })).freezes.reclaim(asked)))).message, /this node agent has not frozen it$/u);
  // systemd refusing: closed again, refused, its record as it was.
  const refusing = reclaimNode({ refuses: true });
  const refused = await freezingNode({ reclaims: refusing.reclaims });
  await Effect.runPromise(refused.freezes.freeze(asked));
  assert.match((await Effect.runPromise(Effect.flip(refused.freezes.reclaim(asked)))).message, /could not be opened to swap/u);
  assert.equal(await reclaimedOf(refused.dir, NAMESPACE, POD), false);
  assert.deepEqual([...(await openedUnits(refused.dir))], []);
});

test("a reclaim the kernel takes less of than asked is partial, a chunk it takes less of leaving the rest to the next until three in a row move next to none; one thawed as it runs ends at once, its cgroups closed by the thaw", async () => {
  const short = reclaimNode();
  // memory.reclaim refuses the write, as the kernel does where it cannot take the chunk.
  rmSync(join(short.root, short.slice, "memory.reclaim"));
  mkdirSync(join(short.root, short.slice, "memory.reclaim"));
  const node = await freezingNode({ reclaims: short.reclaims });
  await Effect.runPromise(node.freezes.freeze(asked));
  assert.equal((await Effect.runPromise(node.freezes.reclaim(asked))).outcome, "partial");
  assert.equal(await reclaimedOf(node.dir, NAMESPACE, POD), true);

  // A chunk the kernel takes less of (EAGAIN) leaves the rest to the next, counted for what it moved alone, until every chunk of
  // its 4 MiB is asked, partial; where RECLAIM_SHORT_CHUNKS in a row move next to none, no more is asked, while ones that
  // came short but moved half go on, however many in a row.
  const again = () => Object.assign(new Error("EAGAIN: resource temporarily unavailable, write"), { code: "EAGAIN" });
  for (const [what, shortOf, movedByShort, asks, outcome] of [
    ["two short", [0, 2], 0, 6, "partial"],
    ["all short", [0, 1, 2, 3], 0, RECLAIM_SHORT_CHUNKS, "partial"],
    ["all short, half moved", [0, 1, 2, 3, 4, 5, 6, 7], 512 * 1024, 8, "partial"],
    ["none short", [], 0, 4, "reclaimed"],
  ] as const) {
    const at = reclaimNode();
    const chunks: number[] = [];
    let swapped = 4 * 1024 ** 2;
    const reclaimOf = async (_path: string, bytes: number) => {
      chunks.push(bytes);
      if (!(shortOf as readonly number[]).includes(chunks.length - 1)) return;
      swapped += movedByShort;
      at.write(`${at.slice}/memory.swap.current`, `${swapped}\n`);
      throw again();
    };
    const each = await freezingNode({ reclaims: { ...at.reclaims, reclaimOf } });
    await Effect.runPromise(each.freezes.freeze(asked));
    assert.equal((await Effect.runPromise(each.freezes.reclaim(asked))).outcome, outcome, what);
    // Never more asked than what is left of its 4 MiB, as counted.
    assert.deepEqual(chunks, Array.from({ length: asks }, (_, at) => Math.min(1024 ** 2, 4 * 1024 ** 2 - at * movedByShort)), what);
  }

  // A chunk the kernel is at for too long, as over pages zswap cannot hold, is stopped, and the reclaim with it; one a thaw comes
  // during is stopped at once, the thaw waiting out none of it.
  const stuck = (path: string, _bytes: number, signal: AbortSignal) => new Promise<void>((_resolve, reject) => signal.addEventListener("abort", () => reject(new Error(`stopped at ${path}`))));
  const slow = reclaimNode();
  const slowly = await freezingNode({ reclaims: { ...slow.reclaims, chunkMs: 100, reclaimOf: stuck } });
  await Effect.runPromise(slowly.freezes.freeze(asked));
  assert.equal((await Effect.runPromise(slowly.freezes.reclaim(asked))).outcome, "partial");
  const held = reclaimNode();
  const holding = await freezingNode({ reclaims: { ...held.reclaims, chunkMs: 60_000, reclaimOf: stuck } });
  await Effect.runPromise(holding.freezes.freeze(asked));
  const stopping = Effect.runPromise(holding.freezes.reclaim(asked));
  await new Promise((resolve) => setTimeout(resolve, 200));
  const came = Date.now();
  await Effect.runPromise(holding.freezes.thaw(asked));
  assert.ok(Date.now() - came < 5_000);
  assert.equal((await stopping).outcome, "thawed");

  const long = reclaimNode({ bytes: 4 * 1024 ** 3 });
  const thawing = await freezingNode({ reclaims: { ...long.reclaims, chunkBytes: 4096 } });
  await Effect.runPromise(thawing.freezes.freeze(asked));
  const reclaiming = Effect.runPromise(thawing.freezes.reclaim(asked));
  await new Promise((resolve) => setTimeout(resolve, 200));
  await Effect.runPromise(thawing.freezes.thaw(asked));
  assert.equal((await reclaiming).outcome, "thawed");
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.deepEqual([long.read(`${long.slice}/memory.swap.max`), long.read(`${long.scope}/memory.swap.max`)], ["0", "0"]);
});

test("an agent started anew closes what an earlier one reclaimed and forgets it where it reclaims none; where it does, it closes one whose reclaim was cut short and marks it partial, leaving one reclaimed open", async () => {
  const at = reclaimNode();
  const node = await freezingNode({ reclaims: at.reclaims });
  await Effect.runPromise(node.freezes.freeze(asked));
  await Effect.runPromise(node.freezes.reclaim(asked));
  at.ran.length = 0;
  await Effect.runPromise(node.agent(undefined, false, at.reclaims).recover);
  assert.deepEqual(at.ran, []);
  // Cut short: its record reclaiming.
  const file = join(node.dir, `${NAMESPACE}_${POD}.json`);
  const recorded = JSON.parse(readFileSync(file, "utf8"));
  writeFileSync(file, JSON.stringify({ ...recorded, reclaim: { ...recorded.reclaim, state: "reclaiming" } }));
  await Effect.runPromise(node.agent(undefined, false, at.reclaims).recover);
  assert.equal(at.ran.length, 2);
  assert.equal(JSON.parse(readFileSync(file, "utf8")).reclaim.state, "partial");
  at.ran.length = 0;
  await Effect.runPromise(node.agent(undefined, false, { ...at.reclaims, enabled: false }).recover);
  assert.equal(at.ran.length, 2);
  assert.equal(JSON.parse(readFileSync(file, "utf8")).reclaim, undefined);
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), ["pause", "bayma"]);
});
