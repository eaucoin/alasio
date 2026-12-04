/**
 * The node agent's freezes (src/node-agent/freeze.ts): a pod's sandbox paused and resumed through
 * containerd's task API, over its socket, a stand-in of containerd's serving it as containerd does,
 * its tasks' state runsc's stand-in's, and the events of each; and the agent's routes that ask them.
 */
import { added } from "./support/metrics.ts";
import { endedSpan } from "./support/spans.ts";

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, test } from "node:test";

import { Metadata, Server, ServerCredentials, type ServerUnaryCall, type ServerWritableStream } from "@grpc/grpc-js";
import { Effect, Exit, Scope } from "effect";

import { fieldOf, fieldsOf, makeContainerdTasks, PAUSED_TOPIC, RESUMED_TOPIC } from "../src/node-agent/containerd.ts";
import { FREEZES, frozenOf, makeFreezes } from "../src/node-agent/freeze.ts";
import { RUNSC_ROOT } from "../src/node-agent/names.ts";
import { makeRunsc } from "../src/node-agent/runsc.ts";
import { serveNodeAgent } from "../src/node-agent/server.ts";
import type { NodeAgent } from "../src/node-agent/agent.ts";
import type { Workspaces } from "../src/node-agent/workspaces.ts";
import { TracingLayer } from "../src/telemetry/index.ts";
import { fakeReleases } from "./support/fake-runsc.ts";

const RELEASE = "20261102.0-eaucoin.10";
const NAMESPACE = "alasio-sessions";
const POD = "sandboxes-none-0aaa";

/** What each test opened, closed as it ends, however it came out. */
const closing: (() => Promise<void> | void)[] = [];
afterEach(async () => {
  for (const close of closing.splice(0).toReversed()) await close();
});

/**
 * A node of the test's own: runsc's stand-in, its pod's sandbox, of its pause container and its
 * bayma's, both running; and a stand-in of containerd on a socket, which pauses and resumes a
 * task as runsc's state says it, and tells the events of each to those subscribed to their
 * topic, unless `silent`; a pause of a container in `failing` fails.
 */
async function freezingNode({ silent = false, failing = new Set<string>() } = {}) {
  const root = mkdtempSync(join(tmpdir(), "alasio-freeze-"));
  const releases = fakeReleases(root, [RELEASE]);
  for (const container of ["pause", "bayma"]) releases.runs(container, RELEASE, NAMESPACE, POD, true, []);
  releases.rooted("pause");
  const runsc = makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE });
  const socket = join(root, "containerd.sock");
  const asked: string[] = [];
  const subscribed = new Set<{ readonly call: ServerWritableStream<Buffer, Buffer>; readonly filters: string }>();
  const identity = (bytes: Buffer) => bytes;
  const method = (path: string, responseStream: boolean) => ({ path, requestStream: false, responseStream, requestSerialize: identity, requestDeserialize: identity, responseSerialize: identity, responseDeserialize: identity });
  /** The event `topic` of the container `id`, as containerd's envelope holds it, an Any of its event. */
  const envelope = (topic: string, id: string, type: string) =>
    Buffer.concat([fieldOf(2, "k8s.io"), fieldOf(3, topic), fieldOf(4, Buffer.concat([fieldOf(1, `containerd.events.${type}`), fieldOf(2, fieldOf(1, id))]))]);
  const task = (name: "Pause" | "Resume", topic: string, type: string, status: string) => (call: ServerUnaryCall<Buffer, Buffer>, answer: (error: { code: number; details: string } | null, value?: Buffer) => void) => {
    const id = fieldsOf(call.request).get(1)?.[0]?.toString("utf8") ?? "";
    asked.push(`${name} ${id} in ${String(call.metadata.get("containerd-namespace")[0])}`);
    if (name === "Pause" && failing.has(id)) return answer({ code: 2, details: `runsc could not pause ${id}` });
    releases.held(id, status);
    if (!silent) for (const { call: each, filters } of subscribed) if (filters.includes(`topic=="${topic}"`)) each.write(envelope(topic, id, type));
    answer(null, Buffer.alloc(0));
  };
  const server = new Server();
  server.addService({ Pause: method("/containerd.services.tasks.v1.Tasks/Pause", false), Resume: method("/containerd.services.tasks.v1.Tasks/Resume", false) }, {
    Pause: task("Pause", PAUSED_TOPIC, "TaskPaused", "paused"),
    Resume: task("Resume", RESUMED_TOPIC, "TaskResumed", "running"),
  });
  server.addService({ Subscribe: method("/containerd.services.events.v1.Events/Subscribe", true) }, {
    Subscribe: (call: ServerWritableStream<Buffer, Buffer>) => {
      const subscription = { call, filters: (fieldsOf(call.request).get(1) ?? []).map((filter) => filter.toString("utf8")).join(" ") };
      subscribed.add(subscription);
      call.sendMetadata(new Metadata());
      call.on("cancelled", () => subscribed.delete(subscription));
    },
  });
  await new Promise<void>((resolve, reject) => server.bindAsync(`unix://${socket}`, ServerCredentials.createInsecure(), (error) => (error ? reject(error) : resolve())));
  const scope = Effect.runSync(Scope.make());
  const tasks = await Effect.runPromise(makeContainerdTasks({ socket }).pipe(Scope.provide(scope)));
  const dir = join(root, "frozen");
  const freezes = makeFreezes({ runsc, tasks, dir, eventWaitMs: 500 });
  const done = async () => {
    await Effect.runPromise(Scope.close(scope, Exit.void));
    server.forceShutdown();
    rmSync(root, { recursive: true, force: true });
  };
  closing.push(done);
  const statuses = async () => Object.fromEntries((await Effect.runPromise(runsc.containers)).map(({ id, status: held }) => [id, held]));
  return { releases, runsc, asked, freezes, dir, statuses };
}

const asked = { namespace: NAMESPACE, pod: POD };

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
  const thawed = await added(FREEZES, () => Effect.runPromise(node.freezes.thaw(asked).pipe(Effect.provide(TracingLayer))));
  assert.deepEqual(node.asked.slice(2), ["Resume bayma in k8s.io", "Resume pause in k8s.io"]);
  assert.deepEqual(thawed, { "alasio.node_agent.freeze.action=thaw,alasio.node_agent.freeze.events=seen": 1 });
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
  assert.equal(typeof endedSpan("alasio.node_agent.thaw").attributes["alasio.node_agent.thaw_ms"], "number");
  // Thawed already: nothing more asked.
  await Effect.runPromise(node.freezes.thaw(asked));
  assert.equal(node.asked.length, 4);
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
});

test("a freeze one of whose pauses fails resumes the tasks it paused, and records nothing frozen", async () => {
  const node = await freezingNode({ failing: new Set(["bayma"]) });
  const failed = await Effect.runPromise(Effect.flip(node.freezes.freeze(asked)));
  assert.equal(failed._tag, "ContainerdError");
  assert.deepEqual(node.asked, ["Pause pause in k8s.io", "Pause bayma in k8s.io", "Resume pause in k8s.io"]);
  assert.deepEqual(await node.statuses(), { pause: "running", bayma: "running" });
  assert.deepEqual(await frozenOf(node.dir, NAMESPACE, POD), []);
});

test("events containerd does not tell within their wait are counted unseen, the freeze and thaw through all the same", async () => {
  const node = await freezingNode({ silent: true });
  const counted = await added(FREEZES, async () => {
    await Effect.runPromise(node.freezes.freeze(asked));
    await Effect.runPromise(node.freezes.thaw(asked));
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
