import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import { type AddressInfo, connect } from "node:net";
import { afterEach, test } from "node:test";

import type { V1Pod } from "@kubernetes/client-node";
import { ConfigProvider, Effect, Exit, Layer, Queue, Scope, Stream } from "effect";

import { INITIAL_EVENTS_END, KubeClient, type WatchEvent } from "../src/kube/client.ts";
import { type CheckpointRequest, type NodeAgent, ReleaseAborted } from "../src/node-agent/agent.ts";
import { serveNodeAgent } from "../src/node-agent/server.ts";
import type { Workspaces } from "../src/node-agent/workspaces.ts";
import { makeNodeAgents } from "../src/sandbox/node-agents.ts";
import { FetchHttpClient } from "effect/http";

// The gateway's calls of the node agents: each agent found by its pods' watch, with no list of them per call, over
// connections the agents keep open as they idle.

const closing: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const close of closing.splice(0).reverse()) await close();
});

/** A server of the test's own, answering every request `answer`, counting the connections it was opened. */
async function counted(answer: string): Promise<{ readonly port: number; readonly connections: () => number }> {
  let connections = 0;
  const server: Server = createServer({ keepAliveTimeout: 60_000 }, (_request, response) => void response.writeHead(200, { "content-type": "application/json" }).end(answer));
  server.on("connection", () => void (connections += 1));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  closing.push(() => new Promise<void>((resolve) => { server.closeAllConnections(); server.close(() => resolve()); }));
  return { port: (server.address() as AddressInfo).port, connections: () => connections };
}

test("the gateway finds each node's agent by a watch of the agents' pods, listing none of them as it calls one", async () => {
  const agent = await counted(JSON.stringify({ availableBytes: 7 }));
  const pod: V1Pod = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "alasio-node-agent-abcde", namespace: "alasio", resourceVersion: "5", labels: { "app.kubernetes.io/version": "10.0.30" } },
    spec: { nodeName: "node-1", containers: [] },
    status: { podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }] },
  };
  let lists = 0;
  const events = Effect.runSync(Queue.unbounded<WatchEvent>());
  Effect.runSync(Queue.offerAll(events, [{ type: "ADDED", object: pod }, { type: "BOOKMARK", object: { metadata: { resourceVersion: "5", annotations: { [INITIAL_EVENTS_END]: "true" } } } }]));
  const unreachable = () => Effect.die("not asked");
  const kube = KubeClient.of({
    read: unreachable, create: unreachable, replace: unreachable, patch: unreachable, patchPodStatus: unreachable, remove: unreachable, exec: unreachable,
    list: () => Effect.sync(() => (lists += 1, [pod])),
    watch: () => Stream.fromQueue(events),
  });
  const scope = Effect.runSync(Scope.make());
  closing.push(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  const agents = await Effect.runPromise(
    makeNodeAgents({ namespace: "alasio", selector: "app.kubernetes.io/component=node-agent", daemonSet: "alasio-node-agent", port: agent.port, release: "10.0.30" }).pipe(
      Effect.provide(Layer.merge(Layer.succeed(KubeClient, kube), ConfigProvider.layer(ConfigProvider.fromEnv({ env: { ALASIO_NODE_AGENT_TOKEN: "the token" } })))),
      Effect.provideService(FetchHttpClient.Fetch, globalThis.fetch),
      Scope.provide(scope),
    ),
  );
  // Its watch caught up: each call of the agent reads its address of it alone.
  for (const deadline = Date.now() + 5_000; Date.now() < deadline; await new Promise((resolve) => setTimeout(resolve, 20))) {
    const listedBefore = lists;
    assert.equal(await Effect.runPromise(agents.availableMemory("node-1")), 7);
    if (lists === listedBefore) break;
  }
  const listed = lists;
  for (let call = 0; call < 5; call += 1) assert.equal(await Effect.runPromise(agents.availableMemory("node-1")), 7);
  await new Promise((resolve) => setTimeout(resolve, 1_100));
  assert.equal(await Effect.runPromise(agents.availableMemory("node-1")), 7);
  assert.equal(lists, listed, "a call of an agent listed the agents' pods");
});

test("the node agent's API keeps a caller's connection open past 6 s idle, the seconds Node's own server keeps one, as it tells its callers, whose fetch keeps it so", { timeout: 30_000 }, async () => {
  const scope = Effect.runSync(Scope.make());
  closing.push(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  const { port } = await Effect.runPromise(serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: {} as NodeAgent, workspaces: {} as Workspaces }).pipe(Scope.provide(scope)));
  const socket = connect(port, "127.0.0.1");
  closing.push(async () => void socket.destroy());
  const answered = () => new Promise<string>((resolve, reject) => {
    socket.once("data", (chunk: Buffer) => resolve(chunk.toString()));
    socket.once("close", () => reject(new Error("the server closed the connection")));
    socket.write("GET /healthz HTTP/1.1\r\nhost: agent\r\n\r\n");
  });
  assert.match(await answered(), /^HTTP\/1\.1 200/u);
  await new Promise((resolve) => setTimeout(resolve, 6_000));
  assert.match(await answered(), /^HTTP\/1\.1 200/u);
});

test("a bind's ask that a pod's release be aborted reaches its node's agent (POST /releases/abort), which says whether it asked; and a release's save the abort ended reaches the gateway as 424, through the operation it polls", { timeout: 30_000 }, async () => {
  const scope = Effect.runSync(Scope.make());
  closing.push(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  const asked: unknown[] = [];
  const agent = {
    abortRelease: (request: unknown) => Effect.sync(() => (asked.push(request), true)),
    checkpoint: (request: CheckpointRequest) => Effect.fail(new ReleaseAborted({ environment: request.environment, workspace: request.workspace, snapshot: "s-2", reason: "its image was written" })),
  } as unknown as NodeAgent;
  const { port } = await Effect.runPromise(serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent, workspaces: {} as Workspaces }).pipe(Scope.provide(scope)));
  const pod: V1Pod = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "alasio-node-agent-abcde", namespace: "alasio", resourceVersion: "5", labels: { "app.kubernetes.io/version": "10.0.30" } },
    spec: { nodeName: "node-1", containers: [] },
    status: { podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }] },
  };
  const events = Effect.runSync(Queue.unbounded<WatchEvent>());
  Effect.runSync(Queue.offerAll(events, [{ type: "ADDED", object: pod }, { type: "BOOKMARK", object: { metadata: { resourceVersion: "5", annotations: { [INITIAL_EVENTS_END]: "true" } } } }]));
  const unreachable = () => Effect.die("not asked");
  const kube = KubeClient.of({ read: unreachable, create: unreachable, replace: unreachable, patch: unreachable, patchPodStatus: unreachable, remove: unreachable, exec: unreachable, list: () => Effect.succeed([pod]), watch: () => Stream.fromQueue(events) });
  const agents = await Effect.runPromise(
    makeNodeAgents({ namespace: "alasio", selector: "app.kubernetes.io/component=node-agent", daemonSet: "alasio-node-agent", port, release: "10.0.30" }).pipe(
      Effect.provide(Layer.merge(Layer.succeed(KubeClient, kube), ConfigProvider.layer(ConfigProvider.fromEnv({ env: { ALASIO_NODE_AGENT_TOKEN: "the token" } })))),
      Effect.provideService(FetchHttpClient.Fetch, globalThis.fetch),
      Scope.provide(scope),
    ),
  );
  const container = "c".repeat(64);
  const request = { namespace: "alasio-sessions", pod: "none-0", containerId: container };
  assert.equal(await Effect.runPromise(agents.abortRelease("node-1", request)), true);
  assert.deepEqual(asked, [request]);
  const taken = await Effect.runPromise(Effect.flip(agents.checkpoint("node-1", { environment: "main", workspace: "fs-abc", namespace: "alasio-sessions", pod: "none-0", containerId: container, hook: ["hook"], podTemplate: {} })));
  assert.equal(taken._tag === "NodeAgentError" ? taken.status : undefined, 424, taken.message);
});

test("what any node's agent reads is asked of another where one cannot read it, as one whose node is cut off the bucket cannot, and of the one that answered from then on; one's refusal stands", { timeout: 30_000 }, async () => {
  const scope = Effect.runSync(Scope.make());
  closing.push(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  const asked: string[] = [];
  const answers: Record<string, number> = { "127.0.0.1": 502, "127.0.0.2": 404 };
  const server = createServer((request, response) => {
    const on = request.socket.localAddress ?? "";
    asked.push(on);
    response.writeHead(answers[on] ?? 500, { "content-type": "application/json" }).end(JSON.stringify({ error: `it answered so on ${on}` }));
  });
  await new Promise<void>((resolve) => server.listen(0, "0.0.0.0", resolve));
  closing.push(() => new Promise<void>((resolve) => { server.closeAllConnections(); server.close(() => resolve()); }));
  const pods: V1Pod[] = ["127.0.0.1", "127.0.0.2"].map((podIP, node) => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: `alasio-node-agent-${node}`, namespace: "alasio", resourceVersion: "5", labels: { "app.kubernetes.io/version": "10.0.30" } },
    spec: { nodeName: `node-${node}`, containers: [] },
    status: { podIP, conditions: [{ type: "Ready", status: "True" }] },
  }));
  const unreachable = () => Effect.die("not asked");
  const kube = KubeClient.of({ read: unreachable, create: unreachable, replace: unreachable, patch: unreachable, patchPodStatus: unreachable, remove: unreachable, exec: unreachable, list: () => Effect.succeed(pods), watch: () => Stream.never });
  const agents = await Effect.runPromise(
    makeNodeAgents({ namespace: "alasio", selector: "app.kubernetes.io/component=node-agent", daemonSet: "alasio-node-agent", port: (server.address() as AddressInfo).port, release: "10.0.30" }).pipe(
      Effect.provide(Layer.merge(Layer.succeed(KubeClient, kube), ConfigProvider.layer(ConfigProvider.fromEnv({ env: { ALASIO_NODE_AGENT_TOKEN: "the token" } })))),
      Effect.provideService(FetchHttpClient.Fetch, globalThis.fetch),
      Scope.provide(scope),
    ),
  );
  const workspace = { environment: "main", workspace: "fs-abc" };
  assert.equal(await Effect.runPromise(agents.current(workspace)), null);
  assert.deepEqual(asked.splice(0), ["127.0.0.1", "127.0.0.2"]);
  assert.equal(await Effect.runPromise(agents.released(workspace)), null);
  assert.deepEqual(asked.splice(0), ["127.0.0.2"]);
  // Neither can: the last's failure. One refuses: none other is asked.
  answers["127.0.0.2"] = 502;
  assert.match((await Effect.runPromise(Effect.flip(agents.current(workspace)))).message, /it answered so on 127\.0\.0\.1/u);
  assert.deepEqual(asked.splice(0), ["127.0.0.2", "127.0.0.1"]);
  answers["127.0.0.2"] = 400;
  assert.match((await Effect.runPromise(Effect.flip(agents.current(workspace)))).message, /it answered so on 127\.0\.0\.2/u);
  assert.deepEqual(asked, ["127.0.0.2"]);
});
