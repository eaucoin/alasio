/**
 * What an agent's process asks its MCP server as it starts, answered by the front while its key is
 * bound to no pod that serves (../src/binder/early.ts): against a stand-in for bayma, an MCP server
 * that opens a session under the id its client names, as bayma does.
 */
import assert from "node:assert/strict";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { before, test, type TestContext } from "node:test";

import type { V1Pod } from "@kubernetes/client-node";
import { Effect, Exit, Layer, Scope } from "effect";

import { Binder } from "../src/binder/binder.ts";
import { freeLabels, OWN_HEADER, type Pool } from "../src/binder/names.ts";
import { serveBinder } from "../src/binder/server.ts";
import { mintToken } from "../src/binder/tokens.ts";
import { KubeClient } from "../src/kube/client.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";

const callerKey = randomBytes(32);
const KEY = "sessionfs:fs-000000000001";

const withKube = <A, E>(use: (kube: KubeClient["Service"]) => Effect.Effect<A, E>): Promise<A> => Effect.runPromise(Effect.flatMap(KubeClient, use).pipe(Effect.provide(Layer.fresh(KubeClient.layer))));

let namespaces = 0;

/** A server of MCP with sessions, saying it is of `version`: each request it was asked, its method and its session. */
interface Server {
  readonly port: number;
  readonly asked: { readonly method: string; readonly session: string | undefined }[];
  version: string;
}

async function server(t: TestContext, { named = true } = {}): Promise<Server> {
  const sessions = new Set<string>();
  const asked: Server["asked"] = [];
  const state = { version: "1" };
  const http = createServer((incoming, outgoing) => {
    const chunks: Buffer[] = [];
    incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
    incoming.on("end", () => {
      const session = incoming.headers["mcp-session-id"] as string | undefined;
      assert.equal(incoming.headers[OWN_HEADER], undefined);
      const message = (incoming.method === "POST" ? JSON.parse(Buffer.concat(chunks).toString("utf8")) : { method: incoming.method }) as { method: string; id?: number };
      asked.push({ method: message.method, session });
      const said = (result: unknown, id: string) => outgoing.writeHead(200, { "content-type": "text/event-stream", "mcp-session-id": id }).end(`event: message\ndata: ${JSON.stringify({ result, jsonrpc: "2.0", id: message.id })}\n\n`);
      if (message.method === "initialize" && (session === undefined || (named && !sessions.has(session)))) {
        const id = session ?? randomUUID();
        sessions.add(id);
        return said({ serverInfo: { version: state.version } }, id);
      }
      if (session === undefined) return outgoing.writeHead(400, { "content-type": "application/json" }).end('{"error":"no session"}');
      if (!sessions.has(session)) return outgoing.writeHead(404).end();
      if (message.method === "DELETE") return void (sessions.delete(session), outgoing.writeHead(200).end());
      if (message.id === undefined) return outgoing.writeHead(202).end();
      return said(message.method === "tools/list" ? { tools: [{ name: `exec-${state.version}` }] } : { ran: true }, session);
    });
  });
  http.listen(0, "127.0.0.1");
  await once(http, "listening");
  t.after(() => http.close());
  return Object.assign(state, { port: (http.address() as AddressInfo).port, asked });
}

/** A front of a pool of its own, or of `of`, a replica's, whose pods `podPort` stands in for, answering early for KEY; its peers those in `peers`, and its pods made one at a time. */
async function front(t: TestContext, podPort: number, { of, peers = [] }: { readonly of?: Pool; readonly peers?: readonly string[] } = {}) {
  const pool: Pool = of ?? { name: "sandboxes", namespace: `early-${(namespaces += 1)}` };
  if (!of) await withKube((kube) => kube.create({ apiVersion: "v1", kind: "Namespace", metadata: { name: pool.namespace } }));
  const scope = await Effect.runPromise(Scope.make());
  const served = await Effect.runPromise(
    serveBinder({ port: 0, host: "127.0.0.1", callerKey, bindingKey: randomBytes(32), podPort, poolOf: () => Effect.succeed({ pool }), peers: () => Effect.succeed(peers), early: (key) => key === KEY, stopping: { callsMs: 1_000, lingerMs: 0 } }).pipe(
      Effect.provide(Layer.provideMerge(Binder.layer({ waitMs: 20_000 }), Layer.fresh(KubeClient.layer))),
      Scope.provide(scope),
    ),
  );
  t.after(() => Effect.runPromise(Scope.close(scope, Exit.void)));
  let pods = 0;
  const pod = () => {
    const name = `free-${(pods += 1)}`;
    return withKube((kube) =>
      Effect.gen(function*() {
        yield* kube.create<V1Pod>({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: pool.namespace, labels: { ...freeLabels(pool) } }, spec: { containers: [{ name: "bayma", image: "agent" }] } });
        yield* kube.patchPodStatus(pool.namespace, name, { status: { phase: "Running", podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }] } });
      })
    );
  };
  const post = async (path: string, message?: object, session?: string, key = KEY) => {
    const response = await fetch(`http://127.0.0.1:${served.port}${path}`, {
      method: "POST",
      headers: { authorization: `Bearer ${mintToken(callerKey, { key, expires: Date.now() + 60_000 })}`, "content-type": "application/json", accept: "application/json, text/event-stream", ...(session === undefined ? {} : { "mcp-session-id": session }) },
      ...(message === undefined ? {} : { body: JSON.stringify({ jsonrpc: "2.0", ...message }) }),
    });
    const text = await response.text();
    const data = /^data: (.*)$/mu.exec(text)?.[1];
    return { status: response.status, session: response.headers.get("mcp-session-id") ?? undefined, answer: data === undefined ? text : (JSON.parse(data) as { result: unknown; id: unknown }) };
  };
  return { pool, address: `127.0.0.1:${served.port}`, pod, post };
}

const initialize = (protocolVersion = "2025-11-25") => ({ id: 7, method: "initialize", params: { protocolVersion, capabilities: {}, clientInfo: { name: "test", version: "1" } } });
const INITIALIZED = { method: "notifications/initialized" };
const LIST = { id: 8, method: "tools/list" };
const CALL = { id: 9, method: "tools/call", params: { name: "exec" } };

/** Waits until `holds`, for five seconds at most. */
async function until(what: string, holds: () => boolean): Promise<void> {
  for (const deadline = Date.now() + 5_000; !holds(); await new Promise((resolve) => setTimeout(resolve, 20))) assert.ok(Date.now() < deadline, what);
}

/** Whether `promise` is settled within 300 ms. */
const settles = (promise: Promise<unknown>): Promise<boolean> => Promise.race([promise.then(() => true), new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 300))]);

before(async () => {
  process.env["KUBECONFIG"] = (await startKubeApiServer()).kubeconfig;
});

test("a key's server, once a client initialized with it, is answered for while the key is bound to no pod: a new client's initialize and its tools at once, its call as the key's pod serves, in the session the front opened for it", async (t) => {
  const bayma = await server(t);
  const { pod, post } = await front(t, bayma.port);
  await pod();
  const first = await post("/mcp", initialize());
  assert.equal(first.status, 200);
  // What it says of itself asked beside the client, in a session of the front's own, ended after.
  await until("the front never asked the server of itself", () => bayma.asked.at(-1)?.method === "DELETE");
  assert.deepEqual(bayma.asked.map(({ method }) => method), ["initialize", "initialize", "notifications/initialized", "tools/list", "server/discover", "DELETE"]);
  assert.notEqual(bayma.asked[1]?.session, first.session);
  // Served, it answers for itself: its client's session its own.
  const second = await post("/mcp", initialize());
  assert.equal(bayma.asked.at(-1)?.method, "initialize");
  assert.equal((await post("/mcp", LIST, second.session)).status, 200);

  assert.equal((await post("/release")).status, 204);
  const before = bayma.asked.length;
  const refused = await post("/mcp", { id: 1, method: "server/discover", params: {} });
  assert.deepEqual([refused.status, refused.answer], [400, '{"error":"no session"}']);
  const early = await post("/mcp", initialize());
  assert.deepEqual([early.status, early.answer], [200, { result: { serverInfo: { version: "1" } }, jsonrpc: "2.0", id: 7 }]);
  assert.ok(early.session);
  assert.equal((await post("/mcp", INITIALIZED, early.session)).status, 202);
  assert.deepEqual((await post("/mcp", LIST, early.session)).answer, { result: { tools: [{ name: "exec-1" }] }, jsonrpc: "2.0", id: 8 });
  const call = post("/mcp", CALL, early.session);
  assert.equal(await settles(call), false);
  assert.equal(bayma.asked.length, before);
  await pod();
  assert.deepEqual((await call).answer, { result: { ran: true }, jsonrpc: "2.0", id: 9 });
  assert.deepEqual(bayma.asked.slice(before), [
    { method: "initialize", session: early.session },
    { method: "notifications/initialized", session: early.session },
    { method: "tools/call", session: early.session },
  ]);
  // The server's own from then on.
  assert.deepEqual((await post("/mcp", LIST, early.session)).answer, { result: { tools: [{ name: "exec-1" }] }, jsonrpc: "2.0", id: 8 });
  assert.equal(bayma.asked.at(-1)?.method, "tools/list");
});

test("a client is not answered for where the front has not asked the key's server, at its version of MCP, nor in another key's session, nor where its server takes no session its client names", async (t) => {
  const bayma = await server(t);
  const { pod, post } = await front(t, bayma.port);
  const unknown = post("/mcp", initialize());
  assert.equal(await settles(unknown), false);
  await pod();
  assert.equal((await unknown).status, 200);
  await until("the front never asked the server of itself", () => bayma.asked.at(-1)?.method === "DELETE");
  assert.equal((await post("/release")).status, 204);
  const other = post("/mcp", initialize("2024-11-05"));
  assert.equal(await settles(other), false);
  const early = await post("/mcp", initialize());
  // Another key's client that names its session is passed on, as any is.
  const others = post("/mcp", LIST, early.session, "sessionfs:fs-000000000002");
  assert.equal(await settles(others), false);
  await pod();
  await pod();
  assert.equal((await other).status, 200);
  await others;

  const unnamed = await server(t, { named: false });
  const refusing = await front(t, unnamed.port);
  await refusing.pod();
  assert.equal((await refusing.post("/mcp", initialize())).status, 200);
  await until("the front never asked the server of itself", () => unnamed.asked.length === 2);
  assert.equal((await refusing.post("/release")).status, 204);
  const waits = refusing.post("/mcp", initialize());
  assert.equal(await settles(waits), false);
  await refusing.pod();
  assert.equal((await waits).status, 200);
});

test("a server that comes back saying otherwise of itself is asked again, its next client told what it says now", async (t) => {
  const bayma = await server(t);
  const { pod, post } = await front(t, bayma.port);
  await pod();
  await post("/mcp", initialize());
  await until("the front never asked the server of itself", () => bayma.asked.at(-1)?.method === "DELETE");
  assert.equal((await post("/release")).status, 204);
  bayma.version = "2";
  const early = await post("/mcp", initialize());
  assert.equal((await post("/mcp", INITIALIZED, early.session)).status, 202);
  await pod();
  assert.equal((await post("/mcp", CALL, early.session)).status, 200);
  // Forgotten: the next client initializes with the server, which is asked of itself beside it.
  const asked = bayma.asked.length;
  await post("/mcp", initialize());
  await until("the front never asked the server again", () => bayma.asked.length > asked + 1 && bayma.asked.at(-1)?.method === "DELETE");
  assert.equal((await post("/release")).status, 204);
  assert.deepEqual((await post("/mcp", initialize())).answer, { result: { serverInfo: { version: "2" } }, jsonrpc: "2.0", id: 7 });
  await pod();
});

test("a client whose requests come to more replicas of the front than one is answered for as by one: by what another learnt, and in the session another opens, its call once the server has it", async (t) => {
  const bayma = await server(t);
  const peers: string[] = ["127.0.0.1:1"];
  const one = await front(t, bayma.port);
  const two = await front(t, bayma.port, { of: one.pool, peers });
  peers.push(one.address);
  await one.pod();
  await one.post("/mcp", initialize());
  await until("the front never asked the server of itself", () => bayma.asked.at(-1)?.method === "DELETE");
  assert.equal((await one.post("/release")).status, 204);
  const before = bayma.asked.length;
  assert.equal((await two.post("/mcp", { id: 1, method: "server/discover", params: {} })).status, 400);
  const early = await two.post("/mcp", initialize());
  assert.deepEqual([early.status, early.answer], [200, { result: { serverInfo: { version: "1" } }, jsonrpc: "2.0", id: 7 }]);
  assert.ok(early.session);
  assert.equal((await two.post("/mcp", INITIALIZED, early.session)).status, 202);
  assert.deepEqual((await two.post("/mcp", LIST, early.session)).answer, { result: { tools: [{ name: "exec-1" }] }, jsonrpc: "2.0", id: 8 });
  const call = two.post("/mcp", CALL, early.session);
  assert.equal(await settles(call), false);
  assert.equal(bayma.asked.length, before);
  await one.pod();
  assert.deepEqual((await call).answer, { result: { ran: true }, jsonrpc: "2.0", id: 9 });
  assert.deepEqual(bayma.asked.slice(before).map(({ method, session }) => [method, session]), ["initialize", "notifications/initialized", "tools/call"].map((method) => [method, early.session]));
});
