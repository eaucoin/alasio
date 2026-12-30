import assert from "node:assert/strict";
import { randomBytes } from "node:crypto";
import { writeFileSync } from "node:fs";
import { mock, test } from "node:test";

import type { KubernetesObject, V1Lease, V1Pod, V1PodTemplateSpec } from "@kubernetes/client-node";
import { Clock, Context, Effect, Exit, Layer, Logger, Schedule, Scope, Stream } from "effect";

import { Orders } from "./support/orders.ts";
import { Binder } from "../src/binder/binder.ts";
import { reconcile, touchLease } from "../src/binder/bindings.ts";
import { makeFreezes } from "../src/binder/freezes.ts";
import { freeLabels, type Pool } from "../src/binder/names.ts";
import { makePromotes } from "../src/gateway/promotes.ts";
import { makeSessions, type SessionsOptions } from "../src/gateway/sessions.ts";
import { KubeApiError, KubeClient } from "../src/kube/client.ts";
import { RESTORE_ANNOTATION, SESSION_TEMPLATE_ANNOTATION } from "../src/kube/sandbox-shape.ts";
import type { Manifest } from "../src/node-agent/agent.ts";
import type { Released } from "../src/node-agent/workspaces.ts";
import { sessionKey } from "../src/sandbox/names.ts";
import { NodeAgentError, type NodeAgents } from "../src/sandbox/node-agents.ts";

// The gateways' own binds, promotes and releases of one session, two gateways at once, in orders drawn from seeds (./support/orders.ts):
// what models/Ownership.lean searches of a model of them, tried of the code itself. A gateway ends, or is cut off from the API
// server for longer than its Lease holds, wherever the order has it. The API server, the node's agent and kubelet stand in for
// themselves, each doing in one step what it does in one, and what an agent began it ends, whoever asked. The session's state
// is a count of the execs its person was answered: a bind that comes back with another count lost some, or serves a session
// moved on elsewhere.
//
// ALASIO_ORDERS says how many orders are tried, from ALASIO_ORDERS_FROM on, and ALASIO_ORDER one alone, what was done in it printed.

const NODE = "node-a";
/** How long a pod's bayma holds its stop for a save as its pod ends, and how long bayma's own stop may take after. */
const STOP_WAIT_MS = 90_000;
const GRACE_MS = STOP_WAIT_MS + 30_000;
const KEY = sessionKey("fs-orders");
const REF = { environment: "main", workspace: "fs-orders" };
const POOL: Pool = { name: "sandboxes-none", namespace: "main" };
const BAYMA = { name: "bayma", image: "agent", command: ["/usr/bin/tini", "-s", "--", "node", "/opt/bayma/bayma.js"], args: ["mcp-http", "--state-dir", "/attach/ws/home/.bayma", "--stop-wait-ms", String(STOP_WAIT_MS)], volumeMounts: [{ name: "attach", mountPath: "/attach" }] };
const TEMPLATE: V1PodTemplateSpec = {
  metadata: { labels: { ...freeLabels(POOL) }, annotations: { [SESSION_TEMPLATE_ANNOTATION]: "t-current" } },
  spec: { runtimeClassName: "gvisor", terminationGracePeriodSeconds: GRACE_MS / 1000, containers: [BAYMA], volumes: [{ name: "attach", hostPath: { path: "/var/lib/alasio/attach" } }] },
};

/** A pod's sandbox: whether it runs, and which of the session's states it holds, as its bayma does. */
interface Sandbox {
  runs: "not yet" | "paused" | "running" | "frozen" | "saving" | "ended";
  holds: number;
}

/** What the gateways share: the API server's objects, kubelet and the node's agent, the store, and the session's person. */
class World {
  readonly objects = new Map<string, KubernetesObject>();
  readonly sandboxes = new Map<string, Sandbox>();
  /** The workspace's current snapshot, and those whose images the store holds. */
  current: Manifest | null = null;
  readonly images = new Set<string>();
  /** Which of the session's states each snapshot holds. */
  private readonly held = new Map<string, number>();
  record: Released | null = null;
  /** The pods whose bayma was told to go on with its stop. */
  private readonly stopped = new Set<string>();
  /** How many execs its person was answered, the state they last had it in. */
  latest = 0;
  /** When its person last had it run an exec. */
  askedAt = 0;
  /** What waits for an agent's answer, by whose it is. */
  private readonly asking = new Set<{ readonly of: number; readonly lost: () => void }>();
  /** Whose calls the API server and the agents do not hear, for now. */
  readonly cut = new Set<number>();
  private version = 0;
  private snapshots = 0;
  /** What the agent does of the workspace, one at a time. */
  private busy = false;
  private readonly turns: (() => void)[] = [];
  private readonly started: (() => void)[] = [];
  private readonly orders: Orders;

  constructor(orders: Orders) {
    this.orders = orders;
    this.objects.set("Node//node-a", { apiVersion: "v1", kind: "Node", metadata: { name: NODE }, status: { conditions: [{ type: "Ready", status: "True" }], allocatable: { memory: "64Gi" } } } as KubernetesObject);
    for (const name of ["free-0", "free-1", "free-2", "free-3", "free-4", "free-5"]) {
      const pod = this.put({ apiVersion: "v1", kind: "Pod", metadata: { name, namespace: POOL.namespace, labels: { ...TEMPLATE.metadata?.labels }, annotations: { ...TEMPLATE.metadata?.annotations } }, spec: { ...TEMPLATE.spec, nodeName: NODE } } as V1Pod);
      this.starts(pod);
    }
  }

  /** Cuts the process `of` off from the API server and the agents, the answers it waits for lost, until it is let through. */
  cutOff(of: number): void {
    this.cut.add(of);
    for (const asked of [...this.asking]) if (asked.of === of) asked.lost();
  }

  // The API server.

  private put<T extends KubernetesObject>(object: T): T {
    const kept = structuredClone({ ...object, metadata: { uid: randomBytes(8).toString("hex"), ...object.metadata, resourceVersion: String((this.version += 1)) } });
    this.objects.set(World.path(object), kept);
    return structuredClone(kept);
  }
  private static path = ({ kind, metadata }: KubernetesObject) => `${kind}/${metadata?.namespace ?? ""}/${metadata?.name ?? ""}`;
  pod(name: string): V1Pod | null {
    return (this.objects.get(`Pod/${POOL.namespace}/${name}`) as V1Pod | undefined) ?? null;
  }
  lease(): V1Lease | null {
    return ([...this.objects.values()].find(({ kind }) => kind === "Lease") as V1Lease | undefined) ?? null;
  }

  kube(of: number): KubeClient["Service"] {
    const ask = <A>(said: string, act: () => A | number): Effect.Effect<A, KubeApiError> =>
      this.orders.call<A, KubeApiError>(of, said, (answer) => {
        if (this.cut.has(of)) return answer(Effect.fail(new KubeApiError({ cause: "the API server is not reached" })));
        const done = act();
        answer(typeof done === "number" ? Effect.fail(new KubeApiError({ status: done, cause: `${said}: ${done}` })) : Effect.succeed(done));
      });
    const selects = (selector: string, { metadata }: KubernetesObject) =>
      selector.split(",").filter((each) => each !== "").every((each) => {
        const [name, value] = each.split("=");
        return value === undefined ? metadata?.labels?.[name!] !== undefined : metadata?.labels?.[name!] === value;
      });
    const writes = <T extends KubernetesObject>(object: T, least: (held: KubernetesObject | undefined) => number | null, made: (held: KubernetesObject) => T) => (): T | number => {
      const held = this.objects.get(World.path(object));
      return least(held) ?? this.put(made(held!));
    };
    const there = (held: KubernetesObject | undefined) => (held ? null : 404);
    return {
      read: (_api, kind, namespace, name) => ask(`reads ${kind} ${name}`, () => structuredClone(this.objects.get(`${kind}/${namespace}/${name}`) ?? null)),
      list: (_api, kind, namespace, selector) => ask(`lists ${kind}s`, () => structuredClone([...this.objects.values()].filter((each) => each.kind === kind && (each.metadata?.namespace ?? "") === namespace && selects(selector, each)))),
      create: (object) => {
        const made = writes(object, (held) => (held ? 409 : null), () => object);
        return ask(`creates ${object.kind} ${object.metadata?.name}`, () => {
          const done = made();
          if (typeof done !== "number" && done.kind === "Pod") this.starts(done);
          return done;
        });
      },
      replace: (object) =>
        ask(`replaces ${object.kind} ${object.metadata?.name} ${JSON.stringify([object.metadata?.annotations?.["alasio.dev/releasing"] && "releasing", object.metadata?.annotations?.["alasio.dev/released"] && "released", (object as V1Lease).spec?.holderIdentity])}`,
          writes(object, (held) => there(held) ?? (held?.metadata?.resourceVersion === object.metadata?.resourceVersion ? null : 409), (held) => ({ ...object, metadata: { ...object.metadata, uid: held.metadata?.uid } }) as typeof object)),
      patch: (_api, kind, namespace, name, patch) =>
        ask(`patches ${kind} ${name}`, writes({ kind, metadata: { namespace, name } } as KubernetesObject, there, (held) => ({ ...held, metadata: { ...held.metadata, annotations: { ...held.metadata?.annotations, ...(patch as KubernetesObject).metadata?.annotations } } }))),
      patchPodStatus: (_namespace, name, patch) => ask(`says of Pod ${name}: ${JSON.stringify((patch as V1Pod).status?.conditions?.map(({ type, reason }) => [type, reason]))}`, () => (this.says(name, (patch as V1Pod).status ?? {}) ? undefined : 404)).pipe(Effect.asVoid),
      watch: () => Stream.never,
      remove: (_api, kind, namespace, name, resourceVersion) =>
        ask(`removes ${kind} ${name}`, () => {
          const held = this.objects.get(`${kind}/${namespace}/${name}`);
          if (!held) return undefined;
          if (resourceVersion !== undefined && held.metadata?.resourceVersion !== resourceVersion) return 409;
          if (kind !== "Pod") this.objects.delete(`${kind}/${namespace}/${name}`);
          else this.deletes(name);
          return undefined;
        }).pipe(Effect.asVoid),
      exec: () => Effect.die("not asked"),
    };
  }

  // kubelet, and the sandboxes it runs.

  /** Merges `status` into the pod's, as a patch of it is: whether there is one. */
  private says(name: string, status: NonNullable<V1Pod["status"]>): boolean {
    const pod = this.pod(name);
    if (!pod) return false;
    const conditions = [...(pod.status?.conditions ?? []).filter(({ type }) => !status.conditions?.some((each) => each.type === type)), ...(status.conditions ?? [])];
    this.put({ ...pod, status: { ...pod.status, ...status, conditions } });
    return true;
  }
  private status(name: string, state: object, ready: boolean) {
    return this.says(name, { containerStatuses: [{ name: "bayma", image: "agent", imageID: "", ready, restartCount: 0, containerID: `containerd://c-${name}`, state }] });
  }
  /** Has kubelet start the pod made: its sandbox runs, or is restored, paused, where its pod says of what. */
  private starts(pod: V1Pod): void {
    const name = pod.metadata?.name ?? "";
    const restored = pod.metadata?.annotations?.[RESTORE_ANNOTATION] !== undefined;
    const sandbox: Sandbox = { runs: "not yet", holds: 0 };
    this.sandboxes.set(name, sandbox);
    const start = () => {
      if (sandbox.runs !== "not yet" || !this.pod(name)) return;
      sandbox.runs = restored ? "paused" : "running";
      this.put({ ...this.pod(name)!, spec: { ...this.pod(name)!.spec!, nodeName: NODE } });
      this.status(name, { running: {} }, !restored);
      this.says(name, { phase: "Running", podIP: "10.0.0.1", conditions: [{ type: "Ready", status: restored ? "False" : "True" }] });
      for (const each of this.started.splice(0)) each();
    };
    if (restored) this.orders.later(`kubelet starts ${name}`, start);
    else start();
  }
  /** Deletes the pod: its bayma holds its stop for a save, for as long as it is told to, then its sandbox ends, and it goes. */
  deletes(name: string): void {
    const pod = this.pod(name);
    if (!pod || pod.metadata?.deletionTimestamp) return;
    this.put({ ...pod, metadata: { ...pod.metadata, deletionTimestamp: new Date(this.orders.now + GRACE_MS) } });
    const goes = () => this.ends(name, () => this.orders.later(`kubelet lets ${name} go`, () => void this.objects.delete(`Pod/${POOL.namespace}/${name}`)));
    const until = this.orders.now + STOP_WAIT_MS;
    const looks = () => (["running", "frozen"].includes(this.sandboxes.get(name)!.runs) && !this.stopped.has(name) && this.orders.now < until ? this.orders.after(1_000, "", looks) : goes());
    this.orders.later(`kubelet stops ${name}`, looks);
  }
  /** Ends the pod's sandbox, once no save of it runs, then `then`. */
  private ends(name: string, then: () => void): void {
    const sandbox = this.sandboxes.get(name)!;
    if (sandbox.runs === "saving") return this.orders.after(500, `kubelet waits for ${name}'s save`, () => this.ends(name, then));
    sandbox.runs = "ended";
    this.status(name, { terminated: { exitCode: 0 } }, false);
    then();
  }

  // The node's agent, and the store.

  private turn(act: (done: () => void) => void): void {
    const run = () => {
      this.busy = true;
      act(() => {
        this.busy = false;
        this.turns.shift()?.();
      });
    };
    if (this.busy) this.turns.push(run);
    else run();
  }

  agents(of: number): NodeAgents {
    const failed = (call: string, status: number | undefined, reason: string) => Effect.fail(new NodeAgentError({ node: NODE, call, reason, ...(status === undefined ? {} : { status }) }));
    const ask = <A>(call: string, act: (answer: (with_: Effect.Effect<A, NodeAgentError>) => void) => void): Effect.Effect<A, NodeAgentError> =>
      this.orders.call<A, NodeAgentError>(of, `asks the agent: ${call}`, (answer) => {
        if (this.cut.has(of)) return answer(failed(call, undefined, "it is not reached"));
        let answered = false;
        const once = (with_: Effect.Effect<A, NodeAgentError>) => {
          if (answered) return;
          answered = true;
          this.asking.delete(asked);
          answer(with_);
        };
        const asked = { of, lost: () => once(failed(call, undefined, "its answer was lost")) };
        this.asking.add(asked);
        act(once);
      });
    const now = <A>(call: string, act: () => A) => ask<A>(call, (answer) => answer(Effect.succeed(act())));
    const unused = () => Effect.die("not asked");
    return {
      nodes: Effect.succeed([NODE]),
      releaseNodes: Effect.succeed({ nodes: [NODE], others: [], unready: [], unseen: 0 }),
      held: () => Effect.succeed({ node: NODE, releases: [{ release: "r1", cpuFeatures: [] }], cached: [] } as never),
      memoryBudget: () => Effect.succeed({ budgetBytes: 2 ** 32, budgetedBytes: 0 }),
      availableMemory: () => Effect.succeed(2 ** 33),
      memory: () => Effect.succeed({ availableBytes: 2 ** 33, budgetBytes: 2 ** 32, budgetedBytes: 0, sandboxes: [] }),
      guarded: () => Effect.succeed([]),
      attachments: () => Effect.succeed([]),
      attach: (_node, { pod }) => now(`attach ${pod}`, () => undefined),
      detach: (_node, _namespace, pod) => now(`detach ${pod}`, () => undefined),
      released: () => now("read the record", () => structuredClone(this.record)),
      setReleased: (_ref, into) => now(`record ${into?.snapshot ?? "none"}`, () => void (this.record = structuredClone(into))),
      current: () => now("read the current snapshot", () => structuredClone(this.current)),
      discard: () => Effect.succeed(true),
      abandon: () => Effect.succeed([]),
      abortRelease: () => Effect.succeed(false),
      readFile: () => now("read bayma's generation", () => new TextEncoder().encode(JSON.stringify({ schemaVersion: 1, generation: this.latest }))),
      forget: () =>
        ask("forget", (answer) => {
          const [current, waited] = [this.current, this.busy];
          this.turn((done) => {
            // One that waited forgets what was current as it was asked, alone.
            if (!waited) this.images.clear();
            if (!waited || this.current === current) this.current = null;
            answer(Effect.void);
            done();
          });
        }),
      spend: (_node, _ref, snapshot) => ask(`spend ${snapshot}`, (answer) => this.turn((done) => (this.current?.snapshot === snapshot && (this.current = null), answer(Effect.void), done()))),
      saved: () => ask("wait for its saves", (answer) => this.turn((done) => (answer(Effect.void), done()))),
      prepare: (_node, _ref, manifest) =>
        ask(`prepare ${manifest.snapshot}`, (answer) =>
          answer(this.images.has(manifest.snapshot) ? Effect.succeed({ manifest, imagePath: `/cache/${manifest.snapshot}`, source: "cache" as const }) : failed("prepare", 404, "its image is gone"))),
      checkpoint: (_node, { pod, podTemplate, live }) =>
        ask(`checkpoint ${pod}${live ? " live" : ""}`, (answer) =>
          this.turn((done) => {
            const sandbox = this.sandboxes.get(pod);
            if (sandbox?.runs !== "running" || !this.pod(pod)) return answer(failed("snapshot", 500, "its sandbox does not run")), done();
            const generation = sandbox.holds;
            const taken = {
              ...REF, snapshot: `s-${(this.snapshots += 1)}`, release: "r1", cpuFeatures: [], podTemplate, layers: [{ digest: "d" }], bytes: 1, takenAt: new Date(this.orders.now).toISOString(), pauseMs: 1, uploadMs: 1, durability: "store",
              ...(live ? { live: { stateDir: live.stateDir, generation, running: [] } } : { pod, caught: { stateDir: "", generation, running: [] } }),
            } as unknown as Manifest;
            this.held.set(taken.snapshot, sandbox.holds);
            const commits = () =>
              this.orders.later(`the agent commits ${taken.snapshot}`, () => {
                this.images.add(taken.snapshot);
                this.current = taken;
                answer(Effect.succeed(taken));
                done();
              });
            // Taken live, it runs on.
            if (live) return commits();
            sandbox.runs = "saving";
            this.orders.later(`${pod} ends, saved as ${taken.snapshot}`, () => {
              sandbox.runs = "ended";
              this.status(pod, { terminated: { exitCode: 0 } }, false);
              commits();
            });
          })),
      resume: (_node, { pod, snapshot }) =>
        ask(`resume ${pod}`, (answer) => {
          const look = () => {
            const sandbox = this.sandboxes.get(pod);
            if (!this.pod(pod) || sandbox?.runs === "ended") return answer(failed("resume", 504, "its pod does not run"));
            if (sandbox?.runs !== "paused") return void this.started.push(look);
            const holds = this.held.get(snapshot) ?? 0;
            // As its bayma's generation, on the workspace's files, says.
            if (holds !== this.latest) return answer(failed("resume", 410, "the session has moved on from it"));
            sandbox.holds = holds;
            sandbox.runs = "running";
            this.says(pod, { conditions: [{ type: "Ready", status: "True" }] });
            answer(Effect.void);
          };
          look();
        }),
      stop: (_node, { pod }) => now(`stop ${pod}`, () => void this.stopped.add(pod)),
      freeze: (_node, _namespace, pod, lease) =>
        ask(`freeze ${pod}`, (answer) => {
          const sandbox = this.sandboxes.get(pod);
          if (sandbox?.runs !== "running") return answer(failed("freeze", 409, "its sandbox does not run"));
          if (lease && this.lease()?.metadata?.resourceVersion !== lease.version) return answer(failed("freeze", 409, "its Lease moved"));
          sandbox.runs = "frozen";
          answer(Effect.void);
        }),
      thaw: (_node, _namespace, pod) =>
        ask(`thaw ${pod}`, (answer) => {
          const sandbox = this.sandboxes.get(pod);
          if (sandbox?.runs === "frozen") sandbox.runs = "running";
          answer(sandbox?.runs === "ended" || !this.pod(pod) ? failed("thaw", 404, "there is no such sandbox") : Effect.void);
        }),
      reclaim: unused, sync: unused, copy: unused, holdings: unused, workspaces: unused, collect: unused, restoreStandby: unused, bindFree: unused,
      writeFile: unused, createWorkspace: unused, cloneWorkspace: unused, removeWorkspace: unused, listWorkspaces: unused, listEnvironments: unused(), quota: unused,
    } as NodeAgents;
  }
}

/** A gateway, its process `of`: its binds and releases of the session, each as the front asks them. */
const gateway = (world: World, orders: Orders, of: number, freezing: boolean, promoteHoldMs: number) => {
  const freezes = makeFreezes();
  const context = Context.make(Clock.Clock, orders.clock(of));
  const options: SessionsOptions = {
    environments: { current: Effect.succeed([ENVIRONMENT]), named: () => Effect.succeed(ENVIRONMENT), ofNamespace: () => Effect.succeed(ENVIRONMENT) },
    mainNamespace: POOL.namespace,
    snapshots: {
      liveEverySeconds: 600,
      releases: [{ release: "r1", runtimeClassName: "gvisor-r1", gofer: { transport: "socket", pagesRetry: true }, standby: false }],
      templates: { none: { current: { ...TEMPLATE }, previous: null }, full: { current: { ...TEMPLATE }, previous: null } },
    },
    pools: { none: POOL.name, full: "sandboxes-full" },
    releaseAfterMs: 60_000,
    podPort: 1,
    quotaBytes: 2 ** 31,
    bindingKey: Buffer.alloc(32),
    ...(freezing ? { freeze: { freezes, idleSaveAfterMs: 20_000 } } : {}),
  };
  const quiet = Logger.layer([Logger.make(({ message }) => void orders.said.push(`  ${of} logs: ${String(message)}`))]);
  const run = <A, E>(effect: Effect.Effect<A, E>) => Effect.runPromiseExit(effect.pipe(Effect.provide(quiet), Effect.provideContext(context)));
  const kube = Layer.succeed(KubeClient, world.kube(of));
  const made = run(Effect.gen(function*() {
    const binder = yield* Binder;
    const scope = yield* Scope.make();
    const sessions = yield* makeSessions(options, world.agents(of), binder).pipe(Scope.provide(scope));
    const promotes = yield* makePromotes({ environments: options.environments, sessions, binder, agents: world.agents(of), token: "intake", requestBytes: () => 2 ** 29, holdMs: promoteHoldMs }).pipe(Scope.provide(scope));
    // As alasio tells it which session the chat's last turn ran in.
    yield* promotes.operate({ key: KEY, options: { environment: "main", mode: "none" } } as never, { method: "PUT", path: `/hints/main/${CHAT}`, body: new Uint8Array() } as never);
    return { binder, sessions, promotes };
  }).pipe(Effect.provide(Layer.provideMerge(Binder.layer({ waitMs: 120_000 }), kube))));
  const placed = Effect.gen(function*() {
    const { binder, sessions } = yield* Effect.flatten(Effect.promise(() => made));
    return { binder, ...(yield* sessions.place(KEY, { environment: "main", mode: "none" })) };
  });
  return {
    /** What a gateway does all along (src/gateway/gateway.ts), as often. */
    looks: () => run(Effect.gen(function*() {
      const { sessions } = yield* Effect.flatten(Effect.promise(() => made));
      const again = <E extends { readonly message: string }>(look: Effect.Effect<unknown, E>, everyMs: number) => Effect.forkChild(Effect.repeat(look.pipe(Effect.catch((error) => Effect.logWarning(error.message))), Schedule.spaced(everyMs)));
      yield* again(Effect.provide(reconcile(POOL, (lease) => sessions.lost(POOL, lease), (lease) => sessions.recordLost(POOL, lease)), kube), 60_000);
      yield* again(sessions.sweep, 5_000);
      yield* again(sessions.live, 5_000);
      yield* again(sessions.drain, 5_000);
      yield* Effect.never;
    })),
    /** Binds the session for a request, thawed where it is frozen, and passes the request on to its pod by `exec`, as the front does (src/binder/server.ts). */
    asks: (exec: (pod: string) => Effect.Effect<boolean>) =>
      run(Effect.gen(function*() {
        const { binder, pool, ...placement } = yield* placed;
        const bind = Effect.gen(function*() {
          const bound = yield* binder.bind(pool, KEY, { ...placement, markAfter: true });
          if (!bound.marking) yield* Effect.forkDetach(Effect.provide(touchLease(pool, KEY, yield* Clock.currentTimeMillis), kube).pipe(Effect.ignore));
          yield* freezes.ran(pool, KEY);
          return bound.pod;
        });
        let pod = yield* bind;
        for (let tries = 0; (yield* freezes.entering(pool, KEY)) === "frozen"; tries += 1) {
          if (tries === 5) return false;
          pod = yield* bind;
        }
        return yield* exec(pod).pipe(Effect.ensuring(freezes.left(pool, KEY)));
      })),
    /** Restores the session ahead of its turn, as its chat's message comes, and lets it go again where no turn claims it. */
    promotes: () => run(Effect.gen(function*() {
      const { promotes } = yield* Effect.flatten(Effect.promise(() => made));
      orders.said.push(`${of}'s promote came out ${yield* promotes.promoted("main", CHAT)}`);
    })),
    release: () => run(Effect.flatMap(placed, ({ binder, pool, release }) => binder.release(pool, KEY, release))),
  };
};
const CHAT = "1";
const ENVIRONMENT = { name: "main", namespace: POOL.namespace, parent: null };

/** What a bind and a release do that leaves something for another to finish, where they go no further. */
const STEPS = [/creates Lease/, /replaces Lease .*releasing/, /checkpoint/, /commits/, /record s-/, /released/, /creates Pod/, /kubelet starts/, /agent: resume/, /SnapshotUnspent/, /record none/, /agent: freeze/, /agent: thaw/, /EVICTED/, /s promote came out/] as const;

/** What went wrong in the order `seed` draws, and what was done in it. */
async function tried(seed: number): Promise<{ readonly wrong: string | null; readonly said: readonly string[] }> {
  const orders = new Orders(seed);
  const world = new World(orders);
  // What each gateway asks a pod's bayma how it stands.
  mock.method(globalThis, "fetch", () => Effect.runPromise(orders.call<Response, never>(-1, "asks bayma how it stands", (answer) => answer(Effect.succeed(Response.json({ execsRunning: 0, execsQueued: 0, idleSinceMs: world.askedAt, generation: world.latest }))))));
  let wrong: string | null = null;
  const freezing = orders.random() < 0.5;
  const promoting = orders.random() < 0.5;
  const promoteHoldMs = orders.one([2_000, 20_000]);
  const gateways = [0, 1].map((of) => ({ of, alive: true, ...gateway(world, orders, of, freezing, promoteHoldMs) }));
  type Gateway = (typeof gateways)[number];
  /** An exec of the session's person, passed to `pod`: whether it was answered. One passed to a pod frozen waits until it is thawed. */
  const exec = (pod: string): Effect.Effect<boolean> =>
    Effect.callback((resume) => {
      const sandbox = world.sandboxes.get(pod)!;
      const until = orders.now + 120_000;
      const runs = () => {
        if (sandbox.runs === "frozen") {
          if (orders.now < until) return orders.after(1_000, "", runs);
          wrong ??= `a request was passed to ${pod}, frozen, and nothing thaws it`;
        }
        // Ended since, as by a release by the other: the front binds again.
        if (sandbox.runs !== "running") return resume(Effect.succeed(false));
        if (sandbox.holds !== world.latest) wrong ??= `the session came back in ${pod} as it was at ${sandbox.holds}, not at ${world.latest}`;
        world.latest = sandbox.holds += 1;
        world.askedAt = orders.now;
        orders.said.push(`the person is answered from ${pod}, at ${world.latest}`);
        resume(Effect.succeed(true));
      };
      runs();
    });
  /** The session asked for by its person of a gateway, for an exec: whether it was answered. */
  const asks = async ({ of, asks: ask }: Gateway): Promise<boolean> => {
    orders.said.push(`the person asks ${of} for the session`);
    const exit = await ask(exec);
    if (Exit.isFailure(exit)) orders.said.push(`the person is refused: ${String(exit.cause)}`);
    return Exit.isSuccess(exit) && exit.value;
  };
  // What is asked, each as the order has it; and a gateway's end, or one's being cut off, or both, somewhere among it.
  let left = 6;
  let ready = false;
  const next = () => {
    if (left === 0) return;
    left -= 1;
    const alive = gateways.filter((each) => each.alive);
    const by = orders.one(alive);
    void (promoting && orders.random() < 0.4 ? by.promotes() : orders.random() < 0.5 ? asks(by) : by.release());
    orders.after(orders.one([0, 300, 2_000, 30_000, 65_000]), "", next);
  };
  orders.later("", next);
  for (const { looks } of gateways) void looks();
  // Its pod deleted by another, as a drain of its node deletes it, somewhere among it, or not.
  const evicted = orders.random() < 0.4;
  if (evicted) {
    orders.after(orders.one([300, 2_000, 5_000, 30_000]) + Math.floor(orders.random() * 1_000), "", () => {
      const name = world.lease()?.spec?.holderIdentity;
      if (name) orders.said.push(`${name} is EVICTED`), world.deletes(name);
    });
  }
  for (let faults = orders.one([0, 1, 1, 2]); faults > 0; faults -= 1) {
    const strikes = () => {
      if (ready) return;
      const faulted = orders.one(gateways.filter(({ alive }) => alive));
      // With no gateway to save it while its bayma holds its stop, a pod deleted by another ends unsaved, whatever they do: one is left to.
      const alone = evicted && gateways.some(({ of, alive }) => of !== faulted.of && (!alive || world.cut.has(of)));
      if (alone && world.cut.size > 0) return;
      if (gateways.every(({ alive }) => alive) && orders.random() < 0.5) {
        faulted.alive = false;
        orders.end(faulted.of);
      } else {
        orders.said.push(`${faulted.of} is CUT OFF`);
        world.cutOff(faulted.of);
        orders.after(alone ? 5_000 : orders.one([5_000, 90_000]), `${faulted.of} is reached again`, () => void world.cut.delete(faulted.of));
      }
    };
    // Anywhere, or close on one of the steps that others' come between.
    if (orders.random() < 0.4) orders.among(Math.floor(orders.random() * 600), strikes);
    else orders.upon(orders.one(STEPS), Math.floor(orders.random() * 12), strikes);
  }
  // Then, whatever came of it, its person has the session again, as they left it.
  let came = false;
  // Once all is asked, and what was cut off is reached again.
  const rests = () => (left === 0 && world.cut.size === 0 ? (ready = true) : orders.after(5_000, "", rests));
  orders.after(200_000, "", rests);
  if (!(await orders.until(() => wrong !== null || ready))) wrong ??= "nothing goes on";
  for (let tries = 0; !came && wrong === null && tries < 5; tries += 1) {
    let done = false;
    void asks(orders.one(gateways.filter(({ alive }) => alive))).then((answered) => ((came = answered), orders.after(30_000, "", () => (done = true))));
    if (!(await orders.until(() => done))) wrong ??= "the session is never had again";
  }
  if (!came) wrong ??= "the session is not had again";
  return { wrong, said: orders.said.filter((each) => each !== "") };
}

const only = process.env["ALASIO_ORDER"];

test("a session is had again as its person left it, in whatever order two gateways bind, promote and release it, one ending or cut off anywhere", { timeout: 1_200_000 }, async () => {
  if (only !== undefined) {
    const { wrong, said } = await tried(Number(only));
    // Whole, however soon the process ends.
    writeFileSync(1, `${said.join("\n")}\n`);
    assert.equal(wrong, null);
    return;
  }
  const count = Number(process.env["ALASIO_ORDERS"] ?? 300);
  const first = Number(process.env["ALASIO_ORDERS_FROM"] ?? 1);
  const wrong: string[] = [];
  for (let seed = first; seed < first + count; seed += 1) {
    const found = await tried(seed);
    if (found.wrong !== null) wrong.push(`${seed}: ${found.wrong}`);
  }
  assert.deepEqual(wrong, [], `ALASIO_ORDER=<n> says what was done in the order n`);
});
