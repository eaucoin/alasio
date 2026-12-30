/**
 * The sandbox gateway, a program of alasio's image on the floor: the binder's front
 * (../binder/server.ts) for session workspaces (./sessions.ts), folder conversations'
 * instances (./folders.ts) and conversations' harnesses (./harnesses.ts), as its configuration file
 * (GATEWAY_CONFIG_VARIABLE, which `alasio up` renders) and its keys (CALLER_KEY_VARIABLE,
 * BINDING_KEY_VARIABLE) say, a caller's token checked by the key of the environment it names,
 * of the caller key (../binder/names.ts environmentKey), as its alasio signs it, reaching the node agents with their token, as alasio does, forgetting a route it knew of a
 * binding another replica let go as the bindings' Leases are watched (../binder/live.ts), and
 * telling each environment's alasio of what happens to its sessions' and its harnesses'
 * bindings on the log (../events/events.ts).
 * What a gateway that ended left between a binding's steps is set right as it starts, and
 * every RECONCILE_MS after; bound pods are looked at for one to release every SWEEP_MS, and for
 * one ending though the gateway did not end it, released as it ends (./sessions.ts drain); the
 * pools' refusals by the sandbox pods' policy are counted every REFUSALS_MS (./refusals.ts);
 * what of main's snapshots no workspace has a use for is collected every COLLECT_MS
 * (./snapshots.ts collect); the platform's pods waiting for room on the node their claims hold
 * them to are given it every ROOM_MS, by the one replica that holds the room's Lease (./room.ts); where restores read the
 * bundled store from the nodes' networks, the policy that admits the nodes to it is kept to the cluster's nodes
 * (./store-admission.ts); and, where its configuration says so, chats' sessions are promoted ahead of their turns as the
 * webhook intake asks (./promotes.ts), and idle sessions frozen rather than released, held frozen for as long as the tier
 * policy says (./sessions.ts, ./tiers.ts). What stops it is logged.
 */
import { lookup } from "node:dns/promises";
import { readFileSync } from "node:fs";
import { hostname } from "node:os";

import type { V1PodTemplateSpec } from "@kubernetes/client-node";
import { Cause, Config, Context, Effect, Layer, Redacted, Schedule, Schema, type Scope } from "effect";
import { FetchHttpClient } from "effect/http";

import { Binder } from "../binder/binder.ts";
import { type BindingNamespaces, LiveBindings } from "../binder/live.ts";
import { reconcile } from "../binder/bindings.ts";
import { makeFreezes } from "../binder/freezes.ts";
import { environmentKey } from "../binder/names.ts";
import { serveBinder } from "../binder/server.ts";
import type { HeldTo } from "../binder/tokens.ts";
import { makeUpstreams } from "../binder/upstreams.ts";
import { Events } from "../events/events.ts";
import { KubeClient } from "../kube/client.ts";
import { makeLeader } from "../kube/leader.ts";
import { makeNodeAgents } from "../sandbox/node-agents.ts";
import { sandboxBaymaTelemetryEnv } from "../sandbox/telemetry.ts";
import { withLogScope } from "../shared/log.ts";
import { volumeIdOfKey } from "../sandbox/names.ts";
import { makeEnvironments } from "./environments.ts";
import { makeRefusalCount } from "./refusals.ts";
import {
  BINDING_KEY_VARIABLE,
  CALLER_KEY_VARIABLE,
  conversationOfHarnessKey,
  folderOfKey,
  GATEWAY_CONFIG_VARIABLE,
  GatewayConfig,
  heldToHarness,
  promoteToken,
} from "./names.ts";
import { makeFolderHints } from "./folder-hints.ts";
import { makeFolders } from "./folders.ts";
import { makeHarnesses } from "./harnesses.ts";
import { makePromotes, PROMOTE_HOLD_MS } from "./promotes.ts";
import { makeRoomKeeper, ROOM_LEASE_MS, ROOM_MS } from "./room.ts";
import { memoryRequestOf } from "./node-memory.ts";
import { makeSessions, sessionKeyAttributes } from "./sessions.ts";
import { keepNodesAdmitted } from "./store-admission.ts";
import { makeTierInputs } from "./tiers.ts";

/** How often bound pods are looked at for one to release, and at their sandboxes: each pod's bayma is asked no oftener than its polls (./sessions.ts). */
const SWEEP_MS = 5_000;
/** How often the pools' bindings are set right where a gateway ended between their steps. */
const RECONCILE_MS = 60_000;
/** How often the pools' refusals by the sandbox pods' policy are counted. */
const REFUSALS_MS = 30_000;
/** How often what of main's snapshots no workspace has a use for is collected. */
const COLLECT_MS = 10 * 60_000;

/** The gateway's configuration, read from its file once, as it starts, and checked. */
const loadConfig = Effect.gen(function*() {
  const path = yield* Config.String(GATEWAY_CONFIG_VARIABLE);
  const text = yield* Effect.try({ try: () => readFileSync(path, "utf8"), catch: (error) => new Error(`${GATEWAY_CONFIG_VARIABLE} ${path} cannot be read: ${String(error)}`) });
  return yield* Schema.decodeUnknownEffect(Schema.fromJsonString(GatewayConfig))(text);
});

/** A key, its text, from the variable `name`. */
const keyFrom = (name: string) => Effect.map(Config.Redacted(name), (key) => Buffer.from(Redacted.value(key)));

/** The gateway, as the module says. */
export const gateway: Effect.Effect<void, unknown, Scope.Scope> = Effect.gen(function*() {
  const config = yield* loadConfig;
  const callerKey = yield* keyFrom(CALLER_KEY_VARIABLE);
  const bindingKey = yield* keyFrom(BINDING_KEY_VARIABLE);
  const context = yield* Layer.build(Layer.mergeAll(Layer.provideMerge(Binder.layer({ waitMs: config.waitSeconds * 1000, attributesOf: sessionKeyAttributes }), KubeClient.layer), FetchHttpClient.layer));
  yield* Effect.gen(function*() {
    const binder = yield* Binder;
    const agents = yield* makeNodeAgents(config.nodeAgents);
    const environments = yield* makeEnvironments({ main: config.environment });
    const foldersNamespace = config.folders?.namespace ?? null;
    const events = yield* Events.fromEnvironment;
    // Conversations' harnesses, in pools of their own (./harnesses.ts).
    const harnesses = yield* makeHarnesses({ config: config.harnesses, environments, main: config.environment.name, bindingKey, events }, agents, binder);
    // The bindings' Leases watched, every environment's, the folder instances' and the harnesses', so a route this replica knew of a binding another released is let go.
    const namespaces: BindingNamespaces = {
      current: Effect.gen(function*() {
        const sessions = (yield* environments.current).map(({ namespace }) => namespace);
        return [...new Set([...sessions, ...(foldersNamespace ? [foldersNamespace] : []), ...(yield* harnesses.namespaces)])];
      }),
      known: (namespace) =>
        Effect.gen(function*() {
          if (namespace === foldersNamespace || (yield* harnesses.ownsNamespace(namespace))) return true;
          return (yield* environments.ofNamespace(namespace)) !== null;
        }),
    };
    const live = Context.get(yield* Layer.build(LiveBindings.layer({ namespaces })), LiveBindings);
    const baymaTelemetry = sandboxBaymaTelemetryEnv();
    // The freezes of the sessions' pods, where they are frozen, which the front passes its requests by (../binder/freezes.ts).
    const freezes = config.freeze ? makeFreezes() : undefined;
    // What the tier policy reads of each session, as alasio's hints and the promotes tell it (./tiers.ts), where sessions are frozen.
    const tierInputs = config.freeze ? makeTierInputs() : undefined;
    // The connections the front keeps to each bound pod between the requests it passes there (../binder/upstreams.ts).
    const upstreams = makeUpstreams();
    yield* Effect.addFinalizer(() => Effect.sync(upstreams.close));
    const sessions = yield* makeSessions(
      {
        environments,
        pools: config.pools,
        releaseAfterMs: config.releaseAfterSeconds * 1000,
        podPort: config.podPort,
        bindingKey,
        quotaBytes: config.quotaBytes,
        snapshots: config.snapshots,
        mainNamespace: config.environment.namespace,
        // Bound pods' bayma exports each signal the gateway exports, to the receiver, where the installation exports any.
        telemetry: config.receiver && Object.keys(baymaTelemetry).length > 0 ? { ...config.receiver, env: baymaTelemetry } : undefined,
        // Idle sessions frozen rather than released, where the installation freezes them, once a save of theirs as they idled is in
        // the store and holds them as they are.
        freeze: freezes
          ? {
            freezes,
            inputs: tierInputs,
            holdMaxMs: config.frozenHoldMaxSeconds === null ? undefined : config.frozenHoldMaxSeconds * 1000,
            promoteHoldMs: config.promote ? PROMOTE_HOLD_MS : undefined,
            reclaim: config.reclaim,
          }
          : undefined,
        // A node's room, as the pods of alasio's own namespaces hold it, those whose bindings it watches, and its other pods' reserve.
        roomNamespaces: namespaces.current,
        otherPodsReserveBytes: config.otherPodsReserveBytes,
        // A promote's restore's pod of a class one below a turn's.
        ...(config.promotePriorityClass ? { promotePriorityClass: config.promotePriorityClass } : {}),
        // The front's connections kept to a pod let go before any save or freeze of it.
        beforeSave: upstreams.drop,
      },
      agents,
      binder,
    );
    // Which folder instance each chat's last turn ran in, recorded where the gateway's restarts do not forget it, where chats are
    // promoted and there are folder instances (./folder-hints.ts).
    const folderHints = config.folders && config.promote ? yield* makeFolderHints(config.folders.namespace) : undefined;
    // Folder conversations' instances, where the installation has folder workspaces (./folders.ts).
    const folders = config.folders
      ? yield* makeFolders({
        namespace: config.folders.namespace,
        template: config.folders.template as V1PodTemplateSpec,
        stateRoot: config.folders.stateRoot,
        releaseAfterMs: config.folders.releaseAfterSeconds * 1000,
        main: config.environment.name,
        podPort: config.podPort,
        bindingKey,
      }, binder)
      : null;
    // Chats' sessions promoted ahead of their turns, where the installation promotes them (./promotes.ts); and alasio's hints
    // heard, with its conversations' gaps, where it promotes them or freezes idle ones.
    const promotes = config.promote || config.freeze
      ? yield* makePromotes({
        environments,
        sessions,
        binder,
        agents,
        token: promoteToken(callerKey),
        requestBytes: (mode) => memoryRequestOf((config.snapshots?.templates[mode].current as V1PodTemplateSpec | undefined)?.spec),
        inputs: tierInputs,
        roomNamespaces: namespaces.current,
        otherPodsReserveBytes: config.otherPodsReserveBytes,
        // main's folder instances too, as their chats' messages come, where there are any.
        folders: folders && folderHints ? { main: config.environment.name, instances: folders, hints: folderHints } : undefined,
      })
      : null;
    // Of the pools there are as each round begins, the folder instances' and the harnesses' among them, each binding lost told of as its kind's.
    const setRight = Effect.gen(function*() {
      const workspaces = [...(yield* sessions.pools), ...(folders ? [folders.pool] : [])].map((pool) => ({ pool, lost: sessions.lost, recordLost: sessions.recordLost }));
      const harnessed = (yield* harnesses.pools).map((pool) => ({ pool, lost: harnesses.lost, recordLost: () => Effect.succeed(true) }));
      return [...workspaces, ...harnessed];
    }).pipe(Effect.flatMap((pools) =>
      Effect.forEach(pools, ({ pool, lost, recordLost }) =>
        reconcile(pool, (lease) => lost(pool, lease), (lease) => recordLost(pool, lease)).pipe(
          Effect.tap(({ pods, leases, broken }) =>
            pods.length + leases.length + broken.length > 0
              ? Effect.logInfo(`set ${pool.namespace}/${pool.name} right: deleted ${pods.join(", ") || "no pod"}, let go ${leases.join(", ") || "no Lease"}, deleted ${broken.join(", ") || "no free pod"} a container of which ended or started again`)
              : Effect.void
          ),
          Effect.catch((error) => Effect.logWarning(`setting ${pool.namespace}/${pool.name} right failed: ${error.message}`)),
        ), { discard: true })));
    yield* setRight;
    yield* Effect.forkScoped(Effect.repeat(setRight, Schedule.spaced(RECONCILE_MS)));
    const countRefusals = yield* makeRefusalCount(sessions.pools);
    yield* Effect.forkScoped(Effect.repeat(
      countRefusals.pipe(Effect.catch((error) => Effect.logWarning(`counting the pod policy's refusals failed: ${error.message}`))),
      Schedule.spaced(REFUSALS_MS),
    ));
    yield* Effect.forkScoped(Effect.repeat(
      sessions.sweep.pipe(
        Effect.tap((released) => (released.length > 0 ? Effect.logInfo(`released ${released.join(", ")}`) : Effect.void)),
        Effect.catch((error) => Effect.logWarning(`looking at bound pods failed: ${error.message}`)),
      ),
      Schedule.spaced(SWEEP_MS),
    ));
    // As often, each bound pod whose bayma ended, released, and the snapshot taken live of each that runs kept true to it.
    yield* Effect.forkScoped(Effect.repeat(
      sessions.live.pipe(Effect.catch((error) => Effect.logWarning(`looking at bound pods' sandboxes failed: ${error.message}`))),
      Schedule.spaced(SWEEP_MS),
    ));
    yield* Effect.forkScoped(Effect.repeat(sessions.collect, Schedule.spaced(COLLECT_MS)));
    // Room made for the platform's pods on the node their claims hold them to, of what there is cheapest to make again (./room.ts),
    // by the replica that holds the room's Lease alone.
    const { lease, ...roomConfig } = config.room;
    const own = process.env["POD_NAME"] ?? null;
    const leader = makeLeader({ namespace: roomConfig.namespace, name: lease, identity: own ?? hostname(), durationMs: ROOM_LEASE_MS, renewEveryMs: ROOM_MS });
    // Let go as the gateway stops, so the replica that follows it, a roll's among them, makes room at once.
    yield* Effect.addFinalizer(() => leader.release);
    const room = makeRoomKeeper({
      ...roomConfig,
      own,
      leads: leader.leads,
      fresh: leader.fresh,
      pools: Effect.map(Effect.all([sessions.pools, harnesses.pools]), ([workspaces, harnessed]) => [...workspaces, ...(folders ? [folders.pool] : []), ...harnessed]),
    });
    yield* Effect.forkScoped(Effect.repeat(
      room.round.pipe(Effect.catch((error) => Effect.logWarning(`looking at the platform's pods waiting for room failed: ${error.message}`))),
      Schedule.spaced(ROOM_MS),
    ));
    // The cluster's nodes admitted to the bundled store, which restores read from the nodes' networks, where they do (./store-admission.ts).
    if (config.storeFromNodes) yield* Effect.forkScoped(keepNodesAdmitted(yield* KubeClient, config.storeFromNodes.namespace, config.storeFromNodes.name, config.storeFromNodes.storeLabels));
    // The folder instances', as often: each idle one released, one of another template than its own sooner, and each whose
    // bayma ended.
    if (folders) {
      yield* Effect.forkScoped(Effect.repeat(
        folders.sweep.pipe(
          Effect.tap((released) => (released.length > 0 ? Effect.logInfo(`released ${released.join(", ")}`) : Effect.void)),
          Effect.catch((error) => Effect.logWarning(`looking at folder instances failed: ${error.message}`)),
        ),
        Schedule.spaced(SWEEP_MS),
      ));
      yield* Effect.forkScoped(Effect.repeat(
        folders.live.pipe(Effect.catch((error) => Effect.logWarning(`looking at folder instances' bayma failed: ${error.message}`))),
        Schedule.spaced(SWEEP_MS),
      ));
    }
    // The harnesses', as often: each idle one released, drained first, and each whose host ended, or whose pod ends.
    yield* Effect.forkScoped(Effect.repeat(
      harnesses.sweep.pipe(
        Effect.tap((released) => (released.length > 0 ? Effect.logInfo(`released ${released.join(", ")}`) : Effect.void)),
        Effect.catch((error) => Effect.logWarning(`looking at bound harnesses failed: ${error.message}`)),
      ),
      Schedule.spaced(SWEEP_MS),
    ));
    yield* Effect.forkScoped(Effect.repeat(
      harnesses.live.pipe(Effect.catch((error) => Effect.logWarning(`looking at bound harnesses' pods failed: ${error.message}`))),
      Schedule.spaced(SWEEP_MS),
    ));
    // As often, the bound pods ending though the gateway did not end them, each released in the background as its bayma holds its stop.
    yield* Effect.forkScoped(Effect.repeat(
      sessions.drain.pipe(
        Effect.tap((began) => (began.length > 0 ? Effect.logInfo(`releasing ${began.join(", ")}, as their pods end`) : Effect.void)),
        Effect.catch((error) => Effect.logWarning(`looking at ending bound pods failed: ${error.message}`)),
      ),
      Schedule.spaced(SWEEP_MS),
    ));
    const served = yield* serveBinder({
      port: config.port,
      callerKey: ({ options }) => (options?.["environment"] === undefined ? null : environmentKey(callerKey, options["environment"])),
      bindingKey,
      podPort: config.podPort,
      poolOf: (key, options) =>
        folders && folderOfKey(key) ? folders.place(key, options) : conversationOfHarnessKey(key) ? harnesses.place(key, options) : sessions.place(key, options),
      // The folder instances' listing, where there are folder instances; chats' hints, where sessions are promoted; the rest, the sessions'.
      operate: (claims, operation) =>
        folders && /^\/folders(\/|$)/u.test(operation.path)
          ? folders.operate(claims, operation)
          : /^\/harnesses(\/|$)/u.test(operation.path)
          ? harnesses.operate(claims, operation)
          : promotes && /^\/hints(\/|$)/u.test(operation.path)
          ? promotes.operate(claims, operation)
          : sessions.operate(claims, operation),
      ...(promotes && config.promote ? { promote: promotes.promote } : {}),
      routeHeld: live.holds,
      boundOf: live.boundOf,
      freezes,
      upstreams,
      // A workspace's token held to its conversation's harness's binding, as alasio gives one.
      grants: (key: string, held: HeldTo) => heldToHarness(key, held.key),
      // What a harness's bound host tells, told its environment's alasio as the gateway's, the host holding no principal of the log.
      relay: harnesses.relay,
      // Each request passed to a session's pod, its bayma asked how it stands as the bound pods are next looked at.
      relayed: sessions.relayed,
      // A session's bayma alone, whose turns start beside its restore: a folder instance's waits for its bind.
      early: (key) => volumeIdOfKey(key) !== null,
      // Every replica's address but its own, which answers its own waiting.
      peers: () =>
        Effect.tryPromise(() => lookup(config.peers, { all: true })).pipe(
          Effect.map((addresses) => addresses.map(({ address }) => `${address}:${config.port}`).filter((peer) => !peer.startsWith(`${process.env["POD_IP"] ?? ""}:`))),
          Effect.orElseSucceed(() => []),
        ),
      attributesOf: sessionKeyAttributes,
    });
    yield* Effect.logInfo(`the sandbox gateway serves on port ${served.port}, for ${(yield* environments.current).map(({ name }) => name).join(", ")}`);
  }).pipe(Effect.provide(context));
}).pipe(
  Effect.tapCause((cause) => Effect.logError(`Fatal error: ${Cause.pretty(cause)}`)),
  withLogScope("sandbox-gateway"),
);
