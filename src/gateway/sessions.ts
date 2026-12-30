/**
 * The sandbox gateway's session workspaces, on the binder (../binder/): a session's
 * workspace, `sessionfs:<volume id>`, bound to a pod of its environment's pool of its
 * internet (`none` or `full`), as its caller's token says (`environment`, `mode`), of the
 * environments there are (./environments.ts); the pod readied by the node agent of its node
 * attaching the workspace into it, with the binding's token beside it, which the pod's bayma
 * starts on; and released once its bayma has run no exec, and no request of it has come, for
 * `releaseAfterMs` (../binder/sweep.ts): its sandbox saved whole by its node's agent, which
 * ends it, the release through once its snapshot is in the store; then, in the background, the
 * workspace detached once it has ended, then the pod deleted, so a pod serves one binding, the
 * key bound anew only then. Whether a bound pod is idle is asked of its bayma by the sweep at
 * most once every `idlePollMs` (IDLE_POLL_MS by default) while its execs run, and, while they do
 * not, once as it is bound and again once its wait could be over: as the bayma it asked said,
 * since its last exec, `releaseAfterMs` from it. The look at bound pods (live) asks each bayma how it
 * stands as well, every `statusPoll.firstMs` while anything goes on in it, less often the longer
 * it stays idle (STATUS_POLL), as each ask wakes it; that ask is no part of its release.
 *
 * Its callers reach workspaces through it alone (operate), each of its own environment, as its
 * token names it, signed by that environment's key: the node agents are the gateway's. Under
 * /workspace, of the token's key's workspace:
 * - `POST /workspace`: makes it, of `quotaBytes` (204); again, sets its quota anew.
 * - `DELETE /workspace`: deletes it (204), as it does one there is not, its snapshots
 *   forgotten with it (./snapshots.ts forget), under its binding's Lease, which binds of it
 *   wait for; 409 while it is bound, or being bound or released, but once a release of it is
 *   through, its pod's end after it waited for (../binder/binder.ts hold).
 * - `GET /workspace/files?path=<path>&max=<bytes>`, `PUT /workspace/files?path=<path>`: its
 *   file at `path`, as the node agents read and write one (200, 204).
 * - `GET /workspace/quota`: `{ capacityBytes, usedBytes }` (200); 404 where it has none.
 * - `POST /workspace/forks`, `{ environment, workspace }`: makes `workspace` of `environment` a
 *   clone of it (204), where `environment` is the caller's own or one branched from it, as
 *   its namespace records (./environments.ts): main forks into its branches, and a branch
 *   into itself alone, holding no key of any other's; 403 elsewhere. A fork of a workspace
 *   released into a snapshot is given a copy of it, and recorded released into it, so it
 *   restores as its source would (./snapshots.ts copy), under the bindings' Leases of both;
 *   one of a workspace bound is a clone of its files alone, once its sandbox has written them
 *   through to its node's mount (syncBound); 409 while the fork is bound, or
 *   being bound or released.
 * - `GET /workspace/all`: `{ workspaces }`, the names of the environment's workspaces (200).
 * And of no workspace, to main's token alone (403 to any other environment's):
 * - `GET /snapshots/releases`: `{ releases }`, by each gVisor release, the snapshots of every
 *   environment's workspaces it took that they may be restored from, `<namespace>/<workspace>/
 *   <snapshot>` (./snapshots.ts releasesNamed), as `alasio up` and `alasio status` read it (200).
 * What is refused is `{ error }` with its status; a node agent's refusal is its own, and
 * what failed otherwise 502.
 *
 * A bound pod is its pool's ReplicaSet's no more, its owner let go as it is claimed, and the
 * bound pods' disruption budget (cli/src/manifests/disruption.ts boundBudget) refuses its
 * eviction: `kubectl drain` refuses a node holding one but with --force, and then waits for
 * the binding's release, as it idles, into its snapshot, which the session's next bind
 * restores on another node. A bound pod deleted outright, not evicted, is saved as its bayma
 * holds its stop (drain, below). A lock a workspace's file held through the mount of a node
 * that died holds for up to about seven minutes, until workspace storage cleans the sessions
 * of its clients that died (cli/src/manifests/workspace-storage.ts staleSessions), and blocks
 * the workspace restored elsewhere until then.
 *
 * Where its gateway freezes sessions (`freeze`), a session found idle as one is released is frozen
 * instead, where its last save that reached the store holds it as it is now: one is taken as it
 * idles, `idleSaveAfterMs` into its idle period (./snapshots.ts keepLive), and its freeze waits
 * for it; one whose save failed, or is of none, as of a session not snapshotted, is released as
 * today, as is one on a node cordoned, as a drain cordons it. Its binding's Lease says so first
 * (../binder/bindings.ts TIER_ANNOTATION), and its gateway waits `settleMs` for every front's
 * watch of the Leases to hear of it, so none routes a request to it but through a bind, which
 * thaws it; then its node's agent pauses its sandbox (../node-agent/freeze.ts), unless something
 * moved meanwhile, which leaves it running: a request of it came, or is under way, through the
 * gateway's front, its Lease moved, as its active stamp does, or its bayma, asked just before the
 * pause, says an exec ran or is asked, or its state moved on. Its agent pauses it of its Lease at
 * the version its mark left alone, read under the lock its thaws take, so another replica's bind
 * that marked it running meanwhile has the freeze refused; and a bind that thaws it marks it
 * running, then thaws it again, so a pause between the two is undone. Each freeze and thaw of a session runs by the freezes
 * the front passes its requests by (../binder/freezes.ts), one at a time: a request that comes
 * as its pod is paused waits for the pause, then finds it thawed at once, as one that came
 * meanwhile, or the Lease moved, has it be; and one that comes once it is frozen binds it
 * again, whatever route the front knew. A bind of it, as a request of it or its promote
 * asks one, thaws it before it serves (place's `thaw`). One frozen that no bind thaws is held for
 * as long as the tier policy says (./tiers.ts), past its last request, never less than
 * `releaseAfterMs` nor more than `holdMaxMs` where that is given, then released as an idle one is,
 * thawed first so its save runs, as one released by its caller, or ending, is; so is one frozen on
 * a node cordoned, as a drain cordons it first, as the gateway next looks at its ending pods
 * (drain), rather than once its time frozen is through, which the drain would wait for; the oldest
 * frozen on a node over its budget of what is held ahead, or nearing kubelet's eviction, as each
 * sweep finds it (budget); and the oldest frozen, as a bind finds no node with room for its pod's
 * request, or as a pod of alasio's namespaces is Pending for want of memory, one at a time while
 * the one released holds its pod still (room), but for a promote's (./promotes.ts), which takes
 * room to spare alone and makes room for none. One its agent could not
 * freeze is released as today, thawed first, unless its agent surely paused nothing (it refused the
 * freeze, or was never reached), as a freeze given up as it ran may have paused it, which its
 * agent's own sweep thaws too where this thaw fails. A frozen session is priced by what it holds of
 * its node, its memory or its pod's request, the more (./tiers.ts). One a promote holds for its
 * turn is not frozen meanwhile (holdTurn); one frozen that a fork of it syncs is thawed first.
 *
 * Its idle save is taken `idleSaveAfterMs` into its idle period, as late as its save allows before
 * its freeze, up to a minute before it: what a process in the sandbox changes after it, its state
 * generation not moving, is lost with a frozen pod that is lost, where a release would have saved
 * it; and a release soon after an idle save saves it again, unchanged.
 *
 * Its metrics: how long each attach and detach took (ATTACH_DURATION, DETACH_DURATION), and
 * each binding released, by why (./releases.ts RELEASES): `idle`, released by its sweep; `asked`, by its
 * caller; `drained`, frozen on a node being drained; `lost`, its pod gone while it was bound;
 * `deleted`, its pod ended by other than the gateway, as a drain ends one, saved first where its bayma holds its stop (./snapshots.ts
 * saveStopping), its workspace detached once its containers stopped (drain); `budget` and `room`, frozen and released as the tier
 * policy says. Each of its pool's namespace. And the tier policy's decisions (./tiers.ts TIER_DECISIONS).
 */
import { lookup } from "node:dns/promises";

import type { V1Node, V1Pod, V1PodTemplateSpec } from "@kubernetes/client-node";
import { Clock, Effect, Schema, type Scope } from "effect";

import { type Binder, BindStepFailed, containersStopped, type Holding, type Released, type ReleaseSteps } from "../binder/binder.ts";
import { activeAt, type BindingLease, frozen, FROZEN_BY_ANNOTATION, heldLeases, markReclaimed, markTier, readLease, reclaimedOf, RELEASING_ANNOTATION } from "../binder/bindings.ts";
import type { Freezes } from "../binder/freezes.ts";
import { BINDING_LABEL, KEY_ANNOTATION, keyHash, type Pool, POOL_LABEL } from "../binder/names.ts";
import { type Answer, type Operation, type Placement, PlacementRefused } from "../binder/server.ts";
import { baymaIdleness, IDLE_POLL_MS, type Idleness, lingered, makeSweep } from "../binder/sweep.ts";
import { bindingToken, type TokenClaims } from "../binder/tokens.ts";
import { type KubeApiError, KubeClient } from "../kube/client.ts";
import { BAYMA_CONTAINER } from "../kube/sandbox-shape.ts";
import type { NodeAgentError, NodeAgents, NodeMemoryView } from "../sandbox/node-agents.ts";
import { isValidVolumeId, sessionKey, volumeIdOfKey } from "../sandbox/names.ts";
import { type Attributes, meter } from "../telemetry/index.ts";
import type { Environments } from "./environments.ts";
import type { GatewaySnapshots as GatewaySnapshotsConfig } from "./names.ts";
import { killedForMemory, memoryRunOutOf, released } from "./releases.ts";
import { mayRunOn, memoryRequestOf, OTHER_PODS_REQUEST_BYTES, requestRoomOn, wantingRoom } from "./node-memory.ts";
import { BaymaStatus, makeGatewaySnapshots } from "./snapshots.ts";
import { counted, type Hold, holdOf, makeTierInputs, overBudget, pressureOf, reclaimedHoldOf, reclaimOf, T3_RESTORE_MS, T4_RESTORE_MS, type TierInputs, TRIGGER_BYTES } from "./tiers.ts";

/** The metrics of the gateway's sessions, as the module says. */
export const ATTACH_DURATION = "alasio.gateway.attach.duration";
export const DETACH_DURATION = "alasio.gateway.detach.duration";
const attachDuration = meter.createHistogram(ATTACH_DURATION, { description: "How long a node agent took to attach a workspace into its bound pod", unit: "s" });
const detachDuration = meter.createHistogram(DETACH_DURATION, { description: "How long a node agent took to detach a workspace from its released pod", unit: "s" });

/** What the spans of a key's requests, binds and releases say of it beside it: the workspace it names, where it names a session's. */
export const sessionKeyAttributes = (key: string): Attributes => {
  const volumeId = volumeIdOfKey(key);
  return volumeId === null ? {} : { "alasio.sandbox.name": volumeId };
};

/** `effect`, its duration, when it succeeds, recorded on `histogram` of `pool`'s namespace. */
const timed = <A, E, R>(histogram: typeof attachDuration, pool: Pool, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  Effect.gen(function*() {
    const started = yield* Clock.currentTimeMillis;
    const value = yield* effect;
    histogram.record(((yield* Clock.currentTimeMillis) - started) / 1000, { "k8s.namespace.name": pool.namespace });
    return value;
  });

/** A session's internet. */
export type NetMode = "none" | "full";

/** The count of the sessions the gateway froze, and thawed, as the module says. */
export const FREEZES = "alasio.gateway.freezes";
const freezes = meter.createCounter(FREEZES, { description: "Sessions the gateway froze as they idled, and thawed as they were bound again, by what it did (frozen, thawed)" });

/** How long after a session's Lease says it is frozen its gateway waits to freeze it, unless the gateway's freezes say: for every front's watch of the Leases to hear of it. */
export const FREEZE_SETTLE_MS = 1_000;

/**
 * How long what a node's agent said of its memory is taken as said, for the tier policy: three of the gateway's sweeps, so
 * each node's agent is asked once in three, its own answer read afresh each time, not each sweep's.
 */
const NODE_MEMORY_FRESH_MS = 15_000;

/** How long after a frozen session is released for room on a node no other is there, while the one released still holds its pod: its end. */
const ROOM_RELEASE_SETTLE_MS = 5 * 60_000;
/** How long after the pod of a frozen session released for room on a node has gone no other is released there: the scheduler's next try of what waits. */
const ROOM_GONE_SETTLE_MS = 15_000;

/** How often a frozen session's hold is reckoned again at most, as its node's memory, and so its hold, moves. */
const HOLD_POLL_MS = 60_000;

/** How long before an idle session may be frozen, at `releaseAfterMs`, it is saved, unless the gateway's freezes say: room for its save to reach the store. */
export const IDLE_SAVE_LEAD_MS = 60_000;

/** How the gateway freezes idle sessions, as the module says. */
export interface SessionsFreeze {
  /** The freezes of the gateway's pods, which its front passes requests by (../binder/freezes.ts): each freeze and thaw runs by them. */
  readonly freezes: Freezes;
  readonly settleMs?: number | undefined;
  /** The longest a frozen session is held past its last request, whatever the tier policy says: none unless given. */
  readonly holdMaxMs?: number | undefined;
  /** What the gateway keeps of each session for the tier policy (./tiers.ts): its conversation's gaps, and its promotes' outcomes; the seed alone unless given. */
  readonly inputs?: TierInputs | undefined;
  /** Where sessions are promoted, how long a promote holds one for its bind (./promotes.ts PROMOTE_HOLD_MS), which the policy charges a wasted promote: none promoted unless given. */
  readonly promoteHoldMs?: number | undefined;
  /** How long a session's bayma is idle before it is saved, as its freeze waits for: IDLE_SAVE_LEAD_MS before `releaseAfterMs` unless given. */
  readonly idleSaveAfterMs?: number | undefined;
  /** How long what a node's agent said of its memory is taken as said: NODE_MEMORY_FRESH_MS unless given. */
  readonly memoryFreshMs?: number | undefined;
  /** How long after the pod of a frozen session released for room on a node has gone no other is released there: ROOM_GONE_SETTLE_MS unless given. */
  readonly roomGoneSettleMs?: number | undefined;
  /** Whether a frozen session held long enough has its memory moved to its node's swap, as the tier policy says (./tiers.ts reclaimOf): none unless given. */
  readonly reclaim?: boolean | undefined;
  /** When a frozen session is reclaimed, as the tier policy says it: ./tiers.ts reclaimOf unless given. */
  readonly reclaimOf?: typeof reclaimOf | undefined;
}

/** How long a frozen session whose reclaim its agent refused is not asked to be reclaimed again. */
export const RECLAIM_RETRY_MS = 10 * 60_000;

/** Whether `error`, a freeze's, says its agent paused nothing: it refused the freeze, as of no sandbox (404) or none to freeze now (409), or was never asked. */
const pausedNothing = (error: NodeAgentError | KubeApiError): boolean =>
  error._tag === "NodeAgentError" && (error.unsent === true || error.status === 404 || error.status === 409);

/** What the gateway's sessions are given: its environments, each pool's name by its internet, and when a pod is released. */
export interface SessionsOptions {
  readonly environments: Environments;
  readonly pools: Readonly<Record<NetMode, string>>;
  readonly releaseAfterMs: number;
  /** The port bound pods' bayma serves on. */
  readonly podPort: number;
  /** The key bindings' tokens are signed with. */
  readonly bindingKey: Buffer;
  /** How often a bound pod's bayma is asked whether it is idle, at most: IDLE_POLL_MS unless given. */
  readonly idlePollMs?: number;
  /** How soon a bound pod's bayma is asked how it stands again, as its pods are looked at (live): STATUS_POLL unless given. */
  readonly statusPoll?: StatusPoll;
  /**
   * Where bound pods' bayma exports its telemetry, where it does: the session telemetry
   * receiver's host and port, its address resolved as each pod is readied, as a session with
   * no internet resolves no name, and the variables that say what it exports.
   */
  readonly telemetry?: { readonly host: string; readonly port: number; readonly env: Readonly<Record<string, string>> } | undefined;
  /** The quota of a workspace made or forked, in bytes. */
  readonly quotaBytes: number;
  /** How main's sessions are snapshotted (./snapshots.ts), none where they are not, and main's sessions' namespace. */
  readonly snapshots?: GatewaySnapshotsConfig | null;
  readonly mainNamespace?: string;
  /** How long after a restore on a node the next standby is made there, as ./standbys.ts says unless given. */
  readonly standbyAfterMs?: number;
  /** How idle sessions are frozen rather than released, as the module says: none is unless given. */
  readonly freeze?: SessionsFreeze | undefined;
  /** What lets go the connections the front keeps to a pod, before any save or freeze of it is asked (./snapshots.ts beforeSave): none unless given. */
  readonly beforeSave?: ((namespace: string, pod: string) => void) | undefined;
  /**
   * The namespaces whose pods hold a node's room, which the gateway reads (./node-memory.ts): alasio's own, its harnesses' pools', and
   * each environment's sessions'. Its pools' alone unless given.
   */
  readonly roomNamespaces?: Effect.Effect<readonly string[]> | undefined;
  /** What the pods of a node outside those namespaces request of its memory, as a node's room counts it (./node-memory.ts): OTHER_PODS_REQUEST_BYTES unless given. */
  readonly otherPodsReserveBytes?: number | undefined;
  /** The PriorityClass of a promote's restore's pod, one below a turn's (./promotes.ts): its pool template's unless given. */
  readonly promotePriorityClass?: string | undefined;
}

/** The most of a workspace's file read where the caller says no less: a received file's, as the node agents write one. */
const MAX_READ_BYTES = 64 * 1024 ** 2;

/** What a fork asks for: the environment, and the name of the workspace there, made a clone; null where `body` is not that. */
function forkOf(body: Uint8Array): { readonly environment: string; readonly workspace: string } | null {
  try {
    const asked: unknown = JSON.parse(Buffer.from(body).toString("utf8"));
    if (typeof asked !== "object" || asked === null) return null;
    const { environment, workspace } = asked as Record<string, unknown>;
    return typeof environment === "string" && isValidVolumeId(workspace) ? { environment, workspace } : null;
  } catch {
    return null;
  }
}

/** How long an ask of a bayma's status may take. */
const STATUS_TIMEOUT_MS = 5_000;

/** How soon a bound pod's bayma is asked how it stands again, once asked: `firstMs` at first, at most `mostMs`. */
export interface StatusPoll {
  readonly firstMs: number;
  readonly mostMs: number;
}
/**
 * How soon a bound pod's bayma is asked how it stands again by the look at bound pods (live),
 * once asked, by default: 5 s, as its pods are looked at, while anything goes on in it; twice as
 * long as last time, to a minute at most, each time it says nothing went on since it was last
 * asked, as each ask wakes its server, which writes then, and a session's saves grow with it.
 */
export const STATUS_POLL: StatusPoll = { firstMs: 5_000, mostMs: 60_000 };

/**
 * When a binding's bayma was last asked how it stands, by the look at bound pods, how long its
 * next ask waits from then, what it said, and the binding's Lease's active stamp then.
 */
interface StatusAsked {
  readonly at: number;
  readonly everyMs: number;
  readonly idleSinceMs: number | null;
  readonly generation: number | null;
  readonly activeAt: number | null;
}

/** The runtime's ids of `pod`'s containers, as its status names them. */
const containerIdsOf = (pod: V1Pod): string[] =>
  (pod.status?.containerStatuses ?? []).flatMap(({ containerID }) => (containerID ? [containerID.replace(/^[a-z]+:\/\//u, "")] : []));

/** The gateway's sessions; see makeSessions. */
export interface Sessions {
  /**
   * Where `key` is bound, by its caller's token's options, and how its pod is readied; its restore on a node of `onlyOn`
   * alone, where it is given (./snapshots.ts restoring); and, of a promote's (./promotes.ts), no frozen session released for
   * its pod's room, as a promote takes room to spare alone.
   */
  readonly place: (key: string, options: Readonly<Record<string, string>>, onlyOn?: ReadonlySet<string>, promote?: boolean) => Effect.Effect<Placement, PlacementRefused>;
  /**
   * Releases the binding of `key` of `pool` to the pod `pod`, a promote's that no bind claimed (./promotes.ts), as an idle
   * one is: saved whole first, then ended; kept, never released, where its bayma runs an exec or has one asked, or cannot say,
   * or a request of it was stamped on its Lease since the promote's own bind stamped it at `heldAt`, as the release reads the
   * Lease it marks releasing by its version. How it went, as the binder says it, counted released as `unclaimed`.
   */
  readonly releaseUnclaimed: (pool: Pool, key: string, pod: string, heldAt: number) => Effect.Effect<Released, KubeApiError | BindStepFailed>;
  /** Runs `effect`, a promote's bind of `key` of `pool`, as a promote's: its pod, Pending for want of room, has no frozen session released for it. */
  readonly promoting: <A, E, R>(pool: Pool, key: string, effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
  /** Holds the session `key` of `pool` for a promote's turn until `untilMs`, as the module says: not frozen meanwhile. */
  readonly holdTurn: (pool: Pool, key: string, untilMs: number) => Effect.Effect<void>;
  /** Every pool the gateway binds in now, of every environment there is. */
  readonly pools: Effect.Effect<readonly Pool[]>;
  /** Releases each bound pod of the gateway's pools that is idle by `now`, as the module says, and says which, counting each. */
  readonly sweep: Effect.Effect<readonly string[], KubeApiError>;
  /**
   * Releases each bound pod of the gateway's pools that is ending though the gateway did not end it, and each frozen on a node
   * being drained, as the module says, in the background: which keys, of those it began.
   */
  readonly drain: Effect.Effect<readonly string[], KubeApiError>;
  /** Looks at each bound pod for one whose bayma ended, and of each that runs spends the snapshot it was restored from and keeps the snapshot taken of it live true to it, as the module says. */
  readonly live: Effect.Effect<void, KubeApiError>;
  /** Tells it a request of the binding `binding`, its Lease's uid, was relayed to its pod: its bayma asked how it stands as its pods are next looked at. */
  readonly relayed: (binding: string) => Effect.Effect<void>;
  /** Records what the binding `lease` of `pool`, whose pod went while it was bound, is released into, while its Lease holds still: whether it is recorded. */
  readonly recordLost: (pool: Pool, lease: BindingLease) => Effect.Effect<boolean>;
  /** Collects what of main's snapshots no workspace has a use for (./snapshots.ts collect). */
  readonly collect: Effect.Effect<void>;
  /** Counts a binding of `pool` let go as its pod went while it was bound, as lost. */
  readonly lost: (pool: Pool, lease: BindingLease) => Effect.Effect<void>;
  /** Answers a caller's request of its workspaces, as the module says. */
  readonly operate: (claims: TokenClaims, operation: Operation) => Effect.Effect<Answer>;
}

/** The gateway's sessions, as the module says, on the node agents, the binder, and the KubeClient, what they run in the background run while the scope lasts. */
export const makeSessions = Effect.fnUntraced(function*(
  { environments, pools: poolNames, releaseAfterMs, podPort, bindingKey, idlePollMs = IDLE_POLL_MS, statusPoll = STATUS_POLL, telemetry, quotaBytes, snapshots: snapshotsConfig = null, mainNamespace = "", standbyAfterMs, freeze, roomNamespaces, otherPodsReserveBytes = OTHER_PODS_REQUEST_BYTES, promotePriorityClass, beforeSave }: SessionsOptions,
  agents: NodeAgents,
  binder: Binder["Service"],
): Effect.fn.Return<Sessions, never, KubeClient | Scope.Scope> {
  const kube = yield* KubeClient;
  const snapshots = yield* makeGatewaySnapshots({
    agents,
    snapshots: snapshotsConfig,
    mainNamespace,
    port: podPort,
    ...(standbyAfterMs === undefined ? {} : { standbyAfterMs }),
    // Saved as they idle, where they are frozen, so a freeze waits for a save that holds them.
    idleSaveAfterMs: freeze ? freeze.idleSaveAfterMs ?? Math.max(0, releaseAfterMs - IDLE_SAVE_LEAD_MS) : undefined,
    beforeSave,
  });
  const pools = Effect.map(environments.current, (current) => current.flatMap(({ namespace }) => (Object.values(poolNames) as string[]).map((name): Pool => ({ name, namespace }))));
  /** The namespaces whose pods hold a node's room, as the gateway reads them. */
  const roomIn = roomNamespaces ?? Effect.map(pools, (all) => [...new Set(all.map(({ namespace }) => namespace))]);
  /** `node`'s room for a pod's memory request, as the scheduler counts it (./node-memory.ts); null where it cannot be told. */
  const roomOn = (node: string): Effect.Effect<number | null> =>
    Effect.flatMap(roomIn, (namespaces) => requestRoomOn(kube, node, namespaces, otherPodsReserveBytes)).pipe(Effect.orElseSucceed(() => null));
  /** The room kept free on each node beside its frozen sessions: a sandbox's request, of the larger pool's template. */
  const headroomBytes = Math.max(
    ...(["none", "full"] as const).map((mode) => memoryRequestOf((snapshotsConfig?.templates[mode].current as V1PodTemplateSpec | undefined)?.spec)),
  );
  /** The address `host` resolves to. */
  const addressOf = (host: string): Effect.Effect<string, BindStepFailed> =>
    Effect.tryPromise({ try: () => lookup(host), catch: (error) => new BindStepFailed({ reason: `${host} did not resolve: ${String(error)}` }) }).pipe(Effect.map(({ address }) => address));

  /**
   * Of a reclaimed session about to be thawed, its pages to come back from its node's swap as it runs, `lease` saying how many: where
   * its node's memory, as its agent says it now, would leave less than the policy's trigger once they are back, the oldest
   * other frozen session on its node released, in the background, so its thaw waits on nothing (./tiers.ts TRIGGER_BYTES).
   */
  const roomToThaw = (lease: BindingLease | null, key: string, node: string): Effect.Effect<void> =>
    Effect.gen(function*() {
      const reclaimed = lease ? reclaimedOf(lease) : null;
      if (!reclaimed || !node) return;
      viewed.delete(node);
      const view = yield* memoryOf(node);
      const back = reclaimed.movedBytes;
      if (view === null || view.availableBytes - back >= TRIGGER_BYTES) return;
      const others = ((yield* frozenByNode).get(node) ?? []).filter((parked) => parked.key !== key);
      yield* Effect.forkDetach(releaseOldest(others, "room", `as ${key}, reclaimed, is thawed on ${node}, its ${back} bytes coming back from its swap into ${view.availableBytes} available`));
    }).pipe(Effect.catch((error) => Effect.logWarning(`could not make room on ${node} for ${key}'s thaw: ${error.message}`)));

  /** Thaws `pod`, the frozen pod of `key`'s binding in `pool`, by its node's agent, once a freeze of it under way is through (../binder/freezes.ts thawing); room made first where it was reclaimed (roomToThaw). */
  const thaw = (pool: Pool, key: string, pod: V1Pod): Effect.Effect<void, BindStepFailed> => {
    const room = freeze?.reclaim ? Effect.flatMap(Effect.provideService(readLease(pool, key), KubeClient, kube).pipe(Effect.orElseSucceed(() => null)), (lease) => roomToThaw(lease, key, pod.spec?.nodeName ?? "")) : Effect.void;
    const thawing = Effect.andThen(room, agents.thaw(pod.spec?.nodeName ?? "", pool.namespace, pod.metadata?.name ?? "")).pipe(
      Effect.tap(() => Effect.sync(() => freezes.add(1, { "alasio.gateway.freeze.action": "thawed" }))),
      Effect.mapError((error) => new BindStepFailed({ reason: `its frozen pod could not be thawed: ${error.message}` })),
    );
    return freeze ? freeze.freezes.thawing(pool, key, thawing) : thawing;
  };

  /**
   * Thaws the pod `name` of `key`'s binding in `pool`, where the gateway freezes sessions, whatever its Lease says, as a release
   * or a drain of it does first, for its save to run: its agent thaws what it froze of it, and nothing of one it did not, as a
   * freeze counted failed may yet have paused it. Where it freezes none, one its Lease says is frozen alone, as an installation
   * that froze sessions and freezes none since leaves its Lease: its agent resumes it, where an earlier agent froze it, so no
   * save runs in a paused sandbox. Its Lease, which the release holds and renews, is left as it is, as the release ends it: one
   * whose release fails, kept frozen as it says, is thawed again by its next bind.
   */
  const thawed = (pool: Pool, key: string, name: string): Effect.Effect<void, KubeApiError | BindStepFailed> =>
    Effect.gen(function*() {
      if (!freeze) {
        const lease = yield* Effect.provideService(readLease(pool, key), KubeClient, kube);
        if (!lease || !frozen(lease)) return;
      }
      const pod = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
      if (pod) yield* thaw(pool, key, pod);
    });

  const place = (key: string, options: Readonly<Record<string, string>>, onlyOn?: ReadonlySet<string>, promote = false): Effect.Effect<Placement, PlacementRefused> =>
    Effect.gen(function*() {
      const volumeId = volumeIdOfKey(key);
      if (!volumeId) return yield* new PlacementRefused({ reason: `${key} is no session workspace's` });
      const environment = options["environment"] === undefined ? null : yield* environments.named(options["environment"]);
      if (!environment) return yield* new PlacementRefused({ reason: `there is no environment ${options["environment"] ?? "named"} of sessions` });
      const mode = options["mode"];
      if (mode !== "none" && mode !== "full") return yield* new PlacementRefused({ reason: `a session's internet is none or full, not ${mode ?? "unsaid"}` });
      const pool = { name: poolNames[mode], namespace: environment.namespace };
      // Its workspace attached into `pod`'s directory on `node`, its binding's token beside it, on
      // which its bayma starts, with the variables `given` beside its telemetry's; the directory made
      // now where `made`, for a restore's pod made after.
      const attachInto = (node: string, pod: string, binding: string, made: boolean, given: Readonly<Record<string, string>> = {}) =>
        Effect.gen(function*() {
          const env = { ...(telemetry ? { ...telemetry.env, OTEL_EXPORTER_OTLP_ENDPOINT: `http://${yield* addressOf(telemetry.host)}:${telemetry.port}` } : {}), ...given };
          yield* timed(attachDuration, pool, agents.attach(node, {
            environment: environment.namespace,
            workspace: volumeId,
            pod,
            token: bindingToken(bindingKey, { key, binding, namespace: environment.namespace }),
            env,
            ...(made ? { made } : {}),
          })).pipe(Effect.mapError((error) => new BindStepFailed({ reason: error.message })));
        });
      // Restored from the snapshot it was released into, where it was, by a pod of its own, or its node's standby, its workspace attached first (./snapshots.ts).
      const restoring = snapshots.restoring(pool, volumeId, mode, {
        attach: (node, pod, binding, env, made) => attachInto(node, pod, binding, made, env),
        detach: (node, pod) => detachOnceGone(pool, node, pod),
        // Where sessions are frozen, room made first for the pod its restore makes, where no node has any, by the oldest frozen
        // session's release; never for a promote's, which takes room to spare alone.
        restoring: freeze && !promote ? roomFor(memoryRequestOf((snapshotsConfig?.templates[mode].current as V1PodTemplateSpec | undefined)?.spec)) : undefined,
        // A promote's pod of a class one below a turn's, so a turn's pod is placed first where both wait for room.
        ...(promote && promotePriorityClass ? { priorityClassName: promotePriorityClass } : {}),
      }, onlyOn);
      return {
        pool,
        make: restoring.make,
        // A frozen one thawed as it is bound again.
        thaw: (pod) => thaw(pool, key, pod),
        // Released as it is when idle: saved whole first, then, as the release is answered, ended and detached, then deleted.
        release: savedThenEnded(pool, volumeId, released(pool, "asked")),
        // A bind of it while its release saves it asks that release, copy-on-write, to be aborted, so it runs on for the bind; not
        // one that ends its pod (./snapshots.ts abortRelease). One released to make room or keep a node's budget, or to drain a
        // cordoned node, that a bind aborts keeps that memory, or the node, busy until the next sweep releases it again.
        abortRelease: (pod) => snapshots.abortRelease(pool, volumeId, pod),
        // A free pod's workspace attached; what was attached into one whose readying failed,
        // which the binder deletes, detached once its containers stopped, its directory with it.
        prepare: (got, binding, holding) =>
          restoring.ready(got, (pod) => attachInto(pod.spec?.nodeName ?? "", pod.metadata?.name ?? "", binding, false), holding).pipe(
            Effect.tapError((error) => (error.superseded === true ? Effect.void : unready(pool, got))),
          ),
        // One a gateway that ended had restored, and let run, before its bind was through, taken as it is.
        adopt: (left) => snapshots.adopt(pool, volumeId, left),
      };
    });

  /**
   * Detaches, in the background, what was attached into `got`, a pod of `pool` whose readying
   * failed, which its binder deletes: once its containers have stopped, on its node, its
   * directory there with it, as one that never ran has one kubelet made.
   */
  const unready = (pool: Pool, got: V1Pod): Effect.Effect<void> =>
    Effect.gen(function*() {
      const name = got.metadata?.name ?? "";
      const latest = ((yield* kube.read("v1", "Pod", pool.namespace, name).pipe(Effect.orElseSucceed(() => null))) as V1Pod | null) ?? got;
      const node = latest.spec?.nodeName;
      if (node) yield* detachOnceGone(pool, node, name);
    });

  /** Detaches, in the background, what was attached into `name`'s directory on `node`, once its containers have stopped, or it is gone, its directory there with it. */
  const detachOnceGone = (pool: Pool, node: string, name: string): Effect.Effect<void> =>
    Effect.asVoid(Effect.forkDetach(Effect.gen(function*() {
      yield* stopped(pool, name);
      const last = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
      yield* timed(detachDuration, pool, agents.detach(node, pool.namespace, name, last ? containerIdsOf(last) : []));
    }).pipe(Effect.catch((error) => Effect.logWarning(`could not detach what was attached into ${pool.namespace}/${name}, whose readying failed: ${error.message}`)))));

  /**
   * Waits until `name`'s containers have all stopped, or it is gone, for as long as its grace is (containersStopped):
   * sessions.snapshots.stopWait and its bayma's own stop, of a snapshotted session's.
   */
  const stopped = (pool: Pool, name: string): Effect.Effect<void, KubeApiError | BindStepFailed> =>
    Effect.asVoid(Effect.provideService(containersStopped(pool, name), KubeClient, kube));

  /**
   * A release of the binding of the workspace `volumeId` of `pool`: before it, the sandbox of
   * its bound pod saved whole, its release recorded for its next bind (./snapshots.ts), so the
   * release is through once its snapshot is in the store; a save that leaves it running fails
   * the release, which keeps the binding. After it, its pod's deletion ends what of it runs on,
   * and the workspace is detached once its containers stopped (endAndDetach), for the binder to
   * delete the pod, the key bound anew only then. `through` is run once the release is.
   */
  const savedThenEnded = (pool: Pool, volumeId: string, through: Effect.Effect<void> = Effect.void): ReleaseSteps<KubeApiError | BindStepFailed, KubeApiError | NodeAgentError | BindStepFailed> => {
    let saved: V1Pod | null = null;
    return {
      before: ({ pod: name, holding }) =>
        Effect.gen(function*() {
          // A reclaimed one, its idle save its state as it froze, released into that save, never thawed, as a thaw would fault
          // its pages back as its save reads them: its pod ended, paused, by its node's agent once it is deleting.
          const unthawed = releasedReclaimed(pool, volumeId, name, holding).pipe(
            Effect.catchTag("NodeAgentError", (error) => Effect.fail(new BindStepFailed({ reason: `its release into its idle save could not be recorded: ${error.message}` }))),
          );
          if (yield* unthawed) {
            saved = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
            return yield* through;
          }
          // A frozen one thawed first, as its save runs in it: one reclaimed whose idle save is no longer its snapshot among
          // them, room made first for its pages coming back as a bind's thaw makes it (thawed, roomToThaw).
          yield* thawed(pool, sessionKey(volumeId), name);
          saved = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
          // Ending already, as its node's drain deletes it: saved while its bayma holds its stop, as a drain of it is.
          if (saved?.metadata?.deletionTimestamp !== undefined) {
            yield* drained(pool, volumeId, saved, holding).pipe(Effect.catchTag("NodeAgentError", (error) => Effect.fail(new BindStepFailed({ reason: error.message }))));
            saved = null;
            return yield* through;
          }
          if (saved && (yield* snapshots.save(pool, volumeId, name, holding)) === "keep") return yield* new BindStepFailed({ reason: `its sandbox was not saved, and runs on` });
          // Gone already, as of a release its gateway left part way: released into what that one saved of it, if anything.
          if (!saved) {
            yield* snapshots.releasedUnsaved(pool, volumeId, name, null, holding).pipe(
              Effect.mapError((error) => new BindStepFailed({ reason: `what it is released into, its pod gone, could not be recorded: ${error.message}` })),
            );
          }
          yield* through;
        }),
      after: () => (saved ? endAndDetach(pool, saved) : Effect.void),
    };
  };

  /**
   * Where `volumeId` of `pool` is frozen, reclaimed, and its idle save, taken live as it idled, is its snapshot still, as its
   * freeze required: its release recorded into that save, and true; false otherwise, its release to thaw and save it as any.
   * Where the gateway reclaims none, false at once, its Lease not read: a session reclaimed before reclaims were turned off is
   * thawed and saved as any frozen one, its pages faulted back as its save reads them, as the swap's removal would.
   */
  const releasedReclaimed = (pool: Pool, volumeId: string, name: string, holding: Holding): Effect.Effect<boolean, KubeApiError | NodeAgentError> =>
    Effect.gen(function*() {
      if (!freeze?.reclaim) return false;
      const lease = yield* Effect.provideService(readLease(pool, sessionKey(volumeId)), KubeClient, kube);
      if (!lease || !frozen(lease) || reclaimedOf(lease) === null || lease.spec?.holderIdentity !== name) return false;
      if ((yield* snapshots.liveSnapshotOf(pool, volumeId)) === null) return false;
      yield* snapshots.releasedUnsaved(pool, volumeId, name, null, holding);
      yield* Effect.logInfo(`released ${pool.namespace}/${volumeId}, reclaimed, into its idle save, unthawed`);
      return true;
    });

  /** Whether bayma's status `after` says nothing went on in it since it said `before`: no exec running nor queued, and its last exec's end and its state generation as they were. */
  const unmoved = (before: BaymaStatus, after: BaymaStatus | null): boolean =>
    after !== null && after.execsRunning === 0 && after.execsQueued === 0 && after.idleSinceMs !== null && after.idleSinceMs === before.idleSinceMs && after.generation === before.generation;

  /**
   * Freezes the session `key` of `pool`, bound to `pod` by `lease`, its bayma saying it is idle as `idle` says, as the
   * module says, by `gate`, which the front passes its requests by (../binder/freezes.ts): its Lease marked frozen, then,
   * once its settle is through, frozen only where no request of it came meanwhile here, nor is under way, its Lease is as
   * the mark left it, and its bayma, asked again just before its pause, says nothing went on in it since `idle`; and, once
   * paused, thawed at once where a request came here meanwhile, or its Lease moved, as its active stamp or another
   * replica's bind of it moves it. `frozen`; `changed`, as a request of it came, so it runs on; or `failed`, its agent not
   * freezing it, which leaves it running.
   */
  const frozenNow = (pool: Pool, key: string, lease: BindingLease, pod: V1Pod, idle: BaymaStatus, { freezes: gate, settleMs = FREEZE_SETTLE_MS }: SessionsFreeze): Effect.Effect<"frozen" | "changed" | "failed", KubeApiError> => {
    let outcome: "frozen" | "changed" | "failed" = "changed";
    return gate.freezing(pool, key, (window) =>
      Effect.gen(function*() {
        const read = <A, E>(effect: Effect.Effect<A, E, KubeClient>) => Effect.provideService(effect, KubeClient, kube);
        const node = pod.spec?.nodeName ?? "";
        const name = pod.metadata?.name ?? "";
        // Named this replica's, and this freeze's: a bind that thaws it tells it from another replica's, and from a freeze after it.
        const marked = yield* read(markTier(lease, "T1", { [FROZEN_BY_ANNOTATION]: `${binder.replica}:${yield* Clock.currentTimeMillis}` }));
        if (!marked) return "running" as const;
        const quiet = yield* window.settle(settleMs);
        const settled = yield* read(readLease(pool, key));
        // Just before its pause: its bayma asked again, where nothing else moved.
        const still = quiet && settled && settled.metadata?.resourceVersion === marked.metadata?.resourceVersion ? yield* statusOf(settled, pod) : null;
        if (!settled || !unmoved(idle, still) || !(yield* window.quiet)) {
          if (settled && frozen(settled)) yield* read(markTier(settled, "T0"));
          return "running" as const;
        }
        // The front's connections kept to it let go first, as none may stay open across its pause.
        yield* Effect.sync(() => beforeSave?.(pool.namespace, name));
        // Of its Lease as it is now, frozen, alone: its agent refuses it where another replica's bind moved it meanwhile.
        const done = yield* Effect.result(agents.freeze(node, pool.namespace, name, { name: settled.metadata?.name ?? "", version: settled.metadata?.resourceVersion ?? "" }));
        if (done._tag === "Failure") {
          yield* Effect.logWarning(`${key}'s pod ${name} could not be frozen, so it is released as an idle one is: ${done.failure.message}`);
          // Thawed, unless its agent surely paused nothing: it refused the freeze (404, 409), or was never reached. One given up
          // as it ran, or answered otherwise, may have paused its pod, which its agent undoes too, as its own sweep does in the end.
          if (!pausedNothing(done.failure)) {
            const thawedAfter = yield* Effect.result(agents.thaw(node, pool.namespace, name));
            if (thawedAfter._tag === "Failure") yield* Effect.logWarning(`${key}'s pod ${name}, whose freeze failed, could not be thawed, so its agent's sweep thaws it: ${thawedAfter.failure.message}`);
          }
          yield* read(markTier(settled, "T0"));
          outcome = "failed";
          return "running" as const;
        }
        // What came as it was paused: a request here, which waits for this freeze to be through; its Lease stamped active by
        // another replica's request; or a bind of it there, which marks it running; any of which has it thawed at once.
        const after = yield* read(readLease(pool, key));
        const moved = !after || !frozen(after) || after.metadata?.resourceVersion !== settled.metadata?.resourceVersion || activeAt(after) !== activeAt(settled);
        if (moved || !(yield* window.quiet)) {
          const thawed = yield* Effect.result(agents.thaw(node, pool.namespace, name));
          if (thawed._tag === "Success") {
            if (after && frozen(after)) yield* read(markTier(after, "T0"));
            yield* Effect.logInfo(`thawed ${key}'s pod ${name} at once, as it was asked of while it was frozen`);
            return "running" as const;
          }
          // Frozen still, as its Lease is to say: its next request binds it again, which thaws it. Where this mark loses to
          // another write of the Lease (409), the Lease says it runs over a paused pod: its agent's sweep thaws a pod frozen
          // whose Lease says it runs once its record is stale (../node-agent/freeze.ts), the backstop for this.
          yield* Effect.logWarning(`${key}'s pod ${name}, asked of while it was frozen, could not be thawed: ${thawed.failure.message}`);
          // Named this freeze's, as the first mark of it was: a bind tells its pod paused from it.
          if (after && !frozen(after)) yield* read(markTier(after, "T1", { [FROZEN_BY_ANNOTATION]: marked.metadata?.annotations?.[FROZEN_BY_ANNOTATION] ?? `${binder.replica}:${yield* Clock.currentTimeMillis}` }));
        }
        outcome = "frozen";
        freezes.add(1, { "alasio.gateway.freeze.action": "frozen" });
        yield* Effect.logInfo(`froze ${key}'s pod ${name}, idle, its last save in the store`);
        return "frozen" as const;
      })).pipe(Effect.map(() => outcome));
  };

  /** Whether the node `name` is cordoned, as a drain cordons it first, or gone: none is frozen on it, and those frozen on it are released. */
  const cordoned = (name: string): Effect.Effect<boolean, KubeApiError> =>
    Effect.map(kube.read("v1", "Node", "", name), (node) => node === null || (node as V1Node).spec?.unschedulable === true);

  /** The tier policy's inputs where none are given: the seed alone. */
  const seedOnly = makeTierInputs();
  /** What each node's agent last said of its memory, for the tier policy, and when: asked again once NODE_MEMORY_FRESH_MS have passed. */
  const viewed = new Map<string, { readonly at: number; readonly view: NodeMemoryView | null }>();
  /** What `node`'s agent says of its memory, as said within NODE_MEMORY_FRESH_MS; null where it cannot be asked. */
  const memoryOf = (node: string): Effect.Effect<NodeMemoryView | null> =>
    Effect.gen(function*() {
      const now = yield* Clock.currentTimeMillis;
      const known = viewed.get(node);
      if (known && now - known.at < (freeze?.memoryFreshMs ?? NODE_MEMORY_FRESH_MS)) return known.view;
      const view = yield* agents.memory(node).pipe(Effect.catch((error) => Effect.as(Effect.logWarning(`could not read ${node}'s memory for the tier policy: ${error.message}`), null)));
      viewed.set(node, { at: now, view });
      return view;
    });

  /** The wait the next turn of `volumeId` of `namespace`, on `node`, has once it is released: a warm restore's where its node keeps its images, as its agent last said, a cold one's otherwise. */
  const releasedWaitOf = (node: string, namespace: string, volumeId: string): Effect.Effect<number> =>
    agents.held(node).pipe(
      Effect.map(({ cached }) => (cached.some(({ environment, workspace }) => environment === namespace && workspace === volumeId) ? T3_RESTORE_MS : T4_RESTORE_MS)),
      // Taken as kept, as a release leaves its image on its node: the shorter hold.
      Effect.orElseSucceed(() => T3_RESTORE_MS),
    );

  /** The hold of the frozen binding `lease`, its pod `pod`, as the tier policy says it (./tiers.ts), within the floor and the cap, and what it was reckoned of, said. */
  const holdFor = (lease: BindingLease, pod: V1Pod | null, { inputs = seedOnly, holdMaxMs, promoteHoldMs }: SessionsFreeze): Effect.Effect<Hold & { readonly said: string }> =>
    Effect.gen(function*() {
      const namespace = lease.metadata?.namespace ?? "";
      const volumeId = volumeIdOfKey(lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "") ?? "";
      const node = pod?.spec?.nodeName ?? "";
      const view = node ? yield* memoryOf(node) : null;
      // What it holds of its node: its memory, or its pod's request where that is more, as the request is what binds a node's room.
      const heldBytes = view?.sandboxes.find((sandbox) => sandbox.namespace === namespace && sandbox.pod === pod?.metadata?.name)?.bytes;
      const bytes = Math.max(heldBytes ?? 0, memoryRequestOf(pod?.spec));
      const releasedWaitMs = node ? yield* releasedWaitOf(node, namespace, volumeId) : T4_RESTORE_MS;
      const gaps = inputs.gapsOf(namespace, volumeId);
      const pressure = pressureOf(view);
      const wastedShare = promoteHoldMs === undefined ? null : inputs.wastedShareOf(namespace, volumeId);
      const inputsOf = { bytes, floorMs: releaseAfterMs, releasedWaitMs, pressure, wastedShare, promoteHoldMs: promoteHoldMs ?? 0 };
      const reclaimed = reclaimedOf(lease);
      // Reclaimed, priced at what of it is in memory still, never held shorter than were it not.
      const hold = reclaimed ? reclaimedHoldOf(inputsOf, heldBytes ?? bytes, holdOf(inputsOf)) : holdOf(inputsOf);
      const holdMs = Math.max(releaseAfterMs, Math.min(hold.holdMs, holdMaxMs ?? Number.POSITIVE_INFINITY));
      const s = (ms: number) => `${Math.round(ms / 1000)} s`;
      const said = [
        `held ${s(holdMs)} idle (break-even ${s(hold.breakEvenMs)}, at least ${s(releaseAfterMs)}${holdMaxMs === undefined ? "" : `, at most ${s(holdMaxMs)}`})`,
        `its memory or its pod's request, the more, ${bytes} bytes on ${node || "no node"}${reclaimed ? `, reclaimed: ${reclaimed.movedBytes} bytes on its swap` : ""}`,
        view ? `which has ${view.availableBytes} bytes available, a budget of ${view.budgetBytes} bytes, ${view.budgetedBytes} held ahead` : "whose memory is unknown",
        `pressure ${pressure}`,
        `its next turn's wait once released ${releasedWaitMs} ms`,
        `its gaps ${gaps.map((count) => count.toFixed(1)).join("/")}`,
        wastedShare === null ? "promoting none" : `a promote wasted ${(wastedShare * 100).toFixed(0)} % of the time`,
      ].join(", ");
      return { ...hold, holdMs, said };
    });

  /** The hold each frozen binding was last said to be held for, by its Lease's uid: a hold is logged as it is first reckoned, and again as it changes. */
  const holdsSaid = new Map<string, number>();
  /**
   * Whether the frozen binding `lease`, its pod `pod`, is idle at `now` past its hold, as the tier policy says it, each
   * decision logged and counted; where not, asked again once its hold is through, or HOLD_POLL_MS from now, as its node's
   * memory moves.
   */
  const frozenIdleness = (lease: BindingLease, pod: V1Pod | null, now: number, policy: SessionsFreeze): Effect.Effect<Idleness> =>
    Effect.gen(function*() {
      const key = lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "";
      const uid = lease.metadata?.uid ?? "";
      const hold = yield* holdFor(lease, pod, policy);
      const idle = lingered(0, lease, pod, now, { releaseAfterMs: hold.holdMs, idlePollMs });
      if (idle.idle) {
        holdsSaid.delete(uid);
        counted({ tier: "T1", decision: "release" });
        yield* Effect.logInfo(`releasing ${key}, frozen past its hold: ${hold.said}`);
        return idle;
      }
      // Said again only as it moves by a tenth or more.
      const said = holdsSaid.get(uid);
      if (said === undefined || Math.abs(said - hold.holdMs) >= said / 10) {
        holdsSaid.set(uid, hold.holdMs);
        counted({ tier: "T1", decision: "hold" });
        yield* Effect.logInfo(`holding ${key} frozen: ${hold.said}`);
      }
      // Reclaimed, where the gateway reclaims, once its idle time passes the policy's point for it; asked again then.
      const reclaimAt = policy.reclaim && pod ? yield* reclaimed(lease, pod, now) : null;
      return { idle: false, askAt: Math.min(idle.askAt, now + HOLD_POLL_MS, reclaimAt ?? Number.POSITIVE_INFINITY) };
    });

  /** Until when each frozen binding whose reclaim its agent refused is not asked again, by its Lease's uid. */
  const reclaimRefused = new Map<string, number>();
  /**
   * The frozen binding `lease`, its pod `pod`, reclaimed at `now` where it is not yet and its idle time is past the policy's
   * point for it (./tiers.ts reclaimOf), its Lease marked so, counted and said; where it is not yet due, when it is; null
   * where it is not to be (reclaimed, refused of late, or its memory unknown).
   */
  const reclaimed = (lease: BindingLease, pod: V1Pod, now: number): Effect.Effect<number | null> =>
    Effect.gen(function*() {
      const uid = lease.metadata?.uid ?? "";
      const key = lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "";
      for (const [refused, until] of reclaimRefused) if (until <= now) reclaimRefused.delete(refused);
      if (reclaimedOf(lease) !== null || reclaimRefused.has(uid)) return null;
      const node = pod.spec?.nodeName ?? "";
      const name = pod.metadata?.name ?? "";
      const view = node ? yield* memoryOf(node) : null;
      const bytes = view?.sandboxes.find((sandbox) => sandbox.namespace === pod.metadata?.namespace && sandbox.pod === name)?.bytes;
      if (!bytes) return null;
      const { reclaimAfterMs } = (freeze?.reclaimOf ?? reclaimOf)({ bytes, pressure: pressureOf(view) });
      // Idle since its last request, or its pod's making, the later, as its hold counts it (../binder/sweep.ts lingered).
      const since = Math.max(activeAt(lease) ?? 0, Date.parse(String(pod.metadata?.creationTimestamp ?? "")) || 0);
      const dueAt = since + reclaimAfterMs;
      if (now < dueAt) return Number.isFinite(dueAt) ? dueAt : null;
      const done = yield* Effect.result(agents.reclaim(node, pod.metadata?.namespace ?? "", name));
      if (done._tag === "Failure") {
        reclaimRefused.set(uid, now + RECLAIM_RETRY_MS);
        yield* Effect.logWarning(`${key} was not reclaimed, so it is held frozen as it is, asked again in ${RECLAIM_RETRY_MS / 60_000} min: ${done.failure.message}`);
        return null;
      }
      if (done.success.outcome === "thawed") return null;
      const marked = yield* Effect.provideService(markReclaimed(lease, done.success), KubeClient, kube).pipe(Effect.orElseSucceed(() => null));
      // Its Lease moved as it was reclaimed: thawed by a bind, which closed it, or stamped; the next look reads it again.
      if (marked === null) {
        reclaimRefused.set(uid, now + RECLAIM_RETRY_MS);
        yield* Effect.logWarning(`${key} was reclaimed, but its Lease moved meanwhile, so it is not marked: its thaw, where one came, closed it`);
        return null;
      }
      counted({ tier: "T1", decision: "reclaim" });
      yield* Effect.logInfo(
        `reclaimed ${key} to the swap of ${node}: ${done.success.movedBytes} of its ${bytes} bytes (${done.success.outcome}), ` +
          `idle ${Math.round((now - since) / 1000)} s, past ${Math.round(reclaimAfterMs / 1000)} s`,
      );
      return null;
    });

  /** A frozen binding: its pool, its key, its Lease, and its pod's name. */
  interface Parked {
    readonly pool: Pool;
    readonly key: string;
    readonly lease: BindingLease;
    readonly name: string;
    /** The memory its pod requests, which its release frees of its node's room. */
    readonly requestBytes: number;
  }
  /** The frozen bindings of the gateway's pools, not being released, with their pods, by their pods' node. */
  const frozenByNode = Effect.gen(function*() {
    const byNode = new Map<string, Parked[]>();
    for (const pool of yield* pools) {
      for (const lease of yield* Effect.provideService(heldLeases(pool), KubeClient, kube)) {
        const key = lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "";
        const name = lease.spec?.holderIdentity ?? "";
        if (!frozen(lease) || !volumeIdOfKey(key) || lease.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined) continue;
        const pod = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
        const node = pod?.spec?.nodeName;
        if (!node || pod.metadata?.deletionTimestamp !== undefined) continue;
        byNode.set(node, [...(byNode.get(node) ?? []), { pool, key, lease, name, requestBytes: memoryRequestOf(pod.spec) }]);
      }
    }
    return byNode;
  });

  /** Releases `parked`'s oldest, by its last request, for `why`, said: `budget`, as its node is over its budget; `room`, for a pod's room. The one released, where it was. */
  const releaseOldest = (parked: readonly Parked[], why: "budget" | "room", said: string): Effect.Effect<Parked | null> =>
    Effect.gen(function*() {
      const [oldest] = parked.toSorted((a, b) => (activeAt(a.lease) ?? 0) - (activeAt(b.lease) ?? 0));
      if (!oldest) return null;
      counted({ tier: "T1", decision: why });
      yield* Effect.logInfo(`releasing ${oldest.key}, the oldest frozen session, ${said}`);
      const done = yield* binder.release(oldest.pool, oldest.key, savedThenEnded(oldest.pool, volumeIdOfKey(oldest.key) ?? "", released(oldest.pool, why)), oldest.name).pipe(
        Effect.catch((error) => Effect.as(Effect.logWarning(`releasing ${oldest.key}, frozen, for ${why === "budget" ? "its node's budget" : "a pod's room"} failed: ${error.message}`), "busy" as const)),
      );
      return done === "released" ? oldest : null;
    });

  /**
   * Releases, of each node over its budget of what is held ahead, or with less available than the policy's trigger (./tiers.ts
   * overBudget), its oldest frozen session, one a node at a time, as each sweep finds it: which keys.
   */
  const keepBudgets: Effect.Effect<readonly string[], KubeApiError> = Effect.gen(function*() {
    const releasedKeys: string[] = [];
    for (const [node, parked] of yield* frozenByNode) {
      const view = yield* memoryOf(node);
      if (view === null || !overBudget(view)) continue;
      // Read again at the next round, once this release has given its memory back.
      viewed.delete(node);
      const released = yield* releaseOldest(parked, "budget", `as ${node} is over its budget: ${view.availableBytes} bytes available, a budget of ${view.budgetBytes} bytes, ${view.budgetedBytes} held ahead`);
      if (released) releasedKeys.push(released.key);
    }
    return releasedKeys;
  });

  /**
   * Where no node the gateway restores on has room for a pod requesting `wanted` bytes, as the scheduler counts it, the oldest
   * frozen session released first, of those on such nodes, so the bind's pod finds room once its pod is gone. A node whose
   * room is unknown is taken as having room.
   */
  const roomFor = (wanted: number): Effect.Effect<void> =>
    Effect.gen(function*() {
      const { nodes } = yield* agents.releaseNodes;
      const rooms = yield* Effect.forEach(nodes, roomOn, { concurrency: "unbounded" });
      if (nodes.length === 0 || rooms.some((room) => room === null || room >= wanted)) return;
      const parked = [...(yield* frozenByNode)].filter(([node]) => nodes.includes(node)).flatMap(([, each]) => each);
      yield* releaseOldest(parked, "room", `as a bind finds no node with room for its pod's ${wanted} bytes: ${nodes.map((node, index) => `${node} has ${rooms[index]}`).join(", ")}`);
    }).pipe(Effect.catch((error) => Effect.logWarning(`could not make room for a bind: ${error.message}`)));

  /** The keys of the promotes' binds under way, by their pool's namespace: a pod of theirs Pending for want of room has no frozen session released for it. */
  const promoted = new Map<string, number>();
  const promoting = <A, E, R>(pool: Pool, key: string, effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.acquireUseRelease(
      Effect.sync(() => void promoted.set(`${pool.namespace}/${key}`, (promoted.get(`${pool.namespace}/${key}`) ?? 0) + 1)),
      () => effect,
      () =>
        Effect.sync(() => {
          const left = (promoted.get(`${pool.namespace}/${key}`) ?? 1) - 1;
          if (left > 0) promoted.set(`${pool.namespace}/${key}`, left);
          else promoted.delete(`${pool.namespace}/${key}`);
        }),
    );
  /** Until when each session a promote holds for its turn is held, by its pool's namespace and key: none is frozen meanwhile. */
  const heldUntil = new Map<string, number>();
  const holdTurn = (pool: Pool, key: string, untilMs: number): Effect.Effect<void> =>
    Effect.sync(() => {
      heldUntil.set(`${pool.namespace}/${key}`, Math.max(untilMs, heldUntil.get(`${pool.namespace}/${key}`) ?? 0));
    });
  /** Whether a promote holds `key` of `pool` for its turn at `now`; those whose hold is through forgotten. */
  const heldForTurn = (pool: Pool, key: string, now: number): boolean => {
    for (const [slot, until] of heldUntil) if (until <= now) heldUntil.delete(slot);
    return (heldUntil.get(`${pool.namespace}/${key}`) ?? 0) > now;
  };

  /**
   * The frozen session last released for room on each node, its pod's namespace and name, when, and when its pod was seen gone:
   * none other is released for room there while that pod holds its request still, ROOM_RELEASE_SETTLE_MS at most, nor for
   * ROOM_GONE_SETTLE_MS after it went, the scheduler's next try of what waits.
   */
  const roomReleases = new Map<string, { readonly namespace: string; readonly name: string; readonly at: number; goneAt: number | null }>();
  /** Whether a release made for room on `node` is settling at `now`, as roomReleases says. */
  const settling = (node: string, now: number): Effect.Effect<boolean, KubeApiError> =>
    Effect.gen(function*() {
      const last = roomReleases.get(node);
      if (!last) return false;
      if (last.goneAt === null) {
        if ((yield* kube.read("v1", "Pod", last.namespace, last.name)) !== null && now - last.at < ROOM_RELEASE_SETTLE_MS) return true;
        last.goneAt = now;
      }
      if (now - last.goneAt < (freeze?.roomGoneSettleMs ?? ROOM_GONE_SETTLE_MS)) return true;
      roomReleases.delete(node);
      return false;
    });
  /** Releases the oldest of `parked`, on `node`, for room, said, as roomReleases records it: its key, where it was released. */
  const releasedForRoom = (node: string, parked: readonly Parked[], said: string, now: number): Effect.Effect<string | null> =>
    Effect.gen(function*() {
      const released = yield* releaseOldest(parked, "room", said);
      if (!released) return null;
      roomReleases.set(node, { namespace: released.pool.namespace, name: released.name, at: now, goneAt: null });
      return released.key;
    });

  /**
   * Keeps a sandbox's request of room free on each node holding frozen sessions (headroomBytes), so a new conversation's pod
   * finds room at once rather than wait for a release: the oldest frozen session on a node with less is released, one at a
   * time while its pod goes. Which keys.
   */
  const keepHeadroom: Effect.Effect<readonly string[], KubeApiError> = Effect.gen(function*() {
    const releasedKeys: string[] = [];
    const now = yield* Clock.currentTimeMillis;
    for (const [node, parked] of yield* frozenByNode) {
      if (yield* settling(node, now)) continue;
      const room = yield* roomOn(node);
      if (room === null || room >= headroomBytes) continue;
      const key = yield* releasedForRoom(node, parked, `as ${node} keeps ${room} bytes of room free, less than a sandbox's request of ${headroomBytes}`, now);
      if (key) releasedKeys.push(key);
    }
    return releasedKeys;
  });

  /**
   * Releases, where a pod of the namespaces whose pods hold a node's room is Pending for want of memory (./node-memory.ts wantingRoom),
   * a harness's, a pool's free pod or a restore's alike, but a promote's, the oldest frozen session on a node the release
   * helps: one the pod may run on (./node-memory.ts mayRunOn), whose room and its frozen sessions' requests together cover the pod's.
   * None for a pod that wants CPU too, nor where no such node is; one at a time on a node, as roomReleases says. Its key, where
   * it released one.
   */
  const keepRoom: Effect.Effect<readonly string[], KubeApiError> = Effect.gen(function*() {
    const now = yield* Clock.currentTimeMillis;
    const wanting = (yield* wantingRoom(kube, yield* roomIn, (pod) => pod.metadata?.annotations?.[KEY_ANNOTATION] ?? null))
      .filter(({ namespace, key, cpuToo }) => !cpuToo && (key === null || !promoted.has(`${namespace}/${key}`)));
    if (wanting.length === 0) return [];
    const byNode = yield* frozenByNode;
    for (const pod of wanting) {
      for (const [node, parked] of byNode) {
        if (yield* settling(node, now)) continue;
        const read = (yield* kube.read("v1", "Node", "", node)) as V1Node | null;
        if (!read || !mayRunOn(pod.spec, read)) continue;
        const room = yield* roomOn(node);
        const freed = parked.reduce((sum, { requestBytes }) => sum + requestBytes, 0);
        if (room === null || room + freed < pod.requestBytes) continue;
        const key = yield* releasedForRoom(node, parked, `as ${pod.namespace}/${pod.name} is Pending for want of memory for its ${pod.requestBytes} bytes, which ${node}'s ${room} bytes of room and its frozen sessions' ${freed} cover`, now);
        if (key) return [key];
      }
    }
    return [];
  });

  const idle = baymaIdleness({ podPort, releaseAfterMs, idlePollMs, bindingKey });

  // The idle release is the sweep's alone, on asks of its own, which the look at bound pods' asks, however seldom, never
  // delay: a binding found idle is asked again once its wait could be over (../binder/sweep.ts lingered), and the sweep runs
  // SWEEP_MS (5 s, ./gateway.ts) after each sweep ends, so its release begins within releaseAfterMs + SWEEP_MS of the last
  // that went on in it (its last exec, or request), where releaseAfterMs is 2 * idlePollMs + SWEEP_MS (35 s) or more; within
  // 2 * idlePollMs + 2 * SWEEP_MS (40 s) where it is less, as a bayma asked just before its exec ended is asked again
  // idlePollMs later, at the first sweep after, up to SWEEP_MS later still; each bound plus a sweep's own time.
  const swept = yield* makeSweep({
    pools,
    parkedPollMs: idlePollMs,
    // A frozen one's bayma is not asked, as it answers nothing frozen: idle since its last request.
    idleness: (lease, pod, now) => (freeze && frozen(lease) ? frozenIdleness(lease, pod, now, freeze) : idle(lease, pod, now)),
    // Frozen rather than released, where its gateway freezes sessions and its last save is durable; one frozen already, idle
    // past its time frozen, released.
    ...(freeze
      ? {
        park: (pool: Pool, key: string, lease: BindingLease, pod: V1Pod | null) =>
          Effect.gen(function*() {
            if (frozen(lease) || !pod) return false;
            // Held for a promote's turn: kept running, and asked again.
            if (heldForTurn(pool, key, yield* Clock.currentTimeMillis)) return true;
            /** Released as today, its decision logged and counted, for `why`. */
            const releasing = (why: string) => Effect.as(Effect.andThen(Effect.sync(() => counted({ tier: "T0", decision: "release" })), Effect.logInfo(`releasing ${key}, idle for its wait, rather than freezing it, as ${why}`)), false);
            // What its bayma says as its freeze begins, which it is to say still just before its pause: one that cannot be
            // asked released as today; one busy again kept, and asked again.
            const idle = yield* statusOf(lease, pod);
            if (idle === null) return yield* releasing("its bayma does not answer");
            if (idle.execsRunning > 0 || idle.execsQueued > 0 || idle.idleSinceMs === null) return true;
            // Frozen only once its last save that reached the store holds it as it is now, its save as it idles waited for;
            // released as today where none does, and on a node being drained.
            const durable = snapshots.durableNow(pool, volumeIdOfKey(key) ?? "", idle);
            if (durable === "unsaved") return yield* releasing("no save of it in the store holds it as it is");
            if (yield* cordoned(pod.spec?.nodeName ?? "")) return yield* releasing(`its node ${pod.spec?.nodeName ?? ""} is cordoned, or gone`);
            if (durable === "saving") return true;
            // Released as today where its node, frozen it too, would be over its budget, as the next sweep would release it at once.
            const node = pod.spec?.nodeName ?? "";
            const view = node ? yield* memoryOf(node) : null;
            // Its memory, as the budget counts what is held ahead; its request where its node's agent says none.
            const bytes = view?.sandboxes.find((sandbox) => sandbox.namespace === pool.namespace && sandbox.pod === pod.metadata?.name)?.bytes ?? memoryRequestOf(pod.spec);
            if (view && overBudget({ ...view, budgetedBytes: view.budgetedBytes + bytes })) {
              return yield* releasing(`its node ${node}, frozen it too, would be over its budget: ${view.availableBytes} bytes available, a budget of ${view.budgetBytes} bytes, ${view.budgetedBytes} held ahead`);
            }
            // Released as today where its node keeps less than a sandbox's request of room free, as its release frees its own.
            const room = node ? yield* roomOn(node) : null;
            if (room !== null && room < headroomBytes) return yield* releasing(`its node ${node} keeps ${room} bytes of room free, less than a sandbox's request of ${headroomBytes}`);
            const outcome = yield* frozenNow(pool, key, lease, pod, idle, freeze);
            if (outcome === "frozen") counted({ tier: "T0", decision: "freeze" });
            if (outcome === "failed") return yield* releasing("its node's agent could not freeze it");
            return true;
          }).pipe(Effect.catch((error) => Effect.as(Effect.logWarning(`freezing ${key} failed: ${error.message}`), true))),
      }
      : {}),
    release: (pool: Pool, key: string) =>
      binder.release(pool, key, savedThenEnded(pool, volumeIdOfKey(key) ?? "")).pipe(
        Effect.tap((done) =>
          done === "released"
            ? released(pool, "idle")
            : Effect.void
        ),
      ),
  });
  // And, where sessions are frozen, each node's budget of what is held ahead kept, and room made for a pod Pending for want of it.
  const sweep: Effect.Effect<readonly string[], KubeApiError> = freeze
    ? Effect.gen(function*() {
      const idleKeys = yield* swept;
      const budgetKeys = yield* keepBudgets;
      const headroomKeys = yield* keepHeadroom;
      const roomKeys = yield* keepRoom;
      return [...idleKeys, ...budgetKeys, ...headroomKeys, ...roomKeys];
    })
    : swept;

  /**
   * The bound pods ending though the gateway did not end them whose release runs, or has run, by
   * their uid: one is released once, however long its pod takes to go; one another release of is under way, as a broken one's
   * is, is looked at again, for this one to take on where that release's gateway ended part way.
   */
  const draining = new Set<string>();
  /** Saves `pod`, bound to `workspace` of `pool` and ending, where its bayma holds its stop, then detaches its workspace once its containers stopped. */
  const drained = (pool: Pool, workspace: string, pod: V1Pod, holding: Holding): Effect.Effect<void, KubeApiError | NodeAgentError | BindStepFailed> =>
    Effect.gen(function*() {
      const name = pod.metadata?.name ?? "";
      // A reclaimed one released into its idle save, unthawed, as a release of it is; its node's agent ends it as it is deleting.
      if (yield* releasedReclaimed(pool, workspace, name, holding)) {
        yield* stopped(pool, name);
        return yield* timed(detachDuration, pool, agents.detach(pod.spec?.nodeName ?? "", pool.namespace, name, containerIdsOf(pod)));
      }
      // A frozen one thawed first, as its bayma's stop runs in it.
      yield* thawed(pool, sessionKey(workspace), name);
      yield* snapshots.saveStopping(pool, workspace, pod, holding);
      yield* stopped(pool, name);
      yield* timed(detachDuration, pool, agents.detach(pod.spec?.nodeName ?? "", pool.namespace, name, containerIdsOf(pod)));
    });
  const drain: Effect.Effect<readonly string[], KubeApiError> = Effect.gen(function*() {
    const started: string[] = [];
    const listed = new Set<string>();
    for (const pool of yield* pools) {
      const pods = (yield* kube.list("v1", "Pod", pool.namespace, `${BINDING_LABEL},${POOL_LABEL}=${pool.name}`)) as V1Pod[];
      for (const pod of pods) listed.add(pod.metadata?.uid ?? "");
      for (const pod of pods) {
        const uid = pod.metadata?.uid ?? "";
        const key = pod.metadata?.annotations?.[KEY_ANNOTATION] ?? "";
        const workspace = volumeIdOfKey(key);
        if (pod.metadata?.deletionTimestamp === undefined || !workspace || draining.has(uid)) continue;
        draining.add(uid);
        started.push(key);
        // Released as the binder releases one, its Lease marked releasing first: a release of the gateway's own under way is one of none,
        // and one of the key bound anew since, to another pod, is none of this pod's.
        yield* Effect.forkDetach(binder.release(pool, key, { before: ({ holding }) => drained(pool, workspace, pod, holding) }, pod.metadata?.name ?? "").pipe(
          Effect.tap((done) =>
            done === "released"
              ? released(pool, "deleted")
              // Another release of it is under way, whose gateway may have ended part way: looked at again, for this one to take on then.
              : Effect.sync(() => void (done === "busy" ? draining.delete(uid) : undefined))
          ),
          // One whose release failed is tried again as it is next looked at.
          Effect.catch((error) => Effect.andThen(Effect.sync(() => void draining.delete(uid)), Effect.logWarning(`releasing ${key}, as its pod ends, failed: ${error.message}`))),
        ));
      }
    }
    // Those gone, forgotten.
    for (const uid of draining) if (!listed.has(uid)) draining.delete(uid);
    if (freeze) started.push(...yield* drainFrozen);
    return started;
  });

  /** The bindings frozen on a node being drained whose release runs, by their Lease's uid: one is released once at a time. */
  const drainingFrozen = new Set<string>();
  /**
   * Releases, in the background, each binding frozen on a node cordoned, as a drain cordons it first, or gone: thawed, saved
   * and ended as an idle one is (savedThenEnded), counted released as `drained`, rather than kept frozen for as long as its
   * time frozen, which the drain, its eviction refused while it is bound, would wait for. Which keys it began.
   */
  const drainFrozen: Effect.Effect<readonly string[], KubeApiError> = Effect.gen(function*() {
    const started: string[] = [];
    const nodes = new Map<string, boolean>();
    for (const pool of yield* pools) {
      for (const lease of yield* Effect.provideService(heldLeases(pool), KubeClient, kube)) {
        const uid = lease.metadata?.uid ?? "";
        const key = lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "";
        const workspace = volumeIdOfKey(key);
        const name = lease.spec?.holderIdentity ?? "";
        if (!frozen(lease) || !workspace || drainingFrozen.has(uid)) continue;
        const pod = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
        const node = pod?.spec?.nodeName;
        if (!pod || !node || pod.metadata?.deletionTimestamp !== undefined) continue;
        const drained = nodes.get(node) ?? (yield* cordoned(node));
        nodes.set(node, drained);
        if (!drained) continue;
        drainingFrozen.add(uid);
        started.push(key);
        yield* Effect.logInfo(`releasing ${key}, frozen on ${node}, which is being drained: thawed, saved, then ended`);
        yield* Effect.forkDetach(binder.release(pool, key, savedThenEnded(pool, workspace, released(pool, "drained")), name).pipe(
          Effect.catch((error) => Effect.logWarning(`releasing ${key}, frozen on ${node}, which is being drained, failed: ${error.message}`)),
          // Asked of again as it is next looked at, where it is frozen still.
          Effect.ensuring(Effect.sync(() => void drainingFrozen.delete(uid))),
        ));
      }
    }
    return started;
  });

  /** What a bound pod's bayma says of its execs and its state generation, asked with its binding's token; null where it cannot be asked. */
  const statusOf = (lease: BindingLease, pod: V1Pod): Effect.Effect<BaymaStatus | null> => {
    const address = pod.status?.podIP;
    if (!address) return Effect.succeed(null);
    const token = bindingToken(bindingKey, { key: lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "", binding: lease.metadata?.uid ?? "", namespace: lease.metadata?.namespace ?? "" });
    return Effect.tryPromise(async (signal) => {
      const response = await fetch(`http://${address}:${podPort}/status`, { headers: { authorization: `Bearer ${token}` }, signal: AbortSignal.any([signal, AbortSignal.timeout(STATUS_TIMEOUT_MS)]) });
      if (!response.ok) throw new Error(`it answered ${response.status}`);
      return await response.text();
    }).pipe(Effect.flatMap((text) => Schema.decodeUnknownEffect(Schema.fromJsonString(BaymaStatus))(text)), Effect.orElseSucceed(() => null));
  };

  /** Releases the binding of `key` of `pool`, its pod `pod`, as `before` says, counting it released for `reason`. */
  const releaseFor = (pool: Pool, key: string, pod: V1Pod, reason: "broken" | "oom", before: (name: string) => Effect.Effect<void, KubeApiError | NodeAgentError | BindStepFailed>) => {
    return binder.release(pool, key, { before: (bound) => before(bound.pod) }, pod.metadata?.name ?? "").pipe(
      Effect.tap((done) =>
        done === "released" ? released(pool, reason) : Effect.void
      ),
      Effect.catch((error) => Effect.logWarning(`releasing ${key} failed: ${error.message}`)),
    );
  };

  /** Ends what of `pod`, a bound pod of `pool`, runs on, then detaches its workspace once its containers stopped. */
  const endAndDetach = (pool: Pool, pod: V1Pod) =>
    Effect.gen(function*() {
      const name = pod.metadata?.name ?? "";
      yield* kube.remove("v1", "Pod", pool.namespace, name);
      yield* stopped(pool, name);
      yield* timed(detachDuration, pool, agents.detach(pod.spec?.nodeName ?? "", pool.namespace, name, containerIdsOf(pod)));
    });

  /**
   * Looks at each bound pod of the gateway's pools: one whose bayma ended, or was started again
   * in it, or whose workspace its node can reach no more (the node's mount of workspace storage
   * ended under it, as its mount's pod killed with no successor leaves it), which serves no more,
   * is released into the snapshot taken of it live, if any, as broken, or as oom where its
   * sandbox was killed for its memory; and of each that runs, the snapshot it was restored from
   * spent where its restore's bind did not spend it (./snapshots.ts spendRestored), and the
   * snapshot taken of it live kept true to it (./snapshots.ts keepLive), one that can be saved no
   * more released now.
   *
   * What it reads of each pod's status, and asks its node's agent, which wakes nothing in its
   * sandbox, it reads at each look, so an ended bayma, and one killed for its memory, is found
   * as soon as before. Its bayma, which keepLive is told of, it asks how it stands only as
   * `statusPoll` says (StatusAsked): at the first look, and the first after a request of the binding
   * is relayed by this replica (relayed), or its Lease's active stamp moves on, as another
   * replica relays one; `firstMs` after an ask where it ran or queued an exec, or its last exec or its state generation
   * moved on since its ask before; twice as long as last time otherwise, to `mostMs` at most. An exec begun is
   * seen so within a look of its request through this replica, and of one through another within `mostMs`, sooner
   * where that one stamps the Lease (../binder/server.ts active); its live saves (keepLive) begin `liveEverySeconds`
   * after. Its release, which the sweep begins, waits on none of these asks.
   */
  const asked = new Map<string, StatusAsked>();
  /** The bindings a request of which this replica relayed since their bayma was last asked how it stands, by their Lease's uid. */
  const relayedTo = new Set<string>();
  const relayed = (binding: string): Effect.Effect<void> => Effect.sync(() => void relayedTo.add(binding));
  const live: Effect.Effect<void, KubeApiError> = Effect.gen(function*() {
    // The bindings held, of every pool, whose asks are kept: those of the rest, let go, forgotten.
    const held = new Set<string>();
    // The workspaces bound in each namespace, of all its pools.
    const boundIn = new Map<string, Set<string>>();
    // The pods each node says what is attached into is unreachable in, asked once a look.
    const unreachableOn = new Map<string, ReadonlyMap<string, "unreachable" | "restarted">>();
    const unreachable = (node: string) =>
      Effect.gen(function*() {
        const known = unreachableOn.get(node);
        if (known) return known;
        const pods = yield* agents.attachments(node).pipe(
          Effect.map((attachments) => new Map(attachments.filter(({ reachable }) => !reachable).map(({ namespace, pod, restarted }) => [`${namespace}/${pod}`, restarted ? "restarted" as const : "unreachable" as const]))),
          Effect.catch((error) => Effect.as(Effect.logWarning(`could not ask ${node} what is attached on it: ${error.message}`), new Map<string, "unreachable" | "restarted">())),
        );
        unreachableOn.set(node, pods);
        return pods;
      });
    // What the guard of its node's memory did of the sandbox of the pod `pod` of `namespace`, asked only of one whose bayma
    // ended; null where it did nothing, or its node's agent cannot be asked.
    const guardedOf = (namespace: string, pod: V1Pod) =>
      agents.guarded(pod.spec?.nodeName ?? "").pipe(
        Effect.map((sandboxes) => sandboxes.find((sandbox) => sandbox.namespace === namespace && sandbox.pod === pod.metadata?.name) ?? null),
        Effect.catch((error) => Effect.as(Effect.logWarning(`could not ask ${pod.spec?.nodeName ?? ""} what the guard of its memory did of ${pod.metadata?.name}: ${error.message}`), null)),
      );
    for (const pool of yield* pools) {
      const bound = boundIn.get(pool.namespace) ?? new Set<string>();
      boundIn.set(pool.namespace, bound);
      for (const lease of yield* Effect.provideService(heldLeases(pool), KubeClient, kube)) {
        const key = lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "";
        const workspace = volumeIdOfKey(key);
        const binding = lease.metadata?.uid ?? "";
        held.add(binding);
        const pod = (yield* kube.read("v1", "Pod", pool.namespace, lease.spec?.holderIdentity ?? "")) as V1Pod | null;
        if (!workspace || !pod || pod.metadata?.deletionTimestamp !== undefined) continue;
        bound.add(workspace);
        const bayma = pod.status?.containerStatuses?.find((status) => status.name === BAYMA_CONTAINER);
        const ended = bayma !== undefined && (bayma.restartCount > 0 || bayma.state?.terminated !== undefined);
        const lost = (yield* unreachable(pod.spec?.nodeName ?? "")).get(`${pool.namespace}/${pod.metadata?.name ?? ""}`);
        if (ended || lost !== undefined) {
          // Killed for its memory, the whole sandbox, as gVisor runs it as one process on the node: by the kernel, at its own
          // limit or the one its node's guard of its memory set; or by that guard, as its node had no more.
          const guarded = ended ? yield* guardedOf(pool.namespace, pod) : null;
          const killed = ended && (killedForMemory(pod, BAYMA_CONTAINER) || (guarded?.endedBytes ?? null) !== null);
          const memoryLimit = killed ? memoryRunOutOf(pod, BAYMA_CONTAINER, guarded) : null;
          const why = killed ? `sandbox ran out of its memory (${memoryLimit ?? "its limit"}) in its pod` : ended ? "bayma ended in its pod" : lost === "restarted"
            ? "workspace's open files were lost, as its node's mount of workspace storage started its mount process again, in its pod"
            : "workspace is unreachable in its pod";
          yield* Effect.logWarning(`${key}'s ${why} ${pod.metadata?.name}, which serves its binding no more: it is released into the snapshot taken of it live, if any`);
          yield* Effect.forkDetach(releaseFor(pool, key, pod, killed ? "oom" : "broken", () =>
            Effect.andThen(
              // Of one killed for its memory, the limit kept with it, for its restore to tell its bayma; of one saved by a release
              // whose pod's end failed after, that snapshot kept.
              Effect.andThen(
                snapshots.releasedUnsaved(pool, workspace, pod.metadata?.name ?? "", memoryLimit),
                // Of one whose bayma runs still, its workspace lost to it, told to go on with the stop it holds for a save, as none
                // is to come: its pod ends at once, so no request reaches it as it would stop.
                ended ? Effect.void : snapshots.goOnWithStop(pool, workspace, pod.metadata?.name ?? ""),
              ),
              endAndDetach(pool, pod),
            )));
          continue;
        }
        // Restored, its snapshot spent, where its restore's bind did not spend it.
        yield* snapshots.spendRestored(pool, workspace, pod);
        // Frozen, its bayma answers nothing until it is thawed, and changes nothing meanwhile.
        if (frozen(lease)) continue;
        // Its bayma asked how it stands only once its next ask is due.
        const now = yield* Clock.currentTimeMillis;
        const last = asked.get(binding);
        const stamped = activeAt(lease);
        const relayedSince = relayedTo.delete(binding);
        const touched = last === undefined || relayedSince || (stamped ?? 0) > (last.activeAt ?? 0);
        if (!touched && now < last.at + last.everyMs) continue;
        const status = yield* statusOf(lease, pod);
        const quiet = !touched && status !== null && status.execsRunning === 0 && status.execsQueued === 0 && status.idleSinceMs !== null &&
          status.idleSinceMs === last.idleSinceMs && status.generation === last.generation;
        asked.set(binding, {
          at: now,
          everyMs: quiet ? Math.min(2 * last.everyMs, statusPoll.mostMs) : statusPoll.firstMs,
          idleSinceMs: status?.idleSinceMs ?? null,
          generation: status?.generation ?? null,
          activeAt: stamped,
        });
        if (status === null) continue;
        const unsaveable = releaseFor(pool, key, pod, "broken", () => Effect.andThen(snapshots.endUnsaveable(pool, workspace, pod.metadata?.name ?? ""), endAndDetach(pool, pod)));
        yield* snapshots.keepLive(pool, workspace, pod, status, yield* Clock.currentTimeMillis, unsaveable);
      }
    }
    for (const [namespace, bound] of boundIn) yield* snapshots.forgetLive(namespace, bound);
    for (const binding of [...asked.keys()]) if (!held.has(binding)) asked.delete(binding);
    for (const binding of [...relayedTo]) if (!held.has(binding)) relayedTo.delete(binding);
  });

  /**
   * Records what the binding `lease` of `pool`, whose pod went while it was bound, is released into: the snapshot a release's
   * save took of its pod, where one did before the pod went, else the snapshot taken of it live, if any. Run while its Lease
   * holds still.
   */
  const recordLost = (pool: Pool, lease: BindingLease): Effect.Effect<boolean> => {
    const workspace = volumeIdOfKey(lease.metadata?.annotations?.[KEY_ANNOTATION] ?? "");
    if (!workspace) return Effect.succeed(true);
    return snapshots.releasedUnsaved(pool, workspace, lease.spec?.holderIdentity ?? "").pipe(
      Effect.as(true),
      Effect.catch((error) => Effect.logWarning(`could not record what ${pool.namespace}/${workspace}, whose pod went, is released into, so its binding is kept: ${error.message}`).pipe(Effect.as(false))),
    );
  };

  const lost = (pool: Pool): Effect.Effect<void> => released(pool, "lost");

  /** A refusal of `status`, saying `error`. */
  const refused = (status: number, error: string): Answer => ({ status, json: { error } });
  /**
   * What an agent's call answers: its refusal its own, as its 503 that says when to ask again
   * is, with its Retry-After, as what it refuses so is of a moment (../node-agent/server.ts);
   * what failed otherwise 502.
   */
  const answered = <A>(call: Effect.Effect<A, NodeAgentError | KubeApiError>, answer: (value: A) => Answer): Effect.Effect<Answer> =>
    call.pipe(
      Effect.map(answer),
      Effect.catch((error) => {
        if (error._tag !== "NodeAgentError" || error.status === undefined) return Effect.succeed(refused(502, error.message));
        if (error.status >= 400 && error.status < 500) return Effect.succeed(refused(error.status, error.message));
        if (error.status === 503 && error.retryAfter !== undefined) return Effect.succeed({ ...refused(503, error.message), headers: { "retry-after": error.retryAfter } });
        return Effect.succeed(refused(502, error.message));
      }),
    );
  const done: Answer = { status: 204 };

  /**
   * Has the sandbox of each pod bound to `key` in `namespace` write what it holds of its files
   * through to its node's mount (../node-agent/workspaces.ts sync), as a fork of its workspace,
   * bound, is cloned from what the mount has; a pod whose bayma runs not yet holds none. One
   * frozen, as its Lease says, is thawed first, whether or not the gateway freezes sessions now, its Lease marked running, as its
   * sync runs in it: a fork never waits on a paused sandbox, and one whose thaw fails is refused.
   */
  const syncBound = (namespace: string, key: string) =>
    Effect.gen(function*() {
      const pods = (yield* kube.list("v1", "Pod", namespace, `${BINDING_LABEL}=${keyHash(key)}`)) as V1Pod[];
      yield* Effect.forEach(pods, (pod) =>
        Effect.gen(function*() {
          const bayma = pod.status?.containerStatuses?.find(({ name, state }) => name === BAYMA_CONTAINER && state?.running);
          const containerId = bayma?.containerID?.replace(/^[a-z]+:\/\//u, "");
          const [node, name] = [pod.spec?.nodeName, pod.metadata?.name];
          if (!node || !name || !containerId) return;
          yield* thawedForFork({ name: poolNames.none, namespace }, key, node, name);
          yield* agents.sync(node, { namespace, pod: name, containerId });
        }), { discard: true });
    });

  /**
   * Thaws the pod `name` on `node` of `key`'s binding in `pool`, where its Lease says it is frozen, as a fork syncs it: then marks
   * its Lease running. Whether or not the gateway freezes sessions, as one that freezes none since leaves a Lease saying frozen
   * where its agent resumes the sandbox, or is about to, as `thawed` does for a release.
   */
  const thawedForFork = (pool: Pool, key: string, node: string, name: string): Effect.Effect<void, NodeAgentError | KubeApiError> =>
    Effect.gen(function*() {
      const lease = yield* Effect.provideService(readLease(pool, key), KubeClient, kube);
      if (!lease || !frozen(lease) || lease.spec?.holderIdentity !== name) return;
      const thawing = agents.thaw(node, pool.namespace, name).pipe(Effect.tap(() => Effect.sync(() => freezes.add(1, { "alasio.gateway.freeze.action": "thawed" }))));
      yield* freeze ? freeze.freezes.thawing(pool, key, thawing) : thawing;
      yield* Effect.provideService(markTier(lease, "T0"), KubeClient, kube);
      yield* Effect.logInfo(`thawed ${key}'s pod ${name}, frozen, as a fork of it syncs it`);
    });

  const operate = (claims: TokenClaims, { method, path, query, body }: Operation): Effect.Effect<Answer> =>
    Effect.gen(function*() {
      const named = claims.options?.["environment"];
      const environment = named === undefined ? null : yield* environments.named(named);
      if (!environment) return refused(403, `there is no environment ${named ?? "named"} of sessions`);
      if (method === "GET" && path === "/snapshots/releases") {
        if (environment.namespace !== mainNamespace) return refused(403, `what releases the snapshots name is main's to read, not ${environment.name}'s`);
        return yield* answered(snapshots.releasesNamed, (releases) => ({ status: 200, json: { releases: Object.fromEntries(releases) } }));
      }
      if (method === "GET" && path === "/workspace/all") return yield* answered(agents.listWorkspaces(environment.namespace), (workspaces) => ({ status: 200, json: { workspaces } }));
      const workspace = volumeIdOfKey(claims.key);
      if (!workspace) return refused(403, `${claims.key} is no session workspace's`);
      const ref = { environment: environment.namespace, workspace };
      const route = `${method} ${path}`;
      switch (route) {
        case "POST /workspace":
          return yield* answered(agents.createWorkspace(ref, quotaBytes), () => done);
        case "DELETE /workspace": {
          // The Lease is the namespace's of the key, whichever pool binds it.
          const pool = { name: poolNames.none, namespace: environment.namespace };
          return yield* answered(binder.hold(pool, claims.key, Effect.andThen(agents.removeWorkspace(ref), snapshots.forget(pool, workspace))), (held) =>
            held ? done : refused(409, `${workspace} is bound, or being bound or released; it is deleted once released`));
        }
        case "GET /workspace/files": {
          const maxBytes = Number(query.get("max") ?? MAX_READ_BYTES);
          if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) return refused(400, "max is a number of bytes");
          return yield* answered(agents.readFile(ref, query.get("path") ?? "", maxBytes), (bytes) => ({ status: 200, bytes }));
        }
        case "PUT /workspace/files":
          return yield* answered(agents.writeFile(ref, query.get("path") ?? "", body), () => done);
        case "GET /workspace/quota":
          return yield* answered(agents.quota(ref), (quota) => (quota ? { status: 200, json: quota } : refused(404, `${workspace} has no quota`)));
        case "POST /workspace/forks": {
          const asked = forkOf(body);
          if (!asked) return refused(400, "a fork is { environment, workspace }, a workspace's name");
          const target = yield* environments.named(asked.environment);
          // Its own environment, or one branched from it: never its parent's, nor a sibling's.
          if (!target || (target.name !== environment.name && target.parent !== environment.name)) {
            return refused(403, `${environment.name}'s sessions are forked into ${environment.name} and the environments branched from it alone, not ${asked.environment}`);
          }
          const from = { name: poolNames.none, namespace: environment.namespace };
          const into = { name: poolNames.none, namespace: target.namespace };
          const fork = { environment: target.namespace, workspace: asked.workspace };
          const clone = agents.cloneWorkspace(ref, fork, quotaBytes);
          const forked = Effect.gen(function*() {
            // Its source held too, so what it was released into is read as it is; one bound is cloned of its files alone, once
            // its sandbox has written them through.
            const copied = yield* binder.hold(from, claims.key, Effect.andThen(clone, snapshots.copy(from, workspace, into, asked.workspace)));
            if (!copied) return yield* Effect.andThen(syncBound(environment.namespace, claims.key), clone);
            if (!copied.value) return;
            yield* agents.setReleased(fork, copied.value).pipe(
              Effect.catch((error) => Effect.logWarning(`${fork.environment}/${fork.workspace}'s release into its snapshot ${copied.value?.snapshot} could not be recorded, so it is bound from bayma's checkpoints: ${error.message}`)),
            );
          });
          return yield* answered(binder.hold(into, sessionKey(asked.workspace), forked), (held) =>
            held ? done : refused(409, `${asked.environment}'s ${asked.workspace} is bound, or being bound or released`));
        }
        default:
          return refused(404, `there is no ${route}`);
      }
    });

  const releaseUnclaimed = (pool: Pool, key: string, pod: string, heldAt: number): Effect.Effect<Released, KubeApiError | BindStepFailed> =>
    Effect.gen(function*() {
      /** Whether its bayma, asked with its binding's token, says no exec runs nor is asked: kept where it cannot say. */
      const quiet = (lease: BindingLease, bound: V1Pod) => Effect.map(statusOf(lease, bound), (status) => status !== null && status.execsRunning === 0 && status.execsQueued === 0);
      const lease = yield* Effect.provideService(readLease(pool, key), KubeClient, kube);
      const bound = (yield* kube.read("v1", "Pod", pool.namespace, pod)) as V1Pod | null;
      if (!lease || lease.spec?.holderIdentity !== pod || !bound) return "unbound" as const;
      // A turn's exec, as one whose requests the front stamps no oftener than its throttle, never ended by a promote's hold.
      if (!(yield* quiet(lease, bound))) return "kept" as const;
      const steps = savedThenEnded(pool, volumeIdOfKey(key) ?? "");
      return yield* binder.release(pool, key, {
        ...steps,
        // Claimed, as a request of it was stamped since the promote's own bind: read as the release marks it, by its version.
        unless: (read) => activeAt(read) !== heldAt,
        // And once marked releasing, its bayma asked again: an exec that came between the two keeps it, the release failing.
        before: (releasing) =>
          Effect.gen(function*() {
            const marked = yield* Effect.provideService(readLease(pool, key), KubeClient, kube);
            if (!marked || !(yield* quiet(marked, bound))) return yield* new BindStepFailed({ reason: "its bayma runs an exec, or has one asked, as a turn came" });
            yield* steps.before?.(releasing) ?? Effect.void;
          }),
      }, pod);
    }).pipe(Effect.tap((done) => (done === "released" ? released(pool, "unclaimed") : Effect.void)));

  return { place, releaseUnclaimed, promoting, holdTurn, pools, sweep, drain, live, relayed, recordLost, lost, operate, collect: snapshots.collect };
});
