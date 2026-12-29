/**
 * Whole-sandbox snapshots of the sandbox gateway's session workspaces, each of a bound pool
 * pod: a workspace, of an environment's sessions' namespace, released is saved whole by the
 * node agent on its pod's node (../sandbox/node-agents.ts), bayma told first (`bayma sandbox-hook`), which ends it; and the
 * snapshot it was released into is recorded with the workspace (its node agents' record of it,
 * ../node-agent/workspaces.ts Released), while the gateway holds its binding's Lease, as every
 * read and write of the record is, for its next bind to restore it.
 *
 * A save comes to an outcome, each counted (alasio.sandbox.releases):
 * snapshotted, into the snapshot it took; kept, as its pod runs no bayma under gVisor, which
 * the gateway then releases unsaved, its pod deleted, as a pool's pods are for it to reuse;
 * lost, its sandbox ended by a save that failed, released into the snapshot taken of it live that
 * holds it still, if any, its REPLs gone with it otherwise; unsaveable, as the agent
 * says no save of it will be taken, whose bayma is told to go on with the stop it would hold
 * for one (its node agent's POST /stop), so its pod ends at once; or failed, its sandbox
 * running on, which keeps the binding. The record names the pod a release's save took its
 * snapshot of, as the snapshot's manifest does, so one taken whose gateway ended before it recorded it is found by the next
 * (committedOf); and so a release of that pod asked again, as one whose pod's end or detach failed
 * after its save, is released into that snapshot, never saved anew (savedAlready): its sandbox
 * ended with that save, and a save of none would leave the workspace released into none.
 *
 * A workspace released into a snapshot is restored from it as it is next bound, as alasio's
 * sessions were, its sandbox as it was, by a pod the gateway makes, its binding's, of the
 * pool's template the snapshot was taken on: its current one, or the one before it, which
 * `alasio up` carries for one change of it (GatewaySnapshots templates), and nothing older; on
 * a node that has the gVisor release that took it, still kept, and the CPU features it was
 * saved with, those that hold its images first; its workspace attached into its directory there,
 * made for it, before its pod is made, so its sandbox, restored as its bayma starts, finds every
 * file it held open, as a restore reopens each; left paused until its node's agent sees its egress
 * confined there, then resumed, and ready, its record of its release cleared; once its bind is
 * through, its snapshot is spent in the background by its node's agent, only where it is the
 * current one still, its pod's resumed condition saying it is to be until it is, so that a gateway
 * started again meanwhile spends it as it next looks at its bound pods (spendLater, spendRestored). Where the
 * release's shim restores into a standby, and the node keeps one of that template and release (./standbys.ts),
 * the restore claims it instead, its
 * workspace attached into its directory, and its node's agent restores the snapshot into it, paused, as
 * into a pod made for it; one whose restore so fails is given up, and the restore made into a pod of its
 * own. One whose restore runsc refuses falls back at once; one whose pod cannot start otherwise, as a pull or a
 * node's hiccup fails it, is deferred, as the others that may pass. Only the snapshot the record
 * says it was released into restores, of the manifest the record holds, or the one its node's agent
 * compacted from it since, which is the same, as the agent records it beside it: nothing of the
 * bucket is read for it. A record is empty while its session is bound: its restore clears it before
 * its bind is through, or falls back; and a snapshot a release took is restored only while bayma's
 * state generation is the one its save caught, as one taken live is, so a record left naming one the
 * session has moved on from restores nothing. An end of a binding whose record cannot be written, or whose
 * saves cannot be read, fails, its binding kept and its snapshots with it, to be ended by its next
 * look, rather than leave what it saved unsaid. A restore that cannot be done now, as what it
 * needs fails for a while, is deferred, its snapshot kept, the bind refused to be tried again, for
 * DEFER_FOR_MS from its first; one that never can, or one deferred for that long, falls back, its
 * snapshot and its record forgotten, the workspace bound to a free pod of its pool, from bayma's
 * checkpoints, why logged and counted (alasio.sandbox.restores). A restore refused before its
 * sandbox resumed is abandoned on its node first, as alasio's were. Main's sessions alone are
 * snapshotted, as alasio's were.
 *
 * A bound pod ended by other than the gateway, as a drain, an eviction or a deletion through
 * the API server ends one, is saved while its bayma holds its stop for it (saveStopping), as
 * alasio's sessions were: RELEASES_PER_NODE of a node's at once, the others waiting their turn;
 * none where its bayma holds no stop, where its turn comes once it holds it no more, or where
 * its save fails, the workspace then coming back from bayma's checkpoints. Counted by outcome
 * (alasio.sandbox.stop_releases).
 *
 * A bound pod of main's whose execs run is saved live every `liveEverySeconds` while they run,
 * from that long after they began, its sandbox running on (keepLive), as alasio's sessions
 * were: the snapshot it took holds the workspace while bayma's state generation is the one it
 * caught, and is spent once bayma moves on from it. A binding that ends unsaved, as its pod went
 * while it was bound, or its bayma ended, is released into that snapshot (liveSnapshotOf), whose
 * restore its resume refuses where bayma had moved on from it. One whose live save says it can be
 * saved no more is ended now (unsaveable), to come back from bayma's checkpoints, as its next
 * save would fail as this one did.
 *
 * Where idle sessions are saved as they idle (`idleSaveAfterMs`, as the gateway freezes them), a
 * bound pod of main's whose bayma has run no exec for that long, nor has one asked, is saved live
 * once, unless its last save that reached the store holds it as it is now: taken as it idled,
 * with its last exec's end and its state generation as they are. One save an idle period, never
 * again while nothing changes, a failed one too: its session is then released as it would be
 * otherwise. Whether its last save holds it now, durable, is what its freeze asks first
 * (durableNow).
 *
 * A workspace deleted has its snapshots forgotten with it, in the bucket and every node's cache
 * (forget); a fork of one released into a snapshot is given a copy of it (copy), which it is
 * recorded released into, so it restores as its source would; and what of main's snapshots no
 * workspace has a use for is collected (collect), as alasio's were: those of workspaces gone,
 * what no snapshot of a workspace needs, and what a node caches that none needs. The gVisor
 * releases the snapshots of every environment's workspaces were taken under are read whole
 * (releasesNamed), as `alasio up` keeps those installed.
 */
import { randomBytes } from "node:crypto";
import { posix } from "node:path";

import type { CoreV1Event, V1Container, V1LabelSelector, V1NetworkPolicy, V1Node, V1Pod, V1PodTemplateSpec, V1Toleration } from "@kubernetes/client-node";
import { Clock, Effect, Schedule, Schema, type Scope, Semaphore } from "effect";

import { BindStepFailed, type Holding, type MakePod } from "../binder/binder.ts";
import { serving } from "../binder/bindings.ts";
import { FREE_LABEL, type Pool } from "../binder/names.ts";
import { hasStatus, type KubeApiError, KubeClient } from "../kube/client.ts";
import { BAYMA_CONTAINER, BAYMA_STOP_SECONDS, RESTORE_ANNOTATION, RESTORE_PAUSED_ANNOTATION, RESUMED_CONDITION, SANDBOX_STOP_REASON_VARIABLE, SESSION_TEMPLATE_ANNOTATION, SNAPSHOT_ID, SPENT_REASON, STOP_WAIT_ARG, UNSPENT_REASON } from "../kube/sandbox-shape.ts";
import type { Manifest } from "../node-agent/agent.ts";
import { RESTORE_RUNNING_WAIT_MS } from "../node-agent/names.ts";
import type { Released } from "../node-agent/workspaces.ts";
import type { NodeAgentError, NodeAgents } from "../sandbox/node-agents.ts";
import { withLogScope } from "../shared/log.ts";
import { currentTraceparent, meter, withAlasioSpan } from "../telemetry/index.ts";
import { type GatewaySnapshots as SnapshotsConfig, ownDirectory, restorePodName } from "./names.ts";
import { makeStandbys } from "./standbys.ts";

/** Why a session with a snapshot was resumed without it. */
export type Fallback = "release" | "template" | "stale" | "node" | "prepare" | "restore" | "unreadable";

/** `effect` in a span of alasio's, `name`, of the sandbox of the workspace `workspace` of `pool`, and what `attributes` say beside. */
const sandboxSpan = (name: string, pool: Pool, workspace: string, attributes: Readonly<Record<string, string | number | boolean>> = {}) =>
  withAlasioSpan(name, { attributes: { "alasio.sandbox.name": workspace, "k8s.namespace.name": pool.namespace, ...attributes } });

/** Whether bayma's container `bayma` holds a stop it is given for a snapshot: one run with STOP_WAIT_ARG. Pure, for tests. */
export function holdsStop(bayma: V1Container | undefined): boolean {
  return bayma?.args?.includes(STOP_WAIT_ARG) ?? false;
}

/**
 * The command that runs bayma's hook in bayma's container: bayma, as its container runs
 * it after the programs that start it (the arguments after the last of their `--`), told
 * the state directory it serves. Null when the container runs no bayma with one. Pure, for
 * tests.
 */
export function hookOf(bayma: V1Container): string[] | null {
  const command = bayma.command ?? [];
  const program = command.slice(command.lastIndexOf("--") + 1);
  const stateDir = stateDirOf(bayma);
  return program.length > 0 && stateDir ? [...program, "sandbox-hook", "--state-dir", stateDir] : null;
}

/**
 * bayma's hook, as hookOf says it, told to go on with the stop bayma holds (sandbox-hook
 * stop), or null where bayma has none. Pure, for tests.
 */
export function stopHookOf(bayma: V1Container): string[] | null {
  const hook = hookOf(bayma);
  return hook ? [...hook.slice(0, -2), "stop", ...hook.slice(-2)] : null;
}

/** The state directory bayma's container runs bayma with, or null for none. Pure, for tests. */
export function stateDirOf(bayma: V1Container): string | null {
  const args = bayma.args ?? [];
  return args.includes("--state-dir") ? (args[args.indexOf("--state-dir") + 1] ?? null) : null;
}

/**
 * Whether the label selector `selector` selects what has `labels`, as Kubernetes matches
 * one: every label it names, and every expression of it; none selects nothing, an empty one
 * everything.
 */
export function selects(selector: V1LabelSelector | undefined, labels: Readonly<Record<string, string>>): boolean {
  if (!selector) return false;
  const named = Object.entries(selector.matchLabels ?? {}).every(([key, value]) => labels[key] === value);
  return named && (selector.matchExpressions ?? []).every(({ key, operator, values = [] }) => {
    const value = labels[key];
    if (operator === "In") return value !== undefined && values.includes(value);
    if (operator === "NotIn") return value === undefined || !values.includes(value);
    if (operator === "Exists") return value !== undefined;
    if (operator === "DoesNotExist") return value === undefined;
    return false;
  });
}

const releases = meter.createCounter("alasio.sandbox.releases", {
  description:
    "Session sandboxes released, by outcome: snapshotted; kept, as they run under no gVisor, released unsaved; failed, running on; lost, their sandbox ended unsaved, its REPLs with it; unsaveable, as no save of it will be taken; or error, the release failing beside its save",
});

const stopReleases = meter.createCounter("alasio.sandbox.stop_releases", {
  description:
    "Session sandboxes released as their pods were ended by other than the gateway, as a drain, an eviction or a deletion through the API server ends them, by outcome: snapshotted; unsnapshotted, as their snapshot failed; late, as their turn came once their bayma held its stop no more; unheld, as their bayma holds no stop; or error, the release failing beside its save",
});

/** How many bound pods of one node are saved as they end at a time. */
const RELEASES_PER_NODE = 2;

const liveCheckpoints = meter.createCounter("alasio.sandbox.live_checkpoints", {
  description: "Snapshots of running sessions taken live, their sandboxes running on, by outcome: taken; failed; deferred, as the sandbox's restore from the bucket read it still; and spent, as the session moved on from one",
});

const restores = meter.createCounter("alasio.sandbox.restores", {
  description: "Session sandboxes brought up with a snapshot, by outcome: restored, or not, by why",
});
const restoreDuration = meter.createHistogram("alasio.sandbox.restore.duration", {
  description: "How long a session restored from its snapshot took to come back, which the request binding it waits: from its snapshot looked up to its pod ready",
  unit: "s",
});

/** What kubelet says of a container waiting that could not start, which a restore's that cannot be restored is, started again only to fail as it did. */
const START_FAILURES: ReadonlySet<string> = new Set(["CrashLoopBackOff", "RunContainerError", "StartError", "CreateContainerError"]);

/** A file of a snapshot's image in the bucket, as runsc names it reading it: its own image's, or a layer's. */
const IMAGE_FILE = (name: string) => `(?:layers/[0-9a-f]{64}/)?${name.replaceAll(".", "\\.")}`;

/** What the checkpoint gofer answers a read of a file the store holds another version of (If-Match refused), or none of. */
const NOT_AS_PUT = "(?:stale file handle|no such file or directory)";

/**
 * What runsc says of a restore it refused because the snapshot is not as it was taken, which no
 * try restores: each the words of a refusal in the source of gVisor's release that checks a
 * restore's files itself (20261102.0-eaucoin.11), as it reads the snapshot from the bucket
 * through its checkpoint gofer, which reads each file as its ETag names it (If-Match), answering
 * `stale file handle` where the store holds another version and `no such file or directory` where
 * it holds none (runsc/checkpointgofer/s3/errors.go):
 * - the pages metadata of the image or of a layer, missing or replaced, as runsc reads it
 *   (runsc/boot/controller.go readImage, checkpointimage.ReadMetadata);
 * - a pages file, missing, shorter or replaced, as runsc reads its last byte (checkPagesFile);
 * - the state file, missing, replaced or not one (pkg/sentry/state NewStatefileReader,
 *   pkg/state/statefile);
 * - pages metadata that is malformed or inconsistent (checkpointimage.ErrFormat);
 * - a layer whose metadata is another image's (checkLayer);
 * - a state file whose integrity check fails as its reading ends (runsc/boot/restore.go);
 * - a file of the sandbox's that fails its validation (vfs.ErrCorruption).
 * A bare `stale file handle` is none of them: a FUSE mount, as the workspaces' are, may answer
 * one that passes. The S3 gofer opens a file without asking the store, so no refusal comes as
 * a file's open. Anything else may pass: a read of the bucket that failed (an I/O error, as the
 * node agent's proxy is away as it rolls, or the store's gateway restarts).
 */
export const SNAPSHOT_NOT_AS_TAKEN = new RegExp(
  [
    `reading ${IMAGE_FILE("pages_meta.img")}: failed to read pages metadata (?:header|body|trailer): ${NOT_AS_PUT}`,
    `${IMAGE_FILE("pages.img")}: reading its last byte, at \\d+: ${NOT_AS_PUT}`,
    `statefile\\.NewReader failed: (?:${NOT_AS_PUT}|bad magic header|metadata length invalid|metadata contains invalid compression flag value)`,
    "invalid checkpoint pages metadata",
    `layer \\d+: layers/[0-9a-f]{64}/pages_meta\\.img has digest`,
    "statefile integrity check failed",
    "restore failed due to external file system state in corruption",
  ].join("|"),
  "u",
);

/**
 * What a restore's container says of a start that failed as runsc refused the restore itself,
 * besides the snapshot not being as it was taken (SNAPSHOT_NOT_AS_TAKEN): its kernel's
 * CompleteRestore failing, a container it can no longer restore, or a restore that does not
 * validate. Not any failed restore: one whose read of the bucket failed may pass.
 */
const RESTORE_REFUSED = /CompleteRestore|cannot restore container|restore[^;]*validat/iu;

/**
 * The reason of kubelet's Event of a pod whose sandbox it could not make, which a restore's
 * is where runsc refuses the restore of its sandbox, before any container of it is made: as
 * one whose images in the bucket are not as they were put, which runsc finds as it restores.
 */
const SANDBOX_NOT_MADE = "FailedCreatePodSandBox";

/**
 * How often the Events of a restore's pod that does not run yet are read, for a sandbox that
 * could not be made: a restore runsc refuses so says so only there.
 */
const SANDBOX_EVENTS_POLL_MS = 1_000;

/**
 * How often a restore's pod is read while it is waited for to run, for a start that fails: its
 * sandbox's resume waits on none of it, as its node's agent watches the pod itself.
 */
const POD_POLL = "100 millis";
/**
 * How long a workspace's restore is deferred for, from its first that was, while what it needs
 * fails for a while (an agent, the bucket, its pod's start, its network policies), before it
 * is bound without its snapshot.
 */
export const DEFER_FOR_MS = 15 * 60_000;

/**
 * The taints the node lifecycle controller gives a Node that is not Ready, or that it has
 * not heard from: of its readiness, which comes back, not of what the Node is for.
 */
const READINESS_TAINTS: ReadonlySet<string> = new Set(["node.kubernetes.io/not-ready", "node.kubernetes.io/unreachable"]);

/** Whether `toleration` tolerates `taint`, as the scheduler has it. */
function tolerates(toleration: V1Toleration, taint: { readonly key: string; readonly value?: string; readonly effect: string }): boolean {
  if (toleration.effect && toleration.effect !== taint.effect) return false;
  if (toleration.operator === "Exists") return !toleration.key || toleration.key === taint.key;
  return toleration.key === taint.key && (toleration.value ?? "") === (taint.value ?? "");
}

/** A restore's pod does not run its containers yet, as it was read; or it was not read, why said. */
class PodNotRunning extends Schema.TaggedError<PodNotRunning>()("PodNotRunning", { unread: Schema.optional(Schema.String) }) {}

/** Why a restore's pod did not come back, whether its sandbox ran meanwhile, and whether its snapshot holds the session no more (as alasio's RestoreFailure). */
class RestoreRefused extends Schema.TaggedError<RestoreRefused>()("RestoreRefused", {
  reason: Schema.String,
  resumed: Schema.Boolean,
  stale: Schema.optional(Schema.Boolean),
  /** Whether no try restores it, as runsc refused to restore its sandbox from its snapshot. */
  failed: Schema.optional(Schema.Boolean),
  /**
   * Whether it was refused as the API server or its node's agent could not be asked, or did not answer, not for anything of its
   * sandbox: no request of its session reached it, so its snapshot holds the session still, for the next try.
   */
  unanswered: Schema.optional(Schema.Boolean),
  /** Whether it runs, ready, all but the clearing of its record told of: its pod left as it is for the next bind to take on (adopt). */
  left: Schema.optional(Schema.Boolean),
}) {
  override get message(): string {
    return this.reason;
  }
}

/**
 * What a node agent answers of a checkpoint whose sandbox can be saved no more, its restore
 * from the bucket having failed to read some of its pages (../node-agent/agent.ts
 * SandboxUnsaveable): no checkpoint of it will be taken.
 */
const UNSAVEABLE_STATUS = 410;

/**
 * How a restored workspace's spend of its snapshot is tried again where it fails: five times more,
 * 200 ms after the first, then twice as long each time, some 6 s in all, as an agent started again,
 * or the bucket's moment, passes; how its record's clearing is, three times more, before its
 * bind is through; and how a release's record is, as many.
 */
const SPEND_TRIES = { times: 5, schedule: Schedule.exponential("200 millis") };
const CLEAR_TRIES = { times: 3, schedule: Schedule.exponential("200 millis") };
const RECORD_TRIES = CLEAR_TRIES;
/** How a forget of a workspace's snapshots is tried again in the bucket: five times more, as SPEND_TRIES. */
const FORGET_TRIES = SPEND_TRIES;
/**
 * How a node's discard of a workspace's images is, in the background: eight times more, as SPEND_TRIES, some 50 s in all, as
 * its agent declines while a restore of the workspace there runs on, as one a bind falls back from does until its pod is gone.
 */
const DISCARD_TRIES = { times: 8, schedule: Schedule.exponential("200 millis") };

/** A node's agent declined to discard a workspace's images, as it does while other work on the workspace runs. */
class DiscardDeclined extends Schema.TaggedError<DiscardDeclined>()("DiscardDeclined", { node: Schema.String }) {
  override get message(): string {
    return `the agent of ${this.node} declined to discard its images, as other work on them runs`;
  }
}
/**
 * When a restored workspace whose spend's tries all failed is spent again, as its pod is looked at: a minute after, then
 * twice as long after each that fails again, an hour at most, each said once.
 */
const SPEND_AGAIN_MS = { first: 60_000, most: 60 * 60_000 };

/** A snapshot's id, whole, as the last name of the path of the image a restored pod was restored from. */
const RESTORED_SNAPSHOT = new RegExp(`^${SNAPSHOT_ID}$`, "u");

/** How many workspaces' snapshots are read at once, as what releases they name is read. */
const READS_AT_ONCE = 8;

/**
 * What a node agent answers of a live checkpoint it did not take, its sandbox's restore from the
 * bucket reading it still (../node-agent/agent.ts LiveSaveDeferred): nothing of it changed.
 */
const DEFERRED_STATUS = 425;

/** Whether `error`, a checkpoint's, says its sandbox can be saved no more. */
const unsaveable = (error: NodeAgentError | KubeApiError): boolean => error._tag === "NodeAgentError" && error.status === UNSAVEABLE_STATUS;

/**
 * What a node agent answers of a release's checkpoint that a bind of its session aborted (../node-agent/agent.ts
 * ReleaseAborted): its sandbox runs on, in its pod, its image committed as a live save's or failed.
 */
const ABORTED_STATUS = 424;

/** Whether `error`, a release's checkpoint's, says a bind of its session aborted it, its sandbox running on. */
const abortedRelease = (error: NodeAgentError | KubeApiError): boolean => error._tag === "NodeAgentError" && error.status === ABORTED_STATUS;

/** A snapshot a workspace is released into: its id, the gVisor release that took it, and its manifest, which its restore restores. */
export interface SavedSnapshot {
  readonly snapshot: string;
  readonly release: string;
  readonly manifest: Manifest;
  /** The pod a release's save took it of, where one did. */
  readonly pod?: string;
}

/** What came of a save of a bound pod's sandbox whole (take). */
export type Taken =
  | { readonly outcome: "snapshotted"; readonly saved: SavedSnapshot }
  | { readonly outcome: "kept" }
  | { readonly outcome: "lost" | "failed" | "unsaveable" | "aborted"; readonly why: string };

/** What a release's save came to: the binding kept, its sandbox running on; or released, into the snapshot it gives, or into none. */
export type Saved = "keep" | { readonly saved: SavedSnapshot | null };

/**
 * How one bind of a workspace restores it, if it does: `make`, the binding's maker, which
 * under the binding's Lease finds whether the workspace restores, and makes its pod where it
 * does, its workspace attached first, or declines; and `ready`, what readies the pod it got, its
 * workspace attached where it is a free pod, and, of a restore, its sandbox let run, the restore
 * done, or fails it, the restore deferred or fallen back, what was attached for it detached.
 */
export interface Restoring {
  readonly make: MakePod;
  /** Readies `pod`: where it is this bind's restore's, its sandbox resumed; where not, its workspace attached, by `attach`. */
  readonly ready: (pod: V1Pod, attach: (pod: V1Pod) => Effect.Effect<void, BindStepFailed>, holding: Holding) => Effect.Effect<void, BindStepFailed>;
}

/**
 * How a restore's workspace is attached into the directory of its pod, `pod`, on `node` (`attach`,
 * of the binding `binding`): made for it, before the pod is, where `made`, or the one kubelet made
 * of a standby it claimed; its bayma's hook given the variables `env` beside its own; and how what
 * was attached is detached, once the pod has gone, as its restore did not come back (`detach`).
 */
export interface Attaching {
  readonly attach: (node: string, pod: string, binding: string, env: Readonly<Record<string, string>>, made: boolean) => Effect.Effect<void, BindStepFailed>;
  readonly detach: (node: string, pod: string) => Effect.Effect<void>;
  /** Run once there is a snapshot to restore, before a node is chosen for it, as its pod is to be made: room made for it, where any is made. */
  readonly restoring?: Effect.Effect<void> | undefined;
  /** The PriorityClass of the pod it makes, where not its template's, as a promote's is one below a turn's (./promotes.ts). */
  readonly priorityClassName?: string | undefined;
}

/** The gateway's snapshots; see makeGatewaySnapshots. */
export interface GatewaySnapshots {
  /**
   * Saves the sandbox of `pod`, bound to `workspace` of `pool`, which is ending though the
   * gateway did not end it, while its bayma holds its stop for it, as the module says, and
   * records what it was released into: the snapshot, or none. Run while the gateway holds the
   * binding's Lease; it fails where what was saved cannot be read or recorded, to be run again.
   */
  readonly saveStopping: (pool: Pool, workspace: string, pod: V1Pod, holding: Holding) => Effect.Effect<void, NodeAgentError | KubeApiError>;
  /**
   * Keeps the snapshot taken live of `pod`, bound to `workspace` of `pool`, true to it, as
   * bayma's /status, `status`, says it at `now`, as the module says: spent once bayma's
   * generation has moved on from it, and one taken every liveEvery while its execs run, in
   * the background, its node saving RELEASES_PER_NODE at a time. Where a live save says it can be
   * saved no more, `unsaveable` is run, which ends its binding.
   */
  readonly keepLive: (pool: Pool, workspace: string, pod: V1Pod, status: BaymaStatus, now: number, unsaveable: Effect.Effect<void>) => Effect.Effect<void>;
  /**
   * Whether the last save of `workspace` of `pool` that reached the store holds it as its bayma's status `status` says it
   * now, as the module says: `saved`; `saving`, an idle save of it under way; or `unsaved`.
   */
  readonly durableNow: (pool: Pool, workspace: string, status: BaymaStatus) => Durable;
  /** Ends `pod`, bound to `workspace` of `pool`, which can be saved no more, as the module says: its bayma told to go on with its stop, released into none, and counted. Run while the gateway holds the binding's Lease. */
  readonly endUnsaveable: (pool: Pool, workspace: string, pod: string) => Effect.Effect<void, KubeApiError>;
  /** Tells the bayma of `pod`, bound to `workspace` of `pool`, that holds its stop for a save of its sandbox, to go on with it, as no save is to come: its pod then ends at once. */
  readonly goOnWithStop: (pool: Pool, workspace: string, pod: string) => Effect.Effect<void, KubeApiError>;
  /** The snapshot taken live of `workspace` of `pool`, where its current snapshot is one, as the binding that ends unsaved is released into; none otherwise. */
  readonly liveSnapshotOf: (pool: Pool, workspace: string) => Effect.Effect<SavedSnapshot | null>;
  /** Records the workspace, whose pod ended, released into the snapshot a release's save took of that pod, where one did, recorded or not, else the one taken of it live, if any. */
  readonly releasedUnsaved: (pool: Pool, workspace: string, pod: string, memoryLimit?: string | null, holding?: Holding) => Effect.Effect<void, NodeAgentError | KubeApiError>;
  /** Of the bindings of the sessions' namespace `namespace`, forgets what was kept live, and when a spend is tried again, of those of workspaces not among `bound`, as they are bound no more. */
  readonly forgetLive: (namespace: string, bound: ReadonlySet<string>) => Effect.Effect<void>;
  /**
   * How a bind of `workspace` of `pool`, of its sessions' internet `mode`, restores it, as the module says, its workspace
   * attached as `attaching` says; on a node of `onlyOn` alone, where it is given, its bind failed where none of them can take
   * it, as a promote's restore is held to the nodes with room for it (./promotes.ts).
   */
  readonly restoring: (pool: Pool, workspace: string, mode: "none" | "full", attaching: Attaching, onlyOn?: ReadonlySet<string>) => Restoring;
  /**
   * Spends the snapshot `pod`, bound to `workspace` of `pool`, was restored from, in the background, where its resumed
   * condition says it is unspent (UNSPENT_REASON), as a gateway that stopped before its restore's bind spent it, or whose
   * tries all failed, leaves it: as the module says.
   */
  readonly spendRestored: (pool: Pool, workspace: string, pod: V1Pod) => Effect.Effect<void>;
  /**
   * Saves the sandbox of `pod`, bound to `workspace` of `pool`, for its release, as the module
   * says, and records what it was released into: the binding kept where it runs on, or
   * released. Counted as the release's outcome. Run while the gateway holds the binding's Lease, which `holding` makes sure
   * of before what the workspace was released into is written: one another took on meanwhile writes nothing.
   */
  readonly save: (pool: Pool, workspace: string, pod: string, holding: Holding) => Effect.Effect<Saved, KubeApiError | BindStepFailed>;
  /**
   * Whether `pod`, which a gateway that ended before its bind was through left bound to `workspace` of `pool`, is its session,
   * restored and let run, as its readiness says: its record of its release cleared then, as that bind may not have cleared it.
   */
  readonly adopt: (pool: Pool, workspace: string, pod: V1Pod) => Effect.Effect<boolean>;
  /**
   * Asks the agent of the node of `pod`, bound to `workspace` of `pool`, to abort the release under way of its sandbox,
   * a copy-on-write checkpoint that does not leave it running, as a bind of the workspace asks (../binder/binder.ts
   * BindOptions abortRelease): its sandbox runs on, and its release's save fails, keeping the binding. Whether it was
   * asked: not of a pod that runs no bayma under gVisor, nor under a release whose checkpoints are not copy-on-write. It
   * fails where the agent does, as where the save is not under way yet, or over.
   */
  readonly abortRelease: (pool: Pool, workspace: string, pod: string) => Effect.Effect<boolean, NodeAgentError | KubeApiError>;
  /**
   * Forgets the snapshots of `workspace` of `pool`, deleted, in the bucket and in every node's
   * cache that holds them; what cannot be forgotten now is said so, and collected later. Run
   * while the gateway holds the workspace's binding's Lease.
   */
  readonly forget: (pool: Pool, workspace: string) => Effect.Effect<void>;
  /**
   * Makes the snapshot `from` of `pool` was released into, if any, the current snapshot of
   * `to`, its fork, of `into`: the snapshot `to` is then released into, to be recorded so, or
   * none, where `from` was released into none, or holds it no more, or it cannot be copied
   * now, why said. Run while the gateway holds the bindings' Leases of both.
   */
  readonly copy: (pool: Pool, from: string, into: Pool, to: string) => Effect.Effect<SavedSnapshot | null>;
  /**
   * Collects what of main's snapshots no workspace has a use for, whose images hold what its
   * sessions held, secrets among it, as alasio's own were: the snapshots in the bucket of
   * workspaces that are gone, which a deletion that could not forget them left; of each
   * workspace, what its agent says none of its snapshots needs any more; and the images a
   * node caches that none of them needs, but those a restore may be reading.
   */
  readonly collect: Effect.Effect<void>;
  /**
   * The snapshots a workspace may be restored from, by the gVisor release that took each, as
   * a release kept is kept for them (cli/src/kept-releases.ts): of each workspace of every
   * environment workspace storage holds, its current snapshot and the one it was recorded
   * released into, each `<environment>/<workspace>/<snapshot>`; what cannot be read fails it
   * whole, as a release named by what was not read would be unkept.
   */
  readonly releasesNamed: Effect.Effect<ReadonlyMap<string, readonly string[]>, NodeAgentError | KubeApiError>;
}

/** Where a session's pod has its workspace, `home/` and `workspace/` under it, as the pools' templates say (cli/src/manifests/sandbox-gateway.ts). */
const WORKSPACE_MOUNT = "/attach/ws";
/** The most of bayma's generation.json that is read: far more than its two numbers. */
const STATE_FILE_BYTES = 4_096;
/** bayma's state generation, as its state directory's generation.json says it. */
const GenerationFile = Schema.fromJsonString(Schema.Struct({ schemaVersion: Schema.Literal(1), generation: Schema.Number }));

/** What bayma's /status says: its execs running and queued, since when none has run, if none does, and its state generation, which a snapshot taken of it live holds it at. */
export const BaymaStatus = Schema.Struct({ execsRunning: Schema.Number, execsQueued: Schema.Number, idleSinceMs: Schema.NullOr(Schema.Number), generation: Schema.Number });
export type BaymaStatus = typeof BaymaStatus.Type;

/** Whether a session's last save that reached the store holds it as it is now, as GatewaySnapshots durableNow says. */
export type Durable = "saved" | "saving" | "unsaved";

/**
 * What makeGatewaySnapshots is given: the node agents, how main's sessions are snapshotted, none
 * where they are not, main's sessions' namespace, and the port their pods' bayma serves on.
 */
export interface GatewaySnapshotsOptions {
  readonly agents: NodeAgents;
  readonly snapshots: SnapshotsConfig | null;
  readonly mainNamespace: string;
  readonly port: number;
  /** How long after a restore on a node the next standby is made there: STANDBY_AFTER_MS unless given (./standbys.ts). */
  readonly standbyAfterMs?: number;
  /** How long a bound pod's bayma is idle before it is saved, as the module says: none is unless given. */
  readonly idleSaveAfterMs?: number | undefined;
  /**
   * What lets go the connections the front keeps to the pod `pod` of `namespace` (../binder/upstreams.ts), run before any
   * save of it is asked, a release's, a drain's or a live one's, as bayma ends its idle connections as it is saved: none
   * unless given.
   */
  readonly beforeSave?: ((namespace: string, pod: string) => void) | undefined;
}

/** The gateway's snapshots, as the module says, on its node agents and the KubeClient, what they run in the background run while the scope lasts. */
export const makeGatewaySnapshots = Effect.fnUntraced(function*({ agents, snapshots, mainNamespace, port, standbyAfterMs, idleSaveAfterMs, beforeSave = () => {} }: GatewaySnapshotsOptions): Effect.fn.Return<GatewaySnapshots, never, KubeClient | Scope.Scope> {
  const kube = yield* KubeClient;
  const scope = yield* Effect.scope;
  /** The standby pods main's restores claim, where its sessions are snapshotted (./standbys.ts). */
  // Within each node's memory budget for what is held ahead, as its agent says it; a standby kept where it cannot be told.
  const budgetOf = (node: string) =>
    agents.memoryBudget(node).pipe(Effect.catch((error) => Effect.as(Effect.logWarning(`could not read ${node}'s memory budget: ${error.message}`), null)));
  const standbys = snapshots ? yield* makeStandbys(mainNamespace, { budgetOf, ...(standbyAfterMs === undefined ? {} : { afterMs: standbyAfterMs }) }) : null;
  const ref = (pool: Pool, workspace: string) => ({ environment: pool.namespace, workspace });

  /** The pod `name` of `pool`, as the API server has it now. */
  const podOf = (pool: Pool, name: string) => Effect.map(kube.read("v1", "Pod", pool.namespace, name), (read) => read as V1Pod | null);
  /** The runtime's id of `pod`'s bayma, if it runs one. */
  const baymaId = (pod: V1Pod | null) => pod?.status?.containerStatuses?.find((status) => status.name === BAYMA_CONTAINER)?.containerID?.replace(/^[a-z]+:\/\//u, "");

  /**
   * The pool's template `pod` was made of, which a snapshot of its sandbox records for its restore, as runsc restores a
   * sandbox only into containers of the image and arguments it ran: the configuration's, current or the one before it,
   * whose hash the pod carries (SESSION_TEMPLATE_ANNOTATION), as a restore's pod and a pool's do; else one of that hash, of
   * the pod's own spec, as of a template kept no more, which no restore takes, so that the snapshot falls back. Not the
   * pool's Deployment's now, which an update changes under the pods made before it, whose sandboxes a restore onto it
   * would refuse.
   */
  const templateOfPod = (pod: V1Pod): V1PodTemplateSpec => {
    const hash = pod.metadata?.annotations?.[SESSION_TEMPLATE_ANNOTATION];
    const kept = hash === undefined ? undefined : Object.values(snapshots?.templates ?? {}).flatMap(({ current, previous }) => [current, previous]).find((template) =>
      (template as V1PodTemplateSpec | null)?.metadata?.annotations?.[SESSION_TEMPLATE_ANNOTATION] === hash
    );
    return (kept as V1PodTemplateSpec | undefined) ?? { metadata: { annotations: hash === undefined ? {} : { [SESSION_TEMPLATE_ANNOTATION]: hash } }, ...(pod.spec ? { spec: pod.spec } : {}) };
  };

  /**
   * Saves the bound pod's sandbox whole by its node's agent, which ends it: snapshotted, into
   * the snapshot it took; kept, as its pod runs no bayma under gVisor; lost, its sandbox ended
   * by a save that failed; unsaveable, as the agent says no save of it will be taken; or
   * failed, its sandbox running on, why said. Its pool's template is recorded with it, which
   * its restore makes its pod of. `ending` says its pod ends as it is saved, its bayma holding
   * its stop for the save, so that the agent does not defer it (CheckpointRequest's ending).
   */
  const take = (pool: Pool, workspace: string, name: string, ending = false): Effect.Effect<Taken, KubeApiError> =>
    Effect.gen(function*() {
      const pod = yield* podOf(pool, name);
      const containerId = baymaId(pod);
      const bayma = pod?.spec?.containers.find((container) => container.name === BAYMA_CONTAINER);
      const hook = bayma ? hookOf(bayma) : null;
      // Where its bayma says what the save caught, which its snapshot records, so a restore of it is refused once bayma has moved on.
      const stateDir = bayma ? stateDirOf(bayma) : null;
      const node = pod?.spec?.nodeName;
      // Main's sessions alone, as alasio's were.
      if (!snapshots || pool.namespace !== mainNamespace) return { outcome: "kept" } as const;
      if (!node || !containerId || pod?.spec?.runtimeClassName === undefined || !hook) {
        yield* Effect.logWarning(`${pool.namespace}/${workspace} is not snapshotted: its pod runs no bayma under gVisor`);
        return { outcome: "kept" } as const;
      }
      yield* Effect.sync(() => beforeSave(pool.namespace, name));
      const taken = yield* agents.checkpoint(node, { ...ref(pool, workspace), namespace: pool.namespace, pod: name, containerId, hook, podTemplate: { ...templateOfPod(pod) }, ...(ending ? { ending } : {}), ...(stateDir ? { stateDir } : {}) }).pipe(Effect.result);
      if (taken._tag === "Success") {
        const { snapshot, release, bytes, pauseMs, uploadMs } = taken.success;
        yield* Effect.logInfo(`snapshotted ${pool.namespace}/${workspace} as ${snapshot} on ${node}: ${bytes} bytes, paused ${pauseMs} ms, uploaded in ${uploadMs} ms`);
        return { outcome: "snapshotted", saved: { snapshot, release, manifest: taken.success } } as const;
      }
      if (unsaveable(taken.failure)) return { outcome: "unsaveable", why: taken.failure.message } as const;
      if (abortedRelease(taken.failure)) return { outcome: "aborted", why: taken.failure.message } as const;
      const after = yield* podOf(pool, name);
      const ended = after?.status?.containerStatuses?.find((status) => status.name === BAYMA_CONTAINER)?.state?.terminated !== undefined;
      return { outcome: ended ? "lost" : "failed", why: taken.failure.message } as const;
    });

  const abortRelease = (pool: Pool, workspace: string, name: string): Effect.Effect<boolean, NodeAgentError | KubeApiError> =>
    Effect.gen(function*() {
      const pod = yield* podOf(pool, name);
      const containerId = baymaId(pod);
      const node = pod?.spec?.nodeName;
      if (!snapshots || pool.namespace !== mainNamespace || !node || !containerId) return false;
      // Not of a pod that ends, as a drain's or a deleted pod's release is: its save is what keeps the session, and its pod
      // ends whatever the save comes to.
      if (pod?.metadata?.deletionTimestamp !== undefined) return false;
      // An agent of a release before, which aborts none, answers 404: settled, as one that cannot abort it.
      const asked = yield* agents.abortRelease(node, { namespace: pool.namespace, pod: name, containerId }).pipe(
        Effect.catchIf((error) => error._tag === "NodeAgentError" && error.status === 404, () => Effect.succeed(false)),
      );
      if (asked) yield* Effect.logInfo(`asked ${node}'s agent to abort the release of ${pool.namespace}/${workspace}, as a bind of it runs`);
      return asked;
    }).pipe(sandboxSpan("alasio.sandbox.release.abort", pool, workspace), withLogScope("snapshots"));

  /** Tells the bayma of `name`, which runs on, to go on with the stop it holds, so its pod ends at once rather than wait out a save that will not come. */
  const goOnWithStop = (pool: Pool, workspace: string, name: string): Effect.Effect<void, KubeApiError> =>
    Effect.gen(function*() {
      const pod = yield* podOf(pool, name);
      const bayma = pod?.spec?.containers.find((container) => container.name === BAYMA_CONTAINER);
      const hook = bayma && holdsStop(bayma) ? stopHookOf(bayma) : null;
      const containerId = baymaId(pod);
      if (!pod?.spec?.nodeName || !hook || !containerId) return;
      yield* agents.stop(pod.spec.nodeName, { namespace: pool.namespace, pod: name, containerId, hook }).pipe(
        Effect.catch((error) => Effect.logWarning(`${pool.namespace}/${workspace}'s bayma was not told to go on with its stop, which its pod's end waits out: ${error.message}`)),
      );
    });

  /**
   * The snapshot the pod `name` of `workspace` was saved into by a release of it before, as its
   * record says, or null: a release of the pod asked again, as one whose pod's end or detach
   * failed after its save, is released into that snapshot, never saved anew, as its sandbox
   * ended with that save, and a save of none would leave it released into none.
   */
  const savedAlready = (pool: Pool, workspace: string, name: string): Effect.Effect<SavedSnapshot | null, NodeAgentError | KubeApiError> =>
    Effect.gen(function*() {
      // Read again a few times, as its record is written.
      const recorded = yield* agents.released(ref(pool, workspace)).pipe(Effect.retry({ times: 3, schedule: Schedule.exponential("200 millis") }));
      if (recorded?.pod !== name) return null;
      yield* Effect.logInfo(`${pool.namespace}/${workspace} was saved already as ${recorded.snapshot}, by a release of its pod ${name} before: it is released into it`);
      return { snapshot: recorded.snapshot, release: recorded.release, manifest: recorded.manifest };
    });

  /**
   * Records the workspace, whose pod `pod` ended unsaved, as its pod went while it was bound or its
   * bayma ended, released into the snapshot taken of it live, if any, `memoryLimit` kept with it
   * where it ran out of it, once no save of it runs still (NodeAgents saved): unless a release's save took a snapshot of that pod already, as one whose
   * pod's end or detach failed after its save, which it stays released into (savedAlready). It fails where the record cannot
   * be read, or written, or what is saved cannot be read: nothing is forgotten, for whatever ends the binding to try again.
   */
  const releasedUnsaved = (pool: Pool, workspace: string, pod: string, memoryLimit: string | null = null, holding: Holding = Effect.succeed(true)): Effect.Effect<void, NodeAgentError | KubeApiError> =>
    Effect.gen(function*() {
      if (yield* savedAlready(pool, workspace, pod)) return;
      const into = yield* savedOf(pool, workspace, pod);
      yield* recordRelease(pool, workspace, into === null || memoryLimit === null ? into : { ...into, memoryLimit }, holding);
    }).pipe(withLogScope("snapshots"));

  /**
   * What of the workspace, whose pod `pod` ended, its next bind restores: the snapshot a release's save took of that pod, though
   * its gateway ended, or lost its answer, before it heard of it; else the one taken of it live that holds it still, if any.
   * A save of it may run still, its sandbox ended by it, its image uploading, which is waited for first.
   */
  const savedOf = (pool: Pool, workspace: string, pod: string): Effect.Effect<SavedSnapshot | null, NodeAgentError | KubeApiError> =>
    !snapshotted(pool) ? Effect.succeed(null) : Effect.gen(function*() {
      const node = (yield* podOf(pool, pod))?.spec?.nodeName ?? null;
      yield* agents.saved(node, ref(pool, workspace)).pipe(
        Effect.catch((error) => Effect.logWarning(`could not tell whether a save of ${named(pool, workspace)}'s pod ${pod} runs still, so it is released into what is saved of it now: ${error.message}`)),
        sandboxSpan("alasio.sandbox.release.saved", pool, workspace),
      );
      return (yield* committedOf(pool, workspace, pod)) ?? (yield* liveSnapshot(pool, workspace));
    });

  const save = (pool: Pool, workspace: string, name: string, holding: Holding): Effect.Effect<Saved, KubeApiError | BindStepFailed> =>
    Effect.gen(function*() {
      // One whose record cannot be read keeps its binding, to be asked again.
      const already = yield* savedAlready(pool, workspace, name).pipe(sandboxSpan("alasio.sandbox.release.record_read", pool, workspace), Effect.result);
      if (already._tag === "Failure") {
        yield* Effect.logWarning(`could not read what ${pool.namespace}/${workspace} was released into, so it is not saved now; it runs on, still bound: ${already.failure.message}`);
        return "keep" as const;
      }
      if (already.success) return { saved: already.success };
      const taken = yield* take(pool, workspace, name).pipe(sandboxSpan("alasio.sandbox.release.checkpoint", pool, workspace));
      releases.add(1, { "alasio.sandbox.release.outcome": taken.outcome });
      yield* Effect.annotateCurrentSpan({ "alasio.sandbox.release.outcome": taken.outcome });
      if (taken.outcome === "failed") {
        yield* Effect.logWarning(`could not snapshot ${pool.namespace}/${workspace}: ${taken.why}; it runs on, still bound`);
        return "keep" as const;
      }
      // A bind of its session asked for it running: it runs on, still bound, for that bind.
      if (taken.outcome === "aborted") {
        yield* Effect.logInfo(`${pool.namespace}/${workspace}'s release was aborted, as a bind of it asked: ${taken.why}; it runs on, still bound`);
        return "keep" as const;
      }
      if (taken.outcome === "lost") yield* Effect.logWarning(`could not snapshot ${pool.namespace}/${workspace}: ${taken.why}; its sandbox ended, so it is released into what was saved of it before that holds it still, if anything`);
      if (taken.outcome === "unsaveable") {
        yield* Effect.logWarning(`${pool.namespace}/${workspace} can be saved no more: ${taken.why}; it is released, to come back from bayma's checkpoints, as bayma tells its next exec`);
      }
      if (taken.outcome === "unsaveable" || taken.outcome === "kept") yield* goOnWithStop(pool, workspace, name);
      const saved = taken.outcome === "snapshotted" ? taken.saved : taken.outcome === "lost"
        ? yield* savedOf(pool, workspace, name).pipe(Effect.mapError((error) => new BindStepFailed({ reason: `what is saved of it, its sandbox ended, could not be read: ${error.message}` })))
        : null;
      // Another gateway's meanwhile, as this one was cut off from the API server for as long: what is written of it is that one's.
      if (!(yield* holding)) {
        yield* Effect.logWarning(`${named(pool, workspace)}'s release was taken on by another gateway as this one saved it: it records nothing of it`);
        return { saved };
      }
      // Its record, for its next bind. Where none can be written, its binding is kept, its pod ended and its snapshot in the
      // store, until its next look, or a bind of it, finds its pod so and records it (releasedUnsaved).
      yield* recordRelease(pool, workspace, saved && (taken.outcome === "snapshotted" ? { ...saved, pod: name } : saved)).pipe(
        Effect.mapError((error) => new BindStepFailed({ reason: `its release into ${saved?.snapshot ?? "no snapshot"} could not be recorded, so it is still bound: ${error.message}` })),
        sandboxSpan("alasio.sandbox.release.record", pool, workspace),
      );
      // Released into none, as its sandbox ended unsaved, or can be saved no more, as neither could what was saved of it before:
      // its next bind restores nothing of what is left of that, which is forgotten now.
      if (saved === null && (taken.outcome === "lost" || taken.outcome === "unsaveable")) yield* forget(pool, workspace, `its release saved none (${taken.outcome})`);
      return { saved };
    }).pipe(sandboxSpan("alasio.sandbox.release", pool, workspace, { "k8s.pod.name": name }), withLogScope("snapshots"));

  /**
   * Forgets the workspace's snapshots, saying why: in the bucket, tried a few times (FORGET_TRIES); and in the cache of
   * every node whose agent is ready, each on its own, in the background, in the gateway's scope, as a node's agent declines
   * while the workspace has other work on it there (a restore that runs on, a compaction, a check of what a snapshot refers
   * to), asked again (DISCARD_TRIES): a restore a bind falls back from holds it until its pod is gone, which waiting here
   * would hold off. What cannot be forgotten is said so too, and collected later. Cleanup: no record of a release names a
   * snapshot its session has moved on from while it is bound (resumeRestored clears it, or the bind falls back), and a
   * snapshot taken by a release is restored only while bayma's state generation is the one it caught.
   */
  const forget = (pool: Pool, workspace: string, why: string): Effect.Effect<void> =>
    Effect.gen(function*() {
      yield* agents.nodes.pipe(
        Effect.flatMap((nodes) =>
          Effect.forEach(nodes, (node) =>
            agents.discard(node, ref(pool, workspace), []).pipe(
              Effect.filterOrFail((done) => done, () => new DiscardDeclined({ node })),
              Effect.retry(DISCARD_TRIES),
              Effect.catch((error) => Effect.logWarning(`could not discard what ${node} caches of ${pool.namespace}/${workspace}, ${why}, which is collected later: ${error.message}`)),
            ), { concurrency: "unbounded", discard: true })
        ),
        Effect.catch((error) => Effect.logWarning(`could not discard what the nodes cache of ${pool.namespace}/${workspace}, ${why}, as they could not be listed, which is collected later: ${error.message}`)),
        withLogScope("snapshots"),
        Effect.forkIn(scope),
      );
      const bucket = yield* agents.forget(ref(pool, workspace)).pipe(Effect.retry(FORGET_TRIES), Effect.result);
      if (bucket._tag === "Failure") return yield* Effect.logWarning(`could not forget the snapshot of ${pool.namespace}/${workspace} in the bucket, ${why}, which is collected later: ${bucket.failure.message}`);
      yield* Effect.logInfo(`forgot the snapshot of ${pool.namespace}/${workspace}: ${why}`);
    });

  /**
   * Records the workspace released into `into`, or none, tried a few times (RECORD_TRIES). It fails as the write did, nothing
   * forgotten, as `into` may be all there is of the session.
   */
  const recordRelease = (pool: Pool, workspace: string, into: Released | null, holding: Holding = Effect.succeed(true)): Effect.Effect<void, NodeAgentError | KubeApiError> =>
    Effect.flatMap(holding, (held) =>
      held
        ? agents.setReleased(ref(pool, workspace), into).pipe(
          Effect.retry(RECORD_TRIES),
        )
        : Effect.logWarning(`${named(pool, workspace)}'s release is another gateway's now: what it was released into is that one's to record`));

  /** The snapshot a release's save took of the pod `pod` of `workspace`, as the bucket holds it, whether or not it was recorded; null where its current snapshot is none of that pod's. */
  const committedOf = (pool: Pool, workspace: string, pod: string): Effect.Effect<SavedSnapshot | null, NodeAgentError | KubeApiError> =>
    pod === ""
      ? Effect.succeed(null)
      : agents.current(ref(pool, workspace)).pipe(
        Effect.map((manifest): SavedSnapshot | null => (manifest?.pod === pod && manifest.live === undefined ? { snapshot: manifest.snapshot, release: manifest.release, manifest, pod } : null)),
        Effect.tap((found) => (found ? Effect.logInfo(`${named(pool, workspace)} was saved as ${found.snapshot} by a release of its pod ${pod} that ended before it was recorded: it is released into it`) : Effect.void)),
      );

  const adopt = (pool: Pool, workspace: string, pod: V1Pod): Effect.Effect<boolean> =>
    Effect.gen(function*() {
      const resumed = (pod.status?.conditions ?? []).some(({ type, status }) => type === RESUMED_CONDITION && status === "True");
      if (!resumed || !serving(pod)) return false;
      const cleared = yield* agents.setReleased(ref(pool, workspace), null).pipe(Effect.retry(CLEAR_TRIES), Effect.result);
      if (cleared._tag === "Success") return true;
      yield* Effect.logWarning(`${named(pool, workspace)}'s pod ${pod.metadata?.name}, restored by a bind that ended, is not taken on, as its record could not be cleared: ${cleared.failure.message}`);
      return false;
    }).pipe(withLogScope("snapshots"));

  /** Since when each workspace's restore has been deferred, from the first that was: in memory, as the gateway's start begins a window anew. */
  const deferredSince = new Map<string, number>();
  const named = (pool: Pool, workspace: string) => `${pool.namespace}/${workspace}`;

  /** Binds the workspace without its snapshot, which is forgotten with its record, saying why, and counted as `fallback`: null, its bind claiming a free pod. */
  const fallBack = (pool: Pool, workspace: string, fallback: Fallback, why: string): Effect.Effect<null> =>
    Effect.logWarning(`${named(pool, workspace)} is bound from bayma's checkpoints, not from its snapshot: ${why}`).pipe(
      Effect.andThen(Effect.sync(() => {
        deferredSince.delete(named(pool, workspace));
        restores.add(1, { "alasio.sandbox.restore.outcome": "fallback", "alasio.sandbox.restore.fallback": fallback });
      })),
      Effect.andThen(forget(pool, workspace, why)),
      Effect.andThen(agents.setReleased(ref(pool, workspace), null).pipe(Effect.catch((error) => Effect.logWarning(`could not forget ${named(pool, workspace)}'s record of its release: ${error.message}`)))),
      Effect.as(null),
    );

  /**
   * Defers the workspace's restore, which failed for `why`, as what it needs may come back: its
   * snapshot kept, the bind refused, to be tried again; once its restores have been deferred
   * for DEFER_FOR_MS, it falls back as `fallback` instead.
   */
  const deferOr = (pool: Pool, workspace: string, fallback: Fallback, why: string): Effect.Effect<null, BindStepFailed> =>
    Effect.gen(function*() {
      const now = yield* Clock.currentTimeMillis;
      const since = deferredSince.get(named(pool, workspace)) ?? now;
      if (now - since >= DEFER_FOR_MS) return yield* fallBack(pool, workspace, fallback, `${why}, as its restores have been for ${Math.round((now - since) / 60_000)} minutes`);
      deferredSince.set(named(pool, workspace), since);
      restores.add(1, { "alasio.sandbox.restore.outcome": "deferred", "alasio.sandbox.restore.fallback": fallback });
      yield* Effect.logWarning(`the restore of ${named(pool, workspace)} from its snapshot is deferred, its snapshot kept for the next try: ${why}`);
      return yield* new BindStepFailed({ reason: `its restore from its snapshot is deferred, to be tried again: ${why}` });
    });

  /** Whether an agent's failure `error` may pass: one of reaching it, or of the bucket behind it, not one of what it was asked of. */
  const passing = (error: NodeAgentError | KubeApiError): boolean => error._tag === "KubeApiError" || error.status === undefined || error.status >= 500;

  /**
   * Whether a pod of `tolerations` may be scheduled onto the node `name`, as its Node says, as
   * alasio's restores asked: it takes it where it is not cordoned, is Ready, and has no taint of
   * NoSchedule or NoExecute the pod does not tolerate; it is unready where only its readiness
   * keeps the pod off it, which may come back; it refuses it otherwise. One that cannot be read
   * is taken as one that takes it, which the restore then finds out.
   */
  const schedulable = (name: string, tolerations: readonly V1Toleration[]): Effect.Effect<"takes" | "unready" | "refuses"> =>
    kube.read("v1", "Node", "", name).pipe(
      Effect.map((read) => {
        const node = read as V1Node | null;
        if (node === null) return "takes";
        if (node.spec?.unschedulable === true) return "refuses";
        const keeping = (node.spec?.taints ?? []).filter((taint) => (taint.effect === "NoSchedule" || taint.effect === "NoExecute") && !tolerations.some((toleration) => tolerates(toleration, taint)));
        if (keeping.some(({ key }) => !READINESS_TAINTS.has(key))) return "refuses";
        return node.status?.conditions?.find(({ type }) => type === "Ready")?.status === "True" && keeping.length === 0 ? "takes" : "unready";
      }),
      Effect.catch((error) => Effect.logWarning(`could not read whether node ${name} takes the restore's pod, which is tried as one that does: ${error.message}`).pipe(Effect.as("takes" as const))),
    );

  /**
   * The nodes that can restore `manifest` into a pod of `tolerations`, those holding its images
   * first: of those whose agent is of the gateway's release, which alone restore, they have its
   * release, with every CPU feature it was saved with, and take the pod; whether every node's agent
   * said what its node holds, one of another release, as one not yet rolled, or one not ready, as
   * one starting, crashing or on a node that is not Ready, saying nothing, so that a restore that
   * finds no node defers rather than fall back, for DEFER_FOR_MS at most, as every deferral; and
   * whether a node that has them is kept from the pod only by its readiness. What each node holds
   * as its agent last said it (held), and each Node, are read at once.
   */
  const nodesFor = (manifest: Manifest, tolerations: readonly V1Toleration[]) =>
    Effect.gen(function*() {
      const { nodes: found, others, unready, unseen } = yield* agents.releaseNodes;
      const held = yield* Effect.forEach(found, (node) => agents.held(node).pipe(Effect.map((holdings) => [holdings]), Effect.catch((error) => Effect.logWarning(error.message).pipe(Effect.as([])))), { concurrency: "unbounded" });
      const answered = found.length > 0 && others.length === 0 && unready.length === 0 && unseen === 0 && held.every((each) => each.length > 0);
      const capable = held.flat().filter(({ releases: installed }) =>
        installed.some(({ release, cpuFeatures }) => release === manifest.release && manifest.cpuFeatures.every((feature) => cpuFeatures.includes(feature)))
      );
      const takes = yield* Effect.forEach(capable, ({ node }) => schedulable(node, tolerations), { concurrency: "unbounded" });
      const able = capable.filter((_, index) => takes[index] === "takes");
      const holds = (cached: (typeof able)[number]["cached"]) =>
        cached.some(({ environment: of, workspace, images }) => of === manifest.environment && workspace === manifest.workspace && manifest.layers.every(({ digest }) => images.includes(digest)));
      return { nodes: [...able.filter(({ cached }) => holds(cached)), ...able.filter(({ cached }) => !holds(cached))].map(({ node }) => node), answered, others, unanswered: unready, unseen, unready: takes.includes("unready") };
    });

  /**
   * Why the restore's pod `pod` will not come back now, where it will not: it ended, or a
   * container of it ended, or could not start, started again by kubelet only to fail; whether
   * what failed is the restore itself, runsc refusing the snapshot, as its container's message
   * says (SNAPSHOT_NOT_AS_TAKEN, RESTORE_REFUSED), which no try restores, or what may pass, as a pull or a node's
   * hiccup; and whether a container of it ran meanwhile, its sandbox restored, which its node's
   * agent, resuming it once it runs, may have resumed.
   */
  const failedStart = (pod: V1Pod | null): { readonly why: string; readonly refused: boolean; readonly ran: boolean } | null => {
    const statuses = [...(pod?.status?.initContainerStatuses ?? []), ...(pod?.status?.containerStatuses ?? [])];
    // One that ended had run where it says when it started, which one that could not start does not, or as the epoch.
    const started = (ended: { readonly startedAt?: unknown } | undefined) => ended?.startedAt !== undefined && Date.parse(String(ended.startedAt)) > 0;
    const ran = statuses.some(({ state, lastState }) => state?.running !== undefined || started(state?.terminated) || started(lastState?.terminated));
    if (pod?.status?.phase === "Failed" || pod?.status?.phase === "Succeeded") return { why: `its pod ended (${pod.status.reason ?? pod.status.phase})`, refused: false, ran };
    for (const status of statuses) {
      const ended = status.state?.terminated;
      const before = status.lastState?.terminated;
      const waiting = status.state?.waiting;
      const said = [ended?.message, before?.message, waiting?.message].filter((message) => message !== undefined).join("; ");
      const failure = (why: string) => ({ why: `its ${status.name} ${why}`, refused: SNAPSHOT_NOT_AS_TAKEN.test(said) || RESTORE_REFUSED.test(said), ran });
      if (ended) return failure(`ended (${ended.message ?? ended.reason ?? ended.exitCode})`);
      if (status.restartCount > 0 || before) return failure(`could not start (${before?.message ?? before?.reason ?? "started again"})`);
      if (waiting?.reason !== undefined && START_FAILURES.has(waiting.reason)) return failure(`could not start (${waiting.message ?? waiting.reason})`);
    }
    return null;
  };

  /**
   * What kubelet said of the sandbox of the restore's pod `pod`, which it could not make as runsc
   * refused to restore it, the snapshot not being as it was taken (SANDBOX_NOT_MADE,
   * SNAPSHOT_NOT_AS_TAKEN), if it did: such a restore ends before any container of the pod is made, so
   * no container's status says it. Null where none says so, as where it could not make the sandbox
   * for what may pass, or where its Events cannot be read, which are read again with the pod.
   */
  const sandboxRefused = (pool: Pool, pod: V1Pod): Effect.Effect<string | null> => {
    const uid = pod.metadata?.uid;
    if (uid === undefined) return Effect.succeed(null);
    return kube.list("v1", "Event", pool.namespace, "", `involvedObject.uid=${uid},reason=${SANDBOX_NOT_MADE}`).pipe(
      Effect.map((events) => (events as CoreV1Event[]).find(({ message }) => SNAPSHOT_NOT_AS_TAKEN.test(message ?? ""))?.message ?? null),
      Effect.catch((error) =>
        Effect.logWarning(`could not read whether the sandbox of the restore's pod ${pod.metadata?.name} could not be made, which is read again: ${error.message}`).pipe(Effect.as(null))
      ),
    );
  };

  /**
   * The restore's pod `name` of `pool`, once `until` holds of it, `what` it waits for; refused where it will not come back
   * now (failedStart), or where its sandbox could not be made as runsc refused to restore it (sandboxRefused, read every
   * SANDBOX_EVENTS_POLL_MS while no container of it has started), never to be tried again where runsc refused its restore,
   * and refused where it does not within RESTORE_RUNNING_WAIT_MS. A read that fails is read again, as one that finds it not
   * yet so is: it says nothing of the pod, whose node's agent may have resumed it meanwhile, so one refused as the last of
   * its reads failed is taken as resumed, said as whether any read it before.
   */
  const podOnce = (pool: Pool, name: string, until: (pod: V1Pod) => boolean, what: string): Effect.Effect<V1Pod, RestoreRefused> => {
    let read = false;
    let eventsReadAt = Number.NEGATIVE_INFINITY;
    return podOf(pool, name).pipe(
      Effect.tap(() => Effect.sync(() => void (read = true))),
      Effect.flatMap((pod): Effect.Effect<V1Pod, PodNotRunning | RestoreRefused> =>
        Effect.gen(function*() {
          const failed = failedStart(pod);
          // One that ran may have been resumed meanwhile by its node's agent, which resumes it once it runs.
          if (failed !== null) return yield* new RestoreRefused({ reason: failed.why, resumed: failed.ran, failed: failed.refused });
          if (pod && until(pod)) return pod;
          const started = (pod?.status?.containerStatuses ?? []).some(({ state, lastState }) => state?.running !== undefined || state?.terminated !== undefined || lastState?.terminated !== undefined);
          const now = yield* Clock.currentTimeMillis;
          if (pod !== null && !started && now - eventsReadAt >= SANDBOX_EVENTS_POLL_MS) {
            eventsReadAt = now;
            const refused = yield* sandboxRefused(pool, pod);
            // Its sandbox never ran, so its node's agent resumed nothing.
            if (refused !== null) return yield* new RestoreRefused({ reason: `its sandbox could not be made (${refused})`, resumed: false, failed: true });
          }
          return yield* new PodNotRunning({});
        })
      ),
      Effect.catchTag("KubeApiError", (error) => Effect.fail(new PodNotRunning({ unread: error.message }))),
      Effect.retry({ while: (error) => error._tag === "PodNotRunning", schedule: Schedule.max([Schedule.spaced(POD_POLL), Schedule.during(RESTORE_RUNNING_WAIT_MS)]) }),
      Effect.catchTag("PodNotRunning", ({ unread }) =>
        Effect.fail(
          new RestoreRefused(
            unread === undefined
              ? { reason: `its pod did not ${what} within ${RESTORE_RUNNING_WAIT_MS / 1000} s`, resumed: false }
              : read
              ? { reason: `its pod did not ${what} within ${RESTORE_RUNNING_WAIT_MS / 1000} s as it was read, and its last read failed: ${unread}`, resumed: true, unanswered: true }
              : { reason: `its pod could not be read for ${RESTORE_RUNNING_WAIT_MS / 1000} s: ${unread}`, resumed: true, unanswered: true },
          ),
        )
      ),
    );
  };

  /**
   * Lets the restored pod `name`, on `node`, restored from `snapshot`, of images of `bytes`
   * together, of `labels`, its workspace attached before it was made, run: its node's agent,
   * asked at once, resumes its sandbox, paused, once the pod runs its containers and its egress
   * is confined there, waited for as long as reading those images may take, and answers once
   * the pod accepts connections on the port its bayma serves on, as kubelet's readiness probe
   * would find it ready; the pod is then ready, by its readiness gate, which its bind serves on
   * (../binder/bindings.ts serving), and its workspace's record of its release cleared beside it.
   * A pod that ends meanwhile, or cannot start, as it is read until it runs, whose sandbox the
   * agent does not resume, or whose readiness cannot be set, is refused.
   */
  const resumeRestored = (pool: Pool, workspace: string, name: string, node: string, snapshot: string, bytes: number, labels: Readonly<Record<string, string>>, stopReason: string | undefined, holding: Holding): Effect.Effect<void, RestoreRefused> =>
    Effect.gen(function*() {
      // The policies that select it, as the labels it was made with say, which its node's rules for it must name.
      const policies = yield* kube.list("networking.k8s.io/v1", "NetworkPolicy", pool.namespace, "").pipe(
        Effect.map((found) => (found as V1NetworkPolicy[]).filter(({ spec }) => selects(spec?.podSelector, labels)).flatMap(({ metadata }) => metadata?.name ?? [])),
        Effect.mapError((error) => new RestoreRefused({ reason: error.message, resumed: false })),
        sandboxSpan("alasio.sandbox.ready.policies", pool, workspace),
      );
      // Paused where its pod does not run, or goes, or its policies are not in force (504), where
      // the API server cannot be asked of it (503), or where the bucket fails (502), which may
      // pass; paused, too, where the snapshot was taken live and holds the session no more (410),
      // which no try restores, where the agent refused the request itself (4xx), and where it was
      // never sent, as its node has no agent ready, or none of this release's: abandoned, and
      // deferred, as every deferral for DEFER_FOR_MS at most, but where no try restores it. Its
      // sandbox may have run where a command failed, or the pod did not accept once resumed (500),
      // and where the call was sent and failed unanswered.
      const resumed = agents.resume(node, { ...ref(pool, workspace), namespace: pool.namespace, pod: name, policies, snapshot, port, ...(stopReason === undefined ? {} : { stopReason }) }, bytes).pipe(
        Effect.mapError((error) => {
          const status = error._tag === "NodeAgentError" ? error.status : undefined;
          const ran = error._tag === "NodeAgentError" && error.unsent !== true && (status === undefined || status === 500);
          return new RestoreRefused({ reason: error.message, resumed: ran, ...(ran && status === undefined ? { unanswered: true } : {}), ...(status === 410 ? { stale: true } : {}) });
        }),
        sandboxSpan("alasio.sandbox.ready.resume", pool, workspace, { "k8s.node.name": node }),
      );
      // Read until it runs, as its agent waits for it to: one that cannot start is refused, its agent's wait given up.
      const started = podOnce(pool, name, (pod) => (pod.status?.containerStatuses ?? []).length > 0 && (pod.status?.containerStatuses ?? []).every(({ state }) => state?.running), "run").pipe(
        sandboxSpan("alasio.sandbox.ready.pod_running", pool, workspace),
        Effect.andThen(Effect.never),
      );
      yield* Effect.raceFirst(resumed, started);
      const now = new Date(yield* Clock.currentTimeMillis).toISOString();
      // Released into none, until its next release, before its bind is through, while its binding's Lease is still this
      // bind's, as no release of it may read its record before it is cleared: a record that names its snapshot is never read
      // again, whatever comes of its spend. Tried a few times; where it cannot be told cleared, the bind fails, its pod left as
      // it is, and its Lease unrenewed, for the next bind to take both on and clear it (adopt): a bind restores what its record
      // names, so one ended here with its record cleared after all would leave the session nothing to come back from. Cleared only once its pod says it was let run, so that whatever this gateway
      // ends between leaves its next bind the one or the other, the record to restore or the pod to take on (adopt); and
      // only while the bind is this gateway's still.
      yield* Effect.gen(function*() {
        // Its snapshot unspent, until it is (spendLater), named, as a standby's pod carries no image's path that says it.
        const [ready, held] = yield* Effect.all([kube.patchPodStatus(pool.namespace, name, { status: { conditions: [{ type: RESUMED_CONDITION, status: "True", lastTransitionTime: now, reason: UNSPENT_REASON, message: snapshot }] } }).pipe(Effect.result), holding.pipe(Effect.result)], { concurrency: 2 });
        if (ready._tag === "Failure") return yield* new RestoreRefused({ reason: `its readiness could not be set: ${ready.failure.message}`, resumed: true, unanswered: true });
        if (held._tag === "Failure") return yield* new RestoreRefused({ reason: `whether its bind is this gateway's still could not be told: ${held.failure.message}`, resumed: true, unanswered: true });
        if (!held.success) return yield* new RestoreRefused({ reason: "its bind was taken over by another gateway", resumed: true });
        const cleared = yield* agents.setReleased(ref(pool, workspace), null).pipe(Effect.retry(CLEAR_TRIES), Effect.result);
        if (cleared._tag === "Failure") return yield* new RestoreRefused({ reason: `its record of its release could not be cleared: ${cleared.failure.message}`, resumed: true, left: true });
      }).pipe(sandboxSpan("alasio.sandbox.ready.condition", pool, workspace));
    });

  /** The restored pods whose snapshots are spent now (spendLater), by namespace and name: each once at a time. */
  const spending = new Set<string>();
  /**
   * Of each workspace whose restore's spend has failed, by its pool's namespace and name: its pod, how many of its spends
   * have failed in a row, and when it is spent again (spendRestored). In memory, as the gateway's start spends anew.
   */
  const spendAgain = new Map<string, { readonly pod: string; readonly failed: number; readonly at: number }>();

  /**
   * Spends the snapshot `snapshot` of `workspace` of `pool`, whose sandbox was restored from it into the pod `name` on `node`,
   * and runs on from it, in the background, in the gateway's scope, by the agent of `node`, as the agent the pod's next
   * checkpoint commits through is: its images go on as the layers of its next. Tried again (SPEND_TRIES), what still fails
   * said; once done, its pod's resumed condition says so (SPENT_REASON), where it said it unspent since its resume, so that
   * a gateway started again before, or one whose tries all failed, spends it as it next looks at its bound pods
   * (spendRestored), later each time it fails again (SPEND_AGAIN_MS). Its bind is through meanwhile, its binding's Lease no
   * longer held for it, so a release of it may be asked meanwhile, which commits the snapshot it takes: it is spent only
   * where the workspace's current snapshot is that one still (or one compacted from it), as the bucket holds it as it was
   * read (../node-agent/agent.ts spendNow), so that release's stands. A trace of its own, linked to the restore's it is begun
   * by, where it is, which it outlives.
   */
  const spendLater = (pool: Pool, workspace: string, name: string, node: string, snapshot: string): Effect.Effect<void> =>
    Effect.suspend(() => {
      const pod = `${pool.namespace}/${name}`;
      if (spending.has(pod)) return Effect.void;
      spending.add(pod);
      const begunIn = currentTraceparent();
      const it = named(pool, workspace);
      return agents.spend(node, ref(pool, workspace), snapshot).pipe(
        Effect.retry(SPEND_TRIES),
        Effect.matchEffect({
          onFailure: (error) =>
            Effect.gen(function*() {
              const now = yield* Clock.currentTimeMillis;
              const before = spendAgain.get(it);
              const failed = (before?.pod === name ? before.failed : 0) + 1;
              const after = Math.min(SPEND_AGAIN_MS.first * 2 ** (failed - 1), SPEND_AGAIN_MS.most);
              spendAgain.set(it, { pod: name, failed, at: now + after });
              yield* Effect.logWarning(`could not spend the snapshot ${snapshot} of ${it}, which runs on from it, so it is spent again in ${after / 1000} s, as its pod is looked at: ${error.message}`);
            }),
          onSuccess: () =>
            Effect.andThen(
              Effect.sync(() => void spendAgain.delete(it)),
              kube.patchPodStatus(pool.namespace, name, { status: { conditions: [{ type: RESUMED_CONDITION, status: "True", reason: SPENT_REASON }] } }),
            ).pipe(
              // One gone has nothing left to say.
              Effect.catchIf((error) => error.status === 404, () => Effect.void),
              Effect.catch((error) => Effect.logWarning(`could not say ${pod}'s snapshot ${snapshot} is spent, so it is spent again as its pod is next looked at: ${error.message}`)),
            ),
        }),
        Effect.ensuring(Effect.sync(() => void spending.delete(pod))),
        withAlasioSpan("alasio.sandbox.ready.spend", {
          attributes: { "alasio.sandbox.name": workspace, "k8s.namespace.name": pool.namespace, "k8s.pod.name": name, "alasio.snapshot": snapshot },
          parent: null,
          links: begunIn === null ? [] : [begunIn],
        }),
        withLogScope("snapshots"),
        Effect.forkIn(scope),
        Effect.asVoid,
      );
    });

  /**
   * Spends the snapshot `pod` was restored from where its resumed condition says it unspent (spendLater), not before its last
   * spend's failure says (SPEND_AGAIN_MS); what is kept of the spends of another pod of the workspace's, one ended, forgotten.
   */
  const spendRestored = (pool: Pool, workspace: string, pod: V1Pod): Effect.Effect<void> =>
    Effect.suspend(() => {
      const it = named(pool, workspace);
      const name = pod.metadata?.name ?? "";
      const again = spendAgain.get(it);
      if (again !== undefined && again.pod !== name) spendAgain.delete(it);
      // Of a sandbox resumed alone, as its readiness gate's condition says: one never resumed runs on from no snapshot.
      const resumed = (pod.status?.conditions ?? []).find(({ type, status }) => type === RESUMED_CONDITION && status === "True");
      // The snapshot it was restored from, the last name of the path of the image it was restored from, under the snapshot cache,
      // or, of a standby restored into, which names no image, as its condition says it.
      const snapshot = posix.basename(pod.metadata?.annotations?.[RESTORE_ANNOTATION] ?? resumed?.message ?? "");
      const node = pod.spec?.nodeName;
      if (resumed?.reason !== UNSPENT_REASON || !node || !RESTORED_SNAPSHOT.test(snapshot)) return Effect.void;
      return Effect.flatMap(Clock.currentTimeMillis, (now) => (again?.pod === name && now < again.at ? Effect.void : spendLater(pool, workspace, name, node, snapshot)));
    });

  /** Has the agent of `node` abandon the restore into the pod `name`, refused before its sandbox resumed, as alasio's were: what runsc runs for it killed. */
  const abandon = (pool: Pool, workspace: string, name: string, node: string): Effect.Effect<void> =>
    podOf(pool, name).pipe(
      Effect.flatMap((pod) => {
        const uid = pod?.metadata?.uid;
        if (!uid) return Effect.logInfo(`the restore of ${named(pool, workspace)} on ${node} has no pod left, so nothing of it to abandon`);
        return agents.abandon(node, { ...ref(pool, workspace), namespace: pool.namespace, pod: name, uid }).pipe(
          Effect.flatMap((killed) =>
            killed.length === 0 ? Effect.void : Effect.logInfo(`killed what runsc left running of the restore of ${named(pool, workspace)} on ${node}: ${killed.map(({ containerId, pid }) => `${pid} of ${containerId}`).join(", ")}`)
          ),
        );
      }),
      Effect.catch((error) => Effect.logWarning(`could not abandon the restore of ${named(pool, workspace)} on ${node}: ${error.message}`)),
    );

  /** The pool's template a snapshot taken on `recorded` restores onto, as the configuration keeps them, by its hash: the current one, the one before it, or none. */
  const templateOf = (mode: "none" | "full", recorded: V1PodTemplateSpec): V1PodTemplateSpec | null => {
    const kept = snapshots?.templates[mode];
    const hash = recorded.metadata?.annotations?.[SESSION_TEMPLATE_ANNOTATION];
    if (!kept || hash === undefined) return null;
    const hashOf = (template: unknown) => (template as V1PodTemplateSpec | null)?.metadata?.annotations?.[SESSION_TEMPLATE_ANNOTATION];
    if (hash === hashOf(kept.current)) return kept.current as V1PodTemplateSpec;
    return hash === hashOf(kept.previous) ? (kept.previous as V1PodTemplateSpec) : null;
  };

  const restoring = (pool: Pool, workspace: string, mode: "none" | "full", attaching: Attaching, onlyOn?: ReadonlySet<string>): Restoring => {
    /** What this bind's maker restored, which its pod's readying resumes. */
    let restored: { readonly pod: string; readonly node: string; readonly snapshot: string; readonly bytes: number; readonly manifest: Manifest; readonly labels: Readonly<Record<string, string>>; readonly started: number; readonly stopReason: string | undefined } | null = null;

    const make: MakePod = (labels, annotations, binding) =>
      Effect.gen(function*() {
        if (!snapshots || pool.namespace !== mainNamespace) return null;
        const started = yield* Clock.currentTimeMillis;
        // Its record alone, which holds the manifest of the snapshot it was released into, or of the one its node's agent
        // compacted from that one since, which is the same: nothing of the bucket is read before its restore's own reads. A
        // record is empty while its session is bound (resumeRestored clears it, or the bind falls back), and a snapshot's save
        // caught bayma's state generation, which its resume checks.
        const record = yield* agents.released(ref(pool, workspace)).pipe(Effect.result, sandboxSpan("alasio.sandbox.restore.record", pool, workspace));
        if (record._tag === "Failure") return yield* (passing(record.failure) ? deferOr : fallBack)(pool, workspace, "unreadable", record.failure.message);
        const into = record.success;
        if (!into) return null;
        if (attaching.restoring) yield* attaching.restoring;
        const { manifest } = into;
        const kept = snapshots.releases.find(({ release }) => release === manifest.release);
        if (!kept) return yield* fallBack(pool, workspace, "release", `gVisor ${manifest.release}, which took it, is no longer kept`);
        const base = templateOf(mode, manifest.podTemplate as V1PodTemplateSpec);
        if (!base) return yield* fallBack(pool, workspace, "template", "the pool's template it was taken on is no longer kept");
        const able = yield* nodesFor(manifest, base.spec?.tolerations ?? []).pipe(sandboxSpan("alasio.sandbox.restore.nodes", pool, workspace), Effect.result);
        if (able._tag === "Failure") return yield* deferOr(pool, workspace, "unreadable", able.failure.message);
        if (able.success.nodes.length === 0) {
          const none = `no node that takes its pod has gVisor ${manifest.release} and every CPU feature it was saved with`;
          if (able.success.unready) return yield* deferOr(pool, workspace, "node", `${none}: one that has them is not Ready`);
          const { others, unanswered, unseen } = able.success;
          const unasked = [
            ...(others.length === 0 ? [] : [`those of ${others.join(", ")} being of another release`]),
            ...(unanswered.length === 0 ? [] : [`those of ${unanswered.join(", ")} not ready`]),
            ...(unseen === 0 ? [] : [`${unseen} more of the agents' nodes having none yet`]),
          ].map((said) => `, ${said}`).join("");
          return yield* (able.success.answered ? fallBack(pool, workspace, "node", none) : deferOr(pool, workspace, "node", `${none} of the nodes whose agents answered${unasked}`));
        }
        // Of those, the nodes it may be restored on alone, where they are given: none of them failing its bind, its snapshot kept.
        const nodes = onlyOn === undefined ? able.success.nodes : able.success.nodes.filter((node) => onlyOn.has(node));
        if (nodes.length === 0) return yield* new BindStepFailed({ reason: `none of the nodes that can take its pod, ${able.success.nodes.join(", ")}, is one it may be restored on now` });
        // The standbys it is restored into and kept as, where the shim of the release that took it restores into one.
        const standing = kept.standby ? standbys : null;
        // Each node tried in turn: one that cannot restore it (409) leaves the others; one whose bucket or agent fails may pass.
        const failures: (NodeAgentError | KubeApiError)[] = [];
        for (const node of nodes) {
          // Of one stopped as it ran out of its memory, its bayma's hook told so, for its sessions' next execs.
          const reason = into?.memoryLimit === undefined ? undefined : `it ran out of its memory (${into.memoryLimit})`;
          const stopReason = reason === undefined ? {} : { [SANDBOX_STOP_REASON_VARIABLE]: reason };
          // Into the node's standby of its template and release, where one runs there, claimed for its binding first, so the
          // sync of its network policies its labels start runs as it is restored into (./standbys.ts); its workspace attached
          // into its directory as its snapshot is prepared, then restored into it, paused. One whose restore cannot be done so
          // is given up, the restore made into a pod of its own as below. Claimed uninterruptibly, so that a bind given up from
          // its claim on leaves no standby claimed for it. One whose claim cannot be told made or not, its answer lost, may be the
          // binding's: the bind fails, as one whose pod's creation fails does, rather than make it another.
          const tried = standing === null ? null : yield* Effect.uninterruptibleMask((restore) => Effect.gen(function*() {
            const standby = yield* standing.claim(pool, node, base, kept.runtimeClassName, labels, annotations).pipe(
              Effect.tap((claimed) => Effect.annotateCurrentSpan({ "alasio.standby.claimed": claimed !== null })),
              sandboxSpan("alasio.sandbox.restore.standby", pool, workspace, { "k8s.node.name": node }),
              Effect.mapError((error) => new BindStepFailed({ reason: error.message })),
            );
            if (standby === null) return null;
            const name = standby.metadata?.name ?? "";
            /**
             * The standby given up, `why`: deleted, as a restore's pod that did not come back is, tried a few times, one gone
             * already taken as deleted, what was attached into it detached once it has gone; whether it is gone. One that is
             * not leaves the bind to fail rather than make the binding another pod beside it.
             */
            const giveUp = (why: string): Effect.Effect<boolean> =>
              Effect.logWarning(`the standby ${pool.namespace}/${name} on ${node} is given up for ${named(pool, workspace)}: ${why}`).pipe(
                Effect.andThen(kube.remove("v1", "Pod", pool.namespace, name).pipe(
                  Effect.catchIf(hasStatus(404), () => Effect.void),
                  Effect.retry({ schedule: Schedule.spaced("500 millis"), times: 3 }),
                  Effect.as(true),
                  Effect.catch((error) => Effect.logWarning(`could not delete the standby ${pool.namespace}/${name}: ${error.message}`).pipe(Effect.as(false))),
                )),
                Effect.tap(() => attaching.detach(node, name)),
              );
            /** Fails the bind where the standby `gone` says is not, as it may run on with the binding's labels. */
            const unless = (gone: boolean) => (gone ? Effect.void : Effect.fail(new BindStepFailed({ reason: `the standby ${pool.namespace}/${name}, given up, could not be deleted` })));
            // Restored into: the standby; its prepare failed, as one for a pod made for it may; or given up otherwise.
            return yield* restore(Effect.gen(function*() {
              const [prepared, attached] = yield* Effect.all([
                agents.prepare(node, ref(pool, workspace), manifest, kept.gofer ?? undefined).pipe(sandboxSpan("alasio.sandbox.restore.prepare", pool, workspace, { "k8s.node.name": node }), Effect.result),
                attaching.attach(node, name, binding, stopReason, false).pipe(sandboxSpan("alasio.sandbox.restore.attach", pool, workspace, { "k8s.node.name": node, "k8s.pod.name": name }), Effect.result),
              ], { concurrency: 2 });
              if (attached._tag === "Failure") {
                yield* giveUp(attached.failure.message);
                return yield* attached.failure;
              }
              if (prepared._tag === "Failure") {
                yield* unless(yield* giveUp(prepared.failure.message));
                return { unprepared: prepared.failure } as const;
              }
              yield* Effect.logInfo(`restoring ${named(pool, workspace)} on ${node} into the standby ${name} from its snapshot ${manifest.snapshot}, taken at ${manifest.takenAt} under gVisor ${manifest.release}`);
              const done = yield* agents.restoreStandby(node, { ...ref(pool, workspace), namespace: pool.namespace, pod: name, imagePath: prepared.success.imagePath }).pipe(
                sandboxSpan("alasio.sandbox.restore.standby_restore", pool, workspace, { "k8s.node.name": node, "k8s.pod.name": name }),
                Effect.result,
              );
              if (done._tag === "Failure") {
                yield* unless(yield* giveUp(`its restore failed, so it is restored into a pod made for it: ${done.failure.message}`));
                return { fellBack: true } as const;
              }
              return { restored: standby } as const;
            })).pipe(
              // A bind given up meanwhile leaves no standby claimed for it.
              Effect.onInterrupt(() => giveUp("its bind was given up")),
            );
          }));
          if (standing !== null && tried !== null && "restored" in tried) {
            restored = { pod: tried.restored.metadata?.name ?? "", node, snapshot: manifest.snapshot, bytes: manifest.bytes, manifest, labels: tried.restored.metadata?.labels ?? {}, started, stopReason: reason };
            yield* standing.keep(pool, node, base, kept.runtimeClassName);
            return tried.restored;
          }
          if (tried !== null && "unprepared" in tried) {
            // As a prepare for a pod made for it does, it leaves the node to the others.
            failures.push(tried.unprepared);
            continue;
          }
          // Named before it is made, as its own directory is by its name (ownDirectory); its workspace
          // attached there while its snapshot is prepared, before the pod is made, so its sandbox, restored as its bayma
          // starts, finds every file it held open.
          const name = restorePodName(pool.name, randomBytes(4).readUInt32BE().toString(36).padStart(7, "0").slice(-7));
          const [prepared, attached] = yield* Effect.all([
            agents.prepare(node, ref(pool, workspace), manifest, kept.gofer ?? undefined).pipe(sandboxSpan("alasio.sandbox.restore.prepare", pool, workspace, { "k8s.node.name": node }), Effect.result),
            attaching.attach(node, name, binding, stopReason, true).pipe(sandboxSpan("alasio.sandbox.restore.attach", pool, workspace, { "k8s.node.name": node, "k8s.pod.name": name }), Effect.result),
          ], { concurrency: 2 });
          if (prepared._tag === "Failure") {
            failures.push(prepared.failure);
            yield* Effect.logWarning(prepared.failure.message);
            // Attached for a pod that is not made: detached.
            if (attached._tag === "Success") yield* attaching.detach(node, name);
            continue;
          }
          if (attached._tag === "Failure") return yield* attached.failure;
          yield* Effect.logInfo(`restoring ${named(pool, workspace)} on ${node} from its snapshot ${manifest.snapshot}, taken at ${manifest.takenAt} under gVisor ${manifest.release}`);
          const { [FREE_LABEL]: _free, ...own } = base.metadata?.labels ?? {};
          const spec = ownDirectory({ containers: [], ...base.spec }, pool.namespace, name);
          const pod = yield* kube.create<V1Pod>({
            apiVersion: "v1",
            kind: "Pod",
            metadata: {
              name,
              namespace: pool.namespace,
              labels: { ...own, ...labels },
              // Left paused, until its node's agent sees its egress confined (resumeRestored).
              annotations: { ...base.metadata?.annotations, ...annotations, [RESTORE_ANNOTATION]: prepared.success.imagePath, [RESTORE_PAUSED_ANNOTATION]: "true" },
            },
            spec: {
              ...spec,
              // Never started again: its container, ended by its save, would be restored once more from the image it was
              // restored from, which its workspace's files have moved on from, and a sandbox restored paused that fails holds
              // its pod from being deleted.
              restartPolicy: "Never",
              runtimeClassName: kept.runtimeClassName,
              ...(attaching.priorityClassName ? { priorityClassName: attaching.priorityClassName } : {}),
              readinessGates: [...(base.spec?.readinessGates ?? []), { conditionType: RESUMED_CONDITION }],
              affinity: { ...base.spec?.affinity, nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: [node] }] }] } } },
            },
          }).pipe(
            sandboxSpan("alasio.sandbox.restore.pod", pool, workspace, { "k8s.node.name": node, "k8s.pod.name": name }),
            Effect.tapError(() => attaching.detach(node, name)),
            Effect.mapError((error) => new BindStepFailed({ reason: `its restore's pod could not be made: ${error.message}` })),
          );
          restored = { pod: pod.metadata?.name ?? "", node, snapshot: manifest.snapshot, bytes: manifest.bytes, manifest, labels: pod.metadata?.labels ?? {}, started, stopReason: reason };
          // A standby kept on the node for the next restore of its template and release there.
          if (standing !== null) yield* standing.keep(pool, node, base, kept.runtimeClassName);
          return pod;
        }
        // Gone or corrupt (404, 422), or of no node's (409), it never restores; otherwise it may yet.
        const why = failures.map(({ message }) => message).join("; ");
        return yield* (failures.some(passing) && !failures.some((failure) => failure._tag === "NodeAgentError" && (failure.status === 404 || failure.status === 422))
          ? deferOr(pool, workspace, "prepare", why)
          : fallBack(pool, workspace, "prepare", why));
      }).pipe(
        Effect.mapError((error) => (error._tag === "BindStepFailed" ? error : new BindStepFailed({ reason: error.message }))),
        withAlasioSpan("alasio.sandbox.restore", { attributes: { "alasio.sandbox.name": workspace, "k8s.namespace.name": pool.namespace } }),
        withLogScope("snapshots"),
      );

    const ready = (pod: V1Pod, attach: (pod: V1Pod) => Effect.Effect<void, BindStepFailed>, holding: Holding): Effect.Effect<void, BindStepFailed> =>
      Effect.gen(function*() {
        const of = restored;
        if (of === null || of.pod !== pod.metadata?.name) return yield* attach(pod);
        yield* Effect.gen(function*() {
          const done = yield* resumeRestored(pool, workspace, of.pod, of.node, of.snapshot, of.bytes, of.labels, of.stopReason, holding).pipe(Effect.result);
          if (done._tag === "Success") {
            const now = yield* Clock.currentTimeMillis;
            deferredSince.delete(named(pool, workspace));
            restores.add(1, { "alasio.sandbox.restore.outcome": "restored" });
            restoreDuration.record((now - of.started) / 1000);
            // Its bind waits on none of its snapshot's spend, which a release of it asked meanwhile leaves be.
            yield* spendLater(pool, workspace, of.pod, of.node, of.manifest.snapshot);
            return;
          }
          const { reason: why, resumed, stale, failed, unanswered, left } = done.failure;
          // Another gateway's bind now, as this one was cut off from the API server for as long: its pod, its workspace and its
          // snapshot are that one's to take on, or to end.
          if (!(yield* holding.pipe(Effect.orElseSucceed(() => true)))) return yield* new BindStepFailed({ reason: `its bind was taken over by another gateway: ${why}`, superseded: true });
          if (left) return yield* new BindStepFailed({ reason: `its restore runs, for the next bind to take on: ${why}`, superseded: true, left: true });
          // What was attached for it detached, once its pod, which its binder deletes, has gone.
          yield* attaching.detach(of.node, of.pod);
          // Refused as nothing answered, it is abandoned, as its sandbox may run, and deferred, its snapshot kept, as no request
          // reached it. Its sandbox never having
          // run, its restore is abandoned; one of a snapshot that holds the session no more, or that could not start from it, falls back at once.
          if (unanswered) {
            yield* abandon(pool, workspace, of.pod, of.node);
            yield* deferOr(pool, workspace, "restore", why).pipe(Effect.ignore);
          }
          else if (resumed) yield* fallBack(pool, workspace, "restore", why);
          else {
            yield* abandon(pool, workspace, of.pod, of.node);
            yield* (stale ? fallBack(pool, workspace, "stale", why) : failed ? fallBack(pool, workspace, "restore", why) : deferOr(pool, workspace, "restore", why)).pipe(Effect.ignore);
          }
          return yield* new BindStepFailed({ reason: `its restore did not come back: ${why}` });
        }).pipe(sandboxSpan("alasio.sandbox.ready", pool, workspace, { "k8s.node.name": of.node, "k8s.pod.name": of.pod, "alasio.snapshot": of.snapshot }));
      }).pipe(withLogScope("snapshots"));

    return { make, ready };
  };


  // The releases of ending pods each node runs at once, RELEASES_PER_NODE, the others waiting their turn, as their bayma holds its stop for them.
  const stopSlots = new Map<string, Semaphore.Semaphore>();
  const stopSlot = (node: string): Semaphore.Semaphore => {
    const found = stopSlots.get(node);
    if (found) return found;
    const made = Semaphore.makeUnsafe(RELEASES_PER_NODE);
    stopSlots.set(node, made);
    return made;
  };

  const saveStopping = (pool: Pool, workspace: string, pod: V1Pod, holding: Holding): Effect.Effect<void, NodeAgentError | KubeApiError> => {
    const node = pod.spec?.nodeName ?? "";
    const counted = (outcome: string) => Effect.sync(() => stopReleases.add(1, { "alasio.sandbox.stop_release.outcome": outcome }));
    const deletion = pod.metadata?.deletionTimestamp;
    // Its bayma holds its stop until its pod's deletion less its own stop (BAYMA_STOP_SECONDS).
    const heldUntil = deletion === undefined ? Infinity : new Date(deletion).getTime() - BAYMA_STOP_SECONDS * 1000;
    const name = pod.metadata?.name ?? "";
    const record = (saved: SavedSnapshot | null) => recordRelease(pool, workspace, saved, holding);
    return Effect.gen(function*() {
      if (!snapshots || pool.namespace !== mainNamespace) return yield* agents.setReleased(ref(pool, workspace), null);
      // Saved already by an end of it before, as one whose detach failed after: released into that snapshot. Where that
      // cannot be read, saved as it would be all the same, as its bayma holds its stop only so long, but recorded only where
      // saved: what the record holds is not written over with the snapshot taken live, or none, its end tried again.
      const already = yield* savedAlready(pool, workspace, name).pipe(Effect.result);
      if (already._tag === "Success" && already.success) return;
      const recordUnsaved = already._tag === "Failure"
        ? Effect.fail(already.failure)
        : Effect.flatMap(savedOf(pool, workspace, name), record);
      if (!holdsStop(pod.spec?.containers.find((container) => container.name === BAYMA_CONTAINER))) {
        yield* Effect.logWarning(`${named(pool, workspace)} is not snapshotted as its pod ends: its bayma holds no stop for it`);
        yield* counted("unheld");
        return yield* recordUnsaved;
      }
      const saved = yield* stopSlot(node).withPermits(1)(Effect.gen(function*() {
        const now = yield* Clock.currentTimeMillis;
        if (now >= heldUntil) {
          yield* Effect.logWarning(`${named(pool, workspace)} is not snapshotted as its pod ends: its turn came ${Math.round((now - heldUntil) / 1000)} s after its bayma held its stop no more`);
          yield* counted("late");
          return null;
        }
        const taken = yield* take(pool, workspace, name, true);
        if (taken.outcome === "snapshotted") {
          yield* counted("snapshotted");
          return { ...taken.saved, pod: name };
        }
        if (taken.outcome !== "kept") yield* Effect.logWarning(`could not snapshot ${named(pool, workspace)} as its pod ends: ${taken.why}`);
        yield* counted("unsnapshotted");
        return null;
      }));
      // Saved into none, it is released into the snapshot taken of it live, if any, as alasio's sessions were.
      yield* (saved ? record(saved) : recordUnsaved);
    }).pipe(
      Effect.tapError(() => counted("error")),
      withAlasioSpan("alasio.sandbox.stop_release", { attributes: { "alasio.sandbox.name": workspace, "k8s.node.name": node } }),
      withLogScope("snapshots"),
    );
  };

  /**
   * Of each bound workspace, by its pool's namespace and name: the snapshot taken of it live that
   * holds it still, with the generation it holds it at, whether it reached the store, and, of one
   * taken as it idled, since when its bayma said it was idle then; since when its execs have run;
   * when it was last saved live; the idle period it was last saved for as it idled, as its state
   * generation and its last exec's end say it; and those whose save as they idle runs. In memory:
   * the gateway's start begins them anew.
   */
  const takenLive = new Map<string, { readonly snapshot: string; readonly generation: number; readonly stored: boolean; readonly idleSinceMs: number | null }>();
  const busySince = new Map<string, number>();
  const savedLiveAt = new Map<string, number>();
  const idleSavedFor = new Map<string, string>();
  const idleSaving = new Set<string>();
  /** How many live saves run on each node, which its agent checkpoints one beside the other. */
  const liveOnNode = new Map<string, number>();
  const liveEveryMs = (snapshots?.liveEverySeconds ?? 0) * 1000;

  /**
   * Saves `pod`'s sandbox live by its node's agent, running on, its reads and uploads yielding to its node's restores for
   * `yieldForMs` at the most: the snapshot it took, the generation it holds the workspace at, and whether it reached the
   * store; null where none was taken; or "unsaveable".
   */
  const saveLive = (pool: Pool, workspace: string, pod: V1Pod, yieldForMs: number): Effect.Effect<{ readonly snapshot: string; readonly generation: number; readonly stored: boolean } | null | "unsaveable", KubeApiError> =>
    Effect.gen(function*() {
      const counted = (outcome: string) => Effect.sync(() => liveCheckpoints.add(1, { "alasio.sandbox.live_checkpoint.outcome": outcome }));
      const containerId = baymaId(pod);
      const bayma = pod.spec?.containers.find((container) => container.name === BAYMA_CONTAINER);
      const hook = bayma ? hookOf(bayma) : null;
      const stateDir = bayma ? stateDirOf(bayma) : null;
      const node = pod.spec?.nodeName;
      if (!node || !containerId || pod.spec?.runtimeClassName === undefined || !hook || !stateDir) return null;
      const name = pod.metadata?.name ?? "";
      yield* Effect.sync(() => beforeSave(pool.namespace, name));
      const taken = yield* agents.checkpoint(node, { ...ref(pool, workspace), namespace: pool.namespace, pod: name, containerId, hook, podTemplate: { ...templateOfPod(pod) }, live: { stateDir, yieldForMs } }).pipe(Effect.result);
      if (taken._tag === "Failure" && unsaveable(taken.failure)) {
        yield* counted("unsaveable");
        return "unsaveable" as const;
      }
      if (taken._tag === "Failure" && taken.failure._tag === "NodeAgentError" && taken.failure.status === DEFERRED_STATUS) {
        yield* counted("deferred");
        yield* Effect.logInfo(`did not snapshot ${named(pool, workspace)} live, which runs on, as its restore from the bucket reads it still: ${taken.failure.message}`);
        return null;
      }
      if (taken._tag === "Failure" || taken.success.live === undefined) {
        yield* counted("failed");
        yield* Effect.logWarning(`could not snapshot ${named(pool, workspace)} live, which runs on: ${taken._tag === "Failure" ? taken.failure.message : "its manifest says nothing of the save"}`);
        return null;
      }
      const { snapshot, bytes, pauseMs, live } = taken.success;
      yield* counted("taken");
      yield* Effect.logInfo(`snapshotted ${named(pool, workspace)} live as ${snapshot} on ${node}, at bayma's generation ${live.generation}: ${bytes} bytes, paused ${pauseMs} ms`);
      return { snapshot, generation: live.generation, stored: taken.success.durability === "store" };
    });

  /**
   * Saves `pod`, bound to `workspace` of `pool`, live in the background, as saveLive does, its node saving RELEASES_PER_NODE
   * at a time: false where its node saves as many now, nothing begun. What it took kept, as of its bayma idle since
   * `idleSinceMs`, where it was; `ended` run where it can be saved no more; `after` run once it is through, however it went.
   */
  const liveInBackground = (pool: Pool, workspace: string, pod: V1Pod, yieldForMs: number, idleSinceMs: number | null, ended: Effect.Effect<void>, after: Effect.Effect<void> = Effect.void): Effect.Effect<boolean> =>
    Effect.gen(function*() {
      const it = named(pool, workspace);
      const node = pod.spec?.nodeName ?? "";
      if ((liveOnNode.get(node) ?? 0) >= RELEASES_PER_NODE) return false;
      liveOnNode.set(node, (liveOnNode.get(node) ?? 0) + 1);
      yield* Effect.forkDetach(saveLive(pool, workspace, pod, yieldForMs).pipe(
        Effect.flatMap((saved) => (saved === "unsaveable" ? ended : Effect.sync(() => void (saved ? takenLive.set(it, { ...saved, idleSinceMs }) : undefined)))),
        Effect.catch((error) => Effect.logWarning(`could not snapshot ${it} live: ${error.message}`)),
        Effect.ensuring(Effect.andThen(Effect.sync(() => void liveOnNode.set(node, (liveOnNode.get(node) ?? 1) - 1)), after)),
        withAlasioSpan("alasio.sandbox.live_checkpoint", { attributes: { "alasio.sandbox.name": workspace, "alasio.sandbox.live_checkpoint.idle": idleSinceMs !== null } }),
        withLogScope("snapshots"),
      ));
      return true;
    });

  const durableNow = (pool: Pool, workspace: string, status: BaymaStatus): Durable => {
    if (!snapshotted(pool)) return "unsaved";
    const it = named(pool, workspace);
    const last = takenLive.get(it);
    const idle = status.execsRunning === 0 && status.execsQueued === 0 && status.idleSinceMs !== null;
    if (idle && last?.stored && last.idleSinceMs === status.idleSinceMs && last.generation === status.generation) return "saved";
    return idleSaving.has(it) ? "saving" : "unsaved";
  };

  /**
   * Saves `pod`, bound to `workspace` of `pool`, its bayma idle as `status` says at `now`, live, as the module says: once its
   * bayma has been idle for idleSaveAfterMs, and once an idle period, where its last save that reached the store does not
   * hold it as it is.
   */
  const savedIdle = (pool: Pool, workspace: string, pod: V1Pod, status: BaymaStatus, now: number, ended: Effect.Effect<void>): Effect.Effect<void> =>
    Effect.gen(function*() {
      if (idleSaveAfterMs === undefined || status.execsQueued > 0 || status.idleSinceMs === null || now - status.idleSinceMs < idleSaveAfterMs) return;
      const it = named(pool, workspace);
      const period = `${status.generation}@${status.idleSinceMs}`;
      if (idleSavedFor.get(it) === period || durableNow(pool, workspace, status) !== "unsaved") return;
      idleSaving.add(it);
      if (!(yield* liveInBackground(pool, workspace, pod, idleSaveAfterMs, status.idleSinceMs, ended, Effect.sync(() => void idleSaving.delete(it))))) {
        idleSaving.delete(it);
        return;
      }
      idleSavedFor.set(it, period);
      yield* Effect.logInfo(`snapshotting ${it} live, idle since ${new Date(status.idleSinceMs).toISOString()} at bayma's generation ${status.generation}, as its last save does not hold it`);
    });

  const keepLive = (pool: Pool, workspace: string, pod: V1Pod, status: BaymaStatus, now: number, ended: Effect.Effect<void>): Effect.Effect<void> =>
    Effect.gen(function*() {
      if (!snapshots || pool.namespace !== mainNamespace) return;
      const it = named(pool, workspace);
      const taken = takenLive.get(it);
      if (taken && taken.generation !== status.generation) {
        takenLive.delete(it);
        yield* agents.spend(pod.spec?.nodeName ?? "", ref(pool, workspace), taken.snapshot).pipe(
          Effect.tap(() => Effect.sync(() => liveCheckpoints.add(1, { "alasio.sandbox.live_checkpoint.outcome": "spent" }))),
          Effect.tap(() => Effect.logInfo(`spent the snapshot ${taken.snapshot} of ${it}, taken live, which has moved on from it`)),
          Effect.catch((error) => Effect.logWarning(`could not spend the snapshot ${taken.snapshot} of ${it}, which has moved on from it: ${error.message}`)),
        );
      }
      if (status.execsRunning === 0) {
        busySince.delete(it);
        return yield* savedIdle(pool, workspace, pod, status, now, ended);
      }
      if (liveEveryMs <= 0) return;
      const since = busySince.get(it) ?? now;
      busySince.set(it, since);
      if (now - Math.max(since, savedLiveAt.get(it) ?? since) < liveEveryMs) return;
      if (yield* liveInBackground(pool, workspace, pod, liveEveryMs, null, ended)) savedLiveAt.set(it, now);
    });

  /**
   * Whether the session has moved on from `live`, the snapshot taken of it live: bayma's state generation, as its state
   * directory in the workspace says it, is no longer the one the save caught, as where an exec ended after it. Said so where it
   * has. What cannot be told is taken as not: its restore checks it, as its node's agent resumes it.
   */
  const outlived = (pool: Pool, workspace: string, live: SavedSnapshot): Effect.Effect<boolean> =>
    Effect.gen(function*() {
      const caught = live.manifest.live;
      if (caught === undefined || !caught.stateDir.startsWith(`${WORKSPACE_MOUNT}/`)) return false;
      const path = `${caught.stateDir.slice(WORKSPACE_MOUNT.length + 1)}/generation.json`;
      const { generation } = yield* agents.readFile(ref(pool, workspace), path, STATE_FILE_BYTES).pipe(
        Effect.flatMap((bytes) => Schema.decodeUnknownEffect(GenerationFile)(new TextDecoder().decode(bytes))),
      );
      if (generation === caught.generation) return false;
      yield* Effect.logInfo(`${named(pool, workspace)} has moved on from its snapshot ${live.snapshot}, taken live at bayma's generation ${caught.generation}: bayma is at ${generation}, so it is released into none`);
      return true;
    }).pipe(
      Effect.catch((error) => Effect.logWarning(`could not read bayma's generation in ${named(pool, workspace)}, so its snapshot taken live is taken as holding it: ${error.message}`).pipe(Effect.as(false))),
    );

  const liveSnapshotOf = (pool: Pool, workspace: string): Effect.Effect<SavedSnapshot | null> =>
    liveSnapshot(pool, workspace).pipe(Effect.catch((error) => Effect.logWarning(`could not read whether ${named(pool, workspace)} has a snapshot taken live: ${error.message}`).pipe(Effect.as(null))));
  /** The same, failing where it cannot be read. */
  const liveSnapshot = (pool: Pool, workspace: string): Effect.Effect<SavedSnapshot | null, NodeAgentError | KubeApiError> =>
    !snapshots || pool.namespace !== mainNamespace
      ? Effect.succeed(null)
      : agents.current(ref(pool, workspace)).pipe(
        Effect.map((manifest): SavedSnapshot | null => (manifest?.live === undefined ? null : { snapshot: manifest.snapshot, release: manifest.release, manifest })),
        // One the session has moved on from is none: restored, it would be refused, and the bind that asked for it with it.
        Effect.flatMap((live) => (live === null ? Effect.succeed(null) : Effect.map(outlived(pool, workspace, live), (moved) => (moved ? null : live)))),
        // Its restore, or the fallback from it, the one to spend it, not the look as well.
        Effect.tap((live) => Effect.sync(() => (live !== null && takenLive.get(named(pool, workspace))?.snapshot === live.snapshot ? takenLive.delete(named(pool, workspace)) : undefined))),
      );

  const forgetLive = (namespace: string, bound: ReadonlySet<string>): Effect.Effect<void> =>
    Effect.sync(() => {
      for (const map of [takenLive, busySince, savedLiveAt, idleSavedFor, spendAgain]) {
        for (const it of [...map.keys()]) if (it.startsWith(`${namespace}/`) && !bound.has(it.slice(namespace.length + 1))) map.delete(it);
      }
    });

  const endUnsaveable = (pool: Pool, workspace: string, name: string): Effect.Effect<void, KubeApiError> =>
    Effect.gen(function*() {
      releases.add(1, { "alasio.sandbox.release.outcome": "unsaveable" });
      yield* Effect.logWarning(`${named(pool, workspace)} can be saved no more, as its live checkpoint failed as every checkpoint of it will: it is released, to come back from bayma's checkpoints`);
      yield* goOnWithStop(pool, workspace, name);
      yield* recordRelease(pool, workspace, null).pipe(Effect.catch((error) => Effect.logWarning(`could not record ${named(pool, workspace)}'s release into none: ${error.message}`)));
      // What was saved of it live, its next bind restores nothing of.
      yield* forget(pool, workspace, "it can be saved no more");
    }).pipe(withLogScope("snapshots"));

  /** Whether `pool`'s workspaces are snapshotted: main's alone, as alasio's were. */
  const snapshotted = (pool: Pool) => snapshots !== null && pool.namespace === mainNamespace;

  const forgetDeleted = (pool: Pool, workspace: string): Effect.Effect<void> =>
    !snapshotted(pool) ? Effect.void : Effect.gen(function*() {
      yield* agents.forget(ref(pool, workspace));
      for (const node of yield* agents.nodes) yield* agents.discard(node, ref(pool, workspace), []);
      yield* Effect.logInfo(`forgot the snapshots of ${pool.namespace}/${workspace}, deleted`);
    }).pipe(
      Effect.catch((error) => Effect.logWarning(`could not forget the snapshots of ${pool.namespace}/${workspace}, deleted, which are collected later: ${error.message}`)),
      withLogScope("snapshots"),
    );

  const copy = (pool: Pool, from: string, into: Pool, to: string): Effect.Effect<SavedSnapshot | null> =>
    !snapshotted(pool) || !snapshotted(into) ? Effect.succeed(null) : Effect.gen(function*() {
      // Only the snapshot it was released into, or one compacted from that one since, which is the same: not one it has moved on from.
      const released = yield* agents.released(ref(pool, from));
      if (!released) return null;
      const current = yield* agents.current(ref(pool, from));
      if (current?.snapshot !== released.snapshot && current?.compactedFrom !== released.snapshot) return null;
      const manifest = yield* agents.copy(ref(pool, from), ref(into, to));
      yield* Effect.logInfo(`gave the fork ${into.namespace}/${to} of ${pool.namespace}/${from} its snapshot ${manifest.snapshot}`);
      return { snapshot: manifest.snapshot, release: manifest.release, manifest };
    }).pipe(
      Effect.catch((error) => Effect.as(Effect.logWarning(`the fork ${into.namespace}/${to} of ${pool.namespace}/${from} carries no snapshot: ${error.message}`), null)),
      withLogScope("snapshots"),
    );

  const collect: Effect.Effect<void> = !snapshots ? Effect.void : Effect.gen(function*() {
    const there = new Set(yield* agents.listWorkspaces(mainNamespace));
    const kept = new Map<string, readonly string[]>();
    const unread = new Set<string>();
    for (const workspace of yield* agents.workspaces(mainNamespace)) {
      const of = { environment: mainNamespace, workspace };
      if (there.has(workspace)) {
        // What its record names kept, whatever the bucket says is current. One that cannot be read leaves all of its snapshots be.
        const released = yield* agents.released(of).pipe(Effect.result);
        if (released._tag === "Failure") {
          yield* Effect.logWarning(`did not collect the snapshots of ${mainNamespace}/${workspace}, as what it was released into could not be read: ${released.failure.message}`);
          unread.add(workspace);
          continue;
        }
        kept.set(workspace, yield* agents.collect(of, released.success?.manifest.layers.map(({ digest }) => digest) ?? []));
        continue;
      }
      yield* agents.forget(of);
      yield* Effect.logInfo(`forgot the snapshots of ${mainNamespace}/${workspace}, which is gone`);
    }
    for (const node of yield* agents.nodes) {
      for (const held of (yield* agents.holdings(node)).cached.filter((cached) => cached.environment === mainNamespace)) {
        if (unread.has(held.workspace)) continue;
        const keep = kept.get(held.workspace) ?? [];
        if (held.images.some((digest) => !keep.includes(digest))) yield* agents.discard(node, { environment: mainNamespace, workspace: held.workspace }, keep);
      }
    }
  }).pipe(
    Effect.catch((error) => Effect.logWarning(`could not collect main's snapshots: ${error.message}`)),
    withLogScope("snapshots"),
  );

  const releasesNamed: Effect.Effect<ReadonlyMap<string, readonly string[]>, NodeAgentError | KubeApiError> = Effect.gen(function*() {
    const refs = (yield* Effect.forEach(yield* agents.listEnvironments, (environment) =>
      Effect.map(agents.listWorkspaces(environment), (workspaces) => workspaces.map((workspace) => ({ environment, workspace }))), { concurrency: READS_AT_ONCE })).flat();
    const named = yield* Effect.forEach(refs, (of) =>
      Effect.map(Effect.all([agents.current(of), agents.released(of)], { concurrency: 2 }), (saved) =>
        saved.flatMap((each) => (each ? [{ release: each.release, snapshot: `${of.environment}/${of.workspace}/${each.snapshot}` }] : []))), { concurrency: READS_AT_ONCE });
    const releases = new Map<string, string[]>();
    for (const { release, snapshot } of named.flat()) {
      const of = releases.get(release) ?? [];
      if (!of.includes(snapshot)) releases.set(release, [...of, snapshot]);
    }
    return releases;
  });

  return { save, adopt, abortRelease, saveStopping, endUnsaveable, goOnWithStop, keepLive, durableNow, liveSnapshotOf, releasedUnsaved, forgetLive, restoring, spendRestored, forget: forgetDeleted, copy, collect, releasesNamed };
});
