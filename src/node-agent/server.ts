/**
 * The node agent's API, which the sandbox gateway calls on the agent's pod's address, with
 * the token both are given (`Authorization: Bearer <token>`): every request but `GET /healthz`
 * without it is answered 401. It speaks JSON; a refusal or a failure is
 * `{ "error": "<why>" }` with its status, 400 for a request that is not one, 404 for a
 * route there is not. A 503 says, by its Retry-After, when to ask again (RETRY_AFTER_S):
 * what it refuses so is of a moment, as workspace storage's mount is handed over to its
 * successor, or has not loaded a workspace's quota yet.
 *
 * - `POST /checkpoints`, `{ environment, workspace, namespace, pod, containerId, hook,
 *   podTemplate, live? }`: starts checkpointing the sandbox of the container
 *   `containerId` (containerd's id) of the pod `namespace`/`pod`, under the gVisor release
 *   that runs it, running `hook` (its arguments, none holding whitespace) in it first, which
 *   ends the sandbox, and making it the workspace's snapshot, recording `podTemplate`
 *   (202), unless one of the workspace's runs, which goes on. With `live`, `{ stateDir }`,
 *   bayma's state directory in the container, it is saved live, running on; its manifest
 *   records what bayma's hook said the save caught, and a restore from it resumes only
 *   while bayma's state generation is that one.
 * - `GET /checkpoints/<environment>/<workspace>`: how its last checkpoint stands (200), answered as it
 *   ends, or OPERATION_ANSWER_MS after it was asked where it runs on:
 *   `{ state: "running" }`; `{ state: "done", value }`, `value` the snapshot's manifest; or
 *   `{ state: "failed", status, error }`, `status` 500, whose error says why, and that the
 *   workspace's snapshot before it is kept; 410 where its
 *   sandbox can be saved no more, its restore having failed to read some of its pages, as
 *   every checkpoint of it after will; 425 where a live one was not taken, its restore from the
 *   bucket reading the sandbox still, which changes nothing of it. 404 when it has none the agent keeps (./operations.ts).
 * - `POST /prepare`, `{ environment, workspace, manifest, gofer? }`: starts preparing the
 *   workspace's snapshot of `manifest`, its current one as alasio read it, for a restore on
 *   this node, from this node's cache, or else from the bucket, which the restore reads as it
 *   goes, unless a prepare of it runs, which goes on: answered how it ended where it has within
 *   PREPARE_ANSWER_MS, as `GET /prepare/...` answers it (200), or that it runs (202); `gofer`,
 *   `{ transport: "socket" | "tcp", pagesRetry }`, says how its checkpoint gofer reads the
 *   bucket through the agent (./agent.ts PrepareRequest), over TCP unless given.
 * - `GET /prepare/<environment>/<workspace>`: how its last prepare stands, as a
 *   checkpoint's does, `value` `{ manifest, imagePath, source }`, `source` "cache" or
 *   "bucket"; `status` 409 when this node cannot restore it (its
 *   release is not installed here, or this node's CPU lacks a feature it was saved with, or
 *   its runsc does not restore it, as `runsc image verify --host` says), 422 when its image is
 *   not what its manifest says, 502 when the bucket failed or cannot be told from the node,
 *   503 when it would be read from the bucket and the agent is stopping (its node's next
 *   agent prepares it).
 * - `POST /copies`, `{ from: { environment, workspace }, to: { environment, workspace } }`:
 *   makes the current snapshot of `from` that of `to` too, copied in the bucket, as a
 *   session forked from another restores what the other was: `to`'s manifest (200). 404
 *   when `from` has none; 502 when the bucket failed, which leaves `to` without a snapshot.
 * - `POST /resume`, `{ environment, workspace, namespace, pod, policies, snapshot, port }`:
 *   resumes the workspace's sandbox, restored paused from `snapshot` in the pod
 *   `namespace`/`pod` on this node, asked as the pod is made: once the pod runs each of its
 *   containers, as the API server says it, and the pod's network policies, `policies`, are in
 *   force here for each of its addresses (./kube-router.ts), the connections tracked from them
 *   forgotten, then each of its containers resumed; answered once the pod accepts connections
 *   on `port`, its bayma's, from the node, as kubelet's readiness probe would find it ready
 *   (204). 504 when the pod did not run within the agent's wait, or went, or its policies
 *   were not in force within it, saying for which address what was missing, its sandbox left
 *   paused; 503 when the API server could not be asked of the pod, its sandbox left paused;
 *   410 when it was restored from a snapshot taken live that holds the session no more,
 *   bayma's state generation having moved on since, or that cannot be told, or from one whose
 *   manifest no node or bucket holds, its sandbox left paused; 502 when the bucket failed to
 *   give that manifest, its sandbox left paused; 500 when a command failed, or the pod did not
 *   accept connections once resumed.
 * - `POST /abandon`, `{ environment, workspace, namespace, pod, uid }`: abandons the
 *   workspace's restore into the pod `namespace`/`pod` of the uid `uid` on this node, which
 *   alasio refused before it resumed its sandbox: kills through runsc each of the pod's
 *   containers runsc holds paused, then each process runsc runs for the pod's containers, their
 *   sandbox and gofers among them, that is still the one it found, so that the pod's teardown
 *   waits on none of them (./agent.ts): `{ killed: [{ containerId, pid }] }`, the processes
 *   (200). 500 when runsc's containers, or the node's processes, could not be read, or one not
 *   killed.
 * - `POST /standby/restore`, `{ environment, workspace, namespace, pod, imagePath }`: restores
 *   the workspace's image, `imagePath`, as this node's agent prepared it, into the standby pod
 *   `namespace`/`pod` on this node, paused, asking each of its shims in turn (./standby.ts):
 *   `{ containers, milliseconds }`, its containers and how long each took (200). 403 where
 *   `imagePath` is not a path of the workspace's own images in the snapshot cache
 *   (`<cache>/<environment>/<workspace>/<snapshot>`), whether or not an image is there; 409 where the standby
 *   takes no restore, as no shim of it listens or its shim took one already, nothing of it run;
 *   500 where its restore failed, which ends its sandbox.
 * - `GET /snapshots/<environment>/<workspace>`: the manifest of its current snapshot (200),
 *   or 404.
 * - `DELETE /snapshots/<environment>/<workspace>`: forgets its snapshots, in the bucket and
 *   in this node's cache (204).
 * - `DELETE /snapshots/<environment>/<workspace>/current?snapshot=<snapshot>`: makes its
 *   current snapshot current no more, if it is `snapshot` still, one its sandbox was
 *   restored from, or one taken live whose exec has ended, its images kept as the layers
 *   of its next (204).
 * - `POST /collect`, `{ environment, workspace, keep? }`: collects what of the workspace's in the
 *   bucket no snapshot needs any more, but the images `keep`, by their digests: `{ kept }`, the digests of the images it keeps (200).
 * - `GET /snapshots/<environment>`: `{ workspaces }`, those the bucket holds anything of.
 * - `DELETE /cache/<environment>/<workspace>?keep=<digest>,...`: removes from this node's
 *   cache the workspace's images but those kept, unless a restore may still be reading
 *   them: `{ discarded }`, whether it did (200).
 * - `GET /holdings`: `{ node, releases: [{ release, cpuFeatures }], cached: [{ environment,
 *   workspace, images, bytes, usedAt }] }`: this node's gVisor releases, with the CPU
 *   features each sees on it, and the workspaces whose images its cache holds, by digest,
 *   tagged (its ETag, ./agent.ts holdingsTag) (200). Asked `If-None-Match` a tag, it answers
 *   once what the node holds is other than what the tag names, as its cache changes, or at
 *   once where it is; 304 where it is not within HOLDINGS_WAIT_MS; 503 as the agent stops,
 *   which alasio asks again of the agent after it: what alasio keeps of each node's holdings
 *   follows the node's so.
 * - `POST /workspaces`, `{ environment, workspace, quotaBytes }`: makes the workspace, its
 *   directory and its quota (./workspaces.ts) (204); again, sets its quota anew.
 * - `POST /workspaces/clones`, `{ from, to, quotaBytes }`: makes the workspace `to`, of any
 *   environment, a clone of `from`, its quota its own (204); 404 where `from` is not there,
 *   409 where `to` is.
 * - `DELETE /workspaces/<environment>/<workspace>`: deletes the workspace, its quota with it
 *   (204), as it does one that is not there.
 * - `GET /workspaces`: `{ environments }`, the names of the environments any workspace is of.
 * - `GET /workspaces/<environment>`: `{ workspaces }`, the names of the environment's workspaces.
 * - `GET /workspaces/<environment>/<workspace>/released`: `{ snapshot, release, manifest }`, the
 *   snapshot it was last released into and the manifest a restore of it restores, as its records
 *   beside its files say (./workspaces.ts) (200); 404 where none is recorded.
 * - `PUT /workspaces/<environment>/<workspace>/released`, `{ snapshot, release, manifest }`:
 *   records the snapshot it is released into (204); 400 where the manifest is another
 *   workspace's, 404 where there is no such workspace.
 * - `DELETE /workspaces/<environment>/<workspace>/released`: records none (204).
 * - `GET /workspaces/<environment>/<workspace>/quota`: `{ capacityBytes, usedBytes }`, its
 *   quota and what it holds (200); 404 where it has none.
 * - `POST /attach`, `{ environment, workspace, pod, token, env, made? }`: attaches the workspace's
 *   files into the directory of the sandbox pool pod `pod` on this node, of the environment's
 *   namespace, its binding's `token`
 *   and the variables its bayma runs with, `env`, beside them (./workspaces.ts) (204), the
 *   directory kubelet made, or, `made`, one made now for a restore's pod yet to be made; 409 when
 *   the pod's directory holds a mount, or, `made`, is there already, 404 when there is no such
 *   workspace.
 * - `POST /bindings`, `{ namespace, pod, uid, gid, binding }`: gives the free pod `pod` of a
 *   harness pool on this node, of `namespace`, its `binding`, the text of the file its host
 *   serves once it is there, its user's and group's (./workspaces.ts bindFree) (204); 404 where
 *   kubelet made it no directory, 409 where it has a binding already, or a mount.
 * - `GET /attachments`: `{ attachments: [{ namespace, pod, reachable, restarted? }] }`, the pods of this node a
 *   workspace is attached into, each by whether what is attached is reachable still, `restarted` where it is not as the
 *   node's mount started its mount process again since it was attached (./workspaces.ts).
 * - `GET /memory`: what the node's memory holds (./memory.ts NodeMemory): its sandboxes', by their
 *   pods' state, the agent's own, split, and the budget of what is held ahead (200); 501 where the
 *   agent reads none.
 * - `GET /memory/guard`: `{ sandboxes: [{ namespace, pod, limitBytes, endedBytes, at }] }`, what
 *   the guard of the node's memory did of its sandboxes of late: the limit in force it set, and
 *   what one it ended held (./guard.ts GuardRecord) (200).
 * - `POST /stop`, `{ namespace, pod, containerId, hook }`: has the bayma of the bound pod
 *   `namespace`/`pod` of a pool on this node, its container `containerId`, go on with the stop
 *   it holds, by `hook`, its `sandbox-hook stop`, run in it (./workspaces.ts) (204); 403 for a
 *   container that is not the bayma of a pool's pod here, 404 for one that runs not, 502 where
 *   the hook fails.
 * - `POST /sync`, `{ namespace, pod, containerId }`: has the sandbox of that bayma write what it
 *   holds of its files through to the node's mount, by `sync` run in it (./workspaces.ts)
 *   (204); refused as a stop is, 502 where it fails.
 * - `POST /detach`, `{ namespace, pod, containerIds }`: detaches what is attached into the directory of `namespace`/`pod`
 *   (204); 409 while any of `containerIds`, its sandbox's containers, runs.
 * - `GET /files/<environment>/<workspace>?path=<path>&max=<bytes>`: the workspace's file at
 *   `path`, `workspace/...` or `home/...`, its bytes (200); 403 where any part of its path is
 *   a symlink or it is no file, 404 where there is none, 413 where it is over `max` bytes.
 * - `PUT /files/<environment>/<workspace>?path=<path>`: writes the body, of MAX_WRITE_BYTES at
 *   most, as the workspace's file at `path`, its directories made (204); 403 where any part of
 *   its path is a symlink, 413 where the body is over MAX_WRITE_BYTES, 503 where the node's
 *   mount does not hold the workspace's quota yet.
 * - `POST /freeze`, `{ namespace, pod, lease? }`: freezes the sandbox of the pod `namespace`/`pod` on
 *   this node, each of its containers' tasks paused through containerd (./freeze.ts) (204), as one
 *   frozen already is left; 404 where no sandbox of it runs here, 409 where a container of it does
 *   not run, as one restored and not yet resumed, or its binding's Lease `lease`, `{ name, version }`,
 *   is at another version or says it runs; 502 where containerd failed, or the freeze was given
 *   up, every task it was to pause resumed; 501 where the agent freezes none, as where its
 *   installation freezes no session.
 * - `POST /thaw`, `{ namespace, pod }`: thaws it, each task the freeze paused resumed (204), as one
 *   not frozen is left; 502 where containerd failed. An agent that freezes none has nothing of its
 *   own frozen, so it answers 204, but where it resumes what an earlier agent froze (./freeze.ts
 *   makeFreezes resumes), which it thaws as asked.
 * - `POST /reclaim`, `{ namespace, pod }`: moves the memory of the sandbox it froze to its node's swap (./freeze.ts reclaim), answering what it
 *   came to, `{ outcome, requestedBytes, movedBytes }` (200); 409 where it is not frozen by it, reclaimed
 *   already, or the node is not one to reclaim to, nothing opened, saying why; 501 where the agent freezes none.
 * - `GET /healthz`: 200 once it serves.
 *
 * A manifest is ./agent.ts Manifest.
 *
 * An agent that stops serves on until no restore reads the bucket through it (./store-proxy.ts
 * drained), as a resumed sandbox reads the rest of its pages there, then lets the checkpoints
 * and prepares it runs end (./operations.ts). Its API interrupts the reads and waits under way
 * at once, a resume among them, whose runsc step, once begun, runs to its end (./agent.ts), and
 * lets each change under way, a copy or a clone among them, run to its end within its bound,
 * from its start, as the gateway waits for it (requestKind): one still under
 * way past its bound is said and left (../shared/http-serve.ts). A client that goes interrupts
 * its read or wait, and leaves its change to end.
 */
import { readdir } from "node:fs/promises";
import { createServer } from "node:http";

import type { V1Pod } from "@kubernetes/client-node";
import { Cause, Config, Deferred, Effect, Option, Redacted, Schedule, Schema, type Scope, Stream } from "effect";
import { type HttpServerError, HttpServerRequest, HttpServerResponse } from "effect/http";

import { type BindingLease, frozen as frozenLease } from "../binder/bindings.ts";
import { BINDING_LABEL, KEY_ANNOTATION } from "../binder/names.ts";
import { volumeIdOfKey } from "../sandbox/names.ts";
import { INITIAL_EVENTS_END, type KubeApiError, KubeClient } from "../kube/client.ts";
import { changes, HTTP_STOP_WAIT_MS, type RequestKind, serveBounded, WAITS } from "../shared/http-serve.ts";
import { withLogScope } from "../shared/log.ts";
import { BearerToken, sameToken } from "../shared/tokens.ts";
import {
  ABANDON_SCANS,
  AbandonRequest,
  type CheckpointFailed,
  CheckpointRequest,
  CopyRequest,
  type Holdings,
  holdingsTag,
  type LiveSaveDeferred,
  makeNodeAgent,
  type Manifest,
  type NodeAgent,
  type Prepared,
  type PrepareError,
  PrepareRequest,
  ResumeRequest,
  type SandboxUnsaveable,
  type ReleaseAborted,
  type SaveDeferred,
  WorkspaceRef,
  CollectRequest,
} from "./agent.ts";
import { keepAged } from "./ageing.ts";
import { convergeAttachments } from "./attachments.ts";
import { type CacheError, DIGEST, makeSnapshotCache } from "./cache.ts";
import { makeGoferReads } from "./gofer-reads.ts";
import { deletionBeganAt, evicting, FreezeRequest, type Freezes, makeFreezes, observeReclaims, openedUnits, SWEEP_MS as FREEZES_SWEEP_MS } from "./freeze.ts";
import { guardNodeMemory, GuardRecords, Restores } from "./guard.ts";
import { makeHostCommands } from "./host.ts";
import { COMMAND_TIMEOUT_MS, makeJuicefs } from "./juicefs.ts";
import { keepLanguages } from "./languages.ts";
import { FILE_TIMEOUT_MS, makeWorkspaces, QUOTA_HELD_WITHIN_MS, Released, STOP_TIMEOUT_MS, SYNC_TIMEOUT_MS, type Workspaces, WorkspaceRefused } from "./workspaces.ts";
import {
  ATTACH_ROOT,
  BACKGROUND_READ_SECONDS_VARIABLE,
  CONTAINERD,
  AGENT_KEEP_ALIVE_MS,
  CONTAINERD_SOCKET,
  frozenDir,
  NODE_AGENT_FREEZES_VARIABLE,
  NODE_AGENT_RECLAIMS_VARIABLE,
  DELTA_AFTER_COLD_RESTORE_VARIABLE,
  GVISOR_RELEASES,
  HOLDINGS_WAIT_MS,
  LOADING_SAVE_TEST_TIMINGS_VARIABLE,
  LOADING_STALL_SECONDS_VARIABLE,
  META_URL_VARIABLE,
  NODE_AGENT_PORT,
  NODE_AGENT_TOKEN_VARIABLE,
  ONE_PASS_SAVES_VARIABLE,
  OPERATION_LIMIT_SECONDS,
  POD_IP_VARIABLE,
  RUNSC_ROOT,
  GVISOR_RELEASE_VARIABLE,
  RESTORES_BY_URL_SINCE_VARIABLE,
  RESTORES_FROM_BUCKET_SINCE_VARIABLE,
  SAVES_SUMMARY_SINCE_VARIABLE,
  STORE_FROM_NODES_POLICY_VARIABLE,
  RESTORES_WITH_ETAGS_SINCE_VARIABLE,
  RESTORES_WITH_PAGES_CACHE_SINCE_VARIABLE,
  HOOKS_OVER_SOCKET_SINCE_VARIABLE,
  SAVES_SYNC_SINCE_VARIABLE,
  COPIES_ON_WRITE_SINCE_VARIABLE,
  SAVES_WITH_LOAD_WAIT_SINCE_VARIABLE,
  SNAPSHOT_CACHE_BYTES_VARIABLE,
  SWAPLESS_NAMESPACES_VARIABLE,
  LANGUAGES_KEPT_VARIABLE,
  LANGUAGES_UNUSED_SECONDS_VARIABLE,
  languagesFile,
  languagesKeptOf,
  SNAPSHOT_CACHE_DIR,
  STORE_PROXY_PORT,
  NODE_AGENT_RUN_DIR,
  NODE_AGENT_RUN_DIR_VARIABLE,
  goferReadsFile,
  goferUrlsDir,
  storeSocket,
  storeTokensFile,
  WORKSPACES_ROOT,
} from "./names.ts";
import { type Failure, makeOperations, type Operations } from "./operations.ts";
import { KILL_TIMEOUT_MS, makeRunsc } from "./runsc.ts";
import { nodeAdmitted } from "./store-admission.ts";
import { makeStoreUrls } from "./store-urls.ts";
import { makeS3Bucket, RESEND_WITHIN_MS, type S3Error, type StoreUnconditional } from "./s3.ts";
import { makeStandbyRestores, StandbyRestoreRequest, type StandbyRestores } from "./standby.ts";
import { makeStoreProxy, type StoreProxyError } from "./store-proxy.ts";
import { type NodeMemory, nodeMemory, observeNodeMemory } from "./memory.ts";
import { observeStorageUsage } from "./storage-usage.ts";
import { makeSwapless } from "./swap.ts";

/** What serveNodeAgent is given: where it listens, the token it takes, and the agent and workspaces it serves. */
export interface NodeAgentServerOptions {
  readonly port: number;
  readonly host?: string;
  readonly token: string;
  readonly agent: NodeAgent;
  readonly workspaces: Workspaces;
  /** The restores into standby pods on the node, whose shims listen in STANDBY_SOCKETS, as root, unless given. */
  readonly standbys?: StandbyRestores;
  /** What the node's memory holds (./memory.ts nodeMemory), as `GET /memory` answers it; none unless given. */
  readonly memory?: Effect.Effect<NodeMemory>;
  /** What the guard of the node's memory did of its sandboxes (./guard.ts GuardRecords), as `GET /memory/guard` answers it; none unless given. */
  readonly guard?: GuardRecords;
  /** The freezes of the node's sandboxes (./freeze.ts), as `POST /freeze` and `POST /thaw` ask them; none unless given. */
  readonly freezes?: Freezes;
  /** How long a request asking how a checkpoint or a prepare stands waits for it to end: OPERATION_ANSWER_MS, but for tests. */
  readonly answerWithinMs?: number;
  /** How long the API's stop waits for the requests under way to end once interrupted: HTTP_STOP_WAIT_MS, but for tests. */
  readonly stopWaitMs?: number;
}

/** The most a file written into a workspace may be: a received file's, Telegram's largest a bot gets, with room. */
export const MAX_WRITE_BYTES = 64 * 1024 ** 2;
/** The most a free pod's binding may be: a conversation's id and a token, with room. */
const MAX_BINDING_BYTES = 16 * 1024;

/** What `POST /workspaces` is given. */
const CreateRequest = Schema.Struct({ ...WorkspaceRef.fields, quotaBytes: Schema.Number });
/** What `POST /workspaces/clones` is given. */
const CloneRequest = Schema.Struct({ from: WorkspaceRef, to: WorkspaceRef, quotaBytes: Schema.Number });

/** What `POST /attach` is given. */
const AttachRequest = Schema.Struct({ ...WorkspaceRef.fields, pod: Schema.NonEmptyString, token: Schema.NonEmptyString, env: Schema.Record(Schema.String, Schema.String), made: Schema.optional(Schema.Boolean) });
/** What `POST /bindings` is given: a binding's text of MAX_BINDING_BYTES at most. */
const BindingRequest = Schema.Struct({
  namespace: Schema.NonEmptyString,
  pod: Schema.NonEmptyString,
  uid: Schema.Number,
  gid: Schema.Number,
  binding: Schema.NonEmptyString.check(Schema.isMaxLength(MAX_BINDING_BYTES)),
});
/** What `POST /detach` is given. */
const DetachRequest = Schema.Struct({ namespace: Schema.NonEmptyString, pod: Schema.NonEmptyString, containerIds: Schema.Array(Schema.NonEmptyString) });
/** What `POST /sync` is given. */
const SyncRequest = Schema.Struct({ namespace: Schema.NonEmptyString, pod: Schema.NonEmptyString, containerId: Schema.NonEmptyString });
/** A bind's ask that the release under way of a pod's container be aborted (NodeAgent abortRelease). */
const AbortReleaseRequest = Schema.Struct({ namespace: Schema.NonEmptyString, pod: Schema.NonEmptyString, containerId: Schema.NonEmptyString });
/** What `POST /stop` is given. */
const StopRequest = Schema.Struct({ namespace: Schema.NonEmptyString, pod: Schema.NonEmptyString, containerId: Schema.NonEmptyString, hook: Schema.Array(Schema.String.check(Schema.isPattern(/^\S+$/u))).check(Schema.isMinLength(1)) });

/** The least a test's look interval may be (LOADING_SAVE_TEST_TIMINGS_VARIABLE pollMs): one look of the proxy's restores every 100 ms at the most. */
const LOADING_POLL_LEAST_MS = 100;
/**
 * What LOADING_SAVE_TEST_TIMINGS_VARIABLE gives, for a test alone: a release's save's floor, stall
 * window, look's interval and latest, whole ms each, the look's LOADING_POLL_LEAST_MS at least; and
 * the load wait runsc is given, in whole seconds (SAVE_LOAD_WAIT_SECONDS otherwise).
 */
const LoadingSaveTestTimings = Schema.fromJsonString(Schema.Struct({
  floorMs: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be 1 ms or more" }))),
  stallMs: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be 1 ms or more" }))),
  pollMs: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(LOADING_POLL_LEAST_MS, { message: `must be ${LOADING_POLL_LEAST_MS} ms or more` }))),
  latestMs: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be 1 ms or more" }))),
  loadWaitSeconds: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be 1 s or more" }))),
}));

/** The status each failure of the agent's is answered with; any other is 500. */
const STATUS: Readonly<Record<string, number>> = {
  NoSnapshot: 404,
  Unrestorable: 409,
  ContainerElsewhere: 409,
  SnapshotCorrupt: 422,
  S3Error: 502,
  AgentStopping: 503,
  NodeNotAdmitted: 503,
  SnapshotOutlived: 410,
  PoliciesNotInForce: 504,
  PodNotRunning: 504,
  KubeApiError: 503,
  SandboxUnsaveable: 410,
  LiveSaveDeferred: 425,
  SaveDeferred: 503,
  // A release a bind of its session aborted: its sandbox runs on (../gateway/snapshots.ts ABORTED_STATUS).
  ReleaseAborted: 424,
  JuicefsError: 503,
  StandbyImageRefused: 403,
  StandbyUnavailable: 409,
  NoSandbox: 404,
  NotFreezable: 409,
  NotReclaimable: 409,
  ContainerdError: 502,
};

const SNAPSHOT = /^\/snapshots\/([^/]+)\/([^/]+)$/u;
const SPENT = /^\/snapshots\/([^/]+)\/([^/]+)\/current\?snapshot=([^&]+)$/u;
const CHECKPOINT = /^\/checkpoints\/([^/]+)\/([^/]+)$/u;
const PREPARE = /^\/prepare\/([^/]+)\/([^/]+)$/u;
const ENVIRONMENT = /^\/snapshots\/([^/]+)$/u;
const CACHED = /^\/cache\/([^/]+)\/([^/?]+)(?:\?keep=([^&]*))?$/u;
const FILES = /^\/files\/([^/]+)\/([^/?]+)\?(.*)$/u;
const QUOTA = /^\/workspaces\/([^/]+)\/([^/]+)\/quota$/u;
const RELEASED = /^\/workspaces\/([^/]+)\/([^/]+)\/released$/u;
const WORKSPACE = /^\/workspaces\/([^/]+)\/([^/]+)$/u;
const WORKSPACES = /^\/workspaces\/([^/]+)$/u;

/**
 * How long a prepare's request waits for it to end before it is answered that it runs: one from
 * the node's cache ends in tens of milliseconds, and one from the bucket within some hundreds, as
 * it looks at its images there, which a restore waits on.
 */
const PREPARE_ANSWER_MS = 2_000;

/**
 * How long a request asking how a checkpoint or a prepare stands waits for it to end before it is answered that it runs: so
 * its caller learns it ended as it does, not at its next ask, half a second later at most, as a release waits on its save;
 * well within its caller's call (../sandbox/node-agents.ts SHORT_CALL).
 */
const OPERATION_ANSWER_MS = 10_000;

/** How long a 503 asks its caller to wait before it asks again, in seconds. */
const RETRY_AFTER_S = 2;

const answer = (status: number, body: unknown): HttpServerResponse.HttpServerResponse =>
  HttpServerResponse.jsonUnsafe(body, { status, ...(status === 503 ? { headers: { "retry-after": String(RETRY_AFTER_S) } } : {}) });

/** The key of a workspace's operations. */
const keyOf = ({ environment, workspace }: WorkspaceRef): string => `${environment}/${workspace}`;

/** How an operation that failed by `cause` is answered: as a request that failed so would be. */
const failureOf = (cause: Cause.Cause<{ readonly _tag: string; readonly message: string }>): Failure => {
  const error = Cause.findErrorOption(cause);
  return Option.isSome(error) ? { status: STATUS[error.value._tag] ?? 500, error: error.value.message } : { status: 500, error: Cause.pretty(cause) };
};

/** `operation`, a failure of the agent's own logged, as a request that failed so is answered. */
const logged = <A, E extends { readonly _tag: string; readonly message: string }>(operation: Effect.Effect<A, E>): Effect.Effect<A, E> =>
  operation.pipe(Effect.tapCause((cause) => {
    if (Cause.hasInterruptsOnly(cause)) return Effect.void;
    const { status, error } = failureOf(cause);
    return status >= 500 ? Effect.logWarning(error) : Effect.void;
  }));

/** A request that is not one: why, answered 400. */
class BadRequest extends Schema.TaggedError<BadRequest>()("BadRequest", { message: Schema.String }) {}

/** The request's body, as `schema` decodes it from JSON. */
const body = <A>(schema: Schema.ConstraintDecoder<A, never>): Effect.Effect<A, BadRequest, HttpServerRequest.HttpServerRequest> =>
  HttpServerRequest.schemaBodyJson(schema).pipe(
    Effect.mapError((error) => new BadRequest({ message: error._tag === "SchemaError" ? error.message : "the body is not JSON" })),
  );

/** The workspace a path names. */
const workspaceOf = ([, environment = "", workspace = ""]: RegExpExecArray): Effect.Effect<WorkspaceRef, BadRequest> =>
  Schema.decodeUnknownEffect(WorkspaceRef)({ environment: decodeURIComponent(environment), workspace: decodeURIComponent(workspace) }).pipe(
    Effect.mapError((error) => new BadRequest({ message: error.message })),
  );

/** What a change takes besides its slowest step: its lookups on the node, its file system's and runsc's. */
const LOOKUPS_MS = 15_000;

/**
 * The most each change asked of the API takes, from its start, its slowest step's own bound
 * with its lookups, which its stop waits for (../shared/http-serve.ts): the agent's grace,
 * past OPERATION_LIMIT_SECONDS, holds the longest.
 */
export const CHANGE_BOUNDS = {
  /** A copy, a collection, a clone (its quota's repairs cut to fit, ./workspaces.ts CLONE_WITHIN_MS) or a standby's restore: as long as an operation may, as the gateway waits for it. */
  operation: OPERATION_LIMIT_SECONDS * 1000,
  /** `POST /sync`: runsc's exec of `sync` (SYNC_TIMEOUT_MS), under the 90 s the gateway waits. */
  sync: SYNC_TIMEOUT_MS + LOOKUPS_MS,
  /** `POST /stop`: runsc's exec of bayma's hook (STOP_TIMEOUT_MS). */
  stop: STOP_TIMEOUT_MS + LOOKUPS_MS,
  /** `POST /workspaces`, `DELETE /workspaces/...`: JuiceFS's quota set or delete (COMMAND_TIMEOUT_MS). */
  quota: COMMAND_TIMEOUT_MS + LOOKUPS_MS,
  /** `POST /attach`: a wait for its quota's hold (QUOTA_HELD_WITHIN_MS), then its mount and its files. */
  attach: QUOTA_HELD_WITHIN_MS + FILE_TIMEOUT_MS + LOOKUPS_MS,
  /** `PUT /files/...`, `PUT|DELETE .../released`, `POST /bindings`: a wait for its quota's hold, then a file's write (FILE_TIMEOUT_MS). */
  file: QUOTA_HELD_WITHIN_MS + FILE_TIMEOUT_MS,
  /** `POST /detach`: its unmounts and the removal of its directory, as JuiceFS's commands are bounded. */
  detach: COMMAND_TIMEOUT_MS + LOOKUPS_MS,
  /** `DELETE /snapshots/...`: the bucket's deletes and writes, each sent again for RESEND_WITHIN_MS at most. */
  bucket: RESEND_WITHIN_MS + LOOKUPS_MS,
  /** `POST /abandon`: ABANDON_SCANS scans, each of runsc's kills (KILL_TIMEOUT_MS). */
  abandon: ABANDON_SCANS * KILL_TIMEOUT_MS + LOOKUPS_MS,
  /** `DELETE /cache/...`: the node's cache's own files. */
  cache: LOOKUPS_MS,
  /** `POST /reclaim`: a frozen sandbox's memory, moved to its node's swap a chunk at a time. */
  reclaim: OPERATION_LIMIT_SECONDS * 1000,
} as const;

/**
 * What a request of the API is (../shared/http-serve.ts): its reads, its waits for how an
 * operation stands, the calls that start an operation and wait for it (whose work runs in the
 * agent's scope, not the request's), and a resume, which waits for its pod (its runsc's resume
 * running to its end within it, ./agent.ts), can be interrupted; every other changes something
 * on the node, and runs to its end within its bound (CHANGE_BOUNDS).
 */
export const requestKind = (method: string, url: string): RequestKind => {
  if (method === "GET") return WAITS;
  if (method === "POST" && (url === "/resume" || url === "/prepare" || url === "/checkpoints")) return WAITS;
  if (method === "POST" && ["/copies", "/collect", "/standby/restore", "/workspaces/clones"].includes(url)) return changes(CHANGE_BOUNDS.operation);
  if (method === "POST" && url === "/sync") return changes(CHANGE_BOUNDS.sync);
  if (method === "POST" && url === "/stop") return changes(CHANGE_BOUNDS.stop);
  if (method === "POST" && url === "/releases/abort") return changes(CHANGE_BOUNDS.stop);
  if (method === "POST" && url === "/workspaces") return changes(CHANGE_BOUNDS.quota);
  if (method === "DELETE" && WORKSPACE.test(url)) return changes(CHANGE_BOUNDS.quota);
  if (method === "POST" && url === "/attach") return changes(CHANGE_BOUNDS.attach);
  if (method === "POST" && url === "/detach") return changes(CHANGE_BOUNDS.detach);
  if (method === "POST" && url === "/abandon") return changes(CHANGE_BOUNDS.abandon);
  if (method === "POST" && url === "/reclaim") return changes(CHANGE_BOUNDS.reclaim);
  if (method === "DELETE" && (SNAPSHOT.test(url) || SPENT.test(url))) return changes(CHANGE_BOUNDS.bucket);
  if (method === "DELETE" && CACHED.test(url)) return changes(CHANGE_BOUNDS.cache);
  // A file's write, a release's record, a binding: a file each, and any other, as long.
  return changes(CHANGE_BOUNDS.file);
};

/** Serves the agent's API, as the module says, until the scope closes: the port it listens on, once it does. */
export const serveNodeAgent = Effect.fnUntraced(function*({
  port,
  host = "0.0.0.0",
  token,
  agent,
  workspaces,
  standbys = makeStandbyRestores(),
  memory,
  guard,
  freezes,
  answerWithinMs = OPERATION_ANSWER_MS,
  stopWaitMs = HTTP_STOP_WAIT_MS,
}: NodeAgentServerOptions): Effect.fn.Return<{ readonly port: number }, HttpServerError.ServeError, Scope.Scope> {
  const scope = yield* Effect.scope;
  const checkpoints = yield* makeOperations<Manifest, CheckpointFailed | SandboxUnsaveable | LiveSaveDeferred | SaveDeferred | ReleaseAborted>(scope, failureOf);
  const prepares = yield* makeOperations<Prepared, PrepareError>(scope, failureOf);
  const started = answer(202, { state: "running" });
  /** Done as the agent's API stops, before it waits for the requests under way to end: those held for a change (`GET /holdings`) are refused at once. */
  const stopping = yield* Deferred.make<void>();
  /**
   * How the operation of `operations` for the workspace a path names stands, once it has ended, or OPERATION_ANSWER_MS after it
   * was asked where it runs on (answerWithinMs), or as it stands as the agent's API stops.
   */
  const outcome = <A, E>(operations: Operations<A, E>, path: RegExpExecArray) =>
    workspaceOf(path).pipe(
      Effect.flatMap((workspace) =>
        operations.outcomeWithin(keyOf(workspace), answerWithinMs).pipe(
          Effect.raceFirst(Deferred.await(stopping).pipe(Effect.andThen(operations.outcome(keyOf(workspace))))),
        )
      ),
      Effect.map((found) => (found === null ? answer(404, { error: "the agent keeps no such operation of the workspace's" }) : answer(200, found))),
    );

  const route = (request: HttpServerRequest.HttpServerRequest) => {
    const { method, url } = request;
    const snapshot = SNAPSHOT.exec(url);
    const checkpoint = CHECKPOINT.exec(url);
    const prepare = PREPARE.exec(url);
    if (method === "POST" && url === "/checkpoints") {
      return body(CheckpointRequest).pipe(Effect.flatMap((asked) => checkpoints.start(keyOf(asked), logged(agent.checkpoint(asked)))), Effect.as(started));
    }
    if (method === "GET" && checkpoint) return outcome(checkpoints, checkpoint);
    if (method === "POST" && url === "/prepare") {
      return body(PrepareRequest).pipe(
        Effect.flatMap((asked) => prepares.start(keyOf(asked), logged(agent.prepare(asked))).pipe(Effect.andThen(prepares.outcomeWithin(keyOf(asked), PREPARE_ANSWER_MS)))),
        // Answered as it ended, where it has; that it runs, otherwise, to be asked how it stands.
        Effect.map((found) => (found === null || found.state === "running" ? started : answer(200, found))),
      );
    }
    if (method === "GET" && prepare) return outcome(prepares, prepare);
    if (method === "POST" && url === "/copies") {
      return body(CopyRequest).pipe(Effect.flatMap(({ from, to }) => agent.copy(from, to)), Effect.map((manifest) => answer(200, manifest)));
    }
    if (method === "POST" && url === "/resume") {
      return body(ResumeRequest).pipe(Effect.flatMap(agent.resume), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "POST" && url === "/standby/restore") {
      return body(StandbyRestoreRequest).pipe(Effect.flatMap(standbys.restore), Effect.map((restored) => answer(200, restored)));
    }
    if (method === "POST" && url === "/abandon") {
      return body(AbandonRequest).pipe(Effect.flatMap(agent.abandon), Effect.map((killed) => answer(200, { killed })));
    }
    if (method === "GET" && snapshot) {
      return workspaceOf(snapshot).pipe(
        Effect.flatMap(agent.current),
        Effect.map((manifest) => (manifest === null ? answer(404, { error: "the workspace has no snapshot" }) : answer(200, manifest))),
      );
    }
    if (method === "DELETE" && snapshot) return workspaceOf(snapshot).pipe(Effect.flatMap(agent.forget), Effect.as(HttpServerResponse.empty({ status: 204 })));
    const spent = SPENT.exec(url);
    if (method === "DELETE" && spent) {
      return workspaceOf(spent).pipe(
        Effect.flatMap((ref) => agent.spend(ref, decodeURIComponent(spent[3] ?? ""))),
        Effect.as(HttpServerResponse.empty({ status: 204 })),
      );
    }
    if (method === "POST" && url === "/collect") {
      return body(CollectRequest).pipe(Effect.flatMap(({ keep, ...ref }) => agent.collect(ref, keep)), Effect.map((kept) => answer(200, { kept })));
    }
    if (method === "GET" && url === "/holdings") {
      const tagged = (holdings: Holdings) => HttpServerResponse.jsonUnsafe(holdings, { status: 200, headers: { etag: `"${holdingsTag(holdings)}"` } });
      // As of what the caller has, where it says it, once that is no more, or at once.
      const seen = /^"([0-9a-f]{64})"$/u.exec(request.headers["if-none-match"] ?? "")?.[1];
      if (seen === undefined) return Effect.map(agent.holdings, tagged);
      // As the agent stops, refused, as every one asked after would be at once: the caller's watch ends, to ask the agent after it.
      return agent.holdingsAfter(seen, HOLDINGS_WAIT_MS).pipe(
        Effect.map((holdings) => (holdings === null ? HttpServerResponse.empty({ status: 304, headers: { etag: `"${seen}"` } }) : tagged(holdings))),
        Effect.raceFirst(Effect.as(Deferred.await(stopping), answer(503, { error: "the node agent is stopping: what its node holds is told by the agent after it" }))),
      );
    }
    const environment = ENVIRONMENT.exec(url);
    if (method === "GET" && environment) {
      return Schema.decodeUnknownEffect(WorkspaceRef.fields.environment)(decodeURIComponent(environment[1] ?? "")).pipe(
        Effect.mapError((error) => new BadRequest({ message: error.message })),
        Effect.flatMap(agent.workspaces),
        Effect.map((workspaces) => answer(200, { workspaces })),
      );
    }
    const cached = CACHED.exec(url);
    if (method === "DELETE" && cached) {
      const keep = decodeURIComponent(cached[3] ?? "").split(",").filter(Boolean);
      const other = keep.find((digest) => !DIGEST.test(digest));
      if (other !== undefined) return Effect.fail(new BadRequest({ message: `${other} is no image's digest` }));
      return workspaceOf(cached).pipe(
        Effect.flatMap((ref) => agent.discard(ref, keep)),
        Effect.map((discarded) => answer(200, { discarded })),
      );
    }
    if (method === "POST" && url === "/workspaces") {
      return body(CreateRequest).pipe(Effect.flatMap(({ quotaBytes, ...ref }) => workspaces.create(ref, quotaBytes)), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "POST" && url === "/workspaces/clones") {
      return body(CloneRequest).pipe(Effect.flatMap(({ from, to, quotaBytes }) => workspaces.clone(from, to, quotaBytes)), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "GET" && url === "/workspaces") return workspaces.environments.pipe(Effect.map((environments) => answer(200, { environments })));
    const listed = WORKSPACES.exec(url);
    if (method === "GET" && listed) {
      return workspaces.list(decodeURIComponent(listed[1] ?? "")).pipe(Effect.map((names) => answer(200, { workspaces: names })));
    }
    const workspace = WORKSPACE.exec(url);
    if (method === "DELETE" && workspace) return workspaceOf(workspace).pipe(Effect.flatMap(workspaces.remove), Effect.as(HttpServerResponse.empty({ status: 204 })));
    const quota = QUOTA.exec(url);
    if (method === "GET" && quota) {
      return workspaceOf(quota).pipe(
        Effect.flatMap(workspaces.quota),
        Effect.map((held) => (held === null ? answer(404, { error: "the workspace has no quota" }) : answer(200, held))),
      );
    }
    const released = RELEASED.exec(url);
    if (released && (method === "GET" || method === "PUT" || method === "DELETE")) {
      return workspaceOf(released).pipe(
        Effect.flatMap((ref) =>
          method === "GET"
            ? Effect.map(workspaces.released(ref), (record) => (record === null ? answer(404, { error: "the workspace records no release" }) : answer(200, record)))
            : Effect.flatMap(method === "PUT" ? body(Released) : Effect.succeed(null), (record) => workspaces.setReleased(ref, record)).pipe(Effect.as(HttpServerResponse.empty({ status: 204 })))
        ),
      );
    }
    if (method === "POST" && url === "/attach") {
      return body(AttachRequest).pipe(Effect.flatMap(({ pod, token: binding, env, made, ...ref }) => workspaces.attach(ref, pod, binding, env, { made: made === true })), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "POST" && url === "/bindings") {
      return body(BindingRequest).pipe(Effect.flatMap(({ namespace, pod, uid, gid, binding }) => workspaces.bindFree(namespace, pod, { uid, gid }, binding)), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "GET" && url === "/memory") {
      return memory === undefined ? Effect.succeed(answer(501, { error: "this node agent reads no memory of its node" })) : Effect.map(memory, (read) => answer(200, read));
    }
    if (method === "GET" && url === "/memory/guard") {
      return Effect.succeed(guard === undefined ? answer(501, { error: "this node agent guards no memory of its node" }) : answer(200, { sandboxes: guard.all() }));
    }
    if (method === "POST" && (url === "/freeze" || url === "/thaw")) {
      // One that freezes none freezes no sandbox; it thaws what an earlier agent froze, where it resumes it, and has none else to thaw.
      if (url === "/freeze" && !freezes?.freezing) return Effect.succeed(answer(501, { error: "this node agent freezes no sandbox" }));
      if (freezes === undefined) return body(FreezeRequest).pipe(Effect.as(HttpServerResponse.empty({ status: 204 })));
      return body(FreezeRequest).pipe(Effect.flatMap(url === "/freeze" ? freezes.freeze : freezes.thaw), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "POST" && url === "/reclaim") {
      if (freezes === undefined) return Effect.succeed(answer(501, { error: "this node agent freezes no sandbox, so reclaims none" }));
      return body(FreezeRequest).pipe(Effect.flatMap(freezes.reclaim), Effect.map((reclaimed) => answer(200, reclaimed)));
    }
    if (method === "GET" && url === "/attachments") return workspaces.attachments.pipe(Effect.map((attachments) => answer(200, { attachments })));
    if (method === "POST" && url === "/sync") {
      return body(SyncRequest).pipe(Effect.flatMap(workspaces.sync), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "POST" && url === "/releases/abort") {
      return body(AbortReleaseRequest).pipe(Effect.flatMap(agent.abortRelease), Effect.map((asked) => answer(200, { asked })));
    }
    if (method === "POST" && url === "/stop") {
      return body(StopRequest).pipe(Effect.flatMap(workspaces.stop), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    if (method === "POST" && url === "/detach") {
      return body(DetachRequest).pipe(Effect.flatMap(({ namespace, pod, containerIds }) => workspaces.detach(namespace, pod, containerIds)), Effect.as(HttpServerResponse.empty({ status: 204 })));
    }
    const files = FILES.exec(url);
    if (files && (method === "GET" || method === "PUT")) {
      const query = new URLSearchParams(files[3]);
      const path = query.get("path") ?? "";
      return workspaceOf(files).pipe(
        Effect.flatMap((ref) =>
          method === "GET"
            ? workspaces.read(ref, path, Number(query.get("max") ?? MAX_WRITE_BYTES)).pipe(Effect.map((bytes) => HttpServerResponse.uint8Array(bytes, { contentType: "application/octet-stream" })))
            : request.arrayBuffer.pipe(
              Effect.mapError(() => new BadRequest({ message: "the body could not be read" })),
              Effect.filterOrFail((bytes) => bytes.byteLength <= MAX_WRITE_BYTES, () => new WorkspaceRefused({ status: 413, reason: `a file written is ${MAX_WRITE_BYTES} bytes at most` })),
              Effect.flatMap((bytes) => workspaces.write(ref, path, new Uint8Array(bytes))),
              Effect.as(HttpServerResponse.empty({ status: 204 })),
            )
        ),
      );
    }
    return Effect.succeed(answer(404, { error: `there is no ${method} ${url}` }));
  };

  const handle = Effect.gen(function*() {
    const request = yield* HttpServerRequest.HttpServerRequest;
    if (request.method === "GET" && request.url === "/healthz") return HttpServerResponse.text("ok");
    const bearer = Schema.decodeUnknownOption(BearerToken)(request.headers["authorization"]);
    if (Option.isNone(bearer) || !sameToken(bearer.value[1], token)) return answer(401, { error: "the request bears no token of alasio's" });
    return yield* route(request);
  }).pipe(
    Effect.catch((error) => {
      const status = error._tag === "BadRequest" ? 400 : error._tag === "WorkspaceRefused" ? error.status : STATUS[error._tag] ?? 500;
      return (status >= 500 ? Effect.logWarning(error.message) : Effect.void).pipe(Effect.as(answer(status, { error: error.message })));
    }),
    withLogScope("node-agent"),
  );

  // Its waits interruptible, its changes run to their end, its stop bounded (../shared/http-serve.ts); before it
  // interrupts the waits, what is held for a change is refused at once.
  return yield* serveBounded(handle, {
    // Its callers' connections kept open while they idle, as it tells them, so a thaw asked after minutes of quiet opens none of
    // its own.
    server: () => createServer({ keepAliveTimeout: AGENT_KEEP_ALIVE_MS }),
    port,
    host,
    name: "the node agent's API",
    kindOf: requestKind,
    stopWaitMs,
    stopping: Deferred.succeed(stopping, undefined).pipe(Effect.asVoid),
  });
});

/**
 * The pod `name` of `namespace` as `kube` watches it, by its name alone: as it is once listed,
 * then each time it changes; null where it is not there once it was listed, and once it is
 * deleted. The stream ends as the watch does, now and then.
 */
export const podChanges = (kube: KubeClient["Service"]) => (namespace: string, name: string): Stream.Stream<V1Pod | null, KubeApiError> =>
  Stream.suspend(() => {
    let listed = false;
    let there = false;
    return kube.watch("v1", "pods", namespace, "", undefined, `metadata.name=${name}`).pipe(
      Stream.map(({ type, object }): V1Pod | null | undefined => {
        if (type === "BOOKMARK") {
          // The list's end alone, which a bookmark of the list says, tells of one not there.
          if (listed || object.metadata?.annotations?.[INITIAL_EVENTS_END] !== "true") return undefined;
          listed = true;
          return there ? undefined : null;
        }
        there = type !== "DELETED";
        return there ? (object as V1Pod) : null;
      }),
      Stream.filter((pod): pod is V1Pod | null => pod !== undefined),
    );
  });

/** The bucket the agent keeps snapshots in, as its Secret gives it (S3_*, AWS_*). */
const BucketConfig = Config.all({
  endpoint: Config.String("S3_ENDPOINT"),
  region: Config.String("S3_REGION"),
  bucket: Config.String("S3_BUCKET"),
  accessKeyId: Config.String("AWS_ACCESS_KEY_ID"),
  secretAccessKey: Config.Redacted("AWS_SECRET_ACCESS_KEY"),
});

/** Where the agent, of the node's processes, sees the node's filesystem: as its first process does. */
const NODE_ROOT = "/proc/1/root";
/** The most the node's cache keeps unless told: 5 GiB. */
const DEFAULT_CACHE_BYTES = 5 * 1024 ** 3;
/** How long a snapshot used is kept in the cache whatever its budget: a restore on this node reads it meanwhile. */
const EVICTION_GRACE_MS = 10 * 60_000;
/** How its store's conditions are asked again while it cannot be reached: a second after, then twice as long each time, a minute at most. */
const CONDITIONS_TRIES = Schedule.min([Schedule.exponential("1 second"), Schedule.spaced("1 minute")]);

/**
 * The node agent of the node it runs on (NODE_NAME), as its environment configures it:
 * the bucket (BucketConfig), the token the sandbox gateway presents (NODE_AGENT_TOKEN_VARIABLE), the
 * cache's budget in bytes (SNAPSHOT_CACHE_BYTES_VARIABLE), the gVisor release the node's runtime
 * starts sandboxes with (GVISOR_RELEASE_VARIABLE), the first gVisor release that
 * restores straight from the bucket (RESTORES_FROM_BUCKET_SINCE_VARIABLE; none unless given,
 * every snapshot then fetched into the cache first), the first that bounds a save's wait for
 * pages still loading (SAVES_WITH_LOAD_WAIT_SINCE_VARIABLE; none unless given), the first that writes a checkpoint's
 * summary (SAVES_SUMMARY_SINCE_VARIABLE; none unless given), the first that asks bayma's hook over
 * its socket (HOOKS_OVER_SOCKET_SINCE_VARIABLE; none unless given), the first of those that syncs the sandbox
 * itself after the hook's save (SAVES_SYNC_SINCE_VARIABLE; none unless given), the first that takes copy-on-write checkpoints
 * (COPIES_ON_WRITE_SINCE_VARIABLE; none unless given), the first that checks a restore's files in the
 * bucket itself (RESTORES_WITH_ETAGS_SINCE_VARIABLE; none unless given, each file then looked at as the restore is
 * prepared), the first that writes a restore's pages files through to the node's cache
 * (RESTORES_WITH_PAGES_CACHE_SINCE_VARIABLE; none unless given, each image then downloaded whole after its restore),
 * the first that reads a restore's files straight from the store by URLs the agent presigns
 * (RESTORES_BY_URL_SINCE_VARIABLE; none unless given, as the installation reads restores through the agent,
 * ./store-urls.ts), whose reads it follows by their gofers' counts, kept beside its restores' tokens, their URLs
 * signed anew as long as it does (./gofer-reads.ts), each prepared once its node is admitted to the bundled store
 * by the policy STORE_FROM_NODES_POLICY_VARIABLE names, where given (./store-admission.ts), its pod's address
 * (POD_IP_VARIABLE),
 * which it serves the bucket to its node's restores on (STORE_PROXY_PORT, ./store-proxy.ts),
 * as on its socket on the node, beside its restores' tokens (NODE_AGENT_RUN_DIR, unless
 * NODE_AGENT_RUN_DIR_VARIABLE says), how long a resumed restore may read it there
 * (BACKGROUND_READ_SECONDS_VARIABLE), and how long a release's save of a sandbox whose
 * restore reads it still may see no byte of it served (LOADING_STALL_SECONDS_VARIABLE; and, for
 * a test alone, LOADING_SAVE_TEST_TIMINGS_VARIABLE), whether a checkpoint uploads its image
 * in one pass (ONE_PASS_SAVES_VARIABLE; yes unless given), and whether a restore from the bucket
 * keeps its image's pages metadata for the next checkpoint's delta
 * (DELTA_AFTER_COLD_RESTORE_VARIABLE; yes unless given). What a
 * stopped agent left half written in the cache is removed first; what is attached on the node
 * is kept to the pods the cluster has on it (./attachments.ts), which it reads as its
 * ServiceAccount, of no other right. Once it serves, the bucket's store is proved to honour
 * conditional writes and deletes (./s3.ts checkConditions), asked again while it cannot be
 * reached, the agent stopping on one that does not. What stops it is logged,
 * and its stop waits on its restores' reads, as the module says.
 */
export const nodeAgent: Effect.Effect<void, Config.ConfigError | HttpServerError.ServeError | CacheError | StoreProxyError | StoreUnconditional, Scope.Scope> = Effect.gen(function*() {
  const node = yield* Config.String("NODE_NAME");
  const token = yield* Config.Redacted(NODE_AGENT_TOKEN_VARIABLE);
  const budget = yield* Config.Int(SNAPSHOT_CACHE_BYTES_VARIABLE).pipe(Config.withDefault(DEFAULT_CACHE_BYTES));
  const restoresFromBucketSince = yield* Config.String(RESTORES_FROM_BUCKET_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const savesWithLoadWaitSince = yield* Config.String(SAVES_WITH_LOAD_WAIT_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const savesSummarySince = yield* Config.String(SAVES_SUMMARY_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const restoresWithETagsSince = yield* Config.String(RESTORES_WITH_ETAGS_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const restoresWithPagesCacheSince = yield* Config.String(RESTORES_WITH_PAGES_CACHE_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const restoresByUrlSince = yield* Config.String(RESTORES_BY_URL_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const hooksOverSocketSince = yield* Config.String(HOOKS_OVER_SOCKET_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const savesSyncSince = yield* Config.String(SAVES_SYNC_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const copiesOnWriteSince = yield* Config.String(COPIES_ON_WRITE_SINCE_VARIABLE).pipe(Config.withDefault(""));
  const current = yield* Config.String(GVISOR_RELEASE_VARIABLE);
  const backgroundReadSeconds = yield* Config.Int(BACKGROUND_READ_SECONDS_VARIABLE);
  const loadingStallSeconds = yield* Config.Int(LOADING_STALL_SECONDS_VARIABLE);
  const onePassSaves = yield* Config.Boolean(ONE_PASS_SAVES_VARIABLE).pipe(Config.withDefault(true));
  const deltaAfterColdRestore = yield* Config.Boolean(DELTA_AFTER_COLD_RESTORE_VARIABLE).pipe(Config.withDefault(true));
  const testTimings = yield* Config.schema(LoadingSaveTestTimings, LOADING_SAVE_TEST_TIMINGS_VARIABLE).pipe(Config.option);
  const { loadWaitSeconds, ...loadingTimings } = Option.getOrElse(testTimings, (): typeof LoadingSaveTestTimings.Type => ({}));
  const { secretAccessKey, ...bucket } = yield* BucketConfig;
  const cache = makeSnapshotCache({ root: SNAPSHOT_CACHE_DIR, budget, graceMs: EVICTION_GRACE_MS });
  yield* cache.clean;
  // The bucket, to the node's restores, on the pod's own address, which the node reaches.
  const podIP = yield* Config.String(POD_IP_VARIABLE);
  // And on its socket on the node, which a restore that asks for it dials whatever pod the
  // agent runs in, its tokens kept beside it, as an agent that starts again reads them back.
  const runDir = yield* Config.String(NODE_AGENT_RUN_DIR_VARIABLE).pipe(Config.withDefault(NODE_AGENT_RUN_DIR));
  const storeProxy = yield* makeStoreProxy({ store: { ...bucket, secretAccessKey: Redacted.value(secretAccessKey) }, host: podIP, port: STORE_PROXY_PORT, socket: storeSocket(runDir), tokensFile: storeTokensFile(runDir) });
  // Straight from the store, by URLs the agent presigns, the restores of a release that reads so, followed by their gofers' counts.
  const presign = makeStoreUrls({ store: { ...bucket, secretAccessKey: Redacted.value(secretAccessKey) } });
  const goferReads = yield* makeGoferReads({ urlsDir: goferUrlsDir(runDir), presign, file: goferReadsFile(runDir) });
  const runsc = makeRunsc({ releasesDir: GVISOR_RELEASES, containerdDir: CONTAINERD, root: RUNSC_ROOT, current });
  const host = makeHostCommands();
  const kube = yield* Effect.provide(Effect.service(KubeClient), KubeClient.layer);
  // Those prepared once the node is admitted to the bundled store, which they read from its own network, where the installation has them.
  const admission = yield* Config.String(STORE_FROM_NODES_POLICY_VARIABLE).pipe(Config.option);
  const admitted = yield* Deferred.make<void>();
  if (Option.isSome(admission)) {
    const [policyNamespace = "", policyName = ""] = admission.value.split("/");
    yield* Effect.forkScoped(nodeAdmitted(kube, policyNamespace, policyName, node).pipe(Effect.andThen(Deferred.succeed(admitted, undefined))));
  } else {
    yield* Deferred.succeed(admitted, undefined);
  }
  const store = makeS3Bucket({ ...bucket, secretAccessKey: Redacted.value(secretAccessKey) });
  // Workspace storage's metadata engine, where the agent is given it, which it sets quotas on alone.
  const metaUrl = yield* Config.option(Config.Redacted(META_URL_VARIABLE));
  const juicefs = Option.match(metaUrl, { onNone: () => null, onSome: (url) => makeJuicefs({ metaUrl: Redacted.value(url) }) });
  // What workspace storage holds, as the node's mount counts it, where the agent works with it.
  if (juicefs) yield* observeStorageUsage(WORKSPACES_ROOT);
  const workspaces = yield* makeWorkspaces({
    host,
    runsc,
    juicefs,
    node,
    // The agent's, made below, as a record of a release is asked for only once it serves; one that is no manifest restores nothing.
    current: (ref): Effect.Effect<Manifest | null, S3Error> => Effect.suspend(() => agent.current(ref)).pipe(Effect.catchTag("SnapshotCorrupt", (error) => Effect.as(Effect.logWarning(error.message), null))),
  });
  // The node's sandboxes being restored, as the agent and its standbys' shims restore them, for the guard of its memory.
  const restores = new Restores();
  const agent = yield* makeNodeAgent({
    node,
    nodeRoot: NODE_ROOT,
    runsc,
    cache,
    bucket: store,
    storeProxy,
    goferReads,
    admitted: Deferred.await(admitted),
    restoresByUrlSince,
    host,
    restoresFromBucketSince,
    savesWithLoadWaitSince,
    savesSummarySince,
    restoresWithETagsSince,
    restoresWithPagesCacheSince,
    hooksOverSocketSince,
    savesSyncSince,
    copiesOnWriteSince,
    backgroundReadMs: backgroundReadSeconds * 1000,
    loadingSave: { stallMs: loadingStallSeconds * 1000, ...loadingTimings },
    ...(loadWaitSeconds === undefined ? {} : { loadWait: { waitSeconds: loadWaitSeconds } }),
    pods: podChanges(kube),
    onePassSaves,
    deltaAfterColdRestore,
    compacted: workspaces.setCompacted,
    restores,
  });
  // Where its installation freezes idle sessions, its sandboxes frozen and thawed through containerd's task API, what it froze
  // recorded beside its restores' tokens, and its sandboxes' tiers read from their bindings' Leases, as its gauges are read and
  // its API answers, not by its guard, which looks far oftener, by what it froze. Where it freezes none, it reads no Lease,
  // makes no client of containerd, and answers no freeze, as before freezes were.
  const freezing = yield* Config.Boolean(NODE_AGENT_FREEZES_VARIABLE).pipe(Config.withDefault(false));
  // Where the memory of the frozen is moved to the node's swap as its gateway asks; else none, and what an earlier agent opened closed as it starts.
  const reclaiming = freezing && (yield* Config.Boolean(NODE_AGENT_RECLAIMS_VARIABLE).pipe(Config.withDefault(false)));
  const leases = (namespace: string) =>
    kube.list("coordination.k8s.io/v1", "Lease", namespace, BINDING_LABEL).pipe(
      Effect.map((listed) => listed as readonly BindingLease[]),
      Effect.catch((error) => Effect.as(Effect.logWarning(`could not read the binding Leases of ${namespace}, so its sandboxes' tiers are as the agent froze them: ${error.message}`), null)),
    );
  // Where it freezes none, but an earlier agent of its node, which froze, left what it froze recorded, as its installation froze
  // sessions and freezes none since: those sandboxes resumed, by containerd's task API, which alone then makes it load
  // containerd's client; none frozen is left paused.
  const resuming = !freezing && (yield* Effect.promise(() => readdir(frozenDir(runDir)).then((files: readonly string[]) => files.some((file) => file.endsWith(".json")), () => false)));
  if (resuming) yield* Effect.logInfo("resuming what an earlier node agent froze, as this one freezes none");
  const freezes = freezing || resuming
    ? makeFreezes({
      resumes: resuming,
      runsc,
      // containerd's client, and gRPC's with it, loaded only where the agent freezes: one that freezes none loads neither.
      tasks: yield* Effect.flatMap(Effect.promise(() => import("./containerd.ts")), ({ makeContainerdTasks }) => makeContainerdTasks({ socket: CONTAINERD_SOCKET })),
      dir: frozenDir(runDir),
      reclaims: { enabled: reclaiming, nodeRoot: NODE_ROOT, host },
      cluster: !freezing ? undefined : {
        leases: (namespace) =>
          Effect.map(leases(namespace), (listed) =>
            listed?.map((lease) => ({ name: lease.metadata?.name ?? "", version: lease.metadata?.resourceVersion ?? "", holder: lease.spec?.holderIdentity ?? null, frozen: frozenLease(lease) })) ?? null),
        deleting: (namespace, pod) =>
          kube.read("v1", "Pod", namespace, pod).pipe(
            Effect.map((read) => (read === null ? ("gone" as const) : (deletionBeganAt(read as V1Pod) ?? (evicting(read as V1Pod) ? ("evicted" as const) : ("running" as const))))),
            Effect.orElseSucceed(() => null),
          ),
        // Its processes killed as an abandoned restore's are, by its pod's uid and its session's workspace.
        end: (namespace, pod) =>
          Effect.gen(function*() {
            const read = (yield* kube.read("v1", "Pod", namespace, pod)) as V1Pod | null;
            const uid = read?.metadata?.uid;
            const workspace = volumeIdOfKey(read?.metadata?.annotations?.[KEY_ANNOTATION] ?? "");
            if (!uid || !workspace) return yield* Effect.fail({ message: `${namespace}/${pod} names no session's workspace, or is gone` });
            yield* agent.abandon({ environment: namespace, workspace, namespace, pod, uid });
          }),
      },
    })
    : undefined;
  // What an earlier agent reclaimed closed or marked as this one's reclaims say, once; then what it recorded of its freezes
  // looked at as the module says, every SWEEP_MS.
  if (freezes) yield* freezes.recover;
  if (freezes) observeReclaims(frozenDir(runDir));
  if (freezes) yield* Effect.forkScoped(Effect.repeat(freezes.sweep, Schedule.spaced(FREEZES_SWEEP_MS)));
  // What the node's memory holds, its sandboxes' and the budget of what is held ahead, as gauges and as its API answers it.
  const memory = { runsc, nodeRoot: NODE_ROOT, attachRoot: ATTACH_ROOT, ...(freezing ? { frozenDir: frozenDir(runDir), leases } : {}) };
  yield* observeNodeMemory(memory);
  // alasio's pods on its node kept off swap, as they are made and at each sweep (./swap.ts): of the namespaces the installation
  // names (SWAPLESS_NAMESPACES_VARIABLE), and of its branch environments.
  const swaplessNamespaces = (yield* Config.String(SWAPLESS_NAMESPACES_VARIABLE).pipe(Config.withDefault(""))).split(",").filter(Boolean);
  yield* makeSwapless({ nodeRoot: NODE_ROOT, host, namespaces: swaplessNamespaces, opened: () => openedUnits(frozenDir(runDir)) });
  // Those bound to sessions aged as they work, so that a reclaim leaves in memory what their sessions used last.
  if (reclaiming) yield* keepAged({ nodeRoot: NODE_ROOT, attachRoot: ATTACH_ROOT });
  // Of the sandboxes' image, what every session reads kept on the node, and a language while sessions use it (./languages.ts).
  const languagesKept = yield* Config.String(LANGUAGES_KEPT_VARIABLE).pipe(Config.withDefault("all"));
  const languagesUnusedSeconds = yield* Config.Int(LANGUAGES_UNUSED_SECONDS_VARIABLE).pipe(Config.withDefault(7 * 24 * 3600));
  yield* keepLanguages({ nodeRoot: NODE_ROOT, file: languagesFile(runDir), keep: languagesKeptOf(languagesKept), unusedForMs: languagesUnusedSeconds * 1000 });
  const guard = new GuardRecords();
  yield* guardNodeMemory({ ...memory, records: guard, restores });
  const served = yield* serveNodeAgent({ port: NODE_AGENT_PORT, token: Redacted.value(token), agent, workspaces, standbys: makeStandbyRestores({ restores }), memory: nodeMemory(memory), guard, ...(freezes ? { freezes } : {}) });
  // What is attached on the node, kept to the pods the cluster has on it.
  yield* convergeAttachments({ node, workspaces }).pipe(Effect.provide(KubeClient.layer));
  // As it stops, before its API does: its restores' reads of the bucket done first.
  yield* Effect.addFinalizer(() =>
    Effect.gen(function*() {
      const reading = storeProxy.reading();
      if (reading > 0) yield* Effect.logInfo(`the node agent of ${node} stops once the restores reading the snapshots bucket through it are done: ${reading} read it now`);
      // Those through its socket wait for the agent that comes back, which reads their tokens back.
      yield* storeProxy.drained;
    })
  );
  yield* Effect.logInfo(`the node agent of ${node} serves on port ${served.port}, and the snapshots bucket to its node on ${new URL(storeProxy.endpoint).host}, its cache within ${budget} bytes`);
  // Its store proved to honour the conditions its snapshots' commits are written and removed on, once it answers: an agent of
  // one that ignores them stops, its node's restores and saves with it, rather than have a node's agent undo another's.
  yield* store.checkConditions.pipe(
    Effect.as(true),
    Effect.catchTag("S3Error", (error) => Effect.logWarning(`could not yet prove the snapshots bucket's store honours conditional writes, so it is asked again: ${error.message}`).pipe(Effect.as(false))),
    Effect.repeat({ schedule: CONDITIONS_TRIES, until: (proved) => proved }),
  );
}).pipe(
  Effect.tapCause((cause) => Effect.logError(`Fatal error: ${Cause.pretty(cause)}`)),
  withLogScope("node-agent"),
);
