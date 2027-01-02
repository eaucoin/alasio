/**
 * The node agent (src/node-agent/): its checkpoints, committed to a stand-in bucket and
 * forgotten when they fail, its copies, its prepared snapshots, its cache, its resumes of
 * restored sandboxes once kube-router's rules for their pods are in force, its abandons of
 * restores alasio refused, killing processes the test starts as runsc would, its API, as
 * alasio's client (src/sandbox/node-agents.ts) calls it too, and its process, with runsc a
 * stand-in of its own (./support/fake-runsc.ts) and the node's commands answered from
 * fixtures (./support/kube-router-rules.ts).
 */
import assert from "node:assert/strict";
import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { request as httpRequest } from "node:http";
import { chmodSync, closeSync, constants, type PathLike, existsSync, fstatSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, readlinkSync, renameSync, rmSync, statSync, symlinkSync, truncateSync, utimesSync, writeFileSync, writeSync } from "node:fs";
import { open as openFile } from "node:fs/promises";
import { createRequire, syncBuiltinESMExports } from "node:module";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { test } from "node:test";

import type { KubernetesObject, V1Pod } from "@kubernetes/client-node";
import type { ReadableSpan } from "@opentelemetry/sdk-trace-base";
import { Cause, ConfigProvider, Deferred, type Duration, Effect, Exit, Fiber, Layer, Logger, Option, Queue, Schedule, Scope, Stream } from "effect";
import { TestClock } from "effect/testing";

// First: alasio's modules create their metrics as they load.
import { added, collected } from "./support/metrics.ts";
import { childrenOf, descendsFrom, ended, endedLater, endedNamed, endedSpan } from "./support/spans.ts";
import { KubeApiError, KubeClient } from "../src/kube/client.ts";
import { SNAPSHOT_ID } from "../src/kube/sandbox-shape.ts";
import {
  type AbandonRequest,
  type CheckpointRequest,
  CLOCK_SKEW_MS,
  COLLECT_GRACE_MS,
  COMPACTING_FILE,
  compactionDue,
  hashAhead,
  type Killed,
  type Layer as Image,
  makeNodeAgent,
  type Manifest,
  MANIFEST_FILE,
  MAX_CHAIN_DEPTH,
  memoryLimitOf,
  NoSnapshot,
  type NodeAgent,
  type NodeAgentOptions,
  loadingSaveRevocation,
  LOAD_WAIT_EXPIRED,
  loadWaitWatchdogMs,
  PAGES_UNREAD,
  recentReads,
  PoliciesNotInForce,
  holdingsTag,
  type Prepared,
  type PrepareError,
  type PrepareRequest,
  type ResumeRequest,
  restoreHookSeconds,
  SnapshotOutlived,
  STATE_FILE_BYTES,
  STATE_READ_TIMEOUT_MS,
  VERIFIED_FILE,
  type WorkspaceRef,
} from "../src/node-agent/agent.ts";
import { LAYERS_DIR, makeSnapshotCache, RESERVE_BYTES, type SnapshotCache, type Spared } from "../src/node-agent/cache.ts";
import { type Clears, makeClears } from "../src/node-agent/clears.ts";
import { type GoferReads, makeGoferReads, URL_TTL_MS } from "../src/node-agent/gofer-reads.ts";
import { GROWTH_WINDOW_MS, Restores, SANDBOX_MEMORY_SLACK_BYTES } from "../src/node-agent/guard.ts";
import { COMMAND_TIMEOUT_MS } from "../src/node-agent/juicefs.ts";
import { type HostCommands, type HostRun, makeHostCommands, NODE_PATH } from "../src/node-agent/host.ts";
import { egressGap, listedEgressGap, type PodAddress } from "../src/node-agent/kube-router.ts";
import type { NodeMemory } from "../src/node-agent/memory.ts";
import { gvisorHandler } from "../src/node-agent/names.ts";
import { ABORT_RELEASE_COW_OFF, type CheckpointOptions, FAIL_LOAD_TIMEOUT_MS, KILL_TIMEOUT_MS, makeRunsc, type ReleaseNotInstalled, type Runsc, RunscError, runscFlags, SandboxGone, summaryAttributes } from "../src/node-agent/runsc.ts";
import { makeS3Bucket, type S3Options, sigV4Authorization } from "../src/node-agent/s3.ts";
import { makeStoreProxy, type StoreProxy } from "../src/node-agent/store-proxy.ts";
import { makeStoreUrls, SIGNED_BEFORE_MS } from "../src/node-agent/store-urls.ts";
import { NODE_PINS } from "../cli/src/cluster/node.ts";
import { backgroundReadSeconds, LOAD_WAIT_WATCHDOG_MARGIN_SECONDS, LOADING_SAVE_LATEST_SECONDS, NODE_AGENT_PORT, nodeAgentStopSeconds, OPERATION_LIMIT_SECONDS, RESTORE_RUNNING_WAIT_MS, restoresFromBucket, SAVE_HOOK_SECONDS, SAVE_LOAD_WAIT_SECONDS, STORE_PROXY_PORT } from "../src/node-agent/names.ts";
import { makeOperations } from "../src/node-agent/operations.ts";
import { podChanges, requestKind, serveNodeAgent } from "../src/node-agent/server.ts";
import { FILE_TIMEOUT_MS, QUOTA_HELD_WITHIN_MS, STOP_TIMEOUT_MS, SYNC_TIMEOUT_MS, type Workspaces } from "../src/node-agent/workspaces.ts";
import { workspacesNode } from "./support/node-workspaces.ts";
import { makeNodeAgents } from "../src/sandbox/node-agents.ts";
import { TracingLayer, withAlasioSpan } from "../src/telemetry/index.ts";
import { type FakeReleases, fakeReleases, POD_UID } from "./support/fake-runsc.ts";
import { type FakeS3, startFakeS3 } from "./support/fake-s3.ts";
import { clusterDns, filterTable, listChain, sessionPod } from "./support/kube-router-rules.ts";

/** node:fs as CommonJS has it, whose exports node:fs's ESM ones are synced to (syncBuiltinESMExports). */
const builtinFs = createRequire(import.meta.url)("node:fs") as typeof import("node:fs");

const RELEASE = "20260921.0-eaucoin.8";
const CONTAINER = "0123456789abcdef".repeat(4);
const OTHER_CONTAINER = "fedcba9876543210".repeat(4);
const HOOK = ["node", "--no-memory-reducer", "--expose-gc", "/opt/bayma/bayma.js", "sandbox-hook", "--state-dir", "/attach/ws/home/.bayma"];
const POD_TEMPLATE = { metadata: { labels: { "alasio.dev/sandbox": "fs-abc" } }, spec: { containers: [{ name: "bayma", image: "bayma@sha256:00" }] } };
const RUNSC_ROOT = "/run/containerd/runsc/k8s.io";
const CREDENTIALS = { accessKeyId: "snapshots0123", secretAccessKey: "a secret" };

const request = (workspace: string, containerId = CONTAINER): CheckpointRequest => ({
  environment: "main",
  workspace,
  namespace: SESSIONS,
  pod: POD,
  containerId,
  hook: HOOK,
  podTemplate: POD_TEMPLATE,
});

/**
 * bayma's state directory, in the home of the workspace attached into its pod's directory, which
 * the pod mounts at /attach, where a live checkpoint saves it; and where the pod's directory,
 * `volume`, holds it.
 */
const STATE_DIR = "/attach/ws/home/.bayma";
const stateDirIn = (volume: string): string => join(volume, "ws", "home", ".bayma");

/** A request to checkpoint the workspace's sandbox live. */
const live = (workspace: string, containerId = CONTAINER): CheckpointRequest => ({ ...request(workspace, containerId), live: { stateDir: STATE_DIR } });

/** What bayma's hook says a save caught, in last-save.json. */
const CAUGHT = { generation: 5, running: [{ sessionId: "sess_1", execId: "exec_1" }] };

const SESSIONS = "alasio-sessions";
const POD = "fs-abc123";

const sha256 = (data: string | Buffer): string => createHash("sha256").update(data).digest("hex");

const POD_IP = "10.42.0.15";
const POD_IPV6 = "fd00:42::f";

/** The network policies that select a session's pod, as sessionPod's rules run it through them. */
const SESSION_POLICIES = ["default-deny", "bayma-from-alasio", "telemetry-to-alasio"];

/** The port a session's bayma serves on. */
const BAYMA_PORT = 8000;

/** A request to resume fs-abc's sandbox, restored from `snapshot`, in its pod POD. */
const resumeRequest = (snapshot: string): ResumeRequest => ({
  environment: "main",
  workspace: "fs-abc",
  namespace: SESSIONS,
  pod: POD,
  policies: SESSION_POLICIES,
  snapshot,
  port: BAYMA_PORT,
});

/** A pod restored into, as the API server says it: running each of `containerIds`, of the addresses `podIPs`; or not yet, of those addresses already where `addressed`. */
const restoredPod = ({ podIPs, containerIds }: { readonly podIPs: readonly string[]; readonly containerIds: readonly string[] }, running = true, addressed = running): V1Pod => ({
  metadata: { name: POD, namespace: SESSIONS },
  status: {
    ...(addressed ? { podIPs: podIPs.map((ip) => ({ ip })) } : {}),
    containerStatuses: containerIds.map((id) => ({ name: "bayma", image: "agent", imageID: "", ready: false, restartCount: 0, containerID: `containerd://${id}`, state: running ? { running: {} } : { waiting: {} } })),
  },
});

/** The id of the snapshot of fs-abc `released` puts the manifest of in the bucket. */
const RELEASED = "20261013T000000000Z-0000000a";
/** How long a resumed restore of the test's may read the bucket through an agent. */
const BACKGROUND_READ_MS = 30 * 60_000;

/** The manifest of a snapshot of fs-abc a release took, RELEASED. */
const RELEASED_MANIFEST: Manifest = {
  environment: "main",
  workspace: "fs-abc",
  snapshot: RELEASED,
  release: RELEASE,
  cpuFeatures: [],
  podTemplate: POD_TEMPLATE,
  layers: [{ digest: "a".repeat(64), files: [] }],
  bytes: 0,
  takenAt: "2026-10-13T00:00:00.000Z",
  pauseMs: 0,
  uploadMs: 0,
};

/**
 * Puts in the bucket the manifest of a snapshot of fs-abc a release took, RELEASED, as one
 * the sandbox a resume names was restored from: its id.
 */
const released = (s3: FakeS3): string => {
  s3.objects.set(`main/fs-abc/manifests/${RELEASED}.json`, Buffer.from(JSON.stringify(RELEASED_MANIFEST)));
  return RELEASED;
};

/** What conntrack says where it deleted no connection, as it exits 1. */
const NO_CONNECTIONS: HostRun = { exitCode: 1, stdout: "", stderr: "conntrack v1.4.8 (conntrack-tools): 0 flow entries have been deleted.\n" };

/**
 * Commands run on a node of the test's, answered as the node would: its filter tables
 * (kube-router's rules for the pod POD at POD_IP and POD_IPV6 in them unless the test
 * sets others), conntrack deleting no connection, and what `answer` gives in place of
 * either; what was run, in order.
 */
interface FakeHost {
  readonly host: HostCommands;
  readonly ran: string[][];
  ipv4: string;
  ipv6: string;
  answer: (command: readonly string[]) => HostRun | null;
  /** What was run in its network alone, in order; and whether what it connects to there accepts. */
  readonly connected: string[][];
  accepts: boolean;
}

function fakeHost(): FakeHost {
  const fake: FakeHost = {
    ran: [],
    ipv4: filterTable([clusterDns("10.42.0.3"), sessionPod(POD, POD_IP)]),
    ipv6: filterTable([clusterDns("fd00:42::3"), sessionPod(POD, POD_IPV6)], { family: 6 }),
    answer: () => null,
    connected: [],
    accepts: true,
    host: {
      run: (command) =>
        Effect.sync(() => {
          fake.ran.push([...command]);
          const [program] = command;
          const chain = command.at(-1) ?? "";
          return fake.answer(command) ??
            (program === "conntrack" ? NO_CONNECTIONS : program === "ip6tables" ? listChain(fake.ipv6, chain, 6) : listChain(fake.ipv4, chain));
        }),
      inNetwork: (command) => Effect.sync(() => (fake.connected.push([...command]), { exitCode: fake.accepts ? 0 : 1, stdout: "", stderr: "" })),
    },
  };
  return fake;
}

/**
 * A node: its releases, its cache, the commands run on it, and its agent on the shared
 * bucket, which sees the node's filesystem as the test's own; and another agent of it, as
 * one started again.
 */
interface Node {
  readonly releases: FakeReleases;
  readonly cacheDir: string;
  readonly cache: SnapshotCache;
  readonly host: FakeHost;
  /** The agent's proxy of the bucket, which its node's restores read through. */
  readonly storeProxy: StoreProxy;
  /** What its agent follows of the reads of its restores that read the bucket by URLs. */
  readonly goferReads: GoferReads;
  readonly agent: NodeAgent;
  readonly restarted: Effect.Effect<NodeAgent, never, Scope.Scope>;
  /** The pod its restores are into, as the API server says it as a resume watches it: running, of these addresses and containers, unless gone. */
  readonly pod: { podIPs: readonly string[]; containerIds: readonly string[]; gone: boolean };
  /** The compactions its agent recorded beside the workspaces' files, in order; and whether recording the next fails, as workspace storage away would. */
  readonly compacted: { readonly recorded: { readonly ref: WorkspaceRef; readonly from: string; readonly manifest: Manifest }[]; fails: boolean };
}

/** What a node of the test's has: its releases, its cache's budget, and the runsc its agent runs, the node's as `runsc` changes it. */
interface NodeOptions {
  readonly releases?: readonly string[];
  readonly budget?: number;
  readonly runsc?: (runsc: Runsc, releases: FakeReleases) => Runsc;
  /** Whether its agent's proxy listens on a socket too, as on a node. */
  readonly socket?: boolean;
  /** How long its proxy takes a resumed restore told no bytes of pages to be done once its reads are quiet. */
  readonly quietMs?: number;
  /** How long its proxy's token of a restore lasts from its prepare, unless its restore is resumed before. */
  readonly preparedForMs?: number;
  /** How long its runsc may take to describe an image in the bucket. */
  readonly inspectTimeoutMs?: number;
  /** How its agent bounds a release's save of a sandbox whose restore reads the bucket still (NodeAgentOptions loadingSave). */
  readonly loadingSave?: NodeAgentOptions["loadingSave"];
  /** The first release that bounds a save's wait for pages still loading, none unless given, and how its agent waits (NodeAgentOptions loadWait). */
  readonly savesWithLoadWaitSince?: string;
  /** The first release that writes a checkpoint's summary, none unless given (NodeAgentOptions savesSummarySince). */
  readonly savesSummarySince?: string;
  /** The first release that asks bayma's hook over its socket, none unless given (NodeAgentOptions hooksOverSocketSince). */
  readonly hooksOverSocketSince?: string;
  /** The first release that syncs the sandbox itself after its hook's save, none unless given (NodeAgentOptions savesSyncSince). */
  readonly savesSyncSince?: string;
  /** The first release that takes copy-on-write checkpoints, none unless given (NodeAgentOptions copiesOnWriteSince). */
  readonly copiesOnWriteSince?: string;
  readonly loadWait?: NodeAgentOptions["loadWait"];
  /** The first release that checks a restore's files in the bucket itself, none unless given (NodeAgentOptions restoresWithETagsSince). */
  readonly restoresWithETagsSince?: string;
  /** The first release that writes a restore's pages files through to the cache, none unless given (NodeAgentOptions restoresWithPagesCacheSince). */
  readonly restoresWithPagesCacheSince?: string;
  /** The first release that reads a restore's files by presigned URLs, none unless given (NodeAgentOptions restoresByUrlSince). */
  readonly restoresByUrlSince?: string;
  /** How long a resumed restore may read the bucket through its agent (NodeAgentOptions backgroundReadMs), BACKGROUND_READ_MS unless given. */
  readonly backgroundReadMs?: number;
  /** What its agent's prepares by URLs wait on for its node to be admitted to the store, and for how long (NodeAgentOptions admitted, admissionWaitMs), none unless given. */
  readonly admitted?: Effect.Effect<void>;
  readonly admissionWaitMs?: number;
  /** The pods as the API server says them as they change, as its agent watches one; its `pod` unless given. */
  readonly pods?: NodeAgentOptions["pods"];
  /** Its cache as `cache` changes it. */
  readonly cache?: (cache: SnapshotCache) => SnapshotCache;
  /** Whether its agent's checkpoints upload their images in one pass (NodeAgentOptions onePassSaves). */
  readonly onePassSaves?: boolean;
  /** Where its agent notes each sandbox it restores (NodeAgentOptions restores), one of its own unless given. */
  readonly restores?: Restores;
  /** Whether its agent's restores from the bucket keep their image's pages metadata for the next delta (NodeAgentOptions deltaAfterColdRestore). */
  readonly deltaAfterColdRestore?: boolean;
  /** How long its agent's releases' uploads yield to restores reading, in ms (NodeAgentOptions releaseYieldMs): none unless given, as tests of a release's own timing ask. */
  readonly releaseYieldMs?: number;
  /** Where its agent counts its clears of the workspaces' caches for what watches them (NodeAgentOptions clears), one of its own unless given. */
  readonly clears?: Clears;
}

/**
 * A bucket and a directory of the test's, and nodes made on them, removed after `body`. The bucket sends each request once,
 * failed or not, as a test of what a failure does asks, unless `resends` says how it sends one again (S3Options).
 */
async function withBucket(
  body: (context: { readonly s3: FakeS3; readonly node: (name: string, options?: NodeOptions) => Effect.Effect<Node, never, Scope.Scope> }) => Effect.Effect<void, unknown, Scope.Scope>,
  resends: Pick<S3Options, "resendWithinMs" | "resendFirstMs"> = { resendWithinMs: 0 },
): Promise<void> {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-agent-"));
  const s3 = await startFakeS3({ bucket: "snapshots", region: "us-east-1", ...CREDENTIALS });
  const bucket = makeS3Bucket({ endpoint: s3.endpoint, region: "us-east-1", bucket: "snapshots", ...CREDENTIALS, ...resends });
  const node = (name: string, { releases: installed = [RELEASE], budget = 1024 ** 3, runsc: changed = (runsc) => runsc, socket = false, quietMs, preparedForMs, inspectTimeoutMs, loadingSave, savesWithLoadWaitSince = "", savesSummarySince = "", hooksOverSocketSince = "", savesSyncSince = "", copiesOnWriteSince = "", loadWait, restoresWithETagsSince = "", restoresWithPagesCacheSince = "", restoresByUrlSince = "", backgroundReadMs = BACKGROUND_READ_MS, admitted, admissionWaitMs, pods, cache: cached = (cache) => cache, onePassSaves, deltaAfterColdRestore, releaseYieldMs = 0, restores, clears }: NodeOptions = {}) =>
    Effect.gen(function*() {
      const releases = fakeReleases(join(root, name), installed);
      const cacheDir = join(root, name, "cache");
      const cache = cached(makeSnapshotCache({ root: cacheDir, budget, graceMs: 0 }));
      // The pod's containers run under the node's first release, which its runtime starts sandboxes with.
      const [running] = installed;
      const runsc = changed(makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: running ?? RELEASE }), releases);
      if (running !== undefined) for (const id of [CONTAINER, OTHER_CONTAINER]) releases.runs(id, running, SESSIONS, POD);
      const host = fakeHost();
      // Its socket in /tmp, short enough for a socket's path, whatever TMPDIR is.
      const sockets = socket ? mkdtempSync(join("/tmp", "alasio-agent-")) : null;
      if (sockets !== null) yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(sockets, { recursive: true, force: true })));
      const storeProxy = yield* makeStoreProxy({ store: { endpoint: s3.endpoint, region: "us-east-1", bucket: "snapshots", ...CREDENTIALS }, host: "127.0.0.1", port: 0, ...(sockets === null ? {} : { socket: join(sockets, "store.sock") }), ...(quietMs === undefined ? {} : { quietMs }), ...(preparedForMs === undefined ? {} : { preparedForMs }) }).pipe(Effect.orDie);
      // Its restores that read the bucket by URLs, signed by its keys, followed by their gofers' counts, as long as its proxy's tokens last.
      const presign = makeStoreUrls({ store: { endpoint: s3.endpoint, region: "us-east-1", bucket: "snapshots", ...CREDENTIALS } });
      const goferReads = yield* makeGoferReads({ urlsDir: join(root, name, "urls"), presign, ...(quietMs === undefined ? {} : { quietMs }), ...(preparedForMs === undefined ? {} : { preparedForMs }) });
      const pod = { podIPs: [POD_IP] as readonly string[], containerIds: [CONTAINER, OTHER_CONTAINER] as readonly string[], gone: false };
      const compacted: Node["compacted"] = { recorded: [], fails: false };
      const restarted = makeNodeAgent({
        compacted: (ref, { from, manifest }) =>
          compacted.fails ? Effect.fail({ message: "workspace storage is not mounted on this node now" }) : Effect.sync(() => void compacted.recorded.push({ ref: { environment: ref.environment, workspace: ref.workspace }, from, manifest })),
        node: name,
        nodeRoot: "/",
        runsc,
        cache,
        bucket,
        storeProxy,
        goferReads,
        ...(admitted === undefined ? {} : { admitted }),
        ...(admissionWaitMs === undefined ? {} : { admissionWaitMs }),
        restoresByUrlSince,
        host: host.host,
        restoresFromBucketSince: NODE_PINS.gvisor.restoresFromBucketSince,
        savesWithLoadWaitSince,
        savesSummarySince,
        restoresWithETagsSince,
        restoresWithPagesCacheSince,
        hooksOverSocketSince,
        savesSyncSince,
        copiesOnWriteSince,
        ...(loadWait === undefined ? {} : { loadWait }),
        backgroundReadMs,
        ...(inspectTimeoutMs === undefined ? {} : { inspectTimeoutMs }),
        ...(loadingSave === undefined ? {} : { loadingSave }),
        pods: pods ?? (() => Stream.suspend(() => Stream.make(pod.gone ? null : restoredPod(pod)))),
        ...(onePassSaves === undefined ? {} : { onePassSaves }),
        ...(restores === undefined ? {} : { restores }),
        ...(deltaAfterColdRestore === undefined ? {} : { deltaAfterColdRestore }),
        ...(clears === undefined ? {} : { clears }),
        releaseYieldMs,
      });
      return { releases, cacheDir, cache, host, storeProxy, goferReads, agent: yield* restarted, restarted, pod, compacted };
    });
  try {
    await Effect.runPromise(Effect.scoped(body({ s3, node })));
  } finally {
    await s3.close();
    rmSync(root, { recursive: true, force: true });
  }
}

/** `requests` but the looks at what a checkpoint's commit is written over, which it makes as its image goes up. */
const writes = (requests: readonly string[]): string[] => requests.filter((each) => !/^GET .*\/current\.json$/u.test(each));

/** `requests`, as the fake store records them, with each run of heads in a row sorted, as the agent looks at the files of images at once. */
const headsSorted = (requests: readonly string[]): string[] => {
  const sorted: string[] = [];
  for (const each of requests) {
    let at = sorted.length;
    if (each.startsWith("HEAD ")) while (at > 0 && sorted[at - 1]!.startsWith("HEAD ") && sorted[at - 1]! > each) at -= 1;
    sorted.splice(at, 0, each);
  }
  return sorted;
};

/** Whether the cache of a node holds anything of a workspace. */
const cachesAny = (node: Node, workspace: string): boolean => existsSync(join(node.cacheDir, "main", workspace));

/** The images the cache of a node holds of a workspace, by digest, whole or not: not runsc's copy of a restore's options, beside them while runsc reads it. */
const imagesOf = (node: Node, workspace: string): string[] => {
  const directory = join(node.cacheDir, "main", workspace, "layers");
  return existsSync(directory) ? readdirSync(directory).filter((name) => !/^\..*\.remote-/u.test(name)).sort() : [];
};

/**
 * Resolves once the node's cache holds every image of `manifest`, stamped as checked, as the
 * agent fetches them once a restore from the bucket is done reading it: here, as the restore
 * ends, its token revoked, as its sandbox's next checkpoint or abandon revokes it.
 */
const fetched = (node: Node, manifest: Manifest) =>
  Effect.sync(() => node.storeProxy.revoke(`${manifest.environment}/${manifest.workspace}`)).pipe(
    Effect.andThen(cached(node, manifest)),
  );

/** Resolves once the node's cache holds every image of `manifest`, stamped as checked. */
const cached = (node: Node, manifest: Manifest) =>
  Effect.sync(() => {
    const directory = join(node.cacheDir, manifest.environment, manifest.workspace);
    const held = existsSync(join(directory, "layers")) ? readdirSync(join(directory, "layers")) : [];
    return manifest.layers.every(({ digest }) => held.includes(digest) && existsSync(join(directory, "stamps", `${digest}.json`)));
  }).pipe(
    Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }),
    Effect.timeout("10 seconds"),
  );

/** What the checkpoint gofer's options file of a snapshot prepared from the bucket holds, and its mode. */
const goferOptionsOf = (imagePath: string) => ({
  files: readdirSync(imagePath),
  mode: (statSync(join(imagePath, "s3_opts.json")).mode & 0o777).toString(8),
  options: JSON.parse(readFileSync(join(imagePath, "s3_opts.json"), "utf8")) as Record<string, unknown>,
});

/** The files of an image the stand-in's runsc writes, in order. */
const IMAGE_FILES = ["checkpoint.img", "pages.img", "pages_meta.img"];

const md5 = (data: Buffer): string => createHash("md5").update(data).digest("hex");

/** The files of the image in `directory`, as a manifest says them once the stand-in bucket holds them. */
const filesOf = (directory: string) =>
  IMAGE_FILES.map((path) => {
    const data = readFileSync(join(directory, path));
    return { path, bytes: data.length, sha256: sha256(data), etag: `"${md5(data)}"` };
  });

/**
 * What `effect` comes to, and the files under `directory` the process opened to read as a
 * stream as it ran, as the agent reads an image's files to hash them: node:fs's
 * createReadStream, which the agent's modules import, wrapped meanwhile.
 */
const readsUnder = <A, E>(directory: string, effect: Effect.Effect<A, E>): Effect.Effect<string[], E> =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const opened: string[] = [];
      const original = builtinFs.createReadStream;
      builtinFs.createReadStream = ((path: PathLike, ...rest: never[]) => {
        if (String(path).startsWith(`${directory}/`)) opened.push(String(path));
        return original(path, ...rest);
      }) as typeof original;
      syncBuiltinESMExports();
      return { opened, original };
    }),
    ({ opened }) => effect.pipe(Effect.as(opened)),
    ({ original }) =>
      Effect.sync(() => {
        builtinFs.createReadStream = original;
        syncBuiltinESMExports();
      }),
  );

/** The bucket's keys under a prefix. */
const keysOf = (s3: FakeS3, prefix: string): string[] => [...s3.objects.keys()].filter((key) => key.startsWith(prefix)).sort();

/** The message of what an exit failed with. */
const failure = (exit: Exit.Exit<unknown, { readonly message: string }>): string => {
  assert.ok(Exit.isFailure(exit));
  const error = exit.cause.reasons.find((reason) => reason._tag === "Fail");
  assert.ok(error && error._tag === "Fail");
  return error.error.message;
};

/**
 * What `agent` prepares of the workspace `asked` names, as alasio asks it: its current
 * snapshot, of the manifest alasio reads first; none where it has none.
 */
const preparing = (agent: NodeAgent, { gofer, ...ref }: WorkspaceRef & { readonly gofer?: PrepareRequest["gofer"] }) =>
  agent.current(ref).pipe(
    Effect.flatMap((manifest): Effect.Effect<Prepared, PrepareError | NoSnapshot> =>
      manifest === null ? Effect.fail(new NoSnapshot(ref)) : agent.prepare({ ...ref, manifest, ...(gofer === undefined ? {} : { gofer }) })
    ),
  );

test("a file hashed ahead of its upload is read once, from its start, in a process of its own, not the agent's, each part let go once the hash has read past its end, and the SHA-256 is the file's; a file that cannot be read fails both", async () => {
  const directory = mkdtempSync(join(tmpdir(), "alasio-hash-ahead-"));
  try {
    // Larger than two of the hash's reports of how far it has read, 8 MiB each.
    const data = Buffer.alloc(20 * 1024 ** 2);
    for (let at = 0; at < data.length; at += 4096) data.writeUInt32LE(at, at);
    const path = join(directory, "pages.img");
    writeFileSync(path, data);
    const reads = await Effect.runPromise(readsUnder(directory, Effect.promise(async () => {
      const ahead = hashAhead(path);
      // Each end resolves only once the hash has read so far, which it has of every one once it has the whole file.
      const order: string[] = [];
      const ends = [data.length, 1, 9 * 1024 ** 2, data.length + 1].map((end) => ahead.through(end).then(() => order.push(String(end))));
      assert.equal(await ahead.sha256, sha256(data));
      await Promise.all(ends);
      assert.deepEqual(order.slice(0, 2), ["1", String(9 * 1024 ** 2)]);
    })));
    // None of it on the agent's own thread.
    assert.deepEqual(reads, []);
    const gone = hashAhead(join(directory, "gone.img"));
    await assert.rejects(gone.through(1), /ENOENT/u);
    await assert.rejects(gone.sha256, /ENOENT/u);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("the process of hashes holds the agent's process open while it hashes, and no longer: one that has asked a file's hash, and awaits nothing, has it, then ends on its own", async () => {
  const agent = join(import.meta.dirname, "../src/node-agent/agent.ts");
  const hashing = spawn(process.execPath, ["-e", `import(${JSON.stringify(agent)}).then(({ hashAhead }) => void hashAhead(${JSON.stringify(agent)}).sha256.then((sha256) => process.stdout.write(sha256)))`], { stdio: ["ignore", "pipe", "pipe"] });
  let out = "";
  let said = "";
  hashing.stdout.on("data", (chunk: Buffer) => void (out += chunk.toString()));
  hashing.stderr.on("data", (chunk: Buffer) => void (said += chunk.toString()));
  let bound: NodeJS.Timeout | undefined;
  const ended = await Promise.race([
    new Promise<number | null>((resolve) => hashing.once("exit", resolve)),
    new Promise<"held">((resolve) => (bound = setTimeout(() => resolve("held"), 20_000))),
  ]);
  clearTimeout(bound);
  hashing.kill("SIGKILL");
  assert.equal(ended, 0, `the process that hashed a file was ${ended === "held" ? "held open past 20 s" : `ended with ${ended}`}: ${said}`);
  // Held open until its hash was told, not ended before.
  assert.equal(out, sha256(readFileSync(agent)));
});

/** The agent's process of hashes, as ps sees this process's children: its pid and its niceness; none where there is none. */
const hashesProcess = (): { readonly pid: number; readonly niceness: number } | null => {
  const listed = execFileSync("ps", ["-o", "pid=,ni=,args=", "--ppid", String(process.pid)], { encoding: "utf8" }).split("\n");
  const [pid, niceness] = listed.find((line) => line.includes("node-agent-hashes"))?.trim().split(/\s+/u) ?? [];
  return pid === undefined ? null : { pid: Number(pid), niceness: Number(niceness) };
};

test("a file is hashed ahead of its upload at a low priority, so that what the agent does for the node's restores comes first, but not the lowest, so that a busy node does not hold its upload back without bound; a process of hashes that ends mid-hash fails the hashes under way, and the next is hashed by one made anew", async () => {
  const directory = mkdtempSync(join(tmpdir(), "alasio-hash-ahead-"));
  try {
    // Sparse, 4 GiB: read as fast as memory goes, long enough to end its process mid-hash.
    const path = join(directory, "pages.img");
    writeFileSync(path, "");
    truncateSync(path, 4 * 1024 ** 3);
    const ahead = hashAhead(path);
    await ahead.through(16 * 1024 ** 2);
    const hashing = hashesProcess();
    assert.ok(hashing !== null, "no process of hashes runs beside the agent");
    assert.equal(hashing.niceness, 10);
    // Ended as it hashes, as one killed for the node's memory is: each hash under way fails, its parts not let go.
    process.kill(hashing.pid, "SIGKILL");
    await assert.rejects(ahead.sha256, /the hashes' process ended with SIGKILL/u);
    await assert.rejects(ahead.through(4 * 1024 ** 3), /the hashes' process ended with SIGKILL/u);
    // The next is hashed by a process made anew, as low.
    const small = join(directory, "small.img");
    writeFileSync(small, Buffer.from("pages"));
    assert.equal(await hashAhead(small).sha256, sha256(Buffer.from("pages")));
    const again = hashesProcess();
    assert.ok(again !== null && again.pid !== hashing.pid, "no process of hashes made anew");
    assert.equal(again.niceness, 10);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test("a runtime's options file gives runsc its shim's flags", () => {
  assert.deepEqual(
    runscFlags([
      "restore_direct = true",
      "# runsc's flags",
      "[runsc_config]",
      '  systemd-cgroup = "true"',
      '  "restore-validate-files" = "all" # every file',
      "",
      "[other]",
      '  debug = "true"',
    ].join("\n")),
    ["--systemd-cgroup=true", "--restore-validate-files=all"],
  );
  assert.throws(() => runscFlags("[runsc_config]\n  debug = true\n"), /\[runsc_config\] holds what is not a string flag: debug = true/u);
});

test("a command is run in a container by its release's runsc's exec, its failure said", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-runsc-exec-"));
  try {
    const releases = fakeReleases(root, [RELEASE]);
    const runsc = makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE });
    await Effect.runPromise(runsc.exec(RELEASE, "container-0", ["bayma", "sandbox-hook", "stop"], 10_000));
    assert.deepEqual(releases.calls(RELEASE).at(-1)?.filter((arg) => !arg.startsWith("--")), ["exec", "container-0", "bayma", "sandbox-hook", "stop"]);
    writeFileSync(join(releases.dirOf(RELEASE), "fail-exec"), "");
    const failed = await Effect.runPromise(Effect.flip(runsc.exec(RELEASE, "container-0", ["bayma", "sandbox-hook", "stop"], 10_000)));
    assert.match(failed.message, /the hook exited 1/u);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's containers are read with the runsc of the release its runtime starts sandboxes with, whichever others are installed", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-runsc-current-"));
  try {
    // An older release beside it, first by name, whose runsc reads nothing.
    const older = "20260921.0-eaucoin.6";
    const releases = fakeReleases(root, [older, RELEASE]);
    writeFileSync(join(releases.dirOf(older), "runsc"), "#!/bin/sh\necho 'not this one' >&2\nexit 1\n");
    releases.runs(CONTAINER, RELEASE, SESSIONS, POD);
    const runsc = makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE });
    assert.deepEqual((await Effect.runPromise(runsc.containers)).map(({ id }) => id), [CONTAINER]);
    assert.equal((await Effect.runPromise(runsc.container(CONTAINER))).release, RELEASE);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("a container whose state names no process of its sandbox, not stopped, is one whose sandbox is gone, but one runsc is still creating, which it names none of either, is not", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-runsc-no-process-"));
  try {
    const releases = fakeReleases(root, [RELEASE]);
    releases.runs(CONTAINER, RELEASE, SESSIONS, POD);
    const runsc = makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE });
    const read = async (status: string, pid: number) => {
      releases.held(CONTAINER, status, pid);
      const failed = await Effect.runPromise(Effect.flip(runsc.container(CONTAINER)));
      return [failed._tag, failed.message];
    };
    for (const [status, pid] of [["running", -1], ["running", 0], ["paused", -1], ["created", -1]] as const) {
      assert.deepEqual(await read(status, pid), ["SandboxGone", `the sandbox of ${CONTAINER} is gone: runsc's state names no process of its sandbox`], `${status} ${pid}`);
    }
    assert.deepEqual(await read("creating", -1), ["RunscError", `runsc state ${CONTAINER} of the node's failed: runsc's state says it is still being created`]);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("a checkpoint under a release that bounds a save's wait for pages still loading gives runsc that wait, SAVE_LOAD_WAIT_SECONDS; one under a release before the first that does gives none", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      for (const [since, flags] of [[RELEASE, [`--load-wait=${SAVE_LOAD_WAIT_SECONDS}s`]], ["20261102.0-eaucoin.10", []]] as const) {
        const here = yield* node(`node-${since}`, { savesWithLoadWaitSince: since, loadingSave: { latestMs: ROOMY_LATEST_MS } });
        yield* here.agent.checkpoint(request("fs-abc"));
        const [checkpointed] = here.releases.calls(RELEASE);
        assert.deepEqual(checkpointed?.slice(4, -3), ["--compression=none", ...flags], `since ${since}`);
      }
    })
  ));

/** A stall window's latest, from a release's ask, that leaves its save's load wait whole (loadWaitOf). */
const ROOMY_LATEST_MS = (SAVE_HOOK_SECONDS + LOAD_WAIT_WATCHDOG_MARGIN_SECONDS + SAVE_LOAD_WAIT_SECONDS + 60) * 1000;

/** The load wait, in seconds, that the runsc command `args` gives, or undefined. */
const loadWaitIn = (args: readonly string[] | undefined): number | undefined => {
  const given = args?.find((arg) => arg.startsWith("--load-wait="));
  return given === undefined ? undefined : Number(/^--load-wait=(\d+)s$/u.exec(given)?.[1]);
};

test("a release's save is given a load wait cut so that it, bayma's save hook's own bound (SAVE_HOOK_SECONDS) and LOAD_WAIT_WATCHDOG_MARGIN_SECONDS end before the latest it may be bounded as its sandbox loads, its wait for the workspace's lock counted, and none where nothing is left; a 3 GiB sandbox's, asked at once, is the full SAVE_LOAD_WAIT_SECONDS, however long the timeout runsc gives its hook", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      // A 3 GiB sandbox: the timeout runsc gives its hook is restoreHookSeconds, near 800 s, more than the limit leaves,
      // which its load wait is not cut by.
      const big = backgroundReadSeconds(3 * 1024 ** 3) * 1000;
      const large = yield* node("node-0", { savesWithLoadWaitSince: RELEASE, backgroundReadMs: big });
      yield* large.agent.checkpoint(request("fs-abc"));
      const [checkpointed] = large.releases.calls(RELEASE).filter((args) => args.includes("checkpoint"));
      assert.ok(restoreHookSeconds(big) > LOADING_SAVE_LATEST_SECONDS - SAVE_LOAD_WAIT_SECONDS, `restoreHookSeconds of a 3 GiB sandbox: ${restoreHookSeconds(big)}`);
      assert.ok(checkpointed?.includes(`--save-restore-exec-timeout=${restoreHookSeconds(big)}s`), `${checkpointed?.join(" ")} gives the hook no timeout of ${restoreHookSeconds(big)} s`);
      assert.equal(loadWaitIn(checkpointed), SAVE_LOAD_WAIT_SECONDS);
      const latestMs = (SAVE_HOOK_SECONDS + LOAD_WAIT_WATCHDOG_MARGIN_SECONDS + 100) * 1000;
      // 100 s left past the hook's bound and the margin, less what the save waits for the workspace, which another
      // checkpoint holds 3 s.
      let held = 1;
      const roomy = yield* node("node-1", {
        savesWithLoadWaitSince: RELEASE,
        loadingSave: { latestMs },
        runsc: (runsc) => ({ ...runsc, checkpoint: (release, options) => (held-- > 0 ? Effect.sleep("3 seconds") : Effect.void).pipe(Effect.andThen(runsc.checkpoint(release, options))) }),
      });
      yield* Effect.all([roomy.agent.checkpoint(request("fs-abc")), Effect.sleep("100 millis").pipe(Effect.andThen(roomy.agent.checkpoint(request("fs-abc"))))], { concurrency: 2 });
      const [first, second] = roomy.releases.calls(RELEASE).filter((args) => args.includes("checkpoint")).map(loadWaitIn);
      assert.ok(first !== undefined && first >= 98 && first <= 100, `the first save's load wait: ${first} s, want the 100 s left`);
      assert.ok(second !== undefined && second >= 95 && second <= 97, `the second save's load wait: ${second} s, want the 100 s left less the 3 s it waited for the workspace`);
      // None left.
      const tight = yield* node("node-2", { savesWithLoadWaitSince: RELEASE, loadingSave: { latestMs: latestMs - 100_000 } });
      yield* tight.agent.checkpoint(request("fs-abc"));
      assert.equal(loadWaitIn(tight.releases.calls(RELEASE)[0]), undefined);
    })
  ));

test("a checkpoint saves the sandbox with its release's runsc, uploads its image under its digest, checks the bucket holds it as put, then writes its manifest and commits it", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const first = yield* here.agent.checkpoint(request("fs-abc"));
      const staged = join(here.cacheDir, "main", "fs-abc", "layers", `.${first.snapshot}`);
      // Its image verified, as a restore of it here would be, beside its upload, from a copy of its own, gone after.
      const [verified, ...more] = here.releases.calls(RELEASE).slice(3);
      assert.deepEqual([verified?.slice(0, -1), more], [[`--root=${RUNSC_ROOT}`, "--systemd-cgroup=true", "image", "verify", "--host"], []]);
      assert.ok(verified?.at(-1)?.startsWith(join(here.cacheDir, ".inspect", "main.fs-abc.chain-")) && !existsSync(verified.at(-1) ?? ""));
      assert.deepEqual(JSON.parse(readFileSync(join(here.cacheDir, "main", "fs-abc", "verified.json"), "utf8")), { release: RELEASE, digests: first.layers.map(({ digest }) => digest) });
      assert.deepEqual(here.releases.calls(RELEASE).slice(0, 3), [
        [
          `--root=${RUNSC_ROOT}`,
          "--systemd-cgroup=true",
          "checkpoint",
          `--image-path=${staged}`,
          "--compression=none",
          "--save-restore-exec-argv=node --no-memory-reducer --expose-gc /opt/bayma/bayma.js sandbox-hook --state-dir /attach/ws/home/.bayma",
          // As long as a restore of it may take to read its pages (BACKGROUND_READ_MS), and the hook's own 30 s.
          "--save-restore-exec-timeout=1830s",
          CONTAINER,
        ],
        [`--root=${RUNSC_ROOT}`, "--systemd-cgroup=true", "image", "inspect", "--json", staged],
        [`--root=${RUNSC_ROOT}`, "--systemd-cgroup=true", "image", "layers", staged],
      ]);
      const [image] = first.layers;
      assert.ok(image);
      const directory = join(here.cacheDir, "main", "fs-abc", "layers", image.digest);
      // Its digest is its pages metadata's but for the page hashes after it, as runsc's is.
      assert.equal(image.digest, sha256(readFileSync(join(directory, "pages_meta.img"), "utf8").split("\n")[0] ?? ""));
      const { pauseMs, uploadMs, takenAt, snapshot, ...rest } = first;
      assert.match(snapshot, new RegExp(`^${SNAPSHOT_ID}$`, "u"));
      assert.ok(pauseMs >= 0 && uploadMs >= 0 && Date.parse(takenAt) <= Date.now());
      const files = filesOf(directory);
      assert.deepEqual(rest, {
        environment: "main",
        workspace: "fs-abc",
        release: RELEASE,
        cpuFeatures: ["sse", "avx"],
        podTemplate: POD_TEMPLATE,
        layers: [{ digest: image.digest, files }],
        bytes: files.reduce((sum, { bytes }) => sum + bytes, 0),
        pod: POD,
        durability: "store",
      });
      const prefix = `main/fs-abc/layers/${image.digest}`;
      // Its image's files, each then looked at, then its manifest, then the commit.
      assert.deepEqual(headsSorted(writes(s3.requests)), headsSorted([
        ...IMAGE_FILES.map((path) => `PUT ${prefix}/${path}`),
        ...IMAGE_FILES.map((path) => `HEAD ${prefix}/${path}`),
        `PUT main/fs-abc/manifests/${snapshot}.json`,
        "PUT main/fs-abc/current.json",
      ]));
      assert.deepEqual(JSON.parse(s3.objects.get("main/fs-abc/current.json")?.toString() ?? ""), first);
      assert.deepEqual(JSON.parse(s3.objects.get(`main/fs-abc/manifests/${snapshot}.json`)?.toString() ?? ""), first);
      assert.deepEqual(yield* here.agent.current({ environment: "main", workspace: "fs-abc" }), first);
      // The cache holds its image, and its manifest beside it.
      assert.deepEqual(imagesOf(here, "fs-abc"), [image.digest]);
      assert.deepEqual(JSON.parse(readFileSync(join(here.cacheDir, "main", "fs-abc", "manifest.json"), "utf8")), first);

      // Another workspace's snapshot is its own; the next of a sandbox restored from none is whole too, and current.
      const other = yield* here.agent.checkpoint(request("fs-other"));
      const second = yield* here.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      assert.equal(second.layers.length, 1);
      assert.notEqual(second.layers[0]?.digest, image.digest);
      assert.deepEqual(yield* here.agent.current({ environment: "main", workspace: "fs-abc" }), second);
      assert.deepEqual(imagesOf(here, "fs-abc"), [image.digest, second.layers[0]?.digest].sort());
      assert.deepEqual(yield* here.agent.current({ environment: "main", workspace: "fs-other" }), other);
    })
  ));

test("the checkpoint of a sandbox restored from a snapshot, which tracks its writes, is a delta of that snapshot's image, which it refers to; whole otherwise", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const base = yield* taker.agent.checkpoint(request("fs-abc"));
      const [baseImage] = base.layers;
      assert.ok(baseImage);
      // Restored on another node, its sandbox resumed there.
      const there = yield* node("node-2");
      const restored = () =>
        Effect.gen(function*() {
          const { manifest } = yield* preparing(there.agent, workspace);
          yield* there.agent.spend(workspace, manifest.snapshot);
          yield* there.agent.resume(resumeRequest(manifest.snapshot));
        });
      yield* restored();
      // Read from the bucket as it was restored, its image fetched into the cache meanwhile.
      yield* fetched(there, base);
      const asked = s3.requests.length;
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const saved = there.releases.calls(RELEASE).findLast((args) => args.includes("checkpoint"));
      assert.ok(saved?.includes(`--parent-image-path=${join(there.cacheDir, "main", "fs-abc", "layers", baseImage.digest)}`));
      const [own, ...layers] = delta.layers;
      assert.ok(own);
      assert.deepEqual(layers, base.layers);
      assert.equal(delta.bytes, own.files.reduce((sum, { bytes }) => sum + bytes, 0) + base.bytes);
      // Only its own image goes up; the one it refers to is looked at, as it was put.
      assert.deepEqual(headsSorted(writes(s3.requests.slice(asked))), headsSorted([
        ...IMAGE_FILES.map((path) => `PUT main/fs-abc/layers/${own.digest}/${path}`),
        ...IMAGE_FILES.map((path) => `HEAD main/fs-abc/layers/${own.digest}/${path}`),
        ...IMAGE_FILES.map((path) => `HEAD main/fs-abc/layers/${baseImage.digest}/${path}`),
        `PUT main/fs-abc/manifests/${delta.snapshot}.json`,
        "PUT main/fs-abc/current.json",
      ]));
      // Restored on a third node, it is read from the bucket, its own image and its layers each under its digest.
      const third = yield* node("node-3");
      const remote = yield* preparing(third.agent, workspace);
      assert.equal(remote.source, "bucket");
      const { files, mode, options } = goferOptionsOf(remote.imagePath);
      assert.deepEqual([files, mode], [["s3_opts.json"], "600"]);
      // Through the node agent's proxy of the bucket, by a token of the restore's own: none of the bucket's credentials.
      const { credentials, ...where } = options as { credentials: { access_key_id: string; secret_access_key: string } };
      assert.deepEqual(where, {
        endpoint: third.storeProxy.endpoint,
        region: "us-east-1",
        bucket: "snapshots",
        object_prefix: `main/fs-abc/layers/${own.digest}/`,
        layers_prefix: "main/fs-abc/layers/",
        addressing: "path",
        read_parallel: 16,
      });
      assert.match(credentials.access_key_id, /^ALASIO[0-9A-F]{20}$/u);
      assert.equal(Buffer.from(credentials.secret_access_key, "base64url").length, 32);
      assert.ok(!JSON.stringify(options).includes(CREDENTIALS.secretAccessKey) && !JSON.stringify(options).includes(CREDENTIALS.accessKeyId));
      // Restored there again once its images are fetched, from the cache: both images, its own, and the one it refers to where runsc finds it.
      yield* fetched(third, delta);
      const prepared = yield* preparing(third.agent, workspace);
      assert.equal(prepared.source, "cache");
      assert.deepEqual(readdirSync(prepared.imagePath).sort(), [...IMAGE_FILES, "layers"].sort());
      assert.equal(readlinkSync(join(prepared.imagePath, "layers", baseImage.digest)), join("..", "..", "layers", baseImage.digest));
      assert.deepEqual(filesOf(join(prepared.imagePath, "layers", baseImage.digest)), baseImage.files);
      assert.deepEqual(filesOf(prepared.imagePath), own.files);

      // A sandbox that does not track its writes, as one started before its runtime's options said to, is saved whole.
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, false);
      yield* restored();
      assert.equal((yield* there.agent.checkpoint(request("fs-abc"))).layers.length, 1);
      // So is one whose base this node's cache no longer holds.
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD);
      yield* restored();
      rmSync(join(there.cacheDir, "main", "fs-abc", "layers"), { recursive: true });
      assert.equal((yield* there.agent.checkpoint(request("fs-abc"))).layers.length, 1);
      // And one of a sandbox restored from none.
      assert.equal((yield* there.agent.checkpoint(request("fs-abc", OTHER_CONTAINER))).layers.length, 1);
    })
  ));

test("a checkpoint looks at the files of its own image and of those it refers to in the bucket at once, and a restore from the bucket at those of every image of its chain, each look a round trip to the store", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      // Restored on another node, its next snapshot there a delta of it: a chain of two images.
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* fetched(there, base);
      // Every head of the store's takes as long as S3 Standard's first byte.
      s3.headDelayMs = 150;
      s3.forgetMostHeading();
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      assert.equal(delta.layers.length, 2);
      const files = delta.layers.flatMap(({ digest, files }) => files.map(({ path }) => `HEAD main/fs-abc/layers/${digest}/${path}`));
      assert.equal(s3.mostHeading(), files.length);
      // Restored on a third node from the bucket.
      const third = yield* node("node-3");
      const asked = s3.requests.length;
      s3.forgetMostHeading();
      assert.equal((yield* preparing(third.agent, workspace)).source, "bucket");
      assert.deepEqual(s3.requests.slice(asked).filter((each) => each.startsWith("HEAD")).toSorted(), files.toSorted());
      assert.equal(s3.mostHeading(), files.length);
    })
  ));

test("a checkpoint taken in one pass uploads its image's files all at once, each with the SHA-256 of what it holds, looks at nothing in the bucket before it commits, and writes its manifest beside its commit; then it looks at the images it refers to, each the bucket lost put again from the cache", () =>
  added("alasio.node_agent.checkpoint.layer_checks", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
        const [baseImage] = base.layers;
        assert.ok(baseImage);
        // Restored on another node, whose checkpoints are taken in one pass, its image fetched into the cache there.
        const there = yield* node("node-2", { onePassSaves: true });
        const restored = Effect.gen(function*() {
          const { manifest } = yield* preparing(there.agent, workspace);
          yield* there.agent.spend(workspace, manifest.snapshot);
          yield* there.agent.resume(resumeRequest(manifest.snapshot));
        });
        yield* restored;
        yield* fetched(there, base);
        // Its pages' upload held until the others have gone: they go beside it.
        let pagesHeld = (): void => {};
        s3.holdPut = (key) => (key.endsWith("/pages.img") ? new Promise<void>((resolve) => (pagesHeld = resolve)) : null);
        const asked = s3.requests.length;
        const since = ended().length;
        const taking = yield* Effect.forkChild(there.agent.checkpoint(request("fs-abc")));
        const together = yield* Effect.promise(async () => {
          while (s3.requests.slice(asked).filter((each) => each.startsWith("PUT ")).length < IMAGE_FILES.length) await new Promise((resolve) => setTimeout(resolve, 10));
        }).pipe(Effect.timeout("5 seconds"), Effect.result);
        pagesHeld();
        s3.holdPut = () => null;
        const delta = yield* Fiber.join(taking);
        assert.ok(together._tag === "Success", `its files went up one after another: ${s3.requests.slice(asked).join(", ")}`);
        const [own, ...layers] = delta.layers;
        assert.ok(own);
        assert.deepEqual(layers, base.layers);
        // Each of its files as the cache holds it, with the ETag the bucket answered.
        assert.deepEqual(own.files, filesOf(join(there.cacheDir, "main", "fs-abc", "layers", own.digest)));
        assert.equal(delta.durability, "store");
        // Its own files went up, then its manifest and its commit, at once: no look at the bucket before.
        const committing = writes(s3.requests.slice(asked, s3.requests.indexOf("PUT main/fs-abc/current.json", asked) + 1));
        assert.deepEqual(committing.toSorted(), [
          ...IMAGE_FILES.map((path) => `PUT main/fs-abc/layers/${own.digest}/${path}`),
          `PUT main/fs-abc/manifests/${delta.snapshot}.json`,
          "PUT main/fs-abc/current.json",
        ].toSorted());
        assert.deepEqual(JSON.parse(s3.objects.get(`main/fs-abc/manifests/${delta.snapshot}.json`)?.toString() ?? ""), delta);
        assert.deepEqual(yield* there.agent.current(workspace), delta);
        // After it, what it refers to looked at, in a trace of its own.
        yield* Effect.promise(() => endedLater("alasio.node_agent.checkpoint.check", since));
        assert.deepEqual(
          s3.requests.slice(asked).filter((each) => each.startsWith("HEAD")).toSorted(),
          IMAGE_FILES.map((path) => `HEAD main/fs-abc/layers/${baseImage.digest}/${path}`).toSorted(),
        );

        // Its base's pages lost from the bucket, the next of a sandbox restored from it is committed all the same, and
        // they are put again from the cache once it is.
        const lost = `main/fs-abc/layers/${baseImage.digest}/pages.img`;
        const pages = s3.objects.get(lost);
        s3.objects.delete(lost);
        yield* restored;
        const again = ended().length;
        const next = yield* there.agent.checkpoint(request("fs-abc"));
        assert.deepEqual(next.layers.slice(1), delta.layers);
        yield* Effect.promise(() => endedLater("alasio.node_agent.checkpoint.check", again));
        assert.deepEqual(s3.objects.get(lost), pages);
      }).pipe(Effect.provide(TracingLayer))
    )
  ).then((counted) =>
    assert.deepEqual(counted, {
      "alasio.node_agent.checkpoint.layer_check.outcome=held": 2,
      "alasio.node_agent.checkpoint.layer_check.outcome=put again": 1,
    })
  ));

test("a checkpoint syncs its image to the node's disk, each of its files, its directory and the one that holds it, before it commits it", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      // Each sync of a file or a directory, by its inode, and how many requests the bucket had been asked as it was.
      const synced = new Map<bigint, number>();
      const handle = yield* Effect.promise(() => openFile(join(here.cacheDir, "..", "probe"), "w"));
      const prototype = Object.getPrototypeOf(handle) as { sync: (this: { readonly fd: number }) => Promise<void> };
      yield* Effect.promise(() => handle.close());
      const original = prototype.sync;
      yield* Effect.acquireRelease(
        Effect.sync(() => {
          prototype.sync = function() {
            synced.set(fstatSync(this.fd, { bigint: true }).ino, s3.requests.length);
            return original.call(this);
          };
        }),
        () => Effect.sync(() => void (prototype.sync = original)),
      );
      const { layers: [image], snapshot } = yield* here.agent.checkpoint(request("fs-abc"));
      assert.ok(image);
      const committed = s3.requests.indexOf("PUT main/fs-abc/current.json");
      const layersDir = join(here.cacheDir, "main", "fs-abc", "layers");
      const directory = join(layersDir, image.digest);
      for (const path of [...IMAGE_FILES.map((file) => join(directory, file)), directory, layersDir]) {
        const at = synced.get(statSync(path, { bigint: true }).ino);
        assert.ok(at !== undefined && at <= committed, `${path} was not synced before the commit of ${snapshot}`);
      }
    })
  ));

test("a restore from the bucket under a release that checks its files itself looks at none of them, its checkpoint gofer told each file's ETag, its own image's by its path and its layers' under theirs; under one before, each is looked at, and the gofer told none", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      // Restored on another node, its next snapshot there a delta of it: a chain of two images.
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* fetched(there, base);
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const [own, layer] = delta.layers;
      assert.ok(own && layer);
      const heads = (asked: number) => s3.requests.slice(asked).filter((each) => each.startsWith("HEAD"));
      // Restored from the bucket by a release that checks the files itself: none looked at.
      const checking = yield* node("node-3", { restoresWithETagsSince: RELEASE });
      let asked = s3.requests.length;
      const checked = yield* preparing(checking.agent, workspace);
      assert.equal(checked.source, "bucket");
      assert.deepEqual(heads(asked), []);
      assert.deepEqual(goferOptionsOf(checked.imagePath).options["etags"], Object.fromEntries([
        ...own.files.map(({ path, etag }) => [path, etag]),
        ...layer.files.map(({ path, etag }) => [`layers/${layer.digest}/${path}`, etag]),
      ]));
      // By one before it, each is looked at, and the gofer, which would refuse them, is told no ETags.
      const before = yield* node("node-4", { restoresWithETagsSince: "20260921.0-eaucoin.9" });
      asked = s3.requests.length;
      const looked = yield* preparing(before.agent, workspace);
      assert.equal(looked.source, "bucket");
      assert.deepEqual(heads(asked).toSorted(), delta.layers.flatMap(({ digest, files }) => files.map(({ path }) => `HEAD main/fs-abc/layers/${digest}/${path}`)).toSorted());
      assert.equal(goferOptionsOf(looked.imagePath).options["etags"], undefined);
    })
  ));

test("a cached image that is not what its manifest says is read again from the bucket, it alone, the snapshot's others kept as they are", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const base = yield* taker.agent.checkpoint(request("fs-abc"));
      const [baseImage] = base.layers;
      assert.ok(baseImage);
      // Restored on another node, its next snapshot there a delta of it: two images, both in that node's cache.
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      // A delta once its base is fetched into the cache, as a checkpoint waits on no download.
      yield* fetched(there, base);
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const [own] = delta.layers;
      assert.ok(own);
      assert.deepEqual(delta.layers.slice(1), base.layers);
      yield* fetched(there, delta);
      // Its base, looked at after its own image, changed on the disk: read from the bucket as
      // the restore goes, and the base alone fetched into the cache again.
      writeFileSync(join(there.cacheDir, "main", "fs-abc", "layers", baseImage.digest, "pages_meta.img"), "changed on the disk");
      const asked = s3.requests.length;
      const prepared = yield* preparing(there.agent, workspace);
      assert.deepEqual([prepared.manifest, prepared.source], [delta, "bucket"]);
      yield* fetched(there, delta);
      assert.deepEqual(s3.requests.slice(asked).filter((each) => each.startsWith("GET main/fs-abc/layers/")), baseImage.files.map(({ path }) => `GET main/fs-abc/layers/${baseImage.digest}/${path}`));
      const layers = join(there.cacheDir, "main", "fs-abc", "layers");
      assert.deepEqual([filesOf(join(layers, own.digest)), filesOf(join(layers, baseImage.digest))], [own.files, baseImage.files]);
      // The delta was of the base it was restored from.
      assert.deepEqual(manifest, base);
    })
  ));

test("a snapshot is verified by runsc as the cache stages it, which its prepare takes, or else as it is prepared; one of a release before the bucket's has its images read again from the bucket where those the cache held fail it, and is refused where those fail it too", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      // Fetched into the cache first, as a release before restoresFromBucketSince is.
      const OLDER = "20260921.0-eaucoin.6";
      const taker = yield* node("node-1", { releases: [OLDER] });
      const base = yield* taker.agent.checkpoint(request("fs-abc"));
      const [baseImage] = base.layers;
      assert.ok(baseImage);
      const there = yield* node("node-2", { releases: [OLDER] });
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const [own] = delta.layers;
      assert.ok(own);
      const verified = () => there.releases.calls(OLDER).filter((args) => args.includes("verify"));
      // Verified as the cache staged it, from a copy of its own; prepared from the cache, verified no more.
      const staged = verified().length;
      assert.ok(verified().at(-1)?.at(-1)?.startsWith(join(there.cacheDir, ".inspect", "main.fs-abc.chain-")));
      const prepared = yield* preparing(there.agent, workspace);
      assert.deepEqual([prepared.source, verified().length], ["cache", staged]);
      // Staged where nothing says it was verified, as by an agent before this one: verified as it is prepared.
      rmSync(join(there.cacheDir, "main", "fs-abc", "verified.json"));
      assert.deepEqual(yield* preparing(there.agent, workspace), prepared);
      assert.deepEqual(verified().at(-1)?.slice(-4), ["image", "verify", "--host", prepared.imagePath]);
      // Its base's pages metadata changed in place as its stamp does not see, its size and times kept, as a disk that rots changes it.
      const meta = join(there.cacheDir, "main", "fs-abc", "layers", baseImage.digest, "pages_meta.img");
      const written = readFileSync(meta, "utf8");
      writeFileSync(meta, written.replace(/"state":"(.)/u, (_, first: string) => `"state":"${first === "0" ? "1" : "0"}`));
      yield* there.cache.stamp("main", "fs-abc", baseImage.digest, baseImage.files);
      const asked = s3.requests.length;
      assert.deepEqual(yield* preparing(there.agent, workspace), { ...prepared, source: "bucket" });
      const downloaded = s3.requests.slice(asked).filter((each) => each.startsWith("GET main/fs-abc/layers/"));
      assert.deepEqual(downloaded.toSorted(), [own, baseImage].flatMap(({ digest, files }) => files.map(({ path }) => `GET main/fs-abc/layers/${digest}/${path}`)).toSorted());
      assert.equal(readFileSync(meta, "utf8"), written);
      // What runsc does not verify, read from the bucket, is no snapshot to restore, and goes from the cache.
      writeFileSync(join(there.releases.dirOf(OLDER), "verify-status"), "3 Image of digest mismatch");
      assert.equal(failure(yield* Effect.exit(preparing(there.agent, workspace))), "the snapshot of main/fs-abc is corrupt: runsc image verify exited 3: Image of digest mismatch");
      assert.equal(cachesAny(there, "fs-abc"), false);
    })
  ));

/** An image of `bytes` bytes, in one file, as a manifest says it. */
const imageOf = (digit: string, bytes: number): Image => ({ digest: digit.repeat(64), files: [{ path: "pages.img", bytes, sha256: "0".repeat(64), etag: '"0"' }] });

test("a snapshot is compacted once its deltas together are as large as its base, one is more than half of it, or it reads from more than 16 images", () => {
  const base = imageOf("a", 4096);
  assert.equal(compactionDue([base]), null);
  assert.equal(compactionDue([imageOf("b", 512), base, imageOf("c", 512)]), null);
  // Its base is its largest image, wherever runsc lists it.
  assert.equal(compactionDue([imageOf("b", 2048), imageOf("c", 2048), base]), "its deltas are 4096 bytes together, as large as its base's 4096");
  assert.equal(compactionDue([base, imageOf("b", 2049)]), "a delta of 2049 bytes is more than half its base's 4096");
  assert.equal(compactionDue([base, imageOf("b", 2048)]), null);
  const deep = [base, ...Array.from({ length: MAX_CHAIN_DEPTH }, (_, index) => imageOf(index.toString(16), 1))];
  assert.equal(compactionDue(deep.slice(0, MAX_CHAIN_DEPTH)), null);
  assert.equal(compactionDue(deep), "it reads from 17 images, more than 16");
  // With an image to be added to it, as a delta about to be taken would be: it counts to its depth alone.
  assert.equal(compactionDue(deep.slice(0, MAX_CHAIN_DEPTH - 1), 1), null);
  assert.equal(compactionDue(deep.slice(0, MAX_CHAIN_DEPTH), 1), "it reads from 17 images, more than 16");
  assert.equal(compactionDue([base], 1), null);
  assert.equal(compactionDue([base, imageOf("b", 2048), imageOf("c", 2048)], 1), "its deltas are 4096 bytes together, as large as its base's 4096");
});

test("a snapshot taken live is taken whole where a delta of its parent would make a chain due to be compacted, so the chain of a sandbox saved live as long as it runs is bounded", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const here = yield* node("node-1");
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      // Saved live every so often as its exec runs on, each save's delta of 512 bytes, its base 4096.
      const taken: Manifest[] = [];
      for (let count = 0; count < 12; count++) taken.push(yield* here.agent.checkpoint(live("fs-abc")));
      const cut = taken.findIndex(({ layers }, index) => index > 0 && layers.length === 1);
      assert.ok(cut > 1, `no snapshot was taken whole: ${taken.map(({ layers }) => layers.length).join(", ")}`);
      // Each a delta of the one before, until a delta of the last would make a chain due, as the one cut is.
      for (const [index, { layers }] of taken.slice(0, cut).entries()) assert.deepEqual(layers.slice(1), taken[index - 1]?.layers ?? []);
      assert.equal(compactionDue(taken[cut - 2]?.layers ?? [], 1), null);
      assert.notEqual(compactionDue(taken[cut - 1]?.layers ?? [], 1), null);
      // The one after is a delta of the one taken whole.
      assert.deepEqual(taken[cut + 1]?.layers.slice(1), taken[cut]?.layers);
      assert.ok(taken.every(({ layers }) => layers.length <= MAX_CHAIN_DEPTH));
    })
  ));

/** The workspace's current snapshot, once it is one compacted from `from`. */
const compactedFrom = (agent: NodeAgent, from: string) =>
  agent.current({ environment: "main", workspace: "fs-abc" }).pipe(
    Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (manifest) => manifest?.compactedFrom === from }),
    Effect.timeout("10 seconds"),
  );

test("a release's snapshot whose chain is due is compacted into one image, at the node's lowest priority, which becomes current and the next delta's base", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const taker = yield* node("node-1");
        yield* taker.agent.checkpoint(request("fs-abc"));
        const there = yield* node("node-2");
        const restored = () =>
          Effect.gen(function*() {
            const { manifest } = yield* preparing(there.agent, workspace);
            yield* there.agent.spend(workspace, manifest.snapshot);
            yield* there.agent.resume(resumeRequest(manifest.snapshot));
            yield* fetched(there, manifest);
          });
        yield* restored();
        // The sandbox wrote over as much as its base holds.
        writeFileSync(join(there.releases.dirOf(RELEASE), "delta-pages-bytes"), "4096");
        const delta = yield* there.agent.checkpoint(request("fs-abc"));
        assert.equal(delta.layers.length, 2);
        const compacted = yield* compactedFrom(there.agent, delta.snapshot);
        assert.ok(compacted);
        // Its id sorts right after that of the one it is compacted from, whose next, saved meanwhile elsewhere, is later than both.
        const at = ({ snapshot }: Manifest) => Date.parse(snapshot.replace(/^(\d{4})(\d\d)(\d\dT\d\d)(\d\d)(\d\d)(\d{3}Z)-.*$/u, "$1-$2-$3:$4:$5.$6"));
        assert.equal(at(compacted), at(delta) + 1);
        const [own] = delta.layers;
        assert.ok(own);
        const layersDir = join(there.cacheDir, "main", "fs-abc", "layers");
        const staged = join(layersDir, `.${compacted.snapshot}`);
        assert.deepEqual(there.releases.calls(RELEASE).find((args) => args.includes("compact")), [
          `--root=${RUNSC_ROOT}`,
          "--systemd-cgroup=true",
          "image",
          "compact",
          `--output=${staged}`,
          `--layer-path=${layersDir}`,
          "--working-set-first",
          join(layersDir, own.digest),
        ]);
        assert.equal(readFileSync(join(there.releases.dirOf(RELEASE), "compact-priority"), "utf8"), "19");
        // One image, of the delta's memory and its base's, in place of both; the same sandbox at the same moment.
        const [image] = compacted.layers;
        assert.ok(image);
        assert.equal(compacted.layers.length, 1);
        assert.equal(image.files.find(({ path }) => path === "pages.img")?.bytes, 8192);
        assert.ok(compacted.snapshot > delta.snapshot);
        const { snapshot: _snapshot, layers: _layers, bytes, uploadMs: _uploadMs, compactedFrom: from, ...same } = compacted;
        const { snapshot: _from, layers: _chain, bytes: _bytes, uploadMs: _taken, ...was } = delta;
        assert.deepEqual(same, was);
        assert.equal(from, delta.snapshot);
        assert.equal(bytes, image.files.reduce((sum, file) => sum + file.bytes, 0));
        assert.deepEqual(filesOf(join(layersDir, image.digest)), image.files);
        // Committed as a checkpoint commits: the delta's manifest kept beside it, which a restore that read it reads within the grace.
        assert.deepEqual(JSON.parse(s3.objects.get(`main/fs-abc/manifests/${compacted.snapshot}.json`)?.toString() ?? ""), compacted);
        assert.ok(s3.objects.has(`main/fs-abc/manifests/${delta.snapshot}.json`));
        assert.deepEqual(JSON.parse(readFileSync(join(there.cacheDir, "main", "fs-abc", "manifest.json"), "utf8")), compacted);
        assert.deepEqual(readdirSync(layersDir).filter((name) => name.startsWith(".")), []);
        // Then recorded beside the workspace's files, for the gateway's restore of the workspace released into the delta.
        yield* Effect.sync(() => there.compacted.recorded.length).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count > 0 }), Effect.timeout("10 seconds"));
        assert.deepEqual(there.compacted.recorded, [{ ref: workspace, from: delta.snapshot, manifest: compacted }]);
        // Restored elsewhere, it reads one image; the next delta of the sandbox restored is of that image.
        const third = yield* node("node-3");
        const prepared = yield* preparing(third.agent, workspace);
        assert.equal(goferOptionsOf(prepared.imagePath).options["object_prefix"], `main/fs-abc/layers/${image.digest}/`);
        writeFileSync(join(there.releases.dirOf(RELEASE), "delta-pages-bytes"), "512");
        yield* restored();
        const next = yield* there.agent.checkpoint(request("fs-abc"));
        assert.deepEqual(next.layers.slice(1).map(({ digest }) => digest), [image.digest]);
        assert.ok(there.releases.calls(RELEASE).findLast((args) => args.includes("checkpoint"))?.includes(`--parent-image-path=${join(layersDir, image.digest)}`));
        // Small, it is not compacted.
        yield* Effect.sleep("200 millis");
        assert.deepEqual(yield* there.agent.current(workspace), next);
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=compacted": 1 })));

test("a compaction whose record beside the workspace's files cannot be written, as one whose agent stops between its commit and its record leaves it, stands committed, the snapshot it was compacted from kept for the restore that reads it", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const taker = yield* node("node-1");
        yield* taker.agent.checkpoint(request("fs-abc"));
        const there = yield* node("node-2");
        const { manifest } = yield* preparing(there.agent, workspace);
        yield* there.agent.spend(workspace, manifest.snapshot);
        yield* there.agent.resume(resumeRequest(manifest.snapshot));
        yield* fetched(there, manifest);
        there.compacted.fails = true;
        writeFileSync(join(there.releases.dirOf(RELEASE), "delta-pages-bytes"), "4096");
        const delta = yield* there.agent.checkpoint(request("fs-abc"));
        const compacted = yield* compactedFrom(there.agent, delta.snapshot);
        assert.ok(compacted);
        yield* Effect.sleep("200 millis");
        assert.deepEqual(there.compacted.recorded, []);
        // What the workspace was released into is kept by a collection as long as the compacted one is its latest, and
        // restores: the same sandbox at the same moment, in two images.
        const kept = yield* there.agent.collect(workspace);
        assert.ok(delta.layers.every(({ digest }) => kept.includes(digest)), `${kept.join(", ")} keeps not every image of ${delta.snapshot}`);
        const third = yield* node("node-3");
        assert.equal((yield* third.agent.prepare({ ...workspace, manifest: delta })).source, "bucket");
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=compacted": 1 })));

/** The names of `spans`, in their order. */
const namesOf = (spans: readonly ReadableSpan[]): string[] => spans.map(({ name }) => name);

/** Of `steps`, a checkpoint's, the names of those that run in turn: not runsc's verification nor the image's sync to the disk, which run beside its upload. */
const inTurn = (steps: readonly ReadableSpan[]): string[] =>
  namesOf(steps).filter((name) => name !== "alasio.node_agent.checkpoint.verify" && name !== "alasio.node_agent.checkpoint.sync");

test("a checkpoint is traced step by step: its wait for the workspace, runsc's save and the pause it took, its image's inspection and layers, its cache, its files' digests, each file's upload, what it refers to looked at in the bucket, runsc's verification and the image's sync beside, and the commit that makes it durable", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const manifest = yield* here.agent.checkpoint(request("fs-abc"));
      const steps = childrenOf(endedSpan("alasio.node_agent.checkpoint"));
      const step = (name: string) => steps.find((span) => span.name === `alasio.node_agent.checkpoint.${name}`);
      assert.deepEqual(inTurn(steps), ["lock", "runsc", "inspect", "layers", "cache", "digest", "upload", "heads", "commit"].map((name) => `alasio.node_agent.checkpoint.${name}`));
      assert.ok(step("verify") && step("sync"));
      assert.ok(steps.every((span) => span.attributes["alasio.sandbox.name"] === "fs-abc"));
      assert.equal(typeof step("runsc")?.attributes["alasio.snapshot.run_ms"], "number");
      assert.equal(endedSpan("alasio.node_agent.checkpoint").attributes["alasio.snapshot.pause_ms"], manifest.pauseMs);
      const upload = step("upload");
      assert.ok(upload);
      const [image] = manifest.layers;
      assert.deepEqual(
        childrenOf(upload).map((span) => [span.name, span.attributes["alasio.snapshot.file"], span.attributes["alasio.snapshot.bytes"]]),
        image?.files.map(({ path, bytes }) => ["alasio.node_agent.checkpoint.upload.put", path, bytes]),
      );

      // In one pass, its files hashed as they upload, with nothing looked at before the commit.
      const onePass = yield* node("node-2", { onePassSaves: true });
      const taken = yield* onePass.agent.checkpoint(request("fs-other"));
      const passSteps = childrenOf(endedSpan("alasio.node_agent.checkpoint"));
      assert.deepEqual(inTurn(passSteps), ["lock", "runsc", "inspect", "layers", "cache", "upload", "commit"].map((name) => `alasio.node_agent.checkpoint.${name}`));
      const passUpload = passSteps.find((span) => span.name === "alasio.node_agent.checkpoint.upload");
      assert.ok(passUpload);
      assert.deepEqual(
        childrenOf(passUpload).map((span) => [span.name, span.attributes["alasio.snapshot.file"], span.attributes["alasio.snapshot.bytes"]]).toSorted(),
        taken.layers[0]?.files.map(({ path, bytes }) => ["alasio.node_agent.checkpoint.upload.put", path, bytes]).toSorted(),
      );
    }).pipe(Effect.provide(TracingLayer))
  ));

test("a checkpoint under a release that writes its summary reads its image's description and layers from it, running neither runsc image inspect nor runsc image layers, and removes it; one whose summary is not there fails, as one runsc did not describe", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const there = yield* node("node-2", { savesSummarySince: RELEASE });
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* fetched(there, base);
      // The CPU features it was saved with, as its summary alone says them.
      writeFileSync(join(there.releases.dirOf(RELEASE), "summary-cpu-features"), "sse,avx,avx512f");
      const since = there.releases.calls(RELEASE).length;
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const calls = there.releases.calls(RELEASE).slice(since);
      const [checkpointed] = calls.filter((args) => args.includes("checkpoint"));
      const summary = checkpointed?.find((arg) => arg.startsWith("--summary-file="))?.slice("--summary-file=".length);
      assert.ok(summary?.startsWith(join(there.cacheDir, "main", "fs-abc", "layers", ".")) && summary.endsWith(".summary.json"), checkpointed?.join(" "));
      assert.deepEqual(calls.filter((args) => args.includes("image")).map((args) => args.slice(2, 4).join(" ")), ["image verify"]);
      assert.deepEqual(delta.cpuFeatures, ["sse", "avx", "avx512f"]);
      // What its summary says of its save, its pause split into its phases, on its span, but what it says null.
      const said = endedSpan("alasio.node_agent.checkpoint").attributes;
      assert.deepEqual(
        ["save.pause_ms", "save.prepare_save_ms.tmpfs", "save.prepare_save_ms.unsavable_mappings", "save.network_pause_ms", "save.kernel_ms", "save.memory_files_ms", "save.overall_ms", "save.kernel_objects", "pages.written_bytes", "save.split_fs_ms", "save.gc_ms"].map((key) => said[`alasio.snapshot.summary.${key}`]),
        [1.5, 0.2, 0.1, 0.3, 0.7, 0.4, 1.4, 1200, 4096, undefined, undefined],
      );
      assert.deepEqual(delta.layers.slice(1), base.layers);
      assert.equal(existsSync(summary ?? ""), false);
      // One under a release before the first that writes one is described by runsc as before.
      const before = yield* node("node-3", { savesSummarySince: "20261102.0-eaucoin.11" });
      const asked = before.releases.calls(RELEASE).length;
      yield* before.agent.checkpoint(request("fs-other"));
      const described = before.releases.calls(RELEASE).slice(asked);
      assert.equal(endedSpan("alasio.node_agent.checkpoint").attributes["alasio.snapshot.summary.save.pause_ms"], undefined);
      assert.ok(!described.find((args) => args.includes("checkpoint"))?.some((arg) => arg.startsWith("--summary-file=")));
      assert.deepEqual(described.filter((args) => args.includes("inspect") || args.includes("layers")).map((args) => args.slice(2, 4).join(" ")), ["image inspect", "image layers"]);
      // Its summary not written: the checkpoint fails, what it staged gone.
      writeFileSync(join(there.releases.dirOf(RELEASE), "no-summary"), "");
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD);
      assert.match(failure(yield* Effect.exit(there.agent.checkpoint(request("fs-abc")))), /checkpoint --summary-file of 20260921\.0-eaucoin\.8 failed: its summary is not one: .*ENOENT/u);
      assert.deepEqual(readdirSync(join(there.cacheDir, "main", "fs-abc", "layers")).filter((name) => name.startsWith(".")), []);
    }).pipe(Effect.provide(TracingLayer))
  ));

test("a checkpoint under a release that asks bayma's hook over its socket asks it there, in the hook's state directory, its save bound as the hook bounds its own, and runs no hook; its resume tells why the sandbox stopped, where it was told; under a release before, the hook runs, and its resume tells nothing", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const checkpointed = (here: Node) => here.releases.calls(RELEASE).findLast((args) => args.includes("checkpoint")) ?? [];
      const resumed = (here: Node) => here.releases.calls(RELEASE).filter((args) => args.includes("resume")).map((args) => args.slice(args.indexOf("resume") + 1));
      const stopReason = "it ran out of its memory (1Gi)";

      const over = yield* node("node-1", { hooksOverSocketSince: RELEASE });
      yield* over.agent.checkpoint(request("fs-abc"));
      const asked = checkpointed(over);
      assert.ok(asked.includes(`--save-restore-exec-socket=${STATE_DIR}/sandbox-hook.sock`), asked.join(" "));
      assert.ok(asked.includes(`--save-restore-exec-save-timeout=${SAVE_HOOK_SECONDS}s`), asked.join(" "));
      assert.ok(asked.some((arg) => /^--save-restore-exec-timeout=\d+s$/u.test(arg)), asked.join(" "));
      assert.ok(!asked.some((arg) => arg.startsWith("--save-restore-exec-argv=")), asked.join(" "));
      const snapshot = released(s3);
      yield* over.agent.resume({ ...resumeRequest(snapshot), stopReason });
      yield* over.agent.resume(resumeRequest(snapshot));
      assert.deepEqual(resumed(over), [
        [`--save-restore-reason=${stopReason}`, CONTAINER],
        [`--save-restore-reason=${stopReason}`, OTHER_CONTAINER],
        [CONTAINER],
        [OTHER_CONTAINER],
      ]);

      // Under a release before the first that asks it so, as under every release where none is named.
      for (const since of ["20260921.0-eaucoin.9", ""]) {
        const before = yield* node(`node-before-${since}`, { hooksOverSocketSince: since });
        yield* before.agent.checkpoint(request("fs-abc"));
        const ran = checkpointed(before);
        assert.ok(ran.includes(`--save-restore-exec-argv=${HOOK.join(" ")}`), ran.join(" "));
        assert.ok(!ran.some((arg) => arg.startsWith("--save-restore-exec-socket=") || arg.startsWith("--save-restore-exec-save-timeout=")), ran.join(" "));
        yield* before.agent.resume({ ...resumeRequest(snapshot), stopReason });
        assert.deepEqual(resumed(before), [[CONTAINER], [OTHER_CONTAINER]]);
      }
    })
  ));

test("a checkpoint under a release that syncs the sandbox itself after its hook's save, asking the hook over its socket, has runsc sync it and tell the hook so; under one before, or one that runs the hook, runsc syncs nothing", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const checkpointed = (here: Node) => here.releases.calls(RELEASE).findLast((args) => args.includes("checkpoint")) ?? [];
      const syncing = yield* node("node-1", { hooksOverSocketSince: RELEASE, savesSyncSince: RELEASE });
      yield* syncing.agent.checkpoint(request("fs-abc"));
      const asked = checkpointed(syncing);
      assert.ok(asked.includes(`--save-restore-exec-socket=${STATE_DIR}/sandbox-hook.sock`) && asked.includes("--save-restore-exec-sync"), asked.join(" "));

      // Under a release before the first that syncs, as where none is named; and where the hook runs as a process, which runsc tells nothing.
      for (const [name, options] of [
        ["before", { hooksOverSocketSince: RELEASE, savesSyncSince: "20261102.0-eaucoin.99" }],
        ["unnamed", { hooksOverSocketSince: RELEASE }],
        ["hook-run", { savesSyncSince: RELEASE }],
      ] as const) {
        const here = yield* node(`node-${name}`, options);
        yield* here.agent.checkpoint(request("fs-abc"));
        const ran = checkpointed(here);
        assert.ok(!ran.includes("--save-restore-exec-sync"), `${name}: ${ran.join(" ")}`);
      }
    })
  ));

test("a restore's prepare and resume are traced step by step, from the node's cache or from the bucket; the load its resume leaves under way, and the fetch into the cache its prepare leaves for after it, each a trace of its own linked to theirs", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      yield* taker.agent.checkpoint(request("fs-abc"));
      // From the cache of the node that took it.
      yield* preparing(taker.agent, workspace);
      const prepareSteps = (names: readonly string[]) => names.map((name) => `alasio.node_agent.prepare.${name}`);
      assert.deepEqual(namesOf(childrenOf(endedSpan("alasio.node_agent.prepare"))), prepareSteps(["lock", "intact", "cache", "verify"]));
      // From the bucket, on another node, then resumed there.
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      const prepare = endedSpan("alasio.node_agent.prepare");
      assert.deepEqual(namesOf(childrenOf(prepare)), prepareSteps(["lock", "intact", "heads", "token", "gofer"]));
      const since = ended().length;
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      const resume = endedSpan("alasio.node_agent.resume");
      const resumeSteps = childrenOf(resume);
      assert.deepEqual(namesOf(resumeSteps), ["pod_running", "policies", "containers", "conntrack", "runsc", "accepting"].map((name) => `alasio.node_agent.resume.${name}`));
      assert.equal(resumeSteps[1]?.attributes["alasio.resume.policy_wait_ms"], resume.attributes["alasio.resume.policy_wait_ms"]);
      const loading = yield* Effect.promise(() => endedLater("alasio.node_agent.loading", since));
      assert.deepEqual([loading.parentSpanContext, loading.links.map(({ context }) => context.spanId)], [undefined, [resume.spanContext().spanId]]);
      assert.equal(typeof loading.attributes["alasio.loading.yield_ms"], "number");
      yield* fetched(there, manifest);
      const fetch = yield* Effect.promise(() => endedLater("alasio.node_agent.fetch", since));
      assert.deepEqual([fetch.parentSpanContext, fetch.links.map(({ context }) => context.spanId)], [undefined, [prepare.spanContext().spanId]]);
    }).pipe(Effect.provide(TracingLayer))
  ));

test("a compaction is a trace of its own, linked to the checkpoint's it runs after, traced step by step: runsc's compaction, its image's inspection, its upload, file by file, its commit, and its record for the gateway", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      yield* taker.agent.checkpoint(request("fs-abc"));
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* fetched(there, manifest);
      // The sandbox wrote over as much as its base holds: its chain is due.
      writeFileSync(join(there.releases.dirOf(RELEASE), "delta-pages-bytes"), "4096");
      const since = ended().length;
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const checkpoint = endedSpan("alasio.node_agent.checkpoint");
      yield* compactedFrom(there.agent, delta.snapshot);
      const compaction = yield* Effect.promise(() => endedLater("alasio.node_agent.compaction", since));
      assert.deepEqual([compaction.parentSpanContext, compaction.links.map(({ context }) => context.spanId)], [undefined, [checkpoint.spanContext().spanId]]);
      const steps = childrenOf(compaction);
      assert.deepEqual(namesOf(steps), ["compact", "inspect", "upload", "commit", "record"].map((name) => `alasio.node_agent.compaction.${name}`));
      const upload = steps[2];
      assert.ok(upload && childrenOf(upload).length > 0 && childrenOf(upload).every(({ name }) => name === "alasio.node_agent.compaction.upload.put"));
    }).pipe(Effect.provide(TracingLayer))
  ));

test("a spend of a snapshot spends the one compacted from it, which a compaction committed as its restore ran, and a collection keeps what it holds while the compacted one is the latest", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      yield* taker.agent.checkpoint(request("fs-abc"));
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      // Its images in the node's cache, so that its checkpoint is a delta of them, whose chain is due.
      yield* fetched(there, manifest);
      writeFileSync(join(there.releases.dirOf(RELEASE), "delta-pages-bytes"), "4096");
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      assert.equal(delta.layers.length, 2);
      // A restore reads the delta as current, and prepares it; meanwhile its compaction commits.
      const third = yield* node("node-3");
      const restoring = yield* preparing(third.agent, workspace);
      assert.equal(restoring.manifest.snapshot, delta.snapshot);
      const compacted = yield* compactedFrom(there.agent, delta.snapshot);
      assert.ok(compacted);
      // The restore's spend of the delta spends the snapshot compacted from it, the same, which a later restore would read stale.
      yield* third.agent.spend(workspace, delta.snapshot);
      assert.equal(yield* there.agent.current(workspace), null);
      // Its sandbox runs on from the delta, which its next delta refers to: kept by a collection however long ago it was superseded.
      const longAgo = Date.now() - COLLECT_GRACE_MS - 1000;
      for (const key of keysOf(s3, "main/fs-abc/")) s3.writtenAt.set(key, longAgo);
      const kept = yield* there.agent.collect(workspace);
      assert.deepEqual(kept, [...new Set([...delta.layers, ...compacted.layers].map(({ digest }) => digest))].sort());
      for (const { digest, files } of delta.layers) for (const { path } of files) assert.ok(s3.objects.has(`main/fs-abc/layers/${digest}/${path}`), `${digest}/${path} was collected`);
    })
  ));

test("a spend leaves the workspace's next snapshot current, which another node's agent commits between the spend's read of its current one and its removal", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const restored = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const there = yield* node("node-2");
      const next = yield* there.agent.checkpoint(request("fs-other"));
      // As the spend asks the bucket to remove the snapshot it read, its sandbox, released on another node, commits its next.
      const committed = Buffer.from(JSON.stringify({ ...next, workspace: "fs-abc" }));
      s3.refuse = (method, key) => {
        if (method === "DELETE" && key === "main/fs-abc/current.json" && s3.objects.get(key) !== committed) s3.objects.set(key, committed);
        return null;
      };
      yield* there.agent.spend(workspace, restored.snapshot);
      assert.equal((yield* there.agent.current(workspace))?.snapshot, next.snapshot);
      // Spent as it was read, it is no more current.
      s3.refuse = () => null;
      yield* there.agent.spend(workspace, next.snapshot);
      assert.equal(yield* there.agent.current(workspace), null);
    })
  ));

test("a spend whose commit is written again each time it is read gives up after four reads, holding the workspace no longer, the commit standing", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const there = yield* node("node-1");
      const restored = yield* there.agent.checkpoint(request("fs-abc"));
      // As each removal is asked, its sandbox's commit is written again, of the same snapshot, so another of its ETag.
      let writes = 0;
      s3.refuse = (method, key) => {
        if (method === "DELETE" && key === "main/fs-abc/current.json") s3.objects.set(key, Buffer.from(JSON.stringify({ ...restored, uploadMs: restored.uploadMs + ++writes })));
        return null;
      };
      const failed = yield* there.agent.spend(workspace, restored.snapshot).pipe(Effect.flip);
      assert.match(failed.message, /current\.json failed: it was written again each of the 4 times it was read/u);
      assert.equal(writes, 4);
      assert.equal((yield* there.agent.current(workspace))?.snapshot, restored.snapshot);
      // Not held: the workspace's next operation runs.
      s3.refuse = () => null;
      yield* there.agent.spend(workspace, restored.snapshot);
      assert.equal(yield* there.agent.current(workspace), null);
    })
  ));

test("a compaction the workspace moves on from meanwhile commits nothing, what it reads no collection discards meanwhile, one that fails changes nothing, and a live snapshot is never compacted", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const here = yield* node("node-1");
        const runscDir = here.releases.dirOf(RELEASE);
        const chained = (take: CheckpointRequest = request("fs-abc")) =>
          Effect.gen(function*() {
            writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
            yield* here.agent.checkpoint(request("fs-abc"));
            const { manifest } = yield* preparing(here.agent, workspace);
            yield* here.agent.spend(workspace, manifest.snapshot);
            yield* here.agent.resume(resumeRequest(manifest.snapshot));
            writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
            return yield* here.agent.checkpoint(take);
          });
        const layersDir = join(here.cacheDir, "main", "fs-abc", "layers");
        const compactions = () => here.releases.calls(RELEASE).filter((args) => args.includes("compact")).length;
        // Restored, and so spent, as it compacts: its compacted image commits nothing.
        writeFileSync(join(runscDir, "hold-compact"), "");
        const moved = yield* chained();
        yield* Effect.sync(compactions).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count === 1 }));
        // What it reads and writes beside the workspace's lock is discarded by no collection meanwhile.
        const reading = imagesOf(here, "fs-abc");
        assert.equal(yield* here.agent.discard(workspace, []), false);
        assert.deepEqual(imagesOf(here, "fs-abc"), reading);
        yield* here.agent.spend(workspace, moved.snapshot);
        rmSync(join(runscDir, "hold-compact"));
        // Ended, as what says it compacts is gone.
        yield* Effect.sync(() => existsSync(join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (compacting) => !compacting }));
        assert.equal(yield* here.agent.current(workspace), null);
        // One that fails leaves the snapshot as it was committed, and nothing it staged.
        writeFileSync(join(runscDir, "fail-compact"), "");
        const failed = yield* chained();
        yield* Effect.sync(compactions).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count === 2 }));
        yield* Effect.sleep("200 millis");
        assert.deepEqual(yield* here.agent.current(workspace), failed);
        assert.deepEqual(readdirSync(layersDir).filter((name) => name.startsWith(".")), []);
        rmSync(join(runscDir, "fail-compact"));
        // Taken live, the sandbox running on from it, it is not compacted, however large its delta.
        const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
        yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
        mkdirSync(stateDirIn(volume), { recursive: true });
        writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
        here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
        yield* here.agent.checkpoint(live("fs-abc"));
        const second = yield* here.agent.checkpoint(live("fs-abc"));
        assert.equal(second.layers.length, 2);
        yield* Effect.sleep("200 millis");
        assert.equal(compactions(), 2);
        assert.deepEqual(yield* here.agent.current(workspace), second);
        // None committed, none recorded.
        assert.deepEqual(here.compacted.recorded, []);
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=superseded": 1, "alasio.node_agent.compaction.outcome=RunscError": 1 })));

test("a compaction whose workspace another node's agent commits the next snapshot of, between its read of the commit it compacts and its own, commits nothing, the other's standing", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const here = yield* node("node-1");
        const runscDir = here.releases.dirOf(RELEASE);
        writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
        yield* here.agent.checkpoint(request("fs-abc"));
        const { manifest } = yield* preparing(here.agent, workspace);
        yield* here.agent.spend(workspace, manifest.snapshot);
        yield* here.agent.resume(resumeRequest(manifest.snapshot));
        writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
        writeFileSync(join(runscDir, "hold-compact"), "");
        const delta = yield* here.agent.checkpoint(request("fs-abc"));
        const manifests = () => [...s3.objects.keys()].filter((key) => key.startsWith("main/fs-abc/manifests/")).sort();
        const images = () => new Set([...s3.objects.keys()].filter((key) => key.startsWith("main/fs-abc/layers/")).map((key) => key.split("/")[3]));
        const before = manifests();
        const verified = () => readFileSync(join(here.cacheDir, "main", "fs-abc", VERIFIED_FILE), "utf8");
        const verifiedBefore = verified();
        // As the compaction writes its manifest, having read the commit it compacts, the sandbox, restored on another node and
        // released there, commits its next.
        const next: Manifest = { ...delta, snapshot: "20991231T000000000Z-000000ff" };
        s3.holdPut = (key) => {
          if (key.startsWith("main/fs-abc/manifests/") && !before.includes(key)) s3.objects.set("main/fs-abc/current.json", Buffer.from(JSON.stringify(next)));
          return null;
        };
        yield* Effect.sync(() => here.releases.calls(RELEASE).some((args) => args.includes("compact"))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }));
        rmSync(join(runscDir, "hold-compact"));
        yield* Effect.sync(() => existsSync(join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (compacting) => !compacting }));
        assert.equal((yield* here.agent.current(workspace))?.snapshot, next.snapshot);
        // Its manifest gone with it, the cache's back to the commit it compacted, as what it says verified, and its image left to
        // be collected.
        assert.deepEqual(manifests(), before);
        assert.equal((JSON.parse(readFileSync(join(here.cacheDir, "main", "fs-abc", MANIFEST_FILE), "utf8")) as Manifest).snapshot, delta.snapshot);
        assert.equal(verified(), verifiedBefore);
        assert.equal(images().size, new Set(delta.layers.map(({ digest }) => digest)).size + 1);
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=superseded": 1 })));

/**
 * A compaction of a chain due on node-1 whose commit's answer the store drops, having written it or not as `dropped` says,
 * `meanwhile` done as it drops it, `check`ed once it has ended, its outcome counted: the workspace's commit then, the images
 * and manifests the bucket holds of it, and the compacted chain's delta.
 */
const compactionAnswerLost = (
  dropped: "written" | "unwritten" | "later",
  check: (after: { readonly current: Manifest | null; readonly images: ReadonlySet<string | undefined>; readonly manifests: readonly string[]; readonly delta: Manifest }) => void,
  meanwhile: (s3: FakeS3, delta: Manifest) => void = () => {},
) =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const runscDir = here.releases.dirOf(RELEASE);
      writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
      yield* here.agent.checkpoint(request("fs-abc"));
      const { manifest } = yield* preparing(here.agent, workspace);
      yield* here.agent.spend(workspace, manifest.snapshot);
      yield* here.agent.resume(resumeRequest(manifest.snapshot));
      writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
      writeFileSync(join(runscDir, "hold-compact"), "");
      const delta = yield* here.agent.checkpoint(request("fs-abc"));
      const counted = Effect.promise(() => collected("alasio.node_agent.compactions")).pipe(Effect.map((points) => points.reduce((sum, { value }) => sum + value, 0)));
      const before = yield* counted;
      s3.dropsPut = (key) => (key === "main/fs-abc/current.json" ? (meanwhile(s3, delta), dropped) : null);
      yield* Effect.sync(() => here.releases.calls(RELEASE).some((args) => args.includes("compact"))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }));
      rmSync(join(runscDir, "hold-compact"));
      yield* Effect.sync(() => existsSync(join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (compacting) => !compacting }));
      // Its outcome counted as the compaction ends, after what says it compacts is gone.
      yield* counted.pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count > before }));
      s3.dropsPut = () => null;
      const images = new Set([...s3.objects.keys()].filter((key) => key.startsWith("main/fs-abc/layers/")).map((key) => key.split("/")[3]));
      check({ current: yield* here.agent.current(workspace), images, delta, manifests: [...s3.objects.keys()].filter((key) => key.startsWith("main/fs-abc/manifests/")) });
    })
  );

test("a compaction whose commit's answer is lost, the store having written it, reads it again, and stands, its image kept", () =>
  added("alasio.node_agent.compactions", () =>
    compactionAnswerLost("written", ({ current, images, delta }) => {
      assert.equal(current?.compactedFrom, delta.snapshot);
      for (const { digest } of current?.layers ?? []) assert.ok(images.has(digest), `its image ${digest} is not in the bucket`);
    })
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=compacted": 1 })));

test("a compaction whose commit's answer is lost, the store writing it only once the commit is read again, leaves its image and its manifest be, which the commit names once written", () =>
  added("alasio.node_agent.compactions", () =>
    compactionAnswerLost("later", ({ current, images, delta, manifests }) => {
      assert.equal(current?.compactedFrom, delta.snapshot);
      for (const { digest } of current?.layers ?? []) assert.ok(images.has(digest), `its image ${digest} is not in the bucket`);
      assert.ok(manifests.some((key) => key.endsWith(`/${current?.snapshot}.json`)), manifests.join(", "));
    })
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=S3Error": 1 })));

test("a compaction whose commit's answer is lost, the store having written none, leaves its image and its manifest be for collection, as the commit it compacted stands as it was read, which a commit asked as of may yet be written over", () =>
  added("alasio.node_agent.compactions", () =>
    compactionAnswerLost("unwritten", ({ current, images, delta, manifests }) => {
      assert.equal(current?.snapshot, delta.snapshot);
      assert.equal(images.size, new Set(delta.layers.map(({ digest }) => digest)).size + 1);
      assert.equal(manifests.length, 3, manifests.join(", "));
    })
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=S3Error": 1 })));

test("a compaction whose commit's answer is lost, another node's agent committing the workspace's next meanwhile, takes its manifest back, as its commit can be written no more, and leaves its image to collection", () =>
  added("alasio.node_agent.compactions", () =>
    compactionAnswerLost(
      "unwritten",
      ({ current, images, delta, manifests }) => {
        assert.equal(current?.snapshot, "20991231T000000000Z-000000fe");
        assert.equal(images.size, new Set(delta.layers.map(({ digest }) => digest)).size + 1);
        assert.equal(manifests.length, 2, manifests.join(", "));
      },
      (s3, delta) => void s3.objects.set("main/fs-abc/current.json", Buffer.from(JSON.stringify({ ...delta, snapshot: "20991231T000000000Z-000000fe" }))),
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=S3Error": 1 })));

test("a compaction whose commit's answer is lost, the store having written it, and another node's agent spending it before it is read again, keeps its image and its manifest, as a commit gone may have been its own", () =>
  added("alasio.node_agent.compactions", () =>
    compactionAnswerLost(
      "written",
      ({ current, images, delta, manifests }) => {
        assert.equal(current, null);
        assert.equal(images.size, new Set(delta.layers.map(({ digest }) => digest)).size + 1);
        assert.equal(manifests.length, 3, manifests.join(", "));
      },
      (s3) => {
        // The other's restore of the compacted snapshot, as the store wrote its commit, spends it before the commit is read again.
        const key = "main/fs-abc/current.json";
        s3.holdGet = (got) => {
          if (got !== key) return null;
          s3.holdGet = () => null;
          s3.objects.delete(key);
          return null;
        };
      },
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=S3Error": 1 })));

test("a compaction whose commit's answer is lost, the store having written it, and another node's agent restoring it and committing its next before it is read again, keeps its image and its manifest, the chain of the commit whole", () =>
  added("alasio.node_agent.compactions", () =>
    compactionAnswerLost(
      "written",
      ({ current, images, manifests }) => {
        assert.equal(current?.snapshot, "20991231T000000000Z-000000fd");
        for (const { digest } of current?.layers ?? []) assert.ok(images.has(digest), `its image ${digest} is not in the bucket`);
        assert.equal(manifests.length, 3, manifests.join(", "));
      },
      (s3) => {
        // The other's checkpoint, of a sandbox restored from the compacted snapshot as the store wrote its commit: its own
        // image, then the compacted one. It commits unconditionally, as a checkpoint does, before the commit is read again.
        const key = "main/fs-abc/current.json";
        const own = "e".repeat(64);
        s3.holdGet = (got) => {
          if (got !== key) return null;
          s3.holdGet = () => null;
          const { compactedFrom: _, ...compacted } = JSON.parse(String(s3.objects.get(key))) as Manifest;
          s3.objects.set(`main/fs-abc/layers/${own}/checkpoint.img`, Buffer.from("its own"));
          s3.objects.set(key, Buffer.from(JSON.stringify({ ...compacted, snapshot: "20991231T000000000Z-000000fd", layers: [{ digest: own, files: [] }, ...compacted.layers] })));
          return null;
        };
      },
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=S3Error": 1 })));

test("a compaction whose manifest cannot be written leaves the cache saying the commit it compacted, and what of it was verified, as it was; its image forgotten where the manifest is not written, and left to collection where its answer was lost, the manifest written", async () => {
  for (const dropped of ["unwritten", "written"] as const) {
    await withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const here = yield* node("node-1");
        const runscDir = here.releases.dirOf(RELEASE);
        writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
        yield* here.agent.checkpoint(request("fs-abc"));
        const { manifest } = yield* preparing(here.agent, workspace);
        yield* here.agent.spend(workspace, manifest.snapshot);
        yield* here.agent.resume(resumeRequest(manifest.snapshot));
        writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
        writeFileSync(join(runscDir, "hold-compact"), "");
        const delta = yield* here.agent.checkpoint(request("fs-abc"));
        const said = (file: string) => readFileSync(join(here.cacheDir, "main", "fs-abc", file), "utf8");
        const [manifestBefore, verifiedBefore] = [said(MANIFEST_FILE), said(VERIFIED_FILE)];
        const manifests = () => [...s3.objects.keys()].filter((key) => key.startsWith("main/fs-abc/manifests/"));
        const before = manifests();
        s3.dropsPut = (key) => (key.startsWith("main/fs-abc/manifests/") && !before.includes(key) ? dropped : null);
        yield* Effect.sync(() => here.releases.calls(RELEASE).some((args) => args.includes("compact"))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }));
        rmSync(join(runscDir, "hold-compact"));
        yield* Effect.sync(() => existsSync(join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (compacting) => !compacting }));
        s3.dropsPut = () => null;
        assert.equal((yield* here.agent.current(workspace))?.snapshot, delta.snapshot);
        assert.equal(said(MANIFEST_FILE), manifestBefore);
        assert.equal(said(VERIFIED_FILE), verifiedBefore);
        const images = new Set([...s3.objects.keys()].filter((key) => key.startsWith("main/fs-abc/layers/")).map((key) => key.split("/")[3]));
        const chained = new Set(delta.layers.map(({ digest }) => digest)).size;
        assert.equal(manifests().length, before.length + (dropped === "written" ? 1 : 0), `${dropped}: ${manifests().join(", ")}`);
        assert.equal(images.size, chained + (dropped === "written" ? 1 : 0), dropped);
      })
    );
  }
});

test("a compaction checks its image in the bucket once it holds the workspace, and puts back from the cache what a collection took of it as it waited, before it commits it", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const runscDir = here.releases.dirOf(RELEASE);
      writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
      yield* here.agent.checkpoint(request("fs-abc"));
      const { manifest } = yield* preparing(here.agent, workspace);
      yield* here.agent.spend(workspace, manifest.snapshot);
      yield* here.agent.resume(resumeRequest(manifest.snapshot));
      writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
      writeFileSync(join(runscDir, "hold-compact"), "");
      const delta = yield* here.agent.checkpoint(request("fs-abc"));
      yield* Effect.sync(() => here.releases.calls(RELEASE).some((args) => args.includes("compact"))).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }),
      );
      // A fork's copy holds the workspace, its copies of the delta's images held, and a collection waits for it.
      let letGo = () => {};
      const held = new Promise<void>((resolve) => (letGo = resolve));
      let copying = () => {};
      const copied = new Promise<void>((resolve) => (copying = resolve));
      s3.holdPut = (key) => (key.startsWith("br-1/fs-fork/") ? (copying(), held) : null);
      const copy = yield* Effect.forkChild(here.agent.copy(workspace, { environment: "br-1", workspace: "fs-fork" }));
      yield* Effect.promise(() => copied);
      // Its clock past the grace of what the compaction uploads, as the store's may stand: what no manifest names is taken.
      const collecting = yield* Effect.forkChild(
        Effect.gen(function*() {
          yield* TestClock.setTime(Date.now() + COLLECT_GRACE_MS + 60_000);
          return yield* here.agent.collect(workspace);
        }).pipe(Effect.provide(TestClock.layer())),
      );
      yield* Effect.sleep("100 millis");
      // The compaction uploads its image, then waits for the workspace behind the collection.
      rmSync(join(runscDir, "hold-compact"));
      const named = (key: string) => delta.layers.some(({ digest }) => key.startsWith(`main/fs-abc/layers/${digest}/`));
      yield* Effect.sync(() => keysOf(s3, "main/fs-abc/layers/").filter((key) => !named(key)).length).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (uploaded) => uploaded === IMAGE_FILES.length }),
      );
      yield* Effect.sleep("100 millis");
      letGo();
      yield* Fiber.join(copy);
      assert.deepEqual(yield* Fiber.join(collecting), delta.layers.map(({ digest }) => digest).sort());
      // Committed whole: its image in the bucket as the cache holds it.
      const compacted = yield* compactedFrom(here.agent, delta.snapshot);
      assert.ok(compacted);
      const [image] = compacted.layers;
      assert.ok(image);
      const imageDir = join(here.cacheDir, "main", "fs-abc", "layers", image.digest);
      assert.deepEqual(filesOf(imageDir), image.files);
      const imageKey = (path: string) => `main/fs-abc/layers/${image.digest}/${path}`;
      assert.deepEqual(keysOf(s3, imageKey("")), image.files.map(({ path }) => imageKey(path)));
      for (const { path, etag } of image.files) assert.equal(`"${md5(s3.objects.get(imageKey(path)) ?? Buffer.alloc(0))}"`, etag);
    })
  ));

/** Resolves once `done` says so, looked at every 10 ms of the process's time: under a TestClock, which holds Schedule's waits as it holds Effect.sleep's. */
const until = (done: () => boolean | Promise<boolean>) =>
  Effect.promise(async () => {
    while (!(await done())) await new Promise((resolve) => setTimeout(resolve, 10));
  });

test("a compaction whose upload began the collection's grace ago, less the clocks' skew, or longer commits nothing, and leaves nothing of its image", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        yield* TestClock.setTime(Date.now());
        const workspace = { environment: "main", workspace: "fs-abc" };
        const here = yield* node("node-1");
        const runscDir = here.releases.dirOf(RELEASE);
        writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
        yield* here.agent.checkpoint(request("fs-abc"));
        const { manifest } = yield* preparing(here.agent, workspace);
        yield* here.agent.spend(workspace, manifest.snapshot);
        yield* here.agent.resume(resumeRequest(manifest.snapshot));
        writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
        writeFileSync(join(runscDir, "hold-compact"), "");
        const delta = yield* here.agent.checkpoint(request("fs-abc"));
        const named = (key: string) => delta.layers.some(({ digest }) => key.startsWith(`main/fs-abc/layers/${digest}/`));
        // Its image's first file held as it is put, as the clock moves on.
        let letGo = () => {};
        const held = new Promise<void>((resolve) => (letGo = resolve));
        let putting = () => {};
        const put = new Promise<void>((resolve) => (putting = resolve));
        s3.holdPut = (key) => (key.startsWith("main/fs-abc/layers/") && !named(key) ? (putting(), held) : null);
        rmSync(join(runscDir, "hold-compact"));
        yield* Effect.promise(() => put);
        /** How many compactions have ended, as their outcomes are counted. */
        const ended = async () => (await collected("alasio.node_agent.compactions")).reduce((sum, { value }) => sum + value, 0);
        const before = yield* Effect.promise(ended);
        yield* TestClock.adjust(COLLECT_GRACE_MS - CLOCK_SKEW_MS);
        s3.holdPut = () => null;
        letGo();
        yield* until(async () => (await ended()) > before);
        // Its chain stays current, and what it wrote is removed, as of a compaction that fails.
        assert.deepEqual(yield* here.agent.current(workspace), delta);
        assert.deepEqual(keysOf(s3, "main/fs-abc/layers/").filter((key) => !named(key)), []);
        assert.deepEqual(imagesOf(here, "fs-abc"), delta.layers.map(({ digest }) => digest).sort());
        assert.equal(existsSync(join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE)), false);
      }).pipe(Effect.provide(TestClock.layer()))
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=CommitOverdue": 1 })));

test("a restore of the workspace on the node stops its compaction, as runsc compacts or as its image is uploaded, which leaves nothing of the compacted image, and the chain is restored", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const here = yield* node("node-1");
        const runscDir = here.releases.dirOf(RELEASE);
        const chained = () =>
          Effect.gen(function*() {
            writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
            yield* here.agent.checkpoint(request("fs-abc"));
            const { manifest } = yield* preparing(here.agent, workspace);
            yield* here.agent.spend(workspace, manifest.snapshot);
            yield* here.agent.resume(resumeRequest(manifest.snapshot));
            writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
            return yield* here.agent.checkpoint(request("fs-abc"));
          });
        const layersDir = join(here.cacheDir, "main", "fs-abc", "layers");
        const compacting = (count: number) =>
          Effect.sync(() => here.releases.calls(RELEASE).filter((args) => args.includes("compact")).length).pipe(
            Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (called) => called >= count }),
          );
        /** What is left of an image of the workspace's that `chain` does not name: in the cache, in the bucket, and as uploads begun. */
        const leftBeside = (chain: Manifest) => {
          const named = chain.layers.map(({ digest }) => digest);
          return {
            cached: imagesOf(here, "fs-abc").filter((name) => !named.includes(name)),
            stored: keysOf(s3, "main/fs-abc/layers/").filter((key) => !named.some((digest) => key.startsWith(`main/fs-abc/layers/${digest}/`))),
            uploading: [...s3.uploads.values()].map(({ key }) => key),
          };
        };
        const restored = (chain: Manifest) =>
          Effect.gen(function*() {
            const { manifest, source } = yield* preparing(here.agent, workspace);
            assert.deepEqual(manifest, chain);
            assert.equal(source, "cache");
            assert.deepEqual(leftBeside(chain), { cached: [], stored: [], uploading: [] });
            yield* here.agent.spend(workspace, chain.snapshot);
            yield* here.agent.resume(resumeRequest(chain.snapshot));
          });

        // As runsc compacts: its process is killed, and nothing it was to write is written.
        writeFileSync(join(runscDir, "hold-compact"), "");
        const compactedAsRunscRan = yield* chained();
        yield* compacting(1);
        yield* restored(compactedAsRunscRan);
        rmSync(join(runscDir, "hold-compact"));
        yield* Effect.sleep("200 millis");
        assert.equal(existsSync(join(runscDir, "compact-priority")), false);

        // As its image is uploaded: its state file put already is removed, its pages, being put, are not written.
        let letGo = () => {};
        const held = new Promise<void>((resolve) => (letGo = resolve));
        const compactedAsUploaded = yield* chained();
        // Held from here, as runsc compacts before its image is uploaded.
        s3.holdPut = (key) => (key.endsWith("/pages.img") && !compactedAsUploaded.layers.some(({ digest }) => key.includes(digest)) ? held : null);
        yield* compacting(2);
        yield* Effect.sync(() => s3.requests.some((asked) => /^PUT main\/fs-abc\/layers\/\w+\/pages\.img$/u.test(asked) && !compactedAsUploaded.layers.some(({ digest }) => asked.includes(digest)))).pipe(
          Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (putting) => putting }),
        );
        yield* restored(compactedAsUploaded);
        letGo();
        yield* Effect.sleep("200 millis");
        assert.deepEqual(leftBeside(compactedAsUploaded), { cached: [], stored: [], uploading: [] });
        assert.deepEqual(readdirSync(layersDir).filter((name) => name.startsWith(".")), []);
        assert.equal(yield* here.agent.current(workspace), null);
      })
    )
    // The two, and the one of the second chain's first delta, which that chain's own restore stopped.
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=stopped": 3 })));

/**
 * On `here`, a snapshot of fs-abc whose chain is due to be compacted, as a release makes one, and of fs-other one to
 * restore beside it; and ways to restore fs-other, which reads its image from its prepare until runsc says it has read it.
 */
const yieldingTo = (here: Node) =>
  Effect.gen(function*() {
    const runscDir = here.releases.dirOf(RELEASE);
    const other = { environment: "main", workspace: "fs-other" };
    yield* here.agent.checkpoint(request("fs-other"));
    const chained = Effect.gen(function*() {
      writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
      yield* here.agent.checkpoint(request("fs-abc"));
      const { manifest } = yield* preparing(here.agent, { environment: "main", workspace: "fs-abc" });
      yield* here.agent.spend({ environment: "main", workspace: "fs-abc" }, manifest.snapshot);
      yield* here.agent.resume(resumeRequest(manifest.snapshot));
      writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
      return yield* here.agent.checkpoint(request("fs-abc"));
    });
    return {
      runscDir,
      chained,
      /** fs-other prepared: it reads its image from now on. */
      prepareOther: preparing(here.agent, other).pipe(Effect.map(({ manifest }) => manifest)),
      /** fs-other resumed: it has read its image once runsc says so, which it does while no `hold-wait` is beside it. */
      resumeOther: (snapshot: string) => here.agent.resume({ ...resumeRequest(snapshot), workspace: "fs-other" }),
      compactions: () => here.releases.calls(RELEASE).filter((args) => args.includes("compact")).length,
      layersDir: join(here.cacheDir, "main", "fs-abc", "layers"),
    };
  });

test("a compaction's runsc is stopped while a restore on its node reads its image, from its start or as it runs", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const { runscDir, chained, prepareOther, resumeOther, compactions, layersDir } = yield* yieldingTo(here);
      // fs-other is restored as fs-abc's chain is committed: fs-abc's compaction is stopped from its start.
      const otherSnapshot = yield* prepareOther;
      const chain = yield* chained;
      yield* Effect.sleep("300 millis");
      assert.equal(compactions(), 0);
      // Resumed, fs-other reads its image until runsc says it has read it.
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* resumeOther(otherSnapshot.snapshot);
      yield* Effect.sleep("300 millis");
      assert.equal(compactions(), 0);
      // Read: fs-abc's compaction goes on.
      writeFileSync(join(runscDir, "hold-compact"), "");
      rmSync(join(runscDir, "hold-wait"));
      yield* Effect.sync(compactions).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count === 1 }));
      // fs-other is restored again as runsc compacts: runsc is stopped, and writes nothing, however long it would have held.
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* prepareOther;
      rmSync(join(runscDir, "hold-compact"));
      yield* Effect.sleep("300 millis");
      assert.deepEqual(readdirSync(layersDir).filter((name) => name.startsWith(".") && existsSync(join(layersDir, name, "pages.img"))), []);
      assert.deepEqual(imagesOf(here, "fs-abc"), chain.layers.map(({ digest }) => digest).sort());
      // What it compacts into is said beside the images, for an agent that starts again should this one stop meanwhile.
      const compacting = join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE);
      const { snapshot: into } = JSON.parse(readFileSync(compacting, "utf8")) as { readonly snapshot: string };
      // Once it has read its image, runsc goes on, and the compaction commits, saying so no more.
      yield* resumeOther(otherSnapshot.snapshot);
      rmSync(join(runscDir, "hold-wait"));
      assert.equal((yield* compactedFrom(here.agent, chain.snapshot))?.snapshot, into);
      yield* Effect.sync(() => existsSync(compacting)).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (said) => !said }), Effect.timeout("5 seconds"));
    })
  ));

test("a compaction stopped while another restore on its node reads its image is stopped by its own workspace's", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ node }) =>
      Effect.gen(function*() {
        const here = yield* node("node-1");
        const { runscDir, chained, prepareOther, compactions } = yield* yieldingTo(here);
        writeFileSync(join(runscDir, "hold-compact"), "");
        const chain = yield* chained;
        yield* Effect.sync(compactions).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count === 1 }));
        yield* prepareOther;
        // Its runsc, stopped, is let go on as it is killed, so that the kill ends it, as fs-other still reads its image.
        const { manifest } = yield* preparing(here.agent, { environment: "main", workspace: "fs-abc" });
        assert.deepEqual(manifest, chain);
        const compacting = () => {
          try {
            return execFileSync("pgrep", ["-f", `${join(runscDir, "runsc")} .* image compact `], { encoding: "utf8" }).trim();
          } catch {
            return "";
          }
        };
        assert.equal(yield* Effect.sync(compacting).pipe(Effect.repeat({ schedule: Schedule.spaced("50 millis"), until: (found) => found === "", times: 40 })), "");
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=stopped": 1 })));

test("an agent that starts again removes what each compaction the one before it left as it stopped wrote: of an image no manifest names, its image and its uploads", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      yield* here.agent.checkpoint(request("fs-abc"));
      yield* here.agent.checkpoint(request("fs-def"));
      const workspaceDir = (workspace: string) => join(here.cacheDir, "main", workspace);
      const unnamed = "a".repeat(64);
      const named = "b".repeat(64);
      /** What the agent before left of a compaction of `workspace` into `snapshot`: its file, its staged image, and its image `digest` in the cache and the bucket. */
      const leftOf = (workspace: string, snapshot: string, digest: string) => {
        writeFileSync(join(workspaceDir(workspace), COMPACTING_FILE), JSON.stringify({ snapshot, digest }));
        mkdirSync(join(workspaceDir(workspace), "layers", `.${snapshot}`), { recursive: true });
        mkdirSync(join(workspaceDir(workspace), "layers", digest), { recursive: true });
        writeFileSync(join(workspaceDir(workspace), "layers", digest, "checkpoint.img"), "state");
        s3.objects.set(`main/${workspace}/layers/${digest}/checkpoint.img`, Buffer.from("state"));
      };
      // fs-abc's was uploading its image, its pages' upload begun; fs-def's had named its image in a manifest.
      leftOf("fs-abc", "20261031T120000000Z-0000000a", unnamed);
      s3.uploads.set("upload-left", { key: `main/fs-abc/layers/${unnamed}/pages.img`, parts: new Map() });
      leftOf("fs-def", "20261031T120000000Z-0000000b", named);
      s3.objects.set("main/fs-def/manifests/20261031T120000000Z-0000000b.json", Buffer.from("{}"));

      yield* here.restarted;
      for (const workspace of ["fs-abc", "fs-def"]) {
        assert.equal(existsSync(join(workspaceDir(workspace), COMPACTING_FILE)), false);
        assert.deepEqual(readdirSync(join(workspaceDir(workspace), "layers")).filter((name) => name.startsWith(".")), []);
      }
      // Of an image no manifest names, nothing is left; one a manifest names is kept.
      assert.equal(imagesOf(here, "fs-abc").includes(unnamed), false);
      assert.deepEqual(keysOf(s3, `main/fs-abc/layers/${unnamed}/`), []);
      assert.equal(s3.uploads.size, 0);
      assert.ok(imagesOf(here, "fs-def").includes(named));
      assert.deepEqual(keysOf(s3, `main/fs-def/layers/${named}/`), [`main/fs-def/layers/${named}/checkpoint.img`]);
    })
  ));

test("a live save's reads and upload yield to a restore on its node reading its image, holding the workspace's lock, for as long as its budget at the most; not at all where it has none; and no more once a release of the workspace waits for the lock", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const { runscDir, prepareOther } = yield* yieldingTo(here);
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      const liveFor = (yieldForMs?: number): CheckpointRequest => ({ ...live("fs-abc"), live: { stateDir: STATE_DIR, ...(yieldForMs === undefined ? {} : { yieldForMs }) } });
      const puts = () => s3.requests.filter((asked) => asked.startsWith("PUT main/fs-abc/layers/")).length;
      const timedTake = (asked: CheckpointRequest) => Effect.gen(function*() {
        const started = Date.now();
        yield* here.agent.checkpoint(asked);
        return Date.now() - started;
      });
      // No restore reads: no wait, with a budget or none.
      assert.ok((yield* timedTake(liveFor(5_000))) < 3_000);
      // fs-other prepared, and so read from now on, never resumed: it reads on.
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* prepareOther;
      // With none, it does not yield.
      assert.ok((yield* timedTake(liveFor())) < 3_000);
      // With a budget, it waits that long, then goes on all the same, as a restore that never ends reading would starve it.
      const spent = yield* timedTake(liveFor(1_500));
      assert.ok(spent >= 1_500 && spent < 6_000, `it took ${spent} ms`);
      // With a long one, it waits, its parts unsent, until a release of the workspace waits for the lock it holds: then it
      // goes on at once, and the release after it.
      const before = puts();
      const saving = yield* Effect.forkChild(timedTake(liveFor(120_000)));
      yield* Effect.sleep("1 second");
      assert.equal(puts(), before);
      const asked = Date.now();
      const released = yield* here.agent.checkpoint(request("fs-abc"));
      const liveTook = yield* Fiber.join(saving);
      assert.ok(Date.now() - asked < 10_000 && liveTook < 15_000, `the live save took ${liveTook} ms`);
      assert.ok(puts() > before);
      assert.equal(released.layers.length >= 1, true);
    })
  ));

test("a release's upload yields to a restore on its node reading its image, for as long as its budget from its upload's start at the most, then goes on; not at all where none reads", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1", { releaseYieldMs: 1_500 });
      const { runscDir, prepareOther } = yield* yieldingTo(here);
      const timedRelease = (containerId: string) => Effect.gen(function*() {
        const started = Date.now();
        yield* here.agent.checkpoint(request("fs-abc", containerId));
        return Date.now() - started;
      });
      // No restore reads: no wait.
      assert.ok((yield* timedRelease(CONTAINER)) < 1_500);
      // fs-other prepared, and so read from now on, never resumed: it reads on, and the release waits its budget, its
      // parts unsent meanwhile, then goes on all the same.
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* prepareOther;
      const puts = () => s3.requests.filter((asked) => asked.startsWith("PUT main/fs-abc/layers/")).length;
      const before = puts();
      const releasing = yield* Effect.forkChild(timedRelease(OTHER_CONTAINER));
      yield* Effect.sleep("1 second");
      assert.equal(puts(), before);
      const spent = yield* Fiber.join(releasing);
      assert.ok(spent >= 1_500 && spent < 6_000, `it took ${spent} ms`);
      assert.ok(puts() > before);
    })
  ));

test("a compaction's hashes and its upload wait while a restore on its node reads its image", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const { runscDir, chained, prepareOther, resumeOther } = yield* yieldingTo(here);
      const stampsDir = join(here.cacheDir, "main", "fs-abc", "stamps");
      const inspected = () => here.releases.calls(RELEASE).filter((args) => args.includes("inspect")).length;
      const chain = yield* chained;
      const named = (key: string) => chain.layers.some(({ digest }) => key.includes(digest));
      // Held as runsc describes what it compacted, which the hashes follow.
      const before = inspected();
      writeFileSync(join(runscDir, "hold-inspect"), "");
      yield* Effect.sync(inspected).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count > before }));
      const otherSnapshot = yield* prepareOther;
      rmSync(join(runscDir, "hold-inspect"));
      yield* Effect.sleep("300 millis");
      assert.deepEqual(readdirSync(stampsDir).filter((name) => !named(name)), []);
      // Read, its image is hashed and put, its state file first: the restore of fs-other begins again as that is put.
      let letGo = () => {};
      const held = new Promise<void>((resolve) => (letGo = resolve));
      s3.holdPut = (key) => (key.endsWith("/checkpoint.img") && !named(key) ? held : null);
      yield* resumeOther(otherSnapshot.snapshot);
      const putting = (file: string) => s3.requests.some((asked) => asked.startsWith("PUT main/fs-abc/layers/") && asked.endsWith(`/${file}`) && !named(asked));
      yield* Effect.sync(() => putting("checkpoint.img")).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (put) => put }));
      const [stamped = ""] = readdirSync(stampsDir).filter((name) => !named(name));
      // Its image, which no manifest names yet, said beside the images with what it compacts into.
      assert.equal((JSON.parse(readFileSync(join(here.cacheDir, "main", "fs-abc", COMPACTING_FILE), "utf8")) as { readonly digest?: string }).digest, stamped.replace(/\.json$/u, ""));
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* prepareOther;
      letGo();
      yield* Effect.sleep("300 millis");
      assert.equal(putting("pages.img"), false);
      // Read again, the rest of it is put, and the compaction commits.
      yield* resumeOther(otherSnapshot.snapshot);
      rmSync(join(runscDir, "hold-wait"));
      assert.ok(yield* compactedFrom(here.agent, chain.snapshot));
      assert.ok(putting("pages.img"));
    })
  ));

test("a restore whose prepare fails, that is not resumed, that is abandoned, whose reads runsc does not say the end of, or whose resume is interrupted, reads nothing more: compactions on its node go on", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const { runscDir, chained, prepareOther, resumeOther, compactions } = yield* yieldingTo(here);
      /** fs-abc's next chain compacted, `ended` restored meanwhile, ending as it does, as its runsc compacts. */
      const compactedBeside = (ended: Effect.Effect<unknown, unknown>, count: number) =>
        Effect.gen(function*() {
          writeFileSync(join(runscDir, "hold-compact"), "");
          const chain = yield* chained;
          yield* Effect.sync(compactions).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (called) => called === count }));
          yield* Effect.exit(ended);
          rmSync(join(runscDir, "hold-compact"));
          assert.ok(yield* compactedFrom(here.agent, chain.snapshot));
        });
      yield* compactedBeside(Effect.flip(here.agent.prepare({ environment: "main", workspace: "fs-none", manifest: { ...RELEASED_MANIFEST, workspace: "fs-none", release: "20260101.0-eaucoin.1" } })), 1);
      const resumeFails = (snapshot: string) =>
        Effect.sync(() => writeFileSync(join(runscDir, "fail-resume"), "")).pipe(
          Effect.andThen(Effect.flip(resumeOther(snapshot))),
          Effect.ensuring(Effect.sync(() => rmSync(join(runscDir, "fail-resume")))),
        );
      yield* compactedBeside(prepareOther.pipe(Effect.flatMap(({ snapshot }) => resumeFails(snapshot))), 2);
      yield* compactedBeside(prepareOther.pipe(Effect.andThen(here.agent.abandon({ ...abandonRequest, workspace: "fs-other" }))), 3);
      // Nor one runsc does not say has read its image.
      const waitFails = (snapshot: string) =>
        Effect.sync(() => writeFileSync(join(runscDir, "fail-wait"), "")).pipe(
          Effect.andThen(resumeOther(snapshot)),
          Effect.andThen(Effect.sleep("200 millis")),
          Effect.ensuring(Effect.sync(() => rmSync(join(runscDir, "fail-wait")))),
        );
      yield* compactedBeside(prepareOther.pipe(Effect.flatMap(({ snapshot }) => waitFails(snapshot))), 4);
      // Nor one whose resume is interrupted, as its request's end interrupts it, as it waits for its pod's rules.
      const rules = here.host.ipv4;
      const interrupted = (snapshot: string) =>
        Effect.sync(() => void (here.host.ipv4 = filterTable([clusterDns("10.42.0.3")]))).pipe(
          Effect.andThen(Effect.exit(Effect.timeout(resumeOther(snapshot), "200 millis"))),
          Effect.ensuring(Effect.sync(() => void (here.host.ipv4 = rules))),
        );
      yield* compactedBeside(prepareOther.pipe(Effect.flatMap(({ snapshot }) => interrupted(snapshot))), 5);
    })
  ));

test("a sandbox resumed is noted as restored from its images' bytes, and SANDBOX_MEMORY_SLACK_BYTES beside them, for the guard of its node's memory, until GROWTH_WINDOW_MS after runsc says it has read them", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const restores = new Restores();
      const here = yield* node("node-1", { restores });
      const runscDir = here.releases.dirOf(RELEASE);
      const workspace = { environment: "main", workspace: "fs-abc" };
      yield* here.agent.checkpoint(request("fs-abc"));
      const { manifest } = yield* preparing(here.agent, workspace);
      yield* here.agent.spend(workspace, manifest.snapshot);
      const { namespace, pod } = resumeRequest(manifest.snapshot);
      const key = `${namespace}/${pod}`;
      // Resumed, it reads its images until runsc says it has read them: restored, however long that takes.
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* here.agent.resume(resumeRequest(manifest.snapshot));
      assert.equal(restores.floorOf(key, Date.now()), manifest.bytes + SANDBOX_MEMORY_SLACK_BYTES);
      yield* Effect.sleep("300 millis");
      assert.equal(restores.floorOf(key, Date.now() + GROWTH_WINDOW_MS + 1000), manifest.bytes + SANDBOX_MEMORY_SLACK_BYTES);
      // Read: restored no more once its growth is measured over a window after it.
      rmSync(join(runscDir, "hold-wait"));
      yield* Effect.sync(() => restores.floorOf(key, Date.now() + GROWTH_WINDOW_MS + 1000)).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (floor) => floor === null }));
    })
  ));

test("a snapshot is committed only once each image it refers to is in the bucket as it was put, put again from the cache where it is not", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const there = yield* node("node-2");
      const restored = () =>
        Effect.gen(function*() {
          const { manifest } = yield* preparing(there.agent, workspace);
          yield* there.agent.resume(resumeRequest(manifest.snapshot));
          yield* fetched(there, manifest);
        });
      // Lost, or another of the same size there, as its ETag says: put again from this node's cache.
      for (const lose of [(key: string) => s3.objects.delete(key), (key: string) => s3.objects.set(key, Buffer.alloc(4096, "other"))]) {
        const base = yield* taker.agent.checkpoint(request("fs-abc"));
        const pagesKey = `main/fs-abc/layers/${base.layers[0]?.digest}/pages.img`;
        yield* restored();
        lose(pagesKey);
        const asked = s3.requests.length;
        const delta = yield* there.agent.checkpoint(request("fs-abc"));
        assert.ok(s3.requests.slice(asked).includes(`PUT ${pagesKey}`));
        const unsent = ({ files }: Image) => files.map(({ path, bytes, sha256 }) => ({ path, bytes, sha256 }));
        assert.deepEqual(delta.layers.slice(1).map(unsent), base.layers.map(unsent));
        assert.equal(delta.layers[1]?.files.find(({ path }) => path === "pages.img")?.etag, `"${md5(readFileSync(join(there.cacheDir, "main", "fs-abc", "layers", base.layers[0]?.digest ?? "", "pages.img")))}"`);
        assert.deepEqual(yield* there.agent.current(workspace), delta);
      }

      // Lost, and not in this node's cache either: no snapshot of it can be committed.
      const latest = yield* there.agent.current(workspace);
      assert.ok(latest);
      yield* restored();
      const [latestImage] = latest.layers;
      assert.ok(latestImage);
      s3.objects.delete(`main/fs-abc/layers/${latestImage.digest}/pages.img`);
      writeFileSync(join(there.cacheDir, "main", "fs-abc", "layers", latestImage.digest, "pages.img"), "changed on the disk");
      assert.equal(
        failure(yield* Effect.exit(there.agent.checkpoint(request("fs-abc")))),
        `checkpointing main/fs-abc failed: the snapshot of main/fs-abc is corrupt: its image ${latestImage.digest} is not in the bucket as it was put, and this node's cache holds other files of it; its snapshot before it, if any, is kept`,
      );
      // Nothing is committed over none, as its sandbox's restore spent the one before.
      assert.equal((yield* there.agent.current(workspace))?.snapshot, latest.snapshot);
    })
  ));

test("a snapshot whose first upload began the collection's grace ago, less the clocks' skew, or longer is not committed, the one before it kept", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      yield* TestClock.setTime(Date.now());
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      /** A checkpoint of fs-abc, its image's first file held as it is put while the clock moves on by `elapsed`: how it ended. */
      const heldFor = (elapsed: number) =>
        Effect.gen(function*() {
          let letGo = () => {};
          const held = new Promise<void>((resolve) => (letGo = resolve));
          let putting = () => {};
          const put = new Promise<void>((resolve) => (putting = resolve));
          s3.holdPut = (key) => (key.startsWith("main/fs-abc/layers/") ? (putting(), held) : null);
          const checkpoint = yield* Effect.forkChild(Effect.exit(here.agent.checkpoint(request("fs-abc"))));
          yield* Effect.promise(() => put);
          yield* TestClock.adjust(elapsed);
          s3.holdPut = () => null;
          letGo();
          return yield* Fiber.join(checkpoint);
        });
      const within = COLLECT_GRACE_MS - CLOCK_SKEW_MS;
      const committed = yield* heldFor(within - 1);
      assert.ok(Exit.isSuccess(committed));
      assert.deepEqual(yield* here.agent.current(workspace), committed.value);
      assert.match(
        failure(yield* heldFor(within)),
        new RegExp(`^checkpointing main/fs-abc failed: the snapshot ${SNAPSHOT_ID} of main/fs-abc is not committed: its upload began 3300 s ago, 55 min or more, by when a collection may have taken what it uploaded; its snapshot before it, if any, is kept$`, "u"),
      );
      assert.deepEqual(yield* here.agent.current(workspace), committed.value);
    }).pipe(Effect.provide(TestClock.layer()))
  ));

test("a checkpoint of a container no sandbox runs is the snapshot a release took of its pod before, which ended its sandbox, as its asker may have ended before it heard of it; where that was another pod's, it fails, the snapshot kept, restorable, and says so", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const taken = yield* here.agent.checkpoint(request("fs-abc"));
      const kept = keysOf(s3, "main/fs-abc/");
      // Its container gone with its sandbox, which runsc finds no state of.
      const gone = "d".repeat(64);
      assert.deepEqual(yield* here.agent.checkpoint(request("fs-abc", gone)), taken);
      assert.match(
        failure(yield* Effect.exit(here.agent.checkpoint({ ...request("fs-abc", gone), pod: "fs-abc124" }))),
        /^checkpointing main\/fs-abc failed: .*container does not exist.*; its snapshot is kept, as no sandbox of the container was reached$/u,
      );
      assert.deepEqual(keysOf(s3, "main/fs-abc/"), kept);
      assert.deepEqual(yield* here.agent.current({ environment: "main", workspace: "fs-abc" }), taken);
      assert.equal(cachesAny(here, "fs-abc"), true);
    })
  ));

test("a release's checkpoint that fails keeps the workspace's snapshot before it, which a live one's restore may be of still, and says so", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const before = yield* here.agent.checkpoint(request("fs-abc"));
      const kept = keysOf(s3, "main/fs-abc/");
      const fails = (what: RegExp, containerId?: string) =>
        Effect.gen(function*() {
          const why = failure(yield* Effect.exit(here.agent.checkpoint(request("fs-abc", containerId))));
          assert.match(why, what);
          assert.ok(why.startsWith("checkpointing main/fs-abc failed: ") && why.endsWith("; its snapshot before it, if any, is kept"), why);
          assert.deepEqual(yield* here.agent.current(workspace), before);
          assert.deepEqual(kept.filter((key) => !s3.objects.has(key)), []);
        });

      // runsc fails.
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"), "");
      yield* fails(/runsc checkpoint of .* failed: checkpoint failed: the sandbox is gone/u);
      rmSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"));

      // The commit fails, after the image went up.
      s3.refuse = (method, key) => (method === "PUT" && key === "main/fs-abc/current.json" ? 500 : null);
      yield* fails(/the bucket's upload of main\/fs-abc\/current\.json failed: 500 InternalError refused, as the test asks/u, OTHER_CONTAINER);
      s3.refuse = () => null;

      // An image saved by another release than the sandbox's is no snapshot of it.
      writeFileSync(join(here.releases.dirOf(RELEASE), "saved-by"), "release-20260801.0-eaucoin.1");
      yield* fails(/is corrupt: its image says runsc release-20260801\.0-eaucoin\.1 saved it/u);
      rmSync(join(here.releases.dirOf(RELEASE), "saved-by"));

      // The bucket holds the image otherwise than it was put, as an upload that failed silently would leave it.
      s3.refuse = (method, key) => (method === "HEAD" && key.endsWith("/pages.img") ? 404 : null);
      yield* fails(/its image [0-9a-f]{64} is not in the bucket as it was put/u);
      s3.refuse = () => null;

      // One stopped before it is done; meanwhile what else is asked of the workspace waits, and what is asked of another does not.
      writeFileSync(join(here.releases.dirOf(RELEASE), "hang-checkpoint"), "");
      const runs = here.releases.calls(RELEASE).length;
      const stopped = yield* Effect.forkChild(here.agent.checkpoint(request("fs-abc")));
      while (here.releases.calls(RELEASE).length === runs) yield* Effect.sleep("20 millis");
      const waiting = yield* Effect.forkChild(here.agent.collect(workspace));
      yield* here.agent.forget({ environment: "main", workspace: "fs-other" });
      yield* Effect.sleep("100 millis");
      assert.equal(waiting.pollUnsafe(), undefined);
      yield* Fiber.interrupt(stopped);
      yield* Fiber.join(waiting);
      assert.deepEqual(yield* here.agent.current(workspace), before);
    })
  ));

test("a checkpoint that ends once the workspace runs in another sandbox, saved on another node since, commits nothing over that one's snapshot; one whose commit's answer is lost, or written as another node's compaction commits, stands", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const late = yield* node("node-1");
      const next = yield* node("node-2");
      let letGo = () => {};
      const held = new Promise<void>((resolve) => (letGo = resolve));
      let putting = () => {};
      const put = new Promise<void>((resolve) => (putting = resolve));
      s3.holdPut = (key) => (key.startsWith("main/fs-abc/layers/") ? (putting(), held) : null);
      const checkpoint = yield* Effect.forkChild(Effect.exit(late.agent.checkpoint(request("fs-abc"))));
      yield* Effect.promise(() => put);
      s3.holdPut = () => null;
      const committed = yield* next.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      letGo();
      assert.match(failure(yield* Fiber.join(checkpoint)), new RegExp(`is not committed: the workspace's current snapshot is ${committed.snapshot}, taken after it; `, "u"));
      assert.deepEqual(yield* next.agent.current(workspace), committed);

      // Written as its answer is lost: told by reading it again.
      let lost = 0;
      s3.refuse = (method, key) => {
        if (method !== "PUT" || key !== "main/fs-abc/current.json" || lost > 0) return null;
        lost += 1;
        const [named] = keysOf(s3, "main/fs-abc/manifests/").slice(-1);
        s3.objects.set(key, s3.objects.get(named ?? "") ?? Buffer.alloc(0));
        return 400;
      };
      // Its manifest is in the bucket by then, as the two are written at once: its commit waits for it.
      s3.holdPut = (key) => (key === "main/fs-abc/current.json" ? new Promise((resolve) => setTimeout(resolve, 200)) : null);
      const answered = yield* next.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      s3.refuse = () => null;
      assert.deepEqual(yield* next.agent.current(workspace), answered);

      // Another's of the snapshot before, as a compaction's, between its read and its commit: committed over it.
      const compacted: Manifest = { ...answered, snapshot: answered.snapshot.replace(/-.*$/u, "-ffffffff"), compactedFrom: answered.snapshot };
      s3.holdPut = (key) => {
        if (key.startsWith("main/fs-abc/manifests/")) s3.objects.set("main/fs-abc/current.json", Buffer.from(JSON.stringify(compacted)));
        return key === "main/fs-abc/current.json" ? new Promise((resolve) => setTimeout(resolve, 200)) : null;
      };
      const over = yield* next.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      s3.holdPut = () => null;
      assert.deepEqual(yield* next.agent.current(workspace), over);
    })
  ));

test("a release's save lands though the store refuses every connection for 30 s as its image goes up, as one does as its parts restart: each request is sent again until the store is back", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      // Away as the image's first file goes up, every connection dropped, the upload's among them, and back 30 s later.
      const outage = { awayAt: 0, backAt: 0 };
      /** Back once 30 s have passed since it went, by Date.now(), which a timer may fire a moment short of: waited on until. */
      const backAfterOutage = (): void => {
        const leftMs = outage.awayAt + 30_000 - Date.now();
        if (leftMs > 0) setTimeout(backAfterOutage, leftMs);
        else void s3.comeBack().then(() => (outage.backAt = Date.now()));
      };
      let away: Promise<void> | null = null;
      s3.holdPut = (key) =>
        key.includes("/layers/")
          ? (away ??= s3.goAway().then(() => {
            outage.awayAt = Date.now();
            backAfterOutage();
          }))
          : null;
      const saved = yield* here.agent.checkpoint(request("fs-abc"));
      s3.holdPut = () => null;
      assert.ok(outage.backAt - outage.awayAt >= 30_000, `the store was away ${outage.backAt - outage.awayAt} ms`);
      // Committed once it was back: its image, its manifest and its commit in the bucket, which says it is current.
      assert.ok(Date.now() >= outage.backAt);
      assert.deepEqual(yield* here.agent.current(workspace), saved);
      const [own] = saved.layers;
      assert.ok(own);
      assert.deepEqual(keysOf(s3, `main/fs-abc/layers/${own.digest}/`), IMAGE_FILES.map((path) => `main/fs-abc/layers/${own.digest}/${path}`).sort());
      assert.ok(s3.objects.has(`main/fs-abc/manifests/${saved.snapshot}.json`));
    }), {}));

test("a checkpoint taken live leaves its sandbox running, records what bayma said it caught, is the base of its next, and changes no snapshot where it fails", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      const stateDir = stateDirIn(volume);
      mkdirSync(stateDir, { recursive: true });
      const lastSave = join(stateDir, "last-save.json");
      writeFileSync(lastSave, JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const here = yield* node("node-1");
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);

      const first = yield* here.agent.checkpoint(live("fs-abc"));
      const saved = here.releases.calls(RELEASE).findLast((args) => args.includes("checkpoint"));
      const LIVE_FLAGS = ["--leave-running", "--precopy=auto", "--precopy-throttle=on", "--direct"];
      assert.deepEqual(saved?.filter((arg) => LIVE_FLAGS.includes(arg)), LIVE_FLAGS);
      // Its hook told the save leaves its sandbox running, as a release's is not.
      assert.ok(saved?.includes(`--save-restore-exec-argv=${[...HOOK, "--leave-running"].join(" ")}`), saved?.join(" "));
      assert.deepEqual(first.live, { stateDir: STATE_DIR, ...CAUGHT });
      assert.deepEqual(yield* here.agent.current(workspace), first);
      // Its sandbox runs on from the image it was saved to, so the next is a delta of it.
      const second = yield* here.agent.checkpoint(live("fs-abc"));
      assert.deepEqual(second.layers.slice(1), first.layers);

      // runsc fails: the snapshot it had holds the sandbox still, which ran on.
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"), "");
      assert.equal(
        failure(yield* Effect.exit(here.agent.checkpoint(live("fs-abc")))),
        `checkpointing main/fs-abc failed: runsc checkpoint of ${RELEASE} failed: checkpoint failed: the sandbox is gone; its snapshot is kept, as a live checkpoint that fails changes nothing`,
      );
      rmSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"));
      assert.deepEqual(yield* here.agent.current(workspace), second);
      // What runsc saved of the writes since is gone with it, so the next is whole.
      const whole = yield* here.agent.checkpoint(live("fs-abc"));
      assert.equal(whole.layers.length, 1);

      // What bayma said the save caught cannot be told: no snapshot of it.
      for (const said of ["{", JSON.stringify({ schemaVersion: 2, ...CAUGHT }), JSON.stringify({ schemaVersion: 1, ...CAUGHT, more: true })]) {
        writeFileSync(lastSave, said);
        assert.match(failure(yield* Effect.exit(here.agent.checkpoint(live("fs-abc")))), /: what its live save caught cannot be told: .*\/attach\/ws\/home\/\.bayma\/last-save\.json is none of bayma's: .*; its snapshot is kept/u);
        assert.deepEqual(yield* here.agent.current(workspace), whole);
      }
      writeFileSync(lastSave, JSON.stringify({ schemaVersion: 1, ...CAUGHT }));

      // The commit fails, after runsc saved it: the snapshot it had is kept, what it staged goes, and the next is whole.
      s3.refuse = (method, key) => (method === "PUT" && key === "main/fs-abc/current.json" ? 500 : null);
      assert.match(failure(yield* Effect.exit(here.agent.checkpoint(live("fs-abc")))), /; its snapshot is kept, as a live checkpoint that fails changes nothing$/u);
      s3.refuse = () => null;
      assert.deepEqual(yield* here.agent.current(workspace), whole);
      assert.deepEqual(readdirSync(join(here.cacheDir, "main", "fs-abc", "layers")).filter((name) => name.startsWith(".")), []);
      assert.equal((yield* here.agent.checkpoint(live("fs-abc"))).layers.length, 1);
    })
  ));

/** Makes `release`'s runsc options, on the node whose releases are `releases`, take copy-on-write checkpoints, as an installation that asks for them does. */
const copyOnWrite = (releases: { readonly containerdDir: string }, release = RELEASE) =>
  writeFileSync(join(releases.containerdDir, `${gvisorHandler(release)}.toml`), 'restore_direct = true\n\n[runsc_config]\n  systemd-cgroup = "true"\n  cow = "on"\n');

test("an abort asked of a sandbox that takes no copy-on-write checkpoints, as runsc of a release that takes them says (its exit 6), is not asked, so a bind waits for the release and asks no more; any other refusal fails, as one of a release not under way yet, and so does 6 of a release before", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const asked = { namespace: SESSIONS, pod: POD, containerId: CONTAINER };
      const here = yield* node("node-1", { copiesOnWriteSince: RELEASE });
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true);
      const dir = here.releases.dirOf(RELEASE);
      writeFileSync(join(dir, "abort-status"), String(ABORT_RELEASE_COW_OFF));
      const logged: string[] = [];
      const answer = yield* here.agent.abortRelease(asked).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])));
      assert.equal(answer, false);
      assert.ok(logged.includes(`the sandbox of ${SESSIONS}/${POD} takes no copy-on-write checkpoints, so its release is not aborted, but waited for`), logged.join("\n"));
      writeFileSync(join(dir, "abort-status"), "1");
      assert.match(failure(yield* Effect.exit(here.agent.abortRelease(asked))), /takes no copy-on-write checkpoints/u);

      const before = yield* node("node-2", { copiesOnWriteSince: "20261102.0-eaucoin.99" });
      before.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true);
      writeFileSync(join(before.releases.dirOf(RELEASE), "abort-status"), String(ABORT_RELEASE_COW_OFF));
      assert.match(failure(yield* Effect.exit(before.agent.abortRelease(asked))), /takes no copy-on-write checkpoints/u);
    })
  ));

test("a copy-on-write release aborted for a bind of its session as it saves runs on: its image written, committed as a live save's, the base of its next; or failed, its snapshot kept as it was, its next whole; or, its sandbox stopped all the same, a release's", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      const stateDir = stateDirIn(volume);
      mkdirSync(stateDir, { recursive: true });
      writeFileSync(join(stateDir, "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const here = yield* node("node-1");
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      const dir = here.releases.dirOf(RELEASE);
      const asked = { namespace: SESSIONS, pod: POD, containerId: CONTAINER };
      // Asked of the sandbox whatever its release's options say, as only it knows how it was started: none under way, runsc says so.
      assert.match(failure(yield* Effect.exit(here.agent.abortRelease(asked))), /no copy-on-write release of .* is under way/u);
      assert.ok(here.releases.calls(RELEASE).some((args) => args.includes("--abort-release")));
      copyOnWrite(here.releases);
      assert.match(failure(yield* Effect.exit(here.agent.abortRelease(asked))), /no copy-on-write release of .* is under way/u);
      const before = yield* here.agent.checkpoint(live("fs-abc"));

      /** A release of the workspace, aborted once its save is under way, runsc exiting with `status`. */
      const aborted = (status: number) =>
        Effect.gen(function*() {
          writeFileSync(join(dir, "aborted-status"), String(status));
          writeFileSync(join(dir, "hold-checkpoint"), "");
          const releasing = yield* Effect.forkChild(Effect.exit(here.agent.checkpoint({ ...request("fs-abc"), stateDir: STATE_DIR })));
          while (!existsSync(join(dir, "releasing"))) yield* Effect.sleep(20);
          assert.equal(yield* here.agent.abortRelease(asked), true);
          const ended = yield* Fiber.join(releasing);
          rmSync(join(dir, "hold-checkpoint"), { force: true });
          return ended;
        });

      // Its image written: committed as a live save's, of what bayma caught, the current snapshot, the base of its next.
      const written = yield* aborted(3);
      assert.match(failure(written), /^the release of main\/fs-abc was aborted, and its sandbox runs on: its image committed as the snapshot \S+, as a live save's$/u);
      const current = yield* here.agent.current(workspace);
      assert.ok(current !== null && current.snapshot !== before.snapshot);
      assert.deepEqual([current.live, current.caught], [{ stateDir: STATE_DIR, ...CAUGHT }, undefined]);
      const next = yield* here.agent.checkpoint(live("fs-abc"));
      assert.deepEqual(next.layers.slice(1), current.layers);

      // Its image failed: its snapshot kept as it was, nothing of it staged left, its next whole.
      const failed = yield* aborted(4);
      assert.match(failure(failed), /^the release of main\/fs-abc was aborted, and its sandbox runs on: its image failed \(.*copy-on-write staging and its reserve are full.*\), its snapshot kept as it was$/u);
      assert.deepEqual(yield* here.agent.current(workspace), next);
      assert.deepEqual(readdirSync(join(here.cacheDir, "main", "fs-abc", "layers")).filter((name) => name.startsWith(".")), []);
      assert.equal((yield* here.agent.checkpoint(live("fs-abc"))).layers.length, 1);

      // Its sandbox stopped all the same, as runsc could not return it to its CPU limit: a release's snapshot.
      const stopped = yield* aborted(5);
      assert.ok(Exit.isSuccess(stopped));
      assert.deepEqual([stopped.value.caught, stopped.value.live], [{ stateDir: STATE_DIR, ...CAUGHT }, undefined]);
      assert.deepEqual(yield* here.agent.current(workspace), stopped.value);
    })
  ));

test("a copy-on-write release aborted as its sandbox's restore reads the bucket still leaves those reads alone, as its sandbox runs on and loads on; one whose image was written but not committed keeps its snapshot as it was, and forgets and revokes nothing", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const own = `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img`;
      // Restored from the bucket on another node, and resumed: its restore reads on in the background, by its token.
      const other = yield* node("node-2", { quietMs: 60_000 });
      yield* other.cache.clear("main", "fs-abc");
      const prepared = yield* preparing(other.agent, workspace);
      const token = tokenIn(prepared.imagePath);
      yield* other.agent.resume(resumeRequest(manifest.snapshot));
      assert.equal(yield* throughProxy(other, token, own), 200);
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      other.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      copyOnWrite(other.releases);
      const dir = other.releases.dirOf(RELEASE);
      const asked = { namespace: SESSIONS, pod: POD, containerId: CONTAINER };
      const aborted = Effect.gen(function*() {
        writeFileSync(join(dir, "aborted-status"), "3");
        writeFileSync(join(dir, "hold-checkpoint"), "");
        const releasing = yield* Effect.forkChild(Effect.exit(other.agent.checkpoint({ ...request("fs-abc"), stateDir: STATE_DIR })));
        while (!existsSync(join(dir, "releasing"))) yield* Effect.sleep(20);
        assert.equal(yield* other.agent.abortRelease(asked), true);
        const ended = yield* Fiber.join(releasing);
        rmSync(join(dir, "hold-checkpoint"), { force: true });
        return ended;
      });
      // Aborted, its image committed: its restore's reads go on, as its sandbox loads on.
      const written = yield* aborted;
      assert.match(failure(written), /its image committed as the snapshot \S+, as a live save's$/u);
      assert.equal(yield* throughProxy(other, token, own), 200);
      const before = yield* other.agent.current(workspace);
      assert.ok(before);
      // Aborted, its image written but its commit failing, as one another runsc saved is refused: kept as it was, nothing
      // forgotten nor revoked, and its next save whole, as nothing it could build on was kept.
      writeFileSync(join(dir, "saved-by"), "release-another");
      const uncommitted = yield* aborted;
      rmSync(join(dir, "saved-by"), { force: true });
      assert.match(failure(uncommitted), /^the release of main\/fs-abc was aborted, and its sandbox runs on: its image failed \(its image was written, but committing it failed: .*\), its snapshot kept as it was$/u);
      assert.deepEqual(yield* other.agent.current(workspace), before);
      assert.equal(yield* throughProxy(other, token, own), 200);
    })
  ));

test("a release that ends its pod, as a drain's or a deleted pod's does, is never aborted for a bind, its save keeping the session; and a release's save exiting as an aborted one's would, under a runsc that exits so for another reason, is not taken as aborted unless it was a release", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const here = yield* node("node-1");
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      copyOnWrite(here.releases);
      const dir = here.releases.dirOf(RELEASE);
      const asked = { namespace: SESSIONS, pod: POD, containerId: CONTAINER };
      writeFileSync(join(dir, "hold-checkpoint"), "");
      const ending = yield* Effect.forkChild(Effect.exit(here.agent.checkpoint({ ...request("fs-abc"), stateDir: STATE_DIR, ending: true })));
      while (!existsSync(join(dir, "releasing"))) yield* Effect.sleep(20);
      assert.equal(yield* here.agent.abortRelease(asked), false);
      assert.ok(!existsSync(join(dir, "abort-release")));
      rmSync(join(dir, "hold-checkpoint"), { force: true });
      assert.ok(Exit.isSuccess(yield* Fiber.join(ending)));
      // A live save exiting 3, as no runsc's live save does: a failure, never a release aborted.
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      writeFileSync(join(dir, "checkpoint-status"), "3");
      const odd = yield* Effect.exit(here.agent.checkpoint(live("fs-abc")));
      rmSync(join(dir, "checkpoint-status"), { force: true });
      assert.ok(Exit.isFailure(odd) && !/was aborted/u.test(failure(odd)), failure(odd));
    })
  ));

test("a copy-on-write save says the pause its summary says, not runsc's whole run; and a release aborted, its image failing, is counted aborted", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const here = yield* node("node-1", { savesSummarySince: RELEASE });
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      copyOnWrite(here.releases);
      // The fake's summary says 1.5 ms.
      assert.equal((yield* here.agent.checkpoint(live("fs-abc"))).pauseMs, 2);
      const dir = here.releases.dirOf(RELEASE);
      const counted = yield* Effect.promise(() => added("alasio.node_agent.checkpoints", () => Effect.runPromise(Effect.gen(function*() {
        writeFileSync(join(dir, "aborted-status"), "4");
        writeFileSync(join(dir, "hold-checkpoint"), "");
        const releasing = yield* Effect.forkChild(Effect.exit(here.agent.checkpoint({ ...request("fs-abc"), stateDir: STATE_DIR })));
        while (!existsSync(join(dir, "releasing"))) yield* Effect.sleep(20);
        yield* here.agent.abortRelease({ namespace: SESSIONS, pod: POD, containerId: CONTAINER });
        yield* Fiber.join(releasing);
        rmSync(join(dir, "hold-checkpoint"), { force: true });
      }))));
      assert.deepEqual(Object.keys(counted).filter((each) => each.includes("ReleaseAborted") || each.includes("RunscError")), ["alasio.node_agent.checkpoint.outcome=ReleaseAborted"]);
    })
  ));

test("a live copy-on-write save that finds its staging full is deferred: what it wrote unstaged, its snapshot kept, its sandbox running on, and its next a delta of the same base, its writes since still tracked", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const here = yield* node("node-1");
      here.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      copyOnWrite(here.releases);
      const first = yield* here.agent.checkpoint(live("fs-abc"));
      const dir = here.releases.dirOf(RELEASE);
      writeFileSync(join(dir, "fail-checkpoint"), "checkpoint failed: a write waited 10ms for captured pages to be written: copy-on-write staging and its reserve are full");
      const deferred = yield* Effect.exit(here.agent.checkpoint(live("fs-abc")));
      rmSync(join(dir, "fail-checkpoint"));
      assert.match(failure(deferred), /^the save of main\/fs-abc is deferred, a write of its sandbox finding its copy-on-write staging full, its store lagging its writes: .*; its snapshot is kept, and its sandbox runs on$/u);
      assert.deepEqual(yield* here.agent.current(workspace), first);
      assert.deepEqual(readdirSync(join(here.cacheDir, "main", "fs-abc", "layers")).filter((name) => name.startsWith(".")), []);
      const next = yield* here.agent.checkpoint(live("fs-abc"));
      assert.deepEqual(next.layers.slice(1), first.layers);
    })
  ));

test("a release's snapshot records the generation of bayma's state its save caught, read as its container's bundle said it before the save ended the container; a sandbox restored from it resumes only while bayma's state generation is that one", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      const stateDir = stateDirIn(volume);
      mkdirSync(stateDir, { recursive: true });
      writeFileSync(join(stateDir, "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const mounted = [{ destination: "/attach", source: volume }];
      const taker = yield* node("node-1");
      taker.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, mounted);
      const released = yield* taker.agent.checkpoint({ ...request("fs-abc"), stateDir: STATE_DIR });
      assert.deepEqual([released.caught, released.live], [{ stateDir: STATE_DIR, ...CAUGHT }, undefined]);
      // One whose request names no state directory records none, as before.
      assert.equal((yield* taker.agent.checkpoint(request("fs-other"))).caught, undefined);
      // Restored on another node: let run while bayma's state is at that generation, and refused once it has moved on, left paused.
      const there = yield* node("node-2");
      for (const id of [CONTAINER, OTHER_CONTAINER]) there.releases.runs(id, RELEASE, SESSIONS, POD, true, id === CONTAINER ? mounted : []);
      yield* preparing(there.agent, workspace);
      const resumes = () => there.releases.calls(RELEASE).filter((args) => args.includes("resume")).length;
      writeFileSync(join(stateDir, "generation.json"), JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation + 1 }));
      const refused = yield* Effect.flip(there.agent.resume(resumeRequest(released.snapshot)));
      assert.equal(refused.message, `the snapshot ${released.snapshot} of main/fs-abc holds the session no more: bayma's state generation is 6, and was 5 as it was saved; its sandbox is left paused`);
      assert.equal(resumes(), 0);
      writeFileSync(join(stateDir, "generation.json"), JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation }));
      yield* there.agent.resume(resumeRequest(released.snapshot));
      assert.equal(resumes(), 2);
    })
  ));

test("a release's save whose last-save.json cannot be read once runsc's save has ended its sandbox is kept, its snapshot recording no generation of bayma's state, said and counted", () =>
  added("alasio.node_agent.checkpoint.uncaught", () =>
    withBucket(({ node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
        yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
        const stateDir = stateDirIn(volume);
        mkdirSync(stateDir, { recursive: true });
        writeFileSync(join(stateDir, "last-save.json"), "{");
        const taker = yield* node("node-1");
        taker.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
        const released = yield* taker.agent.checkpoint({ ...request("fs-abc"), stateDir: STATE_DIR });
        assert.deepEqual([released.caught, released.live], [undefined, undefined]);
        assert.equal((yield* taker.agent.current(workspace))?.snapshot, released.snapshot);
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "": 1 })));

test("a sandbox restored from a snapshot taken live resumes only while bayma's state generation is the one it caught, read on its volume as untrusted", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const outside = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(outside, { recursive: true, force: true })));
      // The pod's directory, mounted at /attach; beside it, outside it, what the sandbox may link to,
      // a generation that matches: one read there would let the sandbox resume.
      const volume = join(outside, "volume");
      const elsewhere = join(outside, "elsewhere");
      const matching = JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation });
      mkdirSync(elsewhere, { recursive: true });
      writeFileSync(join(elsewhere, "generation.json"), matching);
      const stateDir = stateDirIn(volume);
      const file = join(stateDir, "generation.json");
      const reset = () => {
        rmSync(stateDir, { recursive: true, force: true });
        mkdirSync(stateDir, { recursive: true });
      };
      const generation = (written: string | Buffer) => {
        reset();
        writeFileSync(file, written);
      };
      const mounted = [{ destination: "/attach", source: volume }];

      const taker = yield* node("node-1");
      taker.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, mounted);
      reset();
      writeFileSync(join(stateDir, "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      const snapshot = yield* taker.agent.checkpoint(live("fs-abc"));
      const there = yield* node("node-2");
      for (const id of [CONTAINER, OTHER_CONTAINER]) there.releases.runs(id, RELEASE, SESSIONS, POD, true, id === CONTAINER ? mounted : []);
      yield* preparing(there.agent, workspace);
      const resumes = () => there.releases.calls(RELEASE).filter((args) => args.includes("resume")).length;
      const refused = (agent: NodeAgent, why: RegExp) =>
        Effect.gen(function*() {
          const before = resumes();
          const said = failure(yield* Effect.exit(agent.resume(resumeRequest(snapshot.snapshot)).pipe(Effect.timeout("5 seconds"))));
          assert.match(said, new RegExp(`^the snapshot ${snapshot.snapshot} of main/fs-abc holds the session no more: ${why.source}; its sandbox is left paused$`, "u"));
          assert.equal(resumes(), before);
        });

      // Nothing its clients were told of happened since the save, as bayma's padding leaves it: it resumes.
      generation(matching.padEnd(127) + "\n");
      yield* there.agent.resume(resumeRequest(snapshot.snapshot));
      assert.equal(resumes(), 2);

      // The generation moved on, or there is none.
      generation(JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation + 1 }));
      yield* refused(there.agent, /bayma's state generation is 6, and was 5 as it was saved/u);
      reset();
      yield* refused(there.agent, /.*\/volume\/ws\/home\/\.bayma\/generation\.json cannot be opened: there is none/u);

      // A link at any name of its path, to what is outside the volume, or to the node's own files, is not followed.
      const linked = /.*\/volume\/ws\/home\/\.bayma(\/generation\.json)? cannot be opened: it is a symbolic link, which is not followed, or no directory/u;
      reset();
      symlinkSync(join(elsewhere, "generation.json"), file);
      yield* refused(there.agent, linked);
      reset();
      symlinkSync("/etc/shadow", file);
      yield* refused(there.agent, linked);
      rmSync(stateDir, { recursive: true, force: true });
      symlinkSync(elsewhere, stateDir);
      yield* refused(there.agent, linked);

      // A FIFO is never opened, so not waited on, as a writer waiting for its reader shows,
      // which the agent's opening it would let write; a directory is no file either.
      reset();
      execFileSync("mkfifo", [file]);
      const wrote = join(outside, "wrote");
      const writer = spawn(process.execPath, ["-e", 'const fs = require("fs"); process.stdout.write("opening\\n"); fs.openSync(process.argv[1], "w"); fs.writeFileSync(process.argv[2], "")', file, wrote], { stdio: ["ignore", "pipe", "ignore"] });
      yield* Effect.addFinalizer(() => Effect.sync(() => writer.kill("SIGKILL")));
      yield* Effect.promise(() => new Promise((resolve) => writer.stdout.once("data", resolve)));
      // Waiting in its open by now.
      yield* Effect.sleep("100 millis");
      yield* refused(there.agent, /.*\/generation\.json is not a regular file/u);
      yield* Effect.sleep("300 millis");
      assert.equal(existsSync(wrote), false, "the agent opened the FIFO");
      writer.kill("SIGKILL");
      reset();
      mkdirSync(file);
      yield* refused(there.agent, /.*\/generation\.json is not a regular file/u);

      // One larger than the agent reads is not read.
      generation("");
      truncateSync(file, STATE_FILE_BYTES + 1);
      yield* refused(there.agent, new RegExp(`.*/generation\\.json is ${STATE_FILE_BYTES + 1} bytes, more than the ${STATE_FILE_BYTES} read of it`, "u"));

      // One that is not bayma's generation, as it says it, of a schema it knows, is none.
      for (const malformed of [
        "{",
        JSON.stringify({ schemaVersion: 2, generation: CAUGHT.generation }),
        JSON.stringify({ schemaVersion: 1, generation: -1 }),
        JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation, more: true }),
        Buffer.from([0x7b, 0xff, 0x7d]),
      ]) {
        generation(malformed);
        yield* refused(there.agent, /\/attach\/ws\/home\/\.bayma\/generation\.json is none of bayma's: [^\n]+/u);
      }

      // One not read within its time, as a volume that hangs would leave it, is unread: here the
      // container's spec, which the agent reads first, made a FIFO no one writes yet.
      generation(matching);
      const spec = join(there.releases.bundleOf(CONTAINER), "config.json");
      const specified = readFileSync(spec);
      rmSync(spec);
      execFileSync("mkfifo", [spec]);
      const resumed = resumes();
      const slow = failure(yield* Effect.exit(there.agent.resume(resumeRequest(snapshot.snapshot)).pipe(Effect.timeout(STATE_READ_TIMEOUT_MS + 10_000))));
      // What waits on it is given it, and ends.
      const writing = openSync(spec, constants.O_WRONLY | constants.O_NONBLOCK);
      writeSync(writing, specified);
      closeSync(writing);
      rmSync(spec);
      writeFileSync(spec, specified);
      assert.equal(slow, `the snapshot ${snapshot.snapshot} of main/fs-abc holds the session no more: ${STATE_DIR}/generation.json was not read within ${STATE_READ_TIMEOUT_MS / 1000} s; its sandbox is left paused`);
      assert.equal(resumes(), resumed);

      // No volume of its pod holds bayma's state directory.
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, []);
      yield* refused(there.agent, /no volume of its pod holds \/attach\/ws\/home\/\.bayma\/generation\.json/u);
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, mounted);

      // An agent started since the prepare tells the snapshot from the manifest its cache keeps beside it.
      const again = yield* there.restarted;
      generation(JSON.stringify({ schemaVersion: 1, generation: 9 }));
      yield* refused(again, /bayma's state generation is 9, and was 5 as it was saved/u);
      generation(matching);
      yield* again.resume(resumeRequest(snapshot.snapshot));
      // One whose cache keeps no manifest of it reads the bucket's, and one neither holds is not let run either.
      const unkept = yield* there.restarted;
      rmSync(join(there.cacheDir, "main", "fs-abc", "manifest.json"));
      generation(JSON.stringify({ schemaVersion: 1, generation: 9 }));
      yield* refused(unkept, /bayma's state generation is 9, and was 5 as it was saved/u);
      generation(matching);
      // One the bucket fails to give is not let run either, but as the bucket's failure, which may pass, not as one refused.
      const manifestKey = `main/fs-abc/manifests/${snapshot.snapshot}.json`;
      s3.refuse = (method, key) => (method === "GET" && key === manifestKey ? 403 : null);
      const before = resumes();
      const unread = yield* Effect.exit(unkept.resume(resumeRequest(snapshot.snapshot)));
      s3.refuse = () => null;
      assert.ok(Exit.isFailure(unread) && Cause.findErrorOption(unread.cause).pipe(Option.map(({ _tag }) => _tag), Option.getOrUndefined) === "S3Error", failure(unread));
      assert.equal(resumes(), before);
      s3.objects.delete(manifestKey);
      yield* refused(unkept, /its manifest cannot be read, so whether it may run cannot be told: neither this node nor the bucket holds it/u);
    })
  ));

/** The token of the gofer's options in `imagePath`, as the agent gave it. */
const tokenIn = (imagePath: string) => {
  const { credentials } = goferOptionsOf(imagePath).options as { credentials: { access_key_id: string; secret_access_key: string } };
  return { accessKeyId: credentials.access_key_id, secretAccessKey: credentials.secret_access_key };
};

/** The status of a GET of `key` through `node`'s proxy of the bucket, signed with `token`, of `range` if given. */
const throughProxy = (node: Node, token: { readonly accessKeyId: string; readonly secretAccessKey: string }, key: string, range?: string): Effect.Effect<number> =>
  Effect.promise(() =>
    new Promise<number>((resolve, reject) => {
      const url = new URL(node.storeProxy.endpoint);
      const empty = createHash("sha256").update("").digest("hex");
      const headers: Record<string, string> = { host: url.host, "x-amz-date": new Date().toISOString().replace(/[-:]|\.\d{3}/gu, ""), "x-amz-content-sha256": empty, ...(range === undefined ? {} : { range }) };
      headers["authorization"] = sigV4Authorization({ method: "GET", path: `/snapshots/${key}`, query: {}, headers: { ...headers }, payloadHash: empty }, { region: "us-east-1", service: "s3" }, token);
      const asked = httpRequest({ host: url.hostname, port: url.port, path: `/snapshots/${key}`, headers }, (response) => {
        response.resume();
        resolve(response.statusCode ?? 0);
      });
      asked.on("error", reject);
      asked.end();
    })
  );

test("a restore from the bucket reads its own images through the agent by a token of its own, which its sandbox's resume lets read on in the background, and its abandon, its next prepare and its next checkpoint revoke", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const [image] = manifest.layers;
      assert.ok(image);
      const own = `main/fs-abc/layers/${image.digest}/pages.img`;
      const others = (yield* taker.agent.checkpoint(request("fs-other", OTHER_CONTAINER))).layers[0]?.digest;
      // Its restores' reads quiet soon once resumed, as runsc says nothing of their bytes here.
      const other = yield* node("node-2", { quietMs: 100 });
      /** Prepared from the bucket, as a node whose cache holds none of it does, once what a prepare before fetched is cleared: the token it was given. */
      let fetching: Manifest | null = null;
      /** The gofer's options file of the last prepared, which holds its token. */
      let options = "";
      const preparedRemote = Effect.gen(function*() {
        if (fetching) yield* fetched(other, fetching);
        yield* other.cache.clear("main", "fs-abc");
        const prepared = yield* preparing(other.agent, workspace);
        assert.equal(prepared.source, "bucket");
        fetching = prepared.manifest;
        options = join(prepared.imagePath, "s3_opts.json");
        return tokenIn(prepared.imagePath);
      });
      const first = yield* preparedRemote;
      assert.equal(yield* throughProxy(other, first, own), 200);
      // The workspace's images alone.
      assert.equal(yield* throughProxy(other, first, `main/fs-other/layers/${others}/pages.img`), 403);
      // Prepared again: a token of its own, the one before revoked.
      const second = yield* preparedRemote;
      assert.deepEqual([yield* throughProxy(other, first, own), yield* throughProxy(other, second, own)], [403, 200]);
      // Abandoned: revoked, and its options, which its gofer read as it began, gone from the node.
      assert.ok(existsSync(options));
      yield* other.agent.abandon({ ...workspace, namespace: SESSIONS, pod: POD, uid: POD_UID });
      assert.equal(yield* throughProxy(other, second, own), 403);
      assert.ok(!existsSync(options));
      // Resumed, it reads on, as its restore reads in the background what its sandbox did not touch first, its options gone.
      const third = yield* preparedRemote;
      assert.ok(existsSync(options));
      yield* other.agent.resume(resumeRequest(manifest.snapshot));
      assert.equal(yield* throughProxy(other, third, own), 200);
      assert.ok(!existsSync(options));
      // Its sandbox checkpointed live, all of its memory read: revoked.
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      writeFileSync(join(stateDirIn(volume), "generation.json"), JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation }));
      other.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      // Its reads quiet past their quiet, done reading, as a live checkpoint waits for.
      yield* Effect.sleep("300 millis");
      yield* other.agent.checkpoint(live("fs-abc"));
      assert.equal(yield* throughProxy(other, third, own), 403);
      // And at its release, its sandbox ending.
      const fourth = yield* preparedRemote;
      yield* other.agent.resume(resumeRequest((yield* other.agent.current(workspace))?.snapshot ?? ""));
      assert.equal(yield* throughProxy(other, fourth, `main/fs-abc/layers/${(yield* other.agent.current(workspace))?.layers[0]?.digest}/pages.img`), 200);
      yield* other.agent.checkpoint(request("fs-abc"));
      assert.equal(yield* throughProxy(other, fourth, own), 403);
      // A prepare from the cache, as of one now held, revokes the one before it too: fetched once
      // that restore, resumed, is done reading.
      const fifth = yield* preparedRemote;
      const current = (yield* other.agent.current(workspace))!;
      yield* other.agent.resume(resumeRequest(current.snapshot));
      yield* cached(other, current);
      assert.equal((yield* preparing(other.agent, workspace)).source, "cache");
      assert.equal(yield* throughProxy(other, fifth, own), 403);
    })
  ));

test("a restore from the bucket reads on through its sandbox's resume, however long after its prepare bayma's hook, which the resume runs, waits on its pages", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const manifest = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const own = `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img`;
      // Its containers' resume held until the test lets it end, as bayma's hook, which runsc's resume runs, waits on pages.
      const begun = Deferred.makeUnsafe<void>();
      const ended = Deferred.makeUnsafe<void>();
      const there = yield* node("node-2", {
        preparedForMs: 500,
        runsc: (runsc) => ({ ...runsc, resume: (release, id, timeoutMs) => Deferred.succeed(begun, undefined).pipe(Effect.andThen(Deferred.await(ended)), Effect.andThen(runsc.resume(release, id, timeoutMs))) }),
      });
      const prepared = yield* preparing(there.agent, { environment: "main", workspace: "fs-abc" });
      assert.equal(prepared.source, "bucket");
      const resuming = yield* Effect.forkChild(there.agent.resume(resumeRequest(manifest.snapshot)));
      yield* Deferred.await(begun);
      // Its resume under way past the time its prepare gave its token: its reads go on.
      yield* Effect.sleep("700 millis");
      assert.equal(yield* throughProxy(there, tokenIn(prepared.imagePath), own), 200);
      yield* Deferred.succeed(ended, undefined);
      yield* Fiber.join(resuming);
    })
  ));

test("a resume interrupted as runsc resumes its sandbox's containers resumes each of them first, its sandbox known to run from its snapshot, whose delta its next checkpoint saves", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [baseImage] = base.layers;
      assert.ok(baseImage);
      // Its first container's resume held until the test lets it end; each resumed noted as runsc ends its resume.
      const begun = Deferred.makeUnsafe<void>();
      const ended = Deferred.makeUnsafe<void>();
      const resumed: string[] = [];
      const there = yield* node("node-2", {
        runsc: (runsc) => ({
          ...runsc,
          resume: (release, id, timeoutMs) =>
            Deferred.succeed(begun, undefined).pipe(
              Effect.andThen(Deferred.await(ended)),
              Effect.andThen(runsc.resume(release, id, timeoutMs)),
              Effect.andThen(Effect.sync(() => void resumed.push(id))),
            ),
        }),
      });
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      const resuming = yield* Effect.forkChild(there.agent.resume(resumeRequest(manifest.snapshot)));
      yield* Deferred.await(begun);
      // Interrupted as its request's end interrupts it: the interrupt waits for runsc's resume of each container.
      const interrupting = yield* Effect.forkChild(Fiber.interrupt(resuming));
      yield* Effect.sleep("200 millis");
      assert.equal(interrupting.pollUnsafe(), undefined);
      assert.deepEqual(resumed, []);
      yield* Deferred.succeed(ended, undefined);
      yield* Fiber.join(interrupting);
      assert.deepEqual(resumed, [CONTAINER, OTHER_CONTAINER]);
      // Known to run from the snapshot it was restored from: its next checkpoint a delta of it.
      yield* fetched(there, base);
      yield* there.agent.checkpoint(request("fs-abc"));
      const saved = there.releases.calls(RELEASE).findLast((args) => args.includes("checkpoint"));
      assert.ok(saved?.includes(`--parent-image-path=${join(there.cacheDir, "main", "fs-abc", "layers", baseImage.digest)}`));
    })
  ));

test("a restore that asks for its checkpoint gofer through the agent's socket, reading again pages a read of failed, is given options that say so, its token one the agent's drain does not wait on; one that asks for none reads over TCP as before", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const manifest = yield* here.agent.checkpoint(request("fs-abc"));
      const [own] = manifest.layers;
      assert.ok(own);
      const there = yield* node("node-2", { socket: true });
      const where = (options: Record<string, unknown>) => {
        const { credentials: _, ...rest } = options;
        return rest;
      };
      const through = yield* preparing(there.agent, { ...workspace, gofer: { transport: "socket", pagesRetry: true } });
      assert.equal(through.source, "bucket");
      assert.deepEqual(where(goferOptionsOf(through.imagePath).options), {
        endpoint: "http://alasio-node-agent",
        socket: there.storeProxy.socket,
        region: "us-east-1",
        bucket: "snapshots",
        object_prefix: `main/fs-abc/layers/${own.digest}/`,
        layers_prefix: "main/fs-abc/layers/",
        addressing: "path",
        read_parallel: 16,
        pages_retry: "while-running",
      });
      // Through the socket, its restore waits for the agent that comes back: the drain does not wait on it.
      assert.equal(there.storeProxy.reading(), 0);
      // Over TCP, as a release before the first that restores through the socket asks, or none.
      for (const gofer of [{ transport: "tcp", pagesRetry: false } as const, undefined]) {
        const over = yield* preparing(there.agent, { ...workspace, ...(gofer === undefined ? {} : { gofer }) });
        assert.deepEqual(where(goferOptionsOf(over.imagePath).options), {
          endpoint: there.storeProxy.endpoint,
          region: "us-east-1",
          bucket: "snapshots",
          object_prefix: `main/fs-abc/layers/${own.digest}/`,
          layers_prefix: "main/fs-abc/layers/",
          addressing: "path",
          read_parallel: 16,
        });
        assert.equal(there.storeProxy.reading(), 1);
      }
      // Asked for the socket of an agent that serves none, it reads over TCP, said so.
      const plain = yield* node("node-3");
      const asked = yield* preparing(plain.agent, { ...workspace, gofer: { transport: "socket", pagesRetry: true } });
      assert.deepEqual(where(goferOptionsOf(asked.imagePath).options), {
        endpoint: plain.storeProxy.endpoint,
        region: "us-east-1",
        bucket: "snapshots",
        object_prefix: `main/fs-abc/layers/${own.digest}/`,
        layers_prefix: "main/fs-abc/layers/",
        addressing: "path",
        read_parallel: 16,
        pages_retry: "while-running",
      });
    })
  ));

test("a restore from the bucket is told the bytes of pages its image holds, of every layer, as runsc says, and its agent's stop waits for them all, however quiet its reads; told none, or not in time, its quiet", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const own = `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img`;
      // Its image's pages, 4096 bytes, and a layer's beside them, the rest of what runsc says
      // of the image (./support/runsc-image-inspect.json): 45056 bytes in all.
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
      const there = yield* node("node-2", { quietMs: 100, inspectTimeoutMs: 2000 });
      const said = (name: string, on: boolean) => {
        const path = join(there.releases.releasesDir, RELEASE, name);
        if (on) writeFileSync(path, "");
        else rmSync(path, { force: true });
      };
      const restored = Effect.gen(function*() {
        yield* there.cache.clear("main", "fs-abc");
        const prepared = yield* preparing(there.agent, workspace);
        assert.equal(prepared.source, "bucket");
        const token = tokenIn(prepared.imagePath);
        yield* there.agent.resume(resumeRequest(manifest.snapshot));
        return token;
      });
      // Told its 45056 bytes: reading, its reads however far apart, until it was served them all.
      said("remote-inspect", true);
      const token = yield* restored;
      yield* Effect.sleep("400 millis");
      assert.equal(there.storeProxy.reading(), 1);
      assert.equal(yield* throughProxy(there, token, own), 200);
      yield* Effect.sleep("400 millis");
      assert.equal(there.storeProxy.reading(), 1);
      assert.equal(yield* throughProxy(there, token, layer), 200);
      yield* Effect.sleep("50 millis");
      assert.equal(there.storeProxy.reading(), 0);
      // Its images fetched into the cache once it is done reading, before the next restore clears it.
      yield* cached(there, manifest);
      // Told none, as runsc fails to say: done once its quiet has passed.
      said("remote-inspect", false);
      yield* restored;
      yield* Effect.sleep("400 millis");
      assert.equal(there.storeProxy.reading(), 0);
      yield* cached(there, manifest);
      // Not told in time, as runsc hangs: the same, its runsc killed.
      said("hang-inspect", true);
      yield* restored;
      yield* Effect.sleep("300 millis");
      assert.equal(there.storeProxy.reading(), 1);
      yield* Effect.sleep("2000 millis");
      assert.equal(there.storeProxy.reading(), 0);
      const inspecting = execFileSync("ps", ["-eo", "args"], { encoding: "utf8" }).split("\n").filter((line) => line.includes(join(there.releases.releasesDir, RELEASE)) && line.includes("inspect"));
      assert.deepEqual(inspecting, []);
      said("hang-inspect", false);
      yield* cached(there, manifest);
    })
  ));

test("a restore from the bucket's images are fetched into the cache once it is done reading the bucket, served every byte of pages runsc says it reads, or once it ends, not beside it", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const own = `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img`;
      // Its image's pages, 4096 bytes, and a layer's beside them: 45056 bytes in all, as runsc
      // says of the image (./support/runsc-image-inspect.json).
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
      const there = yield* node("node-2");
      writeFileSync(join(there.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const restored = Effect.gen(function*() {
        yield* there.cache.clear("main", "fs-abc");
        const prepared = yield* preparing(there.agent, workspace);
        assert.equal(prepared.source, "bucket");
        const token = tokenIn(prepared.imagePath);
        yield* there.agent.resume(resumeRequest(manifest.snapshot));
        return token;
      });
      // Reading: nothing fetched, until it has been served all its pages.
      const token = yield* restored;
      yield* Effect.sleep("1500 millis");
      assert.deepEqual(imagesOf(there, "fs-abc"), []);
      assert.equal(yield* throughProxy(there, token, own), 200);
      yield* Effect.sleep("1500 millis");
      assert.deepEqual(imagesOf(there, "fs-abc"), []);
      assert.equal(yield* throughProxy(there, token, layer), 200);
      yield* fetched(there, manifest);
      // Ended before, as its sandbox is abandoned: fetched then.
      yield* restored;
      yield* Effect.sleep("1500 millis");
      assert.deepEqual(imagesOf(there, "fs-abc"), []);
      yield* there.agent.abandon({ ...workspace, namespace: SESSIONS, pod: POD, uid: POD_UID });
      yield* fetched(there, manifest);
    })
  ));

/** The served file the gofer of a restore that reads the bucket by URLs counts in, as its options at `imagePath` say, while they are there. */
const servedFileOf = (imagePath: string): string => goferOptionsOf(imagePath).options["served_file"] as string;

/** Writes what the gofer of a restore that reads the bucket by URLs counts in its served file `file`: `bytes`, and `gets` GETs, the file replaced whole. */
const servedBy = (file: string, bytes: number, gets = 1): void => {
  writeFileSync(`${file}.new`, `${bytes} ${gets}\n`);
  renameSync(`${file}.new`, file);
};

/** What `run` logs, as the agent's logger says it, each line's words, and what it came to. */
const logging = <A, E, R>(run: Effect.Effect<A, E, R>) =>
  Effect.gen(function*() {
    const logged: string[] = [];
    const exit = yield* run.pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])), Effect.exit);
    return { logged, exit };
  });

test("a restore from the bucket under a release that reads it by URLs is given, in a file root's alone, of each file it reads of each image of its chain, a URL presigned by the agent's keys for that object alone, by GET alone, for URL_TTL_MS, and no credentials, its options root's alone; its gofer counts in a file of its own beside them, which the copy runsc inspects the image by names none; nothing it is given, answers, logs or traces holds the agent's secret, nor its answer, logs or traces a URL's signature; under a release before, it reads through the proxy", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      // Restored on another node, its next snapshot there a delta of it: a chain of two images.
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* fetched(there, base);
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const [own, layer] = delta.layers;
      assert.ok(own && layer);
      /** The options of each image runsc inspected in the bucket, as it read them. */
      const inspected: string[] = [];
      const byUrl = yield* node("node-3", {
        restoresByUrlSince: RELEASE,
        restoresWithETagsSince: RELEASE,
        runsc: (runsc) => ({
          ...runsc,
          inspect: (release, imagePath) =>
            Effect.sync(() => {
              if (existsSync(join(imagePath, "s3_opts.json"))) inspected.push(readFileSync(join(imagePath, "s3_opts.json"), "utf8"));
            }).pipe(Effect.andThen(runsc.inspect(release, imagePath))),
        }),
      });
      writeFileSync(join(byUrl.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const since = ended().length;
      const { logged, exit } = yield* logging(preparing(byUrl.agent, workspace));
      assert.ok(Exit.isSuccess(exit));
      const prepared = exit.value;
      assert.equal(prepared.source, "bucket");
      const { files, mode, options } = goferOptionsOf(prepared.imagePath);
      assert.deepEqual([files, mode], [["s3_opts.json"], "600"]);
      const { urls_file: urlsFile, served_file: servedFile, etags, ...rest } = options as { readonly urls_file: string; readonly served_file: string; readonly etags: Record<string, string> };
      assert.deepEqual(rest, { bucket: "snapshots", object_prefix: `main/fs-abc/layers/${own.digest}/`, layers_prefix: "main/fs-abc/layers/", read_parallel: 16 });
      // Its count in a file of its own beside them; its URLs in a file of its own, root's alone, apart from them, which its agent signs anew.
      assert.equal(dirname(servedFile), prepared.imagePath);
      assert.match(basename(servedFile), /^served-[0-9a-f]{16}$/u);
      assert.match(urlsFile, /\/node-3\/urls\/gofer-[0-9a-f]{20}\.json$/u);
      assert.equal((statSync(urlsFile).mode & 0o777).toString(8), "600");
      const urls = JSON.parse(readFileSync(urlsFile, "utf8")) as Record<string, string>;
      // Each file its restore reads: its own image's every one, its layer's pages and their metadata alone; each by its ETag too.
      const paths = [...own.files.map(({ path }) => path), ...["pages.img", "pages_meta.img"].map((path) => `layers/${layer.digest}/${path}`)].sort();
      assert.deepEqual(Object.keys(urls).sort(), paths);
      assert.deepEqual(Object.keys(etags).sort(), [...own.files.map(({ path }) => path), ...layer.files.map(({ path }) => `layers/${layer.digest}/${path}`)].sort());
      const keyOf = (path: string): string => (path.startsWith("layers/") ? `main/fs-abc/${path}` : `main/fs-abc/layers/${own.digest}/${path}`);
      for (const [path, url] of Object.entries(urls)) {
        const parsed = new URL(url);
        assert.equal(parsed.origin, new URL(s3.endpoint).origin);
        assert.equal(decodeURIComponent(parsed.pathname), `/snapshots/${keyOf(path)}`);
        assert.equal(parsed.searchParams.get("X-Amz-Expires"), String((URL_TTL_MS + SIGNED_BEFORE_MS) / 1000));
        assert.equal(parsed.searchParams.get("X-Amz-SignedHeaders"), "host");
        const got = yield* Effect.promise(() => fetch(url));
        assert.equal(got.status, 200);
        assert.deepEqual(Buffer.from(yield* Effect.promise(() => got.arrayBuffer())), s3.objects.get(keyOf(path)));
        assert.equal((yield* Effect.promise(() => fetch(url, { method: "PUT", body: "x" }))).status, 403);
      }
      // Of its object alone: its signature on another's is refused.
      assert.equal((yield* Effect.promise(() => fetch(urls["pages.img"]!.replace(own.digest, layer.digest)))).status, 403);
      // Read by its gofer's count, not through the proxy, whose drain does not wait on it.
      assert.ok(byUrl.goferReads.follows("main/fs-abc"));
      assert.equal(byUrl.storeProxy.reading(), 0);
      // runsc inspects the image by a copy of its options that names no served file, as its reads are not the restore's.
      yield* Effect.sync(() => inspected.length).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count > 0 }), Effect.timeout("10 seconds"));
      const { served_file: _, ...copied } = options;
      assert.deepEqual(JSON.parse(inspected[0] ?? ""), copied);
      // No secret of the agent's in what the restore is given, nor any signature in what the agent logs or traces.
      const signatures = Object.values(urls).map((url) => new URL(url).searchParams.get("X-Amz-Signature") ?? "");
      for (const text of [readFileSync(join(prepared.imagePath, "s3_opts.json"), "utf8"), ...inspected]) assert.ok(!text.includes(CREDENTIALS.secretAccessKey));
      const told = [JSON.stringify(prepared), ...logged, ...ended().slice(since).flatMap((span) => [span.name, JSON.stringify(span.attributes), ...span.events.map((event) => JSON.stringify(event))])].join("\n");
      for (const secret of [CREDENTIALS.secretAccessKey, ...signatures]) assert.ok(!told.includes(secret), `logged or traced ${secret}`);
      assert.equal(endedSpan("alasio.node_agent.prepare").attributes["alasio.snapshot.read_path"], "presigned");
      // And its log says how it reads.
      assert.ok(logged.some((line) => new RegExp(`^prepared the snapshot ${prepared.manifest.snapshot} of main/fs-abc from the bucket, read by URLs straight from the store: \\d+ bytes in \\d+ ms$`, "u").test(line)), logged.join("\n"));

      // Under a release before the first that reads by URLs: through the proxy, by a token of its own.
      const before = yield* node("node-4", { restoresByUrlSince: "20260921.0-eaucoin.9" });
      const { logged: loggedProxied, exit: proxiedExit } = yield* logging(preparing(before.agent, workspace));
      assert.ok(Exit.isSuccess(proxiedExit));
      const proxied = proxiedExit.value;
      assert.ok(loggedProxied.some((line) => line.startsWith(`prepared the snapshot ${proxied.manifest.snapshot} of main/fs-abc from the bucket, read through the node agent's proxy: `)), loggedProxied.join("\n"));
      assert.equal(proxied.source, "bucket");
      const viaProxy = goferOptionsOf(proxied.imagePath).options;
      assert.equal(viaProxy["endpoint"], before.storeProxy.endpoint);
      assert.ok(viaProxy["credentials"] !== undefined && viaProxy["urls_file"] === undefined && viaProxy["served_file"] === undefined);
      assert.ok(!before.goferReads.follows("main/fs-abc"));
      assert.equal(endedSpan("alasio.node_agent.prepare").attributes["alasio.snapshot.read_path"], "proxy");
    }).pipe(Effect.provide(TracingLayer))
  ));

test("a restore from the bucket by URLs has its images fetched into the cache once its gofer has read every byte of pages runsc says it reads, as its gofer counts them, not before; and a live checkpoint of its sandbox is deferred until then", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      const manifest = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
      let saves = 0;
      const there = yield* node("node-2", {
        restoresByUrlSince: RELEASE,
        runsc: (runsc) => ({ ...runsc, checkpoint: (release, options) => Effect.sync(() => void (saves += 1)).pipe(Effect.andThen(runsc.checkpoint(release, options))) }),
      });
      writeFileSync(join(there.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const prepared = yield* preparing(there.agent, workspace);
      assert.equal(prepared.source, "bucket");
      const served = servedFileOf(prepared.imagePath);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* Effect.sync(() => there.goferReads.readingOf(holder)?.expected).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (expected) => expected === 45056 }),
        Effect.timeout("10 seconds"),
      );
      // Its sandbox, running with bayma's state directory in the workspace it attaches, as a live checkpoint reads it.
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      writeFileSync(join(stateDirIn(volume), "generation.json"), JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation }));
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      // Its gofer has read part of its pages: a live checkpoint deferred, nothing fetched.
      servedBy(served, 4096);
      assert.equal(failure(yield* there.agent.checkpoint(live("fs-abc")).pipe(Effect.exit)), "the sandbox of main/fs-abc is not saved live while its restore from the bucket reads it still, 4096 of 45056 bytes of its pages served: its release saves it");
      assert.equal(saves, 0);
      yield* Effect.sleep("1500 millis");
      assert.deepEqual(imagesOf(there, "fs-abc"), []);
      // Every byte read: fetched, and saved live.
      servedBy(served, 45056);
      yield* cached(there, manifest);
      assert.equal(there.goferReads.readingOf(holder), null);
      const taken = yield* there.agent.checkpoint(live("fs-abc"));
      assert.deepEqual(taken.live, { stateDir: STATE_DIR, ...CAUGHT });
      assert.equal(saves, 1);
    })
  ));

test("a release's save of a sandbox whose restore from the bucket by URLs reads it still has its loading ended by runsc's fail-load, said why, once it has run its floor and its gofer has read no byte for its stall window, whether or not the store answers, so its loading fails and the save with it, its fail-load asked again once where it fails; one whose fail-load fails so is said loudly, its save waiting on", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      const taker = yield* node("node-1");
      const failedLoads: (readonly [string, string, string])[] = [];
      /** Whether the next fail-load fails, as a call that does not reach the sandbox does, before it is runsc's. */
      let failsOnce = false;
      let saving: Saving = (release, options, runsc) => runsc.checkpoint(release, options);
      const there = yield* node("node-2", {
        restoresByUrlSince: RELEASE,
        loadingSave: { floorMs: 1000, stallMs: 400, latestMs: 60_000, pollMs: 200 },
        runsc: (runsc) => ({
          ...runsc,
          checkpoint: (release, options) => saving(release, options, runsc),
          failLoad: (release, containerId, reason) =>
            Effect.sync(() => void failedLoads.push([release, containerId, reason])).pipe(
              Effect.andThen(Effect.suspend(() => {
                if (!failsOnce) return runsc.failLoad(release, containerId, reason);
                failsOnce = false;
                return Effect.fail(new RunscError({ release, command: "fail-load", reason: "the sandbox did not answer" }));
              })),
            ),
        }),
      });
      writeFileSync(join(there.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const restored = Effect.gen(function*() {
        const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
        yield* there.cache.clear("main", "fs-abc");
        const prepared = yield* preparing(there.agent, workspace);
        assert.equal(prepared.source, "bucket");
        yield* there.agent.resume(resumeRequest(manifest.snapshot));
        yield* Effect.sync(() => there.goferReads.readingOf(holder)?.expected).pipe(
          Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (expected) => expected === 45056 }),
          Effect.timeout("10 seconds"),
        );
      });
      // A save that waits on pages its gofer reads none of, the store away, refusing everything: once it has run its floor
      // and its gofer has read nothing for the stall window, its loading is ended on the node, and so the save fails, as
      // runsc says of a sandbox whose loading failed; its fail-load, failing once, asked again.
      yield* restored;
      failsOnce = true;
      s3.refuse = () => 503;
      let times = { started: 0, ended: 0 };
      saving = (release) =>
        Effect.sync(() => void (times = { started: Date.now(), ended: 0 })).pipe(
          Effect.andThen(Effect.sync(() => failedLoads.length).pipe(Effect.repeat({ schedule: Schedule.spaced("50 millis"), until: (count) => count > 0 }), Effect.timeout("10 seconds"), Effect.orDie)),
          Effect.andThen(Effect.sync(() => void (times.ended = Date.now()))),
          Effect.andThen(Effect.fail(new RunscError({ release, command: "checkpoint", reason: `checkpoint failed: saving kernel: ${PAGES_UNREAD}: input/output error` }))),
        );
      const stalled = yield* logging(there.agent.checkpoint(request("fs-abc")));
      assert.match(failure(stalled.exit), /^the sandbox of main\/fs-abc can be saved no more, its restore having failed to read some of its pages: .*previous async page loading failed/u);
      assert.ok(times.ended - times.started >= 1000, `ended ${times.ended - times.started} ms after runsc's save started`);
      // Ended whole, though the save failed as it ended it: said, its following ended.
      const ends = yield* Effect.sync(() => stalled.logged.filter((line) => line.startsWith(`ended the loading of the restore of ${holder} from the bucket`))).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (lines) => lines.length > 0 }),
        Effect.timeout("10 seconds"),
      );
      assert.equal(ends.length, 1);
      assert.deepEqual(failedLoads.map(([release, containerId]) => [release, containerId]), [[RELEASE, CONTAINER], [RELEASE, CONTAINER]]);
      assert.match(failedLoads[0]?.[2] ?? "", /^alasio bounds the save of main\/fs-abc as its restore loads: no byte of its pages has been served for 1 s/u);
      assert.ok(!there.goferReads.follows(holder));
      assert.match(ends[0] ?? "", /^ended the loading of the restore of main\/fs-abc from the bucket, as no byte of its pages has been served for 1 s while its release's save, running 1 s, waits, 0 of 45056 bytes of its pages read: /u);
      s3.refuse = () => null;

      // One whose fail-load fails, asked again: said loudly, its save waiting on.
      failedLoads.length = 0;
      yield* restored;
      writeFileSync(join(there.releases.releasesDir, RELEASE, "fail-fail-load"), "");
      saving = (release, options, runsc) => Effect.sleep("2500 millis").pipe(Effect.andThen(runsc.checkpoint(release, options)));
      const held = yield* logging(there.agent.checkpoint(request("fs-abc")));
      assert.ok(Exit.isSuccess(held.exit));
      assert.equal(failedLoads.length, 2);
      assert.ok(held.logged.some((line) => line.startsWith(`could not end the loading of the restore of ${holder} from the bucket`)), held.logged.join("\n"));
      rmSync(join(there.releases.releasesDir, RELEASE, "fail-fail-load"));
    })
  ));

test("a prepare of a restore by URLs waits for its node to be admitted to the store before it signs them, for a while at most, failing past it; one through the proxy waits for nothing", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const admission = yield* Deferred.make<void>();
      const byUrl = yield* node("node-2", { restoresByUrlSince: RELEASE, admitted: Deferred.await(admission) });
      writeFileSync(join(byUrl.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const waiting = yield* Effect.forkChild(preparing(byUrl.agent, workspace));
      yield* Effect.sleep("300 millis");
      assert.ok(!byUrl.goferReads.follows("main/fs-abc"));
      const urlsDir = join(dirname(byUrl.cacheDir), "urls");
      assert.deepEqual(existsSync(urlsDir) ? readdirSync(urlsDir) : [], []);
      yield* Deferred.succeed(admission, undefined);
      const prepared = yield* Fiber.join(waiting);
      assert.equal(prepared.source, "bucket");
      assert.ok(byUrl.goferReads.follows("main/fs-abc"));

      const proxied = yield* node("node-3", { admitted: Effect.never });
      assert.equal((yield* preparing(proxied.agent, workspace)).source, "bucket");

      // Never admitted: the prepare fails once its wait is over, said so, having signed nothing.
      const unadmitted = yield* node("node-4", { restoresByUrlSince: RELEASE, admitted: Effect.never, admissionWaitMs: 300 });
      writeFileSync(join(unadmitted.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const refused = yield* Effect.flip(preparing(unadmitted.agent, workspace));
      assert.equal(refused._tag, "NodeNotAdmitted");
      assert.equal(refused.message, "the node agent of node-4 prepares no restore of main/fs-abc by URLs: the bundled store's policy, which the sandbox gateway keeps, did not admit the node within 0.3 s");
      assert.ok(!unadmitted.goferReads.follows("main/fs-abc"));
    })
  ));

test("a prepare that fails once it has given its restore a way to read the bucket leaves none: by URLs, its gofer's options are removed, its URLs too and signed no more, its reads followed no more; through the proxy, its options are removed and its token revoked", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      /** The options each prepare wrote, as the cache was given them. */
      const written: string[] = [];
      const recording = (cache: SnapshotCache): SnapshotCache => ({
        ...cache,
        prepareRemote: (environment, workspace, snapshot, name, options) => Effect.sync(() => void written.push(options)).pipe(Effect.andThen(cache.prepareRemote(environment, workspace, snapshot, name, options))),
      });
      // Its manifest, written once its options are, not written: where it goes is a directory.
      const failing = (there: Node) => mkdirSync(join(there.cacheDir, "main", "fs-abc", "manifest.json"), { recursive: true });
      const optionsLeft = (there: Node) => readdirSync(join(there.cacheDir, "main", "fs-abc")).filter((entry) => existsSync(join(there.cacheDir, "main", "fs-abc", entry, "s3_opts.json")));

      const byUrl = yield* node("node-2", { restoresByUrlSince: RELEASE, cache: recording });
      failing(byUrl);
      assert.match(failure(yield* preparing(byUrl.agent, workspace).pipe(Effect.exit)), /EISDIR/u);
      const { urls_file: urlsFile } = JSON.parse(written.at(-1) ?? "{}") as { readonly urls_file: string };
      assert.ok(urlsFile.endsWith(".json"));
      assert.deepEqual(optionsLeft(byUrl), []);
      assert.ok(!existsSync(urlsFile));
      assert.ok(!byUrl.goferReads.follows(holder));

      const proxied = yield* node("node-3", { cache: recording });
      failing(proxied);
      assert.match(failure(yield* preparing(proxied.agent, workspace).pipe(Effect.exit)), /EISDIR/u);
      const { credentials } = JSON.parse(written.at(-1) ?? "{}") as { readonly credentials: { readonly access_key_id: string; readonly secret_access_key: string } };
      assert.deepEqual(optionsLeft(proxied), []);
      assert.equal(proxied.storeProxy.readingOf(holder), null);
      assert.equal(yield* throughProxy(proxied, { accessKeyId: credentials.access_key_id, secretAccessKey: credentials.secret_access_key }, `main/fs-abc/layers/${"b".repeat(64)}/pages.img`), 403);
    })
  ));

test("the gofer of an earlier restore of a snapshot, counting on in the directory prepared anew for the next, counts in a file of its own, not the next restore's", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const there = yield* node("node-2", { restoresByUrlSince: RELEASE });
      const earlier = servedFileOf((yield* preparing(there.agent, workspace)).imagePath);
      const prepared = yield* preparing(there.agent, workspace);
      const served = servedFileOf(prepared.imagePath);
      assert.notEqual(served, earlier);
      servedBy(earlier, 45056);
      assert.equal(there.goferReads.readingOf(holder)?.served, 0);
      servedBy(served, 4096);
      assert.equal(there.goferReads.readingOf(holder)?.served, 4096);
    })
  ));

/** The bytes of a page of a pages file, as the checkpoint gofer's marks count them. */
const PAGE = 4096;

/**
 * Writes what the checkpoint gofer of a restore writes of the pages file at `link`, as it
 * reads it: `pages`, in place, and the marks beside it, complete unless told, of `pages`'s
 * pages unless told, checked against the image `digest`, of version 1 unless told.
 */
const writtenByGofer = (link: string, pages: Buffer, digest: string, { complete = true, count = Math.ceil(pages.length / PAGE), version = 1 } = {}): void => {
  writeFileSync(link, pages);
  const header = Buffer.alloc(8 + 4 + 4 + 8 + 32);
  header.write("gvcmarks", 0, "latin1");
  header.writeUInt32LE(version, 8);
  header.writeUInt32LE(complete ? 1 : 0, 12);
  header.writeBigUInt64LE(BigInt(count), 16);
  Buffer.from(digest, "hex").copy(header, 24);
  writeFileSync(`${link}.marks`, Buffer.concat([header, Buffer.alloc(8 * Math.ceil(count / 64), complete ? 0xff : 0)]));
};

/** The stamp of the image `digest` of fs-abc in a node's cache. */
const stampOf = (node: Node, digest: string) => JSON.parse(readFileSync(join(node.cacheDir, "main", "fs-abc", "stamps", `${digest}.json`), "utf8")) as { readonly pagesFor?: string };

/** The pages files staged in a node's cache for fs-abc's restores, by their directories' names. */
const stagedOf = (node: Node): string[] => {
  const directory = join(node.cacheDir, "main", "fs-abc", "layers");
  return existsSync(directory) ? readdirSync(directory).filter((name) => name.startsWith(".pages-")).sort() : [];
};

test("a restore from the bucket under a release that writes its pages files through to the cache has them staged, sparse and of their manifest's sizes, linked where its gofer writes them; once done, the image whose pages it wrote whole is taken, its other files downloaded beside it, stamped as holding its image's pages, and the next release a delta of it that is restored from the cache, no pages file read from the bucket", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      const there = yield* node("node-2", { restoresWithPagesCacheSince: RELEASE });
      const runscDir = there.releases.dirOf(RELEASE);
      writeFileSync(join(runscDir, "hold-wait"), "");
      const asked = s3.requests.length;
      const prepared = yield* preparing(there.agent, workspace);
      assert.equal(prepared.source, "bucket");
      const link = join(prepared.imagePath, "pages-cache", "pages.img");
      const pagesBytes = image.files.find(({ path }) => path === "pages.img")?.bytes;
      assert.equal(statSync(link).size, pagesBytes);
      assert.equal(statSync(link).blocks, 0);
      const [staged] = stagedOf(there);
      assert.ok(staged !== undefined && statSync(join(there.cacheDir, "main", "fs-abc", "layers", staged, "pages.img")).ino === statSync(link).ino);
      // Its gofer writes the pages whole as the restore reads them; resumed, it is done once runsc says so.
      writtenByGofer(link, s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!, image.digest);
      yield* there.agent.resume(resumeRequest(base.snapshot));
      yield* Effect.sleep("300 millis");
      assert.deepEqual(imagesOf(there, "fs-abc").filter((name) => !name.startsWith(".")), []);
      rmSync(join(runscDir, "hold-wait"));
      yield* cached(there, base);
      assert.equal(stampOf(there, image.digest).pagesFor, image.digest);
      assert.deepEqual(filesOf(join(there.cacheDir, "main", "fs-abc", "layers", image.digest)), image.files);
      assert.deepEqual(stagedOf(there), []);
      assert.ok(!existsSync(link) && !existsSync(`${link}.marks`));
      // Its next release, a delta of it, restored from the cache, verified there.
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      assert.deepEqual(delta.layers.slice(1), base.layers);
      yield* cached(there, delta);
      assert.equal((yield* preparing(there.agent, workspace)).source, "cache");
      assert.deepEqual(s3.requests.slice(asked).filter((each) => each.startsWith("GET ") && each.endsWith("/pages.img")), []);
      assert.deepEqual(
        s3.requests.slice(asked).filter((each) => each.startsWith(`GET main/fs-abc/layers/${image.digest}/`)),
        ["checkpoint.img", "pages_meta.img"].map((path) => `GET main/fs-abc/layers/${image.digest}/${path}`),
      );
    })
  ));

test("a pages file a restore did not write whole, as its marks say, or of another restore's, is downloaded whole after it, what was staged of it removed before room is made for the download: marks incomplete, missing, of another image, of another number of pages, of another version, or of a file not the one staged", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      const pages = s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!;
      /** Whether anything was staged for fs-abc as each room was made, in order. */
      const stagedAtRoom: boolean[] = [];
      let there: Node | null = null;
      there = yield* node("node-2", {
        restoresWithPagesCacheSince: RELEASE,
        cache: (cache) => ({ ...cache, room: (bytes, spared) => Effect.sync(() => stagedAtRoom.push(there !== null && stagedOf(there).length > 0)).pipe(Effect.andThen(cache.room(bytes, spared))) }),
      });
      const here = there;
      const cases: readonly [string, (link: string) => void][] = [
        ["incomplete", (link) => writtenByGofer(link, pages, image.digest, { complete: false })],
        ["missing", (link) => writeFileSync(link, pages)],
        ["of another image", (link) => writtenByGofer(link, pages, "c".repeat(64))],
        ["of another number of pages", (link) => writtenByGofer(link, pages, image.digest, { count: Math.ceil(pages.length / PAGE) + 1 })],
        ["of another version", (link) => writtenByGofer(link, pages, image.digest, { version: 2 })],
        ["of another file", (link) => {
          writtenByGofer(`${link}.other`, pages, image.digest);
          renameSync(`${link}.other`, link);
          renameSync(`${link}.other.marks`, `${link}.marks`);
        }],
      ];
      for (const [name, written] of cases) {
        yield* here.cache.clear("main", "fs-abc");
        const asked = s3.requests.length;
        const prepared = yield* preparing(here.agent, workspace);
        written(join(prepared.imagePath, "pages-cache", "pages.img"));
        stagedAtRoom.length = 0;
        yield* here.agent.resume(resumeRequest(base.snapshot));
        yield* cached(here, base);
        assert.equal(stampOf(here, image.digest).pagesFor, undefined, name);
        assert.ok(s3.requests.slice(asked).includes(`GET main/fs-abc/layers/${image.digest}/pages.img`), name);
        assert.deepEqual(stagedAtRoom, [false], name);
        assert.deepEqual(stagedOf(here), [], name);
      }
    })
  ));

test("a restore's pages copy of a layer holds only what a restore reads of a layer, its pages and their metadata, its checkpoint state not downloaded; intact for a snapshot it is a layer of, not for one whose own image it is", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      // Restored on another node, its next snapshot there a delta of it: a chain of two images.
      const there = yield* node("node-2");
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.spend(workspace, manifest.snapshot);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* fetched(there, base);
      const delta = yield* there.agent.checkpoint(request("fs-abc"));
      const [own, layer] = delta.layers;
      assert.ok(own && layer);
      // Restored from the bucket on a third node, whose gofer writes both pages files whole.
      const third = yield* node("node-3", { restoresWithPagesCacheSince: RELEASE });
      const asked = s3.requests.length;
      const prepared = yield* preparing(third.agent, workspace);
      assert.equal(prepared.source, "bucket");
      for (const [image, path] of [[own, "pages.img"], [layer, `layers/${layer.digest}/pages.img`]] as const) {
        writtenByGofer(join(prepared.imagePath, "pages-cache", path), s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!, own.digest);
      }
      yield* third.agent.resume(resumeRequest(delta.snapshot));
      yield* cached(third, delta);
      yield* Effect.sleep("200 millis");
      const layers = join(third.cacheDir, "main", "fs-abc", "layers");
      assert.deepEqual(readdirSync(join(layers, own.digest)).sort(), ["checkpoint.img", "pages.img", "pages_meta.img"]);
      assert.deepEqual(readdirSync(join(layers, layer.digest)).sort(), ["pages.img", "pages_meta.img"]);
      assert.deepEqual(s3.requests.slice(asked).filter((each) => each.startsWith(`GET main/fs-abc/layers/${layer.digest}/`)), [`GET main/fs-abc/layers/${layer.digest}/pages_meta.img`]);
      assert.equal(stampOf(third, layer.digest).pagesFor, own.digest);
      // Its snapshot, of which it is a layer, is restored from the cache.
      assert.equal((yield* preparing(third.agent, workspace)).source, "cache");
      // One whose own image it is would read its checkpoint state, which it lacks: dropped, though stamped for that image.
      yield* third.cache.stamp("main", "fs-abc", layer.digest, filesOfStamp(third, layer.digest), layer.digest);
      const ofBase = yield* third.agent.prepare({ ...workspace, manifest: base });
      assert.equal(ofBase.source, "bucket");
      assert.ok(!existsSync(join(layers, layer.digest)));
    })
  ));

/** The files the stamp of the image `digest` of fs-abc in a node's cache records, as the manifest says them. */
const filesOfStamp = (node: Node, digest: string) =>
  (JSON.parse(readFileSync(join(node.cacheDir, "main", "fs-abc", "stamps", `${digest}.json`), "utf8")) as { readonly files: readonly { readonly path: string; readonly bytes: number; readonly sha256: string }[] }).files.map(({ path, bytes, sha256 }) => ({ path, bytes, sha256 }));

test("a pages copy is stamped as such only where its commit moved it in: one committed whole meanwhile keeps its own stamp", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      // As the fetch commits what the restore wrote, the image whole is committed first, as another fetch of it would.
      const there: Node = yield* node("node-2", {
        restoresWithPagesCacheSince: RELEASE,
        cache: (cache) => ({
          ...cache,
          commitPages: (staged) =>
            Effect.gen(function*() {
              const directory = yield* cache.stage("main", "fs-abc", base.snapshot);
              for (const { path } of image.files) writeFileSync(join(directory, path), s3.objects.get(`main/fs-abc/layers/${image.digest}/${path}`)!);
              yield* cache.commit("main", "fs-abc", base.snapshot, image.digest);
              yield* cache.stamp("main", "fs-abc", image.digest, image.files);
              return yield* cache.commitPages(staged);
            }),
        }),
      });
      const prepared = yield* preparing(there.agent, workspace);
      writtenByGofer(join(prepared.imagePath, "pages-cache", "pages.img"), s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!, image.digest);
      yield* there.agent.resume(resumeRequest(base.snapshot));
      yield* cached(there, base);
      yield* Effect.sleep("200 millis");
      assert.equal(stampOf(there, image.digest).pagesFor, undefined);
      assert.deepEqual(stagedOf(there), []);
    })
  ));

test("a copy whose pages file a restore wrote is intact for a snapshot whose chain holds the image whose pages it holds, and dropped for another; and is not put again in the bucket, refused before its files are read", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      const there = yield* node("node-2", { restoresWithPagesCacheSince: RELEASE });
      const prepared = yield* preparing(there.agent, workspace);
      writtenByGofer(join(prepared.imagePath, "pages-cache", "pages.img"), s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!, image.digest);
      yield* there.agent.resume(resumeRequest(base.snapshot));
      yield* cached(there, base);
      assert.equal(stampOf(there, image.digest).pagesFor, image.digest);
      // Its snapshot's chain holds the image whose pages it holds: from the cache.
      const cachedImage = join(there.cacheDir, "main", "fs-abc", "layers", image.digest);
      assert.equal((yield* preparing(there.agent, workspace)).source, "cache");
      // Stamped for an image its snapshot's chain does not hold, as one of a branch the workspace left: dropped, and read from the bucket.
      yield* there.cache.stamp("main", "fs-abc", image.digest, image.files, "d".repeat(64));
      assert.equal((yield* preparing(there.agent, workspace)).source, "bucket");
      assert.ok(!existsSync(cachedImage));
      yield* there.agent.spend(workspace, base.snapshot);
      yield* there.agent.resume(resumeRequest(base.snapshot));
      yield* cached(there, base);
      // The bucket loses the image, which the next snapshot, a delta of it, refers to: a pages copy is not put again from
      // the cache, as it holds only some of it, refused before its files are read.
      yield* there.cache.stamp("main", "fs-abc", image.digest, image.files, image.digest);
      for (const { path } of image.files) s3.objects.delete(`main/fs-abc/layers/${image.digest}/${path}`);
      let refused = "";
      assert.deepEqual(yield* readsUnder(cachedImage, Effect.exit(there.agent.checkpoint(request("fs-abc"))).pipe(Effect.tap((exit) => Effect.sync(() => (refused = failure(exit)))))), []);
      assert.match(refused, new RegExp(`its image ${image.digest} is not in the bucket as it was put, and this node's cache holds only the pages a restore read of it`, "u"));
    })
  ));

test("a restore that writes its pages files through to the cache has its workspace spared from its prepare until its fetch ends; the fetch looks once the restore is done, or once its resume failed, or, never resumed, backgroundReadMs after its prepare, then downloads whole", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      // Every workspace over its budget, none within its grace: evicted unless spared.
      const there = yield* node("node-2", { restoresWithPagesCacheSince: RELEASE, budget: 1, backgroundReadMs: 3000 });
      const runscDir = there.releases.dirOf(RELEASE);
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* preparing(there.agent, workspace);
      yield* there.agent.resume(resumeRequest(base.snapshot));
      // Another workspace checkpointed meanwhile, evicting: fs-abc spared, what its restore writes kept.
      yield* there.agent.checkpoint(request("fs-other", OTHER_CONTAINER));
      assert.equal(stagedOf(there).length, 1);
      rmSync(join(runscDir, "hold-wait"));
      yield* cached(there, base);
      assert.equal(stampOf(there, image.digest).pagesFor, undefined);
      // Never resumed, as a standby is not: downloaded whole once backgroundReadMs has passed from its prepare, not before.
      yield* there.cache.clear("main", "fs-abc");
      yield* preparing(there.agent, workspace);
      yield* Effect.sleep("1500 millis");
      assert.deepEqual(imagesOf(there, "fs-abc").filter((name) => !name.startsWith(".")), []);
      yield* cached(there, base);
      assert.deepEqual(stagedOf(there), []);
      // Resumed into a pod that is gone: its fetch looks at once.
      const quick = yield* node("node-3", { restoresWithPagesCacheSince: RELEASE });
      yield* preparing(quick.agent, workspace);
      quick.pod.gone = true;
      yield* Effect.exit(quick.agent.resume(resumeRequest(base.snapshot)));
      yield* cached(quick, base);
    })
  ));

test("a second prepare of a snapshot while the fetch of the first's restore runs stages its own, and never has the first commit the second's pages file", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      const pages = s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!;
      // The first fetch's look at its marks held until the second restore has written its own.
      const looking = Deferred.makeUnsafe<void>();
      const written = Deferred.makeUnsafe<void>();
      let looks = 0;
      const there = yield* node("node-2", {
        restoresWithPagesCacheSince: RELEASE,
        cache: (cache) => ({
          ...cache,
          pagesMarks: (staged) => (looks++ === 0 ? Deferred.succeed(looking, undefined).pipe(Effect.andThen(Deferred.await(written)), Effect.andThen(cache.pagesMarks(staged))) : cache.pagesMarks(staged)),
        }),
      });
      const runscDir = there.releases.dirOf(RELEASE);
      writeFileSync(join(runscDir, "hold-wait"), "");
      yield* preparing(there.agent, workspace);
      const [first] = stagedOf(there);
      // The second prepare, staged of its own, ends the first restore, whose fetch looks.
      const second = yield* preparing(there.agent, workspace);
      assert.equal(stagedOf(there).filter((name) => name !== first).length, 1);
      yield* Deferred.await(looking);
      const link = join(second.imagePath, "pages-cache", "pages.img");
      writtenByGofer(link, pages, image.digest);
      yield* Deferred.succeed(written, undefined);
      // The first fetches the image whole; the second's file, linked still, it leaves.
      yield* cached(there, base);
      assert.equal(stampOf(there, image.digest).pagesFor, undefined);
      assert.ok(existsSync(link) && existsSync(`${link}.marks`));
      rmSync(join(runscDir, "hold-wait"));
    })
  ));

test("whether a release's save of a sandbox still loading has its restore's token revoked: not before its floor, from as it started; then on a stall, or a rate whose bytes left end past the latest it may wait, both since the save started and of its recent window; and at that latest whatever", () => {
  const timings = { floorMs: 60_000, stallMs: 90_000, latestMs: 600_000 };
  const save = { askedAt: 0, startedAt: 10_000, now: 10_000, movedAt: 10_000, servedAtStart: 0, served: 0, expected: 1_000_000 as number | null, recentFrom: 10_000, servedAtRecentFrom: 0 };
  // A stall before the floor, from as the save started, not as it was asked: nothing yet.
  assert.equal(loadingSaveRevocation({ ...save, now: 69_000, movedAt: 0 }, { ...timings, stallMs: 1_000 }), null);
  assert.equal(
    loadingSaveRevocation({ ...save, now: 70_000 }, { ...timings, stallMs: 1_000 }),
    "no byte of its pages has been served for 60 s while its release's save, running 60 s, waits",
  );
  // Past the floor: no byte served for the stall window.
  assert.equal(loadingSaveRevocation({ ...save, now: 99_000 }, timings), null);
  assert.equal(loadingSaveRevocation({ ...save, now: 100_000 }, timings), "no byte of its pages has been served for 90 s while its release's save, running 90 s, waits");
  // Served as it saves, at a rate that ends in time: nothing, however slow.
  assert.equal(loadingSaveRevocation({ ...save, now: 110_000, movedAt: 109_000, served: 200_000 }, timings), null);
  // At a rate whose bytes left would end past the latest from its ask, since the save started and of its recent window
  // alike: revoked, said with both.
  assert.equal(
    loadingSaveRevocation({ ...save, now: 110_000, movedAt: 109_000, served: 100_000 }, timings),
    "its 900000 bytes of pages left would be served only past the 490 s its release's save may wait on them still: in 900 s at the 1000 bytes a second served since the save started 100 s ago, in 900 s at the 1000 bytes a second of the last 100 s",
  );
  // Its recent window fast enough: nothing.
  assert.equal(loadingSaveRevocation({ ...save, now: 110_000, movedAt: 109_000, served: 100_000, recentFrom: 100_000, servedAtRecentFrom: 50_000 }, timings), null);
  // Its bytes not known: a stall alone.
  assert.equal(loadingSaveRevocation({ ...save, now: 110_000, movedAt: 109_000, served: 100_000, expected: null }, timings), null);
  assert.equal(loadingSaveRevocation({ ...save, now: 110_000, movedAt: 109_000, served: 100_000, expected: Number.POSITIVE_INFINITY }, timings), null);
  // At the latest from its ask: revoked, however it reads.
  assert.equal(
    loadingSaveRevocation({ ...save, now: 600_000, movedAt: 599_000, served: 999_000 }, timings),
    "its release's save, asked 600 s ago, may wait on it no longer, 600 s at the most",
  );
});

test("a release's save whose restore's reads paused for less than the stall window, then went on at a rate that serves the rest in time, has nothing revoked, its recent window from the pause's end, though its rate since the save started misses", () => {
  const MiB = 1024 ** 2;
  const timings = { floorMs: 60_000, stallMs: 90_000, latestMs: 600_000 };
  // Looked at every 5 s: nothing served for 50 s, then 4 MiB/s for 35 s, 1000 MiB left at 85 s.
  const paused = Array.from({ length: 11 }, (_, index) => ({ at: index * 5_000, served: 0 }));
  const seen = [...paused, ...Array.from({ length: 7 }, (_, index) => ({ at: 55_000 + index * 5_000, served: (index + 1) * 20 * MiB }))];
  const recent = recentReads(seen, timings.stallMs);
  assert.deepEqual(recent, { at: 50_000, served: 0 });
  const save = { askedAt: 0, startedAt: 0, now: 85_000, movedAt: 85_000, servedAtStart: 0, served: 140 * MiB, expected: 1140 * MiB, recentFrom: recent.at, servedAtRecentFrom: recent.served };
  // It ends at some 335 s, within the 600 s: nothing.
  assert.equal(loadingSaveRevocation(save, timings), null);
  // By its rate since the save started alone, 1.65 MiB/s, it would end past them.
  assert.match(loadingSaveRevocation({ ...save, recentFrom: 0, servedAtRecentFrom: 0 }, timings) ?? "", /^its 1048576000 bytes of pages left would be served only past the 515 s /u);
  // Gone on as slowly as before the pause, 0.2 MiB/s: revoked.
  const slow = [...paused, ...Array.from({ length: 7 }, (_, index) => ({ at: 55_000 + index * 5_000, served: index + 1 }))].map(({ at, served }) => ({ at, served: served * MiB }));
  const slowly = recentReads(slow, timings.stallMs);
  assert.match(loadingSaveRevocation({ ...save, served: 7 * MiB, expected: 1007 * MiB, recentFrom: slowly.at, servedAtRecentFrom: slowly.served }, timings) ?? "", /of the last 35 s$/u);
  // The recent window no further back than the stall window, and none at all where the last look saw nothing more.
  const steady = Array.from({ length: 30 }, (_, index) => ({ at: index * 5_000, served: index * MiB }));
  assert.deepEqual(recentReads(steady, timings.stallMs), { at: 55_000, served: 11 * MiB });
  assert.deepEqual(recentReads([...steady, { at: 150_000, served: 29 * MiB }], timings.stallMs), { at: 150_000, served: 29 * MiB });
});

test("a release's save whose restore is served in bursts, a look's worth after each look that found nothing more, is measured over a third of the stall window at least, so the burst after its last pause does not hold off the rate rule", () => {
  const MiB = 1024 ** 2;
  const timings = { floorMs: 60_000, stallMs: 90_000, latestMs: 600_000 };
  // Looked at every 5 s: 10 MiB served at every other look, 1 MiB/s in all, 2 MiB/s over the last look alone; 640 MiB left at 60 s.
  const seen = Array.from({ length: 13 }, (_, index) => ({ at: index * 5_000, served: Math.floor(index / 2) * 10 * MiB }));
  const recent = recentReads(seen, timings.stallMs);
  assert.deepEqual(recent, { at: 30_000, served: 30 * MiB });
  const save = { askedAt: 0, startedAt: 0, now: 60_000, movedAt: 60_000, servedAtStart: 0, served: 60 * MiB, expected: 700 * MiB, recentFrom: recent.at, servedAtRecentFrom: recent.served };
  assert.match(loadingSaveRevocation(save, timings) ?? "", /in 640 s at the 1048576 bytes a second of the last 30 s$/u);
  // Measured from its last pause's end alone, the one look's burst, it would have been held off.
  assert.equal(loadingSaveRevocation({ ...save, recentFrom: 55_000, servedAtRecentFrom: 50 * MiB }, timings), null);
  // Before a third of the stall window has passed, the window is all the looks there are.
  assert.deepEqual(recentReads(seen.slice(0, 5), timings.stallMs), { at: 0, served: 0 });
});

test("a release's save of a sandbox whose restore from the bucket reads it still has that restore's token revoked, said why, once it has run its floor from as runsc's save started and no byte of the restore's pages has been served for its stall window, or they come too slowly to end in time, so its loading fails and the save with it; one served steadily, one that ends first, and one of a sandbox done reading revoke nothing", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      const taker = yield* node("node-1");
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      /** How the restored sandbox's runsc saves it, as each case has it: as the stand-in does unless told. */
      let saving = (release: string, options: CheckpointOptions, runsc: Runsc): Effect.Effect<void, RunscError | ReleaseNotInstalled> => runsc.checkpoint(release, options);
      const savingRunsc = (runsc: Runsc): Runsc => ({ ...runsc, checkpoint: (release, options) => saving(release, options, runsc) });
      // A floor of 1 s, a stall window of 0.4 s, a latest of a minute; and one whose latest, 4 s, a slow rate cannot meet;
      // each looking every 200 ms, longer than the 150 ms between the reads a steady restore is served below.
      const there = yield* node("node-2", { loadingSave: { floorMs: 1000, stallMs: 400, latestMs: 60_000, pollMs: 200 }, runsc: savingRunsc });
      const tight = yield* node("node-3", { loadingSave: { floorMs: 1000, stallMs: 5000, latestMs: 4000, pollMs: 200 }, runsc: savingRunsc });
      for (const each of [there, tight]) writeFileSync(join(each.releases.releasesDir, RELEASE, "remote-inspect"), "");
      /** The sandbox restored from the bucket on `on`, its restore reading it still, told its bytes: the token it reads by, and the key of its own image's pages. */
      const restored = (on: Node) =>
        Effect.gen(function*() {
          const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
          // Its image's pages and a layer's, 45056 bytes in all, as runsc says of the image: put again, as a save that
          // failed forgets the workspace's.
          s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
          yield* on.cache.clear("main", "fs-abc");
          const prepared = yield* preparing(on.agent, workspace);
          assert.equal(prepared.source, "bucket");
          // Read before its resume, which removes its gofer's options.
          const token = tokenIn(prepared.imagePath);
          yield* on.agent.resume(resumeRequest(manifest.snapshot));
          yield* Effect.sync(() => on.storeProxy.readingOf(holder)?.expected).pipe(
            Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (expected) => expected === 45056 }),
            Effect.timeout("10 seconds"),
          );
          return { token, own: `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img` };
        });
      const logged: string[] = [];
      /** The release's save of the sandbox on `on`, what the agent logs meanwhile kept: how it ended. */
      const released = (on: Node) =>
        on.agent.checkpoint(request("fs-abc")).pipe(
          Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])),
          Effect.exit,
        );
      const revoked = () => logged.filter((line) => line.startsWith(`revoked the token of the restore of ${holder} from the bucket`));
      /** Its save, as of a sandbox whose loading failed once the restore reads no more, its token revoked: when runsc's save started, and when it ended. */
      let times = { started: 0, ended: 0 };
      const waitsUntilRevoked = (on: Node, served: Effect.Effect<void>) => (release: string): Effect.Effect<void, RunscError> =>
        Effect.sync(() => void (times = { started: Date.now(), ended: 0 })).pipe(
          Effect.andThen(served.pipe(Effect.repeat({ schedule: Schedule.spaced("150 millis"), until: () => on.storeProxy.readingOf(holder) === null }))),
          Effect.timeout("10 seconds"),
          Effect.orDie,
          Effect.andThen(Effect.sync(() => void (times.ended = Date.now()))),
          Effect.andThen(Effect.fail(new RunscError({ release, command: "checkpoint", reason: `checkpoint failed: saving kernel: ${PAGES_UNREAD}: GetObject: AccessDenied` }))),
        );
      /** 512 bytes more of the layer's pages served to the restore of `token` through `on`'s proxy, the next each time. */
      let offset = 0;
      const servedMore = (on: Node, token: { readonly accessKeyId: string; readonly secretAccessKey: string }) =>
        Effect.suspend(() => {
          const from = offset;
          offset += 512;
          return throughProxy(on, token, layer, `bytes=${from}-${from + 511}`).pipe(Effect.asVoid);
        });

      // A save that waits on pages the restore is served none of, as of a store away: once it has run its floor, from as
      // runsc's save started, and nothing has been served for the stall window, the token is revoked, its loading fails,
      // and so the save does, as runsc says of a sandbox whose loading failed.
      const stalled = yield* restored(there);
      saving = waitsUntilRevoked(there, Effect.void);
      assert.match(failure(yield* released(there)), /^the sandbox of main\/fs-abc can be saved no more, its restore having failed to read some of its pages: .*previous async page loading failed/u);
      assert.ok(times.ended - times.started >= 1000, `revoked ${times.ended - times.started} ms after runsc's save started`);
      assert.equal(yield* throughProxy(there, stalled.token, stalled.own), 403);
      assert.equal(revoked().length, 1);
      assert.match(revoked()[0] ?? "", /^revoked the token of the restore of main\/fs-abc from the bucket, as no byte of its pages has been served for 1 s while its release's save, running 1 s, waits, 0 of 45056 bytes of its pages served: its reads are refused from now, so its loading fails, and its save with it, rather than hold its sandbox paused past what alasio waits for the save; the session comes back from bayma's checkpoints$/u);

      // One served steadily, however slowly, at a rate that ends in time: nothing revoked past its floor and stall window.
      logged.length = 0;
      offset = 0;
      const steady = yield* restored(there);
      saving = (release, options, runsc) =>
        servedMore(there, steady.token).pipe(
          Effect.repeat({ schedule: Schedule.spaced("150 millis"), times: 16 }),
          Effect.andThen(Effect.sync(() => assert.notEqual(there.storeProxy.readingOf(holder), null))),
          Effect.andThen(runsc.checkpoint(release, options)),
        );
      assert.ok(Exit.isSuccess(yield* released(there)));
      assert.deepEqual(revoked(), []);

      // One served steadily at a rate whose bytes left would end past the latest it may wait: revoked once its floor has passed.
      logged.length = 0;
      offset = 0;
      const slow = yield* restored(tight);
      saving = waitsUntilRevoked(tight, servedMore(tight, slow.token));
      assert.match(failure(yield* released(tight)), /can be saved no more/u);
      assert.ok(times.ended - times.started >= 1000, `revoked ${times.ended - times.started} ms after runsc's save started`);
      assert.equal(revoked().length, 1);
      assert.match(revoked()[0] ?? "", /, as its \d+ bytes of pages left would be served only past the \d s its release's save may wait on them still: in \d+ s at the \d+ bytes a second served since the save started 1 s ago, in \d+ s at the \d+ bytes a second of the last \d+ s, \d+ of 45056 bytes of its pages served: /u);

      // One that ends before its floor: its restore's token held as it saves, then ended with its sandbox, as a release's
      // is, and nothing revoked past it.
      logged.length = 0;
      yield* restored(there);
      saving = (release, options, runsc) =>
        Effect.sleep("100 millis").pipe(
          Effect.andThen(Effect.sync(() => assert.notEqual(there.storeProxy.readingOf(holder), null))),
          Effect.andThen(runsc.checkpoint(release, options)),
        );
      assert.ok(Exit.isSuccess(yield* released(there)));
      yield* Effect.sleep("1500 millis");
      assert.deepEqual(revoked(), []);

      // One of a sandbox done reading, served every byte of its pages, however long it runs: nothing revoked.
      logged.length = 0;
      const done = yield* restored(there);
      assert.equal(yield* throughProxy(there, done.token, done.own), 200);
      assert.equal(yield* throughProxy(there, done.token, layer), 200);
      assert.equal(there.storeProxy.readingOf(holder), null);
      saving = (release, options, runsc) => Effect.sleep("2 seconds").pipe(Effect.andThen(runsc.checkpoint(release, options)));
      assert.ok(Exit.isSuccess(yield* released(there)));
      assert.deepEqual(revoked(), []);
    })
  ));

test("a release's save of a sandbox whose restore from the bucket reads it still, under a release that bounds its wait for pages still loading, has runsc wait so long, nothing revoked as it waits; one whose wait expired is deferred, its snapshot kept, its restore's token held, its sandbox running on; once its saves have been deferred for their limit, the next is bounded as one under a release that does not bound it, its token revoked as its reads stall", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      const taker = yield* node("node-1");
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      /** How the restored sandbox's runsc saves it, as each case has it, and the load wait each save was given. */
      let saving = (release: string, options: CheckpointOptions, runsc: Runsc): Effect.Effect<void, RunscError | ReleaseNotInstalled> => runsc.checkpoint(release, options);
      const waits: (number | undefined)[] = [];
      const savingRunsc = (runsc: Runsc): Runsc => ({ ...runsc, checkpoint: (release, options) => Effect.sync(() => void waits.push(options.loadWaitSeconds)).pipe(Effect.andThen(saving(release, options, runsc))) });
      // Its release bounds its wait, for 1 s, and its saves may be deferred for 2 s; a stall window of 0.4 s from a floor
      // of 1 s, which would revoke its token as a save of 1.5 s waits on reads served nothing, were it bounded so.
      const there = yield* node("node-2", { savesWithLoadWaitSince: RELEASE, loadWait: { waitSeconds: 1, deferredForMs: 2000 }, loadingSave: { floorMs: 1000, stallMs: 400, latestMs: ROOMY_LATEST_MS, pollMs: 200 }, runsc: savingRunsc });
      writeFileSync(join(there.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
      yield* there.cache.clear("main", "fs-abc");
      const prepared = yield* preparing(there.agent, workspace);
      assert.equal(prepared.source, "bucket");
      const token = tokenIn(prepared.imagePath);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* Effect.sync(() => there.storeProxy.readingOf(holder)?.expected).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (expected) => expected === 45056 }),
        Effect.timeout("10 seconds"),
      );
      const logged: string[] = [];
      const released = there.agent.checkpoint(request("fs-abc")).pipe(
        Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])),
        Effect.exit,
      );
      const revoked = () => logged.filter((line) => line.startsWith(`revoked the token of the restore of ${holder} from the bucket`));

      // A save that waits 1.5 s on pages the restore is served none of, past its floor and stall window, then fails as
      // runsc says of one whose wait expired: deferred, nothing revoked, its snapshot kept, its restore reading on.
      saving = (release) =>
        Effect.sleep("1500 millis").pipe(
          Effect.andThen(Effect.fail(new RunscError({ release, command: "checkpoint", reason: `checkpoint failed: checkpointing container: save waited 1s for 45056 bytes of pages still loading: ${LOAD_WAIT_EXPIRED}` }))),
        );
      const first = yield* released;
      assert.match(failure(first), /^the save of main\/fs-abc is deferred, the pages it saves still loading from the bucket past its wait: .*; its snapshot is kept, and its sandbox runs on$/u);
      assert.deepEqual(waits, [1]);
      assert.deepEqual(revoked(), []);
      assert.notEqual(there.storeProxy.readingOf(holder), null);
      assert.equal((yield* there.agent.current(workspace))?.snapshot, manifest.snapshot);
      assert.equal(yield* throughProxy(there, token, layer, "bytes=0-511"), 206);

      // Deferred again within the limit: waited so long again.
      const second = yield* released;
      assert.match(failure(second), /is deferred/u);
      assert.deepEqual(waits, [1, 1]);

      // Its saves deferred for the limit since the first was, the next is bounded as its sandbox loads, its wait not
      // bounded: its token revoked as nothing is served, its loading failing, and the save with it.
      yield* Effect.sleep("2 seconds");
      saving = (release) =>
        Effect.sync(() => there.storeProxy.readingOf(holder)).pipe(
          Effect.repeat({ schedule: Schedule.spaced("50 millis"), until: (reading) => reading === null }),
          Effect.timeout("10 seconds"),
          Effect.orDie,
          Effect.andThen(Effect.fail(new RunscError({ release, command: "checkpoint", reason: `checkpoint failed: saving kernel: ${PAGES_UNREAD}: GetObject: AccessDenied` }))),
        );
      assert.match(failure(yield* released), /can be saved no more/u);
      assert.deepEqual(waits, [1, 1, undefined]);
      assert.equal(revoked().length, 1);
      assert.ok(logged.some((line) => /^the release saves of main\/fs-abc have been deferred for \d+ min, its pages still loading from the bucket: this one is bounded as its sandbox loads/u.test(line)), `no line says the deferrals' limit passed: ${logged.join("\n")}`);
    })
  ));

/** How a test's runsc saves a sandbox: as `runsc` would, or otherwise. */
type Saving = (release: string, options: CheckpointOptions, runsc: Runsc) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;

/**
 * fs-abc, checkpointed on node-1, then restored on node-2 from the bucket and resumed, its
 * restore reading the bucket still, node-2's agent made with `options`: its agent, its runsc's
 * saves as the returned `saving.as` has them, the load wait each was given (`waits`), its
 * release's checkpoint asked again each time `released` runs, and the warnings its agent logged
 * of revoking the restore's token.
 */
const restoredLoading = (s3: FakeS3, node: (name: string, options?: NodeOptions) => Effect.Effect<Node, never, Scope.Scope>, options: NodeOptions) =>
  Effect.gen(function*() {
    const workspace = { environment: "main", workspace: "fs-abc" };
    const holder = "main/fs-abc";
    const taker = yield* node("node-1");
    const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
    const saving: { as: Saving } = { as: (release, checkpointed, runsc) => runsc.checkpoint(release, checkpointed) };
    const waits: (number | undefined)[] = [];
    const savingRunsc = (runsc: Runsc): Runsc => ({ ...runsc, checkpoint: (release, checkpointed) => Effect.sync(() => void waits.push(checkpointed.loadWaitSeconds)).pipe(Effect.andThen(saving.as(release, checkpointed, runsc))) });
    const there = yield* node("node-2", { savesWithLoadWaitSince: RELEASE, ...options, runsc: (runsc, releases) => savingRunsc(options.runsc?.(runsc, releases) ?? runsc) });
    writeFileSync(join(there.releases.releasesDir, RELEASE, "remote-inspect"), "");
    const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
    s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
    yield* there.cache.clear("main", "fs-abc");
    const prepared = yield* preparing(there.agent, workspace);
    assert.equal(prepared.source, "bucket");
    const token = tokenIn(prepared.imagePath);
    yield* there.agent.resume(resumeRequest(manifest.snapshot));
    yield* Effect.sync(() => there.storeProxy.readingOf(holder)?.expected).pipe(
      Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (expected) => expected === 45056 }),
      Effect.timeout("10 seconds"),
    );
    const logged: string[] = [];
    const released = (asked: CheckpointRequest = request("fs-abc")) =>
      there.agent.checkpoint(asked).pipe(
        Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])),
        Effect.exit,
      );
    const revoked = () => logged.filter((line) => line.startsWith(`revoked the token of the restore of ${holder} from the bucket`));
    return { there, manifest, holder, layer, token, saving, waits, released, logged, revoked };
  });

/** A save that runsc defers, its wait for pages still loading expired after `after`. */
const deferring = (after: Duration.Input): Saving => (release) =>
  Effect.sleep(after).pipe(
    Effect.andThen(Effect.fail(new RunscError({ release, command: "checkpoint", reason: `checkpoint failed: checkpointing container: save waited 1s for 45056 bytes of pages still loading: ${LOAD_WAIT_EXPIRED}` }))),
  );

/** A save that waits for its restore's token to be revoked, then fails as the pages it reads do. */
const failingOnceRevoked = (holder: string, there: Node): Saving => (release) =>
  Effect.sync(() => there.storeProxy.readingOf(holder)).pipe(
    Effect.repeat({ schedule: Schedule.spaced("50 millis"), until: (reading) => reading === null }),
    Effect.timeout("10 seconds"),
    Effect.orDie,
    Effect.andThen(Effect.fail(new RunscError({ release, command: "checkpoint", reason: `checkpoint failed: saving kernel: ${PAGES_UNREAD}: GetObject: AccessDenied` }))),
  );

test("a release's save under a release that bounds its waits for pages still loading is bounded while its sandbox loads only past what that bound and bayma's hook's let it run, as a watchdog should runsc not defer it: its token revoked as its reads stall then, not before", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      assert.equal(loadWaitWatchdogMs(SAVE_LOAD_WAIT_SECONDS), (SAVE_LOAD_WAIT_SECONDS + SAVE_HOOK_SECONDS + LOAD_WAIT_WATCHDOG_MARGIN_SECONDS) * 1000);
      // A watchdog of 1.5 s past a floor of 0.2 s and a stall window of 0.4 s, which would revoke the token sooner.
      const { there, holder, saving, waits, released, revoked } = yield* restoredLoading(s3, node, { loadWait: { waitSeconds: 1, watchdogMs: 1500 }, loadingSave: { floorMs: 200, stallMs: 400, latestMs: ROOMY_LATEST_MS, pollMs: 100 } });
      saving.as = failingOnceRevoked(holder, there);
      const started = Date.now();
      assert.match(failure(yield* released()), /can be saved no more/u);
      const took = Date.now() - started;
      assert.deepEqual(waits, [1]);
      assert.equal(revoked().length, 1);
      assert.ok(took >= 1500 && took < 10_000, `revoked after ${took} ms, want after the watchdog's 1500`);
    })
  ));

test("a release's save of a sandbox whose pod ends as it is saved, its bayma holding its stop, is given no load wait, as a deferral would save nothing of it, but bounded while its sandbox loads", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const { there, holder, saving, waits, released, revoked } = yield* restoredLoading(s3, node, { loadWait: { waitSeconds: 1 }, loadingSave: { floorMs: 200, stallMs: 400, latestMs: 60_000, pollMs: 100 } });
      saving.as = failingOnceRevoked(holder, there);
      assert.match(failure(yield* released({ ...request("fs-abc"), ending: true })), /can be saved no more/u);
      assert.deepEqual(waits, [undefined]);
      assert.equal(revoked().length, 1);
    })
  ));

test("the time a workspace's release saves have been deferred is counted anew once its sandbox is resumed again, or a checkpoint finds no sandbox of its container, as of a sandbox its deferrals were not of", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      // Its saves may be deferred for no time at all: a save after one that was is the backstop's, given no load wait,
      // unless their count began anew.
      let gone = false;
      const { there, manifest, saving, waits, released } = yield* restoredLoading(s3, node, {
        loadWait: { waitSeconds: 1, deferredForMs: 0 },
        loadingSave: { latestMs: ROOMY_LATEST_MS },
        runsc: (runsc) => ({ ...runsc, container: (id) => (gone ? Effect.fail(new SandboxGone({ containerId: id, reason: "it is not there" })) : runsc.container(id)) }),
      });
      saving.as = deferring("10 millis");
      assert.match(failure(yield* released()), /is deferred/u);
      // Resumed again, as a sandbox restored anew is.
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      assert.match(failure(yield* released()), /is deferred/u);
      // Its container found nowhere: its pod's snapshot before is this save's.
      gone = true;
      assert.ok(Exit.isSuccess(yield* released()));
      gone = false;
      assert.match(failure(yield* released()), /is deferred/u);
      assert.deepEqual(waits, [1, 1, 1]);
    })
  ));

test("a live checkpoint of a sandbox whose restore from the bucket reads it still is not taken, said so, nothing of it saved nor changed; once the restore is done reading, it is", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const holder = "main/fs-abc";
      const taker = yield* node("node-1");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
      let saves = 0;
      const there = yield* node("node-2", { runsc: (runsc) => ({ ...runsc, checkpoint: (release, options) => Effect.sync(() => void (saves += 1)).pipe(Effect.andThen(runsc.checkpoint(release, options))) }) });
      writeFileSync(join(there.releases.releasesDir, RELEASE, "remote-inspect"), "");
      const prepared = yield* preparing(there.agent, workspace);
      assert.equal(prepared.source, "bucket");
      const token = tokenIn(prepared.imagePath);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      yield* Effect.sync(() => there.storeProxy.readingOf(holder)?.expected).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (expected) => expected === 45056 }),
        Effect.timeout("10 seconds"),
      );
      // Its sandbox, running with bayma's state directory in the workspace it attaches, as a live checkpoint reads it.
      const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
      mkdirSync(stateDirIn(volume), { recursive: true });
      writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
      writeFileSync(join(stateDirIn(volume), "generation.json"), JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation }));
      there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
      const logged: string[] = [];
      const deferred = yield* there.agent.checkpoint(live("fs-abc")).pipe(
        Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])),
        Effect.exit,
      );
      const said = "the sandbox of main/fs-abc is not saved live while its restore from the bucket reads it still, 0 of 45056 bytes of its pages served: its release saves it";
      assert.equal(failure(deferred), said);
      assert.ok(logged.includes(said), logged.join("\n"));
      assert.equal(saves, 0);
      // Its restore reading on, its token held.
      assert.equal(yield* throughProxy(there, token, layer, "bytes=0-511"), 206);
      // Nothing of its snapshot changed.
      assert.equal((yield* there.agent.current(workspace))?.snapshot, manifest.snapshot);
      // Done reading, served every byte of its pages: saved live.
      assert.equal(yield* throughProxy(there, token, `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img`), 200);
      assert.equal(yield* throughProxy(there, token, layer), 200);
      assert.equal(there.storeProxy.readingOf(holder), null);
      const taken = yield* there.agent.checkpoint(live("fs-abc"));
      assert.deepEqual(taken.live, { stateDir: STATE_DIR, ...CAUGHT });
      assert.equal(saves, 1);
    })
  ));

test("runsc says how many bytes of pages a restore from the bucket reads from options of its own, however soon the restore is resumed and its own removed, and leaves none of them behind", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const own = `main/fs-abc/layers/${manifest.layers[0]?.digest}/pages.img`;
      // Its image's pages and a layer's, 45056 bytes in all, as runsc says of the image.
      const layer = `main/fs-abc/layers/${"b".repeat(64)}/pages.img`;
      s3.objects.set(layer, Buffer.alloc(45056 - 4096, 7));
      const there = yield* node("node-2", { quietMs: 100, inspectTimeoutMs: 5000 });
      const beside = (name: string) => join(there.releases.releasesDir, RELEASE, name);
      writeFileSync(beside("remote-inspect"), "");
      writeFileSync(beside("hold-inspect"), "");
      const prepared = yield* preparing(there.agent, workspace);
      assert.equal(prepared.source, "bucket");
      const token = tokenIn(prepared.imagePath);
      // Resumed, its options removed, before runsc has read the image.
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      assert.equal(existsSync(join(prepared.imagePath, "s3_opts.json")), false);
      rmSync(beside("hold-inspect"));
      yield* Effect.sleep("400 millis");
      // Told its bytes: reading past its quiet, until it was served them all.
      assert.equal(there.storeProxy.reading(), 1);
      assert.equal(yield* throughProxy(there, token, own), 200);
      assert.equal(yield* throughProxy(there, token, layer), 200);
      yield* Effect.sleep("50 millis");
      assert.equal(there.storeProxy.reading(), 0);
      const layers = join(there.cache.workspace("main", "fs-abc"), LAYERS_DIR);
      assert.deepEqual(existsSync(layers) ? readdirSync(layers).filter((name) => name.startsWith(".")) : [], []);
      rmSync(beside("remote-inspect"));
    })
  ));

test("an agent that stops prepares no restore from the bucket, which would read through it after it stopped, its node's next agent preparing it; one from its cache it does", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const manifest = yield* here.agent.checkpoint(request("fs-abc"));
      const other = yield* node("node-2");
      // Its cache holds the snapshot once a restore from the bucket fetched it, the next prepared from there.
      assert.equal((yield* preparing(other.agent, workspace)).source, "bucket");
      yield* fetched(other, manifest);
      assert.equal((yield* preparing(other.agent, workspace)).source, "cache");
      // Nothing reads through its proxy, that restore's token revoked: drained at once.
      yield* other.storeProxy.drained.pipe(Effect.timeout("5 seconds"));
      assert.equal((yield* preparing(other.agent, workspace)).source, "cache");
      yield* other.cache.clear("main", "fs-abc");
      assert.equal(failure(yield* preparing(other.agent, workspace).pipe(Effect.exit)), "the node agent is stopping, so it prepares no restore of main/fs-abc from the bucket: its next one does");
      assert.ok(!cachesAny(other, "fs-abc"));
      assert.equal(other.storeProxy.reading(), 0);
    })
  ));

test("a sandbox restored from the bucket, checkpointed as its pod stops while its images are fetched into the cache, waits on no download: each is downloaded outside the workspace's lock, taken to commit it alone", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const base = yield* taker.agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      // Its restore's reads quiet soon, and its images fetched then.
      const there = yield* node("node-2", { quietMs: 100 });
      // Each get of its image's files held until the checkpoint is through, as one of a large image takes its time.
      let gotten = () => {};
      const held = new Promise<void>((resolve) => (gotten = resolve));
      let holding = 0;
      s3.holdGet = (key) => (key.includes(image.digest) ? ((holding += 1), held) : null);
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      // Its image is being fetched, its gets held.
      for (const deadline = Date.now() + 10_000; holding === 0; yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "its image was not fetched");
      assert.ok(!existsSync(join(there.cacheDir, "main", "fs-abc", "layers", image.digest)));
      // Through while they are held: it waits on none of them, and a checkpoint that did would wait on them for good.
      const released = yield* there.agent.checkpoint(request("fs-abc")).pipe(
        Effect.timeoutOrElse({ duration: "30 seconds", orElse: () => Effect.die(new Error("the checkpoint waited on the image's download")) }),
      );
      assert.ok(!existsSync(join(there.cacheDir, "main", "fs-abc", "layers", image.digest)), "the image was fetched before the checkpoint ended");
      gotten();
      // Whole, as the cache held no base for it; and the image fetched after all.
      assert.equal(released.layers.length, 1);
      yield* fetched(there, base);
    })
  ));

test("a workspace whose cache is cleared while its images are fetched into it after a restore from the bucket, as a copy over it clears it, keeps none of them there, nor a directory of it: what the fetch downloaded is not put in the cache, said so", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const base = yield* taker.agent.checkpoint(request("fs-abc"));
      yield* taker.agent.checkpoint(request("fs-other"));
      const [image] = base.layers;
      assert.ok(image);
      // Its restore's reads quiet soon, and its images fetched then.
      const clears = makeClears();
      const there = yield* node("node-2", { quietMs: 100, clears });
      // The first get of its image's files held until the workspace is copied over, as one of a large image takes its time:
      // each of them downloaded after the copy.
      let gotten = () => {};
      const held = new Promise<void>((resolve) => (gotten = resolve));
      let holding = 0;
      s3.holdGet = (key) => (key.startsWith(`main/fs-abc/layers/${image.digest}/`) && holding === 0 ? ((holding += 1), held) : null);
      const { logged, exit } = yield* logging(preparing(there.agent, workspace));
      assert.ok(Exit.isSuccess(exit));
      yield* there.agent.resume(resumeRequest(exit.value.manifest.snapshot));
      for (const deadline = Date.now() + 10_000; holding === 0; yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "its image was not fetched");
      // Copied over as its image is being downloaded beside the cache's: the workspace's cache cleared, its objects in the bucket kept.
      yield* there.agent.copy({ environment: "main", workspace: "fs-other" }, workspace);
      gotten();
      // The fetch ends, its download done, keeping none of it.
      const said = `the node's cache of main/fs-abc was cleared as the images of its snapshot ${exit.value.manifest.snapshot} were fetched into it: they are not kept`;
      yield* Effect.sync(() => logged.includes(said)).pipe(
        Effect.repeat({ schedule: Schedule.spaced("20 millis"), until: Boolean }),
        Effect.timeoutOrElse({ duration: "10 seconds", orElse: () => Effect.die(new Error(`the fetch did not say so: ${logged.join(" | ")}`)) }),
      );
      // Nor a directory of it, which the download made anew.
      const directory = join(there.cacheDir, "main", "fs-abc");
      assert.ok(!existsSync(directory), `the cache holds ${existsSync(directory) ? readdirSync(directory, { recursive: true }).join(", ") : ""} of fs-abc`);
      assert.ok(!logged.some((line) => line.startsWith("fetched the images of")), logged.join("\n"));
      // Its watch of the workspace's clears done with it, as nothing watches it then.
      yield* untilSo(() => clears.counted() === 0, "the fetch still watches the workspace's clears");
    })
  ));

/** Resolves once `logged` holds `said`, within 10 s; what it holds otherwise said. */
const untilLogged = (logged: readonly string[], said: string) =>
  Effect.sync(() => logged.some((line) => line.includes(said))).pipe(
    Effect.repeat({ schedule: Schedule.spaced("20 millis"), until: Boolean }),
    Effect.timeoutOrElse({ duration: "10 seconds", orElse: () => Effect.die(new Error(`nothing said ${said}: ${logged.join(" | ")}`)) }),
  );

/** Resolves once `held` is true, within 10 s, as `what` says otherwise. */
const untilSo = (held: () => boolean, what: string) =>
  Effect.sync(held).pipe(
    Effect.repeat({ schedule: Schedule.spaced("20 millis"), until: Boolean }),
    Effect.timeoutOrElse({ duration: "10 seconds", orElse: () => Effect.die(new Error(what)) }),
  );

test("a workspace whose cache is cleared while the pages files its restore wrote through to it are taken, the other files of their image downloaded beside them, as a copy over it clears it, keeps none of them there: no image, no stamp, no directory of it", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      const base = yield* taker.agent.checkpoint(request("fs-abc"));
      yield* taker.agent.checkpoint(request("fs-other"));
      const [image] = base.layers;
      assert.ok(image);
      const clears = makeClears();
      const there = yield* node("node-2", { restoresWithPagesCacheSince: RELEASE, clears });
      const runscDir = there.releases.dirOf(RELEASE);
      writeFileSync(join(runscDir, "hold-wait"), "");
      const { logged, exit } = yield* logging(preparing(there.agent, workspace));
      assert.ok(Exit.isSuccess(exit));
      // Its gofer writes the pages whole as the restore reads them; once done, the other files of their image are downloaded,
      // the first held until the workspace is copied over.
      writtenByGofer(join(exit.value.imagePath, "pages-cache", "pages.img"), s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!, image.digest);
      yield* there.agent.resume(resumeRequest(base.snapshot));
      let gotten = () => {};
      const held = new Promise<void>((resolve) => (gotten = resolve));
      let holding = 0;
      s3.holdGet = (key) => (key.startsWith(`main/fs-abc/layers/${image.digest}/`) && holding === 0 ? ((holding += 1), held) : null);
      rmSync(join(runscDir, "hold-wait"));
      yield* untilSo(() => holding > 0, "the other files of its image were not downloaded");
      yield* there.agent.copy({ environment: "main", workspace: "fs-other" }, workspace);
      gotten();
      yield* untilLogged(logged, `the node's cache of main/fs-abc was cleared as the images of its snapshot ${base.snapshot} were fetched into it: they are not kept`);
      const directory = join(there.cacheDir, "main", "fs-abc");
      assert.ok(!existsSync(directory), `the cache holds ${existsSync(directory) ? readdirSync(directory, { recursive: true }).join(", ") : ""} of fs-abc`);
      yield* untilSo(() => clears.counted() === 0, "the fetch still watches the workspace's clears");
    })
  ));

test("a workspace whose cache is cleared while the pages metadata of the image its restore reads is kept, as a copy over it clears it, keeps none of it there: no pages metadata, no directory of it, counted so", () =>
  added("alasio.node_agent.parents", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const taker = yield* node("node-1");
        const base = yield* taker.agent.checkpoint(request("fs-abc"));
        yield* taker.agent.checkpoint(request("fs-other"));
        const [image] = base.layers;
        assert.ok(image);
        const clears = makeClears();
        const there = yield* node("node-2", { quietMs: 100, deltaAfterColdRestore: true, clears });
        // The read of its pages metadata held until the workspace is copied over; the fetches of the image held throughout.
        let metadata = () => {};
        const metadataHeld = new Promise<void>((resolve) => (metadata = resolve));
        let fetches = () => {};
        const fetchesHeld = new Promise<void>((resolve) => (fetches = resolve));
        let metadataReads = 0;
        s3.holdGet = (key) => {
          if (!key.includes(image.digest)) return null;
          if (!key.endsWith("/pages_meta.img")) return fetchesHeld;
          metadataReads += 1;
          return metadataReads === 1 ? metadataHeld : null;
        };
        const { logged, exit } = yield* logging(preparing(there.agent, workspace));
        assert.ok(Exit.isSuccess(exit));
        // Resumed, so that its image's fetch begins once its reads are quiet.
        yield* there.agent.resume(resumeRequest(exit.value.manifest.snapshot));
        yield* untilSo(() => metadataReads > 0, "its pages metadata was not read");
        yield* there.agent.copy({ environment: "main", workspace: "fs-other" }, workspace);
        metadata();
        yield* untilLogged(logged, `could not keep the pages metadata of the image ${image.digest} of main/fs-abc in the node's cache, so its next checkpoint is whole until the image is fetched: the workspace's cache was cleared meanwhile`);
        assert.ok(!existsSync(join(there.cacheDir, "main", "fs-abc", "parents")));
        fetches();
        // Its fetch ends too, and neither it nor the keeping watches the workspace's clears then.
        yield* untilLogged(logged, "were fetched into it: they are not kept");
        yield* untilSo(() => clears.counted() === 0, "the fetch or the keeping still watches the workspace's clears");
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.parent.outcome=ClearedMeanwhile": 1 })));

test("a fetch of a restored snapshot's image that fails leaves nothing of it staged in the cache, said", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      const there = yield* node("node-2", { quietMs: 100 });
      // The first get of its image's files held, and the file it gets changed in the bucket meanwhile: what it downloads is not as
      // its manifest says, as of a store that answers amiss.
      let gotten = () => {};
      const held = new Promise<void>((resolve) => (gotten = resolve));
      let heldKey: string | null = null;
      s3.holdGet = (key) => (key.startsWith(`main/fs-abc/layers/${image.digest}/`) && heldKey === null ? ((heldKey = key), held) : null);
      const { logged, exit } = yield* logging(preparing(there.agent, workspace));
      assert.ok(Exit.isSuccess(exit));
      yield* there.agent.resume(resumeRequest(exit.value.manifest.snapshot));
      yield* untilSo(() => heldKey !== null, "its image was not fetched");
      s3.objects.set(heldKey!, Buffer.alloc(s3.objects.get(heldKey!)!.length, 7));
      gotten();
      yield* untilLogged(logged, `could not fetch the images of the snapshot ${base.snapshot} of main/fs-abc into the node's cache, so its next checkpoint is whole: `);
      const layers = join(there.cacheDir, "main", "fs-abc", "layers");
      assert.deepEqual(existsSync(layers) ? readdirSync(layers) : [], []);
    })
  ));

test("a fetch of a restored snapshot's image stopped as its agent stops leaves what it staged to the next agent's clean, waiting on no holder of the workspace", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      const there = yield* node("node-2", { quietMs: 100 });
      const runscDir = there.releases.dirOf(RELEASE);
      // The first get of its image's files held, as one of a large image takes its time.
      let gotten = () => {};
      const held = new Promise<void>((resolve) => (gotten = resolve));
      let holding = 0;
      s3.holdGet = (key) => (key.startsWith(`main/fs-abc/layers/${image.digest}/`) && holding === 0 ? ((holding += 1), held) : null);
      // An agent of the node's, stopped as its fetch downloads and a checkpoint of the workspace's sandbox holds the workspace,
      // its runsc held.
      let stoppingAt = 0;
      // The checkpoint forked as the agent stops, which outlives it, writing its image into the node's cache once let go.
      let checkpointing: Fiber.Fiber<unknown, unknown> | null = null;
      const stopping = yield* Effect.forkDetach(Effect.scoped(Effect.gen(function*() {
        const agent = yield* there.restarted;
        const { exit } = yield* logging(preparing(agent, workspace));
        assert.ok(Exit.isSuccess(exit));
        yield* agent.resume(resumeRequest(exit.value.manifest.snapshot));
        yield* untilSo(() => holding > 0, "its image was not fetched");
        writeFileSync(join(runscDir, "hold-checkpoint"), "");
        checkpointing = yield* Effect.forkDetach(agent.checkpoint(request("fs-abc")));
        yield* untilSo(() => there.releases.calls(RELEASE).some((args) => args.includes("checkpoint")), "its sandbox was not checkpointed");
        stoppingAt = Date.now();
      })));
      const stopped = yield* Effect.sync(() => stopping.pollUnsafe() !== undefined).pipe(
        Effect.repeat({ schedule: Schedule.spaced("20 millis"), until: (done) => done || (stoppingAt > 0 && Date.now() - stoppingAt > 10_000) }),
      );
      const stoppedMs = Date.now() - stoppingAt;
      // The checkpoint, and the fetch's get, let go, whatever came of the stop.
      rmSync(join(runscDir, "hold-checkpoint"), { force: true });
      gotten();
      yield* Fiber.join(stopping);
      // That checkpoint ended, whatever it came to, before the test's directory is removed, which it writes in until it has.
      if (checkpointing !== null) yield* Fiber.await(checkpointing);
      assert.ok(stopped, `the agent had not stopped ${stoppedMs} ms after it was asked to, its fetch waiting on the checkpoint that held the workspace`);
    })
  ));

test("a fetch of an image whose workspace's cache is cleared before room is made for it makes none, evicting nothing for what it would not keep: neither for the image downloaded whole, its pages not written whole by its restore, nor for its other files, beside the pages its restore wrote whole", async () => {
  for (const complete of [false, true]) {
    await withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const taker = yield* node("node-1");
        const base = yield* taker.agent.checkpoint(request("fs-abc"));
        yield* taker.agent.checkpoint(request("fs-other"));
        const [image] = base.layers;
        assert.ok(image);
        // As the fetch looks at the marks of the pages its restore wrote through, the workspace is copied over: the fetch, which
        // then downloads the image whole, or the other files beside its pages, makes room for them only after that.
        let there: Node | null = null;
        let cleared = false;
        let copying: Fiber.Fiber<Manifest, unknown> | null = null;
        const roomsAfterClear: number[] = [];
        there = yield* node("node-2", {
          restoresWithPagesCacheSince: RELEASE,
          cache: (cache) => ({
            ...cache,
            clear: (environment, name) => cache.clear(environment, name).pipe(Effect.tap(() => Effect.sync(() => void (cleared = cleared || name === "fs-abc")))),
            room: (bytes, spared) => Effect.sync(() => void (cleared && roomsAfterClear.push(bytes))).pipe(Effect.andThen(cache.room(bytes, spared))),
            pagesMarks: (pages) =>
              Effect.gen(function*() {
                const marks = yield* cache.pagesMarks(pages);
                if (copying === null && there !== null) {
                  copying = yield* Effect.forkDetach(there.agent.copy({ environment: "main", workspace: "fs-other" }, workspace));
                  yield* untilSo(() => cleared, "the workspace was not copied over");
                }
                return marks;
              }),
          }),
        });
        const here = there;
        const runscDir = here.releases.dirOf(RELEASE);
        writeFileSync(join(runscDir, "hold-wait"), "");
        const { logged, exit } = yield* logging(preparing(here.agent, workspace));
        assert.ok(Exit.isSuccess(exit));
        writtenByGofer(join(exit.value.imagePath, "pages-cache", "pages.img"), s3.objects.get(`main/fs-abc/layers/${image.digest}/pages.img`)!, image.digest, { complete });
        yield* here.agent.resume(resumeRequest(base.snapshot));
        rmSync(join(runscDir, "hold-wait"));
        yield* untilLogged(logged, `the node's cache of main/fs-abc was cleared as the images of its snapshot ${base.snapshot} were fetched into it: they are not kept`);
        assert.deepEqual(roomsAfterClear, [], JSON.stringify({ complete }));
        assert.ok(copying !== null);
        yield* Fiber.join(copying);
      })
    );
  }
});

test("a forget that waited for the workspace while it was saved again on another node forgets nothing taken since it was asked", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const next = yield* node("node-2");
      // Its workspace held by a checkpoint that runs on.
      writeFileSync(join(here.releases.dirOf(RELEASE), "hang-checkpoint"), "");
      const runs = here.releases.calls(RELEASE).length;
      const checkpointing = yield* Effect.forkChild(here.agent.checkpoint(request("fs-abc")));
      yield* untilSo(() => here.releases.calls(RELEASE).length > runs, "its checkpoint did not begin");
      const forgetting = yield* Effect.forkChild(here.agent.forget(workspace));
      yield* Effect.sleep("1100 millis");
      const saved = yield* next.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      const kept = keysOf(s3, "main/fs-abc/");
      yield* Fiber.interrupt(checkpointing);
      yield* Fiber.join(forgetting);
      assert.deepEqual(yield* next.agent.current(workspace), saved);
      assert.deepEqual(keysOf(s3, "main/fs-abc/"), kept);
    })
  ));

test("a forget of the workspace, or a copy over it, stops its compaction, as a restore's prepare does", () =>
  added("alasio.node_agent.compactions", () =>
    withBucket(({ node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const here = yield* node("node-1");
        const runscDir = here.releases.dirOf(RELEASE);
        yield* here.agent.checkpoint(request("fs-other"));
        const logged: string[] = [];
        yield* Effect.gen(function*() {
          // Each a chain due to be compacted, its compaction held as runsc compacts, then forgotten or copied over: stopped then.
          writeFileSync(join(runscDir, "hold-compact"), "");
          for (const [count, ended] of [[1, here.agent.forget(workspace)], [2, here.agent.copy({ environment: "main", workspace: "fs-other" }, workspace).pipe(Effect.asVoid)]] as const) {
            writeFileSync(join(runscDir, "delta-pages-bytes"), "512");
            yield* here.agent.checkpoint(request("fs-abc"));
            const { manifest } = yield* preparing(here.agent, workspace);
            yield* here.agent.spend(workspace, manifest.snapshot);
            yield* here.agent.resume(resumeRequest(manifest.snapshot));
            writeFileSync(join(runscDir, "delta-pages-bytes"), "4096");
            const due = yield* here.agent.checkpoint(request("fs-abc"));
            yield* untilSo(() => here.releases.calls(RELEASE).filter((args) => args.includes("compact")).length >= count, "its chain was not compacted");
            yield* ended;
            yield* untilLogged(logged, `stopped compacting the snapshot ${due.snapshot} of main/fs-abc, which changes nothing of it`);
          }
        }).pipe(
          Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])),
          Effect.ensuring(Effect.sync(() => rmSync(join(runscDir, "hold-compact"), { force: true }))),
        );
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.compaction.outcome=stopped": 2 })));

test("a sandbox restored from the bucket where its node's agent is told to keep its image's pages metadata is checkpointed as a delta of that image before the image is fetched into the cache, by a release or live, its image uploaded in one pass or not: runsc reads of its parent only that file, kept apart from the cache's images, and removed once the image is fetched; the delta restores on another node", async () => {
  const cases = [false, true].flatMap((onePassSaves) => (["release", "live"] as const).map((save) => ({ onePassSaves, save })));
  const counted = await added("alasio.node_agent.parents", async () => {
    for (const { onePassSaves, save } of cases) {
      const said = JSON.stringify({ onePassSaves, save });
      await withBucket(({ s3, node }) =>
        Effect.gen(function*() {
          const workspace = { environment: "main", workspace: "fs-abc" };
          const base = yield* (yield* node("node-1", { onePassSaves })).agent.checkpoint(request("fs-abc"));
          const [image] = base.layers;
          assert.ok(image);
          const there = yield* node("node-2", { quietMs: 100, deltaAfterColdRestore: true, onePassSaves });
          // Saved live, of a sandbox whose bayma says what the save caught.
          const volume = mkdtempSync(join(tmpdir(), "alasio-volume-"));
          yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(volume, { recursive: true, force: true })));
          mkdirSync(stateDirIn(volume), { recursive: true });
          writeFileSync(join(stateDirIn(volume), "last-save.json"), JSON.stringify({ schemaVersion: 1, ...CAUGHT }));
          there.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
          // Its image's fetch held, but for its pages metadata, which the restore keeps as it begins.
          let gotten = () => {};
          const held = new Promise<void>((resolve) => (gotten = resolve));
          s3.holdGet = (key) => (key.includes(image.digest) && !key.endsWith("/pages_meta.img") ? held : null);
          const { manifest } = yield* preparing(there.agent, workspace);
          yield* there.agent.resume(resumeRequest(manifest.snapshot));
          const parent = join(there.cacheDir, "main", "fs-abc", "parents", image.digest);
          for (const deadline = Date.now() + 10_000; !existsSync(join(parent, "pages_meta.img")); yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, `its pages metadata was not kept: ${said}`);
          assert.deepEqual(readdirSync(parent), ["pages_meta.img"], said);
          assert.ok(!existsSync(join(there.cacheDir, "main", "fs-abc", "layers", image.digest)), said);
          // Done reading the bucket, its reads quiet, as a live save waits for (and its image's fetch begun, held).
          for (const deadline = Date.now() + 10_000; there.storeProxy.readingOf("main/fs-abc") !== null; yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, `its restore read the bucket still: ${said}`);
          const saved = yield* there.agent.checkpoint(save === "live" ? live("fs-abc") : request("fs-abc"));
          // A delta of the image, of what it wrote since, runsc given the pages metadata alone as its parent.
          assert.deepEqual(saved.layers.slice(1), [image], said);
          const [checkpointed] = there.releases.calls(RELEASE).filter((args) => args.includes("checkpoint"));
          assert.ok(checkpointed?.includes(`--parent-image-path=${parent}`), `${said}: ${JSON.stringify(checkpointed)}`);
          gotten();
          // The image fetched whole after all, its pages metadata kept apart gone with it.
          yield* fetched(there, base);
          for (const deadline = Date.now() + 10_000; existsSync(parent); yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, `its pages metadata was kept beside the whole image: ${said}`);
          // The delta restores on another node, from the bucket, its parent the image restored before.
          const third = yield* node("node-3");
          // Its bayma's state at the generation a live save caught, as the resume of one taken live reads it.
          writeFileSync(join(stateDirIn(volume), "generation.json"), JSON.stringify({ schemaVersion: 1, generation: CAUGHT.generation }));
          third.releases.runs(CONTAINER, RELEASE, SESSIONS, POD, true, [{ destination: "/attach", source: volume }]);
          const prepared = yield* preparing(third.agent, workspace);
          assert.equal(prepared.manifest.snapshot, saved.snapshot, said);
          yield* third.agent.resume(resumeRequest(saved.snapshot));
        })
      );
    }
  });
  assert.deepEqual(counted, { "alasio.node_agent.parent.outcome=kept": cases.length });
});

test("pages metadata a restore keeps that has changed since is removed, said and counted, the checkpoint that would have used it taken whole, not refused as runsc refuses a parent that is not the sandbox's image", () =>
  added("alasio.node_agent.parents", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
        const [image] = base.layers;
        assert.ok(image);
        const there = yield* node("node-2", { quietMs: 100, deltaAfterColdRestore: true });
        let gotten = () => {};
        const held = new Promise<void>((resolve) => (gotten = resolve));
        s3.holdGet = (key) => (key.includes(image.digest) && !key.endsWith("/pages_meta.img") ? held : null);
        const { manifest } = yield* preparing(there.agent, workspace);
        yield* there.agent.resume(resumeRequest(manifest.snapshot));
        const parent = join(there.cacheDir, "main", "fs-abc", "parents", image.digest);
        for (const deadline = Date.now() + 10_000; !existsSync(join(parent, "pages_meta.img")); yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "its pages metadata was not kept");
        // Changed on the node's disk since it was kept.
        writeFileSync(join(parent, "pages_meta.img"), "changed on the disk");
        const released = yield* there.agent.checkpoint(request("fs-abc"));
        assert.equal(released.layers.length, 1);
        assert.ok(!existsSync(parent));
        assert.ok(!there.releases.calls(RELEASE).some((args) => args.includes("checkpoint") && args.some((arg) => arg.startsWith("--parent-image-path="))));
        gotten();
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.parent.outcome=kept": 1, "alasio.node_agent.parent.outcome=changed": 1 })));

test("two restores of a workspace from the bucket one after the other each keep its image's pages metadata, the first's read still as the second's is kept, neither moving nor removing the other's half written", () =>
  added("alasio.node_agent.parents", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
        const [image] = base.layers;
        assert.ok(image);
        const there = yield* node("node-2", { quietMs: 100, deltaAfterColdRestore: true });
        // The first restore's read of its pages metadata held until the second's is kept; the fetches of the image held throughout.
        let first = () => {};
        const firstHeld = new Promise<void>((resolve) => (first = resolve));
        let fetches = () => {};
        const fetchesHeld = new Promise<void>((resolve) => (fetches = resolve));
        let metadataReads = 0;
        s3.holdGet = (key) => {
          if (!key.includes(image.digest)) return null;
          if (!key.endsWith("/pages_meta.img")) return fetchesHeld;
          metadataReads += 1;
          return metadataReads === 1 ? firstHeld : null;
        };
        const parent = join(there.cacheDir, "main", "fs-abc", "parents", image.digest);
        yield* preparing(there.agent, workspace);
        for (const deadline = Date.now() + 10_000; metadataReads < 1; yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "the first restore read no pages metadata");
        yield* preparing(there.agent, workspace);
        for (const deadline = Date.now() + 10_000; !existsSync(join(parent, "pages_meta.img")); yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "the second restore kept no pages metadata");
        first();
        // Kept by both, whole: what the manifest records of it.
        const expected = image.files.find(({ path }) => path === "pages_meta.img");
        for (const deadline = Date.now() + 10_000; readdirSync(join(there.cacheDir, "main", "fs-abc", "parents")).length > 1; yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "the first restore's staging was left");
        yield* Effect.sleep("200 millis");
        assert.equal(sha256(readFileSync(join(parent, "pages_meta.img"))), expected?.sha256);
        fetches();
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.parent.outcome=kept": 2 })));

test("a release's save of a sandbox whose restore from the bucket reads it still is a delta of the restored image where its node's agent keeps that image's pages metadata", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
      const [image] = base.layers;
      assert.ok(image);
      // Its restore's reads quiet only after a minute: it reads the bucket still, and its image is fetched only after.
      const there = yield* node("node-2", { quietMs: 60_000, deltaAfterColdRestore: true });
      const { manifest } = yield* preparing(there.agent, workspace);
      yield* there.agent.resume(resumeRequest(manifest.snapshot));
      const parent = join(there.cacheDir, "main", "fs-abc", "parents", image.digest);
      for (const deadline = Date.now() + 10_000; !existsSync(join(parent, "pages_meta.img")); yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "its pages metadata was not kept");
      assert.notEqual(there.storeProxy.readingOf("main/fs-abc"), null);
      const released = yield* there.agent.checkpoint(request("fs-abc"));
      assert.deepEqual(released.layers.slice(1), [image]);
      // Done reading as its sandbox ended, its image fetched then.
      yield* cached(there, base);
    })
  ));

test("a restore from the bucket whose image's pages metadata is not what its manifest says keeps none, said and counted, and its sandbox's next checkpoint is whole, as one whose node's agent is not told to keep it is", () =>
  added("alasio.node_agent.parents", () =>
    withBucket(({ s3, node }) =>
      Effect.gen(function*() {
        const workspace = { environment: "main", workspace: "fs-abc" };
        const base = yield* (yield* node("node-1")).agent.checkpoint(request("fs-abc"));
        const [image] = base.layers;
        assert.ok(image);
        const metadata = `main/fs-abc/layers/${image.digest}/pages_meta.img`;
        const kept = s3.objects.get(metadata);
        assert.ok(kept);
        for (const told of [true, false]) {
          // Its image's fetch held throughout; the pages metadata the bucket answers of the same size, but not the image's,
          // as the restore has looked at its images in the bucket.
          let gotten = () => {};
          const held = new Promise<void>((resolve) => (gotten = resolve));
          const other = Buffer.from(kept);
          other[other.length - 1] = other[other.length - 1] === 0x20 ? 0x21 : 0x20;
          s3.holdGet = (key) => {
            if (told && key === metadata) s3.objects.set(metadata, other);
            return key.includes(image.digest) && !key.endsWith("/pages_meta.img") ? held : null;
          };
          const there = yield* node(`node-${told ? "told" : "untold"}`, { quietMs: 100, deltaAfterColdRestore: told });
          const { manifest } = yield* preparing(there.agent, workspace);
          yield* there.agent.resume(resumeRequest(manifest.snapshot));
          // Kept nowhere, once it has been tried, where it was.
          for (const deadline = Date.now() + 10_000; told && !s3.requests.some((each) => each.startsWith("GET") && each.includes(metadata)); yield* Effect.sleep("20 millis")) assert.ok(Date.now() < deadline, "its pages metadata was not read");
          yield* Effect.sleep("200 millis");
          assert.ok(!existsSync(join(there.cacheDir, "main", "fs-abc", "parents", image.digest)), String(told));
          const released = yield* there.agent.checkpoint(request("fs-abc"));
          assert.equal(released.layers.length, 1, String(told));
          s3.objects.set(metadata, kept);
          gotten();
        }
      })
    )
  ).then((counted) => assert.deepEqual(counted, { "alasio.node_agent.parent.outcome=SnapshotCorrupt": 1 })));

test("only a release that restores straight from the bucket is given the bucket: a snapshot of one before is fetched into the cache first, and restored from there", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      // As cluster/node/pins.json has it: from the fork's .7 on, which the installation gives the agent.
      assert.equal(NODE_PINS.gvisor.restoresFromBucketSince, "20260921.0-eaucoin.7");
      assert.deepEqual(
        ["20260921.0-eaucoin.6", "20260921.0-eaucoin.7", "20260921.0-eaucoin.10", "20260921.1-eaucoin.1", "20261020.0-eaucoin.1", "20260801.0-eaucoin.9", "20260921.0"].map((release) => restoresFromBucket(release, "20260921.0-eaucoin.7")),
        [false, true, true, true, true, false, false],
      );
      // Where none is given, none does.
      assert.equal(restoresFromBucket("20260921.0-eaucoin.8", ""), false);
      const OLDER = "20260921.0-eaucoin.6";
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1", { releases: [OLDER] });
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      assert.equal(manifest.release, OLDER);
      const [image] = manifest.layers;
      assert.ok(image);
      const other = yield* node("node-2", { releases: [OLDER] });
      const prepared = yield* preparing(other.agent, workspace);
      // Read from the bucket, into the cache, which it is restored from: no gofer's options, its images there already.
      assert.deepEqual(prepared, { manifest, imagePath: join(other.cacheDir, "main", "fs-abc", manifest.snapshot), source: "bucket" });
      assert.deepEqual(filesOf(prepared.imagePath), image.files);
      assert.ok(!readdirSync(prepared.imagePath).includes("s3_opts.json"));
      assert.deepEqual(imagesOf(other, "fs-abc"), [image.digest]);
      assert.deepEqual(s3.requests.filter((asked) => asked.startsWith("GET main/fs-abc/layers/")).length, image.files.length);
      // A file it downloads that is not what the manifest says fails it, and leaves nothing of it.
      s3.objects.set(`main/fs-abc/layers/${image.digest}/pages_meta.img`, Buffer.from("something else"));
      const third = yield* node("node-3", { releases: [OLDER] });
      const expected = image.files.find(({ path }) => path === "pages_meta.img");
      assert.equal(
        failure(yield* Effect.exit(preparing(third.agent, workspace))),
        `the snapshot of main/fs-abc is corrupt: its image ${image.digest}'s file pages_meta.img is 14 bytes of SHA-256 ${sha256("something else")}, where its manifest says ${expected?.bytes} bytes of ${expected?.sha256}`,
      );
      assert.equal(cachesAny(third, "fs-abc"), false);
    })
  ));

test("a snapshot is prepared from the node's cache where it holds it whole and its runsc restores it, and otherwise from the bucket, its images fetched meanwhile", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const taker = yield* node("node-1");
      assert.equal(failure(yield* Effect.exit(preparing(taker.agent, workspace))), "main/fs-abc has no snapshot");
      const manifest = yield* taker.agent.checkpoint(request("fs-abc"));
      const [image] = manifest.layers;
      assert.ok(image);
      const files = image.files.map(({ path }) => `GET main/fs-abc/layers/${image.digest}/${path}`);
      const downloads = () => s3.requests.filter((asked) => asked.startsWith("GET main/fs-abc/layers/"));

      // The node that took it has it, which its runsc restores, as it said as its cache staged it.
      const linked = join(taker.cacheDir, "main", "fs-abc", manifest.snapshot);
      const verifies = () => taker.releases.calls(RELEASE).filter((args) => args.includes("verify")).length;
      const staged = verifies();
      assert.deepEqual(yield* preparing(taker.agent, workspace), { manifest, imagePath: linked, source: "cache" });
      assert.deepEqual([staged, verifies()], [1, 1]);
      assert.deepEqual(downloads(), []);

      // Another node reads it from the bucket, each of its images there as it was put, as the restore goes; and fetches it meanwhile, once.
      const other = yield* node("node-2");
      const asked = s3.requests.length;
      const remote = yield* preparing(other.agent, workspace);
      assert.deepEqual(remote, { manifest, imagePath: join(other.cacheDir, "main", "fs-abc", manifest.snapshot), source: "bucket" });
      assert.deepEqual(goferOptionsOf(remote.imagePath).files, ["s3_opts.json"]);
      assert.deepEqual(headsSorted(s3.requests.slice(asked, asked + 1 + IMAGE_FILES.length)), headsSorted(["GET main/fs-abc/current.json", ...IMAGE_FILES.map((path) => `HEAD main/fs-abc/layers/${image.digest}/${path}`)]));
      yield* fetched(other, manifest);
      assert.deepEqual(downloads(), files);
      assert.deepEqual(JSON.parse(readFileSync(join(other.cacheDir, "main", "fs-abc", "manifest.json"), "utf8")), manifest);
      // Prepared again from the cache, verified, none of the image's files read, as its stamp says each is as it was checked.
      const cachedImage = join(other.cacheDir, "main", "fs-abc", "layers", image.digest);
      const sources: string[] = [];
      assert.deepEqual(yield* readsUnder(cachedImage, preparing(other.agent, workspace).pipe(Effect.tap(({ source }) => Effect.sync(() => sources.push(source))))), []);
      assert.deepEqual(sources, ["cache"]);
      assert.deepEqual(downloads(), files);
      const times = (count: number) => Array.from({ length: count }, () => files).flat();
      /** Prepared from the bucket again, as a cached copy that is not as it was checked is, and fetched again: the downloads then. */
      const fromTheBucket = (prepared: Effect.Effect<{ readonly source: string }, unknown>) =>
        Effect.gen(function*() {
          assert.equal((yield* prepared).source, "bucket");
          yield* fetched(other, manifest);
          return downloads();
        });
      // A cached copy that is no longer what its manifest says, as a disk may change it: one of
      // other bytes, one whose modification time has changed, and one without its stamp.
      writeFileSync(join(cachedImage, "pages_meta.img"), "changed on the disk");
      assert.deepEqual(yield* fromTheBucket(preparing(other.agent, workspace)), times(2));
      const later = new Date(Date.now() + 60_000);
      utimesSync(join(cachedImage, "pages.img"), later, later);
      assert.deepEqual(yield* fromTheBucket(preparing(other.agent, workspace)), times(3));
      rmSync(join(other.cacheDir, "main", "fs-abc", "stamps", `${image.digest}.json`));
      assert.deepEqual(yield* fromTheBucket(preparing(other.agent, workspace)), times(4));
      assert.deepEqual(filesOf(join(other.cacheDir, "main", "fs-abc", "layers", image.digest)), image.files);
      // Stamped at a whole second, which the test can set a file's modification time back to exactly:
      // one whose size has changed since, its modification time set back, or another file in its place, is read again too.
      const pagesPath = join(cachedImage, "pages.img");
      const stampedAt = new Date(1_790_000_000_000);
      const restamped = (changed: () => void) =>
        Effect.gen(function*() {
          utimesSync(pagesPath, stampedAt, stampedAt);
          yield* other.cache.stamp("main", "fs-abc", image.digest, image.files);
          changed();
          utimesSync(pagesPath, stampedAt, stampedAt);
          return yield* preparing(other.agent, workspace);
        });
      const pages = readFileSync(pagesPath);
      assert.deepEqual(yield* fromTheBucket(restamped(() => writeFileSync(pagesPath, Buffer.concat([pages, Buffer.from("more")])))), times(5));
      // Another file in its place, made before the one it replaces is gone, so of another inode.
      assert.deepEqual(yield* fromTheBucket(restamped(() => {
        writeFileSync(`${pagesPath}.new`, pages);
        renameSync(`${pagesPath}.new`, pagesPath);
      })), times(6));
      // As it was stamped, it is taken as checked.
      assert.equal((yield* restamped(() => {})).source, "cache");
      assert.deepEqual(downloads(), times(6));
      // So is one its runsc finds no restorable image of, malformed (3) or missing a layer (4).
      for (const status of ["3 Image of digest mismatch", "4 layer not found"]) {
        writeFileSync(join(other.releases.dirOf(RELEASE), "verify-status"), status);
        assert.equal((yield* preparing(other.agent, workspace)).source, "bucket");
        rmSync(join(other.releases.dirOf(RELEASE), "verify-status"));
        yield* fetched(other, manifest);
      }
      // One its runsc cannot restore on this node (5) is restored on none of its.
      writeFileSync(join(other.releases.dirOf(RELEASE), "verify-status"), "5 Not restorable here: saved by runsc \"release-a\", this is runsc \"release-b\"");
      assert.equal(
        failure(yield* Effect.exit(preparing(other.agent, workspace))),
        `this node cannot restore the snapshot ${manifest.snapshot} of main/fs-abc: this node's runsc does not restore it: Not restorable here: saved by runsc "release-a", this is runsc "release-b"`,
      );
      rmSync(join(other.releases.dirOf(RELEASE), "verify-status"));

      // A newer snapshot is fetched beside the older one's images, which a later collection discards.
      const newer = yield* taker.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      yield* preparing(other.agent, workspace);
      yield* fetched(other, newer);
      assert.deepEqual(imagesOf(other, "fs-abc"), [image.digest, newer.layers[0]?.digest].sort());

      // An image not in the bucket as it was put fails it, and leaves nothing of it.
      const [newerImage] = newer.layers;
      assert.ok(newerImage);
      s3.objects.set(`main/fs-abc/layers/${newerImage.digest}/pages_meta.img`, Buffer.from("something else"));
      const third = yield* node("node-3");
      assert.equal(failure(yield* Effect.exit(preparing(third.agent, workspace))), `the snapshot of main/fs-abc is corrupt: its image ${newerImage.digest} is not in the bucket as it was put`);
      assert.equal(cachesAny(third, "fs-abc"), false);

      // A node without its release, or whose CPU lacks a feature it was saved with, cannot restore it.
      const older = yield* node("node-4", { releases: ["20260801.0-eaucoin.1"] });
      assert.equal(
        failure(yield* Effect.exit(preparing(older.agent, workspace))),
        `this node cannot restore the snapshot ${newer.snapshot} of main/fs-abc: its gVisor ${RELEASE} is not installed here`,
      );
      const narrower = yield* node("node-5");
      writeFileSync(join(narrower.releases.dirOf(RELEASE), "cpu-features"), "sse,avx2");
      assert.equal(
        failure(yield* Effect.exit(preparing(narrower.agent, workspace))),
        `this node cannot restore the snapshot ${newer.snapshot} of main/fs-abc: this node's CPU lacks features it was saved with: avx`,
      );
    })
  ));

test("what no snapshot needs any more is collected, but what a restore or a commit may still read, and what the latest snapshot holds", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const workspace = { environment: "main", workspace: "fs-abc" };
      const here = yield* node("node-1");
      const first = yield* here.agent.checkpoint(request("fs-abc"));
      const digestOf = ({ layers: [image] }: Manifest) => image?.digest ?? "";
      const imageKeys = (digest: string) => IMAGE_FILES.map((path) => `main/fs-abc/layers/${digest}/${path}`);

      // A restore on another node reads the snapshot current as it begins; meanwhile a newer one is
      // committed, and what no snapshot needs collected. The first was superseded just now, so its
      // image is kept: the restore reads it whole.
      s3.getDelayMs = 100;
      const reader = yield* node("node-2");
      const restoring = yield* Effect.forkChild(preparing(reader.agent, workspace));
      yield* Effect.sync(() => s3.requests.some((asked) => asked.includes(` main/fs-abc/layers/${digestOf(first)}/`))).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }),
      );
      const second = yield* here.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      assert.deepEqual(yield* here.agent.collect(workspace), [digestOf(first), digestOf(second)].sort());
      assert.deepEqual((yield* Fiber.join(restoring)).manifest, first);
      s3.getDelayMs = 0;

      // Superseded for longer than the grace, the first goes, its image and its manifest; the latest stays, however old.
      const longAgo = Date.now() - COLLECT_GRACE_MS - 1000;
      for (const key of keysOf(s3, "main/fs-abc/")) s3.writtenAt.set(key, longAgo);
      // But what its record names, whatever the bucket says is current.
      assert.deepEqual(yield* here.agent.collect(workspace, [digestOf(first)]), [digestOf(first), digestOf(second)].sort());
      assert.deepEqual(imageKeys(digestOf(first)).filter((key) => !s3.objects.has(key)), []);
      assert.deepEqual(yield* here.agent.collect(workspace), [digestOf(second)]);
      const latest = [...imageKeys(digestOf(second)), `main/fs-abc/manifests/${second.snapshot}.json`, "main/fs-abc/current.json"].sort();
      assert.deepEqual(keysOf(s3, "main/fs-abc/"), latest);

      // Spent, as its sandbox was restored from it, it is kept still: the sandbox's next snapshot refers to it.
      // Spending another, as one that a newer superseded, spends nothing.
      yield* here.agent.spend(workspace, first.snapshot);
      assert.deepEqual(yield* here.agent.current(workspace), second);
      yield* here.agent.spend(workspace, second.snapshot);
      assert.equal(yield* here.agent.current(workspace), null);
      assert.deepEqual(yield* here.agent.collect(workspace), [digestOf(second)]);
      assert.deepEqual(keysOf(s3, "main/fs-abc/"), latest.filter((key) => key !== "main/fs-abc/current.json"));

      // An image whose manifest is not yet written, as a commit writes them, is kept within the grace.
      const committing = `main/fs-abc/layers/${"f".repeat(64)}/pages.img`;
      s3.objects.set(committing, Buffer.alloc(10));
      s3.writtenAt.set(committing, Date.now());
      yield* here.agent.collect(workspace);
      assert.ok(s3.objects.has(committing));
      s3.writtenAt.set(committing, longAgo);
      yield* here.agent.collect(workspace);
      assert.equal(s3.objects.has(committing), false);

      // A node discards the images its cache holds that are no longer kept, once no restore there may read them.
      assert.deepEqual(imagesOf(here, "fs-abc"), [digestOf(first), digestOf(second)].sort());
      assert.equal(yield* here.agent.discard(workspace, [digestOf(second)]), true);
      assert.deepEqual(imagesOf(here, "fs-abc"), [digestOf(second)]);
      assert.deepEqual(readdirSync(join(here.cacheDir, "main", "fs-abc", "stamps")), [`${digestOf(second)}.json`]);
    })
  ));

test("a copy gives a workspace another's snapshot, its images copied in the bucket, checked, then its manifest, then its commit", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const from = { environment: "main", workspace: "fs-abc" };
      const fork = { environment: "br-1", workspace: "fs-fork" };
      assert.equal(failure(yield* Effect.exit(here.agent.copy(from, fork))), "main/fs-abc has no snapshot");
      assert.deepEqual(keysOf(s3, "br-1/"), []);

      const source = yield* here.agent.checkpoint(request("fs-abc"));
      const [image] = source.layers;
      assert.ok(image);
      const asked = s3.requests.length;
      const copied = yield* here.agent.copy(from, fork);
      assert.deepEqual(copied, { ...source, environment: "br-1", workspace: "fs-fork" });
      const prefix = `br-1/fs-fork/layers/${image.digest}`;
      assert.deepEqual(s3.requests.slice(asked).filter((request) => !request.startsWith("GET")), [
        ...image.files.flatMap(({ path }) => [`PUT ${prefix}/${path} from main/fs-abc/layers/${image.digest}/${path}`, `HEAD ${prefix}/${path}`]),
        `PUT br-1/fs-fork/manifests/${source.snapshot}.json`,
        "PUT br-1/fs-fork/current.json",
      ]);
      assert.deepEqual(JSON.parse(s3.objects.get(`br-1/fs-fork/manifests/${source.snapshot}.json`)?.toString() ?? ""), copied);
      assert.deepEqual(yield* here.agent.current(fork), copied);
      assert.deepEqual(yield* here.agent.current(from), source);
      // Another node prepares it from the bucket, at the fork's own prefix, and fetches each file of it, what the source's is.
      const other = yield* node("node-2");
      const prepared = yield* preparing(other.agent, fork);
      assert.deepEqual(prepared, { manifest: copied, imagePath: join(other.cacheDir, "br-1", "fs-fork", source.snapshot), source: "bucket" });
      assert.equal(goferOptionsOf(prepared.imagePath).options["object_prefix"], `${prefix}/`);
      yield* fetched(other, copied);
      assert.deepEqual(filesOf(join(other.cacheDir, "br-1", "fs-fork", "layers", image.digest)), image.files);

      // A workspace's own snapshot is replaced, and what this node's cache held of it goes.
      const own = { environment: "main", workspace: "fs-own" };
      yield* here.agent.checkpoint(request("fs-own"));
      const newer = yield* here.agent.checkpoint(request("fs-abc", OTHER_CONTAINER));
      assert.equal((yield* here.agent.copy(from, own)).snapshot, newer.snapshot);
      assert.equal((yield* here.agent.current(own))?.snapshot, newer.snapshot);
      assert.equal(cachesAny(here, "fs-own"), false);

      // A workspace's snapshot is its own already.
      assert.deepEqual(yield* here.agent.copy(from, from), newer);

      // Copies each way between two workspaces, both waiting as a checkpoint of one runs,
      // hold them in turn, never one each.
      writeFileSync(join(here.releases.dirOf(RELEASE), "hang-checkpoint"), "");
      const runs = here.releases.calls(RELEASE).length;
      const checkpointing = yield* Effect.forkChild(here.agent.checkpoint(request("fs-abc")));
      while (here.releases.calls(RELEASE).length === runs) yield* Effect.sleep("20 millis");
      const there = yield* Effect.forkChild(Effect.exit(here.agent.copy(from, own)));
      const back = yield* Effect.forkChild(here.agent.copy(own, from));
      yield* Effect.sleep("100 millis");
      yield* Fiber.interrupt(checkpointing);
      rmSync(join(here.releases.dirOf(RELEASE), "hang-checkpoint"));
      // The checkpoint stopped kept the snapshot of fs-abc.
      const copiedThere = yield* Fiber.join(there).pipe(Effect.timeout("5 seconds"));
      assert.ok(Exit.isSuccess(copiedThere));
      assert.equal(copiedThere.value.snapshot, newer.snapshot);
      assert.equal((yield* Fiber.join(back).pipe(Effect.timeout("5 seconds"))).snapshot, newer.snapshot);
    })
  ));

test("a copy that fails as it writes leaves the workspace without a snapshot, rather than part of one or the one it had", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const from = { environment: "main", workspace: "fs-abc" };
      const own = { environment: "main", workspace: "fs-own" };
      const source = yield* here.agent.checkpoint(request("fs-abc"));
      const [image] = source.layers;
      assert.ok(image);

      // The commit fails, after the images were copied.
      yield* here.agent.checkpoint(request("fs-own"));
      s3.refuse = (method, key) => (method === "PUT" && key === "main/fs-own/current.json" ? 500 : null);
      assert.match(failure(yield* Effect.exit(here.agent.copy(from, own))), /^the bucket's upload of main\/fs-own\/current\.json failed: 500 InternalError/u);
      assert.deepEqual(keysOf(s3, "main/fs-own/"), []);
      assert.equal(cachesAny(here, "fs-own"), false);
      assert.equal(yield* here.agent.current(own), null);

      // A file's copy fails.
      s3.refuse = (method, key) => (method === "PUT" && key.endsWith("/pages_meta.img") ? 500 : null);
      assert.match(
        failure(yield* Effect.exit(here.agent.copy(from, own))),
        new RegExp(`^the bucket's copy of main/fs-abc/layers/${image.digest}/pages_meta\\.img to main/fs-own/layers/${image.digest}/pages_meta\\.img failed: 500`, "u"),
      );
      assert.deepEqual(keysOf(s3, "main/fs-own/"), []);

      // Forgetting fails too: the copy's failure is said, and the forgetting's logged.
      s3.refuse = (method, key) => (key.startsWith("main/fs-own/") && method !== "GET" ? 503 : null);
      assert.match(failure(yield* Effect.exit(here.agent.copy(from, own))), /^the bucket's copy of .* failed: 503/u);
      s3.refuse = () => null;
      // The source keeps its snapshot throughout.
      assert.deepEqual(yield* here.agent.current(from), source);
    })
  ));

test("the agent counts what it does, and tells, as metrics are exported, the releases it keeps and the snapshots its cache holds of each", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const older = "20260801.0-eaucoin.1";
      const here = yield* node("node-1", { releases: [RELEASE, older] });
      const counted = (name: string, effect: Effect.Effect<unknown, unknown>) => Effect.promise(() => added(name, () => Effect.runPromise(effect)));
      const both = Effect.all([here.agent.checkpoint(request("fs-abc")), here.agent.checkpoint(request("fs-other"))]);
      assert.deepEqual(yield* counted("alasio.node_agent.checkpoints", both), { "alasio.node_agent.checkpoint.outcome=taken": 2 });
      assert.deepEqual(yield* counted("alasio.node_agent.prepares", preparing(here.agent, { environment: "main", workspace: "fs-abc" })), {
        "alasio.node_agent.prepare.outcome=prepared,alasio.node_agent.prepare.source=cache": 1,
      });
      assert.deepEqual(yield* counted("alasio.node_agent.prepares", Effect.exit(here.agent.prepare({ environment: "main", workspace: "fs-none", manifest: { ...RELEASED_MANIFEST, workspace: "fs-none", release: "20260101.0-eaucoin.1" } }))), {
        "alasio.node_agent.prepare.outcome=Unrestorable": 1,
      });
      const releases = yield* Effect.promise(() => collected("alasio.node_agent.releases"));
      assert.deepEqual(releases, [{ attributes: "", value: 2 }]);
      const cached = yield* Effect.promise(() => collected("alasio.node_agent.cache.snapshots"));
      assert.deepEqual(cached.toSorted((a, b) => a.attributes.localeCompare(b.attributes)), [
        { attributes: `alasio.gvisor.release=${older}`, value: 0 },
        { attributes: `alasio.gvisor.release=${RELEASE}`, value: 2 },
      ]);
      // A checkpoint that fails is counted by what failed.
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"), "");
      assert.deepEqual(yield* counted("alasio.node_agent.checkpoints", Effect.exit(here.agent.checkpoint(request("fs-abc")))), { "alasio.node_agent.checkpoint.outcome=RunscError": 1 });
    })
  ));

test("checkpoints and prepares keep the node's cache within its budget, the least recently used workspace evicted", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      // Room for one workspace's snapshot, of about 6 KB with its stamps and manifest, and not two.
      const taker = yield* node("node-1", { budget: 9000 });
      yield* taker.agent.checkpoint(request("fs-abc"));
      yield* Effect.sleep("20 millis");
      yield* taker.agent.checkpoint(request("fs-other"));
      assert.deepEqual([cachesAny(taker, "fs-abc"), cachesAny(taker, "fs-other")], [false, true]);
      // Read from the bucket, as their images are fetched.
      const other = yield* node("node-2", { budget: 9000 });
      yield* fetched(other, (yield* preparing(other.agent, { environment: "main", workspace: "fs-other" })).manifest);
      yield* Effect.sleep("20 millis");
      yield* fetched(other, (yield* preparing(other.agent, { environment: "main", workspace: "fs-abc" })).manifest);
      yield* Effect.sync(() => cachesAny(other, "fs-other")).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (held) => !held }), Effect.timeout("5 seconds"));
      assert.deepEqual([cachesAny(other, "fs-abc"), cachesAny(other, "fs-other")], [true, false]);
    })
  ));

/** What spares no workspace, as the cache is told where nothing of the agent's runs. */
const sparesNone: Spared = () => false;

/** What spares the workspace `name`, as the cache is told where the agent writes to it. */
const spares = (name: string): Spared => ({ workspace }) => workspace === name;

test("a checkpoint's images, the one it stages and the parent it saves a delta of, are never evicted as another workspace's checkpoint makes room meanwhile", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      // Room for about one workspace's snapshot of 4 KB; each workspace's sandbox under a release of its own, so one's checkpoint can be held as the other's runs.
      const other = "20260921.0-eaucoin.4";
      const here = yield* node("node-1", { releases: [RELEASE, other], budget: 6000 });
      here.releases.runs(OTHER_CONTAINER, other, SESSIONS, POD);
      const workspace = { environment: "main", workspace: "fs-abc" };
      // fs-abc's sandbox restored from its snapshot, so its next is a delta of the image the cache holds.
      yield* here.agent.checkpoint(request("fs-abc"));
      const { manifest } = yield* preparing(here.agent, workspace);
      yield* here.agent.spend(workspace, manifest.snapshot);
      here.pod.containerIds = [CONTAINER];
      yield* here.agent.resume(resumeRequest(manifest.snapshot));
      const held = join(here.releases.dirOf(RELEASE), "hold-checkpoint");
      writeFileSync(held, "");
      const checkpoints = () => here.releases.calls(RELEASE).filter((args) => args.includes("checkpoint")).length;
      const before = checkpoints();
      const delta = yield* Effect.forkChild(here.agent.checkpoint(request("fs-abc")));
      yield* Effect.sync(checkpoints).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count > before }));
      // Meanwhile fs-other's checkpoint commits, the cache over its budget, and the agent's eviction runs.
      yield* Effect.sleep("20 millis");
      const taken = yield* here.agent.checkpoint(request("fs-other", OTHER_CONTAINER));
      assert.ok(cachesAny(here, "fs-abc"), "fs-abc was evicted as its checkpoint ran");
      rmSync(held);
      const saved = yield* Fiber.join(delta);
      // Neither lost what it wrote: fs-abc's is a delta of the image its sandbox was restored from.
      assert.deepEqual(saved.layers.slice(1), manifest.layers);
      assert.deepEqual(yield* here.agent.current(workspace), saved);
      assert.deepEqual(yield* here.agent.current({ environment: "main", workspace: "fs-other" }), taken);
    })
  ));

const S1 = "20261013T000000000Z-00000001";
const [D1, D2] = ["1".repeat(64), "2".repeat(64)];

/** Puts an image of 1000 bytes, `digest`, in the cache, of `workspace`, used `minutesAgo`. */
const cacheImage = (cache: SnapshotCache, workspace: string, digest: string, minutesAgo: number) =>
  Effect.gen(function*() {
    const directory = yield* cache.stage("main", workspace, S1);
    writeFileSync(join(directory, "pages.img"), Buffer.alloc(1000));
    yield* cache.commit("main", workspace, S1, digest);
    const at = (Date.now() - minutesAgo * 60_000) / 1000;
    utimesSync(cache.workspace("main", workspace), at, at);
  });

test("the node's cache keeps within its budget, evicting the least recently used workspace first, but none used within its grace", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  try {
    const names = (cached: readonly { readonly workspace: string }[]) => cached.map(({ workspace }) => workspace).sort();
    await Effect.runPromise(Effect.gen(function*() {
      const cache = makeSnapshotCache({ root, budget: 2500, graceMs: 5 * 60_000 });
      yield* cacheImage(cache, "fs-old", D1, 60);
      yield* cacheImage(cache, "fs-older", D1, 90);
      yield* cacheImage(cache, "fs-new", D1, 1);
      // An image being written counts for nothing, and is never evicted.
      mkdirSync(join(root, "main", "fs-new", "layers", `.${S1}`));
      writeFileSync(join(root, "main", "fs-new", "layers", `.${S1}`, "pages.img"), Buffer.alloc(5000));
      assert.equal((yield* cache.list).reduce((sum, { bytes }) => sum + bytes, 0), 3000);
      assert.deepEqual((yield* cache.list).map(({ images }) => images), [[D1], [D1], [D1]]);
      assert.deepEqual(names(yield* cache.evict(sparesNone)), ["fs-older"]);
      assert.deepEqual(names(yield* cache.list), ["fs-new", "fs-old"]);
      // Prepared just now, the older is kept, and the newer one goes.
      const prepared = yield* cache.prepare("main", "fs-old", S1, [D1]);
      assert.deepEqual(readdirSync(prepared).sort(), ["layers", "pages.img"]);
      const tighter = makeSnapshotCache({ root, budget: 500, graceMs: 5 * 60_000 });
      assert.deepEqual(names(yield* tighter.evict(sparesNone)), []);
      const longAgo = (Date.now() - 10 * 60_000) / 1000;
      utimesSync(cache.workspace("main", "fs-new"), longAgo, longAgo);
      assert.deepEqual(names(yield* tighter.evict(sparesNone)), ["fs-new"]);
      assert.deepEqual(names(yield* tighter.list), ["fs-old"]);
      // An image prepared is counted once, however many links it has.
      assert.equal((yield* tighter.list)[0]?.bytes, 1000);
      // Discarded, but what was used within its grace, which a restore may be reading.
      yield* cacheImage(tighter, "fs-old", D2, 0);
      assert.equal(yield* tighter.discard("main", "fs-old", [D2]), false);
      utimesSync(cache.workspace("main", "fs-old"), longAgo, longAgo);
      assert.equal(yield* tighter.discard("main", "fs-old", [D2]), true);
      assert.deepEqual((yield* tighter.list).map(({ images }) => images), [[D2]]);
      assert.equal(existsSync(prepared), false);
      // What a stopped agent left half written goes as the next starts: an image, and a stamp.
      mkdirSync(join(root, "main", "fs-old", "layers", `.${S1}`));
      mkdirSync(join(root, "main", "fs-old", "stamps"), { recursive: true });
      writeFileSync(join(root, "main", "fs-old", "stamps", `.${D2}.json`), "{");
      yield* tighter.clean;
      assert.equal(existsSync(join(root, "main", "fs-old", "layers", `.${S1}`)), false);
      assert.equal(existsSync(join(root, "main", "fs-old", "stamps", `.${D2}.json`)), false);
      // An image staged uses its workspace, which a checkpoint writing it does; one the cache is told to spare is kept, whenever it was used.
      const none = makeSnapshotCache({ root, budget: 0, graceMs: 5 * 60_000 });
      utimesSync(cache.workspace("main", "fs-old"), longAgo, longAgo);
      yield* none.stage("main", "fs-old", S1);
      assert.deepEqual(names(yield* none.evict(sparesNone)), []);
      utimesSync(cache.workspace("main", "fs-old"), longAgo, longAgo);
      assert.deepEqual(names(yield* none.evict(spares("fs-old"))), []);
      assert.deepEqual(names(yield* none.evict(sparesNone)), ["fs-old"]);
    }));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache clears a workspace whatever writes in it meanwhile, as a fetch of its images writes by its paths: that writes in a directory of it made anew, and what an agent that stopped as it cleared one left is removed by the next", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  // Another process writing in the workspace by its paths, as fast as it can, until told to stop: new files, in a directory it makes again where it is gone.
  const written = join(root, "main", "fs-abc", LAYERS_DIR, ".fetched");
  const writer = spawn(process.execPath, ["-e", `
    const { mkdirSync, writeFileSync } = require("node:fs");
    const { join } = require("node:path");
    for (let n = 0; ; n++) {
      try {
        mkdirSync(process.argv[1], { recursive: true });
        writeFileSync(join(process.argv[1], "file-" + n), "x");
      } catch {}
    }
  `, written], { stdio: "ignore" });
  try {
    await Effect.runPromise(Effect.gen(function*() {
      const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
      for (let round = 0; round < 50; round++) {
        yield* cacheImage(cache, "fs-abc", D1, 0);
        yield* cache.clear("main", "fs-abc");
        // Nothing of it kept but what the writer made since; nothing moved aside left.
        assert.equal(existsSync(join(root, "main", "fs-abc", LAYERS_DIR, D1)), false);
        assert.deepEqual(readdirSync(root).filter((name) => name.startsWith(".")), []);
      }
      // What an agent that stopped as it cleared a workspace left moved aside goes as the next starts, nothing writing then.
      writer.kill();
      yield* Effect.promise(() => new Promise((resolve) => writer.once("exit", resolve)));
      mkdirSync(join(root, ".removed-0123456789abcdef", "layers"), { recursive: true });
      yield* cache.clean;
      assert.deepEqual(readdirSync(root).filter((name) => name.startsWith(".")), []);
    }));
  } finally {
    if (writer.exitCode === null && writer.signalCode === null) {
      writer.kill();
      await new Promise((resolve) => writer.once("exit", resolve));
    }
    rmSync(root, { recursive: true, force: true });
  }
});

/** What `run` logs, as the agent's logger says it, each line's words, run to its end. */
const loggedBy = async (run: Effect.Effect<void, unknown>): Promise<string[]> => {
  const logged: string[] = [];
  await Effect.runPromise(run.pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))]))));
  return logged;
};

test("the node's cache clears a workspace once it has moved it aside, whatever of it cannot be removed then, which is said and left to the next agent's clean", { skip: process.getuid?.() === 0 && "root removes what no permission lets it" }, async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
    await Effect.runPromise(cacheImage(cache, "fs-abc", D1, 0));
    // A directory of it that holds a file its removal may not remove.
    const stuck = join(root, "main", "fs-abc", "stuck");
    mkdirSync(stuck);
    writeFileSync(join(stuck, "file"), "x");
    chmodSync(stuck, 0o500);
    const logged = await loggedBy(cache.clear("main", "fs-abc"));
    assert.equal(existsSync(join(root, "main", "fs-abc")), false);
    assert.ok(logged.some((line) => line.startsWith("the node's cache could not remove what it moved aside of main/fs-abc, which it removes as the next agent starts: ")), logged.join(" | "));
    const aside = readdirSync(root).filter((name) => name.startsWith(".removed-"));
    assert.equal(aside.length, 1);
    // Removable again, as a file system that refused it no more is: the next agent's clean removes it.
    chmodSync(join(root, aside[0]!, "stuck"), 0o700);
    await Effect.runPromise(cache.clean);
    assert.deepEqual(readdirSync(root).filter((name) => name.startsWith(".")), []);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache clears a workspace it cannot move aside where it is: whole, where its environment's directory is a mount of its own (EXDEV); all it holds, the directory kept, where it is a mount point itself (EBUSY)", async () => {
  for (const [code, kept] of [["EXDEV", false], ["EBUSY", true]] as const) {
    const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
    try {
      const cache = makeSnapshotCache({
        root,
        budget: 1024 ** 3,
        graceMs: 0,
        move: () => Promise.reject(Object.assign(new Error(`${code}: the directory cannot be moved`), { code })),
      });
      await Effect.runPromise(Effect.gen(function*() {
        yield* cacheImage(cache, "fs-abc", D1, 0);
        yield* cache.clear("main", "fs-abc");
      }));
      const directory = join(root, "main", "fs-abc");
      assert.deepEqual(existsSync(directory) ? readdirSync(directory) : null, kept ? [] : null, code);
      assert.deepEqual(readdirSync(root).filter((name) => name.startsWith(".")), [], code);
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  }
});

test("the node's cache stages pages metadata whatever removes the workspace's directory of them meanwhile while it holds nothing, as a prune of a discarded write does", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  const parents = join(root, "main", "fs-abc", "parents");
  // Another process removing it as soon as it holds nothing, again and again, a tenth of a millisecond apart, as a prune
  // does once: the window between its making and the staging's is hit, but not every time.
  const remover = spawn(process.execPath, ["-e", `
    const { rmdirSync } = require("node:fs");
    const pause = new Int32Array(new SharedArrayBuffer(4));
    for (;;) {
      try {
        rmdirSync(process.argv[1]);
      } catch {}
      Atomics.wait(pause, 0, 0, 0.1);
    }
  `, parents], { stdio: "ignore" });
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
    for (let round = 0; round < 200; round++) {
      const staged = await Effect.runPromise(cache.stageParent("main", "fs-abc", D1));
      assert.ok(existsSync(staged), staged);
      rmSync(staged, { recursive: true, force: true });
    }
  } finally {
    remover.kill();
    await new Promise((resolve) => remover.once("exit", resolve));
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache prunes a workspace's directories that hold nothing, and then the workspace's own, leaving those that hold something", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
    const workspace = join(root, "main", "fs-abc");
    await Effect.runPromise(Effect.gen(function*() {
      // Held: its image kept, its empty pages metadata's directory removed.
      yield* cacheImage(cache, "fs-abc", D1, 0);
      mkdirSync(join(workspace, "parents"));
      yield* cache.prune("main", "fs-abc");
      assert.deepEqual(readdirSync(workspace).sort(), [LAYERS_DIR]);
      // Holding nothing: gone whole, as is one gone already.
      yield* cache.clear("main", "fs-abc");
      for (const under of [LAYERS_DIR, "parents", "stamps"]) mkdirSync(join(workspace, under), { recursive: true });
      yield* cache.prune("main", "fs-abc");
      assert.equal(existsSync(workspace), false);
      yield* cache.prune("main", "fs-abc");
    }));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache, cleaning, says what of it it cannot list, and cleans the rest", { skip: process.getuid?.() === 0 && "root lists what no permission lets it" }, async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  const unlisted = join(root, "main", "fs-abc", "stamps");
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
    await Effect.runPromise(cacheImage(cache, "fs-abc", D1, 0));
    mkdirSync(unlisted);
    // Of another workspace, half written, which is removed.
    mkdirSync(join(root, "main", "fs-other", LAYERS_DIR, `.${S1}`), { recursive: true });
    chmodSync(unlisted, 0o300);
    const logged = await loggedBy(cache.clean);
    assert.ok(logged.some((line) => line.startsWith(`the node's cache could not list ${unlisted} to remove what was left half written or half removed in it: `)), logged.join(" | "));
    assert.deepEqual(readdirSync(join(root, "main", "fs-other", LAYERS_DIR)), []);
    // A cache not made yet is cleaned of nothing, saying nothing.
    assert.deepEqual(await loggedBy(makeSnapshotCache({ root: join(root, "none"), budget: 1024 ** 3, graceMs: 0 }).clean), []);
  } finally {
    if (existsSync(unlisted)) chmodSync(unlisted, 0o700);
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache keeps an image's pages metadata apart from its images, as no image of it: staged by each writer apart, only while it does not hold the image whole, removed as it commits the image, discarded but where kept, and one half written, or one left beside the whole image, removed by the next agent", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-cache-"));
  try {
    await Effect.runPromise(Effect.gen(function*() {
      const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
      const keep = (digest: string) =>
        Effect.gen(function*() {
          const staged = yield* cache.stageParent("main", "fs-abc", digest);
          writeFileSync(join(staged, "pages_meta.img"), digest);
          yield* cache.keepParent("main", "fs-abc", digest, staged);
        });
      // Two writers at once each stage apart, neither touching the other's; the last kept is kept.
      const [first, second] = [yield* cache.stageParent("main", "fs-abc", D1), yield* cache.stageParent("main", "fs-abc", D1)];
      assert.notEqual(first, second);
      writeFileSync(join(first, "pages_meta.img"), "first");
      writeFileSync(join(second, "pages_meta.img"), "second");
      yield* cache.keepParent("main", "fs-abc", D1, second);
      assert.equal(readFileSync(join(first, "pages_meta.img"), "utf8"), "first");
      yield* cache.keepParent("main", "fs-abc", D1, first);
      assert.equal(readFileSync(join(root, "main", "fs-abc", "parents", D1, "pages_meta.img"), "utf8"), "first");
      yield* keep(D1);
      const kept = yield* cache.parent("main", "fs-abc", D1);
      assert.equal(kept, join(root, "main", "fs-abc", "parents", D1));
      assert.deepEqual(readdirSync(kept ?? ""), ["pages_meta.img"]);
      assert.equal(yield* cache.holds("main", "fs-abc", D1), false);
      assert.deepEqual((yield* cache.list).map(({ images }) => images), [[]]);
      // Committed whole, its pages metadata kept apart goes; and none is kept of an image held whole.
      yield* cacheImage(cache, "fs-abc", D1, 0);
      assert.equal(yield* cache.parent("main", "fs-abc", D1), null);
      yield* keep(D1);
      assert.equal(yield* cache.parent("main", "fs-abc", D1), null);
      // Discarded but where kept.
      yield* keep(D2);
      assert.equal(yield* cache.discard("main", "fs-abc", [D1]), true);
      assert.equal(yield* cache.parent("main", "fs-abc", D2), null);
      yield* keep(D2);
      assert.equal(yield* cache.discard("main", "fs-abc", [D2]), true);
      assert.notEqual(yield* cache.parent("main", "fs-abc", D2), null);
      // One half written, as a stopped agent left it, removed as the next starts; and one left beside the whole image it is of,
      // as an agent that stopped between the image's commit and its removal left it.
      yield* cache.stageParent("main", "fs-abc", D1);
      yield* cacheImage(cache, "fs-abc", D1, 0);
      mkdirSync(join(root, "main", "fs-abc", "parents", D1));
      writeFileSync(join(root, "main", "fs-abc", "parents", D1, "pages_meta.img"), D1);
      yield* cache.clean;
      assert.deepEqual(readdirSync(join(root, "main", "fs-abc", "parents")), [D2]);
    }));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache lists what it holds as the agent moves and removes it meanwhile, which counts for nothing", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-cache-churn-"));
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 4, graceMs: 0 });
    const workspace = join(root, "main", "fs-abc");
    const image = (index: number) => join(workspace, "layers", sha256(Buffer.from(String(index))));
    const write = (index: number) => {
      mkdirSync(image(index), { recursive: true });
      writeFileSync(join(image(index), "pages.img"), "pages");
    };
    for (let index = 0; index < 64; index += 1) write(index);
    // Each image removed and written again, and now and then the workspace whole, as the agent does while it lists.
    let churning = true;
    const churn = (async () => {
      for (let round = 0; churning; round += 1) {
        for (let index = 0; index < 64; index += 1) {
          const whole = index % 16 === 0;
          rmSync(whole ? workspace : image(index), { recursive: true, force: true });
          // The workspace gone a while, as an eviction leaves it.
          if (whole) await new Promise((resolve) => setImmediate(resolve));
          write(index);
          await new Promise((resolve) => setImmediate(resolve));
        }
      }
    })();
    try {
      for (let listing = 0; listing < 200; listing += 1) {
        for (const { images, bytes } of await Effect.runPromise(cache.list)) assert.ok(images.length <= 64 && bytes <= 64 * 5, `${bytes} bytes of ${images.length} images`);
      }
    } finally {
      churning = false;
      await churn;
    }
    // At rest, each image written again, it holds each, and its bytes.
    for (let index = 0; index < 64; index += 1) write(index);
    assert.deepEqual((await Effect.runPromise(cache.list)).map(({ images, bytes }) => [images.length, bytes]), [[64, 64 * 5]]);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the copy of a restore's options runsc inspects the snapshot by outlives its workspace's clear and eviction while runsc reads it, removed once it has, and by the next agent where one was left", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-cache-inspect-"));
  try {
    const cache = makeSnapshotCache({ root, budget: 0, graceMs: 0 });
    const scope = Effect.runSync(Scope.make());
    const copy = await Effect.runPromise(cache.remoteCopy("main", "fs-abc", "20261021T000000000Z-0123abcd", "s3_opts.json", "{}").pipe(Scope.provide(scope)));
    // As a restore abandoned, or another prepare's, clears the workspace, and a budget spent evicts it.
    await Effect.runPromise(cache.prepareRemote("main", "fs-abc", "20261021T000000000Z-0123abcd", "s3_opts.json", "{}"));
    await Effect.runPromise(cache.clear("main", "fs-abc"));
    await Effect.runPromise(cache.room(0, () => false));
    assert.equal(readFileSync(join(copy, "s3_opts.json"), "utf8"), "{}");
    await Effect.runPromise(Scope.close(scope, Exit.void));
    assert.ok(!existsSync(copy));
    // One a stopped agent left: removed as the next starts.
    const left = join(dirname(copy), "main.fs-abc.left");
    mkdirSync(left);
    writeFileSync(join(left, "s3_opts.json"), "{}");
    await Effect.runPromise(cache.clean);
    assert.ok(!existsSync(left));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("a checkpoint makes room for as much as its pod may hold in memory, as its containers' limits say", () => {
  const limits = (...memory: (string | undefined)[]) => ({ spec: { containers: memory.map((each) => ({ resources: each === undefined ? {} : { limits: { memory: each } } })) } });
  assert.equal(memoryLimitOf(limits("3Gi")), 3 * 1024 ** 3);
  assert.equal(memoryLimitOf(limits("512Mi", "1.5G", undefined)), 512 * 1024 ** 2 + 1.5e9);
  assert.equal(memoryLimitOf(limits("1000", "lots")), 1000);
  assert.equal(memoryLimitOf({}), 0);
});

test("the node's cache makes room on its disk for what it writes, its reserve kept free, evicting as it would over its budget, or refuses", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-room-"));
  try {
    // A disk of the reserve and 3500 bytes, less what the cache holds, in files of 1000 bytes.
    const held = () => readdirSync(root, { recursive: true, withFileTypes: true }).filter((entry) => entry.isFile()).length * 1000;
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 5 * 60_000, free: () => Promise.resolve(RESERVE_BYTES + 3500 - held()) });
    const names = (cached: readonly { readonly workspace: string }[]) => cached.map(({ workspace }) => workspace).sort();
    await Effect.runPromise(Effect.gen(function*() {
      yield* cacheImage(cache, "fs-a", D1, 60);
      yield* cacheImage(cache, "fs-b", D1, 90);
      yield* cacheImage(cache, "fs-c", D1, 1);
      // 500 bytes free besides the reserve: room for 400 as it is; for 1200, the least recently used goes, but not one used within the grace.
      assert.deepEqual(names(yield* cache.room(400, spares("fs-d"))), []);
      assert.deepEqual(names(yield* cache.room(1200, spares("fs-d"))), ["fs-b"]);
      // Nor one of the workspace written to.
      const refused = yield* Effect.flip(cache.room(2000, spares("fs-a")));
      assert.equal(refused.message, `the node's snapshot cache failed: its disk has ${RESERVE_BYTES + 1500} bytes free, and 2000 more would leave less than the ${RESERVE_BYTES} it keeps free`);
      assert.deepEqual(names(yield* cache.list), ["fs-a", "fs-c"]);
      assert.deepEqual(names(yield* cache.room(2000, spares("fs-d"))), ["fs-a"]);
    }));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache stamps an image whose pages file holds only the pages one image refers to as such, and one stamped without it is a whole copy; a commit that keeps the image already held says it moved none in", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-pages-stamp-"));
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
    await Effect.runPromise(Effect.gen(function*() {
      const directory = yield* cache.stage("main", "fs-a", S1);
      writeFileSync(join(directory, "pages.img"), Buffer.alloc(1000));
      assert.equal(yield* cache.commit("main", "fs-a", S1, D1), true);
      const files = [{ path: "pages.img", bytes: 1000, sha256: "0".repeat(64) }];
      yield* cache.stamp("main", "fs-a", D1, files);
      assert.deepEqual(yield* cache.stamped("main", "fs-a", D1), { files, pagesFor: null });
      yield* cache.stamp("main", "fs-a", D1, files, D2);
      assert.deepEqual(yield* cache.stamped("main", "fs-a", D1), { files, pagesFor: D2 });
      // Staged again, of the same digest: the one held kept.
      writeFileSync(join(yield* cache.stage("main", "fs-a", S1), "pages.img"), Buffer.alloc(1000, 1));
      assert.equal(yield* cache.commit("main", "fs-a", S1, D1), false);
      const staged = yield* cache.stagePages("main", "fs-a", S1, "0123456789abcdef", D1, 1000, true);
      assert.equal(yield* cache.commitPages(staged), false);
      assert.deepEqual(readFileSync(join(cache.image("main", "fs-a", D1), "pages.img")), Buffer.alloc(1000));
    }));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the node's cache stages a restore's pages file sparse, linked where its gofer writes it, reads the gofer's marks only of that file, removes its link only where it is its own, and removes all it staged as it starts again", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-pages-stage-"));
  try {
    const cache = makeSnapshotCache({ root, budget: 1024 ** 3, graceMs: 0 });
    await Effect.runPromise(Effect.gen(function*() {
      yield* cache.prepareRemote("main", "fs-a", S1, "s3_opts.json", "{}");
      const top = yield* cache.stagePages("main", "fs-a", S1, "0123456789abcdef", D1, 3 * PAGE, true);
      const layer = yield* cache.stagePages("main", "fs-a", S1, "0123456789abcdef", D2, PAGE, false);
      assert.deepEqual([top.link, layer.link], [join(root, "main", "fs-a", S1, "pages-cache", "pages.img"), join(root, "main", "fs-a", S1, "pages-cache", "layers", D2, "pages.img")]);
      assert.deepEqual([statSync(top.link).size, statSync(top.link).blocks, statSync(top.link).ino], [3 * PAGE, 0, statSync(join(top.directory, "pages.img")).ino]);
      assert.equal(yield* cache.pagesMarks(top), null);
      writtenByGofer(top.link, Buffer.alloc(3 * PAGE, 1), D1, { complete: false });
      assert.deepEqual(yield* cache.pagesMarks(top), { version: 1, complete: false, pages: 3, digest: D1 });
      // Another file in its place, as another restore's: its marks are none of this one's, and its link is left.
      rmSync(layer.link);
      writtenByGofer(layer.link, Buffer.alloc(PAGE), D1);
      assert.equal(yield* cache.pagesMarks(layer), null);
      yield* cache.unstagePages(layer);
      assert.ok(existsSync(layer.link) && !existsSync(layer.directory));
      // Started again: what it staged removed, both names.
      yield* cache.clean;
      assert.ok(!existsSync(top.directory) && !existsSync(join(root, "main", "fs-a", S1, "pages-cache")));
      assert.ok(existsSync(join(root, "main", "fs-a", S1, "s3_opts.json")));
    }));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("a pod's address has kube-router's rules once a jump of what it sends, commented as the pod's, reaches a chain running it through a policy and rejecting the rest", () => {
  const address = { namespace: SESSIONS, pod: POD, ip: POD_IP, policies: SESSION_POLICIES };
  const gap = (table: string, of = address) => egressGap(table, of);
  const noJump = `KUBE-ROUTER-FORWARD has no jump of what it sends to the chain of ${SESSIONS}/${POD}`;
  const programmed = filterTable([clusterDns("10.42.0.3"), sessionPod("fs-other", "10.42.0.9"), sessionPod(POD, POD_IP)]);
  assert.equal(gap(programmed), null);
  // Matched by what the rules say, whatever a sync named the chains.
  assert.equal(gap(filterTable([sessionPod(POD, POD_IP)], { sync: "1791844099000000000" })), null);

  // Before a sync wrote them, or another pod's at the address, as a pod that had it before.
  assert.equal(gap(filterTable([clusterDns("10.42.0.3"), sessionPod("fs-other", "10.42.0.9")])), noJump);
  assert.equal(gap(filterTable([sessionPod("fs-old999", POD_IP)])), noJump);
  assert.equal(gap(filterTable([sessionPod("fs-abc1234", POD_IP)])), noJump);
  assert.equal(gap(filterTable([sessionPod(POD, POD_IP, "alasio-sessions-br-1")])), noJump);
  assert.equal(gap(programmed, { ...address, ip: "10.42.0.1" }), noJump);

  // A chain that runs what the pod sends through no policy of its own lets it all through.
  const chain = /KUBE-POD-FW-[A-Z2-7]{16}/u;
  const unselected = gap(filterTable([{ namespace: SESSIONS, pod: POD, ip: POD_IP, policies: [] }]), { ...address, policies: [] });
  assert.match(unselected ?? "", new RegExp(`^the chain of ${SESSIONS}/${POD}, ${chain.source}, runs what it sends through no network policy$`, "u"));
  const ingressOnly = { ...address, policies: ["bayma-from-alasio"] };
  assert.match(gap(filterTable([{ namespace: SESSIONS, pod: POD, ip: POD_IP, policies: [{ name: "bayma-from-alasio", type: "ingress" }] }]), ingressOnly) ?? "", /runs what it sends through no network policy$/u);
  assert.equal(gap(filterTable([{ namespace: SESSIONS, pod: POD, ip: POD_IP, policies: [{ name: "telemetry-to-alasio", type: "egress" }] }]), { ...address, policies: ["telemetry-to-alasio"] }), null);

  // The rules of a pod of its name before it, at its address, run through the policies that selected that one: until a sync, none of this one's.
  const before = filterTable([{ ...sessionPod(POD, POD_IP), policies: [...sessionPod(POD, POD_IP).policies, { name: "internet-from-full", type: "egress" }] }]);
  assert.match(
    gap(before) ?? "",
    new RegExp(`^the chain of ${SESSIONS}/${POD}, ${chain.source}, runs it through the network policies bayma-from-alasio, default-deny, internet-from-full, telemetry-to-alasio, not bayma-from-alasio, default-deny, telemetry-to-alasio, as a pod of its name before it was$`, "u"),
  );
  assert.match(gap(programmed, { ...address, policies: [...SESSION_POLICIES, "internet-from-full"] }) ?? "", /, as a pod of its name before it was$/u);

  // A jump commented as a policy's, to a chain that is none.
  const unpoliced = programmed.replace(/(nw policy [a-z-]+" -j )KUBE-NWPLCY-[A-Z2-7]{16}/gu, (_jump, kept: string) => `${kept}ACCEPT`);
  assert.match(gap(unpoliced) ?? "", /runs what it sends through no network policy$/u);

  // One that does not reject what no policy let through: without the rule, or with another.
  const rejection = `--comment "rule to REJECT traffic destined for POD name:${POD} namespace: ${SESSIONS}" -m mark ! --mark 0x10000/0x10000 -j REJECT`;
  const rejecting = (instead: string | null) =>
    gap(programmed.split("\n").flatMap((line) => (line.includes(rejection) ? (instead === null ? [] : [line.replace(rejection, instead)]) : [line])).join("\n"));
  const unrejected = /, does not reject what its network policies do not let through$/u;
  assert.match(rejecting(null) ?? "", unrejected);
  assert.match(rejecting(rejection.replace(" ! --mark", " --mark")) ?? "", unrejected);
  assert.match(rejecting(rejection.replace("0x10000/0x10000", "0x20000/0x20000")) ?? "", unrejected);
  assert.match(rejecting(rejection.replace("namespace: alasio-sessions", "namespace: alasio")) ?? "", unrejected);
  assert.equal(rejecting(rejection), null);

  // An IPv6 address, in its family's table, as a /128.
  const v6 = filterTable([sessionPod(POD, POD_IPV6)], { family: 6 });
  assert.match(v6, /-A KUBE-ROUTER-FORWARD -s fd00:42::f\/128 -m comment --comment "rule to jump traffic from POD name:fs-abc123 namespace: alasio-sessions to chain KUBE-POD-FW-/u);
  assert.equal(gap(v6, { ...address, ip: POD_IPV6 }), null);
  assert.equal(gap(programmed, { ...address, ip: POD_IPV6 }), noJump);
});

const FORWARD = "KUBE-ROUTER-FORWARD";
/** The command that lists `chain` of the filter table of `family` on a node. */
const listing = (family: 4 | 6, chain: string) => [family === 6 ? "ip6tables" : "iptables", "-t", "filter", "-S", chain];
/** The chain of POD's of the filter table `table`, as its jump of what POD sends names it. */
const podChainOf = (table: string): string => new RegExp(`rule to jump traffic from POD name:${POD} namespace: ${SESSIONS} to chain (KUBE-POD-FW-[A-Z2-7]{16})`, "u").exec(table)?.[1] ?? "";

test("a pod's rules read from KUBE-ROUTER-FORWARD and its own chain alone are found in force, or not, as the whole filter table finds them", () => {
  const address = { namespace: SESSIONS, pod: POD, ip: POD_IP, policies: SESSION_POLICIES };
  const programmed = filterTable([clusterDns("10.42.0.3"), sessionPod("fs-other", "10.42.0.9"), sessionPod(POD, POD_IP)]);
  const rejection = `--comment "rule to REJECT traffic destined for POD name:${POD} namespace: ${SESSIONS}" -m mark ! --mark 0x10000/0x10000 -j REJECT`;
  const withRejection = (instead: string | null) => programmed.split("\n").flatMap((line) => (line.includes(rejection) ? (instead === null ? [] : [line.replace(rejection, instead)]) : [line])).join("\n");
  // Every table and address the whole table's check is proven on (egressGap's test, above).
  const cases: [string, PodAddress, 4 | 6][] = [
    [programmed, address, 4],
    [filterTable([sessionPod(POD, POD_IP)], { sync: "1791844099000000000" }), address, 4],
    [filterTable([clusterDns("10.42.0.3"), sessionPod("fs-other", "10.42.0.9")]), address, 4],
    [filterTable([sessionPod("fs-old999", POD_IP)]), address, 4],
    [filterTable([sessionPod("fs-abc1234", POD_IP)]), address, 4],
    [filterTable([sessionPod(POD, POD_IP, "alasio-sessions-br-1")]), address, 4],
    [programmed, { ...address, ip: "10.42.0.1" }, 4],
    [filterTable([{ namespace: SESSIONS, pod: POD, ip: POD_IP, policies: [] }]), { ...address, policies: [] }, 4],
    [filterTable([{ namespace: SESSIONS, pod: POD, ip: POD_IP, policies: [{ name: "bayma-from-alasio", type: "ingress" }] }]), { ...address, policies: ["bayma-from-alasio"] }, 4],
    [filterTable([{ namespace: SESSIONS, pod: POD, ip: POD_IP, policies: [{ name: "telemetry-to-alasio", type: "egress" }] }]), { ...address, policies: ["telemetry-to-alasio"] }, 4],
    [filterTable([{ ...sessionPod(POD, POD_IP), policies: [...sessionPod(POD, POD_IP).policies, { name: "internet-from-full", type: "egress" }] }]), address, 4],
    [programmed, { ...address, policies: [...SESSION_POLICIES, "internet-from-full"] }, 4],
    [programmed.replace(/(nw policy [a-z-]+" -j )KUBE-NWPLCY-[A-Z2-7]{16}/gu, (_jump, kept: string) => `${kept}ACCEPT`), address, 4],
    [withRejection(null), address, 4],
    [withRejection(rejection.replace(" ! --mark", " --mark")), address, 4],
    [withRejection(rejection.replace("0x10000/0x10000", "0x20000/0x20000")), address, 4],
    [withRejection(rejection.replace("namespace: alasio-sessions", "namespace: alasio")), address, 4],
    [filterTable([sessionPod(POD, POD_IPV6)], { family: 6 }), { ...address, ip: POD_IPV6 }, 6],
    [programmed, { ...address, ip: POD_IPV6 }, 6],
  ];
  const listedGap = (table: string, of: PodAddress, family: 4 | 6) =>
    Effect.runSync(listedEgressGap((chain) => {
      const { exitCode, stdout, stderr } = listChain(table, chain, family);
      return Effect.succeed(exitCode === 0 ? { rules: stdout } : { unlisted: stderr.trim() });
    }, of));
  for (const [table, of, family] of cases) assert.equal(listedGap(table, of, family), egressGap(table, of), `${of.ip} as ${of.policies.join(", ")}`);

  // Before kube-router made its chains, none of the rules is there: neither in force, KUBE-ROUTER-FORWARD not listed.
  const unmade = programmed.split("\n").filter((line) => !/^(:|-A )KUBE-ROUTER-FORWARD /u.test(line)).join("\n");
  assert.notEqual(egressGap(unmade, address), null);
  assert.equal(listedGap(unmade, address, 4), "KUBE-ROUTER-FORWARD could not be listed: iptables: Incompatible with this kernel.");
  // A sync between the two lists, which named the pod's chain anew: the chain the first found is gone, not in force until a look finds both of one sync.
  const resynced = filterTable([sessionPod(POD, POD_IP)], { sync: "1791844099000000000" });
  const across = Effect.runSync(listedEgressGap((chain) => {
    const { exitCode, stdout, stderr } = listChain(chain === FORWARD ? programmed : resynced, chain);
    return Effect.succeed(exitCode === 0 ? { rules: stdout } : { unlisted: stderr.trim() });
  }, address));
  assert.equal(across, `the chain of ${SESSIONS}/${POD}, ${podChainOf(programmed)}, could not be listed: iptables: Incompatible with this kernel.`);
});

test("a resume waits for the pod's rules on every address, forgets the connections tracked from them, then resumes each container", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const snapshot = released(s3);
      const { host } = here;
      const programmed = host.ipv4;
      host.ipv4 = filterTable([clusterDns("10.42.0.3"), sessionPod("fs-old999", POD_IP)]);
      here.pod.podIPs = [POD_IP, POD_IPV6];
      const resuming = yield* Effect.forkChild(here.agent.resume(resumeRequest(snapshot)));
      yield* TestClock.adjust("1 second");
      // Looked for every 10 ms, its sandbox untouched meanwhile: KUBE-ROUTER-FORWARD of each family, which has no jump of its IPv4 address's yet.
      assert.equal(resuming.pollUnsafe(), undefined);
      assert.deepEqual(host.ran.slice(0, 3), [listing(4, FORWARD), listing(6, FORWARD), listing(6, podChainOf(host.ipv6))]);
      assert.equal(host.ran.length, 303);
      assert.deepEqual(here.releases.calls(RELEASE), []);

      // Found by the look 10 ms after its rules were written.
      host.ipv4 = programmed;
      host.answer = (command) => (command[0] === "conntrack" && command.includes(POD_IPV6) ? { exitCode: 0, stdout: "", stderr: "conntrack v1.4.8 (conntrack-tools): 2 flow entries have been deleted.\n" } : null);
      yield* TestClock.adjust("10 millis");
      yield* Fiber.join(resuming);
      assert.deepEqual(host.ran.slice(303), [
        listing(4, FORWARD),
        listing(4, podChainOf(programmed)),
        listing(6, FORWARD),
        listing(6, podChainOf(host.ipv6)),
        ["conntrack", "-D", "-s", POD_IP],
        ["conntrack", "-D", "-s", POD_IPV6, "-f", "ipv6"],
      ]);
      assert.deepEqual(here.releases.calls(RELEASE), [
        [`--root=${RUNSC_ROOT}`, "--systemd-cgroup=true", "resume", CONTAINER],
        [`--root=${RUNSC_ROOT}`, "--systemd-cgroup=true", "resume", OTHER_CONTAINER],
      ]);
    }).pipe(Effect.provide(TestClock.layer()))
  ));

test("a resume whose look finds the node's iptables lock held, as legacy iptables exits 4 while kube-router syncs, looks again at the next look, and resumes once one lists the pod's rules", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const snapshot = released(s3);
      const { host } = here;
      let held = 1;
      host.answer = ([program]) => (program === "iptables" && held-- > 0 ? { exitCode: 4, stdout: "", stderr: "Another app is currently holding the xtables lock. Perhaps you want to use the -w option?\n" } : null);
      const resuming = yield* Effect.forkChild(here.agent.resume(resumeRequest(snapshot)));
      yield* TestClock.adjust("10 millis");
      yield* Fiber.join(resuming);
      assert.deepEqual(host.ran.filter(([program]) => program === "iptables"), [listing(4, FORWARD), listing(4, FORWARD), listing(4, podChainOf(host.ipv4))]);
      assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.slice(-2)), [["resume", CONTAINER], ["resume", OTHER_CONTAINER]]);
    }).pipe(Effect.provide(TestClock.layer()))
  ));

test("the agent's API answers a resume whose pod does not run within RESTORE_RUNNING_WAIT_MS as its wait ends, as it can interrupt its look at the pod; and its stop interrupts one under way at once", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const changes = yield* Queue.unbounded<V1Pod | null>();
      const here = yield* node("node-1", { pods: () => Stream.fromQueue(changes) });
      const snapshot = released(s3);
      const pod = { podIPs: [POD_IP], containerIds: [CONTAINER, OTHER_CONTAINER] };
      // Made, its containers never running.
      yield* Queue.offer(changes, restoredPod(pod, false));
      const serving = yield* Scope.make();
      const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: unusedWorkspaces }).pipe(Scope.provide(serving));
      const resume = () =>
        fetch(`http://127.0.0.1:${port}/resume`, {
          method: "POST",
          headers: { authorization: "Bearer the token", "content-type": "application/json" },
          body: JSON.stringify(resumeRequest(snapshot)),
        }).then(async (response) => ({ status: response.status, body: (await response.json()) as { readonly error: string } }));
      /** What `answered` resolves to within 5 s of real time, or null. */
      const within = <A>(answered: Promise<A>) => Effect.promise(() => Promise.race([answered, new Promise<null>((resolve) => setTimeout(() => resolve(null), 5_000))]));
      const answered = resume();
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 300)));
      yield* TestClock.adjust(RESTORE_RUNNING_WAIT_MS);
      const refused = yield* within(answered);
      assert.equal(refused?.status, 504);
      assert.match(refused?.body.error ?? "", /does not run its containers, so its sandbox is left paused: it did not within 180 s/u);
      assert.deepEqual(here.releases.calls(RELEASE), []);

      // One under way as the API stops: interrupted, and the stop waits on it no longer.
      const pending = resume().catch(() => null);
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 300)));
      const stopped = yield* Effect.forkChild(Scope.close(serving, Exit.void));
      assert.notEqual(yield* within(new Promise((resolve) => stopped.addObserver(resolve))), null, "the API did not stop at once");
      yield* Effect.promise(() => pending);
    }).pipe(Effect.provide(TestClock.layer()))
  ));

test("a resume waits for its pod to run its containers with its addresses, as the API server says it, and is answered once the pod accepts connections on its bayma's port from the node, as kubelet's readiness probe would find it; one whose pod goes, or that does not accept, is refused, saying why", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const changes = yield* Queue.unbounded<V1Pod | null>();
      const here = yield* node("node-1", { pods: () => Stream.fromQueue(changes) });
      const snapshot = released(s3);
      const pod = { podIPs: [POD_IP], containerIds: [CONTAINER, OTHER_CONTAINER] };
      const resuming = yield* Effect.forkChild(here.agent.resume(resumeRequest(snapshot)));
      // Made, its containers not running yet: nothing looked at, nor resumed.
      yield* Queue.offer(changes, restoredPod(pod, false));
      yield* Effect.sleep("200 millis");
      assert.equal(resuming.pollUnsafe(), undefined);
      assert.deepEqual([here.host.ran, here.host.connected, here.releases.calls(RELEASE)], [[], [], []]);
      // Running, with its address: its rules looked for, then its containers resumed, then connected to on its port, from the node.
      yield* Queue.offer(changes, restoredPod(pod));
      yield* Fiber.join(resuming);
      assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.slice(-2)), [["resume", CONTAINER], ["resume", OTHER_CONTAINER]]);
      assert.deepEqual(here.host.connected.map((command) => command.slice(0, 4)), [["timeout", "10", "bash", "-c"]]);
      assert.match(here.host.connected[0]?.[4] ?? "", new RegExp(`^until timeout 1 bash -c 'exec 3<>/dev/tcp/${POD_IP}/${BAYMA_PORT}'`, "u"));

      // One that does not accept once resumed: refused, its sandbox running.
      here.host.accepts = false;
      yield* Queue.offer(changes, restoredPod(pod));
      assert.equal(
        failure(yield* Effect.exit(here.agent.resume(resumeRequest(snapshot)))),
        `${SESSIONS}/${POD} did not accept connections on ${POD_IP}:${BAYMA_PORT} within 10 s of its resume, as kubelet's readiness probe would find it: no try connected, the last ended 1`,
      );
      assert.equal(here.releases.calls(RELEASE).filter((args) => args.includes("resume")).length, 4);

      // One whose pod goes before it runs: its sandbox left paused.
      yield* Queue.offer(changes, restoredPod(pod, false));
      yield* Queue.offer(changes, null);
      assert.equal(failure(yield* Effect.exit(here.agent.resume(resumeRequest(snapshot)))), `${SESSIONS}/${POD} does not run its containers, so its sandbox is left paused: it is gone`);
      assert.equal(here.releases.calls(RELEASE).filter((args) => args.includes("resume")).length, 4);
    })
  ));

test("a resume looks for its pod's rules from as the API server says its addresses, beside its wait for its containers to run, and goes on once the later of the two is done; again for other addresses once it runs; and gives up the look where its pod goes", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const changes = yield* Queue.unbounded<V1Pod | null>();
      const here = yield* node("node-1", { pods: () => Stream.fromQueue(changes) });
      const snapshot = released(s3);
      const { host } = here;
      const programmed = host.ipv4;
      const listings = () => host.ran.filter(([program]) => program === "iptables" || program === "ip6tables");
      const pod = { podIPs: [POD_IP], containerIds: [CONTAINER, OTHER_CONTAINER] };
      host.ipv4 = filterTable([clusterDns("10.42.0.3"), sessionPod("fs-old999", POD_IP)]);
      const resuming = yield* Effect.forkChild(here.agent.resume(resumeRequest(snapshot)));
      // Of its address, its containers starting: its rules looked for already, not yet in force.
      yield* Queue.offer(changes, restoredPod(pod, false, true));
      yield* TestClock.adjust("300 millis");
      assert.equal(resuming.pollUnsafe(), undefined);
      assert.deepEqual(listings()[0], listing(4, FORWARD));
      assert.deepEqual(here.releases.calls(RELEASE), []);
      // In force 350 ms in, then looked for no more; its containers running 600 ms in: resumed then, with no wait after.
      host.ipv4 = programmed;
      yield* TestClock.adjust("50 millis");
      const looked = listings().length;
      yield* TestClock.adjust("250 millis");
      assert.equal(listings().length, looked);
      assert.equal(resuming.pollUnsafe(), undefined);
      yield* Queue.offer(changes, restoredPod(pod));
      yield* Fiber.join(resuming);
      assert.equal(listings().length, looked);
      assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.slice(-2)), [["resume", CONTAINER], ["resume", OTHER_CONTAINER]]);

      // Running at another address than the one it was first said of: that one's rules looked for too, before its resume.
      host.ran.length = 0;
      const resumingAgain = yield* Effect.forkChild(here.agent.resume(resumeRequest(snapshot)));
      yield* Queue.offer(changes, restoredPod(pod, false, true));
      yield* TestClock.adjust("50 millis");
      yield* Queue.offer(changes, restoredPod({ ...pod, podIPs: [POD_IPV6] }));
      yield* TestClock.adjust("50 millis");
      yield* Fiber.join(resumingAgain);
      assert.deepEqual(listings().map(([program]) => program), ["iptables", "iptables", "ip6tables", "ip6tables"]);
      assert.deepEqual(host.ran.filter(([program]) => program === "conntrack"), [["conntrack", "-D", "-s", POD_IPV6, "-f", "ipv6"]]);

      // One whose pod goes as its rules are looked for: refused, and looked for no more, its sandbox left paused.
      host.ipv4 = filterTable([clusterDns("10.42.0.3"), sessionPod("fs-old999", POD_IP)]);
      host.ran.length = 0;
      const goes = yield* Effect.forkChild(Effect.exit(here.agent.resume(resumeRequest(snapshot))));
      yield* Queue.offer(changes, restoredPod(pod, false, true));
      yield* TestClock.adjust("200 millis");
      assert.notEqual(listings().length, 0);
      yield* Queue.offer(changes, null);
      assert.equal(failure(yield* Fiber.join(goes)), `${SESSIONS}/${POD} does not run its containers, so its sandbox is left paused: it is gone`);
      const before = listings().length;
      yield* TestClock.adjust("1 second");
      assert.equal(listings().length, before);
      assert.equal(here.releases.calls(RELEASE).filter((args) => args.includes("resume")).length, 4);
    }).pipe(Effect.provide(TestClock.layer()))
  ));

test("a resume watches its pod again where its watch fails, as one whose connection drops does, a few times, and watches it by its name alone", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const pod = { podIPs: [POD_IP], containerIds: [CONTAINER, OTHER_CONTAINER] };
      const dropped = new KubeApiError({ cause: new Error("the watch's connection was lost") });
      let watches = 0;
      let drops = 2;
      const here = yield* node("node-1", { pods: () => Stream.suspend(() => (++watches, drops-- > 0 ? Stream.fail(dropped) : Stream.make(restoredPod(pod)))) });
      const snapshot = released(s3);
      yield* here.agent.resume(resumeRequest(snapshot));
      assert.equal(watches, 3);
      assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.slice(-2)), [["resume", CONTAINER], ["resume", OTHER_CONTAINER]]);
      // One that fails each time it is asked again: refused, as the API server cannot be asked of the pod, its sandbox left paused.
      drops = Number.POSITIVE_INFINITY;
      watches = 0;
      assert.equal(failure(yield* Effect.exit(here.agent.resume(resumeRequest(snapshot)))), dropped.message);
      assert.equal(watches, 6);
      assert.equal(here.releases.calls(RELEASE).filter((args) => args.includes("resume")).length, 2);
      // Its pod watched by its name, as the API server selects it, not as one of its namespace's.
      const asked: string[] = [];
      const unreachable = () => Effect.die("only the pod is watched");
      const kube = KubeClient.of({
        read: unreachable, list: unreachable, create: unreachable, replace: unreachable, patch: unreachable, patchPodStatus: unreachable, remove: unreachable, exec: unreachable,
        watch: (apiVersion, plural, namespace, labelSelector, from, fieldSelector) =>
          Stream.suspend(() => (asked.push([apiVersion, plural, namespace, labelSelector, from, fieldSelector].join(" ")), Stream.make({ type: "ADDED", object: restoredPod(pod) } as const))),
      });
      assert.deepEqual(Option.getOrNull(yield* Stream.runHead(podChanges(kube)(SESSIONS, POD))), restoredPod(pod));
      assert.deepEqual(asked, [`v1 pods ${SESSIONS}   metadata.name=${POD}`]);
    })
  ));

test("a resume whose pod's rules do not come within its wait, or whose commands fail, leaves the sandbox paused, saying why", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const snapshot = released(s3);
      const { host } = here;
      const programmed = host.ipv6;

      // Its IPv6 address's rules do not come.
      host.ipv6 = filterTable([sessionPod("fs-old999", POD_IPV6)], { family: 6 });
      here.pod.podIPs = [POD_IP, POD_IPV6];
      const waiting = yield* Effect.forkChild(here.agent.resume(resumeRequest(snapshot)));
      yield* TestClock.adjust("29 seconds");
      assert.equal(waiting.pollUnsafe(), undefined);
      yield* TestClock.adjust("1 second");
      assert.equal(
        failure(yield* Effect.exit(Fiber.join(waiting))),
        `the network policies of ${SESSIONS}/${POD} are not in force on this node after 30 s, its sandbox left paused: for ${POD_IPV6}, KUBE-ROUTER-FORWARD has no jump of what it sends to the chain of ${SESSIONS}/${POD}`,
      );
      assert.equal(host.ran.filter(([program]) => program === "conntrack").length, 0);
      assert.deepEqual(here.releases.calls(RELEASE), []);
      host.ipv6 = programmed;

      // The node has no ip6tables, as nsenter says.
      host.answer = ([program]) => (program === "ip6tables" ? { exitCode: 127, stdout: "", stderr: "nsenter: failed to execute ip6tables: No such file or directory\n" } : null);
      here.pod.podIPs = [POD_IPV6];
      assert.equal(
        failure(yield* Effect.exit(here.agent.resume(resumeRequest(snapshot)))),
        "ip6tables -t filter -S KUBE-ROUTER-FORWARD on the node failed: nsenter: failed to execute ip6tables: No such file or directory",
      );

      here.pod.podIPs = [POD_IP];
      // conntrack fails, as it does deleting none.
      host.answer = ([program]) => (program === "conntrack" ? { exitCode: 1, stdout: "", stderr: "conntrack v1.4.8 (conntrack-tools): Operation failed: Operation not permitted\n" } : null);
      assert.equal(
        failure(yield* Effect.exit(here.agent.resume(resumeRequest(snapshot)))),
        `conntrack -D -s ${POD_IP} on the node failed: conntrack v1.4.8 (conntrack-tools): Operation failed: Operation not permitted`,
      );
      assert.deepEqual(here.releases.calls(RELEASE), []);
      host.answer = () => null;

      // runsc fails.
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-resume"), "");
      assert.equal(failure(yield* Effect.exit(here.agent.resume(resumeRequest(snapshot)))), `runsc resume of ${RELEASE} failed: resume failed: the container is gone`);
    }).pipe(Effect.provide(TestClock.layer()))
  ));

test("commands run on the node enter its mounts and network from its PID 1, or its network alone, with k3s's binaries on their PATH, and say how they exited", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-node-host-"));
  try {
    const nsenter = join(root, "nsenter");
    writeFileSync(nsenter, '#!/bin/sh\necho "$*"\necho "PATH=$PATH"\nshift 5\nif [ "$1" = fail ]; then echo "it failed" >&2; exit 4; fi\n', { mode: 0o755 });
    const host = makeHostCommands(nsenter);
    assert.deepEqual(await Effect.runPromise(host.run(["iptables-save", "-t", "filter"])), {
      exitCode: 0,
      stdout: `--target 1 --mount --net -- iptables-save -t filter\nPATH=${NODE_PATH}\n`,
      stderr: "",
    });
    assert.equal(NODE_PATH, "/var/lib/rancher/k3s/data/current/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/var/lib/rancher/k3s/data/current/bin/aux:/bin/aux");
    assert.deepEqual(await Effect.runPromise(host.run(["fail"])), { exitCode: 4, stdout: `--target 1 --mount --net -- fail\nPATH=${NODE_PATH}\n`, stderr: "it failed\n" });
    assert.deepEqual(await Effect.runPromise(host.inNetwork(["bash", "-c", "true"])), { exitCode: 0, stdout: `--target 1 --net -- bash -c true\nPATH=${NODE_PATH}\n`, stderr: "" });
    const missing = await Effect.runPromise(Effect.flip(makeHostCommands(join(root, "none")).run(["conntrack", "-L"])));
    assert.match(missing.message, /^conntrack -L on the node failed: .*ENOENT/u);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

/** Workspaces no test of snapshots reaches. */
const unusedWorkspaces: Workspaces = {
  create: () => Effect.die("no workspace is made"),
  clone: () => Effect.die("no workspace is cloned"),
  remove: () => Effect.die("no workspace is deleted"),
  list: () => Effect.die("no workspace is listed"),
  environments: Effect.die("no environment is listed"),
  quota: () => Effect.die("no workspace's quota is read"),
  attachments: Effect.die("no attachment is looked at"),
  attach: () => Effect.die("no workspace is attached"),
  bindFree: () => Effect.die("no free pod is bound"),
  detach: () => Effect.die("no workspace is detached"),
  sweep: () => Effect.die("no pod's directory is swept"),
  attachedNamespaces: Effect.die("no namespace's directories are listed"),
  read: () => Effect.die("no workspace's file is read"),
  write: () => Effect.die("no workspace's file is written"),
  stop: () => Effect.die("no bayma is told to stop"),
  sync: () => Effect.die("no sandbox is told to write its files through"),
  released: () => Effect.die("no workspace's release is read"),
  setReleased: () => Effect.die("no workspace's release is recorded"),
  setCompacted: () => Effect.die("no workspace's compaction is recorded"),
};

test("the agent's API answers what the node's memory holds where it reads it, and says it reads none where it does not", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const memory: NodeMemory = {
        totalBytes: 16 * 1024 ** 3,
        availableBytes: 9 * 1024 ** 3,
        agentBytes: 150 * 1024 ** 2,
        agentAnonBytes: 40 * 1024 ** 2,
        agentFileBytes: 100 * 1024 ** 2,
        agentActiveFileBytes: 30 * 1024 ** 2,
        agentInactiveFileBytes: 70 * 1024 ** 2,
        agentDirtyBytes: 0,
        agentEvents: { high: 0, max: 3, oom: 0, oomKill: 0 },
        budgetBytes: 3 * 1024 ** 3,
        budgetedBytes: 32 * 1024 ** 2,
        sandboxes: [{ namespace: "alasio-sessions", pod: "sandboxes-none-0aaa", tier: "bound", leaseVersion: "41", bytes: 1024 ** 3, anonBytes: 1024 ** 2, fileBytes: 0, shmemBytes: 0, swapBytes: 0, goferBytes: 4 * 1024 ** 2 }],
      };
      const asked = (port: number, token = "the token") =>
        Effect.promise(async () => {
          const response = await fetch(`http://127.0.0.1:${port}/memory`, { headers: { authorization: `Bearer ${token}` } });
          return { status: response.status, body: (await response.json()) as unknown };
        });
      const reading = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: unusedWorkspaces, memory: Effect.succeed(memory) });
      assert.deepEqual(yield* asked(reading.port), { status: 200, body: memory });
      assert.equal((yield* asked(reading.port, "another token")).status, 401);
      const none = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: unusedWorkspaces });
      assert.deepEqual(yield* asked(none.port), { status: 501, body: { error: "this node agent reads no memory of its node" } });
    })
  ));

test("the agent's API, as it stops, waits for a wait its interruption cannot reach until it ends, or until its bound has passed, then saying it by route and age; and stops at once on one it interrupts", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const logged: string[] = [];
      // Its calls given up as the test ends, as an API whose stop left one it holds leaves its connection open.
      const calls = new AbortController();
      yield* Effect.addFinalizer(() => Effect.sync(() => calls.abort()));
      const call = (port: number) =>
        void fetch(`http://127.0.0.1:${port}/resume`, {
          method: "POST",
          headers: { authorization: "Bearer the token", "content-type": "application/json" },
          body: JSON.stringify(resumeRequest("20260101T000000000Z-00000000")),
          signal: calls.signal,
        }).catch(() => undefined);
      /** The API serving `resume` as the agent's, its stop given `stopWaitMs`: its port, and its scope, which stops it. */
      const serve = (resume: NodeAgent["resume"], stopWaitMs: number) =>
        Effect.gen(function*() {
          const scope = yield* Scope.make();
          const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: { ...here.agent, resume }, workspaces: unusedWorkspaces, stopWaitMs }).pipe(
            Scope.provide(scope),
            Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))])),
          );
          return { port, scope };
        });

      // Held where its interruption cannot reach it until let go, its bound far off: the stop ends only once it has, nothing said.
      const reached = yield* Deferred.make<void>();
      const letGo = yield* Deferred.make<void>();
      const ended = yield* Deferred.make<void>();
      const first = yield* serve(
        () => Deferred.succeed(reached, undefined).pipe(Effect.andThen(Deferred.await(letGo)), Effect.andThen(Deferred.succeed(ended, undefined)), Effect.asVoid, Effect.uninterruptible),
        60_000,
      );
      call(first.port);
      yield* Deferred.await(reached);
      const stopping = yield* Effect.forkChild(Scope.close(first.scope, Exit.void));
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 300)));
      assert.equal(stopping.pollUnsafe(), undefined, "the stop ended before the resume it waits for");
      yield* Deferred.succeed(letGo, undefined);
      yield* Fiber.join(stopping);
      assert.ok(yield* Deferred.isDone(ended), "the stop ended before the resume it waits for");
      assert.deepEqual(logged.filter((line) => line.includes("API stopped")), []);

      // Never let go, its bound short: the stop ends all the same, saying it left it.
      const stuck = yield* Deferred.make<void>();
      const never = yield* Deferred.make<void>();
      const second = yield* serve(() => Deferred.succeed(stuck, undefined).pipe(Effect.andThen(Deferred.await(never)), Effect.uninterruptible), 100);
      call(second.port);
      yield* Deferred.await(stuck);
      yield* Scope.close(second.scope, Exit.void);
      assert.match(logged.join("\n"), /the node agent's API stopped without its requests under way, which it waited for their bounds: POST \/resume, a wait, under way for \d+ s/u);

      // One that ends as it is interrupted: stopped, its bound far off, nothing more said.
      logged.length = 0;
      const free = yield* Deferred.make<void>();
      const third = yield* serve(() => Deferred.succeed(free, undefined).pipe(Effect.andThen(Effect.never)), 60_000);
      call(third.port);
      yield* Deferred.await(free);
      yield* Scope.close(third.scope, Exit.void);
      assert.deepEqual(logged.filter((line) => line.includes("API stopped")), []);
    })
  ));

test("the agent's API runs a change asked of it to its end, as a clone, though its client goes away, and its stop waits for one under way", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      // Each clone takes 500 ms, then is made.
      const begun: string[] = [];
      const made: string[] = [];
      const cloning: Workspaces = {
        ...unusedWorkspaces,
        clone: (_from, to) => Effect.sync(() => begun.push(to.workspace)).pipe(Effect.andThen(Effect.sleep("500 millis")), Effect.andThen(Effect.sync(() => void made.push(to.workspace)))),
      };
      const serving = yield* Scope.make();
      const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: cloning, stopWaitMs: 100 }).pipe(Scope.provide(serving));
      const clone = (workspace: string, signal?: AbortSignal) =>
        fetch(`http://127.0.0.1:${port}/workspaces/clones`, {
          method: "POST",
          headers: { authorization: "Bearer the token", "content-type": "application/json" },
          body: JSON.stringify({ from: { environment: "main", workspace: "fs-source" }, to: { environment: "main", workspace }, quotaBytes: 1024 }),
          ...(signal === undefined ? {} : { signal }),
        }).catch(() => null);
      /** Until `done`, 5 s at most. */
      const until = (done: () => boolean) =>
        Effect.gen(function*() {
          for (let waited = 0; !done() && waited < 5_000; waited += 20) yield* Effect.sleep("20 millis");
        });
      // Its client gone as it runs: made all the same.
      const going = new AbortController();
      void clone("fs-dropped", going.signal);
      yield* until(() => begun.includes("fs-dropped"));
      going.abort();
      yield* until(() => made.includes("fs-dropped"));
      assert.deepEqual(made, ["fs-dropped"]);
      // Under way as the API stops: waited for, past the bound its waits are given.
      void clone("fs-stopped");
      yield* until(() => begun.includes("fs-stopped"));
      yield* Scope.close(serving, Exit.void);
      assert.deepEqual(made, ["fs-dropped", "fs-stopped"]);
    })
  ));

test("the agent's API bounds each change asked of it by its slowest step, from its start, within the agent's grace; its reads and waits it can interrupt", () => {
  /** How long `method` `url` is let run as the API stops, or null where it is a wait. */
  const bound = (method: string, url: string) => {
    const kind = requestKind(method, url);
    return kind.waits ? null : kind.boundMs;
  };
  for (const [method, url] of [["GET", "/holdings"], ["GET", "/checkpoints/main/fs-abc"], ["POST", "/resume"], ["POST", "/prepare"], ["POST", "/checkpoints"]] as const) {
    assert.equal(bound(method, url), null, `${method} ${url}`);
  }
  const slowest: ReadonlyArray<readonly [string, string, number]> = [
    // runsc's exec of `sync`, within the 90 s the gateway waits for it.
    ["POST", "/sync", SYNC_TIMEOUT_MS],
    ["POST", "/stop", STOP_TIMEOUT_MS],
    // JuiceFS's quota set and delete.
    ["POST", "/workspaces", COMMAND_TIMEOUT_MS],
    ["DELETE", "/workspaces/main/fs-abc", COMMAND_TIMEOUT_MS],
    ["POST", "/detach", COMMAND_TIMEOUT_MS],
    // A wait for the workspace's quota's hold, then a file's write.
    ["PUT", "/files/main/fs-abc?path=notes.md", QUOTA_HELD_WITHIN_MS + FILE_TIMEOUT_MS],
    ["POST", "/attach", QUOTA_HELD_WITHIN_MS + FILE_TIMEOUT_MS],
    ["POST", "/workspaces/clones", OPERATION_LIMIT_SECONDS * 1000],
    ["POST", "/copies", OPERATION_LIMIT_SECONDS * 1000],
  ];
  for (const [method, url, step] of slowest) {
    const bounded = bound(method, url);
    assert.ok(bounded !== null && bounded >= step, `${method} ${url} is bound to ${bounded} ms, under its slowest step's ${step} ms`);
    assert.ok(bounded <= nodeAgentStopSeconds(0) * 1000, `${method} ${url} is bound past the agent's grace`);
  }
  assert.ok((bound("POST", "/sync") ?? Infinity) < 90_000);
});

test("the agent's API answers a request asking how a checkpoint stands as the checkpoint ends, or, where it runs on, that it runs once it has waited its while for it", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: unusedWorkspaces, answerWithinMs: 1_500 });
      const call = (method: string, path: string, body?: unknown) =>
        Effect.promise(async () => {
          const response = await fetch(`http://127.0.0.1:${port}${path}`, {
            method,
            headers: { authorization: "Bearer the token", "content-type": "application/json" },
            ...(body === undefined ? {} : { body: JSON.stringify(body) }),
          });
          return { status: response.status, body: (await response.json()) as { readonly state: string }, at: Date.now() };
        });
      // Its runsc's save held until let go.
      const held = join(here.releases.dirOf(RELEASE), "hold-checkpoint");
      writeFileSync(held, "");
      // Let go however the test ends, as the agent's stop waits for it.
      yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(held, { force: true })));
      assert.equal((yield* call("POST", "/checkpoints", request("fs-abc"))).status, 202);
      // Asked while it runs on past the while: that it runs, once waited.
      const asked = Date.now();
      const running = yield* call("GET", "/checkpoints/main/fs-abc");
      assert.equal(running.body.state, "running");
      assert.ok(running.at - asked >= 1_400, `answered after ${running.at - asked} ms`);
      // Asked again, and let go meanwhile: answered as it ends.
      const asking = yield* call("GET", "/checkpoints/main/fs-abc").pipe(Effect.forkScoped);
      yield* Effect.sleep("300 millis");
      rmSync(held, { force: true });
      const letGo = Date.now();
      const ended = yield* Fiber.join(asking);
      assert.equal(ended.body.state, "done");
      assert.ok(ended.at - letGo < 1_000, `answered ${ended.at - letGo} ms after its save was let go`);
    })
  ));

test("the agent's API takes alasio's token alone, and answers each route as it says", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: unusedWorkspaces });
      const call = (method: string, path: string, body?: unknown, token = "the token") =>
        Effect.promise(async () => {
          const response = await fetch(`http://127.0.0.1:${port}${path}`, {
            method,
            headers: { authorization: `Bearer ${token}`, "content-type": "application/json" },
            ...(body === undefined ? {} : { body: typeof body === "string" ? body : JSON.stringify(body) }),
          });
          const text = await response.text();
          return { status: response.status, body: text ? (JSON.parse(text) as unknown) : null };
        });
      const error = (status: number, message: string | RegExp) => (answered: { readonly status: number; readonly body: unknown }) => {
        assert.equal(answered.status, status);
        const said = (answered.body as { readonly error: string }).error;
        if (typeof message === "string") assert.equal(said, message);
        else assert.match(said, message);
      };
      /** How the `operation` (checkpoints, prepare) of main's `workspace` stands once it has ended, asked until it has. */
      const ended = (operation: string, workspace: string) =>
        call("GET", `/${operation}/main/${workspace}`).pipe(
          Effect.repeat({ schedule: Schedule.spaced("20 millis"), while: ({ status, body }) => status === 200 && (body as { readonly state: string }).state === "running" }),
        );
      /**
       * Starts the `operation` of `request`, which the agent answers it has, and how it ended: as
       * it answers its start, where a prepare ended as it waited, as asked after otherwise.
       */
      const run = (operation: string, request: { readonly environment: string; readonly workspace: string; readonly [field: string]: unknown }) =>
        Effect.gen(function*() {
          const begun = yield* call("POST", `/${operation === "checkpoints" ? "checkpoints" : "prepare"}`, request);
          if (operation === "prepare" && begun.status === 200) return begun;
          assert.deepEqual(begun, { status: 202, body: { state: "running" } });
          return yield* ended(operation, request.workspace);
        });
      /** That `answered` says an operation failed with `status`, as `message` says. */
      const failed = (status: number, message: string | RegExp) => (answered: { readonly status: number; readonly body: unknown }) => {
        assert.equal(answered.status, 200);
        const { state, ...rest } = answered.body as { readonly state: string; readonly status: number; readonly error: string };
        assert.equal(state, "failed");
        error(status, message)({ status: rest.status, body: rest });
      };

      const health = yield* Effect.promise(() => fetch(`http://127.0.0.1:${port}/healthz`));
      assert.equal(health.status, 200);
      error(401, "the request bears no token of alasio's")(yield* call("GET", "/holdings", undefined, "another"));
      error(401, "the request bears no token of alasio's")(yield* Effect.promise(async () => {
        const response = await fetch(`http://127.0.0.1:${port}/holdings`);
        return { status: response.status, body: await response.json() };
      }));

      error(400, /hook/u)(yield* call("POST", "/checkpoints", { ...request("fs-abc"), hook: ["bayma sandbox-hook"] }));
      error(400, /containerId/u)(yield* call("POST", "/checkpoints", { ...request("fs-abc"), containerId: "short" }));
      error(400, "the body is not JSON")(yield* call("POST", "/checkpoints", "{"));
      const taken = yield* run("checkpoints", request("fs-abc"));
      assert.equal((taken.body as { readonly state: string }).state, "done");
      const manifest = (taken.body as { readonly value: Manifest }).value;
      assert.equal(manifest.workspace, "fs-abc");
      error(404, "the agent keeps no such operation of the workspace's")(yield* call("GET", "/checkpoints/main/fs-none"));
      error(400, /workspace/u)(yield* call("GET", "/checkpoints/main/fs_abc"));

      assert.deepEqual(yield* call("GET", "/snapshots/main/fs-abc"), { status: 200, body: manifest });
      error(404, "the workspace has no snapshot")(yield* call("GET", "/snapshots/main/fs-none"));
      error(400, /environment/u)(yield* call("GET", "/snapshots/Main/fs-abc"));

      const fork = { environment: "main", workspace: "fs-fork" };
      assert.deepEqual(yield* call("POST", "/copies", { from: { environment: "main", workspace: "fs-abc" }, to: fork }), {
        status: 200,
        body: { ...manifest, workspace: "fs-fork" },
      });
      error(404, "main/fs-none has no snapshot")(yield* call("POST", "/copies", { from: { environment: "main", workspace: "fs-none" }, to: fork }));
      error(400, /to/u)(yield* call("POST", "/copies", { from: { environment: "main", workspace: "fs-abc" }, to: { environment: "main" } }));
      error(400, /workspace/u)(yield* call("POST", "/copies", { from: { environment: "main", workspace: "../fs-abc" }, to: fork }));

      assert.deepEqual(yield* run("prepare", { environment: "main", workspace: "fs-abc", manifest }), {
        status: 200,
        body: { state: "done", value: { manifest, imagePath: join(here.cacheDir, "main", "fs-abc", manifest.snapshot), source: "cache" } },
      });
      // Of the manifest alasio read, the workspace's own.
      error(400, /manifest/u)(yield* call("POST", "/prepare", { environment: "main", workspace: "fs-abc" }));
      error(400, /its manifest must be the workspace's/u)(yield* call("POST", "/prepare", { environment: "main", workspace: "fs-other", manifest }));
      // How its checkpoint gofer reads the bucket, as alasio asks it, or a bad request.
      assert.equal((yield* run("prepare", { environment: "main", workspace: "fs-abc", manifest, gofer: { transport: "socket", pagesRetry: true } })).status, 200);
      error(400, /transport/u)(yield* call("POST", "/prepare", { environment: "main", workspace: "fs-abc", manifest, gofer: { transport: "udp", pagesRetry: true } }));
      error(400, /pagesRetry/u)(yield* call("POST", "/prepare", { environment: "main", workspace: "fs-abc", manifest, gofer: { transport: "socket" } }));

      const holdings = yield* call("GET", "/holdings");
      assert.equal(holdings.status, 200);
      const { cached, ...held } = holdings.body as { readonly cached: readonly { readonly usedAt: string }[] };
      assert.deepEqual(held, { node: "node-1", releases: [{ release: RELEASE, cpuFeatures: ["sse", "avx", "avx2"] }] });
      assert.deepEqual(cached.map(({ usedAt, ...rest }) => (assert.ok(Date.parse(usedAt) <= Date.now()), rest)), [
        // Its image, its manifest beside it, its image's stamp, and what says runsc verified it as it was staged.
        {
          environment: "main",
          workspace: "fs-abc",
          images: [manifest.layers[0]?.digest],
          bytes: manifest.bytes + JSON.stringify(manifest).length + statSync(join(here.cacheDir, "main", "fs-abc", "stamps", `${manifest.layers[0]?.digest}.json`)).size +
            statSync(join(here.cacheDir, "main", "fs-abc", "verified.json")).size,
        },
      ]);

      // Snapshots it cannot restore, or that are not what they say, and a bucket that fails.
      failed(409, /its gVisor 20260801\.0-eaucoin\.1 is not installed here/u)(yield* run("prepare", { environment: "main", workspace: "fs-abc", manifest: { ...manifest, release: "20260801.0-eaucoin.1" } }));
      s3.objects.set("main/fs-abc/current.json", Buffer.from("{}"));
      error(422, /^the snapshot of main\/fs-abc is corrupt: its current\.json is not a manifest/u)(yield* call("GET", "/snapshots/main/fs-abc"));
      s3.refuse = () => 503;
      error(502, /^the bucket's read of main\/fs-abc\/current\.json failed: 503/u)(yield* call("POST", "/copies", { from: { environment: "main", workspace: "fs-abc" }, to: fork }));
      s3.refuse = () => null;

      // The workspaces the bucket holds anything of; a node's cache discards what it is told, but the images kept.
      assert.deepEqual(yield* call("GET", "/snapshots/main"), { status: 200, body: { workspaces: ["fs-abc", "fs-fork"] } });
      error(400, /./u)(yield* call("GET", "/snapshots/Main"));
      const [image] = manifest.layers;
      assert.ok(image);
      error(400, /is no image's digest/u)(yield* call("DELETE", `/cache/main/fs-abc?keep=..%2F..%2Fx`));
      assert.deepEqual(yield* call("DELETE", `/cache/main/fs-abc?keep=${image.digest}`), { status: 200, body: { discarded: true } });
      assert.deepEqual(imagesOf(here, "fs-abc"), [image.digest]);
      assert.deepEqual(yield* call("DELETE", "/cache/main/fs-abc?keep="), { status: 200, body: { discarded: true } });
      assert.deepEqual(imagesOf(here, "fs-abc"), []);
      error(400, /workspace/u)(yield* call("DELETE", "/cache/main/fs_abc?keep="));

      // What no snapshot needs is collected: the images kept, those of the current snapshot; none while it cannot be read.
      error(422, /its current\.json is not a manifest/u)(yield* call("POST", "/collect", { environment: "main", workspace: "fs-abc" }));
      assert.equal(keysOf(s3, `main/fs-abc/layers/${image.digest}/`).length, 3);
      s3.objects.set("main/fs-abc/current.json", Buffer.from(JSON.stringify(manifest)));
      assert.deepEqual(yield* call("POST", "/collect", { environment: "main", workspace: "fs-abc" }), { status: 200, body: { kept: [image.digest] } });
      // And those its record names, as its asker says.
      assert.deepEqual(yield* call("POST", "/collect", { environment: "main", workspace: "fs-abc", keep: ["0".repeat(64)] }), { status: 200, body: { kept: ["0".repeat(64), image.digest] } });
      error(400, /workspace/u)(yield* call("POST", "/collect", { environment: "main" }));
      // Spent, it is current no more, but its images are kept; spending another spends nothing.
      assert.deepEqual(yield* call("DELETE", "/snapshots/main/fs-abc/current?snapshot=20261013T000000000Z-00000001"), { status: 204, body: null });
      assert.equal((yield* call("GET", "/snapshots/main/fs-abc")).status, 200);
      assert.equal((yield* call("DELETE", "/snapshots/main/fs-abc/current")).status, 404);
      assert.deepEqual(yield* call("DELETE", `/snapshots/main/fs-abc/current?snapshot=${manifest.snapshot}`), { status: 204, body: null });
      error(404, "the workspace has no snapshot")(yield* call("GET", "/snapshots/main/fs-abc"));
      assert.equal(keysOf(s3, `main/fs-abc/layers/${image.digest}/`).length, 3);

      assert.deepEqual(yield* call("DELETE", "/snapshots/main/fs-abc"), { status: 204, body: null });
      assert.deepEqual(keysOf(s3, "main/fs-abc/"), []);
      assert.equal(cachesAny(here, "fs-abc"), false);

      // An agent that stops prepares none from the bucket: its node's next agent does.
      const other = yield* here.agent.checkpoint(request("fs-other", OTHER_CONTAINER));
      yield* here.cache.clear("main", "fs-other");
      yield* here.storeProxy.drained;
      failed(503, "the node agent is stopping, so it prepares no restore of main/fs-other from the bucket: its next one does")(yield* run("prepare", { environment: "main", workspace: "fs-other", manifest: other }));

      error(400, /port/u)(yield* call("POST", "/resume", { ...resumeRequest(RELEASED), port: 0 }));
      error(400, /port/u)(yield* call("POST", "/resume", { ...resumeRequest(RELEASED), port: 65_536 }));
      error(400, /policies/u)(yield* call("POST", "/resume", { ...resumeRequest(RELEASED), policies: ["Not a name"] }));
      error(400, /pod/u)(yield* call("POST", "/resume", { ...resumeRequest(RELEASED), pod: "fs_abc123" }));
      assert.deepEqual(yield* call("POST", "/resume", resumeRequest(released(s3))), { status: 204, body: null });
      assert.deepEqual(here.releases.calls(RELEASE).slice(-2).map((args) => args.slice(-2)), [["resume", CONTAINER], ["resume", OTHER_CONTAINER]]);

      // One of a sandbox whose restore failed to read some of its pages, which runsc saves no more: unsaveable.
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"), "checkpoint failed: saving kernel: previous async page loading failed: GetObject: EIO");
      failed(410, /^the sandbox of main\/fs-abc can be saved no more, its restore having failed to read some of its pages: .*previous async page loading failed.*; its snapshot before it, if any, is kept/u)(yield* run("checkpoints", request("fs-abc")));
      failed(410, /^the sandbox of main\/fs-other can be saved no more, its restore having failed to read some of its pages: .*; its snapshot is kept, as a live checkpoint that fails changes nothing$/u)(yield* run("checkpoints", live("fs-other")));
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"), "");
      failed(500, /^checkpointing main\/fs-abc failed: .*its snapshot before it, if any, is kept/u)(yield* run("checkpoints", request("fs-abc")));
      // Its snapshots forgotten, the manifest of the one a resume names cannot be read: refused.
      assert.deepEqual(yield* call("DELETE", "/snapshots/main/fs-abc"), { status: 204, body: null });
      error(410, /its manifest cannot be read, so whether it may run cannot be told/u)(yield* call("POST", "/resume", resumeRequest(RELEASED)));
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-resume"), "");
      error(500, `runsc resume of ${RELEASE} failed: resume failed: the container is gone`)(yield* call("POST", "/resume", resumeRequest(released(s3))));
      error(404, "there is no GET /snapshots")(yield* call("GET", "/snapshots"));
    })
  ));

/** The release of alasio, whose client of the agents the tests' is, and of their agents, unless a test says. */
const GATEWAY_RELEASE = "10.1.0";

/**
 * alasio's client of the agents, of which there is `agent`, of node-1, of `release`, served until the scope closes, beside the
 * agents' pods `beside`, their DaemonSet running a pod on `desired` nodes, as each read of it says, one that says none refused;
 * `listed` told of each list of their pods.
 */
const agentsOf = (agent: NodeAgent, workspaces: Workspaces = unusedWorkspaces, listed: () => void = () => {}, release = GATEWAY_RELEASE, beside: readonly V1Pod[] = [], desired: () => number | null = () => 1 + beside.length) =>
  Effect.gen(function*() {
    const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent, workspaces });
    return yield* clientOf(port, listed, release, beside, desired);
  });

/**
 * alasio's client of the agents, of which there is one, of node-1, of `release`, on the loopback's `port`, beside the agents'
 * pods `beside`, their DaemonSet running a pod on `desired` nodes, as each read of it says, one that says none refused;
 * `listed` told of each list of their pods.
 */
const clientOf = (port: number, listed: () => void = () => {}, release = GATEWAY_RELEASE, beside: readonly V1Pod[] = [], desired: () => number | null = () => 1 + beside.length) =>
  Effect.gen(function*() {
    const pod: V1Pod = {
      metadata: { name: "node-agent-1", namespace: "alasio", labels: { "app.kubernetes.io/version": release } },
      spec: { nodeName: "node-1", containers: [] },
      status: { podIP: "127.0.0.1", conditions: [{ type: "Ready", status: "True" }] },
    };
    const unreachable = () => Effect.die("only pods are listed, and their DaemonSet read");
    const read = (_apiVersion: string, kind: string) => (kind === "DaemonSet"
      ? Effect.suspend(() => {
        const count = desired();
        return count === null
          ? Effect.fail(new KubeApiError({ status: 403, cause: new Error("daemonsets.apps is forbidden") }))
          : Effect.succeed({ apiVersion: "apps/v1", kind, status: { desiredNumberScheduled: count } } as KubernetesObject);
      })
      : unreachable());
    const kube = KubeClient.of({ read, list: () => Effect.sync(() => (listed(), [pod, ...beside])), create: unreachable, replace: unreachable, patch: unreachable, patchPodStatus: unreachable, remove: unreachable, exec: unreachable, watch: () => Stream.die("nothing is watched") });
    return yield* makeNodeAgents({ namespace: "alasio", selector: "app.kubernetes.io/component=node-agent", daemonSet: "alasio-node-agent", port, release: GATEWAY_RELEASE }).pipe(
      Effect.provide(Layer.merge(Layer.succeed(KubeClient, kube), ConfigProvider.layer(ConfigProvider.fromEnv({ env: { ALASIO_NODE_AGENT_TOKEN: "the token" } })))),
    );
  });

test("alasio has a snapshot copied by any ready agent, and is answered its manifest, or why not", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const agents = yield* agentsOf(here.agent);
      const from = { environment: "main", workspace: "fs-abc" };
      const fork = { environment: "main", workspace: "fs-fork" };

      const refused = yield* Effect.flip(agents.copy(from, fork));
      assert.equal(refused.message, "the node agent of node-1 could not copy main/fs-abc's snapshot to main/fs-fork: main/fs-abc has no snapshot");
      assert.equal(refused._tag === "NodeAgentError" && refused.status, 404);
      const source = yield* here.agent.checkpoint(request("fs-abc"));
      assert.deepEqual(yield* agents.copy(from, fork), { ...source, workspace: "fs-fork" });
    })
  ));

test("a checkpoint alasio stops waiting for goes on, one asked for meanwhile is that one, and alasio is answered how it ended, or why not", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const agents = yield* agentsOf(here.agent);
      const held = join(here.releases.dirOf(RELEASE), "hold-checkpoint");
      const checkpoints = () => here.releases.calls(RELEASE).filter((args) => args.includes("checkpoint")).length;
      writeFileSync(held, "");
      // alasio asks, and gives up waiting, as it would restarting: runsc goes on.
      const asked = yield* Effect.forkChild(agents.checkpoint("node-1", request("fs-abc")));
      yield* Effect.sync(checkpoints).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (count) => count === 1 }));
      yield* Fiber.interrupt(asked);
      // Asked again meanwhile, it is the same checkpoint, which alasio is answered with once it ends.
      const again = yield* Effect.forkChild(agents.checkpoint("node-1", request("fs-abc")));
      rmSync(held);
      const manifest = yield* Fiber.join(again);
      assert.equal(checkpoints(), 1);
      assert.deepEqual(yield* here.agent.current({ environment: "main", workspace: "fs-abc" }), manifest);
      // One that fails is answered with why, and the status the agent gives it.
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-checkpoint"), "");
      const refused = yield* Effect.flip(agents.checkpoint("node-1", request("fs-abc")));
      assert.match(refused.message, /^the node agent of node-1 could not snapshot main\/fs-abc: checkpointing main\/fs-abc failed: .*its snapshot before it, if any, is kept/u);
      assert.equal(refused._tag === "NodeAgentError" && refused.status, 500);
      // A prepare the node cannot do is refused as the agent refuses it.
      const unprepared = yield* Effect.flip(agents.prepare("node-1", { environment: "main", workspace: "fs-abc" }, { ...manifest, release: "20260101.0-eaucoin.1" }));
      assert.equal(unprepared.message, `the node agent of node-1 could not prepare main/fs-abc's snapshot ${manifest.snapshot}: this node cannot restore the snapshot ${manifest.snapshot} of main/fs-abc: its gVisor 20260101.0-eaucoin.1 is not installed here`);
      assert.equal(unprepared._tag === "NodeAgentError" && unprepared.status, 409);
    })
  ));

test("alasio learns a prepare that ends within the agent's short wait, as one from the node's cache or the bucket does, has ended as its start is answered, asking no more", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const ref = { environment: "main", workspace: "fs-abc" };
      const prepared = { manifest: RELEASED_MANIFEST, imagePath: `/var/lib/alasio/snapshots/main/fs-abc/${RELEASED}`, source: "cache" as const };
      for (const takes of [40, 600]) {
        const agents = yield* agentsOf({ ...here.agent, prepare: () => Effect.sleep(takes).pipe(Effect.as(prepared)) });
        const asked = Date.now();
        assert.deepEqual((yield* agents.prepare("node-1", ref, RELEASED_MANIFEST)).manifest, RELEASED_MANIFEST);
        // Asked how it stood after 25, 75, 175, 375 and 775 ms, alasio would learn of the second at 775 ms.
        const took = Date.now() - asked;
        assert.ok(took < takes + 100, `alasio learned the prepare of ${takes} ms had ended ${took} ms after it asked for it`);
      }
    })
  ));

test("alasio refuses, as what may pass, a prepare its agent answers with another snapshot's of the workspace, as one asked while a prepare of that one ran is that one", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const ref = { environment: "main", workspace: "fs-abc" };
      const newer = { ...RELEASED_MANIFEST, snapshot: "20261013T000000000Z-0000000b" };
      // Each prepare comes to the snapshot it was asked for, after a while.
      const agents = yield* agentsOf({ ...here.agent, prepare: ({ manifest }) => Effect.sleep("300 millis").pipe(Effect.as({ manifest, imagePath: `/var/lib/alasio/snapshots/main/fs-abc/${manifest.snapshot}`, source: "cache" as const })) });
      const running = yield* Effect.forkChild(agents.prepare("node-1", ref, RELEASED_MANIFEST));
      yield* Effect.sleep("50 millis");
      const refused = yield* Effect.flip(agents.prepare("node-1", ref, newer));
      assert.equal(refused._tag === "NodeAgentError" && refused.status, undefined);
      assert.equal(refused.message, `the node agent of node-1 could not prepare main/fs-abc's snapshot ${newer.snapshot}: a prepare of its snapshot ${RELEASED} ran as it was asked, which it came to`);
      assert.deepEqual((yield* Fiber.join(running)).manifest, RELEASED_MANIFEST);
      // Asked once that one has ended, its own.
      assert.deepEqual((yield* agents.prepare("node-1", ref, newer)).manifest, newer);
    })
  ));

test("what a node holds is listed once a change of its cache, however many ask as of it, its releases read each time", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      let lists = 0;
      const here = yield* node("node-1", { cache: (cache) => ({ ...cache, list: Effect.suspend(() => ((lists += 1), cache.list)) }) });
      // Once the eviction its agent runs as it starts, which may change what its cache holds, is through.
      yield* Effect.sleep("200 millis");
      const started = lists;
      const before = yield* here.agent.holdings;
      for (let ask = 0; ask < 4; ask += 1) assert.deepEqual(yield* here.agent.holdings, before);
      // As many waiting as of it, its wait over.
      assert.deepEqual(yield* Effect.all([1, 2, 3].map(() => here.agent.holdingsAfter(holdingsTag(before), 100)), { concurrency: "unbounded" }), [null, null, null]);
      assert.equal(lists - started, 1);
      // Listed anew once its cache may have changed.
      yield* here.agent.discard({ environment: "main", workspace: "fs-abc" }, []);
      yield* here.agent.holdings;
      assert.equal(lists - started, 2);
      // A release installed meanwhile is told whatever its cache did.
      here.releases.installs("20261101.0-eaucoin.9");
      assert.deepEqual((yield* here.agent.holdings).releases.map(({ release }) => release).toSorted(), [RELEASE, "20261101.0-eaucoin.9"].toSorted());
      assert.equal(lists - started, 2);
    })
  ));

test("what a node holds is told once it changes, as its cache does, at once where the tag asked as of names other, and not within the wait where it does not change", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const before = yield* here.agent.holdings;
      assert.equal(yield* here.agent.holdingsAfter(holdingsTag(before), 50), null);
      assert.deepEqual(yield* here.agent.holdingsAfter("0".repeat(64), 50), before);
      const waiting = yield* Effect.forkChild(here.agent.holdingsAfter(holdingsTag(before), 10_000));
      yield* Effect.sleep("100 millis");
      assert.equal(waiting.pollUnsafe(), undefined);
      yield* here.agent.checkpoint(request("fs-abc"));
      assert.deepEqual((yield* Fiber.join(waiting))?.cached.map(({ workspace }) => workspace), ["fs-abc"]);
    })
  ));

test("alasio keeps what each node holds as its agent says it, asked once and told after as it changes, tagged, asked again once its agent is gone", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const asked: string[] = [];
      const counting: NodeAgent = { ...here.agent, holdings: here.agent.holdings.pipe(Effect.tap(() => Effect.sync(() => void asked.push("now")))) };
      const serving = yield* Scope.make();
      const served = { port: 0, host: "127.0.0.1", token: "the token", agent: counting, workspaces: unusedWorkspaces };
      const { port } = yield* serveNodeAgent(served).pipe(Scope.provide(serving));
      const agents = yield* clientOf(port);
      assert.deepEqual((yield* agents.held("node-1")).cached, []);
      // Told as its cache changes, asked no more.
      yield* here.agent.checkpoint(request("fs-abc"));
      yield* agents.held("node-1").pipe(Effect.repeat({ schedule: Schedule.spaced("20 millis"), until: ({ cached }) => cached.length === 1 }), Effect.timeout("5 seconds"));
      assert.deepEqual(asked, ["now"]);
      // Its agent gone, what was kept of it is forgotten, as the next restore finds; asked of the one serving after it.
      yield* Scope.close(serving, Exit.void);
      yield* agents.held("node-1").pipe(Effect.repeat({ schedule: Schedule.spaced("20 millis") }), Effect.flip, Effect.timeout("5 seconds"));
      yield* serveNodeAgent({ ...served, port });
      assert.deepEqual((yield* agents.held("node-1")).cached.map(({ workspace }) => workspace), ["fs-abc"]);
      assert.deepEqual(asked, ["now", "now"]);
    })
  ));

test("an agent that stops refuses what it is asked of what its node holds as of a tag, held or asked meanwhile, which ends alasio's watch of it, rather than answer that nothing changed, as it would again and again", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const begun = yield* Deferred.make<void>();
      const resumed = yield* Deferred.make<void>();
      // A resume that runs on as the agent stops, which its stop waits for.
      const agent: NodeAgent = { ...here.agent, resume: () => Effect.andThen(Deferred.succeed(begun, undefined), Deferred.await(resumed)) };
      const serving = yield* Scope.make();
      const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent, workspaces: unusedWorkspaces }).pipe(Scope.provide(serving));
      const agents = yield* clientOf(port);
      const tag = holdingsTag(yield* here.agent.holdings);
      // Held by the agent, as nothing changes.
      const held = fetch(`http://127.0.0.1:${port}/holdings`, { headers: { authorization: "Bearer the token", "if-none-match": `"${tag}"` } });
      const resuming = yield* Effect.forkChild(agents.resume("node-1", resumeRequest(RELEASED), 0));
      yield* Deferred.await(begun);
      yield* Effect.sleep("100 millis");
      const stopping = yield* Effect.forkChild(Scope.close(serving, Exit.void));
      const answered = yield* Effect.promise(() => held);
      assert.deepEqual([answered.status, yield* Effect.promise(() => answered.json())], [503, { error: "the node agent is stopping: what its node holds is told by the agent after it" }]);
      yield* Deferred.succeed(resumed, undefined);
      yield* Fiber.join(resuming);
      yield* Fiber.join(stopping);
    })
  ));

test("alasio finds the agents' addresses by listing their pods once for the calls of a second, and anew after it, a restore's choice of its node reading their DaemonSet's count with them", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      let lists = 0;
      let reads = 0;
      // The DaemonSet runs a pod on one more node with each read, as one does while nodes join.
      const agents = yield* agentsOf(here.agent, unusedWorkspaces, () => void (lists += 1), GATEWAY_RELEASE, [], () => (reads += 1));
      const ref = { environment: "main", workspace: "fs-abc" };
      for (let call = 0; call < 3; call += 1) assert.equal(yield* agents.current(ref), null);
      assert.deepEqual(yield* agents.nodes, ["node-1"]);
      for (let call = 0; call < 2; call += 1) assert.deepEqual(yield* agents.releaseNodes, { nodes: ["node-1"], others: [], unready: [], unseen: 0 });
      assert.deepEqual([lists, reads], [2, 1]);
      yield* Effect.sleep("1100 millis");
      assert.equal(yield* agents.current(ref), null);
      assert.deepEqual(yield* agents.releaseNodes, { nodes: ["node-1"], others: [], unready: [], unseen: 1 });
      assert.deepEqual([lists, reads], [4, 2]);
    })
  ));

test("alasio asks the agents all but a restore's choice of its node by their pods alone, so a DaemonSet it cannot read fails none of it", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const agents = yield* agentsOf(here.agent, unusedWorkspaces, () => {}, GATEWAY_RELEASE, [], () => null);
      const ref = { environment: "main", workspace: "fs-abc" };
      assert.equal(yield* agents.current(ref), null);
      assert.deepEqual(yield* agents.nodes, ["node-1"]);
      const refused = yield* Effect.flip(agents.releaseNodes);
      assert.equal(refused._tag, "KubeApiError");
      assert.equal(yield* agents.current(ref), null);
    })
  ));

test("alasio restores nothing through an agent of another release, as one not yet rolled is: its node is chosen by no restore, and its prepare, resume and holdings are never sent; all else it asks as it asks any", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const agents = yield* agentsOf(here.agent, unusedWorkspaces, () => {}, "10.0.9");
      const ref = { environment: "main", workspace: "fs-abc" };
      assert.deepEqual(yield* agents.nodes, ["node-1"]);
      assert.deepEqual(yield* agents.releaseNodes, { nodes: [], others: ["node-1"], unready: [], unseen: 0 });
      const asked = s3.requests.length;
      for (const refused of [
        yield* Effect.flip(agents.prepare("node-1", ref, RELEASED_MANIFEST)),
        yield* Effect.flip(agents.resume("node-1", resumeRequest(RELEASED), 0)),
        yield* Effect.flip(agents.held("node-1")),
      ]) {
        assert.ok(refused._tag === "NodeAgentError" && refused.unsent === true && refused.status === undefined, refused.message);
        assert.match(refused.message, new RegExp(`its agent is of release 10\\.0\\.9, not this gateway's ${GATEWAY_RELEASE.replaceAll(".", "\\.")}$`, "u"));
      }
      assert.equal(s3.requests.length, asked);
      // What every release's agents answer alike, it asks of it.
      assert.equal(yield* agents.current(ref), null);
      assert.ok(s3.requests.length > asked);
    })
  ));

test("alasio counts a node whose agent's pod is not ready, as one starting, crashing, not yet scheduled or on a node that is not Ready is, among the unready, asking it nothing, and the nodes its DaemonSet runs one on of none listed yet", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const starting: V1Pod = { metadata: { name: "node-agent-2", namespace: "alasio", labels: { "app.kubernetes.io/version": GATEWAY_RELEASE } }, spec: { nodeName: "node-2", containers: [] }, status: { podIP: "127.0.0.2", conditions: [{ type: "Ready", status: "False" }] } };
      // One made and not yet scheduled, the node it is to be on named by the affinity its DaemonSet gives it.
      const unscheduled: V1Pod = {
        metadata: { name: "node-agent-3", namespace: "alasio", labels: { "app.kubernetes.io/version": GATEWAY_RELEASE } },
        spec: { containers: [], affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: ["node-3"] }] }] } } } },
        status: { phase: "Pending" },
      };
      // And the DaemonSet runs one on a fourth node, whose old pod is gone and whose new one is not yet made.
      const agents = yield* agentsOf(here.agent, unusedWorkspaces, () => {}, GATEWAY_RELEASE, [starting, unscheduled], () => 4);
      assert.deepEqual(yield* agents.releaseNodes, { nodes: ["node-1"], others: [], unready: ["node-2", "node-3"], unseen: 1 });
      assert.deepEqual(yield* agents.nodes, ["node-1"]);
      const refused = yield* Effect.flip(agents.held("node-2"));
      assert.ok(refused._tag === "NodeAgentError" && refused.unsent === true, refused.message);
    })
  ));

test("alasio has a restored sandbox resumed by its node's agent, or is told why not", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const snapshot = released(s3);
      yield* (yield* agentsOf(here.agent)).resume("node-1", resumeRequest(snapshot), 0);
      assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.slice(-2)), [["resume", CONTAINER], ["resume", OTHER_CONTAINER]]);

      // An agent whose wait ended answers 504.
      const late = new PoliciesNotInForce({ namespace: SESSIONS, pod: POD, ip: POD_IP, reason: "KUBE-ROUTER-FORWARD has no jump of what it sends" });
      const refused = yield* Effect.flip((yield* agentsOf({ ...here.agent, resume: () => Effect.fail(late) })).resume("node-1", resumeRequest(snapshot), 0));
      assert.equal(refused.message, `the node agent of node-1 could not resume main/fs-abc's sandbox: ${late.message}`);
      assert.equal(refused._tag === "NodeAgentError" && refused.status, 504);

      // One restored from a snapshot that holds the session no more answers 410.
      const outlived = new SnapshotOutlived({ environment: "main", workspace: "fs-abc", snapshot: "20261013T000000000Z-00000001", reason: "bayma's state generation is 6, and was 5 as it was saved" });
      const gone = yield* Effect.flip((yield* agentsOf({ ...here.agent, resume: () => Effect.fail(outlived) })).resume("node-1", resumeRequest(snapshot), 0));
      assert.equal(gone._tag === "NodeAgentError" && gone.status, 410);
    })
  ));

test("alasio's calls of an agent carry the trace they are made in, which the agent's spans of what it does for them continue, an operation's among them, which runs on past the call that began it", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const agents = yield* agentsOf(here.agent);
      // Its checkpoint begun by one call and asked after by others, as it runs past the first.
      const held = join(here.releases.dirOf(RELEASE), "hold-checkpoint");
      writeFileSync(held, "");
      const asked = yield* Effect.forkChild(agents.checkpoint("node-1", request("fs-abc")).pipe(withAlasioSpan("test.release")));
      yield* Effect.sync(() => here.releases.calls(RELEASE).some((args) => args.includes("checkpoint"))).pipe(Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: Boolean }));
      rmSync(held);
      yield* Fiber.join(asked);
      const release = endedSpan("test.release");
      const checkpoint = endedSpan("alasio.node_agent.checkpoint");
      assert.equal(checkpoint.spanContext().traceId, release.spanContext().traceId);
      assert.ok(descendsFrom(checkpoint, release));
    }).pipe(Effect.provide(TracingLayer))
  ));

test("alasio's watch of what a node holds, begun by a restore that asked it first, carries none of the restore's trace, as it outlives it", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const agents = yield* agentsOf(here.agent);
      yield* agents.held("node-1").pipe(withAlasioSpan("test.restore"));
      const restore = endedSpan("test.restore");
      // What the node holds changes, as a checkpoint caches its image: the watch is told it, and asks again.
      yield* here.agent.checkpoint(request("fs-abc"));
      const asked = yield* Effect.sync(() => endedNamed("http.server GET").filter((span) => span.attributes["url.path"] === "/holdings")).pipe(
        Effect.repeat({ schedule: Schedule.spaced("10 millis"), until: (spans) => spans.length >= 2 }),
      );
      // Asked by the restore in its trace; by the watch after, in none of it.
      const [first, ...watched] = asked.map((span) => span.spanContext().traceId === restore.spanContext().traceId);
      assert.deepEqual([first, watched.includes(true)], [true, false]);
    }).pipe(Effect.provide(TracingLayer))
  ));

test("alasio waits for a resume as long as reading the images its sandbox was restored from may take, and no longer", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const snapshot = released(s3);
      // Each resume the agent is asked, begun, and ended once the test says, or as it ends.
      let call = { begun: Deferred.makeUnsafe<void>(), ended: Deferred.makeUnsafe<void>() };
      const agents = yield* agentsOf({ ...here.agent, resume: () => Deferred.succeed(call.begun, undefined).pipe(Effect.andThen(Deferred.await(call.ended))) });
      yield* Effect.addFinalizer(() => Deferred.succeed(call.ended, undefined));
      // Of images of 512 MiB together, as a chain whose parent's pages a delta left scattered on a slow store may take to
      // read: 180 s for its pod to run, 30 s for its policies, 128 s to read them at 4 MiB/s, 30 s for bayma's hook, 10 s for
      // runsc's own resume, and 10 s for the pod to accept, 388 s.
      const bytes = 512 * 1024 ** 2;
      yield* Effect.gen(function*() {
        // Past the minute alasio gave any resume, within its own: waited for.
        const slow = yield* Effect.forkChild(agents.resume("node-1", resumeRequest(snapshot), bytes));
        yield* Deferred.await(call.begun);
        yield* TestClock.adjust("387 seconds");
        yield* Deferred.succeed(call.ended, undefined);
        yield* Fiber.join(slow);
        // One that never ends, given up on past its own.
        call = { begun: Deferred.makeUnsafe<void>(), ended: Deferred.makeUnsafe<void>() };
        const stuck = yield* Effect.forkChild(Effect.flip(agents.resume("node-1", resumeRequest(snapshot), bytes)));
        yield* Deferred.await(call.begun);
        yield* TestClock.adjust("388 seconds");
        assert.equal((yield* Fiber.join(stuck)).message, "the node agent of node-1 could not resume main/fs-abc's sandbox: it did not answer within 388 s");
      }).pipe(Effect.provide(TestClock.layer()));
    })
  ));

const abandonRequest: AbandonRequest = { environment: "main", workspace: "fs-abc", namespace: SESSIONS, pod: POD, uid: POD_UID };

/** A process of the test's on `node`, started as runsc would start it, named `argv0`, and the signal that ends it, once one does; killed as the scope closes. */
const runscProcess = (node: Node, argv0: string, args: readonly string[]) =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const started = node.releases.starts(argv0, args);
      const ended = new Promise<NodeJS.Signals | null>((resolve) => started.once("exit", (_code, signal) => resolve(signal)));
      return { pid: started.pid ?? 0, ended, running: () => started.exitCode === null && started.signalCode === null, started };
    }),
    ({ started }) => Effect.sync(() => started.kill("SIGKILL")),
  );

/** The arguments runsc starts the sandbox of the container `id` with on `node`, under `root`, its bundle `bundle`. */
const sandboxArgs = (node: Node, id: string, root = RUNSC_ROOT, bundle = node.releases.bundleOf(id)) => [`--root=${root}`, "--dirty-tracking=wp", "boot", `--bundle=${bundle}`, "--controller-fd=3", id];

/** The arguments runsc starts the gofer of the container `id` with on `node`, which name no id but its bundle's. */
const goferArgs = (node: Node, id: string) => [`--root=${RUNSC_ROOT}`, "--dirty-tracking=wp", "gofer", "--bundle", node.releases.bundleOf(id), "--gofer-mount-confs=lisafs:self"];

test("an abandon kills what runsc runs for the pod's containers, their sandbox, their gofers and runsc's commands, and says what it killed", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      // The pod's first container's sandbox runs them all; each has its gofer; a restore of it waits on them.
      const sandbox = yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, CONTAINER));
      const gofer = yield* runscProcess(here, "runsc-gofer", goferArgs(here, CONTAINER));
      const otherGofer = yield* runscProcess(here, "runsc-gofer", goferArgs(here, OTHER_CONTAINER));
      const restoring = yield* runscProcess(here, "runsc", [`--root=${RUNSC_ROOT}`, "restore", "--image-path=/var/lib/alasio/snapshots/main/fs-abc/s-1", "--bundle", here.releases.bundleOf(CONTAINER), CONTAINER]);
      const byPid = (killed: readonly Killed[]) => killed.toSorted((a, b) => a.pid - b.pid);
      // Each as the node's /proc says it, running as runsc would, its command line copied there
      // once the kernel has set it (FakeReleases.starts). An abandon scanning a real one before
      // then finds no runsc's: one just exec'd, as a process of the container's forks and execs
      // one, which the scan after its kills finds (ABANDON_SCANS).
      for (const each of [sandbox, gofer, otherGofer, restoring]) {
        const said = readFileSync(join(here.releases.procRoot, String(each.pid), "cmdline"), "utf8").split("\0");
        assert.ok(each.running() && said[0]?.startsWith("runsc"), `${each.pid}: ${said.join(" ")}`);
      }
      let killed: readonly Killed[] = [];
      const counted = yield* Effect.promise(() =>
        added("alasio.node_agent.abandons", async () => {
          killed = await Effect.runPromise(here.agent.abandon(abandonRequest));
        })
      );
      assert.deepEqual(counted, { "alasio.node_agent.abandon.outcome=abandoned": 1 });
      assert.deepEqual(byPid(killed), byPid([
        { containerId: CONTAINER, pid: sandbox.pid },
        { containerId: CONTAINER, pid: gofer.pid },
        { containerId: OTHER_CONTAINER, pid: otherGofer.pid },
        { containerId: CONTAINER, pid: restoring.pid },
      ]));
      for (const each of [sandbox, gofer, otherGofer, restoring]) assert.equal(yield* Effect.promise(() => each.ended), "SIGKILL");

      // Asked by alasio, of a pod whose processes are gone, and then of one whose gofer runs on.
      const agents = yield* agentsOf(here.agent);
      assert.deepEqual(yield* agents.abandon("node-1", abandonRequest), []);
      const left = yield* runscProcess(here, "runsc-gofer", goferArgs(here, OTHER_CONTAINER));
      assert.deepEqual(yield* agents.abandon("node-1", abandonRequest), [{ containerId: OTHER_CONTAINER, pid: left.pid }]);
      assert.equal(yield* Effect.promise(() => left.ended), "SIGKILL");
      const refused = yield* Effect.flip(agents.abandon("node-1", { ...abandonRequest, pod: "fs_abc123" }));
      assert.equal(refused._tag === "NodeAgentError" && refused.status, 400);
      const unnamed = yield* Effect.flip(agents.abandon("node-1", { ...abandonRequest, uid: "pod-1" }));
      assert.equal(unnamed._tag === "NodeAgentError" && unnamed.status, 400);
    })
  ));

test("an abandon kills what a process it found forks meanwhile, which a scan after its kills finds, scanning until one kills nothing new", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      // As the agent's first scan returns, the restore it finds forks its gofer, which the
      // scan did not see.
      let fork = false;
      let child: ChildProcess | undefined;
      const scans: number[] = [];
      const here = yield* node("node-1", {
        runsc: (runsc, releases) => ({
          ...runsc,
          processes: (containers) =>
            runsc.processes(containers).pipe(
              Effect.tap((found) =>
                Effect.sync(() => {
                  scans.push(found.length);
                  if (!fork) return;
                  fork = false;
                  child = releases.starts("runsc-gofer", goferArgs(here, CONTAINER));
                })
              ),
            ),
        }),
      });
      yield* Effect.addFinalizer(() => Effect.sync(() => child?.kill("SIGKILL")));
      const restoring = yield* runscProcess(here, "runsc", [`--root=${RUNSC_ROOT}`, "restore", "--image-path=/var/lib/alasio/snapshots/main/fs-abc/s-1", "--bundle", here.releases.bundleOf(CONTAINER), CONTAINER]);
      fork = true;
      const killed = yield* here.agent.abandon(abandonRequest);
      const gofer = child;
      assert.ok(gofer?.pid, "no gofer was forked");
      const ended = new Promise<NodeJS.Signals | null>((resolve) => {
        if (gofer.exitCode !== null || gofer.signalCode !== null) resolve(gofer.signalCode);
        else gofer.once("exit", (_code, signal) => resolve(signal));
      });
      assert.deepEqual(killed, [{ containerId: CONTAINER, pid: restoring.pid }, { containerId: CONTAINER, pid: gofer.pid }]);
      assert.equal(yield* Effect.promise(() => restoring.ended), "SIGKILL");
      assert.equal(yield* Effect.promise(() => ended), "SIGKILL");
      // The first scan found the restore, the second its gofer, and the third, killing nothing new, ended them.
      assert.equal(scans.length, 3);
    })
  ));

test("an abandon kills no process of another pod's container, of a pod of its name made since, of no container's, of another root or bundle, or whose start time has changed since it was found", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      // The node gives the pid of the process `restarting` names to another as the agent finds them.
      let restarting = 0;
      const here = yield* node("node-1", {
        runsc: (runsc, releases) => ({ ...runsc, processes: (containers) => runsc.processes(containers).pipe(Effect.tap(() => Effect.sync(() => releases.restarted(restarting)))) }),
      });
      const OTHER_POD_CONTAINER = "0f".repeat(32);
      const UNKNOWN = "c".repeat(64);
      here.releases.runs(OTHER_POD_CONTAINER, RELEASE, SESSIONS, "fs-other");
      // Of a pod of its namespace and name, but another uid, as one made since is.
      const RECREATED_CONTAINER = "1e".repeat(32);
      here.releases.runs(RECREATED_CONTAINER, RELEASE, SESSIONS, POD, true, [], "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d");
      const spared = [
        yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, OTHER_POD_CONTAINER)),
        yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, RECREATED_CONTAINER)),
        yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, UNKNOWN)),
        yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, CONTAINER, "/run/containerd/runsc/other")),
        yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, CONTAINER, RUNSC_ROOT, here.releases.bundleOf(UNKNOWN))),
        // Its bundle given another flag than --bundle.
        yield* runscProcess(here, "runsc", [`--root=${RUNSC_ROOT}`, `--log=${here.releases.bundleOf(CONTAINER)}`, "events", CONTAINER]),
      ];
      const reused = yield* runscProcess(here, "runsc-gofer", goferArgs(here, OTHER_CONTAINER));
      restarting = reused.pid;
      const gofer = yield* runscProcess(here, "runsc-gofer", goferArgs(here, CONTAINER));
      assert.deepEqual(yield* here.agent.abandon(abandonRequest), [{ containerId: CONTAINER, pid: gofer.pid }]);
      assert.equal(yield* Effect.promise(() => gofer.ended), "SIGKILL");
      // Each would have been killed by now.
      yield* Effect.sleep("200 millis");
      for (const each of [...spared, reused]) assert.ok(each.running(), `${each.pid} runs on`);
    })
  ));

test("an abandon kills through runsc the containers it holds paused, as each of a sandbox restored whole is until its resume, its pod's own first, which ends them all; then what runsc runs for them", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      // The pod's own container, its sandbox's root, listed after the other, as runsc may list them.
      here.releases.rooted(OTHER_CONTAINER);
      for (const id of [CONTAINER, OTHER_CONTAINER]) here.releases.held(id, "paused");
      const gofer = yield* runscProcess(here, "runsc-gofer", goferArgs(here, CONTAINER));
      const otherGofer = yield* runscProcess(here, "runsc-gofer", goferArgs(here, OTHER_CONTAINER));
      const killed = yield* here.agent.abandon(abandonRequest);
      // Killed through runsc, as its shim would kill it, of the release that runs its sandbox: the pod's own, which ended both.
      assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.filter((arg) => !arg.startsWith("--"))), [["kill", OTHER_CONTAINER, "KILL"]]);
      const listed = JSON.parse(readFileSync(join(here.releases.releasesDir, "containers.json"), "utf8")) as Record<string, { status?: string }>;
      assert.deepEqual([listed[CONTAINER]?.status, listed[OTHER_CONTAINER]?.status], ["stopped", "stopped"]);
      // What runsc ran for them that was left, killed as the process of a container ended.
      assert.deepEqual(killed.toSorted((a, b) => a.pid - b.pid), [{ containerId: CONTAINER, pid: gofer.pid }, { containerId: OTHER_CONTAINER, pid: otherGofer.pid }].toSorted((a, b) => a.pid - b.pid));
      for (const each of [gofer, otherGofer]) assert.equal(yield* Effect.promise(() => each.ended), "SIGKILL");
    })
  ));

/** The node's /proc entry of the process of the container's sandbox, as runsc's state names it. */
const sandboxProc = (node: Node, id: string) =>
  join(node.releases.procRoot, String((JSON.parse(readFileSync(join(node.releases.releasesDir, "containers.json"), "utf8")) as Record<string, { pid: number }>)[id]?.pid));

test("an abandon kills through runsc no container whose sandbox died, which runsc lists stopped, and through the current release's runsc one it lists paused whose sandbox is gone as its state is read; then what runsc runs for them", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const OLDER = "20260921.0-eaucoin.7";
      const cases = [
        { said: "listed stopped, its process gone", died: true, reused: undefined, unchecked: false },
        { said: "listed stopped, its pid another's", died: true, reused: "/usr/bin/sleep", unchecked: false },
        { said: "listed paused before it died, its state saying it stopped, its process gone", died: true, reused: undefined, unchecked: true },
        { said: "listed paused before it died, its state saying it stopped, its pid another's", died: true, reused: "/usr/bin/sleep", unchecked: true },
        // As a runsc before 20261102.0-eaucoin.7 says it.
        { said: "listed paused, its state naming its process, which is gone", died: false, reused: undefined, unchecked: false },
      ] as const;
      for (const [index, { said, died, reused, unchecked }] of cases.entries()) {
        const here = yield* node(`node-${index + 1}`, { releases: [RELEASE, OLDER] });
        // Run by the older release, whose sandbox's process is no release's any more.
        for (const id of [CONTAINER, OTHER_CONTAINER]) {
          here.releases.runs(id, OLDER, SESSIONS, POD);
          here.releases.held(id, "paused");
          if (!died) rmSync(sandboxProc(here, id), { recursive: true });
          else {
            here.releases.died(id, reused);
            if (unchecked) here.releases.unchecked(id);
          }
        }
        here.releases.rooted(OTHER_CONTAINER);
        const gofer = yield* runscProcess(here, "runsc-gofer", goferArgs(here, CONTAINER));
        const killed = yield* here.agent.abandon(abandonRequest);
        // The pod's own, which ends both.
        const throughRunsc = died && !unchecked ? [] : [["kill", OTHER_CONTAINER, "KILL"]];
        assert.deepEqual(here.releases.calls(RELEASE).map((args) => args.filter((arg) => !arg.startsWith("--"))), throughRunsc, said);
        assert.deepEqual(here.releases.calls(OLDER), [], said);
        assert.deepEqual(killed, [{ containerId: CONTAINER, pid: gofer.pid }], said);
        assert.equal(yield* Effect.promise(() => gofer.ended), "SIGKILL", said);
      }
    })
  ));

test("an abandon fails, killing nothing, where runsc lists a container paused whose sandbox it cannot tell gone: runsc's state fails, or names a process of no release installed here", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const UNINSTALLED = "20260801.0-eaucoin.1";
      for (const [index, [cause, said]] of ([
        ["fail-state", /^runsc state of 20260921\.0-eaucoin\.8 failed: loading container: reading container metadata file: permission denied$/u],
        ["uninstalled", /^runsc state [0-9a-f]+ of the node's failed: its sandbox runs .*\/20260801\.0-eaucoin\.1\/runsc, of no release installed here$/u],
      ] as const).entries()) {
        const here = yield* node(`node-${index + 1}`);
        for (const id of [CONTAINER, OTHER_CONTAINER]) {
          if (cause === "uninstalled") here.releases.runs(id, UNINSTALLED, SESSIONS, POD);
          here.releases.held(id, "paused");
        }
        if (cause === "fail-state") writeFileSync(join(here.releases.dirOf(RELEASE), "fail-state"), "");
        const sandbox = yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, CONTAINER));
        const refused = yield* Effect.flip(here.agent.abandon(abandonRequest));
        assert.match(refused.message, said);
        assert.deepEqual(here.releases.calls(RELEASE), [], cause);
        // Its sandbox, which runsc holds paused, killed through runsc alone, as its shim would kill it: it runs on.
        assert.ok(sandbox.running(), cause);
      }
    })
  ));

test("an abandon fails, killing no process past runsc, where runsc does not kill a container it holds paused, or holds it paused still after its kill", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      for (const id of [CONTAINER, OTHER_CONTAINER]) here.releases.held(id, "paused");
      const sandbox = yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, CONTAINER));
      for (const [file, said] of [["fail-kill", /runsc kill of .* failed: kill failed: the sandbox is not running/u], ["ignore-kill", /runsc holds the container paused still after its kill/u]] as const) {
        writeFileSync(join(here.releases.dirOf(RELEASE), file), "");
        const refused = yield* Effect.flip(here.agent.abandon(abandonRequest));
        assert.match(refused.message, said);
        rmSync(join(here.releases.dirOf(RELEASE), file));
      }
      // Its sandbox, which runsc holds paused, killed through runsc alone, as its shim would kill it: it runs on.
      assert.ok(sandbox.running());
    })
  ));

test("an abandon whose kill through runsc does not end within its bound fails, its runsc killed, killing no process past runsc, and holds its workspace no longer", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1", {
        runsc: (runsc, releases) => ({
          ...runsc,
          kill: makeRunsc({ releasesDir: releases.releasesDir, containerdDir: releases.containerdDir, root: RUNSC_ROOT, procRoot: releases.procRoot, current: RELEASE, killTimeoutMs: 500 }).kill,
        }),
      });
      for (const id of [CONTAINER, OTHER_CONTAINER]) here.releases.held(id, "paused");
      const sandbox = yield* runscProcess(here, "runsc-sandbox", sandboxArgs(here, CONTAINER));
      const hang = join(here.releases.dirOf(RELEASE), "hang-kill");
      writeFileSync(hang, "");
      const refused = yield* Effect.flip(here.agent.abandon(abandonRequest));
      assert.equal(refused.message, `runsc kill ${CONTAINER} KILL of ${RELEASE} failed: it did not end within 0.5 s`);
      // Its runsc killed as the kill failed.
      const hung = Number(readFileSync(join(here.releases.dirOf(RELEASE), "hung-kill"), "utf8"));
      const gone = () => {
        try {
          process.kill(hung, 0);
          return false;
        } catch {
          return true;
        }
      };
      for (const deadline = Date.now() + 5000; !gone() && Date.now() < deadline;) yield* Effect.sleep("20 millis");
      assert.ok(gone(), `the runsc kill ${hung} runs on`);
      // Its sandbox, which runsc holds paused, killed through runsc alone, as its shim would kill it: it runs on.
      assert.ok(sandbox.running());

      // Its workspace held no longer: its next abandon runs, and ends it.
      rmSync(hang);
      yield* here.agent.abandon(abandonRequest);
      assert.equal(yield* Effect.promise(() => sandbox.ended), "SIGKILL");
    })
  ));

test("a fail-load is let take longer than a kill and than the 10 s the Sentry waits for the loads it ends to end, and fails, its runsc killed, only past its own bound", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      writeFileSync(join(here.releases.dirOf(RELEASE), "fail-load-ms"), "700");
      const options = { releasesDir: here.releases.releasesDir, containerdDir: here.releases.containerdDir, root: RUNSC_ROOT, procRoot: here.releases.procRoot, current: RELEASE };
      assert.ok(FAIL_LOAD_TIMEOUT_MS > 10_000 && FAIL_LOAD_TIMEOUT_MS > KILL_TIMEOUT_MS);
      // Longer than a kill may take: ended, as runsc says.
      assert.equal(yield* makeRunsc({ ...options, killTimeoutMs: 500 }).failLoad(RELEASE, CONTAINER, "the test ends it"), 1);
      // Past its own bound: failed.
      const refused = yield* Effect.flip(makeRunsc({ ...options, failLoadTimeoutMs: 300 }).failLoad(RELEASE, CONTAINER, "the test ends it"));
      assert.equal(refused.message, `runsc fail-load ${CONTAINER} of ${RELEASE} failed: it did not end within 0.3 s`);
    })
  ));

test("runsc's resume of a container not done within its bound fails, uninterruptible as the agent runs it or not", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const hold = join(here.releases.dirOf(RELEASE), "hold-resume");
      writeFileSync(hold, "");
      const runsc = makeRunsc({ releasesDir: here.releases.releasesDir, containerdDir: here.releases.containerdDir, root: RUNSC_ROOT, procRoot: here.releases.procRoot, current: RELEASE });
      const refused = yield* Effect.flip(Effect.uninterruptible(runsc.resume(RELEASE, CONTAINER, 300)));
      assert.equal(refused.message, `runsc resume ${CONTAINER} of ${RELEASE} failed: it did not end within 0.3 s`);
      rmSync(hold);
      yield* runsc.resume(RELEASE, CONTAINER, 5000);
    })
  ));

test("as the agent stops, an operation it runs is let end before what it runs in is closed", () =>
  Effect.gen(function*() {
    const scope = yield* Scope.make();
    const operations = yield* makeOperations<string, never>(scope, () => ({ status: 500, error: "failed" }));
    const done: string[] = [];
    yield* operations.start("main/fs-abc", Effect.sleep("100 millis").pipe(Effect.andThen(Effect.sync(() => done.push("saved"))), Effect.as("saved")));
    yield* Scope.close(scope, Exit.void);
    assert.deepEqual(done, ["saved"]);
  }).pipe(Effect.runPromise));

test("the agent runs as its own process from its environment, and stops when told", async () => {
  const s3 = await startFakeS3({ bucket: "snapshots", region: "us-east-1", ...CREDENTIALS });
  // Its socket and tokens in /tmp, as the node's /run is not the test's to write.
  const runDir = mkdtempSync(join("/tmp", "alasio-agent-"));
  // A cluster whose API server refuses it, as its pods' watches are not what is tried.
  writeFileSync(join(runDir, "kubeconfig"), JSON.stringify({ "current-context": "node", clusters: [{ name: "node", cluster: { server: "http://127.0.0.1:9" } }], contexts: [{ name: "node", context: { cluster: "node", user: "node" } }], users: [{ name: "node", user: {} }] }));
  const env = {
    KUBECONFIG: join(runDir, "kubeconfig"),
    ALASIO_NODE_AGENT_RUN_DIR: runDir,
    PATH: process.env["PATH"],
    NODE_NAME: "node-1",
    POD_IP: "127.0.0.1",
    ALASIO_NODE_AGENT_TOKEN: "the token",
    ALASIO_GVISOR_RELEASE: RELEASE,
    ALASIO_BACKGROUND_READ_SECONDS: "600",
    ALASIO_LOADING_STALL_SECONDS: "90",
    S3_ENDPOINT: s3.endpoint,
    S3_REGION: "us-east-1",
    S3_BUCKET: "snapshots",
    AWS_ACCESS_KEY_ID: CREDENTIALS.accessKeyId,
    AWS_SECRET_ACCESS_KEY: CREDENTIALS.secretAccessKey,
  };
  const start = (environment: NodeJS.ProcessEnv) => {
    const agent = spawn(process.execPath, [join(import.meta.dirname, "../src/program.ts"), "node-agent"], { env: environment, stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    agent.stdout.on("data", (chunk: Buffer) => (output += chunk.toString()));
    agent.stderr.on("data", (chunk: Buffer) => (output += chunk.toString()));
    const exited = new Promise<number | null>((resolve) => agent.once("exit", resolve));
    return { agent, exited, output: () => output };
  };
  try {
    const { NODE_NAME: _node, ...unnamed } = env;
    const refused = start(unnamed);
    assert.equal(await refused.exited, 1);
    assert.match(refused.output(), /NODE_NAME/u);
    // A test's timings, where given, whole and positive, looked at no more often than every 100 ms, its load wait in whole seconds.
    for (const timings of ['{"pollMs":10}', '{"floorMs":0}', '{"stallMs":1.5}', '{"latestMs":0}', '{"loadWaitSeconds":0.5}', "fast"]) {
      const untimed = start({ ...env, ALASIO_LOADING_SAVE_TEST_TIMINGS: timings });
      assert.equal(await untimed.exited, 1, timings);
      assert.match(untimed.output(), /ALASIO_LOADING_SAVE_TEST_TIMINGS/u, timings);
    }

    const running = start(env);
    const holdings = await (async () => {
      for (;;) {
        const response = await fetch(`http://127.0.0.1:${NODE_AGENT_PORT}/holdings`, { headers: { authorization: "Bearer the token" } }).catch(() => null);
        if (response) return response.json();
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
    })();
    assert.deepEqual(holdings, { node: "node-1", releases: [], cached: [] });
    // And the bucket, to its node, on its pod's address: refusing what no restore's token signs.
    const unsigned = await fetch(`http://127.0.0.1:${STORE_PROXY_PORT}/snapshots/main/fs-abc/current.json`);
    assert.equal(unsigned.status, 403);
    assert.match(await unsigned.text(), /<Code>AccessDenied<\/Code>/u);
    // And on its socket, only root's.
    assert.equal((statSync(join(runDir, "store.sock")).mode & 0o777).toString(8), "600");
    running.agent.kill("SIGTERM");
    assert.equal(await running.exited, 0);
    assert.match(running.output(), /\[node-agent\] the node agent of node-1 serves on port 8484, and the snapshots bucket to its node on 127\.0\.0\.1:8485, its cache within 5368709120 bytes/u);
    assert.ok(!existsSync(join(runDir, "store.sock")));
  } finally {
    await s3.close();
    rmSync(runDir, { recursive: true, force: true });
  }
});

test("a manifest whose names, images' digests or files' paths are not the agent's, whose size is not its images', or which names another workspace, is no snapshot, and nothing is written outside the cache", () =>
  withBucket(({ s3, node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const taken = yield* here.agent.checkpoint(request("fs-abc"));
      const outside = join(here.cacheDir, "..", "escaped");
      const corrupted = (manifest: Record<string, unknown>) =>
        Effect.gen(function*() {
          s3.objects.set("main/fs-abc/current.json", Buffer.from(JSON.stringify(manifest)));
          rmSync(join(here.cacheDir, "main", "fs-abc"), { recursive: true, force: true });
          return failure(yield* Effect.exit(preparing(here.agent, { environment: "main", workspace: "fs-abc" })));
        });
      const [image] = taken.layers;
      assert.ok(image);
      const [file] = image.files;
      for (const manifest of [
        { ...taken, layers: [{ ...image, files: [{ ...file, path: "../../escaped" }] }] },
        { ...taken, layers: [{ ...image, files: [{ ...file, path: "/etc/escaped" }] }] },
        { ...taken, layers: [{ ...image, digest: "../../escaped" }] },
        { ...taken, layers: [] },
        { ...taken, snapshot: "../../escaped" },
        { ...taken, environment: "../escaped" },
        // Smaller than its images, so the disk would be made too little room for them.
        { ...taken, bytes: 1 },
      ]) {
        assert.match(yield* corrupted(manifest), /is not a manifest/u);
      }
      assert.match(yield* corrupted({ ...taken, workspace: "fs-other" }), /names main\/fs-other/u);
      assert.equal(existsSync(outside), false);
      assert.equal(existsSync("/etc/escaped"), false);
    })
  ));

test("the node's cache builds no path but of the names the agent gives", () => {
  const cache = makeSnapshotCache({ root: "/var/lib/alasio/snapshots", budget: 1, graceMs: 0 });
  assert.equal(cache.image("main", "fs-abc", D1), `/var/lib/alasio/snapshots/main/fs-abc/layers/${D1}`);
  for (const [environment, workspace, digest] of [["..", "fs-abc", D1], ["main", "../x", D1], ["main", "fs-abc", "../../x"], ["main", "fs-abc", ".x"]] as const) {
    assert.throws(() => cache.image(environment, workspace, digest), /names no/u);
  }
  assert.throws(() => cache.stage("main", "fs-abc", "../../x"), /names no/u);
});

test("a checkpoint is taken under the release that runs the container, whatever runs its pod's RuntimeClass now, and of no container but the named pod's", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const older = "20260801.0-eaucoin.1";
      const here = yield* node("node-1", { releases: [RELEASE, older] });
      // Started before the release was bumped, the pod's sandbox runs the release before.
      here.releases.runs(CONTAINER, older, SESSIONS, POD);
      const taken = yield* here.agent.checkpoint(request("fs-abc"));
      assert.equal(taken.release, older);
      assert.equal(here.releases.calls(older).filter(([, , command]) => command === "checkpoint").length, 1);
      assert.deepEqual(here.releases.calls(RELEASE).filter(([, , command]) => command === "checkpoint"), []);
      // Another pod's container is refused, as is one no release runs.
      here.releases.runs(OTHER_CONTAINER, RELEASE, SESSIONS, "fs-other");
      assert.match(failure(yield* Effect.exit(here.agent.checkpoint(request("fs-abc", OTHER_CONTAINER)))), /is not of the pod alasio-sessions\/fs-abc123, but of alasio-sessions\/fs-other/u);
      assert.match(failure(yield* Effect.exit(here.agent.resume(resumeRequest(RELEASED)))), /is not of the pod alasio-sessions\/fs-abc123/u);
      assert.match(failure(yield* Effect.exit(here.agent.checkpoint({ ...request("fs-abc", "c".repeat(64)), pod: "fs-abc124" }))), /container does not exist/u);
    })
  ));

test("the agent's API attaches, detaches, reads and writes a workspace's files as its workspaces say, refusing as they refuse", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const at = workspacesNode();
      yield* Effect.addFinalizer(() => Effect.sync(at.done));
      at.files("fs-abc123");
      at.pod("pool-0");
      const { port } = yield* serveNodeAgent({ port: 0, host: "127.0.0.1", token: "the token", agent: here.agent, workspaces: at.workspaces });
      const call = (method: string, path: string, body?: string) =>
        Effect.promise(() => fetch(`http://127.0.0.1:${port}${path}`, { method, headers: { authorization: "Bearer the token" }, ...(body === undefined ? {} : { body }) }));
      const json = (value: unknown) => JSON.stringify(value);
      assert.equal((yield* call("POST", "/attach", json({ environment: "main", workspace: "fs-abc123", pod: "pool-0", token: "binding", env: {} }))).status, 204);
      assert.equal((yield* call("POST", "/attach", json({ environment: "main", workspace: "fs-abc123", pod: "pool-0", token: "binding", env: {} }))).status, 409);
      assert.equal((yield* call("POST", "/attach", json({ environment: "main", workspace: "fs-abc123" }))).status, 400);
      assert.equal((yield* call("PUT", "/files/main/fs-abc123?path=home/.alasio/received/1/note.txt", "hello")).status, 204);
      const read = yield* call("GET", "/files/main/fs-abc123?path=home/.alasio/received/1/note.txt&max=100");
      assert.deepEqual([read.status, yield* Effect.promise(() => read.text())], [200, "hello"]);
      assert.equal((yield* call("GET", "/files/main/fs-abc123?path=home/.alasio/received/1/note.txt&max=2")).status, 413);
      assert.equal((yield* call("GET", "/files/main/fs-abc123?path=../../etc/passwd")).status, 400);
      // Refused for a moment, as while its node's mount is handed over, saying when to ask again.
      at.pod("pool-1");
      at.storage.mounted = false;
      const notYet = yield* call("POST", "/attach", json({ environment: "main", workspace: "fs-abc123", pod: "pool-1", token: "binding", env: {} }));
      assert.deepEqual([notYet.status, notYet.headers.get("retry-after")], [503, "2"]);
      at.storage.mounted = true;
      at.running.add("container-0");
      assert.equal((yield* call("POST", "/detach", json({ namespace: "main", pod: "pool-0", containerIds: ["container-0"] }))).status, 409);
      at.running.delete("container-0");
      assert.equal((yield* call("POST", "/detach", json({ namespace: "main", pod: "pool-0", containerIds: ["container-0"] }))).status, 204);
      assert.deepEqual(at.mounts, []);
    })
  ));

test("alasio attaches and detaches a workspace through the node's agent, and reads and writes its files through any, the bytes as they are", () =>
  withBucket(({ node }) =>
    Effect.gen(function*() {
      const here = yield* node("node-1");
      const at = workspacesNode();
      yield* Effect.addFinalizer(() => Effect.sync(at.done));
      at.files("fs-abc123");
      at.pod("pool-0");
      const agents = yield* agentsOf(here.agent, at.workspaces);
      const ref = { environment: "main", workspace: "fs-abc123" };
      yield* agents.attach("node-1", { ...ref, pod: "pool-0", token: "binding", env: {} });
      const again = yield* Effect.flip(agents.attach("node-1", { ...ref, pod: "pool-0", token: "binding", env: {} }));
      assert.equal(again._tag === "NodeAgentError" && again.status, 409);
      // A free pod of a harness pool given its binding through its node's agent, once.
      at.pod("harness-codex-0", "alasio");
      const binding = { namespace: "alasio", pod: "harness-codex-0", uid: process.getuid?.() ?? 1000, gid: process.getgid?.() ?? 1000, binding: "{\"conversationId\":\"telegram:41\"}" };
      yield* agents.bindFree("node-1", binding);
      assert.equal(readFileSync(join(at.attachRoot, "alasio", "harness-codex-0", "binding.json"), "utf8"), binding.binding);
      const bound = yield* Effect.flip(agents.bindFree("node-1", binding));
      assert.equal(bound._tag === "NodeAgentError" && bound.status, 409);
      // What is attached on it, through its node's agent, reachable until its mount is not.
      assert.deepEqual(yield* agents.attachments("node-1"), [{ namespace: "main", pod: "pool-0", reachable: true }]);
      at.unreachable.add("main/pool-0");
      assert.deepEqual(yield* agents.attachments("node-1"), [{ namespace: "main", pod: "pool-0", reachable: false }]);
      at.unreachable.delete("pool-0");
      const bytes = Uint8Array.from([0, 255, 10, 13, 128]);
      yield* agents.writeFile(ref, "home/.alasio/received/1/blob", bytes);
      assert.deepEqual(yield* agents.readFile(ref, "home/.alasio/received/1/blob", 100), bytes);
      const tooLarge = yield* Effect.flip(agents.readFile(ref, "home/.alasio/received/1/blob", 2));
      assert.equal(tooLarge._tag === "NodeAgentError" && tooLarge.status, 413);
      // Refused for a moment, as while its node's mount is handed over: its status, and when the agent asked to be asked again.
      at.storage.mounted = false;
      const notYet = yield* Effect.flip(agents.createWorkspace({ environment: "main", workspace: "fs-later" }, 1024 ** 3));
      assert.deepEqual(notYet._tag === "NodeAgentError" && [notYet.status, notYet.retryAfter], [503, "2"]);
      at.storage.mounted = true;
      at.running.add("container-0");
      // Its bayma told to go on with its stop, through its node's agent; another pod's bayma not:
      // a pool's pod of the sessions' namespace, its directory kubelet made.
      at.pod("pool-0", "alasio-sessions");
      at.annotations.set("container-0", { "io.kubernetes.cri.sandbox-namespace": "alasio-sessions", "io.kubernetes.cri.sandbox-name": "pool-0", "io.kubernetes.cri.container-name": "bayma" });
      const hook = ["bayma", "sandbox-hook", "stop", "--state-dir", "/attach/ws/home/.bayma"];
      yield* agents.stop("node-1", { namespace: "alasio-sessions", pod: "pool-0", containerId: "container-0", hook });
      assert.deepEqual(at.execs, [`r container-0 ${hook.join(" ")}`]);
      const notItsPod = yield* Effect.flip(agents.stop("node-1", { namespace: "alasio-sessions", pod: "pool-1", containerId: "container-0", hook }));
      assert.equal(notItsPod._tag === "NodeAgentError" && notItsPod.status, 403);
      const running = yield* Effect.flip(agents.detach("node-1", "main", "pool-0", ["container-0"]));
      assert.equal(running._tag === "NodeAgentError" && running.status, 409);
      at.running.delete("container-0");
      yield* agents.detach("node-1", "main", "pool-0", ["container-0"]);
      assert.deepEqual(at.mounts, []);
      // A workspace made through any agent, its quota read back; one that has none, none.
      const made = { environment: "main", workspace: "fs-made" };
      yield* agents.createWorkspace(made, 5 * 1024 ** 3);
      assert.deepEqual(yield* agents.quota(made), { capacityBytes: 5 * 1024 ** 3, usedBytes: 12 * 1024 ** 2 });
      const refusedMade = yield* Effect.flip(agents.createWorkspace({ environment: "main", workspace: "../etc" }, 1024));
      assert.equal(refusedMade._tag === "NodeAgentError" && refusedMade.status, 400);
      // Cloned, and deleted, through any agent.
      const fork = { environment: "main", workspace: "fs-fork" };
      yield* agents.cloneWorkspace(made, fork, 1024 ** 3);
      assert.deepEqual((yield* agents.quota(fork))?.capacityBytes, 1024 ** 3);
      assert.deepEqual(yield* agents.listWorkspaces("main"), ["fs-abc123", "fs-fork", "fs-made"]);
      // The environments it holds workspaces of, through any agent.
      assert.deepEqual(yield* agents.listEnvironments, ["main"]);
      yield* agents.removeWorkspace(fork);
      assert.equal(yield* agents.quota(fork), null);
      // The snapshot one was released into, with its manifest, recorded and read back through any agent, and cleared.
      const snapshot = "20261017T120000000Z-0000000a";
      const into = { snapshot, release: RELEASE, manifest: { ...RELEASED_MANIFEST, workspace: "fs-made", snapshot } };
      assert.equal(yield* agents.released(made), null);
      yield* agents.setReleased(made, into);
      assert.deepEqual(yield* agents.released(made), into);
      yield* agents.setReleased(made, null);
      assert.equal(yield* agents.released(made), null);
      const unrecorded = yield* Effect.flip(agents.setReleased(fork, { ...into, manifest: { ...into.manifest, workspace: "fs-fork" } }));
      assert.equal(unrecorded._tag === "NodeAgentError" && unrecorded.status, 404);
      // Nor into another workspace's snapshot.
      const another = yield* Effect.flip(agents.setReleased(made, { ...into, manifest: { ...into.manifest, workspace: "fs-abc123" } }));
      assert.equal(another._tag === "NodeAgentError" && another.status, 400);
    })
  ));

test("what a checkpoint's summary says of its save, its copy-on-write, its pre-copy and its pages is said as span attributes, a nested map's keys one level down, every number, boolean and string but what it says null, empty or of its lists, whatever keys runsc adds", () => {
  assert.deepEqual(summaryAttributes({
    schema: 1,
    image: { digest: "d", layers: ["a"] },
    save: { pause_ms: 2.5, prepare_save_ms: { tmpfs: 0.5, "9p": 1 }, split_fs_ms: null, a_new_phase_ms: 0.25 },
    cow: { fallback: "", freeze_ms: 0.75, staging_peak_bytes: 8388608, release: { aborted: true, resumed_after_abort_ms: 3 } },
    precopy: { rounds: 2, stop: "converged", converged: true },
    pages: { written_bytes: 4096, extents: [1, 2] },
  }), {
    "alasio.snapshot.summary.save.pause_ms": 2.5,
    "alasio.snapshot.summary.save.prepare_save_ms.tmpfs": 0.5,
    "alasio.snapshot.summary.save.prepare_save_ms.9p": 1,
    "alasio.snapshot.summary.save.a_new_phase_ms": 0.25,
    "alasio.snapshot.summary.cow.freeze_ms": 0.75,
    "alasio.snapshot.summary.cow.staging_peak_bytes": 8388608,
    "alasio.snapshot.summary.cow.release.aborted": true,
    "alasio.snapshot.summary.cow.release.resumed_after_abort_ms": 3,
    "alasio.snapshot.summary.precopy.rounds": 2,
    "alasio.snapshot.summary.precopy.stop": "converged",
    "alasio.snapshot.summary.precopy.converged": true,
    "alasio.snapshot.summary.pages.written_bytes": 4096,
  });
  assert.deepEqual(summaryAttributes(null), {});
  assert.deepEqual(summaryAttributes({ save: null, cow: [1] }), {});
});
