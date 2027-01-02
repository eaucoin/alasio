/**
 * alasio, end to end, as its operator runs it: installed and started by its command line
 * from its npm package (./harness.ts), driven through the Telegram stand-in as its
 * operator drives it, its sessions' confinement checked from inside them, its own code
 * paths run in its pod with its ServiceAccount, its telemetry looked for in its lake and
 * where the installation's goes, its workspaces' JuiceFS put through file operations, crashes and a
 * restore (./workspace-storage.ts), its sessions released idle into whole-sandbox snapshots and
 * restored from them, its Neon through crashes and losses (neon/test/stack.ts), an
 * installation of the release before upgraded to it with what it holds, by the cut-over the
 * box runs (upgrades/), and removed, with all it keeps, by its command line at the end.
 *
 *   ALASIO_E2E_AGENTS=2 bun run test:e2e
 */
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { request as httpsRequest } from "node:https";
import { connect } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, afterEach, before, describe, test, type TestContext } from "node:test";

import type { CoreV1Event, KubernetesObject, V1ConfigMap, V1CronJob, V1DaemonSet, V1Deployment, V1Job, V1Lease, V1Node, V1ObjectMeta, V1Pod, V1PodSpec, V1PodTemplateSpec, V1RuntimeClass, V1Secret, V2HorizontalPodAutoscaler } from "@kubernetes/client-node";
import pg from "pg";

import { memoryBytes } from "../../cli/src/capacity.ts";
import type { KindName } from "../../cli/src/kube/api.ts";
import { selectorOf } from "../../cli/src/kube/rollout.ts";
import { componentName, NAMESPACE, neonName, RELEASE, selectorLabels } from "../../cli/src/manifests/common.ts";
import { GATEWAY, GATEWAY_COMPONENT, GATEWAY_PORT, WORKSPACE_MOUNT } from "../../cli/src/manifests/sandbox-gateway.ts";
import { pageserverName } from "../../cli/src/manifests/neon.ts";
import { environmentAccess } from "../../cli/src/manifests/log.ts";
import type { ScaledObject } from "../../cli/src/manifests/scalers.ts";
import { WEBHOOK, WEBHOOK_HEALTH_PORT } from "../../cli/src/manifests/webhook.ts";
import { neonStack } from "../../neon/test/stack.ts";
import { ACTIVE_ANNOTATION, FROZEN_BY_ANNOTATION, RELEASING_ANNOTATION, TIER_ANNOTATION } from "../../src/binder/bindings.ts";
import { BINDING_LABEL, FREE_LABEL, keyHash, leaseName, POOL_LABEL } from "../../src/binder/names.ts";
import { SESSION_FS_ENVIRONMENTS_TOML } from "../../src/codex/sessionfs.ts";
import { GAP_BINS_MS, SAMPLE_IDLE_GAPS } from "../../src/gateway/gaps.ts";
import { SESSION_FS_CLAUDE_TOOLS } from "../../src/harness/claude/sessionfs.ts";
import { GATEWAY_RESTART_MS } from "../../src/sandbox/gateway-passing.ts";
import { TOKEN_TTL_MS } from "../../src/sandbox/gateway-client.ts";
import { sessionKey } from "../../src/sandbox/names.ts";
import type { Manifest } from "../../src/node-agent/agent.ts";
import { NODE_PATH } from "../../src/node-agent/host.ts";
import { RECEIVED_IN_SESSION } from "../../src/telegram/files.ts";
import { STANDBY_ANNOTATION, STANDBY_LABEL, STANDBY_SOCKETS, standbySocket } from "../../src/kube/sandbox-shape.ts";
import { STANDBY_AFTER_MS } from "../../src/gateway/standbys.ts";
import { GVISOR_RELEASE_ANNOTATION, GVISOR_RUNTIME_CLASS_LABELS, SANDBOX_IMAGE } from "../../cli/src/cluster/k3s.ts";
import { describeNodeStep, gvisorReleases, NODE_PINS } from "../../cli/src/cluster/node.ts";
import {
  ATTACH_ROOT,
  CONTAINERD,
  frozenDir,
  goferOf,
  GVISOR_RELEASES,
  gvisorDirectory,
  gvisorHandler,
  gvisorRuntimeClass,
  LOAD_WAIT_WATCHDOG_MARGIN_SECONDS,
  LOADING_SAVE_TEST_TIMINGS_VARIABLE,
  MOUNT_RESTARTS,
  NODE_AGENT_PORT,
  NODE_AGENT_RUN_DIR,
  NODE_AGENT_TOKEN_VARIABLE,
  RECLAIM_KEEP_BYTES,
  restoresIntoStandby,
  RUNSC_ROOT,
  SAVE_HOOK_SECONDS,
  SNAPSHOT_CACHE_DIR,
  STORE_PROXY_PORT,
  UNSYNCED_DOWNLOAD_BYTES,
  WORKSPACES_ROOT,
} from "../../src/node-agent/names.ts";
import { runscFlags } from "../../src/node-agent/runsc.ts";
import { RESEND_WITHIN_MS } from "../../src/node-agent/s3.ts";
import { alasios } from "../../src/node-agent/swap.ts";
import type { NetMode } from "../../src/sandbox/index.ts";
import { BACKGROUND_REPORT, ANSWER as CLAUDE_ANSWER } from "./claude-stand-in.ts";
import { ANSWER } from "./codex-stand-in.ts";
import { bindBranchSession, bindInBranch, mainSandboxService, sandboxService, serviceLogs, servesBranch } from "./sandbox-service.ts";
import type { ReleaseSeen } from "./claude-mcp-release.ts";
import type { FolderBaymaSeen } from "./folder-bayma.ts";
import type { FolderRestartSeen } from "./folder-gateway-restart.ts";
import type { FolderReplsRead, FolderReplsSet, FolderRunaway, FolderRuntimes, FolderUnzipped } from "./folder-repl.ts";
import {
  AGENTS,
  alasio,
  alasioWaking,
  BIG_REPL_MEBIBYTES,
  alasioOk,
  alasioOkWith,
  alasioRunning,
  bindSession,
  boundPodOf,
  CLUSTER,
  cutOver,
  describeAlasioWaking,
  gatewayCall,
  inCutOverRecord,
  dumpClusterState,
  ESTARGZ,
  type Forward,
  HOST_PROFILE,
  HOST_USER,
  inAlasio,
  inAlasioContainer,
  inNodeAgent,
  inSession,
  inShard,
  KEEP,
  kube,
  lakeQuery,
  mainKeyToken,
  mainToken,
  nodeAgents,
  onNode,
  OTHER_OPERATOR,
  paths,
  podDeletions,
  PREVIOUS,
  recordSession,
  releasesPodsRun,
  releasesSnapshotsName,
  ref,
  restartNodeContainer,
  RELEASE_AFTER_SECONDS,
  FROZEN_HOLD_MAX_SECONDS,
  HOLD_FROZEN_SECONDS,
  SOAK_OPERATORS,
  SOAK_SECONDS,
  ARTIFACTS,
  LIVE_EVERY_SECONDS,
  RESTORE_READS,
  runCronJob,
  SESSIONS,
  setUp,
  inContainer,
  reachability,
  TARGET,
  tearDown,
} from "./harness.ts";
import type { ListedExport } from "./otlp-sink.ts";
import type { ReplFilled, ReplSeen, ReplSet, ReplSummed } from "./session-repl.ts";
import type { RoundtripSeen } from "./session-roundtrip.ts";
import type { Corrupted, Outlived, Released } from "./snapshot-bucket.ts";
import { OTLP, STAND_INS, TELEGRAM, TELEGRAM_BRANCH, urlOf } from "./stand-ins.ts";
import { forward, operator, throughForward } from "./operator.ts";
import type { CallsListing, RecordedCall } from "./telegram-stub.ts";
import { workspaceStorage } from "./workspace-storage.ts";

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
/** Runs Node code in alasio's container, as reachability runs it. */
const inAlasioNode = (code: string) => inAlasioContainer(["node", "-e", code]);

/** A bayma for folders other than this release's, as a later release may pin, whose instance refuses a snapshot this release's took. */
const OTHER_BAYMA = { repository: "ghcr.io/eaucoin/bayma", tag: "0.14.2", digest: "sha256:5a9a731371d083cae815c6f27c5eb0147e1e77fac400544285f8416047ba4109" } as const;
/** The host profile's namespace, where folder workspaces' bayma run. */
const HOST_NAMESPACE = "alasio-host";

// What the cluster was doing is said as something of the run fails, while the cluster is
// as it failed it: before the tests that follow change it, or remove it.
before(async () => {
  try {
    await setUp();
  } catch (error) {
    await dumpClusterState();
    throw error;
  }
}, { timeout: 120 * 60_000 });

/** Whether the test of the context `t` failed, as Node says on it once the test has run. */
const failed = (t: object): boolean => "passed" in t && t.passed === false;
/** The tests the cluster's state was said for as they failed, by their full names. */
const stateSaid = new Set<string>();
/**
 * What the cluster was doing as the test of the context `t` failed, said once for it: by a
 * suite's afterEach that changes the cluster after a failure, before it does, as Node runs a
 * suite's afterEach before those of the suites around it; by this one otherwise.
 */
async function sayStateOfFailure(t: { readonly fullName: string }): Promise<void> {
  if (!failed(t) || stateSaid.has(t.fullName)) return;
  stateSaid.add(t.fullName);
  await dumpClusterState();
}

afterEach(sayStateOfFailure);

after(async () => {
  await tearDown();
}, { timeout: 30 * 60_000 });

/**
 * What alasio keeps upgraded from the release before, a scenario at a time: its seed, run on
 * an installation of that release (./harness.ts), and its check, run once the installation is
 * upgraded to this checkout by the cut-over the box runs (cutOver). A change an installation
 * is upgraded to adds the scenario that proves it keeps what that installation holds.
 */
interface Scenario {
  /** What the seed makes, on the release before. */
  readonly seeds: string;
  readonly seed: (t: TestContext) => Promise<void>;
  /** What the check proves is kept, upgraded. */
  readonly keeps: string;
  readonly check: (t: TestContext) => Promise<void>;
}

/** Whether `call` asks Telegram who the bot is, as alasio does as it starts, and nothing else of it does after. */
const asksWhoItsBotIs = (call: RecordedCall) => call.method === "getMe";

/** Whether `call` is the answer of a turn on Codex, the stand-in's, in the chat `chat`, the operator's unless given. */
const answered = (call: RecordedCall, chat?: number) =>
  call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER && (chat === undefined || Number(call.payload.chat_id) === chat);

/** Whether `call` delivers something of a turn: its reply, which is rich, or its status message, or an edit of it, which says the harness works or waits. */
const deliversATurn = (call: RecordedCall) =>
  call.method === "sendRichMessage" ||
  ((call.method === "sendMessage" || call.method === "editMessageText") && / is (working|waiting on) /u.test(String(call.payload.text ?? "")));

/**
 * The buckets of the object store an object is put in, by the place the gateways make each
 * (cli/src/manifests/object-store.ts): Neon's, the backups', workspace storage's and the
 * snapshots'; and the Secret of each one's writer's keys, and those keys' names.
 */
const PROBED_BUCKETS = ["neon", "backups", "workspaces", "snapshots"] as const;
const WRITERS: Record<(typeof PROBED_BUCKETS)[number], readonly [secret: string, id: string, key: string]> = {
  neon: [neonName("safekeeper"), "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"],
  backups: [neonName("s3-backups"), "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"],
  workspaces: [componentName("workspaces-juicefs"), "access-key", "secret-key"],
  snapshots: [componentName("snapshots"), "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"],
};
/**
 * Shell, of the bucket "$1", through a gateway, that puts 6 MiB at .alasio-e2e/upgrade-probe, and that reads it back: its
 * SHA-256 either way. Each bucket's in a file of its own, as every bucket's runs at once in the one container.
 */
const PROBE_PUT = 'head -c 6291456 /dev/urandom >"/tmp/probe-$1" && aws s3api --endpoint-url http://127.0.0.1:8333 put-object --bucket "$1" --key .alasio-e2e/upgrade-probe --body "/tmp/probe-$1" >/dev/null && sha256sum "/tmp/probe-$1" | cut -c1-64';
const PROBE_GET = 'aws s3api --endpoint-url http://127.0.0.1:8333 get-object --bucket "$1" --key .alasio-e2e/upgrade-probe "/tmp/probe-$1" >/dev/null && sha256sum "/tmp/probe-$1" | cut -c1-64';
/**
 * `script` run of each probed bucket, in a gateway's pod beside it, as the bucket's writer, with the aws CLI of its lifecycle
 * container: what it printed of each, trimmed. One bucket at a time: each aws CLI, Python with botocore's models loaded, holds
 * tens of MiB as it runs, charged to the lifecycle container beside what runs there, under its 256Mi limit; four at once
 * overran it, and the kernel killed one of them (137, the container's OOM event).
 */
const inEveryBucket = async (script: string) => {
  const gateway = await kube.runningPod(NAMESPACE, componentName("seaweedfs"));
  const made = (await kube.get<V1Deployment>(ref("Deployment", componentName("seaweedfs"), NAMESPACE)))?.spec?.template.spec?.containers.find(({ name }) => name === "buckets")?.command?.[2] ?? "";
  // The buckets the gateways make, Neon's, the lake's, the backups', workspace storage's and the snapshots', in that order.
  const [neon, , backups, workspaces, snapshots] = /for bucket in ([^;]+); do/u.exec(made)?.[1]?.split(" ") ?? [];
  const names = { neon, backups, workspaces, snapshots };
  const said: { readonly bucket: (typeof PROBED_BUCKETS)[number]; readonly said: string }[] = [];
  for (const probed of PROBED_BUCKETS) {
    const bucket = names[probed] ?? assert.fail(`the gateways make no ${probed} bucket: ${made}`);
    const [secret, id, key] = WRITERS[probed];
    const keys = [`AWS_ACCESS_KEY_ID=${await kube.secret(NAMESPACE, secret, id)}`, `AWS_SECRET_ACCESS_KEY=${await kube.secret(NAMESPACE, secret, key)}`];
    said.push({ bucket: probed, said: (await kube.execOk(NAMESPACE, gateway, ["env", ...keys, "sh", "-c", script, "probe", bucket], { container: "lifecycle" })).trim() });
  }
  return said;
};
/** The object put in each bucket on the release before, by the upgrade shard. */
let probes: Awaited<ReturnType<typeof inEveryBucket>>;

if (inShard("upgrade")) {
  describe(`alasio upgraded from ${PREVIOUS}`, () => {
    let branchTelegram: Forward | undefined;

    before(async () => {
      telegram = await forward(TELEGRAM);
      branchTelegram = await forward(TELEGRAM_BRANCH);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      // The release before's alasio running for its seeds and the cut-overs, which reach its pod, KEDA having seen it active.
      const began = Date.now();
      let found: { readonly replicas: number; readonly seenActive: boolean } | undefined;
      let wokenAt: number | null = null;
      await until("KEDA to have seen the release before's alasio active, and a pod of it running", async () => {
        const scaled = await kube.get<ScaledObject>(ref("ScaledObject", RELEASE, NAMESPACE));
        const replicas = (await kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE)))?.spec?.replicas ?? 0;
        const running = await kube.runningPod(NAMESPACE, RELEASE).then(() => true, () => false);
        const seenActive = scaled === null || scaled.status?.lastActiveTime !== undefined;
        found ??= { replicas, seenActive };
        const next = alasioWaking({ seenActive, replicas, running });
        if (next === "wake" && wokenAt === null) {
          // As the operator wakes it: an update KEDA sees waiting, which alasio answers with its panel once it runs.
          await tg.say("/service");
          wokenAt = Date.now();
        }
        return next === "awake" ? true : undefined;
      }, 600_000);
      // Its panel answered, so no wait of a seed's takes it for an answer of its own.
      if (wokenAt !== null) await tg.waitFor((call) => /^Service$/mu.test(call.payload.text ?? ""));
      // Said every run, so each shows whether the path that wakes it ran.
      console.log(describeAlasioWaking({ ...(found ?? { replicas: 0, seenActive: false }), wokenInMs: wokenAt === null ? null : Date.now() - wokenAt, waitedMs: Date.now() - began }));
    });

    after(() => {
      telegram?.close();
      branchTelegram?.close();
    });

    /** Whether the Deployment `name` of main's runs its replicas, ready. */
    const runs = async (name: string) => {
      const deployment = await kube.get<V1Deployment>(ref("Deployment", name, NAMESPACE));
      return (deployment?.spec?.replicas ?? 0) > 0 && deployment?.status?.readyReplicas === deployment?.spec?.replicas;
    };
    /**
     * What of alasio's Deployment an apply of it sets, which an upgrade changes: its spec but its
     * replicas, which KEDA sets as it scales alasio, in a range, from none, as it is woken, and so its
     * generation with them.
     */
    const alasioApplied = async () => {
      const { replicas: _scaled, ...applied } = (await kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE)))?.spec ?? {};
      return applied;
    };
    /** The files of the cut-over's record, which its markers are among. */
    const recorded = async () => (await inCutOverRecord("ls -1")).split("\n").filter(Boolean);

    /** The folder chat's folder instance, on the release before: its pod's name, its binding's key, its state directory, and the bayma it ran. */
    let folderInstance: { readonly name: string; readonly key: string; readonly state: string; readonly bayma: string };
    /** The folder chat's REPL sessions in its folder instance. */
    let folderRepls: FolderReplsSet;
    /** Main's session workspace, made on the release before, which holds a file. */
    let volumeId: string;
    /** The folder mounted in the other chat, which holds a file. */
    let folder: string;
    let messages: number;
    /** Runs `sql` on the storage controller's database, neon-control's record among it: what psql printed. */
    const onRecord = async (sql: string) =>
      (await kube.execOk(NAMESPACE, `${neonName("controller-db")}-0`, ["psql", "-U", "storage_controller", "-d", "storage_controller", "-Atc", sql], { container: "postgres" })).trim();
    const NODES = "select node_id, listen_http_addr, listen_http_port, listen_pg_addr, listen_pg_port, availability_zone_id from nodes order by node_id";
    /** What Neon's storage holds: the pageserver's claim, by its uid, the nodes registered, the tenant's shards and the node each is attached to, and main's timeline. */
    const neonHeld = async () => [
      (await kube.get(ref("PersistentVolumeClaim", `data-${neonName("pageserver")}-0`, NAMESPACE)))?.metadata?.uid ?? "",
      await onRecord(NODES),
      await onRecord("select tenant_id, shard_number, generation_pageserver from tenant_shards order by shard_number"),
      await onRecord("select branch->>'timelineId' from neon_control.branches where name = 'main'"),
    ];
    let held: string[];
    /** The log's StatefulSet, its pod and its claim, by their uids. */
    const logHeld = async () => [
      (await kube.get(ref("StatefulSet", componentName("log"), NAMESPACE)))?.metadata?.uid,
      (await kube.get(ref("Pod", `${componentName("log")}-0`, NAMESPACE)))?.metadata?.uid,
      (await kube.get(ref("PersistentVolumeClaim", `data-${componentName("log")}-0`, NAMESPACE)))?.metadata?.uid,
    ];
    let logBefore: (string | undefined)[];
    /** The records otel.spans held before the upgrade. */
    let spansBefore: number;
    /**
     * The stack's secrets, as the root Secret's secrets.json and the log's Secret keep them:
     * each key's value's hash, none of the values; the root's objects, its verifiers among
     * them, key by key, so a secret a release adds to one changes none of those before it.
     */
    const stackSecrets = async () => {
      const hash = (value: string) => createHash("sha256").update(value).digest("hex").slice(0, 12);
      const data = async (name: string) => (await kube.get<V1Secret>(ref("Secret", name, NAMESPACE)))?.data ?? {};
      const stored = JSON.parse(Buffer.from((await data(neonName("root")))["secrets.json"] ?? "", "base64").toString("utf8") || "{}") as Record<string, unknown>;
      return {
        root: Object.fromEntries(Object.entries(stored).flatMap(([key, value]) =>
          typeof value === "object" && value !== null && !Array.isArray(value)
            ? Object.entries(value).map(([inner, held]) => [`${key}.${inner}`, hash(JSON.stringify(held))])
            : [[key, hash(JSON.stringify(value))]]
        )),
        log: Object.fromEntries(Object.entries(await data(componentName("log"))).map(([key, value]) => [key, hash(value)])),
      };
    };
    let secretsBefore: Awaited<ReturnType<typeof stackSecrets>>;
    /** The key the stack's secrets are kept whole under, in its root Secret, which stackSecrets reads field by field. */
    const ROOT_SECRETS = `${neonName("root")}/secrets.json`;
    /**
     * Every key of every Secret of alasio's namespace, `<Secret>/<key>`, and its value's hash: the
     * services' Secrets the stack setup renders among them, so a setup run again shows what it
     * changed of those, and what it added. All but the stack's secrets kept whole, one value that
     * a release's secrets are added to, which stackSecrets reads field by field.
     */
    const namespaceSecrets = async (): Promise<Readonly<Record<string, string>>> =>
      Object.fromEntries((await kube.list<V1Secret>("Secret", { namespace: NAMESPACE })).flatMap(({ metadata, data }) =>
        Object.entries(data ?? {}).map(([key, value]) => [`${metadata?.name}/${key}`, createHash("sha256").update(value).digest("hex").slice(0, 12)])
      ).filter(([key]) => key !== ROOT_SECRETS));
    /** When the telemetry the lake held was counted, and how many of alasio's spans it held then; and when the cut-over was through. */
    let counted: number;
    let spans: number;
    let upgraded: number;
    /** The gVisor releases the cluster keeps, as its RuntimeClasses of alasio's say, sorted. */
    const releasesKept = async () =>
      [...new Set((await kube.list<V1RuntimeClass>("RuntimeClass", { labelSelector: selectorOf(GVISOR_RUNTIME_CLASS_LABELS) })).map(({ metadata }) => metadata?.annotations?.[GVISOR_RELEASE_ANNOTATION] ?? ""))].sort();
    /** Those it kept on the release before, before the cut-over. */
    let releasesBefore: readonly string[] = [];
    /** The users main's bot allows, as its Secret says them. */
    const allowed = async () => Buffer.from((await kube.get<V1Secret>(ref("Secret", `${RELEASE}-telegram`, NAMESPACE)))?.data?.["allowedUserIds"] ?? "", "base64").toString("utf8");
    let allowedBefore: string;
    /** The lines of Codex's rollouts the lake holds, and how many it had loaded on the release before. */
    const lakeLines = async () => Number((await lakeQuery("select count(*) as n from codex.lines"))[0]?.["n"] ?? 0);
    let loaded: number;
    /** The folder chat's folder instances, by its binding's key, as the gateway makes them in the folders' namespace. */
    const folderInstances = async () =>
      (await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" }))
        .filter((pod) => pod.metadata?.annotations?.["alasio.dev/binding-key"]?.endsWith(`:telegram:${FOLDER_CHAT}`));
    /** The version of the bayma the folder instance `pod` runs, of whichever image. */
    const baymaOf = async (pod: V1Pod) => (await kube.execOk(HOST_NAMESPACE, pod.metadata?.name ?? "", ["node", "/opt/bayma/bayma.js", "--version"], { container: "bayma" })).trim();
    /** A session of main's released into its snapshot on the release before, its record of it that release's, and its REPL there. */
    const RELEASED_SESSION = "fs-e2eupgradereleased";
    let releasedRepl: string;
    /**
     * A session of main's restored, on the release before, from a snapshot taken under a gVisor release this one no longer pins
     * nor any snapshot names, and left running: the release, its RuntimeClass, the session's pod as it ran, and the session's
     * REPLs, one restored and one set live after the restore, which no snapshot holds.
     */
    const RUNNING_SESSION = "fs-e2eupgraderunning";
    /** Null where the release before keeps no release this one does not pin, as one this release pins too: nothing to drop. */
    let running: { readonly release: string; readonly pod: string; readonly restored: ReplSet; readonly live: ReplSet } | null = null;
    /** Why the scenario of the release dropped is skipped, where it is. */
    const NOTHING_DROPPED = `${PREVIOUS} keeps no gVisor release beside its current one that this release does not pin`;
    /**
     * A session of main's released on the release before into a snapshot taken under its current gVisor release, and restored
     * from it there last before the cut-over, which keeps a standby on its node, as that release's shim restores into one: the
     * session's REPL, and the standby, as the release before made it.
     */
    const STANDBY_SESSION = "fs-e2eupgradestandby";
    let standbyRepl: string;
    let standbyBefore: { readonly name: string; readonly node: string; readonly runtimeClassName: string; readonly socket: string } | null = null;
    /** Why the scenario of the release before's standby is skipped, where it is. */
    const NO_STANDBY = `${PREVIOUS}'s current gVisor release restores into no standby`;
    /**
     * A session of main's released into its snapshot on the release before, which its first bind after the cut-over restores,
     * into a pod made since the upgrade started k3s anew, where it did.
     */
    const RULES_SESSION = "fs-e2eupgraderules";
    /**
     * A line of the upgrade's plan, as alasio says its node's steps (cli/src/cluster/node.ts describeNodeStep), of one that
     * starts k3s anew: restarted with its new configuration, or to renew its certificates, or installed anew, of whichever
     * version, in place of whichever.
     */
    const K3S_RESTARTED = (() => {
      const VERSION = "\0";
      const artifact = { path: "", url: "", algorithm: "sha256", digest: "" } as const;
      const said = [
        describeNodeStep({ _tag: "StartK3s", restart: true }),
        describeNodeStep({ _tag: "ReadKubeconfig", renew: true }),
        describeNodeStep({ _tag: "InstallK3s", version: VERSION, role: "server", binary: artifact, script: artifact }),
      ];
      // Each as it is said, but the version, and what it replaces, said after it.
      return new RegExp(said.map((each) => each.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&").replace(VERSION, ".+?")).join("|"), "u");
    })();
    /** The standbys of main's sessions that run, each of its containers started, on `node` where named. */
    const standbysRunning = async (node?: string) =>
      (await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: node === undefined ? STANDBY_LABEL : `${STANDBY_LABEL}=${node}` })).filter((pod) =>
        !pod.metadata?.deletionTimestamp && pod.status?.phase === "Running" &&
        (pod.status.containerStatuses ?? []).length > 0 && (pod.status.containerStatuses ?? []).every(({ state }) => state?.running !== undefined)
      );
    /** The install configuration in the config file, `change`d, as alasio up applies it, by the alasio the run runs then. */
    const configured = async (change: (sessions: { runtimeClassName?: string; snapshots: Record<string, string> }) => void) => {
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      change(config.install.sessions);
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
    };
    const scenarios: readonly Scenario[] = [
      {
        // First, as its check is of the first restore after the cut-over.
        seeds: "a session released into its snapshot, which its first bind after the cut-over restores",
        seed: async () => {
          const token = await mainToken(RULES_SESSION);
          await until("the gateway making the workspace", async () => ((await gatewayCall(token, "POST", "/workspace")).status === 204 ? true : undefined), 120_000);
          await bindSession(RULES_SESSION);
          await repl.set(RULES_SESSION, `held on ${PREVIOUS}`);
          await untilReleased(RULES_SESSION, Date.now());
          assert.ok(await snapshotOf(RULES_SESSION), `${RULES_SESSION} was released into no snapshot on ${PREVIOUS}`);
        },
        // kubelet reports its node's status every 10 s, changed or not, as its config file says, and k3s's network policy
        // controller starts only once the node's Ready condition has been reported since k3s started
        // (cli/src/cluster/k3s.ts's KUBELET_CONFIG): at once, not at kubelet's next report of an unchanged status, up to 7.5
        // minutes later before, a pod started meanwhile having no rules, so that no restore into one was resumed. An upgrade
        // that changes the node's files starts k3s anew, as its plan says (K3S_RESTARTED): then the restore comes after it.
        keeps: "kubelet reporting its node's status every 10 s: the session restored first after the cut-over, after k3s started anew where the upgrade restarted it, resumed at its first bind, its network policies in force within seconds",
        check: async (t) => {
          const [node] = (await kube.list<V1Node>("Node")).map(({ metadata }) => metadata?.name ?? "");
          assert.ok(node, "the cluster has no node");
          const began = Date.parse((await inCutOverRecord("cat point-of-no-return")).trim());
          const started = Number(await onNode(node, `date -d "$(systemctl show --property=ExecMainStartTimestamp --value k3s)" +%s`)) * 1000;
          // k3s runs with its environment as a server's, which the upgrade gave its service where the release before gave none
          // (cli/src/cluster/k3s.ts's K3S_SERVER_ENV): kine's compaction given 2 minutes.
          const environment = await onNode(node, `tr '\\0' '\\n' < /proc/$(systemctl show --property=MainPID --value k3s)/environ`);
          assert.match(environment, /^KINE_COMPACT_TIMEOUT=2m$/mu, "k3s runs without kine's compaction given 2 minutes");
          // k3s started anew past the cut-over's point of no return where the upgrade planned it, as one that changes the
          // node's files does, and not otherwise.
          const restarting = K3S_RESTARTED.test(await inCutOverRecord("cat upgrade.log"));
          assert.equal(
            started > began,
            restarting,
            `k3s started at ${new Date(started).toISOString()}, the cut-over's point of no return at ${new Date(began).toISOString()}, and the upgrade ${restarting ? "planned" : "did not plan"} to start k3s anew`,
          );
          const policing = /^(\d+)\.\d+ .*Starting network policy controller version /mu.exec(
            await onNode(node, `journalctl --unit k3s --since @${started / 1000} --output short-unix --no-pager | grep --max-count 1 'Starting network policy controller version ' || true`),
          );
          assert.ok(policing, "k3s started no network policy controller since it started");
          // Restored into a pod made since k3s started.
          const restoring = Date.now();
          const { name, node: on } = await bindSession(RULES_SESSION);
          assert.match(name, /-restore-/u);
          const agent = (await nodeAgents()).get(on);
          assert.ok(agent, `no node agent runs ready on ${on}`);
          const said = (await kube.logs(NAMESPACE, agent, "node-agent")).split("\n")
            .filter((line) => line.includes(`the restore of ${SESSIONS}/${RULES_SESSION} `) || line.includes(`the sandbox of ${SESSIONS}/${RULES_SESSION} `));
          // Resumed at its first bind, none of its restores abandoned as its policies were not in force.
          assert.ok(!said.some((line) => line.includes("abandoned the restore of")), said.join("\n"));
          const resumed = said.map((line) => new RegExp(`resumed the sandbox of ${SESSIONS}/${RULES_SESSION} in ${SESSIONS}/${name}, its network policies in force after (\\d+) ms`, "u").exec(line)).find(Boolean);
          assert.ok(resumed, said.join("\n"));
          const waited = Number(resumed[1]);
          // Its Ready condition's heartbeat, as kubelet reports it: every 10 s or so, its first after a change up to 5 s sooner
          // or later, as kubelet looks at its node's status every 10 s: so at most two looks apart, never 5 minutes.
          const beats = new Set<number>();
          for (const end = Date.now() + 60_000; Date.now() < end; await sleep(1_000)) {
            const ready = (await kube.get<V1Node>(ref("Node", node)))?.status?.conditions?.find(({ type }) => type === "Ready");
            if (ready?.lastHeartbeatTime) beats.add(new Date(ready.lastHeartbeatTime).getTime());
          }
          const heard = [...beats].sort((a, b) => a - b);
          const gaps = heard.slice(1).map((at, i) => (at - (heard[i] ?? at)) / 1000);
          t.diagnostic(`k3s started ${restarting ? `${(started - began) / 1000} s past the cut-over's point of no return, as the upgrade restarted it` : `${(began - started) / 1000} s before the cut-over's point of no return, as the upgrade did not restart it`}, its network policy controller ${Number(policing[1]) - started / 1000} s after it; ${RULES_SESSION} restored ${Math.round((restoring - started) / 1000)} s after k3s started, its network policies in force after ${waited} ms; kubelet reported ${node}'s status ${gaps.join(" s, ")} s apart`);
          assert.ok(waited < 10_000, `the network policies of ${SESSIONS}/${name} were in force after ${waited} ms`);
          assert.ok(gaps.length >= 2 && gaps.every((gap) => gap <= 25), `kubelet reported ${node}'s status ${heard.length} times in 60 s, ${gaps.join(" s, ")} s apart`);
        },
      },
      {
        seeds: "a session released into its snapshot, its REPL holding a value, its record of its release written as the release before writes one",
        seed: async () => {
          const token = await mainToken(RELEASED_SESSION);
          await until("the gateway making the workspace", async () => ((await gatewayCall(token, "POST", "/workspace")).status === 204 ? true : undefined), 120_000);
          await bindSession(RELEASED_SESSION);
          releasedRepl = (await repl.set(RELEASED_SESSION, `held on ${PREVIOUS}`)).sessionId;
          await untilReleased(RELEASED_SESSION, Date.now());
          assert.ok(await snapshotOf(RELEASED_SESSION), `${RELEASED_SESSION} was released into no snapshot on ${PREVIOUS}`);
        },
        keeps: "the session released before, its record read as this release reads one as it is bound, restored whole from its snapshot onto the pools' template it was taken on, which the gateway carries beside the one the upgrade made",
        check: async () => {
          const bound = await bindSession(RELEASED_SESSION);
          const said = (await gatewayLogs()).filter((line) => line.includes(`${SESSIONS}/${RELEASED_SESSION}`));
          // Its record read, never refused as one it cannot read: had it not been, the snapshot would have been one it was
          // not released into, and the session bound from bayma's checkpoints instead.
          assert.ok(!said.some((line) => /could not read|is bound from bayma's checkpoints/u.test(line)), said.join("\n"));
          assert.match(bound.name, /-restore-/u);
          // Onto the template before, the release before's, whose sandbox image is that release's; the pools' own now run
          // this one's.
          const imageOf = (spec: V1PodTemplateSpec["spec"] | undefined) => spec?.containers.find(({ name }) => name === "bayma")?.image;
          const templates = await gatewayTemplates();
          assert.notEqual(imageOf(templates.previous?.spec), imageOf(templates.current.spec));
          assert.equal(imageOf((await sessionPod(RELEASED_SESSION)).spec), imageOf(templates.previous?.spec));
          const seen = await repl.read(RELEASED_SESSION, releasedRepl);
          assert.deepEqual([seen.live, seen.checkpointed], [`held on ${PREVIOUS}`, `held on ${PREVIOUS}`]);
          assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
        },
      },
      {
        seeds: "main's bot allowing the users its owner gave it",
        seed: async () => {
          allowedBefore = await allowed();
          assert.deepEqual(allowedBefore.split(",").sort(), ["1001", String(OTHER_OPERATOR)].sort());
        },
        keeps: "main's bot allowing them, and answering",
        check: async () => {
          assert.equal(await allowed(), allowedBefore);
          await tg.say("allowed");
          await tg.waitFor((call) => answered(call));
        },
      },
      {
        seeds: "main at work in a session workspace, a file written in it and a turn on Codex there, and the folder chat at work in a folder of its own, a file in it",
        seed: async () => {
          volumeId = await workInMain();
          await tg.say("hello", FOLDER_CHAT);
          await tg.waitFor((call) => answered(call, FOLDER_CHAT));
          folder = await onDatabase(NAMESPACE, `select working_directory from state.conversations where id = 'telegram:${FOLDER_CHAT}'`);
          assert.ok(folder.startsWith(paths().home), `the folder chat mounts ${folder}`);
          await onNode("", `printf %s 'written by the folder chat' >'${folder}/proof' && chown ${HOST_USER}:${HOST_USER} '${folder}/proof'`);
          messages = Number(await onDatabase(NAMESPACE, "select count(*) from state.messages"));
        },
        keeps: "main's conversation goes on in its session workspace, and the folder chat's in its folder, each file as it was",
        check: async () => {
          // What status says of the compute alone: the lake's intake, which KEDA scales from none as the log
          // fills, may be starting as it runs, not yet ready.
          assert.match((await alasio("status")).stdout, new RegExp(`^ {2}Deployment ${NAMESPACE}/alasio-neon-compute: awake`, "mu"));
          assert.equal(await onDatabase(NAMESPACE, `select working_directory from state.conversations where id = 'telegram:${FOLDER_CHAT}'`), folder);
          await tg.say("again");
          await tg.waitFor((call) => answered(call));
          assert.equal(await inSession(volumeId, 'process.stdout.write(require("fs").readFileSync("/workspace/proof", "utf8"))'), "written by main");
          await tg.say("again", FOLDER_CHAT);
          await tg.waitFor((call) => answered(call, FOLDER_CHAT));
          assert.equal(readFileSync(`${folder}/proof`, "utf8"), "written by the folder chat");
          assert.ok(Number(await onDatabase(NAMESPACE, "select count(*) from state.messages")) > messages);
        },
      },
      {
        seeds: "the folder conversation's REPL sessions live in its folder instance, a Python one counting in a thread of its own, and a Bun one",
        seed: async () => {
          const [instance, ...others] = await folderInstances();
          assert.ok(instance && others.length === 0, "the folder chat's folder instance is one pod");
          const bayma = instance.spec?.containers.find(({ name }) => name === "bayma");
          const args = bayma?.args ?? [];
          folderInstance = {
            name: instance.metadata?.name ?? "",
            key: instance.metadata?.annotations?.["alasio.dev/binding-key"] ?? "",
            state: args[args.indexOf("--state-dir") + 1] ?? "",
            bayma: await baymaOf(instance),
          };
          assert.match(folderInstance.key, new RegExp(`^folder:[a-z]+:telegram:${FOLDER_CHAT}$`, "u"));
          folderRepls = await inAlasio<FolderReplsSet>("./folder-repl.ts", "set", GATEWAY_MCP, await mainKeyToken(folderInstance.key), `kept by ${folderInstance.name}`);
          assert.ok(folderRepls.count > 0, JSON.stringify(folderRepls));
        },
        keeps: "the folder conversation's REPL sessions in its folder instance, on its state directory: whole where this release's bayma has their runtimes as the release before's had, else back from their checkpoints",
        check: async () => {
          const seen = await inAlasio<FolderReplsRead>("./folder-repl.ts", "read", GATEWAY_MCP, await mainKeyToken(folderInstance.key), folderRepls.python, folderRepls.bun);
          const [instance, ...others] = await folderInstances();
          assert.ok(instance && others.length === 0, `the folder chat's folder instance is one pod, bound to ${folderInstance.key}`);
          const bayma = instance.spec?.containers.find(({ name }) => name === "bayma");
          assert.equal(bayma?.args?.[bayma.args.indexOf("--state-dir") + 1], folderInstance.state);
          const kept = `kept by ${folderInstance.name}`;
          // Of 0.15.19, whose runtimes this release's bayma has as they were, or one after it, each of whose snapshots says its runtime's digest.
          if ((await baymaOf(instance)) === folderInstance.bayma || folderInstance.bayma.localeCompare("0.15.19", undefined, { numeric: true }) >= 0) {
            // Live, or saved whole as its instance stopped and restored so.
            assert.deepEqual([seen.python.live, seen.python.checkpointed, seen.python.counting, seen.bun.live, seen.bun.checkpointed], [kept, kept, true, kept, kept], JSON.stringify(seen));
            for (const notice of [seen.python.notice, seen.bun.notice]) assert.doesNotMatch(notice ?? "", CAME_BACK_FROM_CHECKPOINT);
          } else {
            // Of a bayma whose snapshots say no runtime's digest, and whose runtimes are not known, which another refuses.
            assert.deepEqual([seen.python.live, seen.python.checkpointed, seen.python.counting, seen.bun.live, seen.bun.checkpointed], [null, kept, false, null, kept], JSON.stringify(seen));
            for (const notice of [seen.python.notice, seen.bun.notice]) assert.match(notice ?? "", CAME_BACK_FROM_CHECKPOINT);
          }
        },
      },
      {
        seeds: "Neon's tenant on its pageserver, holding main's work",
        seed: async () => {
          held = await neonHeld();
          assert.equal(held[1], `1|${pageserverName(0)}|9898|${pageserverName(0)}|6400|az-pageserver`);
        },
        keeps: "the pageserver on its claim, holding the tenant and its timeline on the node it was registered as, and main's turns loaded into the lake through its read replica",
        check: async () => {
          assert.deepEqual(await neonHeld(), held);
          assert.match(await alasioOk("status"), /^Neon: 1 shard on 1 pageserver$/mu);
          const since = Date.now();
          await tg.say("through the replica");
          await tg.waitFor((call) => answered(call));
          await untilInLake("main's turn, loaded through its read replica", `select count(*) as n from codex.turns where epoch_ms(completed_at) >= ${since}`, 600_000);
        },
      },
      {
        seeds: "the stack's secrets, the log's credentials among them",
        seed: async () => {
          secretsBefore = await stackSecrets();
          assert.ok(Object.keys(secretsBefore.log).length > 0 && Object.keys(secretsBefore.root).some((key) => key === "log" || key.startsWith("log.")), JSON.stringify(secretsBefore));
        },
        keeps: "the stack's secrets, each kept, the log's credentials as its nodes were formatted with",
        check: async (t) => {
          const after = await stackSecrets();
          const changed = (before: Readonly<Record<string, string>>, now: Readonly<Record<string, string>>) => Object.keys(before).filter((key) => before[key] !== now[key]);
          assert.deepEqual({ root: changed(secretsBefore.root, after.root), log: changed(secretsBefore.log, after.log) }, { root: [], log: [] });
          // Those this release adds to the stack's, which one some releases before lacks.
          t.diagnostic(`added: ${Object.keys(after.root).filter((key) => !(key in secretsBefore.root)).sort().join(", ") || "none"}`);
        },
      },
      {
        seeds: "the telemetry topics, compressed with zstd, and what they hold",
        seed: async () => {
          const { topics } = await logConfigs();
          assert.deepEqual(Object.values(topics).map((configs) => configs["compression.type"]), ["zstd", "zstd", "zstd"]);
          for (const deadline = Date.now() + 180_000; (spansBefore = (await logSizes("otel.spans")).records) === 0; await sleep(5000)) {
            if (Date.now() > deadline) assert.fail("otel.spans held nothing within 3 minutes");
          }
        },
        keeps: "the telemetry topics, each compressed with zstd still, with what they held",
        check: async () => {
          const { topics } = await logConfigs();
          assert.deepEqual(Object.values(topics).map((configs) => configs["compression.type"]), ["zstd", "zstd", "zstd"]);
          assert.ok((await logSizes("otel.spans")).records >= spansBefore, "otel.spans lost records it held before the upgrade");
        },
      },
      {
        seeds: "the log on its claim",
        seed: async () => {
          logBefore = await logHeld();
          assert.ok(logBefore.every(Boolean), JSON.stringify(logBefore));
        },
        keeps: "the log on its claim, its StatefulSet the one it was",
        check: async () => {
          const [statefulSet, , claim] = await logHeld();
          assert.deepEqual([statefulSet, claim], [logBefore[0], logBefore[2]]);
        },
      },
      {
        seeds: "the stack's telemetry in the lake, as the collector wrote it to the log",
        seed: async () => {
          const traces = "select count(*) as n from otel.traces where ServiceName = 'alasio'";
          await untilInLake("trace of alasio's", traces);
          counted = Date.now();
          spans = Number((await lakeQuery(traces))[0]?.["n"]);
          assert.ok(Number((await lakeQuery("select count(*) as n from otel.intake_offsets"))[0]?.["n"]) > 0, "the lake's intake reads the log");
        },
        keeps: "the lake keeps the telemetry it held, and takes the stack's through the log",
        check: async () => {
          const before = Number((await lakeQuery(`select count(*) as n from otel.traces where ServiceName = 'alasio' and Timestamp < make_timestamp(${counted * 1000})`))[0]?.["n"]);
          assert.ok(before >= spans, `the lake holds ${before} of alasio's spans of before the upgrade, not the ${spans} it held`);
          await untilInLake("trace of alasio's, through the log", `select count(*) as n from otel.traces where ServiceName = 'alasio' and Timestamp > make_timestamp(${upgraded * 1000})`);
        },
      },
      {
        seeds: "the lake, the rollouts of main's turns loaded",
        seed: async () => {
          // Its table is made with the first rollout it loads.
          for (const deadline = Date.now() + 600_000; (loaded = await lakeLines().catch(() => 0)) === 0; await sleep(10_000)) {
            if (Date.now() > deadline) assert.fail("the lake loaded no turn's rollout");
          }
        },
        keeps: "the lake keeps what it loaded, read by its readers, and loads the next turn",
        check: async () => {
          assert.ok((await lakeLines()) >= loaded);
          const before = await lakeLines();
          await tg.say("loaded again");
          await tg.waitFor((call) => answered(call));
          for (const deadline = Date.now() + 300_000; (await lakeLines()) <= before; await sleep(2000)) {
            if (Date.now() > deadline) assert.fail("the turn's rollout was not loaded");
          }
        },
      },
      {
        seeds: "main's bot registered with Telegram at the webhook intake",
        seed: async () => {
          const listed = (await (await fetch(`${telegram?.base}/control/calls`)).json()) as CallsListing;
          assert.ok(listed.calls.some(({ method, payload }) => method === "setWebhook" && String(payload.url).includes("/telegram/main/")), `${PREVIOUS} registered main's bot`);
        },
        keeps: "Telegram delivers main's updates to the webhook intake",
        check: async () => {
          await tg.say("by webhook");
          await tg.waitFor((call) => answered(call));
        },
      },
      {
        seeds: "a session released into its snapshot, taken under the current gVisor release, which the bind last before the cut-over restores, keeping a standby on its node",
        seed: async () => {
          const token = await mainToken(STANDBY_SESSION);
          await until("the gateway making the workspace", async () => ((await gatewayCall(token, "POST", "/workspace")).status === 204 ? true : undefined), 120_000);
          await bindSession(STANDBY_SESSION);
          standbyRepl = (await repl.set(STANDBY_SESSION, `restored on ${PREVIOUS}`)).sessionId;
          await untilReleased(STANDBY_SESSION, Date.now());
          assert.ok(await snapshotOf(STANDBY_SESSION), `${STANDBY_SESSION} was released into no snapshot on ${PREVIOUS}`);
        },
        keeps: "nothing of the release before's standby, which a gateway of this release deletes as it starts, never restored into, as the release before's gateway restores through its own release's node agents alone and this one's through this release's; no standby but one of a gVisor release whose shim takes its socket in /run/gvisor/standby, named there",
        check: async (t) => {
          if (standbyBefore === null) return void t.skip(NO_STANDBY);
          const { name, node } = standbyBefore;
          await until(`the standby ${name} of ${PREVIOUS} gone`, async () => ((await kube.get<V1Pod>(ref("Pod", name, SESSIONS))) === null ? true : undefined), 600_000);
          assert.ok(!(await gatewayLogs()).some((line) => line.includes(`into the standby ${name} `)), `the gateway restored into the standby ${name}`);
          const agent = (await nodeAgents()).get(node);
          assert.ok(agent, `no node agent runs ready on ${node}`);
          // What it says of a restore into a standby, as it restores into one, finds it takes none, or fails it.
          const said = (await kube.logs(NAMESPACE, agent, "node-agent")).split("\n").filter((line) => line.includes(`the standby ${SESSIONS}/${name}`));
          assert.deepEqual(said, [], `the node agent on ${node} was asked to restore into the standby ${name}`);
          for (const standby of await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: STANDBY_LABEL })) {
            // One this release pins, or one the release before did, kept as a snapshot names it.
            const release = [...gvisorReleases(NODE_PINS), ...releasesBefore].find((kept) => gvisorRuntimeClass(kept) === standby.spec?.runtimeClassName);
            assert.ok(release !== undefined && restoresIntoStandby(release, NODE_PINS.gvisor.restoresIntoStandbySince ?? ""), `the standby ${standby.metadata?.name} runs under ${standby.spec?.runtimeClassName}`);
            assert.equal(standby.metadata?.annotations?.[STANDBY_ANNOTATION], standbySocket(SESSIONS, standby.metadata?.name ?? ""));
          }
        },
      },
      {
        // Last, as it gives the sessions a release of their own for a while, and then keeps them bound.
        seeds: "a session restored from its snapshot, taken under a gVisor release this release no longer pins, and running on unsaved, a REPL set live after the restore, no snapshot naming that release",
        seed: async (t) => {
          // The release before's releases, but its current one, which its RuntimeClass gvisor runs; of those, one this release does not pin.
          const current = (await kube.get<V1RuntimeClass>(ref("RuntimeClass", "gvisor")))?.metadata?.annotations?.[GVISOR_RELEASE_ANNOTATION];
          const pinned = gvisorReleases(NODE_PINS);
          const release = (await releasesKept()).find((kept) => kept !== current && !pinned.includes(kept));
          // None where this release pins what the release before did: nothing it drops for a pod to keep.
          if (release === undefined) return void t.skip(NOTHING_DROPPED);
          // Its sessions run under that release, saved live only after hours: a snapshot of the session taken under it.
          await configured((sessions) => {
            sessions.runtimeClassName = gvisorRuntimeClass(release);
            sessions.snapshots["liveEvery"] = "4h";
          });
          const token = await mainToken(RUNNING_SESSION);
          await until("the gateway making the workspace", async () => ((await gatewayCall(token, "POST", "/workspace")).status === 204 ? true : undefined), 120_000);
          await bindSession(RUNNING_SESSION);
          assert.equal((await sessionPod(RUNNING_SESSION)).spec?.runtimeClassName, gvisorRuntimeClass(release));
          const restored = await repl.set(RUNNING_SESSION, `restored under ${release}`);
          await untilReleased(RUNNING_SESSION, Date.now());
          assert.ok((await releasesSnapshotsName())?.has(release), `the snapshot of ${RUNNING_SESSION} does not name ${release}`);
          // Restored under it, and a REPL set live, which no snapshot holds.
          const bound = await bindSession(RUNNING_SESSION);
          assert.match(bound.name, /-restore-/u);
          const pod = await sessionPod(RUNNING_SESSION);
          assert.equal(pod.spec?.runtimeClassName, gvisorRuntimeClass(release));
          const live = await repl.set(RUNNING_SESSION, `set live under ${release}`);
          // Its sessions back on the current release, the session never released again as idle: held by an exec meanwhile.
          const went = "/workspace/upgrade/went";
          await repl.hold(RUNNING_SESSION, went);
          await configured((sessions) => {
            delete sessions.runtimeClassName;
            sessions.snapshots["releaseAfter"] = "4h";
          });
          await inSession(RUNNING_SESSION, `const f=require("fs");f.mkdirSync(require("path").dirname(${JSON.stringify(went)}),{recursive:true});f.writeFileSync(${JSON.stringify(went)},"")`);
          // Its snapshot spent, the record of its release cleared: nothing names the release, which its pod runs.
          const named = await releasesSnapshotsName();
          assert.ok(named && !named.has(release), `a snapshot names ${release}: ${[...(named ?? [])].join(", ")}`);
          assert.deepEqual((await releasesPodsRun())?.get(release), [`${SESSIONS}/${bound.name}`]);
          running = { release, pod: bound.name, restored, live };
        },
        keeps: "the session restored and running on under a release this one no longer pins, never stopped unsaved: running on, its REPLs live, the one set after the restore among them, or saved whole as the upgrade's k3s ended its pod; the release kept as a pod ran it, which the upgrade said",
        check: async (t) => {
          if (running === null) return void t.skip(NOTHING_DROPPED);
          if (await boundPodOf(RUNNING_SESSION)) {
            // Its pod ran on through the upgrade.
            for (const [set, value] of [[running.restored, `restored under ${running.release}`], [running.live, `set live under ${running.release}`]] as const) {
              const seen = await repl.read(RUNNING_SESSION, set.sessionId);
              assert.equal(seen.live, value, JSON.stringify(seen));
              assert.doesNotMatch(seen.notice ?? "", CAME_BACK_FROM_CHECKPOINT);
            }
          } else {
            // Its pod ended by the k3s the upgrade installed, the gateway saved its sandbox first, under the release, as it
            // could not have one the upgrade stopped with its release: its snapshot is of after the seed, which left none.
            const saved = await snapshotOf(RUNNING_SESSION);
            assert.equal(saved?.release, running.release, JSON.stringify(saved));
          }
          assert.ok((await releasesKept()).includes(running.release), `gVisor ${running.release} is not kept`);
          assert.ok(existsSync(gvisorDirectory(running.release)), `gVisor ${running.release} is not installed`);
          const said = await inCutOverRecord("cat upgrade.log");
          assert.ok(said.includes(`keeping gVisor ${running.release}, which no snapshot names, as pods may run it: ${SESSIONS}/${running.pod}`), said);
          assert.ok(!said.includes(`stop the sandboxes of gVisor ${running.release}`), said);
        },
      },
      {
        seeds: "an object in each bucket of the object store but the lake's, whose own the lake's scenarios read, each put as its bucket's writer, beside what the stack wrote there",
        seed: async () => {
          probes = await inEveryBucket(PROBE_PUT);
          for (const { bucket, said } of probes) assert.match(said, /^[0-9a-f]{64}$/u, bucket);
          assert.equal(new Set(probes.map(({ said }) => said)).size, probes.length, "two buckets were put the same object");
        },
        keeps: "each bucket's object, read back whole as its writer reads it, through the store upgraded",
        check: async () => {
          assert.deepEqual(await inEveryBucket(PROBE_GET), probes);
        },
      },
    ];

    for (const { seeds, seed } of scenarios) test(`on ${PREVIOUS}: ${seeds}`, { timeout: 60 * 60_000 }, seed);

    // A branch environment another release made does not run on what an upgrade changes,
    // so the cut-over refuses while one exists, as its first checks find it.
    test(`on ${PREVIOUS}: a branch environment, which the cut-over refuses to go past, before it changes anything, until it is deleted`, { timeout: 60 * 60_000 }, async () => {
      releasesBefore = await releasesKept();
      await createBranch(branchTelegram?.base, {});
      const applied = await alasioApplied();
      const refused = await cutOver();
      assert.notEqual(refused.code, 0, refused.stdout);
      assert.match(refused.stderr, new RegExp(`FAILED: alasio upgrades main alone[^\\n]*\\(alasio branch delete ${BRANCH}\\)`, "u"));
      assert.doesNotMatch(refused.stderr, /checking that the upgrade can run|upgrading, from the cut-over/u);
      assert.ok(!(await recorded()).includes("point-of-no-return"));
      assert.deepEqual(await alasioApplied(), applied);
      assert.ok(await runs(RELEASE), "alasio runs as it did");
      // By the branch's Telegram, whose bot's webhook it deletes, as main's is another bot's.
      await alasioOkWith({ TELEGRAM_API_ROOT: branchTelegram?.base }, "branch", "delete", BRANCH);
      // Main's alasio answers as it did, its branch gone.
      await tg.say("after the branch");
      await tg.waitFor((call) => answered(call));
    });

    // Last before the cut-over, as a gateway that starts deletes every standby there, and the seeds' and the branch's ups
    // make the gateway anew: the session released into its snapshot restored, which keeps a standby on its node as the
    // release before makes one, its socket where that release names one, standing through the cut-over.
    test(`on ${PREVIOUS}: a session restored, which keeps a standby on its node, of the template and gVisor release it was restored under`, { timeout: 30 * 60_000 }, async (t) => {
      const current = (await kube.get<V1RuntimeClass>(ref("RuntimeClass", "gvisor")))?.metadata?.annotations?.[GVISOR_RELEASE_ANNOTATION];
      const config = JSON.parse((await kube.get<V1ConfigMap>(ref("ConfigMap", GATEWAY, NAMESPACE)))?.data?.["config.json"] ?? "{}") as { snapshots?: { releases?: { release: string; standby?: boolean }[] } | null };
      if (!config.snapshots?.releases?.some(({ release, standby }) => release === current && standby === true)) return void t.skip(NO_STANDBY);
      // The gateway rolled out, none of another template of its about to start and delete the standby.
      await until("the sandbox gateway rolled out", async () => {
        const deployment = await kube.get<V1Deployment>(ref("Deployment", GATEWAY, NAMESPACE));
        const { replicas = 0, updatedReplicas, readyReplicas, observedGeneration } = deployment?.status ?? {};
        return observedGeneration === deployment?.metadata?.generation && replicas === deployment?.spec?.replicas && updatedReplicas === replicas && readyReplicas === replicas ? true : undefined;
      }, 600_000);
      const { name: restored, node } = await bindSession(STANDBY_SESSION);
      assert.match(restored, /-restore-/u);
      const [standby] = await until(`a standby running on ${node}`, async () => {
        const running = await standbysRunning(node);
        return running.length > 0 ? running : undefined;
      }, 300_000);
      assert.ok(standby);
      standbyBefore = {
        name: standby.metadata?.name ?? "",
        node,
        runtimeClassName: standby.spec?.runtimeClassName ?? "",
        socket: standby.metadata?.annotations?.[STANDBY_ANNOTATION] ?? "",
      };
      t.diagnostic(`${PREVIOUS} keeps the standby ${standbyBefore.name} on ${node}, under ${standbyBefore.runtimeClassName}, its socket ${standbyBefore.socket}`);
      assert.equal(standbyBefore.runtimeClassName, gvisorRuntimeClass(current ?? ""));
    });

    /** An image of a release before any the shard upgrades from, 10.0.20's webhook intake's, as an upgrade before this one would have left it. */
    const LEFT_IMAGE = "ghcr.io/eaucoin/alasio-webhook@sha256:9c672368ffa466024a3a1c6fa9d0a6cc7601d9a9a6d33f507c74b5a9ec86bb26";
    /** The images the machine's k3s holds, each by the names it holds it by. */
    const imagesHeld = async () =>
      (JSON.parse(await onNode("", "k3s crictl images --output json")) as { images: { repoDigests?: string[] }[] }).images.flatMap(({ repoDigests }) => repoDigests ?? []);
    let imagesBefore: readonly string[] = [];
    test(`on ${PREVIOUS}: an image an earlier release left on the machine`, { timeout: 10 * 60_000 }, async () => {
      await onNode("", `k3s crictl pull ${LEFT_IMAGE}`);
      imagesBefore = await imagesHeld();
      assert.ok(imagesBefore.includes(LEFT_IMAGE), imagesBefore.join("\n"));
    });

    test(`the cut-over from ${PREVIOUS}, failing before its point of no return, once every step before it has run, changes nothing, and a run again starts over`, { timeout: 60 * 60_000 }, async () => {
      const applied = await alasioApplied();
      const [secrets, stack] = [await namespaceSecrets(), await stackSecrets()];
      const failed = await cutOver({ failAt: "before-the-point-of-no-return" });
      assert.notEqual(failed.code, 0, failed.stdout);
      assert.match(failed.stderr, /checking that the upgrade can run [^\n]*\n[^\n]* FAILED: a failure injected before the point of no return\n$/u);
      assert.deepEqual([await namespaceSecrets(), await stackSecrets()], [secrets, stack]);
      assert.ok(!(await recorded()).includes("point-of-no-return"));
      assert.deepEqual(await alasioApplied(), applied);
      assert.ok(await runs(RELEASE), "alasio runs as it did");
      await tg.say("between the cut-overs");
      await tg.waitFor((call) => answered(call));
    });

    test(`the cut-over from ${PREVIOUS}, failing past its point of no return, before the upgrade, goes on with it when run again, its checks not run again`, { timeout: 60 * 60_000 }, async () => {
      const failed = await cutOver({ failAt: "past-the-point-of-no-return" });
      assert.notEqual(failed.code, 0, failed.stdout);
      assert.match(failed.stderr, /past the point of no return: a run again goes on from here\n[^]*FAILED: a failure injected past the point of no return, before the upgrade\n$/u);
      assert.doesNotMatch(failed.stderr, /upgrading, from the cut-over/u);
      const marks = await recorded();
      assert.ok(marks.includes("point-of-no-return") && !marks.includes("upgraded"), marks.join(", "));
      // A turn of main's runs through the upgrade, k3s's restart where it restarts it and alasio's replacement, on its pod.
      const harnessPods = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: BINDING_LABEL })).filter(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"] === "harness:telegram:1001" && metadata.deletionTimestamp === undefined).map(({ metadata }) => metadata?.uid);
      await tg.calls();
      await tg.say("wait 3000");
      await tg.waitFor((call) => call.method === "sendMessage" && / is working/u.test(call.payload.text ?? ""));
      const running = await until("the turn's pod bound", async () => { const pods = await harnessPods(); return pods.length > 0 ? pods : undefined; }, 120_000);
      // Failing once the upgrade is through, which it records.
      const through = await cutOver({ failAt: "after-the-upgrade" });
      const said = await inCutOverRecord("cat upgrade.log");
      assert.deepEqual((await harnessPods()).filter((uid) => running.includes(uid)), running, "the upgrade ended the pod a turn ran on");
      assert.doesNotMatch(said, /to be released before the cluster restarts/u);
      await tg.say("finish now");
      await tg.choose(/^Steer$/u);
      const answers = [await tg.waitFor((call) => call.method === "sendRichMessage" && /steered: finish now$/u.test(call.payload.rich_message?.markdown ?? ""), 600_000)];
      await sleep(30_000);
      answers.push(...(await tg.calls()).filter((call) => call.method === "sendRichMessage"));
      assert.equal(answers.length, 1, "the turn was answered more than once");
      assert.notEqual(through.code, 0, through.stdout);
      assert.doesNotMatch(through.stderr, /checking that no branch environment exists|checking that the upgrade can run/u);
      assert.match(through.stderr, /upgrading, from the cut-over begun at [^]*FAILED: a failure injected once the upgrade was through\n$/u);
      assert.ok((await recorded()).includes("upgraded"));
    });

    test(`the cut-over from ${PREVIOUS}, upgrades/cut-over.sh, as the box runs it, run again once it has upgraded, goes on with what follows the upgrade alone`, { timeout: 60 * 60_000 }, async () => {
      const applied = await alasioApplied();
      const again = await cutOver();
      assert.equal(again.code, 0, `${again.stdout}${again.stderr}`);
      assert.doesNotMatch(again.stderr, /checking that|upgrading, from the cut-over begun at /u);
      assert.match(again.stderr, /^[^\n]* upgraded at \S+\n[^\n]* through\n$/u);
      assert.deepEqual(await alasioApplied(), applied);
      upgraded = Date.now();
    });

    // The release before's class of the StatefulSets their claims hold to a node pruned with the rest of what this release no
    // longer has, the platform's pods made again under the platform's class.
    test(`upgraded from ${PREVIOUS}, main's compute, which the upgrade leaves running, is given this release's settings`, { timeout: 5 * 60_000 }, async () => {
      const compute = ref("Deployment", neonName("compute"), NAMESPACE);
      await until("main's compute on this release's settings", async () => {
        // Asleep, it fetches them as it is woken.
        if ((await kube.get<V1Deployment>(compute))?.spec?.replicas === 0) return true;
        return (await onDatabase(NAMESPACE, "show full_page_writes").catch(() => "")) === "off" ? true : undefined;
      }, 180_000);
    });

    test(`upgraded from ${PREVIOUS}, the installation's PriorityClasses are this release's alone, every platform pod running under the platform's`, async () => {
      const classes = await kube.list<KubernetesObject>("PriorityClass", { labelSelector: "alasio.dev/installation=alasio" });
      assert.deepEqual(classes.map(({ metadata }) => metadata?.name).sort(), ["alasio-component", "alasio-floor", "alasio-headroom", "alasio-platform", "alasio-turn"]);
      const platform = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE })).filter((pod) => pod.status?.phase === "Running" && pod.spec?.priorityClassName !== undefined && (pod.spec.priority ?? 0) >= 200_000);
      assert.ok(platform.length > 0, "no platform pod runs");
      for (const pod of platform) assert.equal(pod.spec?.priorityClassName, "alasio-platform", pod.metadata?.name);
      const stale = (await kube.list<V1Pod>("Pod")).filter(({ spec }) => spec?.priorityClassName === "alasio-bound").map(({ metadata }) => `${metadata?.namespace}/${metadata?.name}`);
      assert.deepEqual(stale, []);
    });

    test(`the cut-over from ${PREVIOUS} deletes the image an earlier release left on the machine, and none ${PREVIOUS} or this release runs`, async () => {
      const said = await inCutOverRecord("cat upgrade.log");
      assert.ok(said.includes(`deleted ${LEFT_IMAGE}`), said);
      const held = await imagesHeld();
      assert.deepEqual(imagesBefore.filter((image) => !held.includes(image)), [LEFT_IMAGE]);
    });

    test(`no container of Neon's image holds a copy of what the image has at the volume it declares, but one ended, of a Job ${PREVIOUS}'s CronJob made, kept in its history`, async (t) => {
      const containers = "/var/lib/rancher/k3s/agent/containerd/io.containerd.grpc.v1.cri/containers";
      const copies = (await onNode("", `find ${containers} -name postgres_install.tar.gz`)).split("\n").filter(Boolean);
      for (const id of new Set(copies.map((path) => path.slice(containers.length + 1).split("/")[0] ?? ""))) {
        const { status } = JSON.parse(await onNode("", `k3s crictl inspect --output json ${id}`)) as { status: { state: string; createdAt: string; labels: Record<string, string> } };
        const pod = `${status.labels["io.kubernetes.pod.namespace"]}/${status.labels["io.kubernetes.pod.name"]}`;
        const said = `${pod} ${status.labels["io.kubernetes.container.name"]}, made at ${status.createdAt}, ${status.state}`;
        t.diagnostic(said);
        // A Job keeps the template it was made with, the pods it tries again with included: one made before the upgrade applied its
        // CronJob anew mounts nothing over the volume, whenever its pod ran.
        const of = await kube.get<V1Pod>(ref("Pod", pod.split("/")[1] ?? "", NAMESPACE));
        // Its pod gone from its CronJob's history, kubelet deletes the ended container shortly.
        if (of === null && status.state === "CONTAINER_EXITED") continue;
        const container = [...(of?.spec?.initContainers ?? []), ...(of?.spec?.containers ?? [])].find(({ name }) => name === status.labels["io.kubernetes.container.name"]);
        const templateBefore = container !== undefined && !(container.volumeMounts ?? []).some(({ mountPath }) => mountPath === "/data");
        const ofJob = (of?.metadata?.ownerReferences ?? []).some(({ kind }) => kind === "Job");
        assert.ok(status.state === "CONTAINER_EXITED" && ofJob && templateBefore, said);
      }
    });

    // The upgrade restarted the cluster for the gVisor releases this release pins, the release before's sandbox gateway running
    // throughout, as it restores through its own release's node agents alone and counts the others' unanswered: so the upgrade
    // read of it which releases the snapshots name, and the conversations' harnesses the restart waited for were released by
    // it. A release the release before kept that this one does not pin is kept on while a snapshot names it, as the shard's,
    // taken on the release before under its current release, do, or while a pod runs it, as the session restored and left
    // running does; every other is removed, as a later up does once that session is gone.
    test(`the cut-over from ${PREVIOUS} keeps the gVisor releases this release pins, those a snapshot names and those a pod runs, the upgrade itself removing, with its RuntimeClass, every other the release before kept; and the gateway after restores through this release's agents alone`, async () => {
      const said = await inCutOverRecord("cat upgrade.log");
      assert.doesNotMatch(said, /what the snapshots name could not be read|which gVisor releases the cluster's pods run could not be read|cannot be told|stayed bound for/u, said);
      const pinned = gvisorReleases(NODE_PINS);
      const named = await releasesSnapshotsName();
      assert.ok(named, "the sandbox gateway did not say which releases the snapshots name");
      // Those it kept as pods ran them, or gvisor the pods made next, as it said.
      const used = new Set([...said.matchAll(/keeping gVisor (\S+), which no snapshot names, as (?:pods may run it|the RuntimeClass gvisor runs the pods made next with it)/gu)].map(([, release]) => release));
      const expected = [...new Set([...pinned, ...releasesBefore.filter((release) => named.has(release) || used.has(release))])].sort();
      assert.deepEqual(await releasesKept(), expected, `the snapshots name ${[...named].join(", ")}; pods ran ${[...used].join(", ")}`);
      for (const release of releasesBefore.filter((release) => !expected.includes(release))) {
        assert.ok(said.includes(`stop the sandboxes of gVisor ${release}, which alasio no longer keeps`), `the upgrade did not remove gVisor ${release}: ${said}`);
        assert.ok(!existsSync(gvisorDirectory(release)), `gVisor ${release} is installed still`);
      }
      const config = JSON.parse((await kube.get<V1ConfigMap>(ref("ConfigMap", GATEWAY, NAMESPACE)))?.data?.["config.json"] ?? "{}") as { nodeAgents?: { selector?: string; release?: string } };
      assert.doesNotMatch(config.nodeAgents?.selector ?? "", /app\.kubernetes\.io\/version/u);
      const agents = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: "app.kubernetes.io/component=node-agent" });
      assert.ok(agents.length > 0, "no node agent runs");
      for (const pod of agents) assert.equal(pod.metadata?.labels?.["app.kubernetes.io/version"], config.nodeAgents?.release, `${pod.metadata?.name} is not of the gateway's release`);
    });

    // Upgraded to the default scale, as the release before's installation has none of its own, KEDA's. Then fixed at one, as the
    // suites after reach its pod as one.
    test(`upgraded from ${PREVIOUS} to the default scale, KEDA's; then fixed at one`, { timeout: 30 * 60_000 }, async () => {
      assert.ok(await kube.get<KubernetesObject>(ref("ScaledObject", RELEASE, NAMESPACE)), "alasio has no ScaledObject");
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      config.install.alasio.scaling = { min: 1, max: 1 };
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
      await until("one alasio ready", async () => {
        const deployment = await kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE));
        return deployment?.spec?.replicas === 1 && deployment.status?.readyReplicas === 1 ? true : undefined;
      }, 600_000);
    });

    for (const { keeps, check } of scenarios) test(`upgraded: ${keeps}`, check);

    // The release before's FUSE manager runs with its own settings, which it cannot be given anew: this release's daemon has another
    // started in its place, the one before serving what still runs on it, as the scenarios' sessions did.
    test("upgraded: the agent image's layers are served by a FUSE manager of this release's settings", { skip: TARGET !== "host" && "a node's container is made anew, its manager with it" }, async () => {
      const said = await onNode(`${CLUSTER}-server-0`, `for p in $(pgrep -x stargz-fuse-man); do echo "$(tr '\\0' '\\n' <"/proc/$p/environ" | grep '^GO' | xargs) $(ls -l "/proc/$p/fd" | grep -c /dev/fuse)"; done; true`);
      assert.match(said, /^GOGC=50 [1-9]\d*$/mu, said);
    });

    // On this release's bayma, the folder conversation's REPL sessions, its instance let go, as
    // an idle one is, come back whole: the box's path once its folders run what this release pins.
    // Its instance made on the release before keeps its pod, and that pod's bayma, across the
    // upgrade until it is let go, and a bayma may refuse another's snapshot of its processes: so it is
    // let go first, and the sessions set in the instance made anew, on this release's bayma.
    test("upgraded, on this release's bayma: the folder conversation's REPL sessions, its instance let go, come back whole, its thread counting on", { timeout: 30 * 60_000 }, async (t) => {
      /** Each of the folder chat's instances still running, and the bayma image it runs, as kubelet says it. */
      const folderImages = async () =>
        (await folderInstances()).filter((pod) => !pod.metadata?.deletionTimestamp)
          .map((pod) => `${pod.metadata?.name} runs ${pod.status?.containerStatuses?.find(({ name }) => name === "bayma")?.imageID ?? "no bayma yet"}`).join("; ");
      const conversation = folderInstance.key.slice(folderInstance.key.indexOf(":", "folder:".length) + 1);
      const restarted = /its folder instance of [^\n]+ is let go, its REPL sessions saved, its failed binds forgotten; the next message makes it anew/u;
      assert.match(await alasioOk("folder", "restart", conversation), restarted);
      const value = `kept on this release by ${folderInstance.name}`;
      const set = await inAlasio<FolderReplsSet>("./folder-repl.ts", "set", GATEWAY_MCP, await mainKeyToken(folderInstance.key), value);
      const setOn = await folderImages();
      t.diagnostic(`the sessions set as ${setOn}`);
      // The one instance the sessions are set in, made anew, runs the sandboxes' own image, of the bayma this release pins.
      const running = (await folderInstances()).filter((pod) => !pod.metadata?.deletionTimestamp);
      assert.equal(running.length, 1, setOn);
      assert.match(running[0]?.spec?.containers.find(({ name }) => name === "bayma")?.image ?? "", /\/alasio-agent[:@]/u, setOn);
      assert.match(await alasioOk("folder", "restart", conversation), restarted);
      const seen = await inAlasio<FolderReplsRead>("./folder-repl.ts", "read", GATEWAY_MCP, await mainKeyToken(folderInstance.key), set.python, set.bun);
      const readOn = await folderImages();
      t.diagnostic(`the sessions read as ${readOn}`);
      assert.deepEqual(
        [seen.python.live, seen.python.checkpointed, seen.python.counting, seen.bun.live, seen.bun.checkpointed],
        [value, value, true, value, value],
        `${JSON.stringify(seen)}; set as ${setOn}; read as ${readOn}`,
      );
      assert.ok((seen.python.count ?? 0) > set.count, `the count went on from ${set.count}: ${JSON.stringify(seen)}`);
      for (const notice of [seen.python.notice, seen.bun.notice]) assert.match(notice ?? "", FOLDER_CAME_BACK_WHOLE);
    });

    // The folders' bayma changed to one of other runtimes: a snapshot is of its bayma's runtimes,
    // which another without them refuses, so the folder's REPLs come back from their checkpoints.
    test("upgraded: the folders' bayma changed and the folder's instance restarted, its REPLs come back from their checkpoints, what those keep intact", { timeout: 30 * 60_000 }, async () => {
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      config.install.host = { ...config.install.host, baymaImage: OTHER_BAYMA };
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
      const conversation = folderInstance.key.slice(folderInstance.key.indexOf(":", "folder:".length) + 1);
      assert.match(await alasioOk("folder", "restart", conversation), /its folder instance of [^\n]+ is let go, its REPL sessions saved, its failed binds forgotten; the next message makes it anew/u);
      const seen = await inAlasio<FolderReplsRead>("./folder-repl.ts", "read", GATEWAY_MCP, await mainKeyToken(folderInstance.key), folderRepls.python, folderRepls.bun);
      const kept = `kept by ${folderInstance.name}`;
      assert.deepEqual([seen.python.live, seen.python.checkpointed, seen.python.counting, seen.bun.live, seen.bun.checkpointed], [null, kept, false, null, kept], JSON.stringify(seen));
      for (const notice of [seen.python.notice, seen.bun.notice]) assert.match(notice ?? "", CAME_BACK_FROM_CHECKPOINT);
      const instance = (await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" }))
        .find((pod) => pod.metadata?.annotations?.["alasio.dev/binding-key"] === folderInstance.key);
      assert.match(instance?.spec?.containers.find(({ name }) => name === "bayma")?.image ?? "", new RegExp(`@${OTHER_BAYMA.digest}$`, "u"));
    });

    // The release the session restored before the upgrade runs, kept as it does, is removed by the next up once nothing runs it
    // and no snapshot names it: the session released, as idle sessions are again, and its workspace deleted, its snapshots
    // forgotten with it.
    test("upgraded: the gVisor release kept as a pod ran it is removed, with its RuntimeClass, by the next up once none runs it and no snapshot names it", { timeout: 60 * 60_000 }, async (t) => {
      const dropped = running;
      if (dropped === null) return void t.skip(NOTHING_DROPPED);
      await configured((sessions) => {
        sessions.snapshots["releaseAfter"] = `${RELEASE_AFTER_SECONDS}s`;
        delete sessions.snapshots["liveEvery"];
      });
      // Kept by that up too, as the session runs it still.
      assert.ok((await releasesKept()).includes(dropped.release), `gVisor ${dropped.release} is not kept`);
      await untilReleased(RUNNING_SESSION, Date.now());
      assert.equal((await gatewayCall(await mainToken(RUNNING_SESSION), "DELETE", "/workspace")).status, 204);
      assert.ok(!(await releasesSnapshotsName())?.has(dropped.release), `a snapshot names ${dropped.release}`);
      // Its pod gone, and every pod's release told, as pods made before the upgrade made gvisor anew have ended.
      await until(`no pod running gVisor ${dropped.release}, and every pod's release told`, async () => {
        const used = await releasesPodsRun();
        return used !== null && !used.has(dropped.release) ? true : undefined;
      }, 600_000);
      const up = await alasio("up", "--timeout", "20m");
      assert.equal(up.code, 0, `${up.stdout}${up.stderr}`);
      assert.ok(`${up.stdout}${up.stderr}`.includes(`stop the sandboxes of gVisor ${dropped.release}, which alasio no longer keeps`), `${up.stdout}${up.stderr}`);
      assert.ok(!(await releasesKept()).includes(dropped.release), `gVisor ${dropped.release} is kept still`);
      assert.ok(!existsSync(gvisorDirectory(dropped.release)), `gVisor ${dropped.release} is installed still`);
    });

    // The session restored on the release before is restored whole, never into the release before's standby, which is gone:
    // under a gVisor release whose shim this release restores into no standby with, into a pod of its own, keeping none on
    // its node; under one it restores into standbys with, as it would be under this release's own. A session saved under
    // the current release, whose shim takes its socket in /run/gvisor/standby alone, is restored into the standby its node
    // keeps after a restore there, whole, its socket there, its shim's.
    test("upgraded: a session saved under the release before's gVisor release is restored whole, into a pod of its own and keeping no standby where this release restores into none under it; one saved under the current release is restored into the standby its node keeps, its socket in /run/gvisor/standby", { timeout: 60 * 60_000 }, async (t) => {
      if (standbyBefore === null) return void t.skip(NO_STANDBY);
      const { configFile } = paths();
      if (JSON.parse(readFileSync(configFile, "utf8")).install.sessions.snapshots["releaseAfter"] !== `${RELEASE_AFTER_SECONDS}s`) {
        await configured((sessions) => void (sessions.snapshots["releaseAfter"] = `${RELEASE_AFTER_SECONDS}s`));
      }
      // Which this release pins too, or keeps as the session's snapshot names it.
      const before = (await releasesKept()).find((release) => gvisorRuntimeClass(release) === standbyBefore?.runtimeClassName);
      assert.ok(before !== undefined, `${standbyBefore.runtimeClassName} is of no release kept`);
      const standing = restoresIntoStandby(before, NODE_PINS.gvisor.restoresIntoStandbySince ?? "");
      // Released, under the release before's, which took its snapshot: restored, its REPL whole, never into the release
      // before's standby; where this release restores into no standby under it, into a pod made for it.
      await untilReleased(STANDBY_SESSION, Date.now());
      assert.equal((await snapshotOf(STANDBY_SESSION))?.release, before);
      const { name: restored, node } = await bindSession(STANDBY_SESSION);
      assert.notEqual(restored, standbyBefore.name);
      assert.equal((await sessionPod(STANDBY_SESSION)).spec?.runtimeClassName, standbyBefore.runtimeClassName);
      if (!standing) {
        assert.ok((await gatewayLogs()).some((line) => line.includes(`restoring ${SESSIONS}/${STANDBY_SESSION} on ${node} from its snapshot `)), `the gateway logged no restore of ${STANDBY_SESSION} into ${restored}, a pod made for it`);
      }
      const seen = await repl.read(STANDBY_SESSION, standbyRepl);
      assert.deepEqual([seen.live, seen.checkpointed], [`restored on ${PREVIOUS}`, `restored on ${PREVIOUS}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      if (!standing) {
        // None kept after it under its release, well past when one would be made: the one the node may keep under the
        // current release, of a restore after the upgrade, aside.
        await sleep(STANDBY_AFTER_MS + 30_000);
        const kept = await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: `${STANDBY_LABEL}=${node}` });
        assert.deepEqual(kept.filter(({ spec }) => spec?.runtimeClassName === standbyBefore?.runtimeClassName).map(({ metadata }) => metadata?.name), []);
      }

      // A session of the current release: restored once, which keeps a standby on its node, then restored into it.
      const current = await newSession("none");
      const { sessionId } = await repl.set(current, `restored into a standby by ${current}`);
      await untilReleased(current, Date.now());
      const [release] = gvisorReleases(NODE_PINS);
      assert.equal((await snapshotOf(current))?.release, release);
      // The standby its node keeps after this restore, which takes the place of any it kept before, as one kept after the
      // restore of the session saved under the release before's, where it restores into standbys too.
      const bound = Date.now();
      const { node: on } = await bindSession(current);
      const [standby] = await until(`a standby running on ${on}, made after the restore of ${current}`, async () => {
        // Its creation time, of whole seconds, no later than when it was made.
        const running = (await standbysRunning(on)).filter(({ metadata }) => new Date(metadata?.creationTimestamp ?? 0).getTime() >= bound - 1000);
        return running.length > 0 ? running : undefined;
      }, 300_000);
      const name = standby?.metadata?.name ?? "";
      assert.equal(standby?.spec?.runtimeClassName, gvisorRuntimeClass(release ?? ""));
      assert.equal(standby?.metadata?.annotations?.[STANDBY_ANNOTATION], standbySocket(SESSIONS, name));
      // Its shim's socket, root's alone, in the directory the shims made, root's, which none but root may write to.
      assert.equal((await onNode(on, `stat -c '%U %a %F' ${STANDBY_SOCKETS} ${standbySocket(SESSIONS, name)}`)).trim(), `root 700 directory\nroot 600 socket`);
      await untilReleased(current, Date.now());
      assert.deepEqual(await bindSession(current), { name, node: on });
      assert.ok((await gatewayLogs()).some((line) => line.includes(`restoring ${SESSIONS}/${current} on ${on} into the standby ${name} `)), `the gateway logged no restore of ${current} into ${name}`);
      const again = await repl.read(current, sessionId);
      assert.deepEqual([again.live, again.checkpointed], [`restored into a standby by ${current}`, `restored into a standby by ${current}`]);
      assert.match(again.notice ?? "", CAME_BACK_WHOLE);
    });

    // The release before's FUSE manager, where this release's settings had another started in its place, serves its pods until each
    // has been replaced, as all have by now; its caches, gigabytes, are no other manager's to delete.
    test("upgraded: one FUSE manager is left, and nothing in the caches of those before it", { skip: TARGET !== "host" && "a node's container is made anew, its manager with it", timeout: 20 * 60_000 }, async (t) => {
      let said = "";
      await until("the release before's FUSE manager and its caches gone", async () => {
        said = await onNode(`${CLUSTER}-server-0`, [
          "for p in $(pgrep -x stargz-fuse-man); do echo \"manager $p $(ls -l /proc/$p/fd | grep -c /dev/fuse)\"; done",
          "since=$(stat -c %Y /run/containerd-stargz-grpc/fuse-manager.sock)",
          "for d in /var/lib/containerd-stargz-grpc/stargz/*cache/*; do if [ \"$(stat -c %W $d)\" -lt \"$since\" ]; then find $d -type f; fi; done | wc -l",
        ].join("; "));
        return /^manager \d+ [1-9]\d*\n0\s*$/u.test(said) ? true : undefined;
      }, 15 * 60_000).catch((error: unknown) => {
        throw new Error(`${String(error)}: ${said}`);
      });
      const logs = await Promise.all([...(await nodeAgents()).values()].map((agent) => kube.logs(NAMESPACE, agent, "node-agent")));
      const cleared = logs.flatMap((log) => log.split("\n")).filter((line) => line.includes("left in its caches on the node"));
      t.diagnostic(cleared.join("; ") || "nothing was left, as the release before's manager serves on");
    });
  });
}

describe("alasio's command line, on the alasio it installed", () => {
  test("status says the cluster's nodes run, and each of alasio's workloads is ready", async () => {
    const said = await alasioOk("status");
    if (TARGET === "host") {
      assert.match(
        said,
        /^k3s v\S+ on this machine, with gVisor \S+( and \S+)*, stargz-snapshotter v\S+:\n {2}service k3s: active, enabled\n {2}service stargz-snapshotter, which k3s pulls images through: active\n {2}node \S+: ready\n/u,
      );
    } else {
      assert.match(said, new RegExp(`^cluster ${CLUSTER}, in Docker `, "u"));
      const nodes = [`${CLUSTER}-server-0`, ...Array.from({ length: AGENTS }, (_, index) => `${CLUSTER}-agent-${index}`)];
      for (const node of nodes) assert.ok(said.includes(`\n  ${node}: running\n    stargz-snapshotter's daemon, which k3s pulls images through: running\n`), said);
    }
    assert.ok(said.includes(`  Deployment ${NAMESPACE}/${RELEASE}: ready\n`), said);
    assert.ok(said.includes(`  StatefulSet ${NAMESPACE}/${RELEASE}-neon-pageserver: ready\n`), said);
    // As alasio's pod reads its store, refused by none.
    assert.match(said, /^Codex's login: (kept|none kept, so Codex runs no turn until it is logged in: run `alasio login codex`)$/mu);
    // The object store's copies, as the run gives them, and each volume server's disk, as its metrics say.
    assert.ok(said.includes(AGENTS >= 2 ? "\nthe object store: each object kept twice (replication 001)\n" : "\nthe object store: each object kept once (replication 000)\n"), said);
    const servers = AGENTS >= 2 ? 3 : 1;
    for (let ordinal = 0; ordinal < servers; ordinal += 1) {
      assert.match(said, new RegExp(`\\n {2}${RELEASE}-seaweedfs-volume-${ordinal}: \\S+ \\S+ to fill before it takes no more writes, of \\S+ \\S+ free on its disk`, "u"));
    }
  });

  test("logs shows what alasio and its components log, and names those it has when asked for another", async () => {
    assert.notEqual((await alasioOk("logs")).trim(), "");
    await alasioOk("logs", "lake-query", "--since", "1h");
    const unknown = await alasio("logs", "nothing");
    assert.equal(unknown.code, 1);
    assert.match(unknown.stderr, /^alasio: alasio has no component nothing; it has .*\blake-query\b/mu);
  });

  test("lake answers a query of the analytics lake, in the format asked for", async () => {
    assert.match(await alasioOk("lake", "SELECT 42 AS answer"), /^answer\n-+\n42\n\(1 rows\)$/mu);
    assert.equal((await alasioOk("lake", "--format", "json", "SELECT 42 AS answer")).trim(), '{"answer":42}');
  });
});

let telegram: Forward | undefined;
let sink: Forward | undefined;
let tg: ReturnType<typeof operator>;

/** Creates a session filesystem through /workspace, as the operator does, and binds it through the gateway, as its first turn would: its volume id. */
async function newSession(net: NetMode) {
  await tg.calls();
  await tg.say("/workspace");
  await tg.choose(/New empty workspace/u);
  await tg.choose(net === "full" ? /Full internet/u : /No internet/u);
  const created = await tg.waitFor((call) => /Created and mounted session workspace/u.test(call.payload.text ?? ""));
  const volumeId = /fs-[0-9a-f]+/u.exec(created.payload.text ?? "")?.[0];
  assert.ok(volumeId, `alasio named no workspace: ${created.payload.text}`);
  recordSession(volumeId, net);
  await bindSession(volumeId);
  return volumeId;
}

/** The pod main's session `volumeId` is bound to now, which there must be. */
async function sessionPod(volumeId: string): Promise<V1Pod> {
  const bound = await boundPodOf(volumeId);
  assert.ok(bound, `no pod is bound to the session ${volumeId}`);
  const pod = await kube.get<V1Pod>(ref("Pod", bound.name, SESSIONS));
  assert.ok(pod, `the pod ${bound.name} of the session ${volumeId} is gone`);
  return pod;
}

const probe = (target: string) => `fetch(${JSON.stringify(target)},{signal:AbortSignal.timeout(5000)}).then(r=>console.log("open"),e=>console.log("blocked"))`;

/** That the session, which has no internet, reaches neither the internet, nor the cluster's API server, nor a resolver. */
async function assertNoInternet(volumeId: string): Promise<void> {
  assert.equal((await inSession(volumeId, probe("http://1.1.1.1"))).trim(), "blocked");
  assert.equal(await reachability((code) => inSession(volumeId, code), "process.env.KUBERNETES_SERVICE_HOST", 443), "blocked");
  assert.match(await inSession(volumeId, 'require("dns").promises.lookup("example.com").then(()=>console.log("resolved"),()=>console.log("no dns"))'), /no dns/u);
}

const roundtrip = (volumeId: string) => inAlasio<RoundtripSeen>("./session-roundtrip.ts", volumeId);

if (inShard("sessions")) {
  describe("alasio on Kubernetes", () => {
    let none: string;
    let full: string;

    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
    });

    test("a new empty workspace without internet is a session of its own, in a pool's pod, confined, what it runs under a soft core limit of 0", async () => {
      none = await newSession("none");
      const pod = await sessionPod(none);
      assert.equal(pod.metadata?.labels?.["alasio.dev/pool"], "sandboxes-none");
      if (pod.spec?.runtimeClassName === "gvisor") assert.match(await inSession(none, 'console.log(require("fs").readFileSync("/proc/version","utf8"))'), /gvisor/u);
      // As on an Ubuntu host: no core file written as it crashes, unless it raises the limit. Read of the container's
      // first process, whose limits bayma and all it runs inherit: a process an exec starts takes those the container's
      // spec gives, as under runc, and under gVisor too from release-20261102.0 on, which gives each container and each
      // exec a set of its own.
      assert.match(await inSession(none, 'console.log(require("fs").readFileSync("/proc/1/limits","utf8"))'), /^Max core file size\s+0\s/mu);
      await assertNoInternet(none);
      assert.match(await inSession(none, 'console.log(require("fs").existsSync("/var/run/secrets/kubernetes.io/serviceaccount"))'), /false/u);
    });

    test("runs each of alasio's images pulled whole, the lake's held on its nodes, but the sessions' agent image, on remote snapshots, the first session's pulled lazily in seconds", { skip: !ESTARGZ && "the run's own images are built whole" }, async () => {
      const session = await sessionPod(none);
      const sessionName = session.metadata?.name ?? "";
      assert.ok(await onRemoteSnapshot(SESSIONS, sessionName), `${SESSIONS}/${sessionName} runs on no remote snapshot`);
      // Each read from its node's disk, none of it through stargz-snapshotter's FUSE (tooling/push-whole.sh).
      const whole: [string, string][] = [
        [NAMESPACE, await kube.runningPod(NAMESPACE, RELEASE)],
        [NAMESPACE, await kube.runningPod(NAMESPACE, componentName("lake-query"))],
        [NAMESPACE, await kube.runningPod(NAMESPACE, componentName("grafana"))],
        [NAMESPACE, await kube.runningPod(NAMESPACE, componentName("collector"))],
        [NAMESPACE, await kube.runningPod(NAMESPACE, componentName("webhook"))],
        [NAMESPACE, `${componentName("log")}-0`],
      ];
      for (const [namespace, name] of whole) assert.equal(await onRemoteSnapshot(namespace, name), false, `${namespace}/${name} runs on a remote snapshot`);
      // The lake's image held on each of its nodes, as its loader and intake wake from none there.
      const lakeHolder = ref("DaemonSet", componentName("lake-image"), NAMESPACE);
      await kube.awaitReady([lakeHolder], "5 minutes");
      // Its holder, PID 1 of its own, no tini, ends on the SIGTERM a stop sends it, by itself, 0, not left to its grace's kill.
      const [holderPod] = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("lake-image")) });
      const holderName = holderPod?.metadata?.name ?? assert.fail("the lake's image held by no pod");
      await kube.execOk(NAMESPACE, holderName, ["sh", "-c", "kill -TERM 1"], { container: "image" }).catch(() => "");
      const ended = await until("the lake's holder to end on its SIGTERM", async () =>
        (await kube.get<V1Pod>(ref("Pod", holderName, NAMESPACE)))?.status?.containerStatuses?.[0]?.lastState?.terminated, 60_000);
      assert.deepEqual([ended.exitCode, ended.signal ?? null], [0, null]);
      // Its FUSE manager's garbage bounded by what lives, as inherited from the daemon, and by no limit in bytes, past which Go collects without pause.
      const node = session.spec?.nodeName ?? "";
      const collected = await onNode(node, `for p in /proc/[0-9]*; do [ "$(cat "$p/comm" 2>/dev/null)" = stargz-fuse-man ] && tr '\\0' '\\n' <"$p/environ" | grep '^GO'; done; true`);
      assert.equal(collected.trim(), "GOGC=50");
      // The release before's agent image, on no node yet, pulled alone, once alasio is up: its
      // pools' pods pulled this release's as alasio came up, beside every other image of
      // alasio's, which some pulls waited behind, 12 to 36 s. kubelet says how long it took,
      // lazily, its pod on remote snapshots, but for the layers this release's shares with it
      // where they did not change. Whole, an agent's image took 44 to 58 s on a runner, alone.
      const image = `ghcr.io/eaucoin/alasio-agent:${PREVIOUS ?? assert.fail("the run names no release before")}`;
      const PULLING = "alasio-e2e-pull";
      await kube.apply({ apiVersion: "v1", kind: "Namespace", metadata: { name: PULLING, labels: { "pod-security.kubernetes.io/enforce": "restricted" } } });
      try {
        const pod: V1Pod = {
          apiVersion: "v1",
          kind: "Pod",
          metadata: { name: "agent", namespace: PULLING },
          spec: {
            nodeName: node,
            securityContext: { runAsNonRoot: true, runAsUser: 1000, runAsGroup: 1000, seccompProfile: { type: "RuntimeDefault" } },
            containers: [{ name: "agent", image, command: ["sleep", "infinity"], securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] }, readOnlyRootFilesystem: true } }],
          },
        };
        await kube.apply(pod);
        const pulled = await until("the agent's image pulled alone", async () => {
          const events = await kube.list<CoreV1Event>("Event", { namespace: PULLING, fieldSelector: "reason=Pulled,involvedObject.name=agent" });
          return events.flatMap(({ message }) => /^Successfully pulled image "[^"]*" in (\S+) /u.exec(message ?? "")?.[1] ?? [])[0];
        }, 300_000);
        await until("the agent's image's pod running", async () => ((await kube.get<V1Pod>(ref("Pod", "agent", PULLING)))?.status?.containerStatuses?.[0]?.state?.running ? true : undefined), 300_000);
        console.error(`# ${image}, on no node before, pulled lazily alone in ${goSeconds(pulled)} s`);
        assert.ok(await onRemoteSnapshot(PULLING, "agent"), `${image} runs on no remote snapshot`);
        assert.ok(goSeconds(pulled) < 30, `${image} took ${pulled} to pull alone`);
      } finally {
        await kube.remove(ref("Namespace", PULLING)).catch(() => {});
      }
    });

    test("lets go of a language once no session used it for sessions.languages.unusedFor, under a session that read it, which reads it again as it was, and keeps what every session reads whole", { skip: !ESTARGZ && "the run's own images are built whole" }, async () => {
      const node = (await sessionPod(none)).spec?.nodeName ?? "";
      interface Layer { readonly kind: string; readonly whole: boolean; readonly cache: string | null }
      const layers = async (kind: string) => Object.values((JSON.parse(await onNode(node, "cat /run/alasio/node-agent/languages.json")) as { readonly layers: Record<string, Layer> }).layers).filter((layer) => layer.kind === kind);
      const holding = async (caches: readonly string[]) => Number(await onNode(node, `cd /var/lib/containerd-stargz-grpc/stargz/fscache && find ${caches.join(" ")} -type f ! -path '*/wip/*' | wc -l`));
      await until("what every session reads whole on the node", async () => {
        const every = await layers("every");
        return every.length > 0 && every.every(({ whole }) => whole) ? true : undefined;
      }, 600_000);
      // Lean run, and a hundred files of its library, from the `from`th on.
      const read = (from: number) => inSession(none, `
        const { readdirSync, readFileSync } = require("node:fs");
        const lean = "/opt/bayma/payload/lean";
        const files = readdirSync(lean, { recursive: true, withFileTypes: true }).filter((each) => each.isFile()).map((each) => each.parentPath + "/" + each.name).sort();
        const hash = require("node:crypto").createHash("sha256");
        for (const file of files.slice(${from}, ${from + 100})) hash.update(readFileSync(file));
        const binary = files.find((file) => file.endsWith("/bin/lean"));
        console.log(files.length, hash.digest("hex"), require("node:child_process").execFileSync(binary, ["--version"], { encoding: "utf8" }).trim());`);
      const first = await read(0);
      assert.match(first, /^\d{3,} [0-9a-f]{64} Lean \(version /u);
      const caches = await until("Lean's files on the node found", async () => {
        const found = (await layers("lean")).flatMap(({ cache }) => cache ?? []);
        return found.length > 0 ? found : undefined;
      }, 240_000);
      await until("Lean's files let go, unused", async () => ((await holding(caches)) === 0 ? true : undefined), 480_000);
      // Those its sandbox holds open since, and others, fetched again.
      assert.equal(await read(0), first);
      assert.match(await read(100), /^\d{3,} [0-9a-f]{64} Lean \(version /u);
      assert.ok((await holding(caches)) > 0, "what was read again is kept again");
      assert.ok((await layers("every")).every(({ whole }) => whole));
    });

    test("pins the pods' sandbox image, k3s's own, by the name containerd's CRI pulls it by, so neither a prune of the node's images nor kubelet's collection deletes it", async () => {
      const server = `${CLUSTER}-server-0`;
      const fallback = /--pause-image value[^\n]*\(default: "([^"]+)"\)/u.exec(await onNode(server, "k3s agent --help"))?.[1];
      assert.equal(fallback, NODE_PINS.k3s.pauseImage, "cluster/node/pins.json's pauseImage is not k3s's own");
      const { status } = JSON.parse(await onNode(server, `crictl inspecti -o json '${SANDBOX_IMAGE}'`)) as { status: { pinned?: boolean } };
      assert.equal(status.pinned, true, `the CRI holds ${SANDBOX_IMAGE} unpinned`);
      // What containerd holds of each image's content: none of the layers stargz-snapshotter's daemon reads lazily.
      console.error(`# the node's images, as containerd checks their content:\n${(await onNode(server, "ctr -n k8s.io images check")).trimEnd()}`);
    });

    test("runs each program of alasio's image under tini, the first of its pod's PIDs, so a SIGTERM that comes before the program handles it ends it, and with no core file written as it crashes, as on an Ubuntu host", async () => {
      const image = (await kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE)))?.spec?.template.spec?.containers[0]?.image;
      // Of each pod of PIDs of its own, as one of the node's PIDs has the node's first.
      const pods = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE })).filter(({ metadata, spec, status }) => !metadata?.deletionTimestamp && !spec?.hostPID && status?.phase === "Running");
      const first = await Promise.all(pods.flatMap(({ metadata, spec, status }) =>
        (spec?.containers ?? [])
          .filter(({ name, image: its }) => its === image && status?.containerStatuses?.some((each) => each.name === name && each.state?.running))
          .map(async ({ name }): Promise<[string, string, string]> => {
            const read = (path: string) => kube.execOk(NAMESPACE, metadata?.name ?? "", ["cat", path], { container: name });
            // The size of its core files, as the kernel holds the program and all it runs to, unless they raise it.
            const core = /^Max core file size\s+(\S+)/mu.exec(await read("/proc/1/limits"))?.[1] ?? "";
            return [`${metadata?.labels?.["app.kubernetes.io/component"] ?? metadata?.name}/${name}`, (await read("/proc/1/cmdline")).split("\0")[0] ?? "", core];
          })
      ));
      const programs = new Set(first.map(([program]) => program));
      for (const program of ["alasio/alasio", "sandbox-gateway/sandbox-gateway", "receiver/receiver", "neon-control/neon-control", "image/image"]) assert.ok(programs.has(program), `no ${program} ran: ${[...programs].join(", ")}`);
      assert.deepEqual(first.filter(([, program]) => program !== "/usr/bin/tini"), []);
      assert.deepEqual(first.filter(([, , core]) => core !== "0"), []);
    });

    test("a new workspace with internet reaches the internet and nothing private", async () => {
      full = await newSession("full");
      assert.equal((await sessionPod(full)).metadata?.labels?.["alasio.dev/pool"], "sandboxes-full");
      assert.equal((await inSession(full, probe("https://example.com"))).trim(), "open");
      assert.equal(await reachability((code) => inSession(full, code), "process.env.KUBERNETES_SERVICE_HOST", 443), "blocked");
      const other = (await sessionPod(none)).status?.podIP;
      assert.ok(other, `the session ${none} has no address`);
      assert.equal((await inSession(full, probe(`http://${other}:7290/mcp`))).trim(), "blocked");
      assert.match(await inSession(full, `require("dns").promises.lookup("${GATEWAY}.${NAMESPACE}.svc.cluster.local").then(()=>console.log("resolved"),()=>console.log("unresolved"))`), /unresolved/u);
    });

    test("a session's bayma answers the gateway alone, which passes it a request only with a token of its own environment's key", async () => {
      const gateway = `http://${GATEWAY}.${NAMESPACE}.svc.cluster.local:${GATEWAY_PORT}/mcp`;
      const status = async (url: string, headers: string[]) => (await inAlasioContainer(["curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "5", ...headers, url])).trim();
      assert.equal(await status(gateway, []), "401");
      assert.equal(await status(gateway, ["-H", "Authorization: Bearer wrong"]), "401");
      // bayma's answer, through the gateway, to what is no MCP session's.
      assert.equal(await status(gateway, ["-H", `Authorization: Bearer ${await mainToken(none)}`]), "400");
      // Not alasio, which reaches the gateway alone, nor anything else.
      const address = (await sessionPod(none)).status?.podIP;
      assert.ok(address, `the session ${none} has no address`);
      assert.equal(await reachability(inAlasioNode, JSON.stringify(address), 7290), "blocked");
      const stub = await kube.runningPod(STAND_INS, TELEGRAM.name);
      for (const url of [gateway, `http://${address}:7290/mcp`]) assert.equal((await kube.execOk(STAND_INS, stub, ["node", "-e", probe(url)], { container: TELEGRAM.container })).trim(), "blocked", url);
    });

    test("alasio reaches a session's bayma and reads its files through the gateway, none outside them, and a session released is read still and brought up again with them", async () => {
      const seen = await roundtrip(none);
      assert.equal(seen.exec, '"written"');
      assert.match(seen.read ?? "", /^hello from /u);
      assert.equal(seen.missing, "file not found");
      assert.equal(seen.outside, "not in the session's files");
      assert.equal(seen.whileReleased, seen.read);
      assert.equal(seen.execAfterBind, JSON.stringify(seen.read));
    });

    test("a folder conversation's bayma is its instance, bound through the gateway, working on the machine as the operator, in their home", { skip: !HOST_PROFILE && "folder workspaces are for a single node" }, async () => {
      const { home } = paths();
      const { url, seen } = await inAlasio<FolderBaymaSeen>("./folder-bayma.ts").catch(async (error: unknown) => {
        // What the gateway said of the folder's binds, and the pods there are of them.
        const gateway = await kube.runningPod(NAMESPACE, GATEWAY);
        const said = (await kube.logs(NAMESPACE, gateway, GATEWAY_COMPONENT).catch(String)).split("\n").filter((line) => /folder/u.test(line)).slice(-40);
        const pods = (await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE })).map(({ metadata, status }) => ({ name: metadata?.name, phase: status?.phase, containers: status?.containerStatuses?.map(({ state }) => state) }));
        console.error(`# the gateway of the folder's binds:\n${said.join("\n")}\n# the folders' pods: ${JSON.stringify(pods)}`);
        throw error;
      });
      assert.equal(url, `http://${GATEWAY}.${NAMESPACE}.svc.cluster.local:${GATEWAY_PORT}/mcp`);
      assert.deepEqual(seen, { uid: HOST_USER, home });
      // The gateway's pod of the folder pool, bound, on the conversation's state directory, never started again.
      const [instance, ...others] = await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" });
      assert.deepEqual(others, []);
      assert.match(instance?.metadata?.name ?? "", /^bayma-[0-9a-f]{16}-[0-9a-z]{5}$/u);
      assert.equal(instance?.metadata?.annotations?.["alasio.dev/binding-key"], "folder:claude:e2e:folder");
      assert.equal(instance?.spec?.restartPolicy, "Never");
      assert.match(instance?.spec?.containers[0]?.args?.join(" ") ?? "", /--state-dir \/\S+\/claude\/e2e-folder$/u);
      // The operator's home is the machine's, shared between alasio and the folder's bayma.
      assert.equal(readFileSync(`${home}/e2e-folder-proof`, "utf8"), `written by ${HOST_USER}`);
      assert.equal(await inAlasioContainer(["cat", `${home}/e2e-folder-proof`]), `written by ${HOST_USER}`);
    });

    test("a folder conversation's bayma runs code in each of its runtimes as the operator, whose user is none the image has", { skip: !HOST_PROFILE && "folder workspaces are for a single node", timeout: 30 * 60_000 }, async () => {
      const printed = await inAlasio<FolderRuntimes>("./folder-repl.ts", "runtimes", GATEWAY_MCP, await mainKeyToken("folder:claude:e2e:folder"));
      assert.deepEqual(printed, { bun: "3", python: "3", "dotnet-script": "3", rust: "3", c: "3", cpp: "3", lean: "3", go: "3" });
    });

    test("a folder conversation's instance restarted saves its REPL sessions whole as it stops, and the next bind's restores them", { skip: !HOST_PROFILE && "folder workspaces are for a single node", timeout: 20 * 60_000 }, async () => {
      const key = "folder:claude:e2e:folder";
      const set = await inAlasio<FolderReplsSet>("./folder-repl.ts", "set", GATEWAY_MCP, await mainKeyToken(key), "kept by e2e:folder");
      const [before] = await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" });
      assert.match(await alasioOk("folder", "restart", "e2e:folder"), /^Claude: its folder instance of e2e:folder is let go, its REPL sessions saved, its failed binds forgotten; the next message makes it anew$/mu);
      const seen = await inAlasio<FolderReplsRead>("./folder-repl.ts", "read", GATEWAY_MCP, await mainKeyToken(key), set.python, set.bun);
      assert.deepEqual([seen.python.live, seen.python.checkpointed, seen.python.counting, seen.bun.live, seen.bun.checkpointed], ["kept by e2e:folder", "kept by e2e:folder", true, "kept by e2e:folder", "kept by e2e:folder"], JSON.stringify(seen));
      assert.ok((seen.python.count ?? 0) > set.count, JSON.stringify(seen));
      for (const notice of [seen.python.notice, seen.bun.notice]) assert.match(notice ?? "", FOLDER_CAME_BACK_WHOLE);
      // A pod of its own, made anew.
      const [after] = await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" });
      assert.notEqual(after?.metadata?.uid, before?.metadata?.uid);
    });

    test("a folder conversation's Claude Code, and its Codex, reach their bayma again through the loopback alone, at the same address, as the sandbox gateway starts again between their calls and mid-call, and once it was away past the loopback's bound, its REPL session kept", { skip: !HOST_PROFILE && "folder workspaces are for a single node", timeout: 30 * 60_000 }, async () => {
      const gateways = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("sandbox-gateway")) });
      const instances = () => kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" });
      const GATEWAY_DEPLOYMENT = ref("Deployment", GATEWAY, NAMESPACE);
      for (const harness of ["claude", "codex"] as const) {
        const key = `folder:${harness}:e2e:restart`;
        const mark = `e2e-restart-${harness}-${Date.now()}`;
        try {
          const running = inAlasio<FolderRestartSeen>("./folder-gateway-restart.ts", harness, mark);
          /** The gateway started again as the script asks for `step`: how long from its pods' deletion until one of its own is ready again. */
          const restarted = async (step: string) => {
            await until(`the script to ask for ${step}`, async () => ((await inAlasioContainer(["sh", "-c", `test -e /tmp/${mark}-${step} && echo asked || true`])).trim() === "asked" ? true : undefined), 600_000);
            const before = new Set((await gateways()).map(({ metadata }) => metadata?.uid));
            const deleted = Date.now();
            for (const { metadata } of await gateways()) await kube.remove(ref("Pod", metadata?.name ?? "", NAMESPACE));
            await until("a gateway of its own ready again", async () =>
              (await gateways()).some(({ metadata, status }) => !before.has(metadata?.uid) && status?.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")) ? true : undefined, 300_000);
            const unreachedMs = Date.now() - deleted;
            await inAlasioContainer(["touch", `/tmp/${mark}-${step}-done`]);
            return unreachedMs;
          };
          /**
           * The gateway away as the script asks for `step`, for less than GATEWAY_RESTART_MS: scaled to
           * none, the script told once each of its pods is stopping (`-deleted`), its Service routing to
           * none, so that a connection to it is refused then, as each pod lingers refusing too
           * (src/binder/server.ts STOP_LINGER_MS), and started again 5 s on, until one is ready: how long
           * it was away.
           */
          const bounced = async (step: string) => {
            await until(`the script to ask for ${step}`, async () => ((await inAlasioContainer(["sh", "-c", `test -e /tmp/${mark}-${step} && echo asked || true`])).trim() === "asked" ? true : undefined), 600_000);
            const away = Date.now();
            await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 0 } });
            const stoppingNow = await until("every gateway stopping", async () => {
              const now = await gateways();
              return now.every(({ metadata }) => metadata?.deletionTimestamp) ? new Set(now.map(({ metadata }) => metadata?.uid)) : undefined;
            }, 300_000);
            await inAlasioContainer(["touch", `/tmp/${mark}-${step}-deleted`]);
            await sleep(5_000);
            await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 1 } });
            await until("a gateway ready again", async () =>
              (await gateways()).some(({ metadata, status }) => !metadata?.deletionTimestamp && status?.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")) ? true : undefined, 300_000);
            const awayMs = Date.now() - away;
            // And those stopped gone, their linger and their grace past: none left lingering on.
            await until("the stopped gateways gone", async () => ((await gateways()).some(({ metadata }) => stoppingNow.has(metadata?.uid)) ? undefined : true), 120_000);
            await inAlasioContainer(["touch", `/tmp/${mark}-${step}-done`]);
            return awayMs;
          };
          /** The gateway stopped as the script asks for `step`, its Deployment scaled to none, once none of its pods is left. */
          const stopped = async (step: string) => {
            await until(`the script to ask for ${step}`, async () => ((await inAlasioContainer(["sh", "-c", `test -e /tmp/${mark}-${step} && echo asked || true`])).trim() === "asked" ? true : undefined), 600_000);
            await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 0 } });
            await until("no gateway left", async () => ((await gateways()).length === 0 ? true : undefined), 300_000);
            await inAlasioContainer(["touch", `/tmp/${mark}-${step}-done`]);
            return Date.now();
          };
          /**
           * The gateway started again as the script asks for `step`, of its one replica, once it is
           * ready: no sooner than past GATEWAY_RESTART_MS, with room, from `downAt`, when it was
           * stopped, so the loopback gives up the call made meanwhile.
           */
          const startedAgain = async (step: string, downAt: number) => {
            await until(`the script to ask for ${step}`, async () => ((await inAlasioContainer(["sh", "-c", `test -e /tmp/${mark}-${step} && echo asked || true`])).trim() === "asked" ? true : undefined), 600_000);
            await sleep(Math.max(0, downAt + GATEWAY_RESTART_MS + 15_000 - Date.now()));
            await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 1 } });
            await until("a gateway ready again", async () =>
              (await gateways()).some(({ metadata, status }) => !metadata?.deletionTimestamp && status?.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")) ? true : undefined, 300_000);
            await inAlasioContainer(["touch", `/tmp/${mark}-${step}-done`]);
          };
          /** `step` done as the script asks, or the script's failure where it fails first. */
          const failedFirst = running.then(() => new Promise<never>(() => {}));
          const asked = (step: string) => Promise.race([restarted(step), failedFirst]);
          const idle = await asked("idle");
          const restarting = await Promise.race([bounced("restarting"), failedFirst]);
          const [instance] = (await instances()).filter(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"] === key);
          const calling = await asked("calling");
          // Away for longer than the loopback passes a request on again for.
          const downAt = await Promise.race([stopped("down"), failedFirst]);
          await Promise.race([startedAgain("up", downAt), failedFirst]);
          const seen = await running;
          // The measure of GATEWAY_RESTART_MS: how long the loopback finds no gateway as it starts again.
          console.log(`# ${harness}: the gateway was ready again ${idle} ms after its pods were deleted, ${restarting} ms after it was stopped for 5 s, then ${calling} ms after its pods were deleted under a call; ${JSON.stringify(seen)}`);
          assert.ok(Math.max(idle, restarting, calling) < GATEWAY_RESTART_MS, `the gateway was ready again ${idle} ms, ${restarting} ms, then ${calling} ms after it went, past GATEWAY_RESTART_MS`);
          assert.ok(seen.kept.ok, JSON.stringify(seen.kept));
          // The call under way as the gateway's pods were deleted, let end as they stop, is answered
          // once: neither cut nor passed on again, which would run it twice, for twice as long.
          assert.ok(seen.underway.ok && seen.underway.text.includes("slept") && seen.underway.ms < 35_000, JSON.stringify(seen.underway));
          // One made while the gateway was away past GATEWAY_RESTART_MS fails, the loopback having
          // given it up.
          assert.ok(!seen.during.ok && !seen.during.text.includes("kept through the restart"), JSON.stringify(seen.during));
          // Each read after, by the MCP client as the gateway left it, never told to reconnect, its
          // session's control its own still: the loopback carries it across them all.
          // The one made as the gateway started again passed on once it was ready, as the loopback passes a
          // request whose connection was refused again, and answered.
          for (const after of [seen.afterIdle, seen.restarting, seen.afterUnderway, seen.afterOutage]) {
            assert.ok(after.ok && after.text.includes("kept through the restart"), JSON.stringify(seen));
          }
          // Its instance as it was, never released by the gateway's restarts.
          const [now] = (await instances()).filter(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"] === key);
          assert.equal(now?.metadata?.uid, instance?.metadata?.uid);
        } finally {
          // The gateway of its one replica again, where the test failed while it was stopped.
          await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 1 } });
          await until("a gateway ready", async () =>
            (await gateways()).some(({ metadata, status }) => !metadata?.deletionTimestamp && status?.conditions?.some(({ type, status: is }) => type === "Ready" && is === "True")) ? true : undefined, 300_000);
          // Let go of, so the folder tests after find the folder conversation's instance alone.
          assert.equal((await gatewayCall(await mainKeyToken(key), "POST", "/release")).status, 204);
          await until(`${key}'s instance gone`, async () => ((await instances()).some(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"] === key) ? undefined : true), 300_000);
        }
      }
    });

    test("a folder conversation's exec whose process runs past its instance's memory has that process alone killed: its REPL session, its bayma and its pod live on", { skip: !HOST_PROFILE && "folder workspaces are for a single node", timeout: 20 * 60_000 }, async () => {
      const key = "folder:claude:e2e:folder";
      const instance = async () => (await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" })).find(({ metadata }) => metadata?.deletionTimestamp === undefined);
      // Past the run's 1536Mi (test/e2e/harness.ts).
      const before = await instance();
      const seen = await inAlasio<FolderRunaway>("./folder-repl.ts", "runaway", GATEWAY_MCP, await mainKeyToken(key), "2048");
      // Killed by the kernel (SIGKILL), its session holding what it held, told of no return, as it never left.
      assert.deepEqual(seen, { returncode: -9, kept: "kept through a runaway", notice: null }, JSON.stringify(seen));
      const after = await instance();
      assert.equal(after?.metadata?.uid, before?.metadata?.uid);
      assert.deepEqual(after?.status?.containerStatuses?.map(({ name, restartCount, state }) => [name, restartCount, state?.running !== undefined]), [["bayma", 0, true]]);
    });

    test("no one makes a pod in the folders' namespace but the gateway, which makes none but of the folder template, nor a Secret there but an instance's token", { skip: !HOST_PROFILE && "folder workspaces are for a single node" }, async () => {
      const [instance] = await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" });
      assert.ok(instance?.metadata?.name && instance.spec, "the folder's instance is made");
      const name = instance.metadata.name;
      // As the instance was asked for, under another name, of what the API server adds as it
      // makes a pod and schedules it: with `args` after its bayma's.
      const added = (volume: string) => volume.startsWith("kube-api-access-");
      const copied = (args: readonly string[] = []): V1Pod => {
        const { nodeName: _scheduled, tolerations: _defaulted, ...spec } = structuredClone(instance.spec) as V1PodSpec;
        spec.volumes = (spec.volumes ?? []).filter((volume) => !added(volume.name));
        spec.containers = spec.containers.map((container) => ({
          ...container,
          volumeMounts: (container.volumeMounts ?? []).filter((mount) => !added(mount.name)),
          ...(container.name === "bayma" ? { args: [...(container.args ?? []), ...args] } : {}),
        }));
        return { apiVersion: "v1", kind: "Pod", metadata: { name: name.replace(/.{5}$/u, "e2e00"), labels: instance.metadata?.labels ?? {}, annotations: instance.metadata?.annotations ?? {} }, spec };
      };
      const pods = `/api/v1/namespaces/${HOST_NAMESPACE}/pods`;
      assert.equal(await asAlasio("POST", pods, "application/json", copied()), 403);
      assert.equal(await asGateway("POST", pods, "application/json", copied(["--listen", "0.0.0.0:1"])), 422);
      // Its state anywhere but under the template's state root.
      const elsewhere = copied();
      const args = elsewhere.spec?.containers.find((container) => container.name === "bayma")?.args ?? [];
      args[args.indexOf("--state-dir") + 1] = "/tmp/claude/e2e";
      assert.equal(await asGateway("POST", pods, "application/json", elsewhere), 422);
      // An Opaque Secret named as a token's, holding more than a token; and none of alasio's at all.
      const secrets = `/api/v1/namespaces/${HOST_NAMESPACE}/secrets`;
      const secret = (data: Record<string, string>) => ({ apiVersion: "v1", kind: "Secret", metadata: { name: "e2e-folder-bayma-token" }, type: "Opaque", data });
      assert.equal(await asGateway("POST", secrets, "application/json", secret({ token: "dG9rZW4=", other: "b3RoZXI=" })), 422);
      assert.equal(await asAlasio("POST", secrets, "application/json", secret({ token: "dG9rZW4=" })), 403);
    });

    test("a message runs a turn on Codex, the run's stand-in for it, whose answer reaches the operator, and its spans the lake", async () => {
      await tg.calls();
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("hello");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      await untilInLake("span of Codex's app-server", "select count(*) as n from otel.traces where ServiceName = 'codex-app-server' and SpanName = 'turn/start'");
    });

    test("an image a reply shows from a session workspace is read through the gateway and sent with it", async () => {
      // A PNG of one pixel, written in the session's workspace as its agent would write one.
      const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=";
      await inSession(full, `require("fs").writeFileSync("/workspace/shown.png", Buffer.from(${JSON.stringify(png)}, "base64"))`);
      await tg.calls();
      await tg.say("show /workspace/shown.png");
      // The reply as a rich message, its image uploaded with it.
      const shown = await tg.waitFor((call) => call.method === "sendRichMessage" && Number(call.payload.multipartBytes ?? 0) > 0);
      assert.ok(Number(shown.payload.multipartBytes) >= Buffer.from(png, "base64").length, JSON.stringify(shown.payload));
    });

    test("alasio comes back from alasio restart with its conversation's workspace", async () => {
      assert.equal(await alasioOk("restart"), "alasio restarted; a turn it was running continues.\n");
      await tg.waitFor(asksWhoItsBotIs, 300_000);
      await tg.say("/workspace");
      const panel = await tg.waitFor((call) => /^Session workspace: /mu.test(call.payload.text ?? ""));
      assert.match(panel.payload.text ?? "", new RegExp(`^Session workspace: ${full}, full internet$`, "mu"));
    });

    test("alasio's pod, deleted, is rescheduled on no volume, and its conversation goes on: its mount, the buttons it had sent, and its session", async () => {
      const volumes = (await kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE)))?.spec?.template.spec?.volumes ?? [];
      assert.deepEqual(volumes.filter((volume) => volume.persistentVolumeClaim), []);
      await tg.say("/workspace");
      const panel = await tg.waitFor((call) => /^Session workspace: /mu.test(call.payload.text ?? ""));
      const refresh = tg.buttons(panel).find((button) => button.text === "Refresh");
      assert.ok(refresh && "callback_data" in refresh, "the panel has a Refresh button");
      /** The pods bound to conversations' harnesses, by their uids. */
      const harnessPods = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: BINDING_LABEL }))
          .filter(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"]?.startsWith("harness:") && metadata.deletionTimestamp === undefined)
          .map(({ metadata }) => metadata?.uid)
          .sort();
      const harnesses = await harnessPods();
      assert.notDeepEqual(harnesses, [], "no pod is bound to the conversation's harness");

      const before = await kube.runningPod(NAMESPACE, RELEASE);
      await kube.remove(ref("Pod", before, NAMESPACE));
      await tg.waitFor(asksWhoItsBotIs, 300_000);
      assert.notEqual(await kube.runningPod(NAMESPACE, RELEASE), before);

      // A button sent by the pod that is gone acts in the one that replaced it.
      await tg.press(refresh.callback_data);
      const refreshed = await tg.waitFor((call) => call.method === "editMessageText" && /^Session workspace: /mu.test(call.payload.text ?? ""));
      assert.match(refreshed.payload.text ?? "", new RegExp(`^Session workspace: ${full}, full internet$`, "mu"));

      // The next message goes on in the session the conversation had, on its harness's pod,
      // which alasio's going left bound: its Codex runs it still.
      await tg.say("again");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      assert.deepEqual(await harnessPods(), harnesses);
    });

    test("with idle sessions not frozen, as by default, the node agent freezes no sandbox: a freeze asked of it is answered as of none it freezes", async () => {
      const session = await newSession("none");
      const pod = await sessionPod(session);
      const asked = { namespace: SESSIONS, pod: pod.metadata?.name ?? "" };
      assert.equal((await agentPost(pod.spec?.nodeName ?? "", "/freeze", asked)).status, 501);
      assert.equal((await boundPodOf(session))?.name, pod.metadata?.name);
    });

    test("a message runs a turn on Claude Code, the run's stand-in for it, whose answer reaches the operator, and its transcript the lake", async () => {
      await tg.say("/service claude");
      await tg.waitFor((call) => /^Active: Claude$/mu.test(call.payload.text ?? ""));
      await tg.say("hello, Claude");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === CLAUDE_ANSWER);
      await untilInLake("Claude Code's answer in its transcript", "select count(*) as n from claude.entries where type = 'assistant'");
    });

    // After the tests that reach the stand-ins through port forwards, as a restart of k3s ends them; the webhook's tests forward anew.
    test("keeps pods pulled lazily running through a restart of k3s, and of stargz-snapshotter's daemon with it, the node's workspace mount ready again", { skip: (TARGET !== "host" || !ESTARGZ) && "k3s is restarted on its own where it is a service of the machine's, and its pods pulled lazily" }, async () => {
      const session = await newSession("none");
      const sessionName = (await sessionPod(session)).metadata?.name ?? "";
      // Of alasio-agent's image, which the nodes pull lazily, as alasio's they do not: a session's pool's free pod, and a session's.
      const watched: [string, string][] = [[SESSIONS, await freePoolPod()], [SESSIONS, sessionName]];
      const restarts = () => Promise.all(watched.map(async ([namespace, name]) => (await kube.get<V1Pod>(ref("Pod", name, namespace)))?.status?.containerStatuses?.map(({ restartCount }) => restartCount)));
      const before = await restarts();
      // The daemon's service is part of k3s's, so it restarts with it; its FUSE manager keeps the mounts.
      await onNode("", "systemctl restart k3s");
      // The session's bayma runs a program from its image, once kubelet takes an exec again.
      const ran = () => inSession(session, 'console.log(require("node:fs").readdirSync("/usr/lib").length > 0)').then((said) => said.trim(), () => undefined);
      assert.equal(await until("the session's bayma reached again", async () => await ran(), 300_000), "true");
      assert.deepEqual(await restarts(), before);
      assert.ok(await onRemoteSnapshot(SESSIONS, sessionName));
      // The node's workspace mount, of alasio's image pulled whole, ready again on the mount it kept.
      await kube.awaitReady([ref("DaemonSet", WORKSPACE_MOUNT, NAMESPACE)], "5 minutes");
    });

    // After the tests that reach the stand-ins through port forwards, as the pods it ends take them; the webhook's tests forward anew.
    test("starts again each container that ran on the layers of stargz-snapshotter's FUSE manager once it is killed and its daemon restarts a manager anew, none left on them: a session's bayma, and a free pod of its pool, replaced, so the next bind to the pool is served first time", { skip: (TARGET !== "host" || !ESTARGZ) && "the daemon is a service of the machine's where k3s is, its pods pulled lazily" }, async () => {
      const managers = async () =>
        (await onNode("", 'for exe in /proc/[0-9]*/exe; do [ "$(readlink "$exe")" = /usr/local/bin/stargz-fuse-manager ] && { pid=${exe%/exe}; echo "${pid#/proc/}"; }; done; true')).trim();
      // Running through the kill, on layers it served: a session's bayma, under gVisor, and a free pod of its pool, which nothing reads,
      // of alasio-agent's image, which the nodes pull lazily, as alasio's they do not.
      const session = await newSession("none");
      const sessionName = (await sessionPod(session)).metadata?.name ?? "";
      const pool = (await sessionPod(session)).metadata?.labels?.[POOL_LABEL] ?? "";
      const freeOfPool = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: `${FREE_LABEL}=true,${POOL_LABEL}=${pool}` })).filter(({ metadata, status }) => status?.phase === "Running" && metadata?.deletionTimestamp === undefined);
      // The pool keeps one free pod, which the session's bind may have claimed: the one its Deployment makes in its place, once it runs.
      const ranThrough: [string, string][] = [[SESSIONS, sessionName], [SESSIONS, await freePoolPod(pool)]];
      // A pod gone counts as started again: a session's, its bayma ended, is released as broken and bound anew; a free one is replaced.
      const restarts = () =>
        Promise.all(ranThrough.map(async ([namespace, name]) => {
          const pod = await kube.get<V1Pod>(ref("Pod", name, namespace));
          return pod ? pod.status?.containerStatuses?.[0]?.restartCount ?? 0 : Number.POSITIVE_INFINITY;
        }));
      const restartsBefore = await restarts();
      assert.deepEqual(await Promise.all(ranThrough.map(([namespace, name]) => onRemoteSnapshot(namespace, name))), [true, true]);
      assert.deepEqual(await staleOnNode(""), [], "a container ran on dead layers before the kill");
      const killed = await managers();
      assert.match(killed, /^\d+$/u, "one FUSE manager runs");
      await onNode("", `kill -KILL ${killed} && systemctl restart stargz-snapshotter`);
      await until("a FUSE manager started anew", async () => {
        const now = await managers();
        return now !== "" && now !== killed ? true : undefined;
      }, 120_000);
      // Each container that ran on its layers stopped, and started again on the layers mounted anew.
      await until("the containers on the manager killed started again", async () => {
        const now = await restarts();
        return now.every((count, at) => count > (restartsBefore[at] ?? 0)) ? true : undefined;
      }, 300_000);
      // None left on the layers of the manager killed, idle or not.
      // Those left said by their pods, as the check fails.
      let left: string[] = [];
      await until("no container left on the layers of the manager killed", async () => ((left = await staleOnNode("")).length === 0 ? true : undefined), 120_000)
        .catch((error: unknown) => assert.fail(`${error instanceof Error ? error.message : String(error)}: ${left.join(", ")}`));
      // Each free pod of the pool started again in place, which no bind can be served by, replaced, as its gateway sets its pool right.
      await until("every free pod of the pool never started again", async () => {
        const now = await freeOfPool();
        return now.length > 0 && now.every(({ status }) => !status?.containerStatuses?.some(({ restartCount, state }) => restartCount > 0 || state?.terminated)) ? true : undefined;
      }, 300_000);
      // The next bind to the pool is served first time: by a pod that never started again, which it stays bound to, its session reached.
      const next = await newSession("none");
      const bound = await sessionPod(next);
      assert.deepEqual(bound.status?.containerStatuses?.filter(({ restartCount }) => restartCount > 0).map(({ name }) => name), [], `${bound.metadata?.name} was started again before it was bound`);
      const ranNext = () => inSession(next, 'console.log(require("node:fs").readdirSync("/usr/lib").length > 0)').then((said) => said.trim(), () => undefined);
      assert.equal(await until("the next session's bayma reached", async () => await ranNext(), 300_000), "true");
      assert.equal((await sessionPod(next)).metadata?.uid, bound.metadata?.uid, "the next session was bound anew");
      const read = () => inSession(session, 'console.log(require("node:fs").readdirSync("/usr/lib").length > 0)').then((said) => said.trim(), () => undefined);
      assert.equal(await until("the session's bayma reached again", async () => await read(), 300_000), "true");
      await kube.awaitReady([ref("DaemonSet", WORKSPACE_MOUNT, NAMESPACE)], "5 minutes");
      // Pods started since run on the layers the daemon mounted again, remote snapshots: the pool's free pods, each made since the
      // kill, and the next session's.
      for (const name of [...(await freeOfPool()).map(({ metadata }) => metadata?.name ?? ""), bound.metadata?.name ?? ""]) {
        assert.ok(await onRemoteSnapshot(SESSIONS, name), `${name} runs on no remote snapshot`);
      }
    });

    // After the tests that reach the stand-ins through port forwards, as a restart of a node's container ends them; the webhook's tests forward anew.
    test("runs pods pulled lazily again after their node's container restarts, as a machine does, stargz-snapshotter's daemon mounting their layers again", { skip: (TARGET !== "docker" || !ESTARGZ) && "a node restarts so where it is a container, its pods pulled lazily" }, async () => {
      // A free pod of a session's pool, of alasio-agent's image, which the nodes pull lazily, as alasio's they do not.
      const name = await freePoolPod();
      // Gone counts as started again: a free pod started again is deleted, for its pool to make another (src/binder/bindings.ts).
      const restarts = async () => {
        const pod = await kube.get<V1Pod>(ref("Pod", name, SESSIONS));
        return pod ? pod.status?.containerStatuses?.[0]?.restartCount ?? 0 : Number.POSITIVE_INFINITY;
      };
      const before = await restarts();
      await restartNodeContainer((await kube.get<V1Pod>(ref("Pod", name, SESSIONS)))?.spec?.nodeName ?? "");
      // Every container of the node ended with it; kubelet starts each again, on the layers the daemon mounts again.
      // Its API server, where it is the node's, answers nothing until the node is back.
      await until("the pool's free pod started again on its node", async () => ((await restarts().catch(() => before)) > before ? true : undefined), 600_000);
      await kube.awaitReady([ref("Deployment", RELEASE, NAMESPACE), ref("DaemonSet", WORKSPACE_MOUNT, NAMESPACE)], "10 minutes");
      assert.equal(await inAlasioContainer(["node", "-e", "process.stdout.write('ran')"]), "ran");
      // The pool's free pod running again, or the one made in its place, on layers the daemon mounted again.
      const running = await freePoolPod();
      assert.ok(await onRemoteSnapshot(SESSIONS, running), `${running} runs on no remote snapshot`);
    });
  });

  describe("Telegram's deliveries, through the webhook intake", () => {
    before(async () => {
      // The tests before end and start the node's containers again: the intake, the log it writes to, alasio, and the sandbox
      // gateway it asks whether a conversation works through, which a command's panel says, ready first.
      await kube.awaitReady([
        ref("Deployment", WEBHOOK, NAMESPACE),
        ref("StatefulSet", componentName("log"), NAMESPACE),
        ref("Deployment", RELEASE, NAMESPACE),
        ref("Deployment", GATEWAY, NAMESPACE),
      ], "10 minutes");
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
    });

    after(() => {
      telegram?.close();
    });

    /** main's route, as the command line wrote it, and the address and certificate Telegram is told. */
    const delivery = async () => {
      const route = JSON.parse(await kube.secret(NAMESPACE, componentName("webhook-routes"), "main")) as { path: string; secretToken: string };
      const install = (JSON.parse(readFileSync(paths().configFile, "utf8")) as { install: { webhook: { publicAddress: string } } }).install;
      return { route, address: install.webhook.publicAddress, ca: await kube.secret(NAMESPACE, componentName("webhook-tls"), "tls.crt") };
    };

    /** POSTs `body` to the intake at `path`, as Telegram does, with `headers`: its answer's status, 0 where it answered nothing. */
    const post = async (path: string, headers: Record<string, string>, body: string | null, declared?: number): Promise<number> => {
      const { address, ca } = await delivery();
      return await new Promise((resolve) => {
        const sent = httpsRequest({ host: address, port: 443, path, method: "POST", ca, timeout: 15_000, headers: { "content-type": "application/json", ...(declared === undefined ? {} : { "content-length": String(declared) }), ...headers } }, (answer) => {
          answer.resume();
          resolve(answer.statusCode ?? 0);
          // A request whose body never comes is never ended: its socket is closed once answered, or it holds the run open.
          if (body === null) sent.destroy();
        });
        sent.on("timeout", () => sent.destroy());
        sent.on("error", () => resolve(0));
        if (body === null) sent.flushHeaders();
        else sent.end(body);
      });
    };

    const update = (id: number, from: number, text: string) =>
      JSON.stringify({ update_id: id, message: { message_id: id, date: Math.floor(Date.now() / 1000), from: { id: from, is_bot: false, first_name: "Someone" }, chat: { id: from, type: "private" }, text } });

    test("the bot is registered with Telegram at main's route, on the intake's address, with its certificate and a secret of its own", async () => {
      const { route, address, ca } = await delivery();
      const listed = (await (await fetch(`${telegram?.base}/control/calls`)).json()) as CallsListing;
      const setWebhook = listed.calls.filter(({ method }) => method === "setWebhook").at(-1);
      assert.ok(setWebhook, "alasio up registered the bot");
      const payload = setWebhook.payload as Record<string, unknown>;
      assert.equal(payload["url"], `https://${address}${route.path}`);
      assert.equal(payload["secret_token"], route.secretToken);
      assert.equal(payload["certificate"], ca);
      assert.equal(payload["allowed_updates"], JSON.stringify(["message", "callback_query"]));
      assert.ok(!listed.calls.some(({ method }) => method === "getUpdates" || method === "deleteWebhook"), "alasio neither polls nor unregisters");
    });

    test("a request without the route's secret, or with another, is refused before its body is read, and one to no route finds nothing", async () => {
      const { route } = await delivery();
      assert.equal(await post(route.path, {}, update(9_000_001, 1001, "hi")), 401);
      assert.equal(await post(route.path, { "x-telegram-bot-api-secret-token": `${route.secretToken.slice(0, -1)}x` }, update(9_000_002, 1001, "hi")), 401);
      // Answered at once, though the megabyte it says follows never comes.
      const began = Date.now();
      assert.equal(await post(route.path, { "x-telegram-bot-api-secret-token": "forged" }, null, 1_000_000), 401);
      assert.ok(Date.now() - began < 10_000, "the forged request was answered without its body");
      assert.equal(await post("/telegram/main/nothing-here", { "x-telegram-bot-api-secret-token": route.secretToken }, update(9_000_003, 1001, "hi")), 404);
    });

    test("the intake's health, its routes and its metrics are the cluster's alone, not on its public address", async () => {
      const { address } = await delivery();
      const connected = await new Promise<boolean>((resolve) => {
        const socket = connect({ host: address, port: WEBHOOK_HEALTH_PORT, timeout: 5_000 }, () => {
          socket.destroy();
          resolve(true);
        });
        socket.on("timeout", () => {
          socket.destroy();
          resolve(false);
        });
        socket.on("error", () => resolve(false));
      });
      assert.equal(connected, false, `port ${WEBHOOK_HEALTH_PORT} of ${address} took a connection`);
    });

    /**
     * Behind ufw, on the host target's machine, which never sees what is forwarded to the
     * intake: its port, open to Telegram's ranges alone by its NetworkPolicy
     * (cli/src/manifests/network-policies.ts), reached from a network namespace of this machine
     * that has an address in one of them and an address in none, each its source in turn; and
     * 443 of another address of the machine, on a dummy interface, answered by what listens
     * there, as the intake's port is its public address's alone.
     */
    test("behind ufw, the intake's port takes Telegram's ranges alone, by its policy, and another address's 443 is left to what listens there", async (t) => {
      if (TARGET !== "host" || !/^Status: active$/mu.test(await onNode("", "ufw status"))) {
        t.skip("ufw guards no host target here");
        return;
      }
      const { address } = await delivery();
      const reach = (source: string) =>
        onNode("", `ip netns exec alasio-e2e-telegram curl --interface ${source} --silent --insecure --max-time 10 --output /dev/null --write-out '%{http_code}' https://${address}:443/ || true`);
      // One command a line, as `set -e` passes over a failure ahead of `&&`; an interface's
      // name is of 15 characters at most.
      await onNode("", [
        "set -e",
        "ip netns add alasio-e2e-telegram",
        "ip link add alasio-e2e-tg type veth peer name alasio-e2e-tgn",
        "ip link set alasio-e2e-tgn netns alasio-e2e-telegram",
        // The machine's end of the link, the namespace's gateway, in both networks.
        "ip addr add 149.154.167.1/24 dev alasio-e2e-tg",
        "ip addr add 198.51.100.1/24 dev alasio-e2e-tg",
        "ip link set alasio-e2e-tg up",
        "ip netns exec alasio-e2e-telegram sh -ec 'ip link set lo up; ip addr add 149.154.167.50/24 dev alasio-e2e-tgn; ip addr add 198.51.100.50/24 dev alasio-e2e-tgn; ip link set alasio-e2e-tgn up; ip route add default via 149.154.167.1'",
        "ip link add alasio-e2e-oth type dummy",
        "ip addr add 10.253.0.1/32 dev alasio-e2e-oth",
        "ip link set alasio-e2e-oth up",
        "mkdir -p /tmp/alasio-e2e-other",
        "echo another > /tmp/alasio-e2e-other/index.html",
        // A unit of its own, as a process of the command's own ends with it.
        "systemd-run --quiet --unit=alasio-e2e-other python3 -m http.server 443 --bind 10.253.0.1 --directory /tmp/alasio-e2e-other",
      ].join("\n"));
      // How the machine forwards to the intake, for a failure's message.
      const forwarding = () => onNode("", "ufw status verbose; iptables -t nat -S | grep -E '443|HOSTPORT'; iptables -S FORWARD | head -20; ip netns exec alasio-e2e-telegram ip route");
      try {
        // The intake answers a request to no route of its own: it was reached.
        const telegramSource = await reach("149.154.167.50");
        if (telegramSource !== "404") assert.fail(`a source in Telegram's ranges is answered ${telegramSource}, not the intake's 404\n${await forwarding()}`);
        const otherSource = await reach("198.51.100.50");
        if (otherSource !== "000") assert.fail(`a source in none of Telegram's ranges is answered ${otherSource}, not refused\n${await forwarding()}`);
        let other = "";
        for (const deadline = Date.now() + 30_000; other !== "another" && Date.now() < deadline; await sleep(1000)) {
          other = (await onNode("", "curl --silent --max-time 5 http://10.253.0.1:443/ || true")).trim();
        }
        assert.equal(other, "another", `another address's 443 is answered by what listens there\n${await onNode("", "systemctl status alasio-e2e-other --no-pager --lines 20 || true")}`);
      } finally {
        await onNode("", [
          "systemctl stop alasio-e2e-other 2>/dev/null || true",
          "rm -rf /tmp/alasio-e2e-other",
          "ip link del alasio-e2e-oth 2>/dev/null || true",
          "ip link del alasio-e2e-tg 2>/dev/null || true",
          "ip netns del alasio-e2e-telegram 2>/dev/null || true",
        ].join("\n"));
      }
    });

    test("an update from a user the bot does not allow is answered, and reaches nothing", async () => {
      const { route } = await delivery();
      const mark = (await (await fetch(`${telegram?.base}/control/calls`)).json() as CallsListing).total;
      assert.equal(await post(route.path, { "x-telegram-bot-api-secret-token": route.secretToken }, update(9_000_004, 5_555, "/service")), 200);
      await sleep(20_000);
      const since = (await (await fetch(`${telegram?.base}/control/calls?since=${mark}`)).json()) as CallsListing;
      assert.deepEqual(since.calls.filter(({ payload }) => String(payload.chat_id) === "5555").map(({ method }) => method), []);
    });

    test("an update Telegram delivers twice is handled once", async () => {
      const { route } = await delivery();
      const mark = (await (await fetch(`${telegram?.base}/control/calls`)).json() as CallsListing).total;
      const twice = update(9_000_005, 1001, "/service codex");
      for (let delivered = 0; delivered < 2; delivered += 1) assert.equal(await post(route.path, { "x-telegram-bot-api-secret-token": route.secretToken }, twice), 200);
      // Answered since the mark alone, as earlier tests switched to Codex too; within the minutes alasio's group may take to
      // give its partition to its new member, the member before it, of a node restarted, gone without leaving it.
      const answered = async () =>
        ((await (await fetch(`${telegram?.base}/control/calls?since=${mark}`)).json()) as CallsListing).calls.filter(({ payload }) => /^Active: Codex$/mu.test(payload.text ?? "")).length;
      await until("the update answered", async () => ((await answered()) > 0 ? true : undefined), 300_000);
      await sleep(15_000);
      assert.equal(await answered(), 1);
    });
  });
}

/** A REPL of a session's bayma, reached as alasio reaches it (./session-repl.ts): a new one holding `value`, or one whose exec runs until there is a file at `path`, and what one holds. */
const repl = {
  set: (volumeId: string, value: string) => inAlasio<ReplSet>("./session-repl.ts", "set", volumeId, value),
  hold: (volumeId: string, path: string) => inAlasio<ReplSet>("./session-repl.ts", "hold", volumeId, path),
  read: (volumeId: string, sessionId: string) => inAlasio<ReplSeen>("./session-repl.ts", "read", volumeId, sessionId),
  fill: (volumeId: string, mebibytes: number, bytes: "random" | "compressible" = "random") =>
    inAlasio<ReplFilled>("./session-repl.ts", "fill", volumeId, String(mebibytes), bytes),
  sum: (volumeId: string, sessionId: string) => inAlasio<ReplSummed>("./session-repl.ts", "sum", volumeId, sessionId),
  run: (volumeId: string, sessionId: string, code: string) => inAlasio<{ stdout: string; error: string | null; notice: string | null }>("./session-repl.ts", "run", volumeId, sessionId, code),
};

/** Code for a session's bayma that writes a MiB of random bytes at `path`, its directory made, and says their SHA-256. */
const writeRandom = (path: string) =>
  `const f=require("fs"),p=${JSON.stringify(path)},b=require("crypto").randomBytes(1<<20);f.mkdirSync(require("path").dirname(p),{recursive:true});f.writeFileSync(p,b);process.stdout.write(require("crypto").createHash("sha256").update(b).digest("hex"))`;
/** Code for a session's bayma that says the SHA-256 of the file at `path`. */
const digestOf = (path: string) => `process.stdout.write(require("crypto").createHash("sha256").update(require("fs").readFileSync(${JSON.stringify(path)})).digest("hex"))`;

/** What bayma tells the first exec of a session that came back whole with its sandbox, and of one that came back from its checkpoint. */
const CAME_BACK_WHOLE = /^bayma: this session came back whole with bayma's sandbox, restored from a snapshot taken at /u;
const CAME_BACK_FROM_CHECKPOINT = /^bayma: this session came back from its checkpoint /u;
/** What bayma tells the first exec of a folder's session that came back whole, its processes restored as they were. */
const FOLDER_CAME_BACK_WHOLE = /^bayma: this session came back whole/u;
/** The sandbox gateway's MCP endpoint, as alasio reaches it from its pod. */
const GATEWAY_MCP = `http://${GATEWAY}.${NAMESPACE}.svc.cluster.local:${GATEWAY_PORT}/mcp`;

/**
 * Waits until the sandbox gateway has released the session, last used at `since`: no pod
 * bound to it, nor one bound to it ending, and its Lease let go, as the release's end, its
 * agent's detach among it, lets it go last. How long after `since` it was.
 */
async function untilReleased(volumeId: string, since: number, { savingMs = 180_000 } = {}): Promise<number> {
  // releaseAfter, and a look at the bound pods every few seconds, then the save, of `savingMs` at most.
  const within = (RELEASE_AFTER_SECONDS + 15) * 1000 + savingMs;
  const key = sessionKey(volumeId);
  await until(`the release of the session ${volumeId}`, async () =>
    (await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: `${BINDING_LABEL}=${keyHash(key)}` })).length === 0 && (await kube.get(ref("Lease", leaseName(key), SESSIONS))) === null ? true : undefined, within);
  return Date.now() - since;
}

/** Patches the status of the pod `pod` of main's sessions with `status` as alasio would, merged as kubelet's patches are, its conditions by their type: the API server's answer. */
const podStatusAsAlasio = (pod: string, status: unknown): Promise<number> =>
  asAlasio("PATCH", `/api/v1/namespaces/${SESSIONS}/pods/${pod}/status`, "application/strategic-merge-patch+json", { status });

/** The resumed condition of a restored session's pod, set to `value`. */
const resumedCondition = (value: string) => ({ conditions: [{ type: "alasio.dev/resumed", status: value }] });

/** What the sandbox gateway's pods logged, every replica's, a line each. */
async function gatewayLogs(): Promise<string[]> {
  const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("sandbox-gateway")) });
  return (await Promise.all(pods.map((pod) => kube.logs(NAMESPACE, pod.metadata?.name ?? "", "sandbox-gateway").catch(() => "")))).flatMap((logged) => logged.split("\n"));
}

/** The sandbox gateway's configuration, as alasio up rendered it: the pools' templates, the current and the one before, as main's sessions are snapshotted onto them. */
async function gatewayTemplates(): Promise<{ readonly current: V1PodTemplateSpec; readonly previous: V1PodTemplateSpec | null }> {
  const config = JSON.parse((await kube.get<V1ConfigMap>(ref("ConfigMap", GATEWAY, NAMESPACE)))?.data?.["config.json"] ?? "{}") as {
    readonly snapshots?: { readonly templates: { readonly none: { readonly current: V1PodTemplateSpec; readonly previous: V1PodTemplateSpec | null } } } | null;
  };
  assert.ok(config.snapshots, "the gateway snapshots no session");
  return config.snapshots.templates.none;
}

/**
 * What a node agent's cgroup says of its memory: its limit, what it holds now, and of that,
 * what is anonymous, cached, dirty and being written back, and the two last together (what
 * is written and not yet on the disk); how often it was OOM-killed; and how long, since it
 * was first read, some of its tasks, and all of them at once, stalled waiting on memory, as
 * its memory.pressure says (reclaim at its limit among them).
 */
interface AgentMemory {
  readonly max: string;
  readonly current: number;
  readonly anon: number;
  readonly file: number;
  readonly dirty: number;
  readonly writeback: number;
  readonly unsynced: number;
  readonly oomKills: number;
  readonly stalledMs: number;
  readonly allStalledMs: number;
}

/**
 * What a node agent's cgroup may hold dirty beside its gets' data, which their budget
 * (UNSYNCED_DOWNLOAD_BYTES) bounds: the partial pages at each end of a get's range, and
 * the filesystem's own records of the files they write, both charged to the cgroup too. CI
 * saw 32 KiB of it restoring a 1 GiB session; the agent's memory limit leaves room for it.
 */
const FILESYSTEM_DIRTY_BYTES = 1024 ** 2;

/** The node agents' memory, as profileNodeAgents says it: each one's peaks, and how often the agents restarted while it was read. */
interface AgentsMemory {
  readonly text: string;
  readonly peaks: ReadonlyMap<string, AgentMemory>;
  readonly restarts: number;
}

/**
 * The node agents' memory, sampled every second from their own cgroups until stopped:
 * each one's peak of every measure, how often its cgroup OOM-killed, and how its
 * container last ended where it restarted.
 */
function profileNodeAgents(): { readonly stop: () => void; readonly said: () => Promise<AgentsMemory> } {
  const peaks = new Map<string, AgentMemory>();
  const stalledFrom = new Map<string, { readonly some: number; readonly full: number }>();
  const agents = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("node-agent")) });
  const restartsOf = (pods: readonly V1Pod[]) =>
    pods.reduce((sum, { status }) => sum + (status?.containerStatuses?.find(({ name }) => name === "node-agent")?.restartCount ?? 0), 0);
  const before = agents().then(restartsOf);
  let running = true;
  let unread: string | null = null;
  // The agent's own cgroup: the root of its cgroup namespace, or, sharing the host's, the
  // path /proc/self/cgroup names under the hierarchy.
  const readCgroup = [
    "own=/sys/fs/cgroup$(sed -n 's/^0:://p' /proc/self/cgroup)",
    "[ -f \"$own/memory.max\" ] || own=/sys/fs/cgroup",
    "cat \"$own/memory.max\" \"$own/memory.current\" \"$own/memory.stat\" \"$own/memory.events\" \"$own/memory.pressure\"",
  ].join("; ");
  const sample = async () => {
    for (const [node, pod] of await nodeAgents()) {
      const read = await kube.execOk(NAMESPACE, pod, ["sh", "-c", readCgroup], { container: "node-agent" }).catch((error: unknown) => {
        unread ??= error instanceof Error ? error.message : String(error);
        return null;
      });
      if (read === null) continue;
      const [max = "", current = "0", ...rest] = read.trim().split("\n");
      const field = (name: string) => Number(rest.find((line) => line.startsWith(`${name} `))?.split(" ")[1] ?? 0);
      // Its pressure's totals, in microseconds, counted from the first read.
      const stalled = (kind: "some" | "full") => Number(rest.find((line) => line.startsWith(`${kind} avg10=`))?.match(/ total=(\d+)$/u)?.[1] ?? 0);
      const first = stalledFrom.get(node) ?? { some: stalled("some"), full: stalled("full") };
      stalledFrom.set(node, first);
      const dirty = field("file_dirty");
      const writeback = field("file_writeback");
      const seen: AgentMemory = {
        max,
        current: Number(current),
        anon: field("anon"),
        file: field("file"),
        dirty,
        writeback,
        unsynced: dirty + writeback,
        oomKills: field("oom_kill"),
        stalledMs: (stalled("some") - first.some) / 1000,
        allStalledMs: (stalled("full") - first.full) / 1000,
      };
      const peak = peaks.get(node);
      peaks.set(node, peak ? {
        max,
        current: Math.max(peak.current, seen.current),
        anon: Math.max(peak.anon, seen.anon),
        file: Math.max(peak.file, seen.file),
        dirty: Math.max(peak.dirty, seen.dirty),
        writeback: Math.max(peak.writeback, seen.writeback),
        unsynced: Math.max(peak.unsynced, seen.unsynced),
        oomKills: Math.max(peak.oomKills, seen.oomKills),
        stalledMs: Math.max(peak.stalledMs, seen.stalledMs),
        allStalledMs: Math.max(peak.allStalledMs, seen.allStalledMs),
      } : seen);
    }
  };
  const looping = (async () => {
    while (running) {
      await sample().catch(() => {});
      await sleep(1000);
    }
  })();
  const mib = (bytes: number) => `${Math.round(bytes / 1024 ** 2)} MiB`;
  return {
    stop: () => {
      running = false;
    },
    said: async () => {
      await looping;
      const pods = await agents();
      const statusOf = (node: string | undefined) => pods.find(({ spec }) => spec?.nodeName === node)?.status?.containerStatuses?.find(({ name }) => name === "node-agent");
      const restarts = (node: string | undefined) => {
        const status = statusOf(node);
        const ended = status?.lastState?.terminated;
        return `${status?.restartCount ?? 0} restarts${ended ? `, last ended ${ended.reason} (exit ${ended.exitCode}) at ${ended.finishedAt}` : ""}`;
      };
      const seen = [...peaks].map(([node, { max, current, anon, file, dirty, writeback, unsynced, oomKills, stalledMs, allStalledMs }]) =>
        `${node}: limit ${max === "max" ? max : mib(Number(max))}, peak ${mib(current)} (anon ${mib(anon)}, file ${mib(file)}, dirty ${mib(dirty)}, writeback ${mib(writeback)}, not yet on the disk ${mib(unsynced)}), stalled on memory ${Math.round(stalledMs)} ms (all its tasks ${Math.round(allStalledMs)} ms), ${oomKills} OOM kills, ${restarts(node)}`
      );
      const unseen = pods.filter(({ spec }) => !peaks.has(spec?.nodeName ?? "")).map(({ spec }) => `${spec?.nodeName}: not read (${unread ?? "no sample"}), ${restarts(spec?.nodeName)}`);
      return {
        text: [...seen, ...unseen].join("; "),
        peaks,
        restarts: restartsOf(pods) - (await before),
      };
    },
  };
}

/**
 * The object store's gateways' memory: each one's s3 container's peak since it started, its
 * limit, how often its cgroup OOM-killed, and how often it restarted.
 */
async function gatewaysMemory(): Promise<{ readonly text: string; readonly peakOverLimit: boolean; readonly oomKills: number; readonly restarts: number }> {
  const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("seaweedfs")) });
  const seen = await Promise.all(pods.map(async (pod) => {
    const name = pod.metadata?.name ?? "";
    const restarts = pod.status?.containerStatuses?.find((status) => status.name === "s3")?.restartCount ?? 0;
    const read = await kube.execOk(NAMESPACE, name, ["sh", "-c", "cat /sys/fs/cgroup/memory.peak /sys/fs/cgroup/memory.max; sed -n 's/^oom_kill //p' /sys/fs/cgroup/memory.events"], { container: "s3" }).catch((error: unknown) => `unread: ${error instanceof Error ? error.message : String(error)}`);
    const [peak = "", max = "", kills = "0"] = read.trim().split("\n");
    const mib = (bytes: string) => (/^\d+$/u.test(bytes) ? `${Math.round(Number(bytes) / 1024 ** 2)} MiB` : bytes);
    return { text: `${name}: peak ${mib(peak)} of ${mib(max)}, ${kills} OOM kills, ${restarts} restarts`, over: /^\d+$/u.test(peak) && /^\d+$/u.test(max) && Number(peak) >= Number(max), kills: Number(kills) || 0, restarts };
  }));
  return { text: seen.map(({ text }) => text).join("; "), peakOverLimit: seen.some(({ over }) => over), oomKills: seen.reduce((sum, { kills }) => sum + kills, 0), restarts: seen.reduce((sum, { restarts }) => sum + restarts, 0) };
}

/** What the node agent on `node` answers `GET <path>` with its token, as the gateway asks it: its body, of a 200 alone. */
async function agentGet(node: string, path: string): Promise<string> {
  const pod = (await nodeAgents()).get(node);
  assert.ok(pod, `no node agent runs ready on ${node}`);
  return await kube.execOk(NAMESPACE, pod, [
    "sh",
    "-c",
    `curl -sS --fail -H "authorization: Bearer $${NODE_AGENT_TOKEN_VARIABLE}" "http://127.0.0.1:$0$1"`,
    String(NODE_AGENT_PORT),
    path,
  ], { container: "node-agent" });
}

/** Writes `measured`, as JSON, to `name` among what the job keeps of the run, where it keeps any (ARTIFACTS). */
function keptAsArtifact(name: string, measured: unknown): void {
  if (!ARTIFACTS) return;
  mkdirSync(ARTIFACTS, { recursive: true });
  writeFileSync(join(ARTIFACTS, name), `${JSON.stringify(measured, null, 1)}\n`);
}

/** The value of `values`, of which there is one at least, that `share` of them are at or below: the nearest rank's. */
const percentileOf = (values: readonly number[], share: number): number => values.toSorted((a, b) => a - b)[Math.max(0, Math.ceil(share * values.length) - 1)] ?? 0;

/** The median of `values`, of which there is one at least. */
const median = (values: readonly number[]): number => {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? (sorted[middle] ?? 0) : ((sorted[middle - 1] ?? 0) + (sorted[middle] ?? 0)) / 2;
};

/** The Ready condition of `pod`, as kubelet's readiness probe says it; undefined where it has none. */
const readyCondition = (pod: V1Pod | null) => pod?.status?.conditions?.find(({ type }) => type === "Ready");

/**
 * The most a request may wait for a frozen session's thaw past what it waits for a running one's: 100 ms, the added latency
 * alasio's tiers allow a frozen session's next request.
 */
const THAW_ADDED_BUDGET_MS = 100;

/** The path of the network namespace of the pod `pod` of main's sessions on `node`, as containerd made it for its sandbox. */
async function networkNamespaceOf(node: string, pod: string): Promise<string> {
  const sandbox = (await onNode(node, `k3s crictl pods --namespace ${SESSIONS} --name '^${pod}$' --quiet`)).trim();
  assert.match(sandbox, /^[0-9a-f]+$/u, `no one sandbox of ${pod} on ${node}: ${sandbox}`);
  const inspected = JSON.parse(await onNode(node, `k3s crictl inspectp --output json ${sandbox}`)) as { info?: { runtimeSpec?: { linux?: { namespaces?: readonly { type: string; path?: string }[] } } } };
  const path = inspected.info?.runtimeSpec?.linux?.namespaces?.find(({ type }) => type === "network")?.path;
  assert.ok(path, `containerd says no network namespace of ${pod}'s sandbox`);
  return path;
}

/** Asks the node agent on `node` `POST <path>` of `body` with its token, as the gateway asks it: its status, and how long it took, in ms, as curl timed it. */
async function agentPost(node: string, path: string, body: unknown): Promise<{ readonly status: number; readonly ms: number }> {
  const pod = (await nodeAgents()).get(node);
  assert.ok(pod, `no node agent runs ready on ${node}`);
  const answered = await kube.execOk(NAMESPACE, pod, [
    "sh",
    "-c",
    `curl -sS -o /dev/null -w '%{http_code} %{time_total}' -X POST -H "authorization: Bearer $${NODE_AGENT_TOKEN_VARIABLE}" -H "content-type: application/json" --data "$2" "http://127.0.0.1:$0$1"`,
    String(NODE_AGENT_PORT),
    path,
    JSON.stringify(body),
  ], { container: "node-agent" });
  const [status = "", seconds = ""] = answered.trim().split(" ");
  return { status: Number(status), ms: Math.round(Number(seconds) * 1000) };
}

/** The session's current snapshot, as a node agent's API gives it to alasio, from the bucket; null when it has none. */
async function snapshotOf(volumeId: string): Promise<Manifest | null> {
  const [pod] = (await nodeAgents()).values();
  assert.ok(pod, "no node agent runs ready");
  const answered = await kube.execOk(NAMESPACE, pod, [
    "sh",
    "-c",
    `curl -sS -w '\\n%{http_code}' -H "authorization: Bearer $${NODE_AGENT_TOKEN_VARIABLE}" "http://127.0.0.1:$0/snapshots/$1/$2"`,
    String(NODE_AGENT_PORT),
    SESSIONS,
    volumeId,
  ], { container: "node-agent" });
  const status = answered.trimEnd().split("\n").at(-1);
  if (status === "404") return null;
  assert.equal(status, "200", answered);
  // The agent answers a manifest, as alasio reads it (src/sandbox/node-agents.ts).
  return JSON.parse(answered.trimEnd().split("\n").slice(0, -1).join("\n")) as Manifest;
}

/**
 * The timings a node agent bounds a release's save of a sandbox still loading by in the tests of
 * a store that goes away (LOADING_SAVE_TEST_TIMINGS_VARIABLE): a floor of 2 s and a stall window
 * of 3 s, looked at every half second, so that a save whose hook waits on pages that no longer
 * load has its loading ended a few seconds into it, before the hook's own 30 s, and before what else may
 * end it as it waits (one run saw the hook killed 6 s after the release was asked). And at the
 * latest a minute from its ask, which leaves its save no time to wait for its pages before it
 * (SAVE_HOOK_SECONDS and LOAD_WAIT_WATCHDOG_MARGIN_SECONDS more than that): runsc is given no load
 * wait, and the save is bounded so, as one whose saves have been deferred for an hour is.
 */
const LOADING_TEST_TIMINGS = { floorMs: 2_000, stallMs: 3_000, pollMs: 500, latestMs: 60_000 };

/**
 * The timings of the test of a save whose load wait expires (LOADING_SAVE_TEST_TIMINGS_VARIABLE):
 * as LOADING_TEST_TIMINGS, but its latest as an installation's, and runsc's load wait 15 s, not
 * SAVE_LOAD_WAIT_SECONDS, so that runsc defers the save a few seconds past that, long before the
 * agent's watchdog would end its loading (loadWaitWatchdogMs).
 */
const DEFERRING_TEST_TIMINGS = { floorMs: 2_000, stallMs: 3_000, pollMs: 500, loadWaitSeconds: 15 };

/**
 * The node agents given the variable `name` of `value` beside what alasio up gives them, or that
 * taken away again (null), their DaemonSet rolled out on every node.
 */
async function nodeAgentsWith(name: string, value: string | null): Promise<void> {
  const target = ref("DaemonSet", componentName("node-agent"), NAMESPACE);
  const containers = ((await kube.get<V1DaemonSet>(target))?.spec?.template.spec?.containers ?? []).map((container) =>
    container.name !== "node-agent" ? container : { ...container, env: [...(container.env ?? []).filter((each) => each.name !== name), ...(value === null ? [] : [{ name, value }])] }
  );
  await kube.patch(target, { spec: { template: { spec: { containers } } } });
  await kube.awaitReady([target], "10 minutes");
}

/**
 * How fast a node agent reads its store while it is throttled (storeThrottled), in KiB/s: as
 * slowly as alasio takes a restore to read the bucket at the slowest
 * (src/node-agent/names.ts BACKGROUND_READ_BYTES_PER_SECOND), so a restore of
 * BIG_REPL_MEBIBYTES still reads it minutes after its sandbox resumed, however fast the run's
 * store is.
 */
const STORE_THROTTLE_KIB_PER_SECOND = 4 * 1024;

/**
 * An iptables command of the node's, as the agent runs the node's commands
 * (src/node-agent/host.ts): in the agent's own pod's network, in the node's mounts alone; or in
 * the node's network too, where a restore's gofer reads the store by URLs (READ_BY).
 */
const nodeIptables = (network: "agent" | "node", rule: string) => `PATH='${NODE_PATH}' nsenter --target 1 --mount ${network === "node" ? "--net " : ""}-- iptables -w ${rule}`;
/**
 * The packets of the connections to a node agent's store, at $address, port $port, as they were
 * made: in the node's network, a Service's address is translated to a pod's as the node reaches
 * it, so its connections are matched by the address they were made to.
 */
const toTheStore = '-p tcp -m conntrack --ctorigdst "$address" --ctorigdstport "$port"';
/**
 * The table a rule of `network`'s that slows or cuts its store is in: the agent's own, where nothing else writes; in the
 * node's, the mangle table, as k3s's network policy controller keeps rules of its own first in the filter table, which may
 * accept a packet before a rule after them sees it, and writes that table whole.
 */
const storeTable = (network: "agent" | "node") => (network === "agent" ? "filter" : "mangle");
/** What drops the packets a node agent's store, at $address, port $port, sends to `network` past STORE_THROTTLE_KIB_PER_SECOND, as `-I` or `-D` adds or deletes it. */
const storeSlowed = (network: "agent" | "node", action: "-I" | "-D") =>
  nodeIptables(network, `-t ${storeTable(network)} ${action} INPUT ${toTheStore} -m hashlimit --hashlimit-name storeslow${network} --hashlimit-mode srcip --hashlimit-above ${STORE_THROTTLE_KIB_PER_SECOND}kb/s -j DROP`);
/**
 * What cuts `network` off a node agent's store, at $address, port $port, every packet it sends it refused, or, in the
 * mangle table, where nothing is refused, dropped; as `-I` or `-D` adds or deletes it.
 */
const storeRefused = (network: "agent" | "node", action: "-I" | "-D") =>
  nodeIptables(network, `-t ${storeTable(network)} ${action} OUTPUT ${toTheStore} ${network === "agent" ? "-j REJECT --reject-with tcp-reset" : "-j DROP"}`);
/** The networks of a node that read its store: its agent's, and the node's own, where its restores' gofers read it by URLs. */
const STORE_READERS = ["agent", "node"] as const;

/** What gives a node agent's store's IPv4 address and its port, as the agent reaches it, from its S3_ENDPOINT. */
const STORE_ADDRESS = [
  'hostport=${S3_ENDPOINT#*://}',
  'hostport=${hostport%%/*}',
  'case $hostport in',
  '  *:*) host=${hostport%:*} port=${hostport##*:} ;;',
  '  *) host=$hostport; case $S3_ENDPOINT in https:*) port=443 ;; *) port=80 ;; esac ;;',
  "esac",
  `echo "$(getent ahostsv4 "$host" | awk 'NR == 1 { print $1 }') $port"`,
].join("\n");

/**
 * The node of the agent `pod` reading its store slowly from now (storeSlowed), as one far away, in `networks`, its agent's
 * and its restores' gofers' unless told: what cuts them off it then, as a store goes away (storeRefused), what undoes both,
 * whether they were cut or not, through the agent `by` of the node, `pod` unless told, as one that comes back after `pod`
 * is gone, the node's own network's rules outliving it, and what each network's rules have dropped or refused so far, as
 * iptables counts it, which a test says.
 */
async function storeThrottled(pod: string, networks: readonly (typeof STORE_READERS)[number][] = STORE_READERS): Promise<{ readonly cut: () => Promise<void>; readonly undone: (by?: string) => Promise<void>; readonly counted: () => Promise<string> }> {
  const inAgent = (script: string, args: readonly string[] = [], by = pod) => kube.execOk(NAMESPACE, by, ["sh", "-c", script, "sh", ...args], { container: "node-agent" });
  const [address = "", port = ""] = (await inAgent(STORE_ADDRESS)).trim().split(" ");
  assert.match(`${address} ${port}`, /^\d+\.\d+\.\d+\.\d+ \d+$/u, `${pod}'s store is at no address and port`);
  const store = ['address=$1 port=$2'];
  await inAgent([...store, ...networks.map((network) => storeSlowed(network, "-I"))].join("\n"), [address, port]);
  let cut = false;
  return {
    cut: async () => {
      await inAgent([...store, ...networks.map((network) => storeRefused(network, "-I"))].join("\n"), [address, port]);
      cut = true;
    },
    undone: async (by = pod) => {
      await inAgent([...store, ...networks.flatMap((network) => [...(cut ? [storeRefused(network, "-D")] : []), storeSlowed(network, "-D")])].join("\n"), [address, port], by);
    },
    counted: async () => {
      const listed = await Promise.all(networks.map(async (network) =>
        `${network}: ${(await inAgent(`${nodeIptables(network, `-t ${storeTable(network)} -L INPUT -v -x -n`)}; ${nodeIptables(network, `-t ${storeTable(network)} -L OUTPUT -v -x -n`)}`)).split("\n").filter((line) => line.includes(address)).map((line) => line.trim().replace(/\s+/gu, " ")).join(" | ")}`
      ));
      return listed.join("; ");
    },
  };
}

/** That each container of the pod holds no capability: all dropped, none added, unprivileged, and none to gain. */
function assertNoCapability(pod: V1Pod | null): void {
  const containers = [...(pod?.spec?.initContainers ?? []), ...(pod?.spec?.containers ?? [])];
  assert.ok(containers.length > 0, `there is no pod ${pod?.metadata?.name}`);
  for (const { name, securityContext } of containers) {
    const { capabilities, privileged = false, allowPrivilegeEscalation } = securityContext ?? {};
    assert.deepEqual(
      { drop: capabilities?.drop, add: capabilities?.add ?? [], privileged, allowPrivilegeEscalation },
      { drop: ["ALL"], add: [], privileged: false, allowPrivilegeEscalation: false },
      `the container ${name} of the pod ${pod?.metadata?.name}`,
    );
  }
}

/** How the node agents say a restore from the bucket reads it, as the installation has them read it (RESTORE_READS). */
const READ_BY = RESTORE_READS === "presigned" ? "read by URLs straight from the store" : "read through the node agent's proxy";
/**
 * How a node agent begins to say it ended the loading of a restore from the bucket that a save waits on, as the
 * installation has it read the bucket: by URLs, through runsc; through its proxy, by revoking its token.
 */
const LOADING_ENDED = RESTORE_READS === "presigned" ? "ended the loading of the restore of" : "revoked the token of the restore of";

if (inShard("snapshots")) {
  describe("sessions released into whole-sandbox snapshots, and restored from them", () => {
    /** The session released and restored, its REPL, the pod it ran in before, and its snapshot. */
    let session: string;
    let sessionId: string;
    let ran: V1Pod | null;
    let saved: Manifest;

    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
    });

    after(() => {
      telegram?.close();
    });

    /** Says `text` to the conversation's session `volumeId` as a turn, and waits for the session's bind, which runs beside it: how long its answer took to come. */
    async function turn(volumeId: string, text: string): Promise<number> {
      await tg.calls();
      const asked = Date.now();
      await tg.say(text);
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      const answered = Date.now() - asked;
      await bindSession(volumeId);
      return answered;
    }

    test("a session that runs no exec and no turn for releaseAfter is released by the sandbox gateway: its pod gone, its snapshot in the bucket", async (t) => {
      session = await newSession("none");
      ({ sessionId } = await repl.set(session, `held by ${session}`));
      const since = Date.now();
      ran = await sessionPod(session);
      const waited = await untilReleased(session, since);
      assert.ok(waited >= (RELEASE_AFTER_SECONDS - 10) * 1000, `the session was released ${waited} ms after its last exec`);
      assert.equal(await kube.get(ref("Pod", ran.metadata?.name ?? "", SESSIONS)), null);
      const snapshot = await snapshotOf(session);
      assert.ok(snapshot, `the session ${session} was released with no snapshot`);
      assert.deepEqual([snapshot.environment, snapshot.workspace], [SESSIONS, session]);
      saved = snapshot;
      t.diagnostic(`released ${(waited / 1000).toFixed(1)}s after its last exec: ${saved.bytes} bytes, its sandbox paused ${saved.pauseMs} ms, uploaded in ${saved.uploadMs} ms`);
    });

    test("the session's pod was held to the CPU features every node's agent said, which alasio up recorded in the pools' template, as alasio status says", async () => {
      const agents = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("node-agent")) });
      const said = agents.map((pod) => {
        const message = pod.status?.initContainerStatuses?.find(({ name }) => name === "cpu-features")?.state?.terminated?.message;
        return (JSON.parse(message ?? "{}") as { readonly cpuFeatures?: readonly string[] }).cpuFeatures ?? [];
      });
      const [first = []] = said;
      const baseline = first.filter((feature) => said.every((features) => features.includes(feature))).toSorted().join(",");
      assert.notEqual(baseline, "", JSON.stringify(said));
      assert.equal((await gatewayTemplates()).current.metadata?.annotations?.["dev.gvisor.internal.cpufeatures"], baseline);
      assert.equal(ran?.metadata?.annotations?.["dev.gvisor.internal.cpufeatures"], baseline);
      const status = await alasioOk("status");
      assert.ok(status.includes(`\n  sessions are held to ${baseline.split(",").length} CPU features, those every node had as alasio up last surveyed them\n`), status);
    });

    test("the session's next turn restores it from its snapshot, by a pod of its own, the snapshot spent, and its REPL whole, as bayma tells the next exec", async (t) => {
      const answered = await turn(session, "hello again");
      const pod = await sessionPod(session);
      assert.match(pod.metadata?.name ?? "", /^sandboxes-none-restore-/u);
      assert.equal(pod.spec?.runtimeClassName, gvisorRuntimeClass(saved.release));
      const seen = await repl.read(session, sessionId);
      assert.deepEqual([seen.live, seen.checkpointed], [`held by ${session}`, `held by ${session}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      assert.equal(await snapshotOf(session), null);
      t.diagnostic(`the turn's answer came ${answered} ms after its prompt, the session restored meanwhile on ${pod.spec?.nodeName}`);
      // Its readiness the gateway's to set, never alasio's.
      assert.equal(await podStatusAsAlasio(pod.metadata?.name ?? "", resumedCondition("True")), 403);
      assert.ok(pod.status?.conditions?.some(({ type, status }) => type === "alasio.dev/resumed" && status === "True"), JSON.stringify(pod.status?.conditions));
    });

    test("the session's pods hold no capability, before its release and after its restore, and the restored one reaches nothing without internet", async () => {
      assertNoCapability(ran);
      assertNoCapability(await sessionPod(session));
      // Those of a process in the restored sandbox, as gVisor gives them: each set empty.
      const held = await inSession(session, 'process.stdout.write(require("fs").readFileSync("/proc/self/status","utf8"))');
      const capabilities = held.split("\n").filter((line) => line.startsWith("Cap"));
      assert.ok(["CapPrm:", "CapEff:", "CapBnd:"].every((set) => capabilities.some((line) => line.startsWith(set))), held);
      assert.deepEqual(capabilities.filter((line) => !/^Cap\w+:\s+0+$/u.test(line)), [], held);
      await assertNoInternet(session);
    });

    test("an agent's process that starts while its session is released is told of its bayma's tools at once, before the session is restored, which its first call waits for", async (t) => {
      await untilReleased(session, Date.now());
      const seen = await repl.read(session, sessionId);
      t.diagnostic(`its bayma's tools came ${seen.startedMs} ms after it asked, its first exec's answer ${seen.ranMs} ms after`);
      assert.match((await sessionPod(session)).metadata?.name ?? "", /^sandboxes-none-restore-/u);
      assert.deepEqual([seen.live, seen.checkpointed], [`held by ${session}`, `held by ${session}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      // Its restore, a pod made for it, takes most of the wait for the exec's answer: the tools, none of it.
      assert.ok(seen.startedMs < seen.ranMs / 2, `its start took ${seen.startedMs} ms of the ${seen.ranMs} ms to its exec's answer`);
    });

    test("a session whose snapshot's image is corrupted comes back from bayma's checkpoints, as the gateway logs and bayma tells the next exec, which the alert on restores falling back says", async () => {
      const corrupt = await newSession("none");
      const { sessionId: kept } = await repl.set(corrupt, `checkpointed by ${corrupt}`);
      await untilReleased(corrupt, Date.now());
      // Restored straight from the bucket wherever it is, where a file of its image is not as it was put.
      const agents = await nodeAgents();
      for (const pod of agents.values()) await kube.execOk(NAMESPACE, pod, ["rm", "-rf", `${SNAPSHOT_CACHE_DIR}/${SESSIONS}/${corrupt}`], { container: "node-agent" });
      const [node = ""] = agents.keys();
      const corrupted = await inNodeAgent<Corrupted>(node, "./snapshot-bucket.ts", "corrupt", SESSIONS, corrupt);
      await turn(corrupt, "hello after the rot");
      const logged = (await gatewayLogs()).find((line) => line.includes(`${SESSIONS}/${corrupt} is bound from bayma's checkpoints, not from its snapshot: `));
      // As its restore's prepare found it, under a gVisor release that does not check a restore's files itself; else as runsc,
      // which does, refused it as it restored the pod's sandbox, reading the file.
      const found = logged?.includes(`is corrupt: its image ${corrupted.image} is not in the bucket as it was put`) ||
        (logged?.includes("its sandbox could not be made (") && logged.includes("OCI runtime restore failed") && logged.includes(`${corrupted.image}/`) && logged.includes(`${corrupted.path}: `));
      assert.ok(found, `the gateway logged no fallback for its corrupted image ${corrupted.image}'s file ${corrupted.path}: ${logged}`);
      const seen = await repl.read(corrupt, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [null, `checkpointed by ${corrupt}`]);
      assert.match(seen.notice ?? "", CAME_BACK_FROM_CHECKPOINT);
      assert.equal(await snapshotOf(corrupt), null);
      // A restore that fell back for a failure, as this one did, is what the alert on
      // restores falling back is for: it fires, whenever its message came during the turn,
      // as one of the shard's first restores, more than a fifth of those of the hour.
      const stub = telegram?.base;
      assert.ok(stub, "the Telegram stand-in is not forwarded");
      const deadline = Date.now() + 420_000;
      const alerted = async () => {
        const listed = (await (await fetch(`${stub}/control/calls?since=0`)).json()) as CallsListing;
        return listed.calls.some((call) => call.method === "sendMessage" && /^⚠️ Restores are falling back\n/u.test(call.payload.text ?? ""));
      };
      while (!(await alerted())) {
        assert.ok(Date.now() < deadline, "no alert on restores falling back reached Telegram");
        await sleep(5_000);
      }
    });

    test("a restore refused before its sandbox resumed, as one of a snapshot that holds the session no more is, is abandoned: its sandbox, held paused, killed through runsc, so that its pod is gone within seconds of its deletion, not at its grace's end, what it held of its node freed, its workspace detached; the session comes back from bayma's checkpoints", async (t) => {
      const outlived = await newSession("none");
      const { sessionId: kept } = await repl.set(outlived, `checkpointed by ${outlived}`);
      await untilReleased(outlived, Date.now());
      // Said taken live at a generation of bayma's state it never reached: its restore finds it holds the session no more only
      // as it would resume its sandbox, restored paused into its pod, which runs.
      const [node = ""] = (await nodeAgents()).keys();
      const said = await inNodeAgent<Outlived>(node, "./snapshot-bucket.ts", "outlive", SESSIONS, outlived);
      // Each pod of main's sessions watched as the turn binds it: when its deletion was asked, as its grace before its
      // deletionTimestamp says, and when the watch told it gone, however soon after its deletion that is.
      const deletions = podDeletions(SESSIONS);
      const seen = deletions.seen;
      let abandoned: { readonly line: string; readonly pod: string } | undefined;
      try {
        await turn(outlived, "hello after its snapshot outlived it");
        // The restore abandoned on its node, its containers held paused killed through runsc.
        for (const pod of (await nodeAgents()).values()) {
          const line = (await kube.logs(NAMESPACE, pod, "node-agent")).split("\n").find((each) => each.includes(`abandoned the restore of ${SESSIONS}/${outlived} in `));
          const name = line === undefined ? undefined : new RegExp(`abandoned the restore of ${SESSIONS}/${outlived} in ${SESSIONS}/(\\S+): `, "u").exec(line)?.[1];
          if (line !== undefined && name !== undefined) abandoned = { line: line.slice(line.indexOf("abandoned")), pod: name };
        }
        assert.ok(abandoned, `no node agent abandoned the restore of ${outlived}`);
        t.diagnostic(abandoned.line);
        assert.match(abandoned.line, /: killed through runsc \S+, which runsc held paused/u);
        const pod = abandoned.pod;
        await until(`the pod ${pod} gone`, async () => (seen.get(pod)?.gone === undefined ? undefined : true), 180_000);
      } finally {
        await deletions.stop();
      }
      const { asked, grace, gone } = seen.get(abandoned.pod) ?? {};
      assert.ok(asked !== undefined && grace !== undefined && gone !== undefined, `the deletion of ${abandoned.pod} was not seen: ${JSON.stringify(seen.get(abandoned.pod))}`);
      t.diagnostic(`${abandoned.pod} was gone ${gone - asked} ms after its deletion was asked, its grace ${grace} s`);
      // Gone, as kubelet lets a pod go once its containers stopped and what they held of the node is freed, within
      // seconds: its sandbox's stop waited on no resume that would never come, past which only its grace's end would
      // have killed it.
      assert.ok(grace >= 60, `the pod ${abandoned.pod} was given ${grace} s to stop`);
      assert.ok(gone - asked < 30_000, `the pod ${abandoned.pod} took ${gone - asked} ms to go, of its grace of ${grace} s`);
      // kubelet's stop of it failed nowhere.
      const failed = (await kube.list<CoreV1Event>("Event", { namespace: SESSIONS })).filter(({ involvedObject, reason }) => involvedObject.name === abandoned?.pod && (reason === "FailedKillPod" || reason === "FailedPreStopHook"));
      assert.deepEqual(failed.map(({ reason, message }) => `${reason}: ${message}`), []);
      // Its workspace detached, as it was once its containers stopped.
      const logged = await gatewayLogs();
      assert.ok(!logged.some((line) => line.includes(`could not detach what was attached into ${SESSIONS}/${abandoned?.pod}`)), logged.filter((line) => line.includes(abandoned?.pod ?? "")).join("\n"));
      // Fallen back, as the gateway logs, for the snapshot that holds the session no more.
      const fallback = logged.find((line) => line.includes(`${SESSIONS}/${outlived} is bound from bayma's checkpoints, not from its snapshot: `));
      assert.ok(fallback?.includes(`bayma's state generation is `) && fallback.includes(`and was ${said.generation} as it was saved`), `the gateway logged no fallback of ${outlived} for its snapshot ${said.snapshot}, outlived: ${fallback}`);
      const read = await repl.read(outlived, kept);
      assert.deepEqual([read.live, read.checkpointed], [null, `checkpointed by ${outlived}`]);
      assert.match(read.notice ?? "", CAME_BACK_FROM_CHECKPOINT);
    });

    test("a session restored where a restore ran before is restored into the standby its node keeps of the same template and gVisor release, claimed for it, whole, its workspace's files with it, and another is kept there after it; saved again from the standby, live and as it is released, it is restored from that save whole", { skip: !restoresIntoStandby(NODE_PINS.gvisor.releases[0]?.release ?? "", NODE_PINS.gvisor.restoresIntoStandbySince ?? "") && "the current gVisor release's shim restores into no standby" }, async (t) => {
      const standing = await newSession("none");
      let { sessionId: kept } = await repl.set(standing, `restored by ${standing}`);
      await untilReleased(standing, Date.now());
      // Restored once, as any is, which keeps a standby on the node it was restored on.
      const { node } = await bindSession(standing);
      /** The standby of `node` that runs, each of its containers started, other than `besides`. */
      const standbyOn = (besides = "") =>
        until(`a standby running on ${node}`, async () =>
          (await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: `${STANDBY_LABEL}=${node}` })).find((pod) =>
            pod.metadata?.name !== besides && !pod.metadata?.deletionTimestamp && pod.status?.phase === "Running" &&
            (pod.status.containerStatuses ?? []).length > 0 && (pod.status.containerStatuses ?? []).every(({ state }) => state?.running !== undefined)
          ), 300_000);
      const standby = await standbyOn();
      assert.match(standby.metadata?.name ?? "", /^sandboxes-none-restore-/u);
      assert.equal(standby.metadata?.annotations?.["dev.gvisor.internal.restore.standby"], `/run/gvisor/standby/${SESSIONS}.${standby.metadata?.name}.sock`);
      // A file of its workspace written before it is released again, which the sandbox restored into the standby, whose
      // workspace is attached after it booted, is to find whole.
      const before = await inSession(standing, writeRandom("/workspace/standby/before"));
      // Released again, from the node that holds its images: restored into the standby, which it is bound to, its REPL whole.
      ({ sessionId: kept } = await repl.set(standing, `restored into a standby by ${standing}`));
      await untilReleased(standing, Date.now());
      const asked = Date.now();
      const bound = await bindSession(standing);
      t.diagnostic(`bound ${Date.now() - asked} ms after it was asked for, on ${bound.node}`);
      assert.deepEqual(bound, { name: standby.metadata?.name, node });
      const claimed = await sessionPod(standing);
      assert.equal(claimed.metadata?.labels?.[STANDBY_LABEL], undefined);
      assert.ok(claimed.status?.conditions?.some(({ type, status }) => type === "alasio.dev/resumed" && status === "True"), JSON.stringify(claimed.status?.conditions));
      const seen = await repl.read(standing, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [`restored into a standby by ${standing}`, `restored into a standby by ${standing}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      assertNoCapability(claimed);
      await assertNoInternet(standing);
      assert.ok((await gatewayLogs()).some((line) => line.includes(`restoring ${SESSIONS}/${standing} on ${node} into the standby ${standby.metadata?.name} `)), `the gateway logged no restore of ${standing} into ${standby.metadata?.name}`);
      // Another kept on the node after it.
      await standbyOn(standby.metadata?.name);
      // Its workspace as the restored sandbox sees it: the file written before, whole, and one written now.
      assert.equal(await inSession(standing, digestOf("/workspace/standby/before")), before);
      const after = await inSession(standing, writeRandom("/workspace/standby/after"));
      // Saved again from the sandbox restored into the standby: live, as an exec of it runs past liveEvery, then as it is released.
      const went = "/workspace/standby/went";
      const { sessionId: held } = await repl.hold(standing, went);
      const live = await until(`a snapshot of ${standing} taken live from the standby`, async () => {
        const snapshot = await snapshotOf(standing);
        return snapshot?.live === undefined ? undefined : snapshot;
      }, (LIVE_EVERY_SECONDS + 15) * 1000 + 180_000);
      assert.ok(live.live?.running.some(({ sessionId }) => sessionId === held), `the live save of ${standing} caught no exec of ${held} running: ${JSON.stringify(live.live)}`);
      await inSession(standing, `require("fs").writeFileSync(${JSON.stringify(went)}, "")`);
      await untilReleased(standing, Date.now());
      const released = await snapshotOf(standing);
      assert.ok(released && released.live === undefined, `the session ${standing} was released into no snapshot of its own: ${JSON.stringify(released)}`);
      t.diagnostic(`saved live from the standby as ${live.snapshot}, then released into ${released.snapshot}`);
      // Restored again from that save, wherever its restore goes: its REPLs live, its files whole.
      const again = await repl.read(standing, held);
      assert.deepEqual([again.live, again.checkpointed], [`held until ${went}`, `held until ${went}`]);
      assert.match(again.notice ?? "", CAME_BACK_WHOLE);
      const first = await repl.read(standing, kept);
      assert.deepEqual([first.live, first.checkpointed], [`restored into a standby by ${standing}`, `restored into a standby by ${standing}`]);
      assert.deepEqual(
        [await inSession(standing, digestOf("/workspace/standby/before")), await inSession(standing, digestOf("/workspace/standby/after"))],
        [before, after],
      );
    });

    test("a session saved on one node is restored on another, from the bucket, its REPL whole and its workspace's files with it, as a directory of the file system is no node's", { skip: AGENTS < 2 && "one node" }, async (t) => {
      const written = (await inSession(session, 'const f=require("fs");f.writeFileSync("/workspace/moving",require("crypto").randomBytes(1<<20));process.stdout.write(require("crypto").createHash("sha256").update(f.readFileSync("/workspace/moving")).digest("hex"))')).trim();
      ({ sessionId } = await repl.set(session, `moved by ${session}`));
      const since = Date.now();
      const node = (await sessionPod(session)).spec?.nodeName;
      assert.ok(node, `the session ${session} runs on no node`);
      await untilReleased(session, since);
      // Its node takes no pod of the session's, and has no agent to prepare its snapshot,
      // which another node's agent then reads from the bucket.
      const taints = (await kube.get<V1Node>(ref("Node", node)))?.spec?.taints ?? [];
      await kube.patch(ref("Node", node), { spec: { taints: [...taints, { key: "alasio.dev/e2e-away", effect: "NoSchedule" }] } });
      try {
        const agent = (await nodeAgents()).get(node);
        assert.ok(agent, `no node agent runs on ${node}`);
        await kube.remove(ref("Pod", agent, NAMESPACE));
        await until(`the node agent ${agent} gone`, async () => ((await kube.get(ref("Pod", agent, NAMESPACE))) === null ? true : undefined), 300_000);
        const manifest = await snapshotOf(session); // Named for good: the agent that compacts it is gone.
        assert.ok(manifest, `the session ${session} was released with no snapshot`);
        // Bound as alasio binds it, whichever session the chat's conversation is in now.
        const binding = Date.now();
        const restoredOn = (await bindSession(session)).node;
        const answered = Date.now() - binding;
        assert.ok(restoredOn && restoredOn !== node, `the session was restored on ${restoredOn}, where it was saved`);
        // Read from the bucket by the other node's agent, as the installation has its restores read it: by URLs straight
        // from the store, which another node's restore reaches across the cluster, or through that agent's proxy.
        const there = (await nodeAgents()).get(restoredOn);
        assert.ok(there, `no node agent runs ready on ${restoredOn}`);
        const preparedThere = (await kube.logs(NAMESPACE, there, "node-agent")).split("\n").filter((line) => line.includes(`prepared the snapshot ${manifest.snapshot} of ${SESSIONS}/${session} from the `));
        assert.ok(preparedThere.some((line) => line.includes(` from the bucket, ${READ_BY}: `)), `${restoredOn}'s agent prepared ${manifest.snapshot} so: ${preparedThere.join(" | ") || "not at all"}`);
        const seen = await repl.read(session, sessionId);
        assert.deepEqual([seen.live, seen.checkpointed], [`moved by ${session}`, `moved by ${session}`]);
        assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
        assert.equal((await inSession(session, 'process.stdout.write(require("crypto").createHash("sha256").update(require("fs").readFileSync("/workspace/moving")).digest("hex"))')).trim(), written);
        t.diagnostic(`the session was bound ${answered} ms after it was asked for, restored meanwhile on ${restoredOn}, saved on ${node}`);
      } finally {
        await kube.patch(ref("Node", node), { spec: { taints } });
        await until(`a node agent ready again on ${node}`, async () => ((await nodeAgents()).has(node) ? true : undefined), 300_000);
      }
    });

    test("a session whose node is drained while it idles is evicted only once the gateway has released it into a snapshot, and comes back on another node, its REPL whole", { skip: AGENTS < 2 && "a drain of the cluster's one node stops all of it" }, async (t) => {
      const drained = await newSession("none");
      const { sessionId: held } = await repl.set(drained, `drained with ${drained}`);
      const node = (await sessionPod(drained)).spec?.nodeName;
      assert.ok(node, `the session ${drained} runs on no node`);
      const began = Date.now();
      try {
        // kubectl drain, of the session's bound pod alone, as the node's other pods are not this test's, which waits for its release:
        // forced, as a bound pod is its ReplicaSet's no more.
        await onNode(`${CLUSTER}-server-0`, `kubectl drain ${node} --pod-selector=${BINDING_LABEL}=${keyHash(sessionKey(drained))} --force --delete-emptydir-data --timeout=420s`);
        const manifest = await snapshotOf(drained);
        assert.ok(manifest, `the drained session ${drained} has no snapshot`);
        // A release's snapshot, its sandbox ended by it, not one taken live.
        assert.equal(manifest.live, undefined);
        t.diagnostic(`drained ${Date.now() - began} ms after the drain began: ${manifest.bytes} bytes, its sandbox paused ${manifest.pauseMs} ms`);
        await turn(drained, "hello after the drain");
        const restoredOn = (await sessionPod(drained)).spec?.nodeName;
        assert.ok(restoredOn && restoredOn !== node, `the session was restored on ${restoredOn}, the node drained`);
        // The drained node, cordoned, alone held the snapshot: the node it was restored on read it from the bucket.
        const agent = (await nodeAgents()).get(restoredOn);
        assert.ok(agent, `no node agent runs ready on ${restoredOn}`);
        const prepared = (await kube.logs(NAMESPACE, agent, "node-agent")).split("\n").filter((line) => line.includes(`prepared the snapshot ${manifest.snapshot} of ${SESSIONS}/${drained} from the `));
        assert.ok(prepared.length > 0 && prepared.every((line) => line.includes(" from the bucket")), `${restoredOn}'s agent prepared ${manifest.snapshot} so: ${prepared.join(" | ") || "not at all"}`);
        const seen = await repl.read(drained, held);
        assert.deepEqual([seen.live, seen.checkpointed], [`drained with ${drained}`, `drained with ${drained}`]);
        assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      } finally {
        await onNode(`${CLUSTER}-server-0`, `kubectl uncordon ${node}`);
      }
    });

    test("a session whose bound pod is deleted through the API server, as an eviction or a deletion by hand ends one, is saved as its bayma holds its stop, well within the time it holds it, and comes back whole", async (t) => {
      const ended = await newSession("none");
      const { sessionId: kept } = await repl.set(ended, `saved as ${ended} ended`);
      const pod = await sessionPod(ended);
      const name = pod.metadata?.name ?? "";
      const deleted = kubectl(["delete", "pod", name, "--namespace", SESSIONS, "--wait=false"]);
      assert.ok(deleted.ok, deleted.said);
      const asked = Date.now();
      const gone = await until(`the pod ${name} of ${ended} gone`, async () => ((await kube.get(ref("Pod", name, SESSIONS))) === null ? Date.now() : undefined), 120_000);
      t.diagnostic(`its pod ended ${gone - asked} ms after it was deleted`);
      // Its bayma holds a stop it is not given for 60 s (sessions.snapshots.stopWait), which the gateway's save ends sooner.
      assert.ok(gone - asked < 45_000, `the pod of ${ended} took ${gone - asked} ms to end, as its bayma held its stop`);
      const snapshot = await snapshotOf(ended);
      assert.ok(snapshot && snapshot.live === undefined, `the session ${ended} was not saved as its pod ended: ${JSON.stringify(snapshot)}`);
      await turn(ended, "hello after the deletion");
      const seen = await repl.read(ended, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [`saved as ${ended} ended`, `saved as ${ended} ended`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
    });

    test("a session whose pod is deleted outright, as kubectl delete --force or the removal of its Node deletes one, takes no snapshot, and comes back from bayma's checkpoints", async () => {
      const killed = await newSession("none");
      const { sessionId: kept } = await repl.set(killed, `checkpointed by ${killed}`);
      const pod = await sessionPod(killed);
      const deleted = kubectl(["delete", "pod", pod.metadata?.name ?? "", "--namespace", SESSIONS, "--grace-period=0", "--force"]);
      assert.ok(deleted.ok, deleted.said);
      await turn(killed, "hello after the kill");
      const seen = await repl.read(killed, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [null, `checkpointed by ${killed}`]);
      assert.match(seen.notice ?? "", CAME_BACK_FROM_CHECKPOINT);
      assert.equal(await snapshotOf(killed), null, `a snapshot of ${killed} was taken as its pod on ${pod.spec?.nodeName} was killed`);
    });

    test("a session whose snapshot was taken by a gVisor release no longer kept comes back from bayma's checkpoints, said so, as status says it will", async () => {
      const unkept = await newSession("none");
      const { sessionId: kept } = await repl.set(unkept, `checkpointed by ${unkept}`);
      await untilReleased(unkept, Date.now());
      // Taken, as far as its manifest says, by a release alasio up no longer keeps.
      const removed = "20990101.0-removed";
      const [node = ""] = (await nodeAgents()).keys();
      const released = await inNodeAgent<Released>(node, "./snapshot-bucket.ts", "release", SESSIONS, unkept, removed);
      // As the gateway says what the snapshots name.
      const status = await alasioOk("status");
      assert.ok(status.includes(`\n  gVisor ${removed}, not kept: 1 snapshot names it, restored from bayma's checkpoints instead\n`), status);
      // Restored from no snapshot, as the gateway logs, counting it a fallback by design, which pages no one.
      await turn(unkept, "hello after the release went");
      const fallback = (await gatewayLogs()).find((line) => line.includes(`${SESSIONS}/${unkept} is bound from bayma's checkpoints, not from its snapshot: gVisor ${removed}, which took it, is no longer kept`));
      assert.ok(fallback, `the gateway logged no fallback of ${unkept}'s snapshot ${released.snapshot} for its release`);
      const seen = await repl.read(unkept, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [null, `checkpointed by ${unkept}`]);
      assert.match(seen.notice ?? "", CAME_BACK_FROM_CHECKPOINT);
      assert.equal(await snapshotOf(unkept), null);
      assert.ok(!(await alasioOk("status")).includes(`gVisor ${removed}`), "a snapshot still names the release no longer kept");
    });

    test("a fork of a released session restores its source's REPL", async () => {
      const source = await newSession("none");
      const { sessionId: forked } = await repl.set(source, `forked from ${source}`);
      await untilReleased(source, Date.now());
      await tg.calls();
      await tg.say("/workspace");
      await tg.choose(/^Fork this workspace$/u);
      const panel = await tg.waitFor((call) => call.method === "editMessageText" && /^Forked session workspace /mu.test(call.payload.text ?? ""));
      const fork = new RegExp(`^Forked session workspace ${source} into session workspace (fs-[0-9a-f]+) and switched to it`, "mu").exec(panel.payload.text ?? "")?.[1];
      assert.ok(fork, panel.payload.text);
      await turn(fork, "hello from the fork");
      const seen = await repl.read(fork, forked);
      assert.deepEqual([seen.live, seen.checkpointed], [`forked from ${source}`, `forked from ${source}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
    });

    test("a session saved live as its exec runs is released as a delta of the image saved live, and comes back whole from the two", async (t) => {
      const held = await newSession("none");
      const went = "/workspace/saved-live";
      const { sessionId: kept } = await repl.hold(held, went);
      // Saved live once its exec has run for liveEvery, as the gateway looks at its bound pods every few seconds, then its save.
      const live = await until(`a snapshot of ${held} taken live`, async () => {
        const snapshot = await snapshotOf(held);
        return snapshot?.live === undefined ? undefined : snapshot;
      }, (LIVE_EVERY_SECONDS + 15) * 1000 + 180_000).catch(async (error: unknown) => {
        console.error(`# what the sandbox service logged of ${held}:\n${await serviceLogs(held)}`);
        throw error;
      });
      assert.ok(live.live?.running.some(({ sessionId }) => sessionId === kept), `the live save of ${held} caught no exec of ${kept} running: ${JSON.stringify(live.live)}`);
      t.diagnostic(`saved live as ${live.snapshot}: ${live.bytes} bytes, its sandbox paused ${live.pauseMs} ms`);
      // Its exec ends, and the session, idle, is released: into a delta of the image saved live.
      await inSession(held, `require("fs").writeFileSync(${JSON.stringify(went)}, "")`);
      await untilReleased(held, Date.now());
      const released = await snapshotOf(held);
      assert.ok(released && released.live === undefined, `the session ${held} was released into no snapshot of its own: ${JSON.stringify(released)}`);
      assert.deepEqual(released.layers.slice(1).map(({ digest }) => digest), live.layers.map(({ digest }) => digest), `${released.snapshot} is no delta of ${live.snapshot}`);
      t.diagnostic(`released into ${released.snapshot}: ${released.layers[0]?.files.reduce((sum, { bytes }) => sum + bytes, 0)} bytes of its own over the ${live.bytes} saved live`);
      const seen = await repl.read(held, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [`held until ${went}`, `held until ${went}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
    });

    test(`a session holding ${BIG_REPL_MEBIBYTES} MiB live is saved, and restored whole from its node's cache and from the bucket, as the next turn waits`, async (t) => {
      const big = await newSession("none");
      const { sessionId: held, sha256 } = await repl.fill(big, BIG_REPL_MEBIBYTES);
      /** The last line the node agents logged of preparing `snapshot`. */
      const prepared = async (snapshot: string) => {
        for (const pod of (await nodeAgents()).values()) {
          const line = (await kube.logs(NAMESPACE, pod, "node-agent")).split("\n").findLast((each) => each.includes(`prepared the snapshot ${snapshot} `));
          if (line) return line.slice(line.indexOf("prepared"));
        }
        return "not logged";
      };
      // The object store's gateways, which its images go through, both ways, as on the box.
      const gatewaysBefore = await gatewaysMemory();
      for (const from of ["cache", "bucket"] as const) {
        const released = await untilReleased(big, Date.now(), { savingMs: 480_000 });
        const snapshot = await snapshotOf(big);
        assert.ok(snapshot, `the session ${big} was released with no snapshot`);
        assert.ok(snapshot.bytes >= BIG_REPL_MEBIBYTES * 1024 * 1024, `its image is ${snapshot.bytes} bytes`);
        t.diagnostic(`saved ${released} ms after its last exec: ${snapshot.bytes} bytes, its sandbox paused ${snapshot.pauseMs} ms, uploaded in ${snapshot.uploadMs} ms`);
        // Restored from the bucket where no node's cache holds it.
        if (from === "bucket") {
          for (const pod of (await nodeAgents()).values()) await kube.execOk(NAMESPACE, pod, ["rm", "-rf", `${SNAPSHOT_CACHE_DIR}/${SESSIONS}/${big}`], { container: "node-agent" });
        }
        // The node agents' memory as they prepare it, said whatever comes of the turn.
        const profile = profileNodeAgents();
        let memory: AgentsMemory | undefined;
        const answered = await turn(big, `hello with ${BIG_REPL_MEBIBYTES} MiB from the ${from}`).finally(async () => {
          profile.stop();
          memory = await profile.said();
          t.diagnostic(`the node agents' memory as it was restored from the ${from}: ${memory.text}`);
        });
        // Within their budget of what is written and not yet on the disk, beside the filesystem's
        // own, and so never killed for it.
        assert.ok(memory && memory.peaks.size > 0, "the node agents' memory was not read");
        for (const [node, { unsynced, oomKills }] of memory.peaks) {
          assert.ok(
            unsynced <= UNSYNCED_DOWNLOAD_BYTES + FILESYSTEM_DIRTY_BYTES,
            `the node agent on ${node} held ${unsynced} bytes not yet on the disk, past its budget of ${UNSYNCED_DOWNLOAD_BYTES} and the filesystem's ${FILESYSTEM_DIRTY_BYTES}`,
          );
          assert.equal(oomKills, 0, `the node agent on ${node} was OOM-killed`);
        }
        assert.equal(memory.restarts, 0, memory.text);
        const summed = await repl.sum(big, held);
        assert.equal(summed.sha256, sha256);
        assert.match(summed.notice ?? "", CAME_BACK_WHOLE);
        const line = await prepared(snapshot.snapshot);
        assert.ok(line.includes(from === "cache" ? " from the cache: " : ` from the bucket, ${READ_BY}: `), line);
        t.diagnostic(`restored from the ${from}: the turn's answer came ${answered} ms after its prompt; ${line}`);
        // Its gateways held what it put and got within their memory, never killed for it.
        const gateways = await gatewaysMemory();
        t.diagnostic(`the object store's gateways' memory as it was saved and restored from the ${from}: ${gateways.text}`);
        assert.deepEqual([gateways.oomKills, gateways.restarts - gatewaysBefore.restarts, gateways.peakOverLimit], [gatewaysBefore.oomKills, 0, false], gateways.text);
      }
    });

    test(`a session holding ${BIG_REPL_MEBIBYTES} MiB restored from the bucket comes back whole and is saved again, its node's agent stopped as its sandbox resumes, which stops once the restore over TCP has been served all its pages, or at once, the restore through its socket served the rest by the agent that comes back`, async (t) => {
      const big = await newSession("none");
      const { sessionId: held, sha256 } = await repl.fill(big, BIG_REPL_MEBIBYTES);
      await untilReleased(big, Date.now(), { savingMs: 480_000 });
      const agents = await nodeAgents();
      for (const pod of agents.values()) await kube.execOk(NAMESPACE, pod, ["rm", "-rf", `${SNAPSHOT_CACHE_DIR}/${SESSIONS}/${big}`], { container: "node-agent" });
      // By URLs, each node's own network reading its store slowly, as one far away, until the agent stopped is gone and
      // another has come back in its place, so that the agent is stopped while it follows the restore's reads, never after
      // it has seen them read every page: as through the proxy, whose restore the agent that comes back serves the rest of.
      // Undone through the agent that came back, as the rules outlive the one that made them.
      const throttled = RESTORE_READS === "presigned" ? await Promise.all([...agents].map(async ([node, pod]) => ({ node, store: await storeThrottled(pod, ["node"]) }))) : [];
      let slowed = throttled.length > 0;
      const unslowed = async () => {
        if (!slowed) return;
        slowed = false;
        for (const { node, store } of throttled) {
          const by = await until(`a node agent ready on ${node}`, async () => (await nodeAgents()).get(node), 300_000);
          await store.undone(by).catch((error: unknown) => console.error(`# could not undo the throttle of the store of ${node}: ${error instanceof Error ? error.message : String(error)}`));
        }
      };
      // Every node agent's log followed from its start, for the one that resumes the sandbox.
      const resuming = [...agents.entries()].map(([node, pod]) => ({ node, pod, log: following(NAMESPACE, pod, "node-agent", new RegExp(`resumed the sandbox of ${SESSIONS}/${big} in `, "u")) }));
      const answered = turn(big, `hello with ${BIG_REPL_MEBIBYTES} MiB, its node's agent stopped`);
      // Its sandbox resumed, reading the rest of it in the background: its node's agent stopped
      // at once, as a rollout stops it.
      const { node, pod: agent } = await new Promise<(typeof resuming)[number]>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`no node agent resumed the sandbox of ${big} within 600 s`)), 600_000);
        for (const each of resuming) {
          void each.log.said.then((line) => {
            if (line === undefined) return;
            clearTimeout(timer);
            resolve(each);
          });
        }
      }).finally(() => {
        for (const { log } of resuming) log.stop();
      }).catch(async (error: unknown) => {
        await unslowed();
        throw error;
      });
      // What it says before and as it stops, followed from its start and from before its stop:
      // once its container is gone, its log can no more be read, though its pod is still
      // there. Its stop waits on the restore while it reads, or found it had read every page
      // already; either way it was served every byte of pages runsc said its image holds,
      // which runsc did say, as the drain counts bytes and not its reads' quiet.
      // A restore through the agent's socket, as the release it was taken on restores
      // (./names.ts goferOf), waits instead for the agent that comes back at the same path,
      // which takes its token back and serves it the rest: the agent stopped waits on none.
      const throughSocket = goferOf(NODE_PINS.gvisor.releases[0]?.release ?? "", NODE_PINS.gvisor.restoresThroughSocketSince) !== null;
      const waits = following(NAMESPACE, agent, "node-agent", new RegExp(`the node agent of ${node} stops once the restores reading the snapshots bucket through it are done: 1 read it now`, "u"));
      // Served all its pages through the agent; or, by URLs, read all of them from the bucket, as the agent follows its reads.
      const servedAll = following(NAMESPACE, agent, "node-agent", new RegExp(RESTORE_READS === "presigned"
        ? `the restore of ${SESSIONS}/${big} has read all [1-9]\\d* bytes of its pages from the bucket`
        : `the restore of ${SESSIONS}/${big} has been served all [1-9]\\d* bytes of its pages through the node agent`, "u"));
      const unsaid = following(NAMESPACE, agent, "node-agent", new RegExp(`runsc does not say how many bytes of pages the restore of ${SESSIONS}/${big} reads`, "u"));
      const log = { stop: () => [waits, servedAll, unsaid].forEach((each) => each.stop()) };
      await Promise.all([waits.started, servedAll.started, unsaid.started]);
      const stoppedAt = Date.now();
      await kube.remove(ref("Pod", agent, NAMESPACE));
      try {
        await until(`the node agent ${agent} gone`, async () => ((await kube.get(ref("Pod", agent, NAMESPACE))) === null ? true : undefined), 1_800_000);
        t.diagnostic(`the node agent ${agent} was gone ${Date.now() - stoppedAt} ms after it was stopped`);
        // The rest of its pages read as fast as its store gives them.
        await unslowed();
        const within = <A>(said: Promise<A>) => Promise.race([said, sleep(30_000).then(() => undefined)]);
        const [waited, all, warned] = await Promise.all([within(waits.said), within(servedAll.said), within(unsaid.said)]);
        assert.equal(warned, undefined, `the node agent ${agent} said runsc did not tell the bytes of pages of ${big}'s image: ${warned}`);
        if (throughSocket) {
          assert.equal(waited, undefined, `the node agent ${agent} waited on a restore through its socket: ${waited}`);
          t.diagnostic(all ?? `the node agent ${agent} stopped at once, its restore through its socket left to the agent that comes back`);
        } else {
          assert.ok(all, `the node agent ${agent} did not say it served ${big}'s restore all its pages`);
          t.diagnostic(waited ?? `the node agent ${agent} stopped at once, its restore served whole before`);
          t.diagnostic(all);
        }
        await answered;
        // What the gateway and the node agents said of it, where it cannot be read.
        const logged = async () => console.error(`# what the sandbox service logged of ${big}:\n${await serviceLogs(big)}`);
        const summed = await repl.sum(big, held).catch(async (error: unknown) => {
          await logged();
          throw error;
        });
        if (summed.sha256 !== sha256) await logged();
        assert.equal(summed.sha256, sha256, summed.notice ?? "bayma told the exec nothing");
        assert.match(summed.notice ?? "", CAME_BACK_WHOLE);
      } finally {
        log.stop();
        await unslowed();
        await until(`a node agent ready again on ${node}`, async () => ((await nodeAgents()).has(node) ? true : undefined), 300_000);
      }
      // The agent that came back took the restore's token back, as the one stopped kept it on the node; or, by URLs, the
      // following of its reads, which the one stopped followed still.
      if (throughSocket) {
        const again = (await nodeAgents()).get(node) ?? "";
        const tookBack = RESTORE_READS === "presigned"
          ? /the node agent took back the following of [1-9]\d* restores reading the snapshots bucket by URLs/u
          : /the node agent took back the tokens of [1-9]\d* restores reading the snapshots bucket through it/u;
        assert.match(await kube.logs(NAMESPACE, again, "node-agent"), tookBack, again);
      }
      // Saved again, as a sandbox whose background reads failed could be no more.
      await untilReleased(big, Date.now(), { savingMs: 480_000 });
      assert.ok(await snapshotOf(big), `the session ${big} was released with no snapshot`);
    });

    /**
     * A session holding BIG_REPL_MEBIBYTES MiB, released into the bucket, then restored from it on a node that reads its store
     * slowly from then on, as one far away, its agent and its restore's gofer alike; its restore reading it still when its node
     * is cut off its store, as a store goes away, once its snapshot is spent: the session, its REPL's value it checkpointed,
     * its node, its agent, and the nodes' throttles, which the caller undoes.
     */
    async function loadingAsItsStoreGoesAway(t: TestContext) {
      const big = await newSession("none");
      const { sessionId: kept } = await repl.set(big, `checkpointed by ${big}`);
      await repl.fill(big, BIG_REPL_MEBIBYTES);
      // Its first save, which records no working set: restored, its sandbox loads the REPL's bytes in the background.
      await untilReleased(big, Date.now(), { savingMs: 480_000 });
      const agents = await nodeAgents();
      for (const pod of agents.values()) await kube.execOk(NAMESPACE, pod, ["rm", "-rf", `${SNAPSHOT_CACHE_DIR}/${SESSIONS}/${big}`], { container: "node-agent" });
      // Each node reading its store slowly from now, as one far away.
      const throttled = await Promise.all([...agents].map(async ([node, pod]) => ({ node, pod, store: await storeThrottled(pod) })));
      try {
        const { node } = await bindSession(big, 900_000);
        const restoredAt = Date.now();
        const cut = throttled.find((each) => each.node === node);
        assert.ok(cut, `no agent of ${node} was throttled`);
        // An exec of its small REPL, which has bayma load what it runs, as a session's use does.
        const whole = await repl.read(big, kept);
        assert.deepEqual([whole.live, whole.checkpointed], [`checkpointed by ${big}`, `checkpointed by ${big}`]);
        assert.match(whole.notice ?? "", CAME_BACK_WHOLE);
        // Its snapshot spent, as the gateway spends the one it restored, which it releases the session only after: then its
        // node cut off its store, the restore reading it still.
        await until(`the snapshot of ${big} spent`, async () => ((await snapshotOf(big)) === null ? true : undefined), 300_000);
        await cut.store.cut();
        t.diagnostic(`restored on ${node}, which was cut off its store ${Date.now() - restoredAt} ms after`);
        return { big, kept, node, agent: cut.pod, throttled };
      } catch (error) {
        await undoThrottles(throttled);
        throw error;
      }
    }

    /** Undoes what storeThrottled did to each node's store. */
    async function undoThrottles(throttled: readonly { readonly pod: string; readonly store: { readonly undone: () => Promise<void> } }[]): Promise<void> {
      for (const { pod, store } of throttled) await store.undone().catch((error: unknown) => console.error(`# could not undo the throttle and cut of the store of ${pod}'s node: ${error instanceof Error ? error.message : String(error)}`));
    }

    test(`a session holding ${BIG_REPL_MEBIBYTES} MiB restored from the bucket, whose store goes away from its node as its sandbox loads, is released within the agent's bound on a save of it still loading given no time to wait for its pages: its restore's loading ended, its save failing, its pod gone once a node that reads the store says nothing is saved of it, its own once its store is back where it is the only one; it comes back from bayma's checkpoints`, async (t) => {
      // Its node's agent bounding a release's save of a sandbox still loading by timings shorter than an installation may
      // set, for this test alone, rolled out on every node, so that its revocation comes before bayma's hook bounds itself,
      // and its latest so soon that runsc is given no load wait.
      await nodeAgentsWith(LOADING_SAVE_TEST_TIMINGS_VARIABLE, JSON.stringify(LOADING_TEST_TIMINGS));
      try {
        await endedAsTheStoreGoesAway(t);
      } finally {
        await nodeAgentsWith(LOADING_SAVE_TEST_TIMINGS_VARIABLE, null);
      }
    });

    /** The test above's body, its node agents given LOADING_TEST_TIMINGS. */
    async function endedAsTheStoreGoesAway(t: TestContext): Promise<void> {
      const { big, kept, node, agent, throttled } = await loadingAsItsStoreGoesAway(t);
      try {
        // Released as its caller asks, as alasio does (a sweep's look at whether it idles asks its bayma, which may touch pages
        // that no longer load), its save waiting on pages its restore cannot read, as bayma's hook, which readies the sandbox
        // for it, has the REPL that holds the bytes collect its garbage: no byte served for the stall window once the save has
        // run its floor, its restore's loading ended (its token revoked, through the proxy; by runsc, by URLs), and the save
        // failed, well within what alasio waits for a save. Its release is through only once a node's agent reads in the store
        // whether it holds a snapshot of it, which another node's does while its own is cut off.
        const askedAt = Date.now();
        const asked = await gatewayCall(await mainToken(big), "POST", "/release");
        const released = Date.now() - askedAt;
        t.diagnostic(`its release answered ${asked.status} ${asked.said.trim()} ${released} ms after it was asked`);
        t.diagnostic(`what its node's rules dropped or refused of its store: ${await throttled.find((each) => each.node === node)?.store.counted()}`);
        // Its save failed after it: as one of a sandbox saved no more, where runsc's wait for the pages failed first, or as
        // its hook's, where the hook, whose pages could load no more, failed first.
        // Its loading ended is said as the command that ended it returns, which may be after the save it failed has.
        const { agentLog, failed, ended } = await until(`${node}'s agent saying ${big}'s save failed, and its restore's loading ended for a stall`, async () => {
          const said = (await kube.logs(NAMESPACE, agent, "node-agent")).split("\n");
          const failing = said.find((line) => line.includes(`the sandbox of ${SESSIONS}/${big} can be saved no more, `) || line.includes(`checkpointing ${SESSIONS}/${big} failed: `));
          const ending = said.find((line) => line.includes(`${LOADING_ENDED} ${SESSIONS}/${big} from the bucket, as no byte of its pages has been served for `));
          return failing === undefined || ending === undefined ? undefined : { agentLog: said, failed: failing, ended: ending };
        }, 120_000);
        // Given no load wait, as its latest left it none.
        assert.ok(agentLog.some((line) => line.includes(`the release save of ${SESSIONS}/${big}, asked `) && line.includes(" has no time left to wait for its pages still loading")), `${node}'s agent gave ${big}'s save a load wait`);
        t.diagnostic(ended.slice(ended.indexOf(LOADING_ENDED)));
        // Its bytes as runsc said them, where it has by then.
        const [, served, expected] = / while its release's save, running \d+ s, waits, (\d+)(?: of (\d+))? bytes of its pages (?:served|read): /u.exec(ended) ?? [];
        assert.ok(served !== undefined && (expected === undefined || Number(served) < Number(expected)), ended);
        t.diagnostic(failed.slice(failed.indexOf(failed.includes("can be saved no more") ? "the sandbox" : "checkpointing")));
        // Whatever it then asked of its store, cut off, is refused, sent again for as long as the bucket sends one again (RESEND_WITHIN_MS).
        assert.ok(released < LOADING_TEST_TIMINGS.stallMs + RESEND_WITHIN_MS + 120_000, `its release answered ${released} ms after it was asked`);
        if (throttled.length > 1) await until(`no pod bound to ${big}, its own node alone cut off its store`, async () => ((await boundPodOf(big)) === null ? true : undefined), 180_000);
      } finally {
        await undoThrottles(throttled);
      }
      // Its store back, released where it was not; then back from bayma's checkpoints, no snapshot of it left.
      await until(`no pod bound to ${big}`, async () => ((await boundPodOf(big)) === null ? true : undefined), 300_000);
      assert.equal(await snapshotOf(big), null);
      const seen = await repl.read(big, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [null, `checkpointed by ${big}`]);
      assert.match(seen.notice ?? "", CAME_BACK_FROM_CHECKPOINT);
    }

    test(`a session holding ${BIG_REPL_MEBIBYTES} MiB restored from the bucket, whose store goes away from its node as its sandbox loads, has a release's save of it still loading deferred once runsc's wait for its pages expires: its pod bound still, its sandbox running on, its restore's loading not ended; its store back, it is released whole`, async (t) => {
      // Its node's agent giving runsc a load wait shorter than an installation's, for this test alone, rolled out on every node.
      await nodeAgentsWith(LOADING_SAVE_TEST_TIMINGS_VARIABLE, JSON.stringify(DEFERRING_TEST_TIMINGS));
      try {
        await deferredAsTheStoreGoesAway(t);
      } finally {
        await nodeAgentsWith(LOADING_SAVE_TEST_TIMINGS_VARIABLE, null);
      }
    });

    /** The test above's body, its node agents given DEFERRING_TEST_TIMINGS. */
    async function deferredAsTheStoreGoesAway(t: TestContext): Promise<void> {
      const { big, kept, node, agent, throttled } = await loadingAsItsStoreGoesAway(t);
      try {
        // Released as its caller asks, its save waiting on pages its restore cannot read: runsc gives up on them past its load
        // wait, ending bayma's hook where that waits on them, and the sandbox runs on, so the release is refused for now, its
        // binding kept, well before the agent's watchdog would end its restore's loading.
        const askedAt = Date.now();
        const asked = await gatewayCall(await mainToken(big), "POST", "/release");
        const answered = Date.now() - askedAt;
        t.diagnostic(`its release answered ${asked.status} ${asked.said.trim()} ${answered} ms after it was asked`);
        t.diagnostic(`what its node's rules dropped or refused of its store: ${await throttled.find((each) => each.node === node)?.store.counted()}`);
        assert.equal(asked.status, 503, asked.said);
        assert.ok(answered < (DEFERRING_TEST_TIMINGS.loadWaitSeconds + SAVE_HOOK_SECONDS + LOAD_WAIT_WATCHDOG_MARGIN_SECONDS) * 1000, `its release answered ${answered} ms after it was asked`);
        assert.ok(await boundPodOf(big), `${big} is bound to no pod once its save was deferred`);
        const agentLog = (await kube.logs(NAMESPACE, agent, "node-agent")).split("\n");
        const deferred = agentLog.find((line) => line.includes(`the save of ${SESSIONS}/${big} is deferred, `));
        assert.ok(deferred, `${node}'s agent deferred no save of ${big}`);
        t.diagnostic(deferred.slice(deferred.indexOf("the save of")));
        assert.ok(!agentLog.some((line) => line.includes(`${LOADING_ENDED} ${SESSIONS}/${big} `)), `${node}'s agent ended ${big}'s restore's loading`);
      } finally {
        await undoThrottles(throttled);
      }
      // What its pod's cgroup says of its memory as it goes on, its limits and whether the kernel killed in it, read every 5 s, and
      // the node's kernel's word of any kill for memory: said as the test ends, however it ends.
      const uid = (await sessionPod(big)).metadata?.uid ?? "";
      const cgroupRead = `for c in $(ls -d /sys/fs/cgroup/kubepods*/*pod${uid}* /sys/fs/cgroup/kubepods*/*/*pod${uid.replaceAll("-", "_")}* /sys/fs/cgroup/kubepods/*/pod${uid} /sys/fs/cgroup/kubepods/pod${uid} 2>/dev/null); do ` +
        `echo "$c: max $(cat $c/memory.max) swap.max $(cat $c/memory.swap.max 2>/dev/null) current $(cat $c/memory.current) peak $(cat $c/memory.peak 2>/dev/null) swap $(cat $c/memory.swap.current 2>/dev/null) events $(tr '\\n' ' ' < $c/memory.events)"; done; true`;
      let lastRead = "";
      const sampling = setInterval(() => void onNode(node, cgroupRead).then((read) => void (lastRead = read.trim() || lastRead), () => {}), 5_000);
      try {
        // Its store back, its restore loads the rest, and a release asked again, deferred again for as long as it still loads, is
        // saved: the session released into a snapshot, its REPL's value live in it.
        await until(`${big} released once its store is back`, async () => ((await gatewayCall(await mainToken(big), "POST", "/release")).status === 204 ? true : undefined), 900_000);
        await until(`no pod bound to ${big}`, async () => ((await boundPodOf(big)) === null ? true : undefined), 120_000);
      } finally {
        clearInterval(sampling);
        t.diagnostic(`its pod's cgroup, as last read: ${lastRead.replaceAll("\n", " | ") || "never read"}`);
        t.diagnostic(`its node's kernel of kills for memory: ${(await onNode(node, "dmesg 2>/dev/null | grep -iE 'oom|killed process|memory cgroup out of memory' | tail -n 20; true")).trim().replaceAll("\n", " | ") || "none said"}`);
      }
      assert.ok(await snapshotOf(big), `${big} was released into no snapshot`);
      const seen = await repl.read(big, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [`checkpointed by ${big}`, `checkpointed by ${big}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
    }

    test("a session released before alasio up changes the pools' template is restored onto the one it was taken on, which the gateway's configuration carries beside the new one", async (t) => {
      const taken = await newSession("none");
      const { sessionId: kept } = await repl.set(taken, `taken on the template before by ${taken}`);
      const cpuOf = (spec: V1PodTemplateSpec["spec"] | undefined) => spec?.containers.find(({ name }) => name === "bayma")?.resources?.requests?.["cpu"];
      const before = cpuOf((await sessionPod(taken)).spec);
      assert.ok(before, `the session ${taken} asks for no CPU`);
      await untilReleased(taken, Date.now());
      // alasio up, the sessions' pods asking for other CPU: their pools' template changes.
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      const after = before === "37m" ? "41m" : "37m";
      config.install.sessions = { ...config.install.sessions, resources: { ...config.install.sessions?.resources, requests: { ...config.install.sessions?.resources?.requests, cpu: after } } };
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
      const templates = await gatewayTemplates();
      assert.deepEqual([cpuOf(templates.current.spec), cpuOf(templates.previous?.spec)], [after, before]);

      // Its next turn restores it onto the template it was taken on, its REPL whole.
      const answered = await turn(taken, "hello across the change");
      const restored = await sessionPod(taken);
      assert.match(restored.metadata?.name ?? "", /^sandboxes-none-restore-/u);
      assert.equal(cpuOf(restored.spec), before);
      const seen = await repl.read(taken, kept);
      assert.deepEqual([seen.live, seen.checkpointed], [`taken on the template before by ${taken}`, `taken on the template before by ${taken}`]);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      t.diagnostic(`the turn's answer came ${answered} ms after its prompt, the session restored onto the template before the current one`);

      // A session made now is on the new template.
      const made = await newSession("none");
      assert.equal(cpuOf((await sessionPod(made)).spec), after);
    });
  });
}

if (inShard("tiers")) {
  // On the host target alone, whose node is the machine: its mount of workspace storage's mount process killed outright.
  describe("sessions whose workspace's open files the node's mount process lost as it was started again", { skip: TARGET !== "host" && "the node's processes are the machine's on the host target alone" }, () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
    });
    after(() => telegram?.close());

    test("a running session and a frozen one, holding their workspace's files open as the node's mount process is killed and its supervisor starts it again, are released as broken, into what was saved of them, and come back from it, their files as written, a held file of their REPLs written and read again", { timeout: 30 * 60_000 }, async (t) => {
      const FILE = "/workspace/lost/kept";
      const HOLD = 'const fs=require("node:fs"); globalThis.held=fs.openSync("/workspace/lost/held","a+"); fs.writeSync(held,"before\\n"); fs.fsyncSync(held); console.log("held")';
      // Held still where it came back from what was saved of it live; opened again where an exec had moved it on from that save, so it came back from bayma's checkpoints.
      const CHECK = 'const fs=require("node:fs"); globalThis.held??=fs.openSync("/workspace/lost/held","a+"); fs.writeSync(held,"after\\n"); fs.fsyncSync(held); const b=Buffer.alloc(64); console.log(JSON.stringify(b.subarray(0,fs.readSync(held,b,0,64,0)).toString()))';
      const sessions = [await newSession("none"), await newSession("none")];
      const of = new Map<string, { sessionId: string; value: string; digest: string; pod: string }>();
      for (const session of sessions) {
        const value = `kept by ${session} through its mount's restart`;
        const { sessionId } = await repl.set(session, value);
        const digest = await inSession(session, writeRandom(FILE));
        assert.equal((await repl.run(session, sessionId, HOLD)).stdout.trim(), "held");
        of.set(session, { sessionId, value, digest, pod: (await sessionPod(session)).metadata?.name ?? "" });
      }
      // The second frozen, as the gateway freezes an idle session.
      const frozen = sessions[1] ?? "";
      const pod = await sessionPod(frozen);
      await kube.patch(ref("Lease", leaseName(sessionKey(frozen)), SESSIONS), { metadata: { annotations: { [TIER_ANNOTATION]: "T1", [FROZEN_BY_ANNOTATION]: `e2e:${Date.now()}` } } });
      const token = await mainToken(frozen);
      await until(`the gateway's watch to hear ${frozen} is frozen`, async () => ((await gatewayCall(token, "GET", "/status", undefined, { bind: false })).status === 409 ? true : undefined), 60_000);
      assert.equal((await agentPost(pod.spec?.nodeName ?? "", "/freeze", { namespace: SESSIONS, pod: pod.metadata?.name ?? "" })).status, 204);
      // The mount process, the child of a supervisor of the node's juicefs, killed as the kernel kills one for its memory.
      const child = (await onNode("", "for p in $(pgrep -f 'juicefs-[0-9a-f]* mount'); do pgrep -f 'juicefs-[0-9a-f]* mount' | grep -qx \"$(awk '{ print $4 }' /proc/$p/stat)\" && echo $p; done")).trim();
      assert.match(child, /^\d+$/u, `no one mount process of the node's juicefs: ${child}`);
      await onNode("", `kill -9 ${child}`);
      await until("its start again recorded on the node", async () => ((await onNode("", `cat ${MOUNT_RESTARTS} 2>/dev/null || true`)).includes("will restart in") ? true : undefined), 60_000);
      // Each released as broken, as its node's agent says its open files were lost.
      for (const session of sessions) {
        const said = await until(`${session} released, its open files lost`, async () => (await gatewayLogs()).find((line) => line.includes(`${sessionKey(session)}'s workspace's open files were lost`)), 180_000);
        t.diagnostic(said.slice(said.indexOf("message=")));
      }
      // Back from what was saved of each: its REPL, its file, and a file its REPL holds open written and read again.
      for (const session of sessions) {
        const { sessionId, value, digest, pod: before } = of.get(session) ?? { sessionId: "", value: "", digest: "", pod: "" };
        // Its release through, its binding's Lease let go of its pod, which its bayma's stop holds a while for a save of it.
        await until(`${session}'s binding let go of ${before}`, async () => ((await kube.get<V1Lease>(ref("Lease", leaseName(sessionKey(session)), SESSIONS)))?.spec?.holderIdentity !== before ? true : undefined), 180_000);
        const seen = await repl.read(session, sessionId);
        assert.ok(seen.live === value || seen.checkpointed === value, `${session}'s REPL holds ${JSON.stringify(seen)}`);
        assert.equal(await inSession(session, digestOf(FILE)), digest);
        assert.notEqual((await boundPodOf(session))?.name, before);
        const checked = await repl.run(session, sessionId, CHECK);
        t.diagnostic(`${session}: ${seen.notice?.split("\n")[0] ?? "no notice"}; its held file after: ${checked.stdout.trim()} ${checked.error ?? ""}`);
        assert.equal(checked.error || null, null, checked.error ?? "");
        assert.equal(JSON.parse(checked.stdout), "before\nafter\n");
      }
    });
  });
}

if (inShard("tiers")) {
  describe("sessions frozen as they idle, and promoted as their chat's messages come, each step keeping the session's state", () => {
    /** The session the steps run on, its key, its REPL's id, what the REPL holds and the digest of the workspace's file each step must keep. */
    let session: string;
    let key: string;
    let sessionId: string;
    let value: string;
    let digest: string;
    const FILE = "/workspace/tiers/kept";
    /** How long an idle session takes to be frozen at most: releaseAfter, a sweep, its idle save and its settle. */
    const FROZEN_WITHIN_MS = (RELEASE_AFTER_SECONDS + 240) * 1000;

    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
    });

    after(() => {
      telegram?.close();
    });

    /**
     * That the session's REPL still holds what it was set to, and its workspace's file its bytes, after `step`: read through the
     * gateway, which binds the session, thawing or restoring it as it must, then said.
     */
    async function kept(t: TestContext, step: string): Promise<void> {
      const seen = await repl.read(session, sessionId);
      assert.equal(seen.live, value, `after ${step}, the session's REPL holds ${JSON.stringify(seen.live)}`);
      const read = await inSession(session, digestOf(FILE));
      assert.equal(read, digest, `after ${step}, the session's workspace file is not as it was written`);
      t.diagnostic(`after ${step}: its REPL holds ${JSON.stringify(seen.live)}${seen.notice ? `, bayma saying: ${seen.notice.split("\n")[0]}` : ""}; its file's SHA-256 ${read}`);
    }

    /** The lines the gateway logged that `matches`, every replica's. */
    const logged = async (matches: (line: string) => boolean) => (await gatewayLogs()).filter(matches);
    /** A line the gateway logs that `matches`, past the `seen` it had logged before, waited for within `timeoutMs`: from its message on. */
    const loggedNext = (what: string, matches: (line: string) => boolean, seen: number, timeoutMs: number) =>
      until(what, async () => {
        const lines = await logged(matches);
        const line = lines.length > seen ? lines.at(-1) : undefined;
        return line === undefined ? undefined : line.slice(Math.max(0, line.indexOf("message=")));
      }, timeoutMs);
    /** Whether a line is of the session's pod `pod` frozen. */
    const frozeOf = (pod: string) => (line: string) => line.includes(`froze ${key}'s pod ${pod}, idle`);

    /** The tier the session's binding's Lease says now; null where it has none. */
    const tierOf = async () => (await kube.get(ref("Lease", leaseName(key), SESSIONS)))?.metadata?.annotations?.[TIER_ANNOTATION] ?? null;
    /** The gateway's pods, and its Deployment. */
    const gateways = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("sandbox-gateway")) });
    const GATEWAY_DEPLOYMENT = ref("Deployment", GATEWAY, NAMESPACE);
    /** Whether the pod `pod` says it is Ready, as kubelet's probe says it. */
    const ready = (pod: V1Pod | null) => pod?.status?.conditions?.some(({ type, status }) => type === "Ready" && status === "True") === true;

    test("a session of gVisor, its REPL set and a file of its workspace written, runs a chat's turn, which tells the gateway the chat's session and its gaps", async (t) => {
      session = await newSession("none");
      key = sessionKey(session);
      const pod = await sessionPod(session);
      assert.ok(pod.spec?.runtimeClassName?.startsWith("gvisor"), `its pod runs under ${pod.spec?.runtimeClassName ?? "runc"}, of whose sandboxes the node agent freezes none`);
      value = `kept by ${session} through its tiers`;
      ({ sessionId } = await repl.set(session, value));
      digest = await inSession(session, writeRandom(FILE));
      await tg.calls();
      await tg.say("hello from the tiers");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      await kept(t, "the turn");
    });

    test("a session's sandbox, paused through containerd's task API by its node's agent as its Lease says it is frozen, answers its next exec with its state once a bind thaws it", async (t) => {
      const other = await newSession("none");
      const pod = await sessionPod(other);
      const { sessionId: otherId } = await repl.set(other, `held by ${other} as it froze`);
      const [name, node] = [pod.metadata?.name ?? "", pod.spec?.nodeName ?? ""];
      const asked = { namespace: SESSIONS, pod: name };
      // Frozen and thawed by its node's agent alone, as long as a thaw takes, as the agent answers it.
      assert.equal((await agentPost(node, "/freeze", asked)).status, 204);
      const thawed = await agentPost(node, "/thaw", asked);
      assert.equal(thawed.status, 204);
      // Its Lease says it is frozen; once the gateway's watch has heard of it, as a request that binds nothing is answered as of
      // no binding serving, its agent freezes it, as a gateway that freezes idle sessions does.
      const lease = ref("Lease", leaseName(sessionKey(other)), SESSIONS);
      await kube.patch(lease, { metadata: { annotations: { [TIER_ANNOTATION]: "T1", [FROZEN_BY_ANNOTATION]: `e2e:${Date.now()}` } } });
      const token = await mainToken(other);
      await until(`the gateway's watch to hear ${other} is frozen`, async () => ((await gatewayCall(token, "GET", "/status", undefined, { bind: false })).status === 409 ? true : undefined), 60_000);
      assert.equal((await agentPost(node, "/freeze", asked)).status, 204);
      // Its next exec, through the gateway, binds it again, which thaws it: its REPL as it was, in the same pod.
      const began = Date.now();
      const seen = await repl.read(other, otherId);
      const answeredMs = Date.now() - began;
      assert.equal(seen.live, `held by ${other} as it froze`);
      assert.equal((await boundPodOf(other))?.name, name);
      assert.equal((await kube.get(lease))?.metadata?.annotations?.[TIER_ANNOTATION], "T0");
      t.diagnostic(`thawed through containerd's task API in ${thawed.ms} ms, as its agent answered it; the exec after its freeze answered in ${answeredMs} ms`);
      assert.equal((await gatewayCall(token, "POST", "/release")).status, 204);
    });

    test("a thaw on a request's path, timed step by step: the gateway's look at the binding, its Lease's mark and its calls of the node's agent, containerd's resumes and runsc's own, and the request's way through the front to bayma", async (t) => {
      const other = await newSession("none");
      const otherKey = sessionKey(other);
      const pod = await sessionPod(other);
      const [name, node] = [pod.metadata?.name ?? "", pod.spec?.nodeName ?? ""];
      const lease = ref("Lease", leaseName(otherKey), SESSIONS);
      const status = async () => {
        const answered = await gatewayCall(await mainToken(other), "GET", "/status");
        assert.equal(answered.status, 200, answered.said);
        return answered.ms;
      };
      /** Frozen as the gateway freezes an idle session: its Lease marked, heard, then its pause by its agent. */
      const freeze = async () => {
        await kube.patch(lease, { metadata: { annotations: { [TIER_ANNOTATION]: "T1", [FROZEN_BY_ANNOTATION]: `e2e:${Date.now()}` } } });
        await until(`the gateway's watch to hear ${other} is frozen`, async () => ((await gatewayCall(await mainToken(other), "GET", "/status", undefined, { bind: false })).status === 409 ? true : undefined), 60_000);
        assert.equal((await agentPost(node, "/freeze", { namespace: SESSIONS, pod: name })).status, 204);
      };
      // A running session's request, its pod bound: through the front, its proxy and bayma's answer.
      const running: number[] = [];
      for (let n = 0; n < 10; n += 1) running.push(await status());
      // SAMPLES thaws, each by a request a few seconds into its freeze, as the hold's.
      const SAMPLES = 10;
      const requests: number[] = [];
      for (let n = 0; n < SAMPLES; n += 1) {
        await freeze();
        await sleep(3_000);
        requests.push(await status());
      }
      const number = (line: string, label: RegExp) => Number(label.exec(line)?.[1] ?? Number.NaN);
      const binds = (await gatewayLogs()).filter((line) => line.includes(`thawed ${otherKey}'s pod ${name} for a bind in `)).slice(-SAMPLES);
      const agentPod = (await nodeAgents()).get(node) ?? "";
      const thaws = (await kube.logs(NAMESPACE, agentPod, "node-agent")).split("\n").filter((line) => line.includes(`thawed ${SESSIONS}/${name}, frozen `)).slice(-2 * SAMPLES);
      // Each bind's thaws are two, its second finding nothing frozen; the first of each pair is its real one.
      const real = thaws.filter((line) => !/: 0 task\(s\) resumed/u.test(line));
      // runsc's own resume, with no containerd and no shim before it: frozen by the agent, then resumed by the node's runsc as
      // its shim runs it, each container timed; then thawed by a request, whose resumes containerd refuses, runsc holding them
      // running already.
      // The release its RuntimeClass runs, as its annotation says: `gvisor`, the current one's, among them.
      const runscMs: number[][] = [];
      // runsc's exit status of each resume, the sandbox's first: what it said where it could not be asked at all.
      const runscSaid: string[] = [];
      try {
        const release = (await kube.get<V1RuntimeClass>(ref("RuntimeClass", pod.spec?.runtimeClassName ?? "")))?.metadata?.annotations?.[GVISOR_RELEASE_ANNOTATION];
        assert.ok(release, `${name} runs under ${pod.spec?.runtimeClassName}, whose release no annotation says`);
        const flags = runscFlags(await onNode(node, `cat ${CONTAINERD}/${gvisorHandler(release)}.toml`)).join(" ");
        const sandbox = (await onNode(node, `k3s crictl pods --namespace ${SESSIONS} --name '^${name}$' --quiet`)).trim();
        const ids = (await onNode(node, `k3s crictl ps --pod ${sandbox} --quiet`)).trim().split("\n").filter(Boolean);
        for (let n = 0; n < 5; n += 1) {
          await freeze();
          await sleep(1_000);
          const said = await onNode(node, [sandbox, ...ids].map((id) => `s=$(date +%s%N); ${GVISOR_RELEASES}/${release}/runsc --root=${RUNSC_ROOT} ${flags} resume ${id} >/dev/null 2>&1; echo "$? $(( ($(date +%s%N) - s) / 1000000 ))"`).join("; "));
          const lines = said.trim().split("\n");
          runscSaid.push(lines.join(", "));
          runscMs.push(lines.map((line) => Number(line.split(" ")[1])));
          await status();
        }
      } catch (error) {
        runscSaid.push(`runsc not asked: ${error instanceof Error ? error.message : String(error)}`);
      }
      const medianOf = (values: readonly number[]) => median(values.filter((value) => Number.isFinite(value)));
      const breakdown = {
        samples: SAMPLES,
        runningRequestMs: medianOf(running),
        thawedRequestMs: medianOf(requests),
        addedMs: medianOf(requests) - medianOf(running),
        bindMs: medianOf(binds.map((line) => number(line, / for a bind in (\d+) ms/u))),
        leaseReadMs: medianOf(binds.map((line) => number(line, /its Lease read in (\d+) ms/u))),
        podReadMs: medianOf(binds.map((line) => number(line, /its pod in (\d+) ms/u))),
        agentCallMs: medianOf(binds.map((line) => number(line, / thawed in (\d+) ms/u))),
        agentThawMs: medianOf(real.map((line) => number(line, /, (\d+) ms in all/u))),
        agentResumesMs: medianOf(real.map((line) => number(line, /resumed in (\d+) ms/u))),
        agentEventsSubscribeMs: medianOf(real.map((line) => number(line, /subscribed to in (\d+) ms/u))),
        runscResumeMs: runscMs[0]?.map((_, index) => medianOf(runscMs.map((each) => each[index] ?? Number.NaN))) ?? [],
        requests,
        running,
        binds: binds.map((line) => line.slice(line.indexOf(" for a bind in ") + 1)),
        thaws: real.map((line) => line.slice(line.indexOf("thawed "))),
        runscMs,
        runscSaid,
      };
      keptAsArtifact("thaw-breakdown.json", breakdown);
      t.diagnostic(JSON.stringify(breakdown));
      assert.equal(binds.length, SAMPLES, "the gateway logged a bind's thaw of each");
      await gatewayCall(await mainToken(other), "POST", "/release");
    });

    test("an idle session is saved live as it idles, its save in the store before any freeze", async (t) => {
      const said = await loggedNext(`the idle save of ${session}`, (line) => line.includes(`snapshotting ${SESSIONS}/${session} live, idle since `), 0, 180_000);
      t.diagnostic(said);
      const saved = await until(`${session}'s idle save in the store`, async () => {
        const snapshot = await snapshotOf(session);
        return snapshot?.live === undefined ? undefined : snapshot;
      }, 180_000);
      t.diagnostic(`saved live as ${saved.snapshot}, ${saved.bytes} bytes`);
      await kept(t, "the idle save");
    });

    test("a request racing the freeze, asked the moment the session's Lease says it is frozen, is answered at once, the session left running or thawed at once", async (t) => {
      const token = await mainToken(session);
      // Its Lease marked frozen as its freeze begins, a second before its pause: a bind asked then, as the gateway's front takes it.
      for (const deadline = Date.now() + FROZEN_WITHIN_MS; (await tierOf()) !== "T1"; await sleep(100)) assert.ok(Date.now() < deadline, `${session}'s freeze never began`);
      const asked = Date.now();
      const raced = await gatewayCall(token, "POST", "/bind");
      const answeredMs = Date.now() - asked;
      assert.equal(raced.status, 200, raced.said);
      assert.ok(answeredMs < 15_000, `the request racing the freeze was answered in ${answeredMs} ms`);
      await until(`${session} running after the race`, async () => ((await tierOf()) === "T0" ? true : undefined), 30_000);
      const [thawedAtOnce] = await logged((line) => line.includes(`thawed ${key}'s pod `) && line.includes("at once, as it was asked of while it was frozen"));
      t.diagnostic(`the bind racing the freeze answered ${answeredMs} ms after it was asked; ${thawedAtOnce ? thawedAtOnce.slice(Math.max(0, thawedAtOnce.indexOf("message="))) : "its freeze given up before its pause, or its bind thawed it"}`);
      await kept(t, "the request racing the freeze");
    });

    test("an idle session is frozen, its pod kept and its Lease saying T1; a bind thaws it, the same pod answering with its state", async (t) => {
      const pod = (await sessionPod(session)).metadata?.name ?? "";
      const froze = await loggedNext(`the freeze of ${session}`, frozeOf(pod), (await logged(frozeOf(pod))).length, FROZEN_WITHIN_MS);
      t.diagnostic(froze);
      assert.equal(await tierOf(), "T1");
      assert.equal((await boundPodOf(session))?.name, pod);
      // Thawed by a bind, as its next exec binds it through the gateway: the same pod, running again.
      const asked = Date.now();
      await kept(t, "the freeze, and the bind that thawed it");
      t.diagnostic(`thawed by its bind, and answered, ${Date.now() - asked} ms after it was asked`);
      assert.equal((await boundPodOf(session))?.name, pod);
      assert.equal(await tierOf(), "T0");
    });

    test("a session frozen on a node being drained, cordoned first, is thawed, saved and released into its snapshot", async (t) => {
      const pod = (await sessionPod(session)).metadata?.name ?? "";
      t.diagnostic(await loggedNext(`${session} frozen again`, frozeOf(pod), (await logged(frozeOf(pod))).length, FROZEN_WITHIN_MS));
      assert.equal(await tierOf(), "T1");
      const node = (await sessionPod(session)).spec?.nodeName ?? "";
      const since = Date.now();
      await kube.patch(ref("Node", node), { spec: { unschedulable: true } });
      try {
        t.diagnostic(await loggedNext(`the drain of ${session}`, (line) => line.includes(`releasing ${key}, frozen on ${node}, which is being drained`), 0, 120_000));
        await untilReleased(session, since, { savingMs: 300_000 });
        assert.ok(await snapshotOf(session), `${session} was drained into no snapshot`);
      } finally {
        await kube.patch(ref("Node", node), { spec: { unschedulable: false } });
      }
    });

    test("a message of the session's chat, delivered to the webhook intake as Telegram delivers it, promotes the session: restored ahead of any turn, its next bind joining it, which restores nothing again", async (t) => {
      assert.equal(await boundPodOf(session), null);
      // A command, which runs no turn: the session promoted for the chat's message alone.
      const promotedLine = (line: string) => line.includes(`promoted ${key}, of chat `);
      const seenBefore = (await logged(promotedLine)).length;
      await tg.calls();
      await tg.say("/service");
      const promoted = await loggedNext(`the promote of ${session}`, promotedLine, seenBefore, 180_000);
      t.diagnostic(promoted);
      const into = /, into ([a-z0-9-]+)/u.exec(promoted)?.[1];
      assert.ok(into, promoted);
      await until(`${session} bound by its promote`, async () => ((await boundPodOf(session))?.name === into ? true : undefined), 120_000);
      // Its next bind joins the promote's binding: the same pod, its sandbox restored whole once.
      const seen = await repl.read(session, sessionId);
      assert.match(seen.notice ?? "", CAME_BACK_WHOLE);
      assert.equal((await boundPodOf(session))?.name, into);
      await kept(t, "the drain, and the promote that restored it");
    });

    test("a session frozen whose pod is deleted while the gateway is down, none to thaw it and save it, ends within its grace, ended outright by its node's agent, never thawed to run its stop, and is restored from its save as it idled once the gateway is back", async (t) => {
      const pod = (await sessionPod(session)).metadata?.name ?? "";
      t.diagnostic(await loggedNext(`${session} frozen again`, frozeOf(pod), (await logged(frozeOf(pod))).length, FROZEN_WITHIN_MS));
      assert.equal(await tierOf(), "T1");
      const grace = (await kube.get<V1Pod>(ref("Pod", pod, SESSIONS)))?.spec?.terminationGracePeriodSeconds ?? 30;
      try {
        await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 0 } });
        await until("no gateway left", async () => ((await gateways()).length === 0 ? true : undefined), 300_000);
        // Deleted as a cut-over or an eviction deletes it, with no gateway to thaw it and save it first.
        const deleted = Date.now();
        await kube.remove(ref("Pod", pod, SESSIONS));
        await until(`${pod} gone`, async () => ((await kube.get(ref("Pod", pod, SESSIONS))) === null ? true : undefined), (grace + 60) * 1000);
        const endedMs = Date.now() - deleted;
        t.diagnostic(`${pod}, frozen, ended ${endedMs} ms after its deletion, its grace ${grace} s`);
        assert.ok(endedMs <= (grace + 30) * 1000, `${pod} ended ${endedMs} ms after its deletion, past its grace of ${grace} s`);
      } finally {
        await kube.patch(GATEWAY_DEPLOYMENT, { spec: { replicas: 1 } });
        await until("a gateway ready again", async () => ((await gateways()).some((each) => !each.metadata?.deletionTimestamp && ready(each)) ? true : undefined), 300_000);
      }
      // Its binding lost with its pod, released into its save as it idled, which its next bind restores, into a pod of its own,
      // running. (The gateway started again knows no chat's hint until its next turn: this comes after the promote's step.)
      await kept(t, "its frozen pod's deletion with the gateway down");
      assert.notEqual((await boundPodOf(session))?.name, pod);
      assert.notEqual(await tierOf(), "T1");
    });

    test("a frozen session whose pod kubelet evicts, its DisruptionTarget condition written and its sandbox stopped as kubelet does, ends within a minute, ended by its node's agent if its stop does not end it, and is restored from its save as it idled", async (t) => {
      const pod = (await sessionPod(session)).metadata?.name ?? "";
      t.diagnostic(await loggedNext(`${session} frozen again`, frozeOf(pod), (await logged(frozeOf(pod))).length, FROZEN_WITHIN_MS));
      assert.equal(await tierOf(), "T1");
      const node = (await sessionPod(session)).spec?.nodeName ?? "";
      const sandbox = (await onNode(node, `k3s crictl pods --namespace ${SESSIONS} --name '^${pod}$' --quiet`)).trim();
      assert.match(sandbox, /^[0-9a-f]+$/u, `no one sandbox of ${pod} on ${node}: ${sandbox}`);
      // As kubelet evicts a pod for its node's memory: its DisruptionTarget condition written first, then its sandbox stopped, with
      // no grace, as a hard eviction gives none; its pod, which runs once, never started again.
      const evicted = Date.now();
      await kube.patchPodStatus(SESSIONS, pod, { conditions: [{ type: "DisruptionTarget", status: "True", reason: "TerminationByKubelet", message: "The node was low on resource: memory.", lastTransitionTime: new Date(evicted).toISOString() }] });
      const stopped = await onNode(node, `began=$(date +%s%3N); timeout 120 k3s crictl stopp ${sandbox} 2>&1; echo "exit $? after $(( $(date +%s%3N) - began )) ms"`);
      t.diagnostic(`the stop of ${pod}'s sandbox, frozen, as kubelet asks it of containerd: ${stopped.trim().split("\n").join("; ")}`);
      const endedMs = await until(`${pod}'s sandbox ended`, async () => {
        const now = await kube.get<V1Pod>(ref("Pod", pod, SESSIONS));
        const statuses = now?.status?.containerStatuses ?? [];
        return now === null || (statuses.length > 0 && statuses.every(({ state }) => state?.terminated !== undefined)) ? Date.now() - evicted : undefined;
      }, 180_000);
      t.diagnostic(`${pod}, frozen, ended ${endedMs} ms after its eviction began`);
      assert.ok(endedMs <= 60_000, `${pod}, frozen, ended ${endedMs} ms after its eviction began, past a minute`);
      // Its binding lost with its pod, released into its save as it idled, which its next bind restores, into a pod of its own.
      await kept(t, "its frozen pod's eviction by kubelet");
      assert.notEqual((await boundPodOf(session))?.name, pod);
      assert.notEqual(await tierOf(), "T1");
    });

    test("a frozen session no bind thaws is held frozen past releaseAfter, as the tier policy holds it, its pod Ready and its binding kept throughout, never released early nor broken; then released once its hold, frozenHoldMax, is through, and comes back from its snapshot", async (t) => {
      const pod = (await sessionPod(session)).metadata?.name ?? "";
      const holdingLine = (line: string) => line.includes(`holding ${key} frozen: held `);
      const holdsBefore = (await logged(holdingLine)).length;
      t.diagnostic(await loggedNext(`${session} frozen once more`, frozeOf(pod), (await logged(frozeOf(pod))).length, FROZEN_WITHIN_MS));
      const frozenAt = Date.now();
      t.diagnostic(await loggedNext(`the hold of ${session}`, holdingLine, holdsBefore, 120_000));
      // Its last request, as its Lease's active stamp says it: its hold counts from it.
      const lastRequest = Number((await kube.get(ref("Lease", leaseName(key), SESSIONS)))?.metadata?.annotations?.[ACTIVE_ANNOTATION]);
      assert.ok(lastRequest > 0, "its Lease says no last request");
      const heldUntil = lastRequest + FROZEN_HOLD_MAX_SECONDS * 1000;
      // Until its hold is all but through, past releaseAfter: Ready, as kubelet's probe of the paused sandbox says it, its binding
      // held by the same pod, frozen, not being released.
      let looks = 0;
      for (; Date.now() < heldUntil - 10_000; await sleep(5_000)) {
        const [now, lease] = [await kube.get<V1Pod>(ref("Pod", pod, SESSIONS)), await kube.get<V1Lease>(ref("Lease", leaseName(key), SESSIONS))];
        assert.ok(ready(now), `${pod}, frozen ${Date.now() - frozenAt} ms, is not Ready`);
        assert.equal(now?.metadata?.deletionTimestamp, undefined, `${pod} was deleted ${Date.now() - lastRequest} ms after its last request, short of its hold`);
        assert.deepEqual([lease?.spec?.holderIdentity, lease?.metadata?.annotations?.[TIER_ANNOTATION], lease?.metadata?.annotations?.[RELEASING_ANNOTATION]], [pod, "T1", undefined]);
        looks += 1;
      }
      assert.ok(Date.now() - lastRequest > RELEASE_AFTER_SECONDS * 1000, "the hold looked at ran no longer than releaseAfter");
      t.diagnostic(`frozen, Ready and held, at each of ${looks} looks, until ${Math.round((Date.now() - lastRequest) / 1000)} s after its last request`);
      const released = await loggedNext(`the release of ${session} past its hold`, (line) => line.includes(`releasing ${key}, frozen past its hold: held `), 0, (FROZEN_HOLD_MAX_SECONDS + 120) * 1000);
      t.diagnostic(released);
      const held = Number(/frozen past its hold: held (\d+) s idle/u.exec(released)?.[1]);
      assert.equal(held, FROZEN_HOLD_MAX_SECONDS, `held ${held} s, not frozenHoldMax, as its break-even point is far past it`);
      await untilReleased(session, frozenAt, { savingMs: 300_000 });
      assert.ok(await snapshotOf(session), `${session} was released into no snapshot`);
      await kept(t, "the release past its hold");
    });

    // Last, as it turns freezing off: a session frozen as its installation stops freezing sessions, by alasio up as an operator
    // turns sessions.freeze off, is resumed by its node's agent as it starts again, or released whole, never left paused.
    test("a session frozen as sessions.freeze is turned off, by alasio up, is resumed by its node's agent as it starts again, freezing none, and its next turn keeps its state: no freeze record is left, and its Lease runs, or it is released whole", { timeout: 40 * 60_000 }, async (t) => {
      const pod = await sessionPod(session);
      const [name, node] = [pod.metadata?.name ?? "", pod.spec?.nodeName ?? ""];
      t.diagnostic(await loggedNext(`${session} frozen once more`, frozeOf(name), (await logged(frozeOf(name))).length, FROZEN_WITHIN_MS));
      assert.equal(await tierOf(), "T1");
      const records = async () => (await onNode(node, `ls ${frozenDir(NODE_AGENT_RUN_DIR)} 2>/dev/null || true`)).split("\n").filter((file) => file.endsWith(".json"));
      assert.ok((await records()).length > 0, "its node's agent holds no record of its freeze");
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      config.install.sessions = { ...config.install.sessions, freeze: false };
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
      // Its node's agent, started again freezing none, resumes what the one before froze, its record removed.
      await until("its node's agent to resume what the one before froze", async () => ((await records()).length === 0 ? true : undefined), 300_000);
      await kept(t, "freezing turned off");
      const now = await boundPodOf(session);
      const tier = await tierOf();
      t.diagnostic(now?.name === name ? `resumed in place, its pod ${name}, its Lease ${tier}` : `released whole and restored, its pod now ${now?.name ?? "none"}, its Lease ${tier ?? "none"}`);
      assert.ok(tier === "T0" || tier === null, `its Lease says ${tier}`);
      assert.deepEqual(await records(), []);
    });
  });
}

/** The dm device of alasio's swap, dm-N, as sysfs names it; null where it is not mapped. */
const alasioSwapDevice = async (): Promise<string | null> => (await onNode("", "for d in /sys/block/dm-*; do [ \"$(cat $d/dm/name 2>/dev/null)\" = alasio-swap ] && basename $d; done; true")).trim() || null;
/** How much the machine's swap holds, in bytes. */
const swapHeld = async (): Promise<number> => {
  const said = await onNode("", "cat /proc/meminfo");
  const of = (key: string) => Number(new RegExp(`^${key}:\\s+(\\d+) kB$`, "mu").exec(said)?.[1] ?? 0) * 1024;
  return of("SwapTotal") - of("SwapFree");
};
/** The swaps the machine has on, by their paths. */
const swapsOn = async (): Promise<string[]> => (await onNode("", "tail -n +2 /proc/swaps | awk '{ print $1 }'")).trim().split("\n").filter(Boolean);
/** Sets the installation's sessions as `reclaim` says, freezing them, and applies it. */
const reclaiming = async (reclaim: boolean): Promise<void> => {
  const { configFile } = paths();
  const config = JSON.parse(readFileSync(configFile, "utf8"));
  config.install.sessions = { ...config.install.sessions, freeze: true, reclaim };
  writeFileSync(configFile, JSON.stringify(config));
  await alasioOk("up", "--timeout", "20m");
};

if (inShard("tiers")) {
  // On the host target alone, whose node is the machine, as alasio's swap is set up there as root (cli/src/cluster/swap.ts).
  describe("frozen sessions' memory moved to alasio's swap, encrypted", { skip: TARGET !== "host" && "alasio's swap is the host target's alone" }, () => {
    /** The swaps the runner had on, turned off as alasio's swap refuses another, and on again after. */
    let others: string[] = [];
    /** The session reclaimed, its REPL's id and what it holds. */
    let session = "";
    let filled: ReplFilled | null = null;
    /** What the machine says of alasio's swap: what /proc/swaps lists, the mapping's major:minor, and whether zswap is on. */
    const swapState = async () => {
      const said = await onNode("", [
        "echo swaps; tail -n +2 /proc/swaps | awk '{ print $1 }'",
        "echo mapped; dmsetup info -c --noheadings -o major,minor,name alasio-swap 2>/dev/null || true",
        "echo zswap; cat /sys/module/zswap/parameters/enabled",
      ].join("; "));
      return said;
    };
    /** Each cgroup under kubepods.slice that holds anything on the swap, by its path, and how much. */
    const swapped = async () =>
      (await onNode("", "find /sys/fs/cgroup/kubepods.slice -name memory.swap.current | while read -r f; do s=$(cat $f); [ \"${s:-0}\" = 0 ] || echo \"$(dirname $f) $s\"; done; true"))
        .trim().split("\n").filter(Boolean);

    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      console.error(`# the runner's kernel, systemd and disk: ${(await onNode("", "uname -r; systemctl --version | head -n 1; df -h /var/lib | tail -n 1")).trim().replaceAll("\n", "; ")}`);
      // The runner's own swap, zram's, off: alasio's swap refuses another, which would write in the clear.
      others = await swapsOn();
      if (others.length > 0) await onNode("", `swapoff ${others.join(" ")}`);
    });

    after(async () => {
      telegram?.close();
      if (others.length > 0) await onNode("", `swapon ${others.join(" ")} || true`);
    });

    test("alasio up with reclaims on turns alasio's swap on: the only swap on, encrypted under a key dmsetup's table does not show, over a loop of direct I/O, zswap off; the host's slices off swap, kept so through a daemon-reload; hibernation off; and up again changes and restarts nothing", { timeout: 40 * 60_000 }, async (t) => {
      await reclaiming(true);
      const state = await swapState();
      t.diagnostic(state.replaceAll("\n", "; "));
      assert.equal((await onNode("", "systemctl is-active alasio-swap")).trim(), "active");
      const swaps = state.split("\n").slice(1, state.split("\n").indexOf("mapped"));
      assert.equal(swaps.length, 1, state);
      const dm = await alasioSwapDevice();
      assert.ok(dm, "alasio-swap is not mapped");
      assert.equal((await onNode("", `stat -L -c '%t:%T' ${swaps[0]}`)).trim(), (await onNode("", `printf '%x:%x' $(cat /sys/block/${dm}/dev | tr ':' ' ')`)).trim());
      assert.ok(state.includes("alasio-swap"), state);
      assert.match(state, /\nzswap\nN\n?$/u);
      const loops = (await onNode("", `ls /sys/block/${dm}/slaves`)).trim().split("\n");
      for (const loop of loops) assert.equal((await onNode("", `cat /sys/block/${loop}/loop/dio`)).trim(), "1", loop);
      // The key in the kernel's table alone: dmsetup without --showkeys shows it as zeros, 512 bits of them.
      const table = (await onNode("", "dmsetup table alasio-swap")).trim();
      assert.match(table, /^0 \d+ crypt aes-xts-plain64 0{128} 0 \d+:\d+ 0$/u, table);
      // And the key itself is no such zeros, read on the machine alone, never printed.
      assert.equal((await onNode("", "dmsetup table --showkeys alasio-swap | awk '{ print $5 }' | grep -Eq '^[0-9a-f]{128}$' && ! dmsetup table --showkeys alasio-swap | awk '{ print $5 }' | grep -q '^0*$' && echo keyed || echo unkeyed")).trim(), "keyed");
      const controls = async () =>
        (await onNode("", "for c in system.slice/memory.swap.max user.slice/memory.swap.max init.scope/memory.swap.max; do echo \"$c $(cat /sys/fs/cgroup/$c 2>/dev/null || echo -)\"; done")).trim().split("\n");
      for (const line of await controls()) assert.match(line, / (0|-)$/u, line);
      for (const line of (await onNode("", "systemctl daemon-reload && sleep 1; echo; for c in system.slice/memory.swap.max user.slice/memory.swap.max; do echo \"$c $(cat /sys/fs/cgroup/$c)\"; done")).trim().split("\n")) {
        assert.match(line, / 0$/u, line);
      }
      assert.equal((await onNode("", "systemctl is-enabled hibernate.target || true")).trim(), "masked");
      // Up again: nothing changed, the service not restarted.
      const since = (await onNode("", "systemctl show --property=ActiveEnterTimestampMonotonic --value alasio-swap")).trim();
      await alasioOk("up", "--timeout", "20m");
      assert.equal((await onNode("", "systemctl show --property=ActiveEnterTimestampMonotonic --value alasio-swap")).trim(), since);
    });

    test("a frozen session's sandbox reclaimed by its node's agent moves its memory but what it used last to alasio's swap, whether it compresses or not: what the device's file holds of it is encrypted, no other pod of alasio's holds memory there, under memory pressure past what the host holds free; runsc cannot dump a core of it; its next turn reads it back whole, its cgroups closed to swap again", { timeout: 40 * 60_000 }, async (t) => {
      session = await newSession("none");
      // Random pages, which do not compress; and a text to look for on the disk, used before the rest was used again, and
      // more of it than a reclaim keeps in memory (RECLAIM_KEEP_BYTES), so that some moves whichever pages the kernel picks.
      const MARKER = `parked-${randomUUID()}`;
      filled = await repl.fill(session, 256);
      await repl.run(session, filled.sessionId, `globalThis.marked = Buffer.alloc(${RECLAIM_KEEP_BYTES + 64 * 1024 ** 2}, ${JSON.stringify(`${MARKER}\n`)}); 1`);
      await repl.sum(session, filled.sessionId);
      const key = sessionKey(session);
      const pod = await sessionPod(session);
      const [name, node, uid] = [pod.metadata?.name ?? "", pod.spec?.nodeName ?? "", (pod.metadata?.uid ?? "").replaceAll("-", "_")];
      // runsc's processes of the sandbox, which hold its memory: no core of theirs can be written, their limit 0 or their root read-only.
      for (const line of (await onNode("", "for p in $(pgrep -f runsc-sandbox); do echo \"$(awk '/Max core file size/ { print $5 }' /proc/$p/limits) $(findmnt -N $p -no OPTIONS / 2>/dev/null | cut -d, -f1)\"; done")).trim().split("\n").filter(Boolean)) {
        t.diagnostic(`a runsc-sandbox's core limit and root: ${line}`);
        assert.match(line, /^(0 \S+|\S+ ro)$/u, `a runsc-sandbox could dump a core into its root: ${line}`);
      }
      // Frozen as its node's agent records it: the gateway marks the Lease T1 before it asks the agent to pause the sandbox.
      const recordState = async () => {
        const said = (await onNode("", `cat ${frozenDir(NODE_AGENT_RUN_DIR)}/${SESSIONS}_${name}.json 2>/dev/null || true`)).trim();
        return said === "" ? null : (JSON.parse(said) as { state?: string }).state ?? null;
      };
      await until(
        `${key} frozen`,
        async () => ((await kube.get(ref("Lease", leaseName(key), SESSIONS)))?.metadata?.annotations?.[TIER_ANNOTATION] === "T1" && (await recordState()) === "frozen" ? true : undefined),
        (RELEASE_AFTER_SECONDS + 300) * 1000,
      );
      const agent = (await nodeAgents()).get(node);
      assert.ok(agent, `no node agent runs on ${node}`);
      const reclaimed = await kube.execOk(NAMESPACE, agent, ["sh", "-c", `curl -sS -w '\\n%{http_code}' -X POST -H "authorization: Bearer $${NODE_AGENT_TOKEN_VARIABLE}" -H 'content-type: application/json' --data '${JSON.stringify({ namespace: SESSIONS, pod: name })}' http://127.0.0.1:${NODE_AGENT_PORT}/reclaim`], { container: "node-agent" });
      const [said = "", status = ""] = reclaimed.trimEnd().split("\n");
      t.diagnostic(`its agent said ${said}`);
      for (const line of (await kube.logs(NAMESPACE, agent, "node-agent")).split("\n").filter((each) => each.includes(`reclaimed ${SESSIONS}/${name}`))) t.diagnostic(line);
      assert.equal(status, "200", said);
      const outcome = JSON.parse(said) as { outcome: string; movedBytes: number };
      assert.equal(outcome.outcome, "reclaimed", said);
      assert.ok(outcome.movedBytes > 256 * 1024 ** 2, said);
      const slice = (await onNode("", `ls -d /sys/fs/cgroup/kubepods.slice/*/kubepods-*-pod${uid}.slice /sys/fs/cgroup/kubepods.slice/kubepods-pod${uid}.slice 2>/dev/null || true`)).trim().split("\n")[0] ?? "";
      const held = Number((await onNode("", `cat ${slice}/memory.current`)).trim());
      t.diagnostic(`its slice holds ${held} bytes in memory after`);
      assert.ok(held < RECLAIM_KEEP_BYTES + 32 * 1024 ** 2, `${held} bytes`);
      // The text is there through the mapping, which decrypts it, and nowhere in the file under it.
      // What was never written, zeros, as lines, as grep holds a line whole; its failure, unlike its finding nothing, failing the test.
      const marks = async (path: string) => Number((await onNode("", `dd if=${path} bs=1M iflag=direct status=none | tr '\\000' '\\012' | LC_ALL=C grep -a -c ${MARKER} || [ $? -eq 1 ]`)).trim());
      assert.ok((await marks("/dev/mapper/alasio-swap")) > 0, "the session's text is not on the swap, so its absence from the file proves nothing");
      assert.equal(await marks("/var/lib/alasio/swap"), 0);
      // No other pod of alasio's holds a page on the swap, as its node's agent keeps each off it. Pods outside alasio's
      // namespaces are none of its (k3s's own here, and these tests' stand-ins).
      const POD_UID = /-pod([0-9a-f]{8}_[0-9a-f_]{27})\.slice/u;
      const only = async () => {
        const ours = new Set(
          (await onNode("", "ls /var/log/pods")).split("\n")
            .map((name) => name.trim().split("_"))
            .filter(([namespace = ""]) => alasios([NAMESPACE, SESSIONS, HOST_NAMESPACE], namespace))
            .map(([, , podUid = ""]) => podUid.replaceAll("-", "_")),
        );
        assert.ok(ours.has(uid), `no log directory names the pod ${uid}`);
        const lines = await swapped();
        const others = lines.filter((line) => {
          const of = POD_UID.exec(line)?.[1];
          return of !== undefined && of !== uid && ours.has(of);
        });
        assert.deepEqual(others, [], `pods of alasio's other than ${slice} hold memory on the swap: ${lines.join("; ")}`);
      };
      await only();
      // Pressure: the host's own memory taken down to 512 MiB above kubelet's soft eviction threshold, held 15 s, off swap.
      const available = Number(/^MemAvailable:\s+(\d+) kB$/mu.exec(await onNode("", "cat /proc/meminfo"))?.[1] ?? 0) * 1024;
      const take = Math.max(0, available - (1536 + 512) * 1024 ** 2);
      t.diagnostic(`taking ${take} bytes of the host's ${available} available, for 15 s`);
      await onNode("", `systemd-run --scope --quiet -p MemorySwapMax=0 python3 -c "
b = bytearray(${take})
for i in range(0, len(b), 4096): b[i] = 1
import time; time.sleep(15)
"`);
      await only();
      // Its next turn: thawed, its pages back as it reads them, whole; its cgroups closed to swap again.
      const summed = await repl.sum(session, filled.sessionId);
      assert.equal(summed.sha256, filled.sha256);
      const swapMax = (await onNode("", `cat ${slice}/memory.swap.max 2>/dev/null || echo gone`)).trim();
      t.diagnostic(`its pod's slice after its next turn: swap.max ${swapMax}`);
      assert.ok(swapMax === "0" || swapMax === "gone", swapMax);
      // Its own record alone, as another session of the shard's may be frozen meanwhile.
      assert.equal(await recordState(), null);
    });

    test("alasio up with reclaims off removes alasio's swap whole, its pages back first: nothing on in /proc/swaps, no mapping, loop, file, service or drop-in, zswap off, hibernation as it was; and the session goes on", { timeout: 40 * 60_000 }, async () => {
      await reclaiming(false);
      assert.equal((await onNode("", "tail -n +2 /proc/swaps")).trim(), "");
      assert.equal(await alasioSwapDevice(), null);
      assert.equal((await onNode("", "losetup -j /var/lib/alasio/swap 2>/dev/null; ls /var/lib/alasio/swap /etc/systemd/system/alasio-swap.service /usr/local/libexec/alasio-swap /etc/systemd/system/system.slice.d/alasio-swap.conf /etc/systemd/sleep.conf.d/alasio-swap.conf /etc/modules-load.d/alasio-swap.conf 2>/dev/null; true")).trim(), "");
      assert.equal((await onNode("", "cat /sys/module/zswap/parameters/enabled")).trim(), "N");
      assert.notEqual((await onNode("", "systemctl is-enabled hibernate.target || true")).trim(), "masked");
      if (filled) assert.equal((await repl.sum(session, filled.sessionId)).sha256, filled.sha256);
    });
  });
}

// In the sessions shard, as the tiers shard's host turns alasio's own swap on and off, which this would meet.
if (inShard("sessions")) {
  describe("sessions kept off swap, on a node that has swap", { skip: TARGET !== "host" && "the host target's node is the machine itself, its systemd and its swap" }, () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
    });

    after(() => {
      telegram?.close();
    });

    test("a session's pod slice and sandbox scope are held off swap through systemd, through a daemon-reload, under memory pressure on a node whose own processes swap, and leave no setting behind once the pod is gone", { timeout: 30 * 60_000 }, async (t) => {
      // zram's swap, as the hosted runner has it; made where it has none, and removed after.
      let made: string | null = null;
      if ((await onNode("", "swapon --show=NAME --noheadings")).trim() === "") {
        made = (await onNode("", "modprobe zram && zramctl --find --size 1G")).trim();
        await onNode("", `mkswap ${made} >/dev/null && swapon ${made}`);
      }
      try {
        t.diagnostic(`the node's swap: ${(await onNode("", "swapon --show --noheadings")).trim().replaceAll("\n", "; ")}`);
        const session = await newSession("none");
        const { sessionId } = await repl.set(session, "kept off swap");
        const pod = await sessionPod(session);
        const uid = (pod.metadata?.uid ?? "").replaceAll("-", "_");
        const slice = (await onNode("", `ls -d /sys/fs/cgroup/kubepods.slice/kubepods-pod${uid}.slice /sys/fs/cgroup/kubepods.slice/*/kubepods-*-pod${uid}.slice 2>/dev/null || true`)).trim().split("\n")[0] ?? "";
        assert.notEqual(slice, "", `the pod ${pod.metadata?.name} has no slice`);
        const cgroups = [slice, ...(await onNode("", `ls -d ${slice}/*.scope`)).trim().split("\n").filter(Boolean)];
        const unit = (cgroup: string) => cgroup.slice(cgroup.lastIndexOf("/") + 1);
        /** Each cgroup's unit, its memory.swap.max and its memory.zswap.writeback, or - where the kernel has none. */
        const values = async () =>
          (await onNode("", cgroups.map((cgroup) => `echo "${unit(cgroup)} $(cat ${cgroup}/memory.swap.max) $(cat ${cgroup}/memory.zswap.writeback 2>/dev/null || echo -)"`).join("; "))).trim().split("\n");
        const off = (said: readonly string[]) => said.every((line) => / 0 (?:0|-)$/u.test(line));
        // The agent's, within a sweep of the pod's making.
        await until(`the cgroups of ${pod.metadata?.name} off swap`, async () => (off(await values()) ? true : undefined), 60_000);
        // Through a daemon-reload, which writes each unit's cgroup anew from what systemd keeps of it: read at once, before any sweep.
        const reloaded = (await onNode("", `systemctl daemon-reload && ${cgroups.map((cgroup) => `echo "${unit(cgroup)} $(cat ${cgroup}/memory.swap.max) $(cat ${cgroup}/memory.zswap.writeback 2>/dev/null || echo -)"`).join("; ")}`)).trim().split("\n");
        assert.ok(off(reloaded), reloaded.join("\n"));
        assert.equal((await onNode("", `systemctl show --property=MemorySwapMax --value ${unit(slice)}`)).trim(), "0");

        // Pressure: 256 MiB filled, then the slice held below its anonymous and shared memory, which only swap could take.
        await repl.fill(session, 256);
        const stat = await onNode("", `cat ${slice}/memory.stat`);
        const anonymous = ["anon", "shmem"].reduce((sum, key) => sum + Number(new RegExp(`^${key} ([0-9]+)$`, "mu").exec(stat)?.[1] ?? 0), 0);
        const high = Math.max(anonymous - 128 * 1024 ** 2, 64 * 1024 ** 2);
        await onNode("", `systemctl set-property --runtime ${unit(slice)} MemoryHigh=${high}`);
        try {
          // Beside it, a scope of the node's own, let swap, held to 32 MiB and given 128 MiB: what it swapped.
          const swapped = Number((await onNode("", `systemd-run --scope --quiet -p MemoryHigh=32M -p MemorySwapMax=infinity python3 -c "
b = bytearray(128 << 20)
for i in range(0, len(b), 4096): b[i] = 1
import time; time.sleep(2)
cg = open('/proc/self/cgroup').read().strip().split('::')[1]
print(open('/sys/fs/cgroup' + cg + '/memory.swap.current').read().strip())
"`)).trim());
          assert.ok(swapped > 0, "the node swapped nothing of a scope let swap and held below what it holds, so the session's held off swap proves nothing");
          await new Promise((resolve) => setTimeout(resolve, 10_000));
          const held = await onNode("", `cat ${slice}/memory.swap.current; grep -E '^(zswap|zswapped) ' ${slice}/memory.stat`);
          t.diagnostic(`the scope let swap swapped ${swapped} bytes; the session's slice, held to ${high} bytes: ${held.trim().replaceAll("\n", ", ")}`);
          const [current, ...zswap] = held.trim().split("\n");
          assert.equal(current, "0", held);
          assert.ok(zswap.every((line) => line.endsWith(" 0")), held);
        } finally {
          await onNode("", `systemctl set-property --runtime ${unit(slice)} MemoryHigh=infinity`);
        }
        const seen = await repl.read(session, sessionId);
        assert.equal(seen.live, "kept off swap");

        // Its settings systemd's, a transient unit's, which go with it: none left once its pod is gone.
        const kept = async () => (await onNode("", `ls -d ${cgroups.flatMap((cgroup) => ["transient", "system.control"].map((dir) => `/run/systemd/${dir}/${unit(cgroup)}.d`)).join(" ")} 2>/dev/null || true`)).trim();
        t.diagnostic(`while its pod runs, systemd keeps its settings in ${(await kept()).replaceAll("\n", ", ")}`);
        await kube.remove(ref("Pod", pod.metadata?.name ?? "", SESSIONS));
        await until(`the slice of ${pod.metadata?.name} gone`, async () => ((await onNode("", `[ -d ${slice} ] && echo there || true`)).trim() === "" ? true : undefined), 300_000);
        assert.equal(await kept(), "");
      } finally {
        if (made !== null) await onNode("", `swapoff ${made} && zramctl --reset ${made}`);
      }
    });
  });
}

if (inShard("hold")) {
  describe("a session held frozen for an hour, as long as frozenHoldMax holds one by default", () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
    });

    test("a session frozen for an hour stays Ready, its readiness probe never failing, and a request then thaws it within the thaw's budget, its REPL and its workspace's file kept", { timeout: (HOLD_FROZEN_SECONDS + 1_800) * 1000 }, async (t) => {
      const session = await newSession("none");
      const key = sessionKey(session);
      const pod = await sessionPod(session);
      assert.ok(pod.spec?.runtimeClassName?.startsWith("gvisor"), `its pod runs under ${pod.spec?.runtimeClassName ?? "runc"}, of whose sandboxes the node agent freezes none`);
      const [name, node, address] = [pod.metadata?.name ?? "", pod.spec?.nodeName ?? "", pod.status?.podIP ?? ""];
      const value = `held frozen by ${session} for an hour`;
      const { sessionId } = await repl.set(session, value);
      const FILE = "/workspace/hold/kept";
      const digest = await inSession(session, writeRandom(FILE));
      // What a request through the gateway takes of a running session, its pod bound: the median of five, against which its
      // thaw's is measured.
      const running: number[] = [];
      for (let asked = 0; asked < 5; asked += 1) {
        const answered = await gatewayCall(await mainToken(session), "GET", "/status");
        assert.equal(answered.status, 200, answered.said);
        running.push(answered.ms);
      }
      const runningMs = median(running);
      const readyBefore = readyCondition(await kube.get<V1Pod>(ref("Pod", name, SESSIONS)));
      assert.equal(readyBefore?.status, "True", `${name} is not Ready before its freeze`);
      const readySince = String(readyBefore.lastTransitionTime);
      const netns = await networkNamespaceOf(node, name);
      // Frozen as the gateway freezes an idle session: its Lease saying so, which the gateway's watch hears, then its pause by its
      // node's agent. The gateway's tier policy holds it at least releaseAfter, a day in this shard, so only the test thaws it.
      const lease = ref("Lease", leaseName(key), SESSIONS);
      await kube.patch(lease, { metadata: { annotations: { [TIER_ANNOTATION]: "T1", [FROZEN_BY_ANNOTATION]: `e2e:${Date.now()}` } } });
      await until(`the gateway's watch to hear ${session} is frozen`, async () => ((await gatewayCall(await mainToken(session), "GET", "/status", undefined, { bind: false })).status === 409 ? true : undefined), 60_000);
      assert.equal((await agentPost(node, "/freeze", { namespace: SESSIONS, pod: name })).status, 204);
      const frozenAt = Date.now();
      // Every LOOK_MS, for the hour: its Ready condition, as kubelet's probe says it, and kubelet's events of its probe's failures,
      // which a node keeps an hour; at each of MARKS_MINUTES, what listens in its pod's network namespace, as the host sees it,
      // and the host's connections to its pod, by their state.
      const LOOK_MS = 20_000;
      const MARKS_MINUTES = [5, 15, 30, 60];
      const notReady: string[] = [];
      const failures = new Map<string, { readonly count: number; readonly message: string }>();
      const marks: { readonly minute: number; readonly listening: string; readonly connections: string }[] = [];
      const look = async () => {
        const now = await kube.get<V1Pod>(ref("Pod", name, SESSIONS));
        const ready = readyCondition(now);
        const minute = Math.round((Date.now() - frozenAt) / 60_000);
        if (now?.metadata?.deletionTimestamp !== undefined || ready?.status !== "True" || String(ready.lastTransitionTime) !== readySince) {
          notReady.push(`at ${minute} min: Ready ${ready?.status ?? "unsaid"} since ${String(ready?.lastTransitionTime ?? "never")}${now?.metadata?.deletionTimestamp ? ", deleted" : ""}`);
        }
        for (const event of await kube.list<CoreV1Event>("Event", { namespace: SESSIONS, fieldSelector: `involvedObject.name=${name}` })) {
          if (event.reason !== "Unhealthy") continue;
          failures.set(event.metadata?.uid ?? event.metadata?.name ?? "", { count: event.count ?? 1, message: event.message ?? "" });
        }
      };
      const mark = async (minute: number) => {
        const said = await onNode(node, [
          `nsenter --net=${netns} ss -Hltn 2>&1 || true`,
          "echo ---",
          `ss -Htan dst ${address} 2>&1 | awk '{ print $1 }' | sort | uniq -c || true`,
        ].join("; ")).catch((error: unknown) => `unread: ${error instanceof Error ? error.message : String(error)}\n---\n`);
        const [listening = "", connections = ""] = said.split("---\n");
        marks.push({ minute, listening: listening.trim() || "none seen", connections: connections.trim() || "none" });
        t.diagnostic(`frozen ${minute} min: listening in its network namespace: ${listening.trim().replaceAll("\n", "; ") || "none seen"}; the host's connections to it: ${connections.trim().replaceAll("\n", "; ") || "none"}`);
      };
      await mark(0);
      for (const minute of MARKS_MINUTES) {
        for (const at = frozenAt + minute * 60_000; Date.now() < at; await sleep(Math.min(LOOK_MS, Math.max(0, at - Date.now())))) await look();
        await look();
        await mark(minute);
      }
      const held = await kube.get<V1Lease>(lease);
      assert.deepEqual([held?.spec?.holderIdentity, held?.metadata?.annotations?.[TIER_ANNOTATION]], [name, "T1"], `${session} was not held frozen by ${name} for the hour`);
      // Thawed by a request through the gateway, as a turn's first exec thaws it: what it took past a running session's.
      const frozenMs = Date.now() - frozenAt;
      const thawed = await gatewayCall(await mainToken(session), "GET", "/status");
      const addedMs = thawed.ms - runningMs;
      t.diagnostic(`thawed by a request after ${Math.round(frozenMs / 1000)} s frozen: answered ${thawed.status} in ${thawed.ms} ms, ${addedMs} ms past a running session's ${runningMs} ms (${running.join(", ")})`);
      await mark(Math.round((Date.now() - frozenAt) / 60_000));
      await look();
      // Where the thaw's time went, as its node's agent logged it: its resumes, and the rest.
      const agentPod = (await nodeAgents()).get(node) ?? "";
      const agentThaw = (await kube.logs(NAMESPACE, agentPod, "node-agent")).split("\n").filter((line) => line.includes(`thawed ${SESSIONS}/${name}, frozen `)).at(-1);
      const agentSaid = agentThaw?.slice(Math.max(0, agentThaw.indexOf("thawed "))) ?? "none logged";
      t.diagnostic(`its node's agent: ${agentSaid}`);
      const gatewayThaw = (await gatewayLogs()).filter((line) => line.includes(`thawed ${key}'s pod ${name} for a bind in `)).at(-1);
      const gatewaySaid = gatewayThaw?.slice(Math.max(0, gatewayThaw.indexOf("thawed "))) ?? "none logged";
      t.diagnostic(`the gateway: ${gatewaySaid}`);
      const seen = await repl.read(session, sessionId);
      const read = await inSession(session, digestOf(FILE));
      // Then THAW_SAMPLES short freezes, each thawed by a request seconds in, as the hour's was: the spread of what a thaw adds.
      const THAW_SAMPLES = 20;
      const sampled: number[] = [];
      for (let n = 0; n < THAW_SAMPLES; n += 1) {
        await kube.patch(lease, { metadata: { annotations: { [TIER_ANNOTATION]: "T1", [FROZEN_BY_ANNOTATION]: `e2e:${Date.now()}` } } });
        await until(`the gateway's watch to hear ${session} is frozen again`, async () => ((await gatewayCall(await mainToken(session), "GET", "/status", undefined, { bind: false })).status === 409 ? true : undefined), 60_000);
        assert.equal((await agentPost(node, "/freeze", { namespace: SESSIONS, pod: name })).status, 204);
        await sleep(3_000);
        const answered = await gatewayCall(await mainToken(session), "GET", "/status");
        assert.equal(answered.status, 200, answered.said);
        sampled.push(answered.ms - runningMs);
      }
      const [sampledP50, sampledP99] = [percentileOf(sampled, 0.5), percentileOf(sampled, 0.99)];
      t.diagnostic(`${THAW_SAMPLES} short freezes' thaws added p50 ${sampledP50} ms, p99 ${sampledP99} ms: ${sampled.join(", ")}`);
      // Where each one's time went, as the gateway logged its bind's steps.
      const sampledSteps = (await gatewayLogs()).filter((line) => line.includes(`thawed ${key}'s pod ${name} for a bind in `)).slice(-THAW_SAMPLES)
        .map((line) => line.slice(line.indexOf(" for a bind in ") + " for a bind in ".length));
      t.diagnostic(`their binds: ${sampledSteps.join("; ")}`);
      const failed = [...failures.values()];
      const measured = {
        frozenSeconds: Math.round(frozenMs / 1000),
        notReady,
        readinessFailures: failed.reduce((sum, { count }) => sum + count, 0),
        readinessFailureMessages: [...new Set(failed.map(({ message }) => message))],
        marks,
        runningMs: running,
        thawedMs: thawed.ms,
        addedMs,
        agentThaw: agentSaid,
        gatewayThaw: gatewaySaid,
        addedBudgetMs: THAW_ADDED_BUDGET_MS,
        sampledAddedMs: sampled,
        sampledAddedP50Ms: sampledP50,
        sampledAddedP99Ms: sampledP99,
        sampledBinds: sampledSteps,
        replKept: seen.live === value,
        fileKept: read === digest,
      };
      keptAsArtifact("hold.json", measured);
      t.diagnostic(JSON.stringify(measured));
      assert.ok(frozenMs >= HOLD_FROZEN_SECONDS * 1000, `frozen ${frozenMs} ms, short of the hour`);
      assert.deepEqual(notReady, [], `${name}, frozen, was not Ready throughout`);
      assert.equal(measured.readinessFailures, 0, `kubelet's readiness probe of ${name}, frozen, failed: ${measured.readinessFailureMessages.join("; ")}`);
      assert.equal(thawed.status, 200, thawed.said);
      assert.ok(addedMs <= THAW_ADDED_BUDGET_MS, `the request that thawed ${name} took ${addedMs} ms past a running session's, over the thaw's budget of ${THAW_ADDED_BUDGET_MS} ms`);
      assert.equal(seen.live, value, `after the hour frozen, the session's REPL holds ${JSON.stringify(seen.live)}`);
      assert.equal(read, digest, "after the hour frozen, the session's workspace file is not as it was written");
      assert.ok(sampledP99 <= THAW_ADDED_BUDGET_MS, `the short freezes' thaws added ${sampledP99} ms at p99, over the thaw's budget of ${THAW_ADDED_BUDGET_MS} ms`);
      assert.equal((await boundPodOf(session))?.name, name);
    });
  });
}

if (inShard("soak")) {
  describe("conversations soaked for hours, their turns coming as the sample's gaps come, compressed, on an installation that freezes and promotes sessions, and reclaims those frozen long", () => {
    /** Whether the installation reclaims frozen sessions: on the host target. */
    let reclaimsOn = false;

    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      if (TARGET !== "host") return;
      // The runner's own swap off, as alasio's refuses another; the runner ends with the job.
      const others = await swapsOn();
      if (others.length > 0) await onNode("", `swapoff ${others.join(" ")}`);
      await reclaiming(true);
      reclaimsOn = true;
    });

    after(() => {
      telegram?.close();
    });

    test("conversations whose turns come as the sample's idle gaps do, six times as fast, for the soak's hours, lose no session's state, each turn answered; what alasio did of them kept, anonymous, as the job's artifact", { timeout: (SOAK_SECONDS + 3_600) * 1000 }, async (t) => {
      const base = telegram?.base ?? "";
      /** How many times faster than the sample's the gaps come. */
      const COMPRESSION = 6;
      /** How often the cluster is looked at, and the gateway's log read. */
      const SAMPLE_MS = 60_000;
      const LOGS_MS = 5 * 60_000;
      const FILE = "/workspace/soak/kept";

      /** A chat of the user `user`'s own, driven as the operator drives theirs: what alasio sends it alone. */
      const chatOf = (user: number) => {
        let seen = 0;
        const own = (call: RecordedCall) => String(call.payload.chat_id) === String(user);
        const say = (text: string) => throughForward("POST", `${base}/control/message`, { text, chatId: user, userId: user });
        const waitFor = async (predicate: (call: RecordedCall) => boolean, timeoutMs = 300_000): Promise<RecordedCall> => {
          for (const deadline = Date.now() + timeoutMs; Date.now() < deadline; await sleep(1_000)) {
            const listed = (await throughForward("GET", `${base}/control/calls?since=${seen}`)) as CallsListing;
            seen = listed.total;
            const hit = listed.calls.filter(own).find(predicate);
            if (hit) return hit;
          }
          throw new Error(`alasio sent the chat of ${user} nothing that matched within ${timeoutMs / 1000} s`);
        };
        const choose = async (label: RegExp) => {
          const call = await waitFor((candidate) => tg.buttons(candidate).some((button) => label.test(button.text)));
          const button = tg.buttons(call).find((candidate) => label.test(candidate.text));
          const messageId = (call.result as { readonly message_id?: number } | undefined)?.message_id;
          await throughForward("POST", `${base}/control/callback`, { data: button && "callback_data" in button ? button.callback_data : undefined, chatId: user, userId: user, ...(messageId === undefined ? {} : { messageId }) });
        };
        return { say, waitFor, choose, mark: async () => void (seen = ((await throughForward("GET", `${base}/control/calls?since=${seen}`)) as CallsListing).total) };
      };

      /** A random number generator of `seed`'s, so a run's gaps are the run before's (mulberry32). */
      const randomOf = (seed: number) => () => {
        seed = (seed + 0x6d2b79f5) | 0;
        let mixed = Math.imul(seed ^ (seed >>> 15), seed | 1);
        mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
        return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
      };
      /** A gap as the sample's come, its bin drawn as their counts weigh it and its length evenly within it, compressed. */
      const gapOf = (random: () => number): number => {
        const total = SAMPLE_IDLE_GAPS.reduce((sum, count) => sum + count, 0);
        let drawn = random() * total;
        let bin = 0;
        for (; bin < SAMPLE_IDLE_GAPS.length - 1 && drawn >= (SAMPLE_IDLE_GAPS[bin] ?? 0); bin += 1) drawn -= SAMPLE_IDLE_GAPS[bin] ?? 0;
        const lower = bin === 0 ? 0 : (GAP_BINS_MS[bin - 1] ?? 0);
        const upper = GAP_BINS_MS[bin] ?? 2 * lower;
        return Math.round((lower + random() * (upper - lower)) / COMPRESSION);
      };

      /** Each conversation: its chat, its session, what its REPL holds and the digest of its workspace's file. */
      const conversations: { readonly index: number; readonly chat: ReturnType<typeof chatOf>; readonly session: string; readonly sessionId: string; readonly value: string; readonly digest: string }[] = [];
      for (const [index, user] of SOAK_OPERATORS.entries()) {
        const chat = chatOf(user);
        await chat.mark();
        await chat.say("/workspace");
        await chat.choose(/New empty workspace/u);
        await chat.choose(/No internet/u);
        const created = await chat.waitFor((call) => /Created and mounted session workspace/u.test(call.payload.text ?? ""));
        const session = /fs-[0-9a-f]+/u.exec(created.payload.text ?? "")?.[0];
        assert.ok(session, `alasio named no workspace: ${created.payload.text}`);
        recordSession(session, "none");
        await bindSession(session);
        await chat.say("/service codex");
        await chat.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
        const value = `kept by the soak's conversation ${index}`;
        const { sessionId } = await repl.set(session, value);
        const digest = await inSession(session, writeRandom(FILE));
        conversations.push({ index, chat, session, sessionId, value, digest });
      }
      t.diagnostic(`${conversations.length} conversations, each of a chat and a session of its own, soaked for ${SOAK_SECONDS} s, their gaps ${COMPRESSION} times as fast as the sample's`);

      // What the soak measures, by conversation and node index alone: no session, chat or node is named.
      const began = Date.now();
      const endsAt = began + SOAK_SECONDS * 1000;
      const nodeIndex = new Map<string, number>();
      const nodeOf = (node: string) => `node-${nodeIndex.get(node) ?? nodeIndex.set(node, nodeIndex.size).get(node)}`;
      const tierOfPod = new Map<string, "T0" | "T1">();
      const ended = new Map<string, { readonly tier: "T0" | "T1"; readonly why: "evicted" | "oom" }>();
      const decisions: Record<string, number> = {};
      const samples: unknown[] = [];
      const arrivals: { readonly conversation: number; readonly at: number; readonly gapS: number; readonly prior: string; readonly statusMs?: number; readonly turnMs?: number; readonly kept?: boolean; readonly failed?: string }[] = [];
      const lostState: { readonly conversation: number; readonly at: number; readonly prior: string; readonly what: string }[] = [];
      const percentile = (values: readonly number[], share: number) => values.length === 0 ? null : values.toSorted((a, b) => a - b)[Math.min(values.length - 1, Math.ceil(share * values.length) - 1)] ?? null;
      const summary = () => {
        const statusOf = (prior: string) => arrivals.flatMap((arrival) => (arrival.prior === prior && arrival.statusMs !== undefined ? [arrival.statusMs] : []));
        const turnOf = (prior: string) => arrivals.flatMap((arrival) => (arrival.prior === prior && arrival.turnMs !== undefined ? [arrival.turnMs] : []));
        const latencies = (values: readonly number[]) => ({ count: values.length, p50: percentile(values, 0.5), p95: percentile(values, 0.95), p99: percentile(values, 0.99), max: percentile(values, 1) });
        const byTier = (why: "evicted" | "oom") => ({ T0: [...ended.values()].filter((each) => each.why === why && each.tier === "T0").length, T1: [...ended.values()].filter((each) => each.why === why && each.tier === "T1").length });
        return {
          conversations: conversations.length,
          compression: COMPRESSION,
          seconds: Math.round((Math.min(Date.now(), endsAt) - began) / 1000),
          arrivals: arrivals.length,
          failedArrivals: arrivals.filter(({ failed }) => failed !== undefined).length,
          lostState: lostState.length,
          evictions: byTier("evicted"),
          oomKills: byTier("oom"),
          decisions,
          requestMs: { running: latencies(statusOf("T0")), thawed: latencies(statusOf("T1")) },
          turnMs: { running: latencies(turnOf("T0")), frozen: latencies(turnOf("T1")), released: latencies(turnOf("released")) },
        };
      };
      const write = () => {
        keptAsArtifact("soak.json", { summary: summary(), samples, arrivals, lostState });
      };

      /** Each SAMPLE_MS: sessions bound on each node, the tiers of the bound, each node's memory against its budget, and the sessions' pods ended by an eviction or an OOM kill. */
      const sample = async () => {
        const leases = await kube.list<V1Lease>("Lease", { namespace: SESSIONS });
        for (const lease of leases) {
          const holder = lease.spec?.holderIdentity;
          if (holder) tierOfPod.set(holder, lease.metadata?.annotations?.[TIER_ANNOTATION] === "T1" ? "T1" : "T0");
        }
        const pods = await kube.list<V1Pod>("Pod", { namespace: SESSIONS });
        const bound = pods.filter(({ metadata }) => metadata?.labels?.[BINDING_LABEL] !== undefined && metadata.deletionTimestamp === undefined);
        const sessionsPerNode: Record<string, number> = {};
        const tiers = { T0: 0, T1: 0, released: 0 };
        for (const pod of bound) {
          const node = nodeOf(pod.spec?.nodeName ?? "");
          sessionsPerNode[node] = (sessionsPerNode[node] ?? 0) + 1;
          tiers[tierOfPod.get(pod.metadata?.name ?? "") ?? "T0"] += 1;
        }
        tiers.released = Math.max(0, conversations.length - bound.length);
        for (const pod of pods) {
          const uid = pod.metadata?.uid ?? "";
          if (ended.has(uid)) continue;
          const tier = tierOfPod.get(pod.metadata?.name ?? "") ?? "T0";
          const statuses = [...(pod.status?.containerStatuses ?? [])];
          if (statuses.some(({ state, lastState }) => state?.terminated?.reason === "OOMKilled" || lastState?.terminated?.reason === "OOMKilled")) ended.set(uid, { tier, why: "oom" });
          else if (pod.status?.reason === "Evicted" || pod.status?.conditions?.some(({ type, status, reason }) => type === "DisruptionTarget" && status === "True" && reason === "TerminationByKubelet")) ended.set(uid, { tier, why: "evicted" });
        }
        const nodes: Record<string, unknown> = {};
        for (const node of (await nodeAgents()).keys()) {
          const read = await agentGet(node, "/memory").catch(() => null);
          const memory = read === null ? null : (JSON.parse(read) as { readonly totalBytes?: number; readonly availableBytes?: number; readonly budgetBytes?: number; readonly budgetedBytes?: number });
          nodes[nodeOf(node)] = memory === null || memory.availableBytes === undefined ? null : { totalBytes: memory.totalBytes, availableBytes: memory.availableBytes, budgetBytes: memory.budgetBytes, budgetedBytes: memory.budgetedBytes };
        }
        samples.push({ at: Math.round((Date.now() - began) / 1000), sessionsPerNode, tiers, nodes });
        write();
      };

      /** The tier policy's decisions, and the promotes, as the gateway logs them: counted by what they were, each line once. */
      const DECIDED: readonly (readonly [string, RegExp])[] = [
        ["T0 freeze", /froze \S+'s pod \S+, idle/u],
        ["T0 release", /releasing \S+, idle for its wait, rather than freezing it/u],
        ["T1 hold", /holding \S+ frozen: /u],
        ["T1 reclaim", /reclaimed \S+ to the swap of /u],
        ["T1 reclaim failed", /\S+ was not reclaimed, so it is held frozen/u],
        ["T2 released unthawed", /released \S+, reclaimed, into its idle save, unthawed/u],
        ["T1 release", /releasing \S+, frozen past its hold/u],
        ["T1 budget", /releasing \S+, the oldest frozen session, .*(budget|available)/u],
        ["T1 room", /releasing \S+, the oldest frozen session, (?!.*(budget|available))/u],
        ["T1 drained", /releasing \S+, frozen on \S+, which is being drained/u],
        ["thawed at once", /thawed \S+'s pod \S+ at once/u],
        ["promoted", /promoted \S+, of chat /u],
        ["promote unclaimed", /released \S+, promoted \d+ s ago, which no bind claimed/u],
        ["promote failed", /the promote of chat \S+ of \S+ failed/u],
      ];
      const lastStamp = new Map<string, string>();
      const readLogs = async () => {
        const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("sandbox-gateway")) });
        for (const pod of pods) {
          const name = pod.metadata?.name ?? "";
          const lines = (await kube.logs(NAMESPACE, name, "sandbox-gateway", { timestamps: true }).catch(() => "")).split("\n");
          const since = lastStamp.get(name) ?? "";
          for (const line of lines) {
            const stamp = line.slice(0, line.indexOf(" "));
            if (!stamp || stamp <= since) continue;
            lastStamp.set(name, stamp);
            const decided = DECIDED.find(([, pattern]) => pattern.test(line));
            if (decided) decisions[decided[0]] = (decisions[decided[0]] ?? 0) + 1;
          }
        }
      };

      /** A conversation's turns, each after a gap as the sample's, until the soak is through: each checked for its session's state. */
      const converse = async (conversation: (typeof conversations)[number]) => {
        const random = randomOf(1_000 + conversation.index);
        for (let gap = gapOf(random); Date.now() + gap < endsAt; gap = gapOf(random)) {
          await sleep(gap);
          const at = Math.round((Date.now() - began) / 1000);
          const bound = await boundPodOf(conversation.session).catch(() => null);
          const lease = bound === null ? null : await kube.get<V1Lease>(ref("Lease", leaseName(sessionKey(conversation.session)), SESSIONS)).catch(() => null);
          const prior = bound === null ? "released" : lease?.metadata?.annotations?.[TIER_ANNOTATION] === "T1" ? "T1" : "T0";
          try {
            // A running or frozen session's first request, timed through the gateway, which thaws a frozen one; a released one's
            // turn comes first, as its chat's message promotes it.
            const status = prior === "released" ? undefined : await gatewayCall(await mainToken(conversation.session), "GET", "/status");
            const asked = Date.now();
            await conversation.chat.mark();
            await conversation.chat.say(`turn at ${at} s`);
            await conversation.chat.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER, 600_000);
            const turnMs = Date.now() - asked;
            const seen = await repl.read(conversation.session, conversation.sessionId);
            const read = await inSession(conversation.session, digestOf(FILE));
            const kept = seen.live === conversation.value && read === conversation.digest;
            if (!kept) lostState.push({ conversation: conversation.index, at, prior, what: seen.live === conversation.value ? "its workspace's file" : "its REPL" });
            arrivals.push({ conversation: conversation.index, at, gapS: Math.round(gap / 1000), prior, ...(status === undefined ? {} : { statusMs: status.ms }), turnMs, kept });
          } catch (error) {
            arrivals.push({ conversation: conversation.index, at, gapS: Math.round(gap / 1000), prior, failed: error instanceof Error ? error.message.slice(0, 300) : String(error) });
          }
        }
      };
      /** Runs `each` every `everyMs` until the soak is through, a failure of one said and the next run still. */
      const every = async (everyMs: number, each: () => Promise<void>) => {
        for (; Date.now() < endsAt; await sleep(everyMs)) await each().catch((error: unknown) => t.diagnostic(`a look failed: ${error instanceof Error ? error.message : String(error)}`));
      };
      await Promise.all([...conversations.map(converse), every(SAMPLE_MS, sample), every(LOGS_MS, readLogs)]);
      await readLogs();
      await sample();
      const said = summary();
      t.diagnostic(JSON.stringify(said));
      assert.deepEqual(lostState, [], "a session's state was lost");
      assert.deepEqual(arrivals.filter(({ failed }) => failed !== undefined), [], "a turn failed");
      if (reclaimsOn) {
        t.diagnostic(`alasio's swap holds ${await swapHeld()} bytes`);
        assert.ok((decisions["T1 reclaim"] ?? 0) > 0, "no session was reclaimed");
      }
      assert.ok(said.arrivals >= conversations.length, `the soak's conversations made ${said.arrivals} turns`);
    });
  });
}

if (inShard("workspaces")) {
  describe("workspace storage's usage", () => {
    before(async () => {
      sink = await forward(OTLP);
    });

    after(() => {
      sink?.close();
    });

    test("each node agent reports what workspace storage uses and has, as its node's mount counts them, which the stack's collector sends on", async () => {
      // The nodes' mount runs no background job, so JuiceFS reports no usage of its own.
      for (const name of ["alasio.workspace_storage.used", "alasio.workspace_storage.capacity", "alasio.workspace_storage.inodes.used", "alasio.workspace_storage.inodes"]) {
        assert.ok(await untilExported("metrics", name, 240_000), `no ${name} arrived`);
      }
    });
  });

  describe("the node agents' proxy of the snapshots bucket", () => {
    // A session is made as the operator makes one, in Telegram.
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
    });

    test("each node reaches its own node agent's proxy of the snapshots bucket, as its restores' gofers do, and no other node, nor a pod, alasio's or a session's, reaches it", async () => {
      const session = await newSession("none");
      const agents = await nodeAgents();
      assert.ok(agents.size > 0, "no node agent runs ready");
      const addresses = new Map<string, string>();
      for (const [node, agent] of agents) {
        const address = (await kube.get<V1Pod>(ref("Pod", agent, NAMESPACE)))?.status?.podIP;
        assert.ok(address, `${agent} has no address`);
        addresses.set(node, address);
      }
      /** What a GET of the proxy at `address` comes to from the node `from`'s own network, unsigned: its status line, as GNU's wget and BusyBox's both show it with -S. */
      const fromNode = (from: string, address: string) =>
        onNode(from, `timeout 8 wget -S -T 6 -O /dev/null http://${address}:${STORE_PROXY_PORT}/snapshots/main/x 2>&1; true`);
      for (const [node, address] of addresses) {
        // Its own node: the proxy answers, refusing what no restore's token signs.
        assert.match(await fromNode(node, address), /403 Forbidden/u, `${node} to its own agent's proxy`);
        // Another node: refused before the proxy.
        for (const other of addresses.keys()) {
          if (other === node) continue;
          assert.doesNotMatch(await fromNode(other, address), /HTTP\/1\.1 \d+/u, `${other} reached ${node}'s agent's proxy`);
        }
        // The gateway's pod, which reaches the agent's own API: not its proxy; and alasio's, neither.
        const fromGateway = async (port: number) =>
          reachability(inContainer(NAMESPACE, await kube.runningPod(NAMESPACE, componentName("sandbox-gateway")), "sandbox-gateway"), JSON.stringify(address), port);
        assert.equal(await fromGateway(STORE_PROXY_PORT), "blocked", `the gateway's pod reached ${node}'s agent's proxy`);
        assert.equal(await fromGateway(NODE_AGENT_PORT), "open", `the gateway's pod did not reach ${node}'s agent`);
        assert.equal(await reachability(inAlasioNode, JSON.stringify(address), STORE_PROXY_PORT), "blocked", `alasio's pod reached ${node}'s agent's proxy`);
        // Nor a session's, which a restore from the bucket runs in.
        assert.equal(await reachability((code) => inSession(session, code), JSON.stringify(address), STORE_PROXY_PORT), "blocked", `the session ${session} reached ${node}'s agent's proxy`);
      }
    });
  });

  describe("a session workspace forked from Telegram", () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
    });

    test("Fork in the workspace panel switches the conversation to a clone of its session workspace, where a turn runs in a session of its own, the source untouched", async () => {
      const source = await newSession("none");
      const inWorkspace = async (volumeId: string, script: string) => kube.execOk(SESSIONS, (await bindSession(volumeId)).name, ["sh", "-c", script], { container: "bayma" });
      await inWorkspace(source, "echo from the source > /workspace/kept");
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("hello from the source");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);

      await tg.calls();
      await tg.say("/workspace");
      await tg.choose(/^Fork this workspace$/u);
      // Said, and then on the panel, which shows the fork mounted.
      const panel = await tg.waitFor((call) => call.method === "editMessageText" && /^Forked session workspace /mu.test(call.payload.text ?? ""));
      const fork = new RegExp(`^Forked session workspace ${source} into session workspace (fs-[0-9a-f]+) and switched to it`, "mu").exec(panel.payload.text ?? "")?.[1];
      assert.ok(fork, panel.payload.text);
      assert.match(panel.payload.text ?? "", new RegExp(`^Session workspace: ${fork}, no internet, fork of ${source}$`, "mu"));
      // The fork waits, bound to no pod, for its first turn.
      assert.equal(await boundPodOf(fork), null);

      await tg.say("hello from the fork");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      assert.equal(await inWorkspace(fork, "cat /workspace/kept"), "from the source\n");
      await inWorkspace(fork, "echo from the fork > /workspace/kept");
      assert.equal(await inWorkspace(source, "cat /workspace/kept"), "from the source\n");

      // The source is still listed, and switching back to it restores its session.
      await tg.calls();
      await tg.say("/workspace");
      await tg.choose(new RegExp(`^${source}$`, "u"));
      await tg.waitFor((call) => new RegExp(`^Switched to session workspace ${source} `, "mu").test(call.payload.text ?? ""));
    });
  });

  workspaceStorage();
  sandboxService();
}

/** How many rows of the lake's `otel` metric tables `condition` selects, as SQL. */
const metricRows = (condition: string) =>
  `select sum(n) as n from (${["gauge", "sum", "histogram", "exponential_histogram", "summary"].map((kind) => `select count(*) as n from otel.metrics_${kind} where ${condition}`).join(" union all ")})`;

/**
 * Waits until `sql`, a count as `n`, counts some of the lake's rows, as the collector
 * sends them within seconds, and the loader loads transcripts within its interval. Should
 * none arrive, the failure says what each of `parts` of what `sql` joins answers then as
 * `n`, a count or what it lists, so one failure names the part that is missing, and what
 * each of `elsewhere` says of what is not in the lake, as Neon's rows.
 */
async function untilInLake(
  what: string,
  sql: string,
  timeoutMs = 240_000,
  parts: Readonly<Record<string, string>> = {},
  elsewhere: Readonly<Record<string, () => Promise<string>>> = {},
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  const answer = (query: string) => lakeQuery(query).then(([row]) => row?.["n"] ?? 0, (error: unknown) => error);
  const said = (answered: unknown) => (answered instanceof Error ? answered.message : typeof answered === "string" && Number.isNaN(Number(answered)) ? answered : `${String(answered)} rows`);
  let last: unknown;
  while (Date.now() < deadline) {
    const answered = await answer(sql);
    last = answered instanceof Error ? answered : Number(answered);
    if (typeof last === "number" && last > 0) return;
    await sleep(5000);
  }
  const counted = await Promise.all(Object.entries(parts).map(async ([part, query]) => `\n  ${part}: ${said(await answer(query))}`));
  const found = await Promise.all(Object.entries(elsewhere).map(async ([part, ask]) => `\n  ${part}: ${await ask().catch((error: unknown) => (error instanceof Error ? error.message : String(error))) || "none"}`));
  assert.fail(`no ${what} arrived in the lake: ${said(last)}${counted.join("")}${found.join("")}`);
}

/** Waits until the stand-in backend has received an export of `signal` that contains `needle`. */
async function untilExported(signal: string, needle: string, timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    // The sink answers what it received.
    const listed = (await (await fetch(`${sink?.base}/control/exports?contains=${encodeURIComponent(needle)}`)).json()) as ListedExport[];
    if (listed.some((entry) => entry.signal === signal && entry.contains)) return true;
    await sleep(5000);
  }
  return false;
}

/** Grafana's API, as its admin, through alasio grafana's port-forward, until it is closed. */
interface GrafanaApi {
  readonly api: (path: string, init?: RequestInit) => Promise<{ status: number; body: unknown }>;
  readonly close: () => void;
}

/** Grafana's API, as its admin, through `alasio grafana`. */
async function grafanaApi(): Promise<GrafanaApi> {
  const password = (await alasioOk("grafana", "--password")).trim();
  const authorization = `Basic ${Buffer.from(`admin:${password}`).toString("base64")}`;
  const grafana = await alasioRunning("grafana", "--port", "0");
  const base = /http:\/\/127\.0\.0\.1:\d+/u.exec(grafana.said)?.[0] ?? "";
  assert.ok(base, grafana.said);
  return {
    api: async (path, init = {}) => {
      const response = await fetch(`${base}${path}`, { ...init, headers: { authorization, "content-type": "application/json", ...init.headers } });
      const text = await response.text();
      return { status: response.status, body: text.startsWith("{") || text.startsWith("[") ? JSON.parse(text) : text };
    },
    close: () => grafana.child.kill(),
  };
}

/** Sends the stack's collector three turns that failed, as many as alert, as alasio records them, as alasio sends its spans. */
async function sendFailedTurns(): Promise<void> {
  const now = BigInt(Date.now()) * 1_000_000n;
  const attribute = (key: string, value: string) => ({ key, value: { stringValue: value } });
  const turn = {
    resourceSpans: [{
      resource: { attributes: [attribute("service.name", "alasio")] },
      scopeSpans: [{
        scope: { name: "alasio" },
        spans: ["1", "2", "3"].map((last) => ({
          traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
          spanId: `00f067aa0ba902b${last}`,
          name: "alasio.turn",
          kind: 1,
          startTimeUnixNano: String(now - 2_000_000_000n),
          endTimeUnixNano: String(now),
          attributes: [attribute("alasio.conversation.id", "telegram:1001"), attribute("alasio.harness", "codex"), attribute("alasio.turn.outcome", "failed")],
          status: { code: 2, message: "the harness failed" },
        })),
      }],
    }],
  };
  await inAlasioContainer(["curl", "-fsS", "-X", "POST", "-H", "content-type: application/json", "--data-binary", "@-", "http://alasio-collector.alasio.svc:4318/v1/traces"], JSON.stringify(turn));
}

/**
 * The alerts that turns are failing alasio sends through the bot until each of its two
 * users has one, and for `more` milliseconds after: their texts, by the chat each went to.
 */
async function untilAlerted(more = 0): Promise<Map<string, string[]>> {
  const alerts = new Map<string, string[]>();
  const collect = async () => {
    for (const call of await tg.calls()) {
      if (call.method !== "sendMessage" || !/Turns are failing/u.test(call.payload.text ?? "")) continue;
      const chat = String(call.payload.chat_id);
      alerts.set(chat, [...(alerts.get(chat) ?? []), call.payload.text ?? ""]);
    }
  };
  for (const deadline = Date.now() + 420_000; alerts.size < 2; await sleep(500)) {
    if (Date.now() > deadline) assert.fail(`not each user was alerted: ${JSON.stringify([...alerts])}`);
    await collect();
  }
  for (const deadline = Date.now() + more; Date.now() < deadline; await sleep(5000)) await collect();
  return alerts;
}

if (inShard("telemetry")) {
  describe("alasio's telemetry", () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      sink = await forward(OTLP);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
      sink?.close();
    });

    test("alasio's own traces, logs and metrics are in the lake, queryable through alasio lake", async () => {
      await untilInLake("trace of alasio's", "select count(*) as n from otel.traces where ServiceName = 'alasio'");
      // Each with the id the lake's intake knows it by, which it makes of what the record is.
      await untilInLake("log record of alasio's", "select count(*) as n from otel.logs where ServiceName = 'alasio' and LogAttributes['log.record.uid'] similar to '[0-9a-f]{32}'");
      await untilInLake("metric of alasio's", metricRows("ServiceName = 'alasio'"));
    });

    test("a session's bayma's telemetry is in the lake, stamped with its session, and reaches the installation's backend too", async () => {
      const volumeId = await newSession("none");
      // An exec of its bayma's, through the gateway, which bayma traces.
      await repl.set(volumeId, "traced");
      await untilInLake("trace of the session's bayma", `select count(*) as n from otel.traces where ServiceName = 'bayma' and ResourceAttributes['alasio.volume.id'] = '${volumeId}'`);
      assert.ok(await untilExported("traces", volumeId, 120_000), "no trace of the session's bayma arrived at the backend stamped with it");
    });

    test("a turn's spans join its transcript in the lake: alasio's turn, Codex's, and the rollout Codex wrote", async () => {
      await tg.calls();
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("hello");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      // Its first update since it started timed to its first answer, once.
      await untilInLake("alasio's wake latency", "select count(*) as n from otel.metrics_histogram where ServiceName = 'alasio' and MetricName = 'alasio.wake.latency'");
      // alasio's turn names Codex's thread, Codex's span in its trace names Codex's turn, and
      // the thread's rollout, mirrored to Neon and loaded, has that turn, completed.
      await untilInLake(
        "turn joined to its transcript",
        `select count(*) as n from otel.traces turn
          join codex.turns codex on codex.thread_id = turn.SpanAttributes['alasio.session.id']
          join otel.traces app on app.TraceId = turn.TraceId and app.SpanAttributes['turn.id'] = codex.turn_id
          where turn.SpanName = 'alasio.turn' and app.ServiceName = 'codex-app-server' and app.SpanName = 'turn/start' and codex.completed_at is not null`,
        600_000,
        {
          "alasio's turns naming a session": "select count(*) as n from otel.traces where SpanName = 'alasio.turn' and SpanAttributes['alasio.session.id'] is not null",
          "Codex's turn/start spans": "select count(*) as n from otel.traces where ServiceName = 'codex-app-server' and SpanName = 'turn/start'",
          "of them, in the trace of an alasio turn": `select count(*) as n from otel.traces turn join otel.traces app on app.TraceId = turn.TraceId
            where turn.SpanName = 'alasio.turn' and app.ServiceName = 'codex-app-server' and app.SpanName = 'turn/start'`,
          "Codex's turns in the transcripts": "select count(*) as n from codex.turns",
          "of them, completed": "select count(*) as n from codex.turns where completed_at is not null",
          "completed turns of a thread an alasio turn names": `select count(*) as n from otel.traces turn join codex.turns codex on codex.thread_id = turn.SpanAttributes['alasio.session.id']
            where turn.SpanName = 'alasio.turn' and codex.completed_at is not null`,
          "the threads alasio's turns name": "select coalesce(string_agg(distinct SpanAttributes['alasio.session.id'], ', '), 'none') as n from otel.traces where SpanName = 'alasio.turn'",
          "the transcripts' threads": "select coalesce(string_agg(distinct thread_id, ', '), 'none') as n from codex.turns",
          // Whether the loader loaded the rollout's bytes, and what each of its loads said.
          "the rollout files the lake has, with the bytes it loaded of each":
            "select coalesce(string_agg(home || '/' || name || ' ' || loaded_bytes || ' of ' || size, ', '), 'none') as n from codex.files",
          "the loader's loads": `select coalesce(string_agg(strftime(Timestamp, '%H:%M:%S') || ' ' || Body || ' ' || cast(LogAttributes as varchar), '; ' order by Timestamp), 'none') as n
            from otel.logs where ServiceName = 'alasio-lake-loader'`,
          "alasio's wakes of the loader and its rollouts' mirroring": `select coalesce(string_agg(strftime(Timestamp, '%H:%M:%S') || ' ' || Body, '; ' order by Timestamp), 'none') as n
            from otel.logs where ServiceName = 'alasio' and (Body ilike '%wake%' or Body ilike '%rollout%' or Body ilike '%mirror%')`,
        },
        {
          // Whether alasio mirrored the rollout to Neon at all, and when, in either Codex home's store.
          "the rollouts Neon keeps": () =>
            onDatabase(NAMESPACE, `select string_agg(home || name || ' ' || size || ' bytes', ', ') from (
              select 'folder/' as home, name, size from codex_sessions.rollouts union all select 'sessionfs/', name, size from codex_sessionfs_sessions.rollouts) kept`),
        },
      );
    });

    test("the lake's loader sleeps once it has loaded what alasio wrote, and a turn's transcript wakes it, which it loads", async () => {
      const loader = ref("Deployment", componentName("lake-loader"), NAMESPACE);
      const replicas = async () => (await kube.get<V1Deployment>(loader))?.spec?.replicas ?? 0;
      // Asleep: KEDA's cooldown past the last record alasio wrote, of the turns before.
      for (const deadline = Date.now() + 600_000; (await replicas()) > 0; await sleep(10_000)) {
        if (Date.now() > deadline) assert.fail("the lake's loader never went to sleep");
      }
      const lines = async () => Number((await lakeQuery("select count(*) as n from codex.lines"))[0]?.["n"] ?? 0);
      const before = await lines();
      await tg.say("hello again");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      const answered = Date.now();
      let woke = false;
      for (const deadline = Date.now() + 300_000; (await lines()) <= before; await sleep(2000)) {
        woke ||= (await replicas()) > 0;
        if (Date.now() > deadline) assert.fail(`the turn's rollout was not loaded; the loader ${woke ? "woke" : "never woke"}`);
      }
      console.error(`# the turn's rollout was in the lake ${((Date.now() - answered) / 1000).toFixed(1)} s after its answer, its loader woken from none`);
      assert.ok(woke || (await replicas()) > 0, "the turn's rollout was loaded with the loader never awake");
    });

    // The log holds every client's credentials across its pod's restarts, as a node's restart
    // or an eviction ends its pod: Telegram's updates and the stack's telemetry go through it.
    test("the log, its pod deleted, comes back taking every client's credentials: its access applied, Telegram's updates and the stack's telemetry through it", { timeout: 30 * 60_000 }, async () => {
      const pod = ref("Pod", `${componentName("log")}-0`, NAMESPACE);
      const before = (await kube.get<V1Pod>(pod))?.metadata?.uid;
      assert.ok(before, "the log runs no pod");
      // Answered through it first, as it is: Codex the chat's service, in the workspace the
      // tests before made.
      await tg.calls();
      await tg.say("before the log's restart");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      const restartedAt = Date.now();
      await kube.remove(pod);
      await until("the log's pod made again", async () => {
        const uid = (await kube.get<V1Pod>(pod))?.metadata?.uid;
        return uid && uid !== before ? true : undefined;
      }, 300_000);
      // Ready, its access applier among its containers, which logs in as its admin.
      await kube.awaitReady([ref("StatefulSet", componentName("log"), NAMESPACE)], "10 minutes").catch(async (error: unknown) => {
        const said = (await kube.logs(NAMESPACE, `${componentName("log")}-0`, "log").catch(String)).split("\n");
        console.error(`# the log after its restart:\n${said.slice(0, 80).join("\n")}\n# its last:\n${said.slice(-40).join("\n")}`);
        throw error;
      });
      await tg.say("after the log's restart");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      await untilInLake("trace of alasio's, through the log after its restart", `select count(*) as n from otel.traces where ServiceName = 'alasio' and Timestamp > make_timestamp(${restartedAt * 1000})`);
    });

    // As a branch environment made and deleted since the log last started leaves it: its
    // principals made, then forgotten, by the access applier beside the log's first node, as
    // alasio branch create and delete have it do.
    test("the log, an environment's principals made and forgotten since it started, comes back from its pod's deletion taking every client's credentials", { timeout: 30 * 60_000 }, async () => {
      const name = `${componentName("log")}-0`;
      const pod = ref("Pod", name, NAMESPACE);
      // Of a name whose loader's principal comes first in the order of Kafka 4.2's map of a
      // delta's credentials (ScramDelta), as the upgrade shard's branch e2e's did, so that its
      // removal, replayed as the log starts, comes before every credential added.
      const access = environmentAccess("left");
      const change = (mode: "environment" | "forget", input: object) =>
        kube.execOk(NAMESPACE, name, ["node", "/opt/alasio/src/log/access.ts", mode], { container: "access", stdin: JSON.stringify(input) });
      // The log's topics, as its admin lists them.
      const topics = async () =>
        JSON.parse(await kube.execOk(NAMESPACE, name, ["node", "--input-type=module", "-e", 'import { logAdmin } from "/opt/alasio/src/log/access.ts"; const admin = logAdmin(process.env.LOG_BROKERS.split(","), process.env.LOG_ADMIN_PASSWORD); console.log(JSON.stringify([...(await admin.topics()).keys()])); await admin.close();'], { container: "access" })) as string[];
      const own = access.topics.map((topic) => topic.name);
      await change("environment", { ...access, principals: access.principals.map((principal) => ({ ...principal, password: randomUUID() })) });
      const made = await topics();
      assert.ok(own.every((topic) => made.includes(topic)), JSON.stringify(made));
      await change("forget", access);
      const left = await topics();
      assert.deepEqual(own.filter((topic) => left.includes(topic)), [], "the environment's topics are deleted as it is forgotten");
      const before = (await kube.get<V1Pod>(pod))?.metadata?.uid;
      assert.ok(before, "the log runs no pod");
      const restartedAt = Date.now();
      await kube.remove(pod);
      await until("the log's pod made again", async () => {
        const uid = (await kube.get<V1Pod>(pod))?.metadata?.uid;
        return uid && uid !== before ? true : undefined;
      }, 300_000);
      await kube.awaitReady([ref("StatefulSet", componentName("log"), NAMESPACE)], "10 minutes").catch(async (error: unknown) => {
        const said = (await kube.logs(NAMESPACE, name, "log").catch(String)).split("\n");
        console.error(`# the log after its restart:\n${said.filter((line) => !line.includes("Failed authentication")).slice(-40).join("\n")}\n# failed authentications: ${said.filter((line) => line.includes("Failed authentication")).length}`);
        throw error;
      });
      await tg.calls();
      await tg.say("after the log's restart, an environment forgotten");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      await untilInLake("trace of alasio's, through the log after its restart, an environment forgotten", `select count(*) as n from otel.traces where ServiceName = 'alasio' and Timestamp > make_timestamp(${restartedAt * 1000})`);
    });

    test("main's readers scale out on the queries waiting on them, as any of them sums the pool's", async () => {
      const readers = ref("Deployment", componentName("lake-query"), NAMESPACE);
      const ready = async () => (await kube.get<V1Deployment>(readers))?.status?.readyReplicas ?? 0;
      assert.equal(await ready(), 1);
      // Queries of a second or so each, six at a time, all on one reader, until the pool has another.
      const slow = "select count(*) as n from range(500000000) t(i) where i % 7 = 3";
      let loading = true;
      const load = Array.from({ length: 6 }, async () => {
        while (loading) await alasio("lake", slow);
      });
      try {
        for (const deadline = Date.now() + 300_000; (await ready()) < 2; await sleep(5000)) {
          if (Date.now() > deadline) assert.fail("the lake's readers did not scale out");
        }
      } finally {
        loading = false;
        await Promise.all(load);
      }
      const asked = await kube.execOk(NAMESPACE, await kube.runningPod(NAMESPACE, componentName("lake-query")), ["node", "-e", 'fetch("http://127.0.0.1:8090/pool").then(async (r) => process.stdout.write(await r.text()))'], { container: "query" });
      assert.equal((JSON.parse(asked) as { readers: number }).readers, 2);
    });

    test("a reader the pool stops as alasio lake's query runs in it answers the query before it stops", async (t) => {
      // Some seconds long, as the readers' scale-in may come as one runs.
      const slow = "select count(*) as n from range(2000000000) t(i) where i % 7 = 3";
      // How many of alasio lake's queries run in the reader, as its drain counts them (neon/lake/src/drain.ts).
      const count = String.raw`const fs = require("node:fs");
        console.log(fs.readdirSync("/proc").filter((pid) => /^\d+$/.test(pid)).filter((pid) => {
          try { return fs.readFileSync("/proc/" + pid + "/cmdline", "utf8").split("\0").some((arg) => /(^|\/)src\/query\.ts$/.test(arg)); } catch { return false; }
        }).length);`;
      const running = (pod: string) => kube.execOk(NAMESPACE, pod, ["node", "-e", count], { container: "query" }).then(Number, () => 0);
      const asked = alasio("lake", "--format", "json", slow);
      let answered = false;
      void asked.finally(() => {
        answered = true;
      });
      const readers = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: "app.kubernetes.io/component=lake-query" });
      let stopped: string | undefined;
      for (const deadline = Date.now() + 30_000; !stopped; await sleep(200)) {
        if (answered || Date.now() > deadline) assert.fail("the query ended before a reader ran it, or no reader ran it");
        for (const pod of readers) {
          const name = pod.metadata?.name ?? "";
          if ((await running(name)) > 0) stopped = name;
        }
      }
      // All the reader logs until it has stopped, its drain's word among it: a stopped pod's log goes with it.
      const logged = kube.followedLogs(NAMESPACE, stopped, "query");
      await kube.remove(ref("Pod", stopped, NAMESPACE));
      assert.ok(!answered, "the query ended before its reader was stopped: make it longer");
      const ran = await asked;
      assert.equal(ran.code, 0, `the query ended with ${ran.code} as its reader stopped: ${ran.stderr}`);
      // Its drain ended once the query had, as no other query was under way in it, Grafana's alert rules' among them.
      const lines = (await Promise.race([logged, sleep(150_000).then(() => "")])).split("\n");
      const drain = lines.filter((line) => line.includes('"withinMs"')).map((line) => JSON.parse(line) as { message: string; ms: number; withinMs: number }).at(-1);
      assert.ok(drain, `the stopped reader logged no drain:\n${lines.slice(-20).join("\n")}`);
      t.diagnostic(`the reader drained in ${drain.ms} ms, of ${drain.withinMs} ms at most`);
      assert.equal(drain.message, "drained");
      assert.deepEqual(ran.stdout.trim().split("\n").map((line) => Number((JSON.parse(line) as { n: unknown }).n)), [285714286]);
    });

    test("the stack's telemetry is in the lake, the compute's and the lake's own among it", async () => {
      // What the collector scrapes is named for its job; the lake's readers export their events themselves.
      await untilInLake("metric of the compute's", metricRows("ServiceName = 'compute'"));
      await untilInLake("log record of the lake's readers'", "select count(*) as n from otel.logs where ServiceName = 'alasio-lake-query'");
      await untilInLake("metric of JuiceFS's", metricRows("MetricName like 'juicefs_%'"));
      // Each Valkey's, named by its Service.
      for (const valkey of [`${RELEASE}-valkey`, `${RELEASE}-seaweedfs-filer-store`]) {
        await untilInLake(`metric of ${valkey}'s`, metricRows(`MetricName = 'redis.memory.used' and ResourceAttributes['server.address'] = '${valkey}'`));
      }
      // The object store's volume servers', of their disks, labelled with their pods.
      await untilInLake("metric of the object store's volume servers' disks", metricRows("ServiceName = 'seaweedfs' and MetricName = 'SeaweedFS_volumeServer_resource' and Attributes['pod'] like '%-seaweedfs-volume-%'"));
      // The log's, its brokers' among them, and its intake's, how far behind it is.
      await untilInLake("metric of the log's", metricRows("ServiceName = 'log' and MetricName = 'kafka_server_broker_state'"));
      await untilInLake("metric of the lake's intake's", metricRows("ServiceName = 'lake-intake' and MetricName = 'lake_telemetry_lag_records'"));
      // Each node's filesystem, as its kubelet says it, which the disk alert reads.
      await untilInLake("filesystem of a node's", metricRows("MetricName = 'k8s.node.filesystem.available'"));
      // KEDA's operator's, what it measured of a ScaledObject's trigger of each kind alasio's scale has, by what the
      // Harnesses dashboard's panels of it query: the ScaledObject, its namespace, its scaler, and the metric.
      for (const scaler of ["kafkaScaler", "metricsAPIScaler"]) {
        await untilInLake(
          `KEDA's measure of a trigger of its ${scaler}`,
          metricRows(`ServiceName = 'keda' and MetricName = 'keda_scaler_metrics_value' and Attributes['scaler'] = '${scaler}' and Attributes['scaledObject'] <> '' and Attributes['namespace'] <> '' and Attributes['metric'] <> ''`),
        );
      }
      // alasio's, its members' joins of its groups on the log counted as their rebalances, Telegram's among them.
      await untilInLake("rebalance of alasio's group of Telegram's updates", metricRows("ServiceName = 'alasio' and MetricName = 'alasio.log.rebalances' and Attributes['messaging.destination.name'] like 'telegram%'"));
    });

    describe("Grafana", () => {
      let grafana: GrafanaApi | undefined;
      const api: GrafanaApi["api"] = (path, init) => {
        assert.ok(grafana, "Grafana is reached");
        return grafana.api(path, init);
      };

      before(async () => {
        grafana = await grafanaApi();
      });

      after(() => {
        grafana?.close();
      });

      test("alasio grafana reaches Grafana, its data source reads the lake, and its dashboards' queries answer with the lake's rows", async (t) => {
        assert.equal((await api("/api/health")).status, 200);
        assert.deepEqual((await api("/api/datasources/uid/lake/health")).body, { message: "Health check successful", status: "OK" });
        const dashboards = (await api("/api/search?type=dash-db")).body as { title: string; folderTitle: string }[];
        assert.deepEqual(dashboards.map(({ folderTitle, title }) => `${folderTitle}/${title}`).sort(), ["alasio/Agents", "alasio/Conversations", "alasio/Harnesses", "alasio/Stack health"]);
        // The Stack health dashboard's tables of services and of the object store's volume servers, as their panels query them.
        const stack: { panels: { title: string; targets?: object[] }[] } = JSON.parse(readFileSync(new URL("../../neon/grafana/dashboards/stack-health.json", import.meta.url), "utf8"));
        // Each as Grafana's browser sends it: it fills in ${__interval_ms} (a minute here, the scrape's), which /api/ds/query
        // takes as sent, the data source expanding ${__from} and ${__to} alone.
        const queryOf = (panel: string): object =>
          JSON.parse(JSON.stringify(stack.panels.find(({ title }) => title === panel)?.targets?.[0] ?? assert.fail(`no panel ${panel}`)).replaceAll("${__interval_ms}", "60000"));
        const services = queryOf("Services now");
        for (const panel of ["Services now", "The object store's volume servers", "The log's answers", "Telemetry waiting in the log"]) {
          let rows = 0;
          let error: string | undefined;
          for (const deadline = Date.now() + 180_000; rows === 0 && Date.now() < deadline; await sleep(5000)) {
            const answered = (await api("/api/ds/query", { method: "POST", body: JSON.stringify({ from: "now-1h", to: "now", queries: [queryOf(panel)] }) })).body as {
              results: { A: { frames?: { data: { values: unknown[][] } }[]; error?: string } };
            };
            rows = answered.results.A.frames?.[0]?.data.values[0]?.length ?? 0;
            error = answered.results.A.error;
          }
          if (rows === 0) {
            // The metrics the panel may read, each name once, with how many of its points are of Produce requests, as the lake has them.
            const names = await lakeQuery(
              "select ServiceName, MetricName, count(*) as n, count(*) filter (where Attributes['request'] = 'Produce') as produce from otel.metrics_gauge where ServiceName in ('log', 'lake-intake') " +
                "and (MetricName like 'kafka_request_total_time%' or MetricName like 'kafka_log_size%' or MetricName like 'lake_telemetry%') and TimeUnix > now()::timestamp - interval 1 hour group by all order by 2",
            ).catch((failure: unknown) => String(failure));
            assert.fail(`${panel} answered with no row${error ? `, and the error ${error}` : ""}; the log's and the intake's metrics it may read: ${JSON.stringify(names)}`);
          }
        }
        // A query the lake refuses says why, in Grafana.
        const refused = (await api("/api/ds/query", { method: "POST", body: JSON.stringify({ from: "now-1h", to: "now", queries: [{ ...services, url_options: { ...(services as { url_options: object }).url_options, data: "select nothing" } }] }) })).body as {
          results: { A: { error?: string } };
        };
        assert.match(refused.results.A.error ?? "", /Binder Error: Referenced column "nothing" was not found/u);
        // Started once its database was ready for it, on a fresh install: never restarted for want of it.
        const pod = await kube.get<V1Pod>(ref("Pod", await kube.runningPod(NAMESPACE, "alasio-grafana"), NAMESPACE));
        assert.deepEqual(pod?.status?.containerStatuses?.map(({ name, restartCount }) => [name, restartCount]), [["grafana", 0]]);
        // A restart's back-off, that is: an image's pull's is the registry's, which a pod's first pull can meet.
        const restarts = (await kube.list<CoreV1Event>("Event", { namespace: NAMESPACE }))
          .filter(({ involvedObject, reason, message }) => involvedObject.name?.startsWith("alasio-grafana-") && reason === "BackOff" && message?.startsWith("Back-off restarting"));
        assert.deepEqual(restarts.map(({ message }) => message), []);
        // What Grafana and a reader of the lake hold, as their cgroups count it.
        const memory = async (pod: string, container: string) =>
          (await kube.execOk(NAMESPACE, pod, ["cat", "/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory.peak"], { container })).trim().split("\n").map((bytes) => `${Math.round(Number(bytes) / 1048576)} MiB`).join(", peak ");
        t.diagnostic(`Grafana: ${await memory(await kube.runningPod(NAMESPACE, "alasio-grafana"), "grafana")}`);
        t.diagnostic(`a reader of the lake: ${await memory(await kube.runningPod(NAMESPACE, "alasio-lake-query"), "query")}`);
      });

      test("turns that fail alert each of the bot's users, through the bot, in a line or two of plain words", async () => {
        await sendFailedTurns();
        const alerts = await untilAlerted();
        assert.deepEqual([...alerts.keys()].sort(), ["1001", String(OTHER_OPERATOR)]);
        for (const [text] of alerts.values()) assert.match(text ?? "", /^⚠️ Turns are failing\n\d+ turns failed in the last ten minutes\. The Agents dashboard shows which\.\n?$/u);
        const rules = (await api("/api/prometheus/grafana/api/v1/rules")).body as { data: { groups: { rules: { name: string; state: string; health: string; lastError?: string }[] }[] } };
        const evaluated = rules.data.groups.flatMap((group) => group.rules);
        assert.equal(evaluated.find(({ name }) => name === "Turns are failing")?.state, "firing");
        // Every rule's query answers: none fails on the lake.
        assert.deepEqual(evaluated.filter(({ health }) => health === "error").map(({ name, lastError }) => `${name}: ${lastError}`), []);
      });
    });

    test("the stack's collector sends JuiceFS's metrics and Valkey's to the installation's backend too", async () => {
      // JuiceFS's are its own Prometheus metrics, scraped from each node's mount, its client's
      // operations among them; Valkey's, the collector's redis receiver's.
      const names = ["juicefs_fuse_ops", "redis.memory.used"];
      const arrived = await Promise.all(names.map((name) => untilExported("metrics", name, 180_000)));
      assert.deepEqual(names.filter((_, index) => !arrived[index]), [], "no metric of these names arrived");
    });

    describe("through the log", () => {
      let gateway: Forward | undefined;

      before(async () => {
        gateway = await kube.forward(NAMESPACE, componentName("collector"), 4318);
      });

      after(() => {
        gateway?.close();
      });

      /** The exports the gateway did not answer as taken, each by its run, its seq and its status, for a failure's message. */
      const refused: string[] = [];

      /** Exports the span `seq` of the run `run` to the collector's gateway, as a producer does: whether it was answered as taken. */
      const exported = async (run: string, seq: number): Promise<boolean> => {
        const now = BigInt(Date.now()) * 1_000_000n;
        const body = {
          resourceSpans: [{
            resource: { attributes: [{ key: "service.name", value: { stringValue: "e2e-log" } }] },
            scopeSpans: [{
              spans: [{
                traceId: randomBytes(16).toString("hex"),
                spanId: randomBytes(8).toString("hex"),
                name: "e2e.log",
                kind: 1,
                startTimeUnixNano: String(now),
                endTimeUnixNano: String(now + 1000n),
                attributes: [{ key: "e2e.run", value: { stringValue: run } }, { key: "e2e.seq", value: { intValue: String(seq) } }],
              }],
            }],
          }],
        };
        const answered = await fetch(`${gateway?.base}/v1/traces`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body), signal: AbortSignal.timeout(20_000) })
          .then(({ status }) => status, () => 0);
        if (answered !== 200) refused.push(`${run.slice(0, 8)} seq ${seq} (${answered || "unanswered"})`);
        return answered === 200;
      };

      /** Exports the run's spans `from` to `to`, `concurrency` at a time: those answered as taken. */
      const exportAll = async (run: string, from: number, to: number, concurrency = 1): Promise<number[]> => {
        const taken: number[] = [];
        let next = from;
        await Promise.all(Array.from({ length: concurrency }, async () => {
          for (let seq = next++; seq < to; seq = next++) if (await exported(run, seq)) taken.push(seq);
        }));
        return taken;
      };

      /** The tail of `container`'s log in the pod `pod`, its lines that match `only` where given, for a failure's message. */
      const tail = async (pod: Promise<string>, container: string, only?: RegExp): Promise<string> => {
        const logged = await pod.then((name) => kube.logs(NAMESPACE, name, container)).catch((error: unknown) => String(error));
        return logged.split("\n").filter((line) => !only || only.test(line)).slice(-30).join("\n");
      };

      /** What the intake, the log and KEDA say, for a failure's message: the intake's records by outcome, and each one's last lines. */
      const logState = async (): Promise<string> => {
        const outcomes = await lakeQuery("select Attributes['topic'] as topic, Attributes['outcome'] as outcome, max(Value) as n from otel.metrics_sum where ServiceName = 'lake-intake' and MetricName like 'lake_telemetry_records%' group by all").catch((error: unknown) => String(error));
        return [
          `the intake's records: ${JSON.stringify(outcomes)}`,
          `the intake's log:\n${await tail(kube.runningPod(NAMESPACE, componentName("lake-intake")), "intake")}`,
          `the log's warnings:\n${await tail(Promise.resolve(`${componentName("log")}-0`), "log", /WARN|ERROR/u)}`,
          `KEDA's operator:\n${await tail(kube.runningPod(NAMESPACE, componentName("keda-operator")), "keda-operator", /kafka|lake-intake/u)}`,
        ].join("\n");
      };

      /**
       * Where the spans exported around `at` are, for a failure's message: the records the
       * log holds of otel.spans from 15 s before it to 45 s after (./log-records.ts), each
       * partition's by offset, the run's marked with their seq; the offsets the intake's
       * group was told and those the lake holds; and the spans of those records the lake
       * lacks, and those the lake has, started in that window, that no record holds: what
       * tells a span the log lost from one the intake skipped, and offsets the log gave
       * twice.
       */
      const whereSpansAre = async (at: number): Promise<string> => {
        const [from, to] = [at - 15_000, at + 45_000];
        const script = readFileSync(join(import.meta.dirname, "log-records.ts"), "utf8");
        const read = await kube.exec(NAMESPACE, `${componentName("log")}-0`, ["sh", "-c", 'cd /opt/alasio && node --input-type=module-typescript - "$@"', "node", String(from), String(to)], { container: "access", stdin: script })
          .then(({ stdout, stderr }) => `${stdout}${stderr}`, (error: unknown) => String(error));
        let log: { partitions: object[]; committed: object[]; records: { partition: number; offset: string; spans: { traceId: string; spanId: string; service?: string; name?: string; seq?: number }[] | string }[] };
        try {
          log = JSON.parse(read.trim().split("\n").at(-1) ?? "");
        } catch {
          return `the log's records could not be read: ${read}`;
        }
        const offsets = await lakeQuery("from otel.intake_offsets order by all").catch((error: unknown) => String(error));
        const lake = await lakeQuery(`select TraceId, SpanId, ServiceName, SpanName from otel.traces where Timestamp >= make_timestamp(${(from - 300_000) * 1000})`).catch(() => []);
        const inLake = new Set(lake.map((row) => `${String(row["TraceId"])}:${String(row["SpanId"])}`));
        const logged = log.records.flatMap((record) => (typeof record.spans === "string" ? [] : record.spans.map((span) => ({ ...span, at: `${record.partition}@${record.offset}` }))));
        const inLog = new Set(logged.map((span) => `${span.traceId}:${span.spanId}`));
        const started = await lakeQuery(`select TraceId, SpanId, ServiceName, SpanName from otel.traces where Timestamp between make_timestamp(${(from + 20_000) * 1000}) and make_timestamp(${(to - 20_000) * 1000})`).catch(() => []);
        const byPartition = new Map<number, string[]>();
        for (const record of log.records) {
          const seqs = typeof record.spans === "string" ? [record.spans] : record.spans.flatMap(({ seq }) => (seq === undefined ? [] : [`seq ${seq}`]));
          byPartition.set(record.partition, [...(byPartition.get(record.partition) ?? []), `${record.offset}${seqs.length > 0 ? ` (${seqs.join(", ")})` : ""}`]);
        }
        return [
          `the log: ${JSON.stringify(log.partitions)}; the intake's group told ${JSON.stringify(log.committed)}; the lake's offsets ${JSON.stringify(offsets)}`,
          ...[...byPartition].map(([partition, records]) => `partition ${partition}'s records from ${new Date(from).toISOString()} to ${new Date(to).toISOString()}: ${records.join(" ")}`),
          `their spans the lake lacks: ${JSON.stringify(logged.filter((span) => !inLake.has(`${span.traceId}:${span.spanId}`)))}`,
          `spans the lake has, started from 5 s after the crash to 25 s after, that no record of the log holds: ${JSON.stringify(started.filter((row) => !inLog.has(`${String(row["TraceId"])}:${String(row["SpanId"])}`)))}`,
          `exports the gateway did not answer as taken: ${refused.slice(-40).join(", ") || "none"}`,
          `the gateway's log:\n${await tail(kube.runningPod(NAMESPACE, componentName("collector")), "collector")}`,
        ].join("\n");
      };

      /** Waits until the lake has each of `taken` of the run's spans, and says how many it has of each; `crashed`, where given, is when the log was made to crash. */
      const untilWritten = async (run: string, taken: readonly number[], crashed?: number, timeoutMs = 600_000): Promise<Map<number, number>> => {
        const deadline = Date.now() + timeoutMs;
        for (;;) {
          const rows = await lakeQuery(`select SpanAttributes['e2e.seq'] as seq, count(*) as n from otel.traces where ServiceName = 'e2e-log' and SpanAttributes['e2e.run'] = '${run}' group by 1`).catch(() => []);
          const written = new Map(rows.map((row) => [Number(row["seq"]), Number(row["n"])]));
          if (taken.every((seq) => written.has(seq))) return written;
          if (Date.now() > deadline) {
            assert.fail(`of the ${taken.length} spans the gateway took, the lake lacks ${JSON.stringify(taken.filter((seq) => !written.has(seq)))}\n${crashed === undefined ? "" : `${await whereSpansAre(crashed)}\n`}${await logState()}`);
          }
          await sleep(5000);
        }
      };

      test("the log flushes each telemetry topic to its volume within a second, its flusher looking each second", async () => {
        const { node, topics } = await logConfigs();
        assert.deepEqual([node["log.flush.scheduler.interval.ms"], ...Object.values(topics).map((configs) => configs["flush.ms"])], ["1000", "1000", "1000", "1000"]);
      });

      test("the log has a group's first member join it at once, not after the broker's default wait for others", async () => {
        const { node } = await logConfigs();
        assert.equal(node["group.initial.rebalance.delay.ms"], "0");
      });

      test("the log keeps each telemetry topic compressed with zstd, the stack's metrics in a fraction of their bytes, and the intake says how long it is to keep them", async (t) => {
        const { topics } = await logConfigs();
        assert.deepEqual(Object.values(topics).map((configs) => configs["compression.type"]), ["zstd", "zstd", "zstd"]);
        // What otel.metrics holds on the volume, against the bytes of its exports, uncompressed, as the log gives them back.
        const sizes = await logSizes("otel.metrics");
        assert.ok(sizes.records > 0 && sizes.firstMs !== null && sizes.lastMs !== null && sizes.lastMs > sizes.firstMs, JSON.stringify(sizes));
        const hours = (sizes.lastMs - sizes.firstMs) / 3_600_000;
        const ratio = sizes.valueBytes / sizes.diskBytes;
        const perHour = (bytes: number) => `${(bytes / hours / 2 ** 20).toFixed(2)} MiB/h`;
        t.diagnostic(`otel.metrics: ${sizes.records} exports in ${(hours * 60).toFixed(1)} min, ${perHour(sizes.valueBytes)} uncompressed, ${perHour(sizes.diskBytes)} on the volume: ${ratio.toFixed(1)}x`);
        assert.ok(ratio >= 3, `otel.metrics holds ${sizes.diskBytes} bytes on its volume of ${sizes.valueBytes} bytes of exports: ${ratio.toFixed(2)}x`);
        // The intake says how long the log is to keep them, beside how long it does once it deletes any.
        await untilInLake("the intake's word of the log's retention", "select count(*) as n from otel.metrics_gauge where ServiceName = 'lake-intake' and MetricName = 'lake_telemetry_log_retention_seconds' and Value > 0");
      });

      test("a broker's crash loses nothing the gateway answered as taken, which it answers once the log is back", async () => {
        const run = randomUUID();
        const before = await exportAll(run, 0, 40);
        assert.equal(before.length, 40, "the gateway took every span while the log ran");
        const crashed = Date.now();
        await kube.kill(NAMESPACE, `${componentName("log")}-0`);
        // Each export sent on until one is taken again, as a producer sends what was refused again.
        const during: number[] = [];
        for (let seq = 40, deadline = Date.now() + 600_000; during.length < 20; seq += 1) {
          if (Date.now() > deadline) assert.fail("the gateway took no export again within ten minutes of the log's crash");
          if (await exported(run, seq)) during.push(seq);
        }
        const written = await untilWritten(run, [...before, ...during], crashed);
        assert.deepEqual([...written.values()].filter((n) => n > 1), [], "no span is written twice");
      });

      test("the lake put back, as a restore of its catalog puts it, has its intake read again from the log what it lost, written once", async () => {
        const run = randomUUID();
        assert.deepEqual(await exportAll(run, 0, 1), [0]);
        await untilWritten(run, [0]);
        const intake = await kube.runningPod(NAMESPACE, componentName("lake-intake"));
        const script = readFileSync(join(import.meta.dirname, "lake-rewind.ts"), "utf8").replaceAll('from "../../neon/lake/src/', 'from "/opt/lake/src/');
        await kube.execOk(NAMESPACE, intake, ["sh", "-c", 'cd /opt/lake && node --input-type=module-typescript - "$@"', "node", run], { container: "intake", stdin: script });
        assert.equal(Number((await lakeQuery(`select count(*) as n from otel.traces where SpanAttributes['e2e.run'] = '${run}'`))[0]?.["n"]), 0);
        // Its successor, joining, has the group told the lake's offsets, and reads again from the log's start.
        await kube.kill(NAMESPACE, intake);
        const written = await untilWritten(run, [0]);
        assert.deepEqual([...written.values()], [1], "the span is written once");
      });

      test("the intake's crash, as it gathers or writes a batch, loses nothing and writes nothing twice", async () => {
        const run = randomUUID();
        const first = await exportAll(run, 0, 100, 4);
        // The intake killed as it gathers or writes a batch, whatever it had of the run read again by its successor.
        await sleep(30_000);
        await kube.kill(NAMESPACE, await kube.runningPod(NAMESPACE, componentName("lake-intake")));
        const second = await exportAll(run, 100, 200, 4);
        assert.equal(first.length + second.length, 200, "the gateway took every span");
        const written = await untilWritten(run, [...first, ...second]);
        assert.equal(written.size, 200);
        assert.deepEqual([...written.entries()].filter(([, n]) => n > 1), [], "no span is written twice");
      });

      test("the intake wakes from none on what waits in the log, and scales out on a backlog, to as many as the topics have partitions", async (t) => {
        const scaledObject = ref("ScaledObject", componentName("lake-intake"), NAMESPACE);
        const intake = ref("Deployment", componentName("lake-intake"), NAMESPACE);
        // What KEDA, and the HPA it makes, scale it to.
        const replicas = async () => (await kube.get<V1Deployment>(intake))?.spec?.replicas ?? 0;
        // The lake's write lock, held in a session of the catalog's database as long as the test says, as while the lake cannot be written:
        // the backlog stays in the log, however fast the intake reads it, until KEDA has scaled it out.
        const compute = await kube.runningPod(NAMESPACE, "alasio-neon-compute");
        const catalog = (sql: string, application = "e2e") =>
          kube.exec(NAMESPACE, compute, ["psql", "-h", "127.0.0.1", "-p", "55433", "-U", "cloud_admin", "-d", `dbname=lake application_name=${application}`, "-Atc", sql], { container: "compute" });
        let held: Promise<unknown> | null = null;
        const release = async () => {
          await catalog("select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'e2e-write-lock'");
          await held?.catch(() => {});
        };
        // Held at none, as while nothing waits.
        await kube.patch(scaledObject, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": "0" } } });
        try {
          for (const deadline = Date.now() + 300_000; (await kube.get<V1Deployment>(intake))?.status?.replicas; await sleep(2000)) {
            if (Date.now() > deadline) assert.fail("the intake did not stop while paused at none");
          }
          held = catalog("select pg_advisory_lock(hashtext('alasio.lake.write')); select pg_sleep(1200)", "e2e-write-lock");
          for (const deadline = Date.now() + 60_000; ; await sleep(1000)) {
            const granted = await catalog("select count(*) from pg_locks join pg_stat_activity using (pid) where locktype = 'advisory' and granted and application_name = 'e2e-write-lock'");
            if (granted.stdout.trim() === "1") break;
            if (Date.now() > deadline) assert.fail(`the test could not hold the lake's write lock: ${granted.stderr}${granted.stdout}`);
          }
          // The rebalances of the intake's group the broker settled so far, as its coordinator logs each.
          const stabilized = async () => (await kube.logs(NAMESPACE, `${componentName("log")}-0`, "log")).split("\n").filter((line) => /Stabilized group lake-intake generation/u.test(line));
          const before = (await stabilized()).length;
          const run = randomUUID();
          // Some thousands a partition, as after an outage: KEDA gives it a replica a thousand.
          const taken = await exportAll(run, 0, 6000, 16);
          assert.equal(taken.length, 6000);
          await kube.patch(scaledObject, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": null } } });
          let most = 0;
          for (const deadline = Date.now() + 300_000; most < 2; await sleep(2000)) {
            if (Date.now() > deadline) {
              const scaled = await kube.get<KubernetesObject & { status?: object }>(scaledObject);
              assert.fail(`the intake ran ${most} replica(s) at most, on a backlog of 6000 records; its ScaledObject: ${JSON.stringify(scaled?.status)}\n${await logState()}`);
            }
            most = Math.max(most, await replicas());
          }
          t.diagnostic(`the intake ran ${most} replicas on the backlog`);
          // The lake writable again, each replica writes what it read, its share once, whichever had it before a rebalance.
          await release();
          const written = await untilWritten(run, taken);
          assert.deepEqual([...written.values()].filter((n) => n > 1), [], "no span is written twice");
          // Each member's join a rebalance of its own, none waited for another's: how many it took, the spans each written once all the same.
          const rebalances = (await stabilized()).slice(before);
          t.diagnostic(`the intake's group rebalanced ${rebalances.length} time(s) as it woke and scaled out: ${rebalances.map((line) => line.slice(0, 200)).join(" | ")}`);
        } finally {
          await release();
          await kube.patch(scaledObject, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": null } } });
        }
      });
    });
  });
}

if (inShard("neon")) {
  neonStack();

  // On the database as the suite leaves it: on the cluster of three nodes, its tenant split
  // across two pageservers, which every turn reads and writes through main's compute.
  describe("alasio's turns, on its Neon as the neon suite leaves it", () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
    });

    test("a message runs a turn on Codex in a session, whose answer reaches the operator, and its rollout, mirrored to Neon, is loaded into the lake", async () => {
      await newSession("none");
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("hello");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      await untilInLake("Codex's turn, mirrored to Neon", "select count(*) as n from codex.turns where completed_at is not null", 600_000);
    });
  });
}

/** The configuration of the log's first node and of its telemetry topics, as it answers for them (./log-configs.ts). */
async function logConfigs(): Promise<{ node: Record<string, string | null>; topics: Record<string, Record<string, string | null>> }> {
  const script = readFileSync(join(import.meta.dirname, "log-configs.ts"), "utf8");
  const said = await kube.execOk(NAMESPACE, `${componentName("log")}-0`, ["sh", "-c", 'cd /opt/alasio && node --input-type=module-typescript - "$@"', "node", "0"], { container: "access", stdin: script });
  return JSON.parse(said.trim().split("\n").at(-1) ?? "");
}

/** How compactly the log keeps `topic` (./log-sizes.ts). */
async function logSizes(topic: string): Promise<{ partitions: number; diskBytes: number; valueBytes: number; records: number; firstMs: number | null; lastMs: number | null }> {
  const script = readFileSync(join(import.meta.dirname, "log-sizes.ts"), "utf8");
  const said = await kube.execOk(NAMESPACE, `${componentName("log")}-0`, ["sh", "-c", 'cd /opt/alasio && node --input-type=module-typescript - "$@"', "node", topic], { container: "access", stdin: script });
  return JSON.parse(said.trim().split("\n").at(-1) ?? "");
}

/** The namespace of the scaling suite's own workloads. */
const SCALING = "alasio-e2e-scaling";

/** The pause image, which does nothing, as the suite's own workloads run it. */
const PAUSE = "registry.k8s.io/pause:3.10.1@sha256:278fb9dbcca9518083ad1e11276933a2e96f23de604a3a08cc3c80002767d24c";

/** A pod that does nothing, restricted, labelled `labels`, requesting `requests`, under `runtimeClassName` when given. */
const pausePod = (labels: Record<string, string>, requests: Record<string, string>, runtimeClassName?: string) => ({
  metadata: { labels },
  spec: {
    ...(runtimeClassName ? { runtimeClassName } : {}),
    securityContext: { runAsNonRoot: true, runAsUser: 65535, runAsGroup: 65535, seccompProfile: { type: "RuntimeDefault" } },
    containers: [{
      name: "pause",
      image: PAUSE,
      securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] }, readOnlyRootFilesystem: true },
      resources: { requests },
    }],
  },
});

/** A Deployment of the suite's of `replicas` pods like `pod`, named `name`. */
const deploymentOf = (name: string, replicas: number, pod: ReturnType<typeof pausePod>) => ({
  apiVersion: "apps/v1",
  kind: "Deployment",
  metadata: { name, namespace: SCALING },
  spec: { replicas, selector: { matchLabels: { app: name } }, template: { ...pod, metadata: { labels: { ...pod.metadata.labels, app: name } } } },
});

/**
 * Waits until nothing of the pod `pod` of `namespace` is left in its directory on `node`, nor
 * mounted there, as a pod's node's agent detaches it once the pod is gone (src/node-agent/attachments.ts):
 * within its grace for a directory changed lately, and its sweep's period.
 */
async function untilDetachedOn(node: string, namespace: string, pod: string): Promise<void> {
  const directory = `${ATTACH_ROOT}/${namespace}/${pod}`;
  const look = `if grep -q ' ${directory}/' /proc/self/mountinfo || [ -e '${directory}' ]; then echo held; else echo gone; fi`;
  await until(`what was attached into ${namespace}/${pod} detached on ${node}`, async () => ((await onNode(node, look)).trim() === "gone" ? true : undefined), 5 * 60_000);
}

/** Waits until `check` gives something, every two seconds for `timeoutMs`: what it gave. */
async function until<A>(what: string, check: () => Promise<A | undefined>, timeoutMs: number): Promise<A> {
  for (const deadline = Date.now() + timeoutMs; Date.now() < deadline; await sleep(2000)) {
    const found = await check();
    if (found !== undefined) return found;
  }
  return assert.fail(`${what}, not within ${timeoutMs / 1000}s`);
}

/**
 * The log of `container` of `pod`, followed (kubectl logs --follow) until the container ends
 * or `stop`: `started` once its first line came, and `said` the first line `wanted` matches,
 * as soon as it comes, or undefined if none did before the log ended.
 */
function following(namespace: string, pod: string, container: string, wanted: RegExp): { readonly started: Promise<void>; readonly said: Promise<string | undefined>; readonly stop: () => void } {
  const follow = spawn("kubectl", ["--kubeconfig", paths().kubeconfig, "logs", "--follow", "--namespace", namespace, pod, "--container", container], { stdio: ["ignore", "pipe", "ignore"] });
  let begun = () => {};
  const started = new Promise<void>((resolve) => (begun = resolve));
  const said = new Promise<string | undefined>((resolve) => {
    let pending = "";
    follow.stdout.setEncoding("utf8");
    follow.stdout.on("data", (chunk: string) => {
      begun();
      const lines = `${pending}${chunk}`.split("\n");
      pending = lines.pop() ?? "";
      const line = lines.find((each) => wanted.test(each));
      if (line !== undefined) resolve(line);
    });
    follow.once("close", () => {
      begun();
      resolve(wanted.test(pending) ? pending : undefined);
    });
  });
  return { started, said, stop: () => follow.kill() };
}

/** Runs kubectl on the run's cluster with `args`, given `input`: whether it succeeded, what it printed, and all it said. */
function kubectl(args: readonly string[], input?: string): { readonly ok: boolean; readonly printed: string; readonly said: string } {
  const run = spawnSync("kubectl", ["--kubeconfig", paths().kubeconfig, ...args], { encoding: "utf8", ...(input === undefined ? {} : { input }) });
  return { ok: run.status === 0, printed: run.stdout, said: `${run.stdout}${run.stderr}` };
}

/** The HorizontalPodAutoscaler KEDA moves Grafana's replicas by, as its ScaledObject says, or none. */
function kedaHpa(): V2HorizontalPodAutoscaler | null {
  const got = kubectl(["get", "horizontalpodautoscaler", "keda-hpa-alasio-grafana", "--namespace", NAMESPACE, "--output", "json"]);
  if (!got.ok && /NotFound/u.test(got.said)) return null;
  assert.ok(got.ok, got.said);
  return JSON.parse(got.printed);
}

/** Asks the API server `method` of `path`, with `body` as `contentType`, as alasio's ServiceAccount, from its pod: the status it answered. */
async function asAlasio(method: string, path: string, contentType: string, body: unknown): Promise<number> {
  return asAccountIn(inAlasioContainer, method, path, contentType, body);
}

/** Asks the API server as asAlasio does, as the sandbox gateway's ServiceAccount, from its pod. */
async function asGateway(method: string, path: string, contentType: string, body: unknown): Promise<number> {
  const gateway = await kube.runningPod(NAMESPACE, GATEWAY);
  return asAccountIn((command, stdin) => kube.execOk(NAMESPACE, gateway, command, { container: GATEWAY_COMPONENT, ...(stdin === undefined ? {} : { stdin }) }), method, path, contentType, body);
}

/** Asks the API server `method` of `path`, with `body` as `contentType`, by curl `run` in a pod, as the pod's ServiceAccount: the status it answered. */
async function asAccountIn(run: (command: readonly string[], stdin?: string) => Promise<string>, method: string, path: string, contentType: string, body: unknown): Promise<number> {
  const said = await run([
    "sh",
    "-c",
    'cd /var/run/secrets/kubernetes.io/serviceaccount && curl -sS -o /dev/null -w "%{http_code}" --cacert ca.crt -H "Authorization: Bearer $(cat token)" ' +
    '-H "Content-Type: $2" -X "$0" --data-binary @- "https://kubernetes.default.svc$1"',
    method,
    path,
    contentType,
  ], JSON.stringify(body));
  return Number(said);
}

/**
 * The containers of the node `node` whose rootfs lies on layers no FUSE manager serves: of each
 * overlay that is a container's rootfs over stargz-snapshotter's snapshots, a name never asked of
 * before looked up in it, which its overlay answers its connection is gone of. Each by its pod and
 * container, as CRI's labels of it say (namespace/pod/container, or namespace/pod/sandbox of a
 * pod's sandbox), or by its id where CRI says nothing of it.
 */
async function staleOnNode(node: string): Promise<string[]> {
  const stale = await staleContainersOnNode(node);
  return Promise.all(stale.map(async (id) => {
    const said = await onNode(node, `k3s crictl inspect -o json ${id} 2>/dev/null || k3s crictl inspectp -o json ${id} 2>/dev/null || true`).catch(() => "");
    const labels = (() => {
      try {
        return (JSON.parse(said) as { status?: { labels?: Record<string, string> } }).status?.labels ?? {};
      } catch {
        return {};
      }
    })();
    const pod = labels["io.kubernetes.pod.name"];
    return pod ? `${labels["io.kubernetes.pod.namespace"] ?? ""}/${pod}/${labels["io.kubernetes.container.name"] ?? "sandbox"}` : id;
  }));
}

/** The ids of the containers of the node `node` whose rootfs lies on layers no FUSE manager serves (staleOnNode). */
async function staleContainersOnNode(node: string): Promise<string[]> {
  const found = (await onNode(node, "cat /proc/self/mountinfo")).split("\n").flatMap((line) => {
    const [before = "", after = ""] = line.split(" - ");
    const [type = "", , options = ""] = after.split(" ");
    const at = before.split(" ")[4] ?? "";
    const container = /\/k8s\.io\/([0-9a-f]{64})\/rootfs$/u.exec(at)?.[1];
    const lower = (/(?:^|,)lowerdir=([^,]+)/u.exec(options)?.[1] ?? "").split(":");
    return type === "overlay" && container && lower.some((directory) => directory.startsWith("/var/lib/containerd-stargz-grpc/snapshotter/snapshots/")) ? [{ container, at }] : [];
  });
  if (found.length === 0) return [];
  const name = `.alasio-e2e-probe-${randomUUID()}`;
  const said = await onNode(node, `for rootfs in ${found.map(({ at }) => `'${at}'`).join(" ")}; do timeout -s KILL 5 stat -c %n -- "$rootfs/${name}" 2>&1 | tr '\\n' ' '; printf '\\000'; done; true`);
  return found.filter((_, n) => /Transport endpoint is not connected|Software caused connection abort/u.test(said.split("\u0000")[n] ?? "")).map(({ container }) => container);
}

/**
 * Whether the container of the pod `name` in `namespace` runs on remote snapshots: a lower
 * directory of its rootfs's overlay, on its node, is one of stargz-snapshotter's FUSE
 * mounts, which reads its layer from the registry as it is read.
 */
/** A free pod of the sessions' pool `pool`, of alasio-agent's image, which the nodes pull lazily, its container running: not ready, as its bayma serves once bound. */
async function freePoolPod(pool = "sandboxes-none"): Promise<string> {
  return until(`a free pod of ${pool} running`, async () => {
    const pods = await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: `${FREE_LABEL}=true,${POOL_LABEL}=${pool}` });
    return pods.find(({ metadata, status }) => !metadata?.deletionTimestamp && status?.containerStatuses?.[0]?.state?.running)?.metadata?.name;
  }, 300_000);
}

async function onRemoteSnapshot(namespace: string, name: string): Promise<boolean> {
  const pod = await kube.get<V1Pod>(ref("Pod", name, namespace));
  const id = pod?.status?.containerStatuses?.[0]?.containerID?.replace(/^containerd:\/\//u, "");
  assert.ok(pod?.spec?.nodeName && id, `${namespace}/${name} runs no container`);
  // Each line: its id, its parent's, its device, its root, where it is mounted, its options, "-", its type, its source, its own options.
  const mounts = (await onNode(pod.spec.nodeName, "cat /proc/self/mountinfo")).split("\n").map((line) => {
    const [before = "", after = ""] = line.split(" - ");
    const [type = "", , options = ""] = after.split(" ");
    return { at: before.split(" ")[4] ?? "", type, options };
  });
  const remote = new Set(mounts.filter(({ type }) => type.startsWith("fuse.")).map(({ at }) => at));
  const rootfs = mounts.find(({ at, type }) => type === "overlay" && at.endsWith(`/${id}/rootfs`));
  assert.ok(rootfs, `${namespace}/${name}'s rootfs is no overlay on its node`);
  const lower = /(?:^|,)lowerdir=([^,]+)/u.exec(rootfs.options)?.[1] ?? "";
  return lower.split(":").some((directory) => remote.has(directory));
}

/** A duration as Go prints it, as kubelet's events do, `1m2.5s` or `850ms`, in seconds. */
function goSeconds(text: string): number {
  const units: Record<string, number> = { h: 3600, m: 60, s: 1, ms: 1e-3, "µs": 1e-6, us: 1e-6, ns: 1e-9 };
  return [...text.matchAll(/([\d.]+)(h|ms|m|s|µs|us|ns)/gu)].reduce((sum, [, value, unit]) => sum + Number(value) * (units[unit ?? ""] ?? 0), 0);
}

/** Whether the pod's label says it runs a turn. */
const labelledBusy = async (namespace: string, name: string) => (await kube.get<V1Pod>(ref("Pod", name, namespace)))?.metadata?.labels?.["alasio.dev/busy"] === "true";

if (inShard("scaling")) {
  describe("how alasio is scaled, sized and drained", () => {
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
      await kube.apply({ apiVersion: "v1", kind: "Namespace", metadata: { name: SCALING, labels: { "pod-security.kubernetes.io/enforce": "restricted" } } });
    });

    after(() => {
      telegram?.close();
    });

    // First of the shard's, as a fresh installation's: no event yet written to its events' partitions, whose group was never told of them.
    test("alasio, of a scale from none, sleeps with nothing waiting on a fresh installation, its events' group told where it reads each partition from though none was written to", { timeout: 30 * 60_000 }, async () => {
      const alasio = ref("Deployment", RELEASE, NAMESPACE);
      const scaledUp = async (scaling: { min: number; max: number }, cooldownSeconds?: number) => {
        const { configFile } = paths();
        const config = JSON.parse(readFileSync(configFile, "utf8"));
        config.install.alasio.scaling = scaling;
        if (cooldownSeconds === undefined) delete config.install.alasio.cooldownSeconds;
        else config.install.alasio.cooldownSeconds = cooldownSeconds;
        writeFileSync(configFile, JSON.stringify(config));
        await alasioOk("up", "--timeout", "20m");
      };
      await scaledUp({ min: 0, max: 3 }, 30);
      try {
        await until("alasio asleep", async () => ((await kube.get<V1Deployment>(alasio))?.spec?.replicas === 0 ? true : undefined), 10 * 60_000).catch(async (error: unknown) => {
          // Which of its triggers kept it up, as KEDA read them.
          const scaled = await kube.get<KubernetesObject & { status?: { triggersActivity?: unknown } }>(ref("ScaledObject", RELEASE, NAMESPACE));
          assert.fail(`${error instanceof Error ? error.message : String(error)}: its triggers ${JSON.stringify(scaled?.status?.triggersActivity)}`);
        });
      } finally {
        // One again, as the shard's suites after reach its pod as one.
        await scaledUp({ min: 1, max: 1 });
        await until("one alasio ready", async () => {
          const deployment = await kube.get<V1Deployment>(alasio);
          return deployment?.spec?.replicas === 1 && deployment.status?.readyReplicas === 1 ? true : undefined;
        }, 600_000);
      }
    });

    test("KEDA and VPA run restricted, on pinned images, the external metrics served, within the floor's budget for them", async (t) => {
      const controllers = ["keda-operator", "keda-metrics-apiserver", "keda-admission-webhooks", "vpa-recommender", "vpa-updater", "vpa-admission-controller"];
      for (const controller of controllers) {
        const pod = await kube.get<V1Pod>(ref("Pod", await kube.runningPod(NAMESPACE, componentName(controller)), NAMESPACE));
        assert.equal(pod?.spec?.securityContext?.runAsNonRoot, true, controller);
        assert.equal(pod?.spec?.securityContext?.seccompProfile?.type, "RuntimeDefault", controller);
        assert.deepEqual(
          pod?.spec?.containers.map(({ image, securityContext }) => ({
            pinned: /@sha256:[0-9a-f]{64}$/u.test(image ?? ""),
            drop: securityContext?.capabilities?.drop,
            allowPrivilegeEscalation: securityContext?.allowPrivilegeEscalation,
            readOnlyRootFilesystem: securityContext?.readOnlyRootFilesystem,
          })),
          [{ pinned: true, drop: ["ALL"], allowPrivilegeEscalation: false, readOnlyRootFilesystem: true }],
          controller,
        );
      }
      await until("the external metrics' APIService available", async () => {
        const service = await kube.get<KubernetesObject & { status?: { conditions?: { type: string; status: string }[] } }>(ref("APIService", "v1beta1.external.metrics.k8s.io"));
        return service?.status?.conditions?.some(({ type, status }) => type === "Available" && status === "True") || undefined;
      }, 300_000);
      // What each uses, as the metrics server measures it, against the floor's budget of 0.5 GiB for both.
      const used = await until("every controller measured", async () => {
        const measured = await Promise.all(controllers.map(async (controller) => {
          const [pod] = await kube.list<KubernetesObject & { containers?: { usage?: { memory?: string } }[] }>("PodMetrics", {
            namespace: NAMESPACE,
            labelSelector: `app.kubernetes.io/component=${controller}`,
          });
          return pod?.containers?.reduce((sum, { usage }) => sum + memoryBytes(usage?.memory ?? "0"), 0);
        }));
        return measured.every((bytes) => bytes !== undefined) ? measured as number[] : undefined;
      }, 300_000);
      controllers.forEach((controller, index) => t.diagnostic(`${controller}: ${Math.round((used[index] ?? 0) / 2 ** 20)} MiB`));
      assert.ok(used.reduce((sum, bytes) => sum + bytes, 0) < 0.5 * 2 ** 30, "KEDA and VPA within half a GiB");
    });

    test("KEDA scales a workload from none to one on what it waits on, and back to none once it has waited a while", async () => {
      await kube.apply(deploymentOf("e2e-scaled", 0, pausePod({}, { cpu: "1m", memory: "4Mi" })));
      const scaledObject = {
        apiVersion: "keda.sh/v1alpha1",
        kind: "ScaledObject",
        metadata: { name: "e2e-scaled", namespace: SCALING },
        spec: {
          scaleTargetRef: { name: "e2e-scaled" },
          minReplicaCount: 0,
          maxReplicaCount: 1,
          pollingInterval: 5,
          cooldownPeriod: 15,
          // A pod of this label is what the workload waits on.
          triggers: [{ type: "kubernetes-workload", metadata: { podSelector: "e2e-demand=yes", value: "1" } }],
        },
      };
      await kube.apply(scaledObject);
      const replicas = async () => (await kube.get<V1Deployment>(ref("Deployment", "e2e-scaled", SCALING)))?.status?.readyReplicas ?? 0;
      const demand = pausePod({ "e2e-demand": "yes" }, { cpu: "1m", memory: "4Mi" });
      await kube.apply({ apiVersion: "v1", kind: "Pod", ...demand, metadata: { ...demand.metadata, name: "e2e-demand", namespace: SCALING } });
      await until("the workload woken", async () => ((await replicas()) === 1 ? true : undefined), 180_000);
      await kube.remove(ref("Pod", "e2e-demand", SCALING));
      await until("the workload asleep again", async () => ((await kube.get<V1Deployment>(ref("Deployment", "e2e-scaled", SCALING)))?.spec?.replicas === 0 ? true : undefined), 180_000);
    });

    test("VPA resizes a workload's pod in place, without restarting it, under runc and under gVisor", async (t) => {
      // Requests far under what VPA recommends at the least, so it resizes them at once: it may
      // have by the time the pod is first read, so a resize is told from these, not from that read.
      const asked = { cpu: "1m", memory: "4Mi" };
      const sized = (name: string, runtimeClassName?: string) => [
        deploymentOf(name, 1, pausePod({ "app.kubernetes.io/part-of": "alasio" }, asked, runtimeClassName)),
        {
          apiVersion: "autoscaling.k8s.io/v1",
          kind: "VerticalPodAutoscaler",
          metadata: { name, namespace: SCALING, labels: { "app.kubernetes.io/part-of": "alasio" } },
          spec: {
            targetRef: { apiVersion: "apps/v1", kind: "Deployment", name },
            updatePolicy: { updateMode: "InPlace", minReplicas: 1 },
            resourcePolicy: { containerPolicies: [{ containerName: "pause", minAllowed: { cpu: "5m", memory: "16Mi" }, controlledValues: "RequestsOnly" }] },
          },
        },
      ];
      for (const object of [...sized("e2e-sized-runc"), ...sized("e2e-sized-gvisor", "gvisor")]) await kube.apply(object);
      await kube.awaitReady([ref("Deployment", "e2e-sized-runc", SCALING), ref("Deployment", "e2e-sized-gvisor", SCALING)], "5 minutes");
      /** The pod of `name`'s Deployment: its uid, its container's restarts, and its memory request. */
      const podOf = async (name: string) => {
        const [pod] = await kube.list<V1Pod>("Pod", { namespace: SCALING, labelSelector: `app=${name}` });
        return {
          uid: pod?.metadata?.uid,
          restarts: pod?.status?.containerStatuses?.[0]?.restartCount,
          memory: pod?.spec?.containers[0]?.resources?.requests?.["memory"],
          resize: JSON.stringify(pod?.status?.conditions?.filter(({ type }) => type.startsWith("PodResize")) ?? []),
        };
      };
      const names = ["e2e-sized-runc", "e2e-sized-gvisor"];
      const befores = await Promise.all(names.map(podOf));
      for (const [index, name] of names.entries()) {
        const before = befores[index] ?? assert.fail(name);
        const resized = await until(`${name}'s pod resized`, async () => {
          const now = await podOf(name);
          return now.uid !== before.uid || now.memory !== asked.memory ? now : undefined;
        }, 600_000);
        t.diagnostic(`${name}: requests ${asked.memory} to ${resized.memory}, restarts ${resized.restarts}, ${resized.resize}`);
        assert.deepEqual([resized.uid, resized.restarts], [before.uid, 0], `${name}'s pod resized in place, not recreated or restarted`);
        assert.ok(memoryBytes(resized.memory ?? "0") >= 16 * 2 ** 20, resized.memory);
      }
    });

    test("a minute's burst of a workload's memory among its steady use sets no request, as VPA's recommender takes the 90th percentile of each hour's peak (here each half minute's), where each day's would", async (t) => {
      const recommender = await kube.get<V1Deployment>(ref("Deployment", componentName("vpa-recommender"), NAMESPACE));
      const template = recommender?.spec?.template ?? assert.fail("no recommender of alasio's");
      const args = template.spec?.containers[0]?.args ?? [];
      assert.ok(args.includes("--memory-aggregation-interval=1h") && args.includes("--memory-aggregation-interval-count=192"), args.join(" "));
      // Two recommenders of the suite's own, of its VPAs alone: alasio's, its hour scaled to a
      // half minute, so that a run holds enough of them, its half-life of a day not, which a
      // run's half hour weighs nothing against; and one of upstream's days.
      const kinds = {
        hourly: args.map((arg) => (arg.startsWith("--memory-aggregation-interval=") ? "--memory-aggregation-interval=30s" : arg)),
        daily: args.filter((arg) => !arg.startsWith("--memory-aggregation-interval")),
      };
      const account = "e2e-recommender";
      const image = (await kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE)))?.spec?.template.spec?.containers[0]?.image ?? assert.fail("no image of alasio's");
      // 96 MiB held throughout, and 288 more for a minute, half a minute in, then given back.
      const burst = "const steady = Buffer.alloc(96 << 20, 1); setTimeout(() => { let held = Buffer.alloc(288 << 20, 1); setTimeout(() => { held = null; globalThis.gc(); }, 60_000); }, 30_000); setInterval(() => steady[0]++, 1 << 30);";
      const objects: (KubernetesObject & { kind: KindName; metadata: V1ObjectMeta & { name: string } })[] = [
        { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: account, namespace: SCALING } },
        {
          apiVersion: "rbac.authorization.k8s.io/v1",
          kind: "ClusterRoleBinding",
          metadata: { name: account },
          subjects: [{ kind: "ServiceAccount", name: account, namespace: SCALING }],
          roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "ClusterRole", name: componentName("vpa-recommender") },
        } as KubernetesObject & { kind: "ClusterRoleBinding"; metadata: { name: string } },
        ...Object.entries(kinds).flatMap(([kind, flags]) => [
          {
            apiVersion: "apps/v1",
            kind: "Deployment" as const,
            metadata: { name: `e2e-recommender-${kind}`, namespace: SCALING },
            spec: {
              replicas: 1,
              selector: { matchLabels: { app: `e2e-recommender-${kind}` } },
              template: {
                metadata: { labels: { app: `e2e-recommender-${kind}` } },
                spec: {
                  ...template.spec,
                  serviceAccountName: account,
                  containers: (template.spec?.containers ?? []).map((container) => ({ ...container, args: [...flags, `--recommender-name=e2e-${kind}`, "--recommender-interval=10s", `--vpa-object-namespace=${SCALING}`] })),
                },
              },
            },
          },
          {
            apiVersion: "apps/v1",
            kind: "Deployment" as const,
            metadata: { name: `e2e-burst-${kind}`, namespace: SCALING },
            spec: {
              replicas: 1,
              selector: { matchLabels: { app: `e2e-burst-${kind}` } },
              template: {
                metadata: { labels: { app: `e2e-burst-${kind}` } },
                spec: {
                  securityContext: { runAsNonRoot: true, runAsUser: 1000, runAsGroup: 1000, seccompProfile: { type: "RuntimeDefault" } },
                  containers: [{
                    name: "burst",
                    image,
                    command: ["node", "--expose-gc", "-e", burst],
                    securityContext: { allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] }, readOnlyRootFilesystem: true },
                    resources: { requests: { cpu: "5m", memory: "64Mi" }, limits: { memory: "512Mi" } },
                  }],
                },
              },
            },
          },
          {
            apiVersion: "autoscaling.k8s.io/v1",
            kind: "VerticalPodAutoscaler" as const,
            metadata: { name: `e2e-burst-${kind}`, namespace: SCALING },
            spec: {
              targetRef: { apiVersion: "apps/v1", kind: "Deployment", name: `e2e-burst-${kind}` },
              recommenders: [{ name: `e2e-${kind}` }],
              updatePolicy: { updateMode: "Off" },
              resourcePolicy: { containerPolicies: [{ containerName: "burst", minAllowed: { cpu: "5m", memory: "16Mi" }, controlledValues: "RequestsOnly" }] },
            },
          },
        ]),
      ];
      try {
        for (const object of objects) await kube.apply(object);
        await kube.awaitReady(Object.keys(kinds).flatMap((kind) => [ref("Deployment", `e2e-recommender-${kind}`, SCALING), ref("Deployment", `e2e-burst-${kind}`, SCALING)]), "5 minutes");
        // The burst over, then thirty half minutes of steady use: its two the top 6% of them,
        // under the 90th percentile; and of the one day, the peak.
        await sleep(90_000 + 15 * 60_000);
        const target = async (kind: string) => {
          const vpa = await kube.get<KubernetesObject & { status?: { recommendation?: { containerRecommendations?: { target?: { memory?: string } }[] } } }>(ref("VerticalPodAutoscaler", `e2e-burst-${kind}`, SCALING));
          const memory = vpa?.status?.recommendation?.containerRecommendations?.[0]?.target?.memory;
          return memory === undefined ? undefined : memoryBytes(memory);
        };
        const [hourly = Number.POSITIVE_INFINITY, daily = 0] = await until("both recommended", async () => {
          const both = [await target("hourly"), await target("daily")];
          return both.every((each) => each !== undefined) ? both as number[] : undefined;
        }, 300_000);
        // What it holds steadily, as the metrics server measures it now.
        const [measured] = await kube.list<KubernetesObject & { containers?: { usage?: { memory?: string } }[] }>("PodMetrics", { namespace: SCALING, labelSelector: "app=e2e-burst-hourly" });
        const steady = memoryBytes(measured?.containers?.[0]?.usage?.memory ?? "0");
        const mib = (bytes: number) => Math.round(bytes / 2 ** 20);
        t.diagnostic(`recommended: ${mib(hourly)} MiB by each half minute's peak, ${mib(daily)} MiB by each day's, of ${mib(steady)} MiB held steadily`);
        assert.ok(daily >= 384 * 2 ** 20, "by each day's peak, the burst sets the request");
        assert.ok(steady >= 96 * 2 ** 20 && hourly >= steady && hourly <= steady * 1.15 * 1.25, "by each hour's, what it holds steadily, with VPA's margin, does");
      } finally {
        for (const object of objects.toReversed()) await kube.remove(ref(object.kind, object.metadata.name, object.metadata.namespace)).catch(() => {});
      }
    });

    test("a turn holds alasio's pod busy until it ends, its session's pod bound throughout", async () => {
      const volumeId = await newSession("none");
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      const alasioPod = await kube.runningPod(NAMESPACE, RELEASE);
      const bound = await sessionPod(volumeId);
      await tg.say("wait 30");
      await until("alasio's pod busy", async () => ((await labelledBusy(NAMESPACE, alasioPod)) ? true : undefined), 60_000);
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER, 120_000);
      await until("alasio's pod no longer busy", async () => (!(await labelledBusy(NAMESPACE, alasioPod)) ? true : undefined), 60_000);
      // Bound, as the gateway keeps it until its release: of its binding, and kept on its node.
      const now = await sessionPod(volumeId);
      assert.equal(now.metadata?.uid, bound.metadata?.uid);
      assert.equal(now.metadata?.annotations?.["karpenter.sh/do-not-disrupt"], "true");
    });

    test("alasio may change no more of a pod than its busy label and annotations, of its own namespace's its own alone, and nothing of its sessions, which are the gateway's", async () => {
      const volumeId = await newSession("none");
      const session = (await sessionPod(volumeId)).metadata?.name ?? "";
      const grafana = await kube.runningPod(NAMESPACE, componentName("grafana"));
      const imageOf = async (namespace: string, name: string) => (await kube.get<V1Pod>(ref("Pod", name, namespace)))?.spec?.containers[0]?.image;
      const images = [await imageOf(SESSIONS, session), await imageOf(NAMESPACE, grafana)];
      const merged = "application/merge-patch+json";
      const patched = "application/json-patch+json";
      const pod = (namespace: string, name: string) => `/api/v1/namespaces/${namespace}/pods/${name}`;
      // An image the API server lets a pod's container be changed to, but for the policy.
      const otherImage = [{ op: "replace", path: "/spec/containers/0/image", value: "registry.k8s.io/pause:3.10.1" }];
      // Of its own namespace's pods, its own alone: not the floor's beside it, nor its own but for its busy label.
      const busyLabel = (busy: boolean) => ({ metadata: { labels: { "alasio.dev/busy": busy ? "true" : null } } });
      const own = await kube.runningPod(NAMESPACE, RELEASE);
      assert.equal(await asAlasio("PATCH", pod(NAMESPACE, grafana), merged, busyLabel(true)), 422);
      assert.equal(await asAlasio("PATCH", pod(NAMESPACE, grafana), patched, otherImage), 422);
      assert.equal(await asAlasio("PATCH", pod(NAMESPACE, own), merged, busyLabel(false)), 200);
      assert.equal(await asAlasio("PATCH", pod(NAMESPACE, own), merged, { metadata: { labels: { "app.kubernetes.io/component": "other" } } }), 422);
      // Of its sessions, nothing: their pods, Secrets and Jobs are none of its.
      assert.equal(await asAlasio("PATCH", pod(SESSIONS, session), merged, busyLabel(true)), 403);
      assert.equal(await asAlasio("PATCH", pod(SESSIONS, session), patched, otherImage), 403);
      const made = { apiVersion: "v1", kind: "Pod", metadata: { name: "e2e-made" }, spec: { containers: [{ name: "bayma", image: "busybox" }] } };
      assert.equal(await asAlasio("POST", `/api/v1/namespaces/${SESSIONS}/pods`, "application/json", made), 403);
      const token = { apiVersion: "v1", kind: "Secret", metadata: { name: "e2e-bayma-token" }, type: "Opaque", data: { token: "dG9rZW4=" } };
      assert.equal(await asAlasio("POST", `/api/v1/namespaces/${SESSIONS}/secrets`, "application/json", token), 403);
      const job = { apiVersion: "batch/v1", kind: "Job", metadata: { generateName: "e2e-borrowed-" }, spec: { template: { spec: { restartPolicy: "Never", serviceAccountName: componentName("keda-operator"), containers: [{ name: "x", image: "busybox" }] } } } };
      assert.equal(await asAlasio("POST", `/apis/batch/v1/namespaces/${NAMESPACE}/jobs`, "application/json", job), 403);
      assert.deepEqual([await imageOf(SESSIONS, session), await imageOf(NAMESPACE, grafana)], images);
    });

    test("a bound session's pod is not evicted, and is gone once the gateway has released it, as its caller asks", async () => {
      const volumeId = await newSession("none");
      const name = (await sessionPod(volumeId)).metadata?.name ?? "";
      // An eviction, as a drain or a node autoscaler asks one: what the API server said.
      const evict = () => {
        const eviction = { apiVersion: "policy/v1", kind: "Eviction", metadata: { name, namespace: SESSIONS } };
        return kubectl(["create", "--raw", `/api/v1/namespaces/${SESSIONS}/pods/${name}/eviction`, "-f", "-"], JSON.stringify(eviction)).said;
      };
      assert.match(evict(), /disruption budget/u);
      assert.ok(await kube.get<V1Pod>(ref("Pod", name, SESSIONS)), "the session's pod is evicted");
      // Released, as its idleness would release it past releaseAfter, which this shard's is not: its pod deleted by the gateway.
      const released = await gatewayCall(await mainToken(volumeId), "POST", "/release");
      assert.equal(released.status, 204, released.said);
      await until("the session's pod gone, released", async () => ((await kube.get(ref("Pod", name, SESSIONS))) === null ? true : undefined), 180_000);
    });

    test("a node's drain waits until the session bound there is released, once its turn has ended, then drains", { skip: AGENTS < 2 && "a drain of the cluster's one node stops all of it" }, async () => {
      const volumeId = await newSession("none");
      const node = (await sessionPod(volumeId)).spec?.nodeName ?? "";
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("wait 60");
      await until("alasio's pod busy", async () => ((await labelledBusy(NAMESPACE, await kube.runningPod(NAMESPACE, RELEASE))) ? true : undefined), 60_000);
      // kubectl drain refuses a node holding a bound pod at once, unless forced, as a bound pod is its ReplicaSet's no more.
      const selector = `${BINDING_LABEL}=${keyHash(sessionKey(volumeId))}`;
      const began = Date.now();
      const unforced = await onNode(`${CLUSTER}-server-0`, `kubectl drain ${node} --pod-selector=${selector} --delete-emptydir-data --timeout=60s`).then(() => "drained", (error: unknown) => String(error));
      assert.match(unforced, /cannot delete Pods that declare no controller \(use --force to override\)/u);
      assert.ok(Date.now() - began < 30_000, `the unforced drain took ${Date.now() - began} ms to refuse`);
      // Forced, of the session's bound pod alone, as the node's other pods are not this test's.
      let drained = 0;
      const draining = onNode(`${CLUSTER}-server-0`, `kubectl drain ${node} --pod-selector=${BINDING_LABEL}=${keyHash(sessionKey(volumeId))} --force --delete-emptydir-data --timeout=600s`).then((said) => {
        drained = Date.now();
        return said;
      });
      try {
        await sleep(20_000);
        assert.equal(drained, 0, "the drain waits while the turn runs");
        assert.ok(await boundPodOf(volumeId), "the session's pod is evicted");
        await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER, 120_000);
        const answered = Date.now();
        // Released, as its idleness would release it past releaseAfter, which this shard's is not.
        assert.equal((await gatewayCall(await mainToken(volumeId), "POST", "/release")).status, 204);
        await draining;
        assert.ok(drained >= answered, "the session's pod was drained once its turn had answered");
        assert.equal(await boundPodOf(volumeId), null);
      } finally {
        await draining.catch(() => undefined);
        await onNode(`${CLUSTER}-server-0`, `kubectl uncordon ${node}`);
      }
    });

    test("two Grafanas, one cluster of them, send each alert once", async () => {
      const grafana = await grafanaApi();
      try {
        // Its Alertmanagers' cluster, as its metrics say it, until both are of it.
        let cluster = "";
        await until("both Grafanas in one cluster", async () => {
          const metrics = String((await grafana.api("/metrics")).body);
          cluster = metrics.split("\n").filter((line) => /alertmanager_cluster_|alertmanager_peer_/u.test(line) && !line.startsWith("#")).join("\n");
          return /alertmanager_cluster_members(\{[^}]*\})? 2$/mu.test(cluster) ? true : undefined;
        }, 300_000).catch(async (error: unknown) => {
          console.error(`# Grafana's Alertmanagers' cluster:\n${cluster}`);
          for (const pod of await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: "app.kubernetes.io/component=grafana" })) {
            const logged = (await kube.logs(NAMESPACE, pod.metadata?.name ?? "", "grafana")).split("\n").filter((line) => /cluster|memberlist|gossip|peer/iu.test(line));
            console.error(`# ${pod.metadata?.name}:\n${logged.slice(-40).join("\n")}`);
          }
          throw error;
        });
        await sendFailedTurns();
        // Each user's, and two minutes more, in which a second Grafana's would have come.
        const alerts = await untilAlerted(120_000);
        assert.deepEqual([...alerts.entries()].map(([chat, texts]) => [chat, texts.length]).sort(), [["1001", 1], [String(OTHER_OPERATOR), 1]]);
      } finally {
        grafana.close();
      }
    });

    describe("Grafana, its scale made a range and fixed again", () => {
      const replicas = async () => (await kube.get<V1Deployment>(ref("Deployment", "alasio-grafana", NAMESPACE)))?.spec?.replicas;
      /** Brings alasio up with Grafana's scale `scaling`: the fewest replicas Grafana was given meanwhile. */
      const upScaled = async (scaling: { min: number; max: number }) => {
        const { configFile } = paths();
        const config = JSON.parse(readFileSync(configFile, "utf8"));
        config.install.grafana.scaling = scaling;
        writeFileSync(configFile, JSON.stringify(config));
        let fewest = Number.POSITIVE_INFINITY;
        let applying = true;
        const watching = (async () => {
          while (applying) {
            fewest = Math.min(fewest, (await replicas()) ?? 0);
            await sleep(200);
          }
        })();
        try {
          await alasioOk("up", "--timeout", "20m");
        } finally {
          applying = false;
          await watching;
        }
        return fewest;
      };

      test("keeps its two replicas as KEDA takes them over, and KEDA scales it on its CPU", async () => {
        assert.equal(await upScaled({ min: 2, max: 4 }), 2);
        assert.equal(await replicas(), 2);
        const scaledObject = await until("Grafana's ScaledObject ready", async () => {
          const found = await kube.get<KubernetesObject & { status?: { conditions?: { type: string; status: string }[] } }>(ref("ScaledObject", "alasio-grafana", NAMESPACE));
          return found?.status?.conditions?.some(({ type, status }) => type === "Ready" && status === "True") ? found : undefined;
        }, 180_000);
        assert.ok(scaledObject);
        const hpa = kedaHpa();
        assert.deepEqual(
          [hpa?.spec?.minReplicas, hpa?.spec?.maxReplicas, hpa?.spec?.metrics?.map(({ type, resource }) => [type, resource?.name, resource?.target.averageUtilization]), hpa?.spec?.behavior?.scaleUp?.stabilizationWindowSeconds],
          [2, 4, [["Resource", "cpu", 80]], 180],
        );
      });

      test("ends at its fixed count, which KEDA's scaler, gone first, does not set back", async () => {
        // Above the range's least, toward which KEDA's scaler, were it still there, would take an idle Grafana.
        await upScaled({ min: 3, max: 3 });
        assert.equal(await kube.get(ref("ScaledObject", "alasio-grafana", NAMESPACE)), null);
        assert.equal(kedaHpa(), null);
        await sleep(30_000);
        assert.equal(await replicas(), 3);
      });
    });
  });
}

/** The branch environment the run makes, and its namespaces. */
const BRANCH = "e2e";
const BRANCH_NAMESPACE = `alasio-branch-${BRANCH}`;
const BRANCH_SESSIONS = `${BRANCH_NAMESPACE}-sessions`;
/** The chat, another user's, that main mounts on a folder. */
const FOLDER_CHAT = OTHER_OPERATOR;

/**
 * Main at work, as its operator has it: a session workspace without internet, a file
 * written in it, and a turn on Codex there, in the operator's chat; and, where folder
 * workspaces are on, a folder mounted in another chat, on Codex. The session's volume id.
 */
async function workInMain(): Promise<string> {
  const volumeId = await newSession("none");
  await inSession(volumeId, 'require("fs").writeFileSync("/workspace/proof", "written by main")');
  await tg.say("/service codex");
  await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
  await tg.say("hello");
  await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
  if (HOST_PROFILE) {
    await tg.say("/workspace new e2e-folder", FOLDER_CHAT);
    await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && /e2e-folder/u.test(call.payload.text ?? ""));
    await tg.say("/service codex", FOLDER_CHAT);
    await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && /^Active: Codex$/mu.test(call.payload.text ?? ""));
  }
  return volumeId;
}

/**
 * Makes the run's branch environment by `alasio branch create`, with `overrides` over its
 * installation, and `given`, flags of branch create's besides. Its alasio talks to its own bot's stand-in, which `base` forwards to here,
 * as the command line checks its token with it.
 */
async function createBranch(base: string | undefined, overrides: Record<string, unknown> = {}, ...given: string[]): Promise<void> {
  const work = mkdtempSync(join(tmpdir(), "alasio-e2e-branch-"));
  writeFileSync(join(work, "bot-token"), "456:branch", { mode: 0o600 });
  writeFileSync(join(work, "overrides.json"), JSON.stringify({ ...overrides, alasio: { env: { TELEGRAM_API_ROOT: urlOf(TELEGRAM_BRANCH) } } }));
  await alasioOkWith({ TELEGRAM_API_ROOT: base }, "branch", "create", BRANCH, "--bot-token-file", join(work, "bot-token"), "--overrides", join(work, "overrides.json"), ...given);
}

/** Runs `sql` on alasio's database in `namespace` (main's, or a branch's), as the compute's own superuser, in its pod: what psql printed. */
async function onDatabase(namespace: string, sql: string): Promise<string> {
  const pod = await kube.runningPod(namespace, "alasio-neon-compute");
  return (await kube.execOk(namespace, pod, ["psql", "-h", "127.0.0.1", "-p", "55433", "-U", "cloud_admin", "-d", "alasio", "-Atc", sql], { container: "compute" })).trim();
}

/** Calls neon-control's API in its pod with the stack's admin token: what it answered. */
async function neonControl(path: string): Promise<string> {
  const pod = await kube.runningPod(NAMESPACE, "alasio-neon-control");
  const token = await kube.secret(NAMESPACE, "alasio-branches", "control-token");
  return kube.execOk(NAMESPACE, pod, ["curl", "-sS", "-H", "@-", `http://127.0.0.1:8080${path}`], { container: "neon-control", stdin: `authorization: Bearer ${token}\n` });
}

/** Runs main's lake's daily maintenance pass now, as its CronJob does on its schedule, and checks that what it logged it did `passes`. */
async function maintained(what: string, passes: (line: string) => boolean): Promise<void> {
  const logged = await runCronJob(componentName("lake-maintenance"));
  assert.ok(logged.split("\n").some((line) => line.includes('"message":"maintained"') && passes(line)), `main's lake's maintenance ${what}: it logged ${logged}`);
}

if (inShard("agents")) {
  describe("conversations' harnesses, in pools of their own", () => {
    let session: string;

    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor((call) => call.method === "setMyCommands", 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
    });

    /** The pods of alasio's namespace bound to a conversation's harness, but those being deleted. */
    const harnessPods = async (): Promise<V1Pod[]> =>
      (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: BINDING_LABEL })).filter(({ metadata }) =>
        metadata?.annotations?.["alasio.dev/binding-key"]?.startsWith("harness:") && metadata.deletionTimestamp === undefined
      );
    /** The one pod bound to the operator's conversation's harness, once there is one. */
    const harnessPod = async (): Promise<V1Pod> => {
      for (const deadline = Date.now() + 120_000; ; await sleep(1_000)) {
        const [pod, ...others] = await harnessPods();
        assert.deepEqual(others, []);
        if (pod) return pod;
        assert.ok(Date.now() < deadline, "no pod was bound to the conversation's harness");
      }
    };
    /** What alasio's pod logged. */
    const alasioLogged = async () => kube.logs(NAMESPACE, await kube.runningPod(NAMESPACE, RELEASE), "alasio").catch(String);
    /** How many turns the harness of the pod `name` has started, as its Codex runtime logs the first event of each. */
    const turnsStartedOn = async (name: string): Promise<number> =>
      ((await kube.logs(NAMESPACE, name, "harness").catch(() => "")).match(/turn_timing label=first_event .*event_type="turn\.started"/gu) ?? []).length;

    /**
     * The operator's conversation left with no turn running and no prompt held: its turn stopped
     * (/stop) until alasio says none runs, twice in a row, each prompt it asks about meanwhile
     * discarded, as a prompt held keeps its service from being switched, and a turn left running
     * keeps the next prompts from running.
     */
    const settle = async (): Promise<void> => {
      for (let deadline = Date.now() + 5 * 60_000, idle = 0; idle < 2;) {
        assert.ok(Date.now() < deadline, "the conversation was not settled within 5 minutes");
        await tg.say("/stop");
        const got: RecordedCall[] = [];
        for (const answered = Date.now() + 60_000; !got.some(({ payload }) => payload.text === "No active query to stop." || payload.text?.startsWith("Stopping ")); await sleep(500)) {
          assert.ok(Date.now() < answered, "alasio did not answer /stop within 60 s");
          got.push(...(await tg.calls()));
        }
        // What it asks of the prompts it held comes once the turn has ended.
        await sleep(5_000);
        got.push(...(await tg.calls()));
        let discarded = 0;
        for (const button of got.flatMap((call) => tg.buttons(call))) {
          if (button.text !== "Discard" || !("callback_data" in button)) continue;
          await tg.press(button.callback_data);
          discarded += 1;
        }
        idle = got.some(({ payload }) => payload.text === "No active query to stop.") && discarded === 0 ? idle + 1 : 0;
      }
    };
    // A test that failed may leave its turn running, or prompts held, to the tests after it, which would then fail for it
    // alone: the conversation settled after it, the cluster's state said first, as it failed, and what settling fails at
    // only said, so that the failure stays the test's own.
    afterEach(async (t) => {
      if (!failed(t)) return;
      await sayStateOfFailure(t);
      await settle().catch((error: unknown) => t.diagnostic(`the conversation was not settled after the failure: ${error instanceof Error ? error.message : String(error)}`));
    });

    test("a session conversation's turn runs on a pod of its harness's pool, bound to it through the gateway, and the next on the same", async () => {
      session = await newSession("none");
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("hello");
      await tg.waitFor((call) => answered(call));
      const bound = await harnessPod();
      assert.equal(bound.metadata?.labels?.["alasio.dev/pool"], "harness-codex");
      assert.match(bound.metadata?.annotations?.["alasio.dev/binding-key"] ?? "", /^harness:telegram:/u);
      // Its host started free, bound the conversation once its binding was beside it, and reached its rows once the turn's first call gave it their grant.
      assert.match(await kube.logs(NAMESPACE, bound.metadata?.name ?? "", "harness"), /granted telegram:\S+'s rows: wrote back \d+ Codex rollout file\(s\)/u);
      await tg.say("again");
      await tg.waitFor((call) => answered(call));
      assert.equal((await harnessPod()).metadata?.uid, bound.metadata?.uid);
      // alasio status says it bound, idle once its turn ended, as the gateway asked its host.
      const status = (await alasio("status")).stdout;
      assert.match(status, /^ {2}main's bound harnesses:$/mu, status);
      assert.match(status, new RegExp(`^ {4}telegram:\\S+ under Codex: bound to ${bound.metadata?.name ?? ""} of harness-codex for \\S+, idle( for \\S+)?$`, "mu"), status);
      // Its turns' spans, from the pod's Codex, in the lake; and its turns, from the rollouts the pod mirrored, loaded as it woke the lake's loader, as alasio, which writes none of them, does not.
      await untilInLake("span of a pooled Codex's app-server", "select count(*) as n from otel.traces where ServiceName = 'codex-app-server' and SpanName = 'turn/start'");
      await untilInLake("a pooled Codex's turn, loaded as its pod woke the loader", "select count(*) as n from codex.turns", 600_000);
    });

    test("a Codex turn whose app-server runs its pod out of its memory has the app-server alone killed: the turn ends saying so, with the pod's limit, never run again, and its pod serves the next", { timeout: 10 * 60_000 }, async () => {
      // Past the session harness pods' 1536Mi, their default: the turn binds the conversation's pod, as its idle one was let go of since.
      await tg.say("hog 2048");
      const bound = await harnessPod();
      await tg.waitFor((call) => /^Codex did not complete: Codex app-server ran out of its memory \(1536Mi\) and was killed by the kernel$/mu.test(call.payload.text ?? ""), 300_000);
      const after = await harnessPod();
      assert.equal(after.metadata?.uid, bound.metadata?.uid);
      assert.equal(after.status?.containerStatuses?.find(({ name }) => name === "harness")?.restartCount, 0);
      await tg.say("again");
      await tg.waitFor((call) => answered(call));
      assert.equal((await harnessPod()).metadata?.uid, bound.metadata?.uid);
    });

    test("Claude Code's MCP client, given a session's bayma once through the gateway, reaches it across the session's releases and its pod's loss in the same process; a release asked during a call waits for the call to end", { timeout: 20 * 60_000 }, async (t) => {
      const bound = await bindSession(session);
      // Where the pools run gVisor, a release snapshots the session, its REPL with it; elsewhere its files alone outlive it.
      const snapshotted = (await kube.get<V1Pod>(ref("Pod", bound.name, SESSIONS)))?.spec?.runtimeClassName !== undefined;
      const url = `http://${GATEWAY}.${NAMESPACE}.svc.cluster.local:${GATEWAY_PORT}/mcp`;
      const mark = "mcp-release-cut";
      let ended = false;
      const running = inAlasio<ReleaseSeen>("./claude-mcp-release.ts", url, await mainToken(session), mark).finally(() => (ended = true));
      // The pod deleted as the cut call starts, as its mark says, a real loss mid-call. Looked for no more once the script
      // ended, however: 45839900809's ended failing, and the look went on under the tests after, through alasio's pod, until
      // one of them ended that pod and it failed, no pod of alasio's running, a rejection no one handled.
      const lost = (async () => {
        await until("the call to cut to start", async () => (ended || (await gatewayCall(await mainToken(session), "GET", `/workspace/files?path=workspace%2F${mark}`)).status === 200 ? true : undefined), 15 * 60_000);
        assert.ok(!ended, "the script ended before its call to cut started");
        const cutting = await boundPodOf(session);
        assert.ok(cutting, "no pod was bound as the call to cut started");
        await kube.kill(SESSIONS, cutting.name);
        return cutting;
      })();
      const [seen, cut] = await Promise.all([running, lost]);
      // What was attached into the pod lost detached on its node by the node's agent, as no deletion of the pod's was seen.
      await untilDetachedOn(cut.node, SESSIONS, cut.name);
      t.diagnostic(`Claude Code across its session's releases and loss (${snapshotted ? "snapshotted" : "no snapshot"}): ${JSON.stringify(seen)}`);
      assert.equal(seen.pinned, true, "the SDK's own CLI, as alasio pins it");
      assert.ok(seen.wrote.ok, seen.wrote.text);
      assert.equal(seen.released.status, 204);
      // The process's MCP client reaches the session bound anew, its server configured once: its file there, and, snapshotted, its REPL's value in the session it ran in.
      assert.ok(seen.read.ok, seen.read.text);
      assert.match(seen.read.text, /kept through the release/u);
      if (snapshotted) {
        assert.equal(seen.sessionAnew, false, seen.read.text);
        assert.match(seen.read.text, /kept through the release 42/u);
      }
      // A release asked during a call let it end first: answered, then released.
      assert.deepEqual([seen.inFlight.ok, seen.inFlight.releaseStatus, seen.inFlight.releasedAfter], [true, 204, true], JSON.stringify(seen.inFlight));
      assert.match(seen.inFlight.text, /slept/u);
      // After the pod's loss mid-call, the next call reaches the session again, its control taken
      // over first where bayma says a call's connection, snapshotted open, holds it.
      assert.ok(seen.after.ok, `${JSON.stringify(seen.cut)}\n${seen.after.text}`);
      assert.match(seen.after.text, /kept through the release/u);
    });

    test("a pooled Codex turn calls the model through its environment's relay of its login, a component of its own, up as a Codex harness is bound, its token taken there, its pod's own Codex home holding no login", async () => {
      await tg.say("login");
      // Refused nowhere on its way, it finds no login in the run's store, which keeps none: 503, not 401.
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === `${ANSWER}\n\nlogin 503`);
      // By the relay's pod, which KEDA started as the conversation's Codex harness was bound: alasio's has no port for it.
      const relay = await kube.get<V1Deployment>(ref("Deployment", componentName("codex-login"), NAMESPACE));
      assert.ok((relay?.status?.readyReplicas ?? 0) >= 1, `the relay of the Codex login is at ${relay?.status?.readyReplicas ?? 0} ready replicas`);
      const pod = await harnessPod();
      const home = await kube.execOk(NAMESPACE, pod.metadata?.name ?? "", ["sh", "-c", 'test -e "$CODEX_HOME/auth.json" && echo login || echo none'], { container: "harness" });
      assert.equal(home.trim(), "none");
    });

    test("a picture the prompt sends lands in the session's workspace, written through the gateway by the conversation's harness's pod", async () => {
      const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=";
      await throughForward("POST", `${telegram?.base}/control/file`, { fileId: "e2e-picture", content: png });
      await throughForward("POST", `${telegram?.base}/control/message`, { photo: "e2e-picture" });
      await tg.waitFor((call) => answered(call));
      const received = await inSession(session, 'console.log(require("fs").readdirSync("/home/agent/.alasio/received", { recursive: true }).join("\\n"))');
      const [name] = received.split("\n").filter((line) => /\.(jpg|png)$/u.test(line));
      assert.ok(name, `nothing received in the session: ${received}`);
      assert.equal((await inSession(session, `console.log(require("fs").readFileSync("/home/agent/.alasio/received/${name}").toString("base64"))`)).trim(), png);
    });

    test("a zip file the operator sends a session conversation, its agent's code opens, in its session, on Codex", async () => {
      await opensTheZipSent("e2e-session-codex.zip", { answer: ANSWER, token: await mainToken(session), received: RECEIVED_IN_SESSION });
    });

    test("an idle harness is released once its wait has passed, alasio told on its events topic, and the next prompt binds another, its session resumed", { timeout: 15 * 60_000 }, async () => {
      const before = await harnessPod();
      for (const deadline = Date.now() + 10 * 60_000; (await harnessPods()).length > 0; await sleep(5_000)) assert.ok(Date.now() < deadline, "the idle harness was not released");
      for (const deadline = Date.now() + 120_000; !/telegram:\S+'s harness was released \(idle\)/u.test(await alasioLogged()); await sleep(2_000)) {
        assert.ok(Date.now() < deadline, "alasio was not told its harness was released");
      }
      // No Codex harness bound, the relay of the Codex login back at none, as KEDA scales it past its cooldown.
      const relay = ref("Deployment", componentName("codex-login"), NAMESPACE);
      for (const deadline = Date.now() + 5 * 60_000; ((await kube.get<V1Deployment>(relay))?.spec?.replicas ?? 0) > 0; await sleep(5_000)) {
        assert.ok(Date.now() < deadline, "the relay of the Codex login was not scaled to none once no Codex harness was bound");
      }
      await tg.say("back");
      await tg.waitFor((call) => answered(call));
      assert.notEqual((await harnessPod()).metadata?.uid, before.metadata?.uid);
      await untilInLake("resumed thread of a pooled Codex's", "select count(*) as n from otel.traces where ServiceName = 'codex-app-server' and SpanName = 'thread/resume'");
    });

    /** The pod bound to the conversation's harness, bound by a prompt now, as one idle since the last is released within HARNESS_RELEASE_AFTER_SECONDS. */
    const boundNow = async (): Promise<V1Pod> => {
      await tg.say("here");
      await tg.waitFor((call) => answered(call));
      return await harnessPod();
    };

    test("a bound harness's pod deleted is let go of, and the next prompt binds another", async () => {
      const bound = await boundNow();
      await kube.remove(ref("Pod", bound.metadata?.name ?? "", NAMESPACE));
      for (const deadline = Date.now() + 300_000; (await harnessPods()).some(({ metadata }) => metadata?.uid === bound.metadata?.uid); await sleep(2_000)) {
        assert.ok(Date.now() < deadline, "the deleted pod's binding was not let go of");
      }
      await tg.say("after");
      await tg.waitFor((call) => answered(call));
      assert.notEqual((await harnessPod()).metadata?.uid, bound.metadata?.uid);
    });

    test("a pool kept at none ends the free pod its Deployment makes in place of a cold bind's at KEDA's next look, not a cooldown after", { timeout: 15 * 60_000 }, async (t) => {
      const scaler = ref("ScaledObject", "harness-codex", NAMESPACE);
      const pool = ref("Deployment", "harness-codex", NAMESPACE);
      /** The pool's free pods, but those being deleted. */
      const freePods = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: "alasio.dev/free=true,alasio.dev/pool=harness-codex" })).filter(({ metadata }) => metadata?.deletionTimestamp === undefined);
      const bound = await boundNow();
      await kube.patch(scaler, { spec: { minReplicaCount: 0 } });
      try {
        // At none, as no bind waits; then its bound pod let go of, so that the next prompt's bind waits for the pool to be scaled.
        await until("the pool scaled to none", async () => ((await kube.get<V1Deployment>(pool))?.spec?.replicas === 0 ? true : undefined), 6 * 60_000);
        await kube.remove(ref("Pod", bound.metadata?.name ?? "", NAMESPACE));
        await until("the deleted pod's binding let go of", async () => ((await harnessPods()).length === 0 ? true : undefined), 300_000);
        // Each free pod seen from the prompt on, by its name: when it was made, and when it was first seen free no more, claimed or gone.
        const lives = new Map<string, { made: number; ended?: number }>();
        let watching = true;
        const watcher = (async () => {
          for (; watching; await sleep(1_000)) {
            const free = await freePods();
            const now = Date.now();
            for (const { metadata } of free) if (!lives.has(metadata?.name ?? "")) lives.set(metadata?.name ?? "", { made: new Date(metadata?.creationTimestamp ?? now).getTime() });
            for (const [name, life] of lives) if (life.ended === undefined && !free.some(({ metadata }) => metadata?.name === name)) life.ended = now;
          }
        })();
        try {
          await tg.say("cold");
          await tg.waitFor((call) => answered(call));
          assert.notEqual((await harnessPod()).metadata?.uid, bound.metadata?.uid);
          // KEDA's default cooldown would keep the pod made in place of the one bound for 300 s.
          await until("no free pod left in the pool after the cold bind", async () => ((await freePods()).length === 0 ? true : undefined), 60_000);
        } finally {
          watching = false;
          await watcher;
          t.diagnostic(`free pods from the prompt on: ${[...lives].map(([name, { made, ended }]) => `${name} ${ended === undefined ? "still free" : `free no more ${((ended - made) / 1000).toFixed(1)} s after it was made`}`).join("; ") || "none seen"}`);
        }
      } finally {
        // Its free pod again, for the tests after.
        await kube.patch(scaler, { spec: { minReplicaCount: 1 } });
        await until("a free pod of the pool running again", async () => ((await freePods()).some(({ status }) => status?.phase === "Running") ? true : undefined), 300_000);
      }
    });

    test("a pool's free pod has no binding and serves nothing; no one but the gateway reaches a bound one", async () => {
      const free = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: "alasio.dev/free=true,alasio.dev/pool=harness-codex" }))[0];
      assert.ok(free?.status?.podIP, "the pool has no free pod");
      assert.equal(await reachability(inAlasioNode, JSON.stringify(free.status.podIP), 8080), "blocked");
      const bound = await boundNow();
      assert.ok(bound.status?.podIP);
      assert.equal(await reachability(inAlasioNode, JSON.stringify(bound.status.podIP), 8080), "blocked");
    });

    test("what a pooled harness leaves going on reaches its bayma past any caller's token's time, with alasio stopped, its bearer held to its pod's binding", { timeout: 20 * 60_000 }, async () => {
      const bound = await boundNow();
      const later = Math.ceil(TOKEN_TTL_MS / 1000) + 60;
      await tg.say(`bayma later ${later}`);
      await tg.waitFor((call) => answered(call));
      const alasio = ref("Deployment", RELEASE, NAMESPACE);
      await kube.patch(alasio, { spec: { replicas: 0 } });
      try {
        for (const deadline = Date.now() + 180_000; await kube.runningPod(NAMESPACE, RELEASE).then(() => true, () => false); await sleep(2_000)) assert.ok(Date.now() < deadline, "alasio did not stop");
        // Its command running on in the background keeps the pod bound, past the time of every token alasio gave it, as the gateway's watch of the bindings is cut and resumed.
        const name = bound.metadata?.name ?? "";
        // Its logs, read while it is there; it gone, the loop fails at once, naming it, rather than waiting out its deadline.
        const logged = async () => {
          const read = await kube.logs(NAMESPACE, name, "harness").then((logs) => ({ logs }), (error: unknown) => ({ error }));
          if ("logs" in read) return read.logs;
          if (!(await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)))) assert.fail(`the bound pod ${name} is gone, before its command in the background was seen to ask its bayma`);
          throw read.error;
        };
        for (const deadline = Date.now() + (later + 180) * 1000; !/bayma later: \d+/u.test(await logged()); await sleep(5_000)) assert.ok(Date.now() < deadline, `the harness's command in the background never asked its bayma in ${name}`);
        // Its bayma answered it, in the pod bound before alasio stopped, whose logs these are: that pod's
        // binding held all along. Its work just done, it is kept its whole wait from then, as after a turn.
        assert.match(await logged(), /bayma later: 200/u);
        assert.equal((await harnessPod()).metadata?.uid, bound.metadata?.uid, `${name} was let go of as its work in the background ended`);
      } finally {
        await kube.patch(alasio, { spec: { replicas: 1 } });
        for (const deadline = Date.now() + 300_000; !(await kube.runningPod(NAMESPACE, RELEASE).then(() => true, () => false)); await sleep(2_000)) assert.ok(Date.now() < deadline, "alasio did not start again");
      }
    });

    /** The status message of a turn on `harness` as it runs, sent to `chat`, the operator's unless given. */
    const working = (harness: string, chat?: number) =>
      tg.waitFor((call) => call.method === "sendMessage" && new RegExp(`^${harness} is working`, "u").test(call.payload.text ?? "") && (chat === undefined || Number(call.payload.chat_id) === chat));
    /** Whether `call` is a reply of `markdown`, in the chat `chat`, the operator's unless given. */
    const replied = (call: RecordedCall, markdown: string, chat?: number) =>
      call.method === "sendRichMessage" && call.payload.rich_message?.markdown === markdown && (chat === undefined || Number(call.payload.chat_id) === chat);
    /**
     * Sends the zip file `name`, as the operator sends a document, in the chat `chat`, theirs unless
     * given, and, its turn answered with `answer`, opens it by code in the bayma the gateway binds to
     * `token`, the conversation's, in `received`, where its agent's prompt says it is.
     */
    const opensTheZipSent = async (name: string, { chat, answer, token, received }: { readonly chat?: number; readonly answer: string; readonly token: string; readonly received: string }) => {
      // Of one file, note.txt, compressed.
      const zip = "UEsDBBQAAAAIAAAAIV4OOuZXFQAAABMAAAAIAAAAbm90ZS50eHTLL0jNS01RSCvKz1UoyUhVqMosAABQSwECFAMUAAAACAAAACFeDjrmVxUAAAATAAAACAAAAAAAAAAAAAAAgAEAAAAAbm90ZS50eHRQSwUGAAAAAAEAAQA2AAAAOwAAAAAA";
      await tg.calls();
      await throughForward("POST", `${telegram?.base}/control/file`, { fileId: name, content: zip });
      await throughForward("POST", `${telegram?.base}/control/message`, { document: { fileId: name, name }, ...(chat === undefined ? {} : { chatId: chat, userId: chat }) });
      await tg.waitFor((call) => replied(call, answer, chat));
      const [opened, ...others] = await inAlasio<FolderUnzipped>("./folder-repl.ts", "unzip", GATEWAY_MCP, token, received, name);
      assert.ok(opened, `${name} is not in ${received}, as the agent's code sees it`);
      assert.deepEqual(others, []);
      assert.deepEqual(opened.files, { "note.txt": "opened from the zip" });
      return opened.path;
    };
    /** Says `prompt` to a turn running, and steers it into the turn, as the operator chooses Steer for it. */
    const steer = async (prompt: string) => {
      await tg.say(prompt);
      await tg.choose(/^Steer$/u);
    };

    test("a message to a running turn is steered into it, and one queued runs as a turn of its own once it ended, both on the conversation's pod", { timeout: 15 * 60_000 }, async () => {
      const bound = await boundNow();
      await tg.calls();
      await tg.say("wait 600");
      await working("Codex");
      await steer("also the docs");
      await tg.waitFor((call) => call.method === "editMessageText" && call.payload.text === "Sent as guidance to the active Codex turn.");
      await steer("finish now");
      await tg.waitFor((call) => replied(call, `${ANSWER}\n\nsteered: also the docs\n\nsteered: finish now`));
      // Queued as it runs: answered as a turn of its own after it, as it was said.
      await tg.calls();
      await tg.say("wait 600");
      await working("Codex");
      await tg.say("queued after");
      await tg.choose(/^Queue$/u);
      await steer("finish now");
      // Each reply, which may come together, the queued one's after the steered turn's.
      const [steered, queued] = await tg.waitForEach([(call) => replied(call, `${ANSWER}\n\nsteered: finish now`), (call) => answered(call)]);
      assert.ok(steered && queued && steered.at <= queued.at, "the queued message was answered before the turn it was queued behind");
      assert.equal((await harnessPod()).metadata?.uid, bound.metadata?.uid);
    });

    test("a session pool's Codex runs with no environment of its own, so no shell, apply_patch or view_image, and its pod reaches neither Telegram nor a session's pod but through the gateway", async () => {
      const bound = await boundNow();
      await tg.calls();
      await tg.say("tools");
      await tg.waitFor((call) => replied(call, `${ANSWER}\n\ntools: ${SESSION_FS_ENVIRONMENTS_TOML.trim()}`));
      const name = bound.metadata?.name ?? "";
      // Each probe answers exactly "open" or "blocked", an exec that fails or says nothing asked again, never taken for either.
      const reaches = (host: string, port: number) => reachability(inContainer(NAMESPACE, name, "harness"), JSON.stringify(host), port);
      const telegramAt = new URL(urlOf(TELEGRAM));
      const target = await sessionPod(session);
      const sessionPodIp = target.status?.podIP ?? "";
      assert.ok(sessionPodIp, "the session's pod has no address");
      const [toTelegram, toSession] = [await reaches(telegramAt.hostname, Number(telegramAt.port || 443)), await reaches(sessionPodIp, 7290)];
      if (toTelegram !== "blocked" || toSession !== "blocked") {
        // What let it through, said as it did: the pods, as the API server has them now, and what the node's rules held then;
        // and what the session's bayma answered it, which takes the gateway's bearer alone.
        const [now, pod] = [await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)), await kube.get<V1Pod>(ref("Pod", target.metadata?.name ?? "", SESSIONS))];
        const said = (each: V1Pod | null | undefined) =>
          `${each?.metadata?.namespace}/${each?.metadata?.name} at ${each?.status?.podIP}, made ${each?.metadata?.creationTimestamp}, ready since ${each?.status?.conditions?.find(({ type }) => type === "Ready")?.lastTransitionTime}, labelled ${JSON.stringify(each?.metadata?.labels)}`;
        const [harnessIp, node] = [now?.status?.podIP ?? "", now?.spec?.nodeName ?? ""];
        const rules = await onNode(node, [
          "sysctl net.bridge.bridge-nf-call-iptables 2>&1",
          `iptables-save -t filter 2>&1 | grep -nE '${harnessIp}[/ ]|${sessionPodIp}[/ ]|${name}|${target.metadata?.name}|^:KUBE' | head -200`,
          `ipset list 2>&1 | grep -nE 'Name:|^${harnessIp}( |$)|^${sessionPodIp}( |$)' | head -200`,
        ].join("; echo ----; ")).catch(String);
        const answered = await kube.execOk(NAMESPACE, name, ["node", "-e", `fetch("http://${sessionPodIp}:7290/status",{signal:AbortSignal.timeout(3000)}).then(r=>console.log(r.status),e=>console.log(String(e)))`], { container: "harness" }).catch(String);
        assert.fail(`${name} reached ${toTelegram === "blocked" ? "" : `Telegram (its probe answered "${toTelegram}"), `}${toSession === "blocked" ? "" : `the session's pod's port 7290 (its probe answered "${toSession}"), whose bayma answered its /status ${answered.trim()}, `}which its network policies refuse it:\n${said(now)}\n${said(pod)}\nthe rules of ${node}:\n${rules}`);
      }
    });

    test("a conversation's harness reaches no part of the object store behind its gateways, on any port, nor the gateways' gRPC port", async () => {
      const name = (await boundNow()).metadata?.name ?? "";
      const addressOf = async (pod: string) => (await kube.get<V1Pod>(ref("Pod", pod, NAMESPACE)))?.status?.podIP ?? assert.fail(`${pod} has no address`);
      const gateway = await kube.runningPod(NAMESPACE, componentName("seaweedfs"));
      const parts = [["seaweedfs-master", 9333], ["seaweedfs-master", 19333], ["seaweedfs-volume", 8080], ["seaweedfs-volume", 18080], ["seaweedfs-filer", 8888], ["seaweedfs-filer", 18888]] as const;
      for (const [pod, port] of [[gateway, 18333] as const, ...parts.map(([part, port]) => [`${componentName(part)}-0`, port] as const)]) {
        assert.equal(await reachability(inContainer(NAMESPACE, name, "harness"), JSON.stringify(await addressOf(pod)), port), "blocked", `${pod}:${port}`);
      }
    });

    test("an instance killed mid-turn has its turn run again once, on another, the chat told so", { timeout: 15 * 60_000 }, async () => {
      const bound = await boundNow();
      const name = bound.metadata?.name ?? "";
      const startedBefore = await turnsStartedOn(name);
      await tg.calls();
      await tg.say("wait 600");
      await working("Codex");
      // Killed once its turn runs there: the turn's status says it works before its pod is given it, and a pod killed
      // before is no loss, the turn started on the pod bound anew instead (../../src/harness/pooled-host.ts).
      await until("the turn started on its pod", async () => ((await turnsStartedOn(name)) > startedBefore ? true : undefined), 120_000);
      await kube.kill(NAMESPACE, name);
      // Told so, and its recovery prompt answered on a pod of its own, once, which may come together.
      const [, recovered] = await tg.waitForEach([
        (call) => call.method === "editMessageText" && call.payload.text === "Codex's harness was lost during this turn; it runs again on another.",
        (call) => answered(call),
      ]);
      assert.notEqual((await harnessPod()).metadata?.uid, bound.metadata?.uid);
      await sleep(60_000);
      const after = (await tg.calls()).filter((call) => call.method === "sendRichMessage");
      assert.deepEqual(after, [], `alasio replied again after ${JSON.stringify(recovered?.payload.rich_message?.markdown)}`);
      // What was written for the pod killed, its binding, removed from its node by the node's agent, as no deletion of the pod's was seen.
      await untilDetachedOn(bound.spec?.nodeName ?? "", NAMESPACE, name);
    });

    test("an upgrade of alasio and of its harness pools' template, run during a turn, leaves the bound pod running it to its end; the next binding is of the new template", { timeout: 40 * 60_000 }, async () => {
      const bound = await boundNow();
      await tg.calls();
      await tg.say("wait 1800");
      await working("Codex");
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      config.install.alasio.env = { ...config.install.alasio.env, ALASIO_E2E_TEMPLATE: "upgraded" };
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
      const pool = await kube.get<V1Deployment>(ref("Deployment", "harness-codex", NAMESPACE));
      assert.ok(pool?.spec?.template.spec?.containers[0]?.env?.some(({ name, value }) => name === "ALASIO_E2E_TEMPLATE" && value === "upgraded"), "the pool's template is not the new one");
      // The turn's pod as it was, of the template before, bound throughout.
      const during = await harnessPod();
      assert.equal(during.metadata?.uid, bound.metadata?.uid);
      assert.equal(during.spec?.containers[0]?.env?.some(({ name }) => name === "ALASIO_E2E_TEMPLATE"), false);
      await steer("finish now");
      await tg.waitFor((call) => replied(call, `${ANSWER}\n\nsteered: finish now`), 600_000);
      // Released once idle, the next prompt binds a pod of the new template.
      for (const deadline = Date.now() + 10 * 60_000; (await harnessPods()).length > 0; await sleep(5_000)) assert.ok(Date.now() < deadline, "the idle harness was not released");
      const next = await boundNow();
      assert.ok(next.spec?.containers[0]?.env?.some(({ name, value }) => name === "ALASIO_E2E_TEMPLATE" && value === "upgraded"), "the next binding is not of the new template");
    });

    test("a prompt's session workspace, released, is bound again beside its turn, whichever tool it calls", { timeout: 15 * 60_000 }, async () => {
      const released = await gatewayCall(await mainToken(session), "POST", "/release");
      assert.equal(released.status, 204, released.said);
      await until("the session released", async () => ((await boundPodOf(session)) === null ? true : undefined), 300_000);
      await tg.calls();
      await tg.say("bayma bound soon");
      // Bound by the turn's start alone, which does not wait for it: what the turn asks binds nothing itself, the gateway answering 409 while it is bound to no pod.
      await tg.waitFor((call) => replied(call, `${ANSWER}\n\nbayma bound: 200`));
    });

    test("a background task of a session conversation's Claude reports as a turn of its own once its turn ended, and Claude runs confined to bayma there", { timeout: 15 * 60_000 }, async () => {
      await tg.calls();
      await tg.say("/service claude");
      await tg.waitFor((call) => /^Active: Claude$/mu.test(call.payload.text ?? ""));
      await tg.say("background 30");
      await tg.waitFor((call) => replied(call, CLAUDE_ANSWER));
      // Bound in Claude's pool, as the Codex pod it leaves is let go of.
      const inClaudes = () => until("a pod of Claude's pool bound to the conversation", async () => (await harnessPods()).find(({ metadata }) => metadata?.labels?.["alasio.dev/pool"] === "harness-claude"), 120_000);
      const bound = await inClaudes();
      await tg.waitFor((call) => replied(call, BACKGROUND_REPORT), 300_000);
      // Its pod held through its work in the background.
      assert.equal((await inClaudes()).metadata?.uid, bound.metadata?.uid);
      await tg.say("options");
      const options = await tg.waitFor((call) => call.method === "sendRichMessage" && (call.payload.rich_message?.markdown ?? "").startsWith(`${CLAUDE_ANSWER}\n\noptions: `));
      const started = JSON.parse((options.payload.rich_message?.markdown ?? "").slice(`${CLAUDE_ANSWER}\n\noptions: `.length)) as { tools: string[] | null; settingSources: string[] | null; strictMcpConfig: boolean; mcpServers: string[] };
      assert.deepEqual([started.tools, started.settingSources, started.strictMcpConfig, started.mcpServers], [[...SESSION_FS_CLAUDE_TOOLS], [], true, ["bayma"]]);
      // A zip file sent it, its code opens in its session, as Codex's does.
      await opensTheZipSent("e2e-session-claude.zip", { answer: CLAUDE_ANSWER, token: await mainToken(session), received: RECEIVED_IN_SESSION });
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
    });

    test("a folder conversation's harness runs in a host pool, as the operator, its first tool call finding its folder's bayma bound, its Claude with the operator's memory and skills and its own file tools in the folder; switched to a session workspace, it is bound in a session pool", { skip: !HOST_PROFILE && "folder workspaces are for a single node", timeout: 20 * 60_000 }, async () => {
      const { home } = paths();
      const folder = "e2e-harness-folder";
      /** The pod bound to the folder chat's conversation's harness, once there is one. */
      const folderChatPod = () =>
        until("a pod bound to the folder chat's harness", async () =>
          (await harnessPods()).find(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"]?.endsWith(`:${FOLDER_CHAT}`)), 120_000);
      await tg.calls();
      await tg.say(`/workspace new ${folder}`, FOLDER_CHAT);
      await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && new RegExp(folder, "u").test(call.payload.text ?? ""));
      await tg.say("/service codex", FOLDER_CHAT);
      await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && /^Active: Codex$/mu.test(call.payload.text ?? ""));
      await tg.say("bayma bound", FOLDER_CHAT);
      await tg.waitFor((call) => replied(call, `${ANSWER}\n\nbayma bound: 200`, FOLDER_CHAT));
      const codex = await folderChatPod();
      assert.equal(codex.metadata?.labels?.["alasio.dev/pool"], "harness-folder-codex");
      assert.equal(codex.spec?.securityContext?.runAsUser, HOST_USER);
      // A zip file sent it is in the operator's home on the machine, theirs alone, where the folder's bayma, a pod of its own, opens it.
      const received = join(home, ".alasio/received");
      const sent = await opensTheZipSent("e2e-folder-codex.zip", { chat: FOLDER_CHAT, answer: ANSWER, token: await mainKeyToken(`folder:codex:telegram:${FOLDER_CHAT}`), received });
      // Asked as the operator, as the test's own user may be another, who may not read there.
      const whose = await kube.execOk(NAMESPACE, codex.metadata?.name ?? "", ["stat", "-c", "%u %a", received, sent], { container: "harness" });
      assert.deepEqual(whose.trim().split("\n"), [`${HOST_USER} 700`, `${HOST_USER} 600`]);
      // The operator's memory and a skill of theirs, in their Claude config, written as them, through their home the pod has.
      const config = join(home, ".claude");
      await kube.execOk(NAMESPACE, codex.metadata?.name ?? "", ["sh", "-c", `mkdir -p '${config}/skills/e2e-skill' && printf '%s\\n' 'Remembered by the e2e operator.' >'${config}/CLAUDE.md'`], { container: "harness" });
      await tg.say("tools", FOLDER_CHAT);
      await tg.waitFor((call) => replied(call, `${ANSWER}\n\ntools: local`, FOLDER_CHAT));
      await tg.say("/service claude", FOLDER_CHAT);
      await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && /^Active: Claude$/mu.test(call.payload.text ?? ""));
      await tg.say("options", FOLDER_CHAT);
      const options = await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && (call.payload.rich_message?.markdown ?? "").startsWith(`${CLAUDE_ANSWER}\n\noptions: `));
      const started = JSON.parse((options.payload.rich_message?.markdown ?? "").slice(`${CLAUDE_ANSWER}\n\noptions: `.length)) as { tools: string[] | null; disallowedTools: string[] | null; settingSources: string[] | null };
      assert.equal(started.tools, null);
      assert.deepEqual([...(started.disallowedTools ?? [])].sort(), ["Bash", "Glob", "Grep", "Monitor"]);
      // No setting sources named, so the CLI reads each of its own, the operator's user settings among them.
      assert.equal(started.settingSources, null, JSON.stringify(started));
      const claude = await folderChatPod();
      assert.equal(claude.metadata?.labels?.["alasio.dev/pool"], "harness-folder-claude");
      await opensTheZipSent("e2e-folder-claude.zip", { chat: FOLDER_CHAT, answer: CLAUDE_ANSWER, token: await mainKeyToken(`folder:claude:telegram:${FOLDER_CHAT}`), received });
      await tg.say("memory", FOLDER_CHAT);
      await tg.waitFor((call) => replied(call, `${CLAUDE_ANSWER}\n\nmemory: Remembered by the e2e operator.; skills: e2e-skill`, FOLDER_CHAT));
      await tg.say("edit e2e-note written in the folder", FOLDER_CHAT);
      await tg.waitFor((call) => replied(call, `${CLAUDE_ANSWER}\n\nedited e2e-note`, FOLDER_CHAT));
      assert.equal(readFileSync(join(home, folder, "e2e-note"), "utf8"), "written in the folder");
      assert.equal(statSync(join(home, folder, "e2e-note")).uid, HOST_USER);
      // Switched to a session workspace: bound in a session pool.
      await tg.say("/workspace", FOLDER_CHAT);
      await tg.choose(/New empty workspace/u);
      await tg.choose(/No internet/u);
      // Said in the answer to the press, which names no chat, as a new session's is (newSession).
      await tg.waitFor((call) => /Created and mounted session workspace/u.test(call.payload.text ?? ""));
      await tg.say("hello", FOLDER_CHAT);
      await tg.waitFor((call) => replied(call, CLAUDE_ANSWER, FOLDER_CHAT));
      assert.equal((await folderChatPod()).metadata?.labels?.["alasio.dev/pool"], "harness-claude");
    });

    test("on the host target, which promotes them, a folder chat's message, delivered to the webhook intake, promotes its folder instance, let go, ahead of its turn, which finds it bound; and, the gateway started again, the chat's first message promotes it by the hint the gateway recorded", { skip: TARGET !== "host" && "chats are promoted on the host target alone, as the box has them", timeout: 20 * 60_000 }, async (t) => {
      const folder = "e2e-harness-folder";
      const key = `folder:claude:telegram:${FOLDER_CHAT}`;
      /** The pods of the chat's folder instance, but those being deleted. */
      const instancePods = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/pool=folder" }))
          .filter(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"] === key && metadata.deletionTimestamp === undefined).map(({ metadata }) => metadata?.name ?? "");
      const promotedLine = (line: string) => line.includes(`promoted ${key}, of chat ${FOLDER_CHAT} of `);
      /** Lets the chat's folder instance go, as alasio folder restart does, and an upgrade, until its pod is gone. */
      const letGo = async () => {
        assert.match(await alasioOk("folder", "restart", `telegram:${FOLDER_CHAT}`), /its folder instance of [^\n]+ is let go/u);
        await until("the folder instance let go", async () => ((await instancePods()).length === 0 ? true : undefined), 15 * 60_000);
      };
      /** A message of the chat that runs no turn promotes its instance, made ahead; its turn, next, finds it bound: one pod. */
      const promotedAhead = async (what: string) => {
        const seen = (await gatewayLogs()).filter(promotedLine).length;
        await tg.say("/service", FOLDER_CHAT);
        const line = await until(what, async () => {
          const lines = (await gatewayLogs()).filter(promotedLine);
          return lines.length > seen ? lines.at(-1) : undefined;
        }, 180_000);
        t.diagnostic(line);
        const into = /, into ([a-z0-9-]+)/u.exec(line)?.[1];
        assert.ok(into, line);
        await tg.say("hello", FOLDER_CHAT);
        await tg.waitFor((call) => replied(call, CLAUDE_ANSWER, FOLDER_CHAT));
        assert.deepEqual(await instancePods(), [into]);
      };
      // Back in its folder, under Claude: its turn tells the gateway its folder instance, which the gateway records.
      await tg.calls();
      await tg.say(`/workspace ${folder}`, FOLDER_CHAT);
      await tg.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && new RegExp(folder, "u").test(call.payload.text ?? ""));
      await tg.say("hello", FOLDER_CHAT);
      await tg.waitFor((call) => replied(call, CLAUDE_ANSWER, FOLDER_CHAT));
      await until("the chat's folder instance recorded", async () =>
        (await kube.list("Lease", { namespace: HOST_NAMESPACE, labelSelector: "alasio.dev/folder-hint=true" })).some(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"] === key) ? true : undefined, 60_000);
      await letGo();
      await promotedAhead("the promote of the folder chat's instance");
      // Claimed by its turn: never released at its hold's end as one no bind claimed.
      await sleep(150_000);
      assert.ok(!(await gatewayLogs()).some((line) => line.includes(`released ${key}, promoted `)), "the promoted folder instance was released as unclaimed");
      // Let go, then the gateway started again, knowing no chat's hint in memory: the chat's first message promotes it all the same.
      await letGo();
      const gateway = ref("Deployment", GATEWAY, NAMESPACE);
      const gateways = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("sandbox-gateway")) });
      try {
        await kube.patch(gateway, { spec: { replicas: 0 } });
        await until("no gateway left", async () => ((await gateways()).length === 0 ? true : undefined), 300_000);
      } finally {
        await kube.patch(gateway, { spec: { replicas: 1 } });
        await until("a gateway ready again", async () => ((await gateways()).some((pod) => !pod.metadata?.deletionTimestamp && pod.status?.conditions?.some(({ type, status }) => type === "Ready" && status === "True")) ? true : undefined), 300_000);
      }
      await promotedAhead("the promote after the gateway started again");
      assert.ok(!(await gatewayLogs()).some((line) => line.includes(`the promote of chat ${FOLDER_CHAT} of `) && line.includes(": no-hint, ")), "the folder chat's message said no-hint");
    });
  });

  // Here, where the run's conversations' harnesses are let go of once idle, so nothing keeps alasio awake but what waits.
  describe("alasio, its scale made a range from none and fixed again", () => {
    /**
     * Each alasio's log as its pod had it last, kept every 2 s while these tests run, as a pod
     * deleted, as a rollout deletes the old ones, takes its log with it: by the pod's name.
     */
    const alasioLogs = new Map<string, string>();
    let keepingLogs: Promise<void> = Promise.resolve();
    let keeping = false;
    before(async () => {
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      keeping = true;
      keepingLogs = (async () => {
        while (keeping) {
          // Asked as the loop goes, so that a failure to list, however it comes, is one round's alone.
          const pods = await Promise.resolve().then(() => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("alasio")) })).catch(() => []);
          for (const pod of pods) {
            const name = pod.metadata?.name ?? "";
            const logged = await Promise.resolve().then(() => kube.logs(NAMESPACE, name, "alasio")).catch(() => "");
            if (logged.length >= (alasioLogs.get(name)?.length ?? 0)) alasioLogs.set(name, logged);
          }
          await sleep(2_000);
        }
      })();
    });

    after(async () => {
      keeping = false;
      await keepingLogs;
      telegram?.close();
    });

    // A test that failed says, as it failed, what the operator's conversation was then, by its
    // rows of the store's, and what each alasio logged, of those gone too: what drove it, and how
    // each of its prompts came to be answered, or not, from the update that brought it on, as
    // the intake wrote it to the log and an alasio kept it and its message, to its job and turn.
    afterEach(async (t) => {
      if (!failed(t)) return;
      const said = [
        ["prompt_jobs", "select row_to_json(row) from state.prompt_jobs row where conversation_id = 'telegram:1001' order by seq"],
        ["turns", "select row_to_json(row) from state.turns row where id = 'telegram:1001'"],
        ["conversation_workers", "select row_to_json(row) from state.conversation_workers row where conversation_id = 'telegram:1001'"],
        ["telegram_updates, the last 12", "select json_build_object('update_id', update_id, 'received_at', received_at, 'processed_at', processed_at, 'chat', payload->'message'->'chat'->>'id', 'message_id', payload->'message'->>'message_id', 'text', payload->'message'->>'text') from state.telegram_updates order by update_id desc limit 12"],
        ["messages in, the last 12", "select json_build_object('transport_message_id', transport_message_id, 'text', text, 'created_at', created_at) from state.messages where conversation_id = 'telegram:1001' and direction = 'in' order by created_at desc limit 12"],
      ] as const;
      for (const [what, query] of said) {
        const rows = await onDatabase(NAMESPACE, query).catch((error: unknown) => `not read: ${String(error)}`);
        console.error(`# state.${what} of telegram:1001 as the test failed:\n${rows}`);
      }
      for (const [name, logged] of alasioLogs) console.error(`# what ${name} logged, its last 200 lines:\n${logged.split("\n").slice(-200).join("\n")}`);
    });

    const alasioDeployment = () => kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE));
    /** Brings alasio up with its scale `scaling`, KEDA letting it sleep `cooldownSeconds` after nothing waited. */
    const upScaled = async (scaling: { min: number; max: number }, cooldownSeconds = 300) => {
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      config.install.alasio.scaling = scaling;
      config.install.alasio.cooldownSeconds = cooldownSeconds;
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
    };
    /** How many calls the stand-in has recorded: the mark of what is sent after. */
    const callsMark = async () => ((await (await fetch(`${telegram?.base}/control/calls`)).json()) as CallsListing).total;
    /** How many of the operator's prompts were answered since `mark`. */
    const answeredSince = async (mark: number) =>
      ((await (await fetch(`${telegram?.base}/control/calls?since=${mark}`)).json()) as CallsListing).calls.filter((call) => answered(call)).length;
    /** Says a prompt as the operator and waits until it is answered, the `count`th answer since `mark`. */
    const askAnswered = async (mark: number, count: number, timeoutMs = 300_000) => {
      await tg.say("hello");
      await until(`answer ${count}`, async () => ((await answeredSince(mark)) >= count ? true : undefined), timeoutMs);
    };

    /** How long a prompt sent as a rollout ends, the old alasios stopping still, may take to be answered: a take over of its conversation, and its turn. */
    const PROMPT_AS_ROLLED_OUT_MS = 90_000;
    /** The alasios' pods there are, stopping or not. */
    const allAlasioPods = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("alasio")) });
    /** The alasios' pods that run now, none of them stopping. */
    const alasioPods = async () =>
      (await allAlasioPods()).filter(({ metadata, status }) => status?.phase === "Running" && !metadata?.deletionTimestamp).map(({ metadata }) => metadata?.name ?? "");
    /** The pod of the alasio whose worker drives the operator's conversation, as its claim's holder says. */
    const driving = async () => (await onDatabase(NAMESPACE, "select split_part(holder, '/', 1) from state.conversation_workers where conversation_id = 'telegram:1001'")).trim();

    test("two alasios answer each of a chat's prompts once, as an update rolls a new one out beside each old, its conversation driven by one of the old, then by one of the new", { timeout: 40 * 60_000 }, async () => {
      await upScaled({ min: 2, max: 2 });
      await until("two alasios ready", async () => (((await alasioDeployment())?.status?.readyReplicas ?? 0) === 2 ? true : undefined), 600_000);
      assert.deepEqual((await alasioDeployment())?.spec?.strategy, { type: "RollingUpdate", rollingUpdate: { maxSurge: 1, maxUnavailable: 0 } });
      await tg.say("/service codex");
      await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
      const mark = await callsMark();
      for (let count = 1; count <= 3; count += 1) await askAnswered(mark, count);
      const old = await alasioPods();
      const before = await driving();
      assert.ok(old.length === 2 && old.includes(before), `driven by ${before}, of ${old.join(", ")}`);
      // How long each old one took to stop, from when it was told to (its deletion) until it was gone.
      const stops = new Map<string, { told?: number; gone?: number }>(old.map((name) => [name, {}]));
      let watching = true;
      const watched = (async () => {
        while (watching) {
          const pods = await allAlasioPods();
          for (const [name, stop] of stops) {
            const pod = pods.find(({ metadata }) => metadata?.name === name);
            if (pod?.metadata?.deletionTimestamp && stop.told === undefined) stop.told = Date.now();
            if (!pod && stop.gone === undefined) stop.gone = Date.now();
          }
          await sleep(500);
        }
      })();
      // Rolled out as the prompts go on, each conversation then driven by the alasio that takes its claim.
      const rolling = alasioOk("restart");
      for (let count = 4; count <= 6; count += 1) await askAnswered(mark, count, 600_000);
      await rolling;
      // One more as the rollout ends, the old perhaps stopping still: answered within its bound, as
      // an alasio told to stop lets go of its claims at once (src/codex/worker-claims.ts).
      const asked = Date.now();
      await askAnswered(mark, 7, PROMPT_AS_ROLLED_OUT_MS);
      const answeredIn = Date.now() - asked;
      await until("the old alasios gone", async () => ([...stops.values()].every(({ gone }) => gone !== undefined) ? true : undefined), 600_000);
      watching = false;
      await watched;
      console.log(`# the prompt as the rollout ended answered in ${answeredIn} ms; the old alasios stopped in ${[...stops].map(([name, { told = 0, gone = 0 }]) => `${name} ${gone - told} ms`).join(", ")}`);
      const after = await driving();
      const now = await alasioPods();
      assert.ok(!old.includes(after) && now.includes(after), `driven by ${before}, then by ${after}, of ${now.join(", ")}`);
      // Each once: none run again by the other, or by the new.
      await sleep(30_000);
      assert.equal(await answeredSince(mark), 7);
    });

    test("KEDA lets alasio sleep once nothing waited for its cooldown, and wakes it on an update, which it answers once", { timeout: 40 * 60_000 }, async () => {
      await upScaled({ min: 0, max: 2 }, 30);
      // Once its conversations' harnesses are let go of, idle, and nothing else waits on it.
      await until("alasio asleep", async () => ((await alasioDeployment())?.spec?.replicas === 0 ? true : undefined), 20 * 60_000);
      const mark = await callsMark();
      await askAnswered(mark, 1, 10 * 60_000);
      assert.ok(((await alasioDeployment())?.spec?.replicas ?? 0) >= 1);
      await sleep(30_000);
      assert.equal(await answeredSince(mark), 1);
    });

    test("ends at one, of a fixed count again, which KEDA no longer scales, an update stopping the old before the new", { timeout: 30 * 60_000 }, async () => {
      await upScaled({ min: 1, max: 1 });
      assert.equal(await kube.get(ref("ScaledObject", RELEASE, NAMESPACE)), null);
      await until("one alasio ready", async () => {
        const deployment = await alasioDeployment();
        return deployment?.spec?.replicas === 1 && deployment.status?.readyReplicas === 1 ? true : undefined;
      }, 600_000);
      assert.deepEqual((await alasioDeployment())?.spec?.strategy, { type: "Recreate" });
      await askAnswered(await callsMark(), 1);
    });
  });
}

if (inShard("branches")) {
  describe("branch environments", () => {
    let branchTelegram: Forward | undefined;
    let branch: ReturnType<typeof operator>;
    let volumeId: string;
    /** Main's sandbox service, as it ran before the branch was made. */
    let mainService: string[];

    before(async () => {
      telegram = await forward(TELEGRAM);
      branchTelegram = await forward(TELEGRAM_BRANCH);
      tg = operator(telegram.base);
      branch = operator(branchTelegram.base);
      await tg.waitFor(asksWhoItsBotIs, 300_000).catch(() => {});
    });

    after(() => {
      telegram?.close();
      branchTelegram?.close();
    });

    test("main works in a session workspace on Codex, and in a folder in another chat, which the branch inherits", async () => {
      volumeId = await workInMain();
    });

    test("alasio branch create makes the branch, serving its own bot, and main's lake keeps its files while it is", async () => {
      mainService = await mainSandboxService();
      const started = Date.now();
      // Its compute sleeps after a minute idle.
      await createBranch(branchTelegram?.base, { neon: { compute: { suspendAfter: "1m" } } });
      console.error(`# the branch ran ${((Date.now() - started) / 1000).toFixed(1)}s after alasio branch create was run`);
      // Its bot's menu set by branch create, as it registers the bot.
      await branch.waitFor((call) => call.method === "setMyCommands", 300_000);
      assert.match(await alasioOk("branch", "list"), new RegExp(`^${BRANCH}: a branch of main, \\d+m old, made by alasio \\S+, its alasio ready, `, "mu"));
      await maintained("kept the files for the branch", (line) => line.includes(`"keptFilesFor":["${BRANCH}"]`));
    });

    test("main's sandbox gateway binds the branch's sessions in the branch's own pools, by the branch's own key, and nothing of main's sandbox service restarted", async () => {
      assert.equal((await servesBranch(BRANCH)).status, 409);
      assert.deepEqual(await bindInBranch(BRANCH), { namespace: BRANCH_SESSIONS });
      assert.deepEqual(await mainSandboxService(), mainService);
    });

    test("a turn on the branch goes on in main's conversation in a fork of its workspace, which main made, and nothing of main's changes", async () => {
      const messages = await onDatabase(NAMESPACE, "select count(*) from state.messages");
      const mounted = await onDatabase(NAMESPACE, "select working_directory from state.conversations where id = 'telegram:1001'");
      assert.equal(mounted, `sessionfs:${volumeId}`);
      await tg.calls();
      await branch.say("again");
      await branch.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      // Forked into the branch's own sessions, under the same id, with main's files, bound in the branch's own pools.
      const bound = await boundPodOf(volumeId, BRANCH_SESSIONS);
      assert.ok(bound, `the branch's ${volumeId} is bound to no pod of its own pools`);
      const inBranch = (code: string) => kube.execOk(BRANCH_SESSIONS, bound.name, ["node", "-e", code], { container: "bayma" });
      // Its pod is labelled as it is claimed, and its workspace attached after, which the turn, whose Codex runs nothing in it, waits for not.
      await until("the branch's workspace attached to its pod", async () => (await inBranch('process.stdout.write(String(require("fs").existsSync("/workspace/.")))')) === "true" ? true : undefined, 120_000);
      assert.equal(await inBranch('process.stdout.write(require("fs").readFileSync("/workspace/proof", "utf8"))'), "written by main");
      await inBranch('require("fs").writeFileSync("/workspace/proof", "written by the branch")');
      assert.equal(await inSession(volumeId, 'process.stdout.write(require("fs").readFileSync("/workspace/proof", "utf8"))'), "written by main");
      // Main's database, and its bot, as they were.
      assert.equal(await onDatabase(NAMESPACE, "select count(*) from state.messages"), messages);
      assert.equal(await onDatabase(NAMESPACE, "select working_directory from state.conversations where id = 'telegram:1001'"), mounted);
      // Nothing of the branch's turn through main's bot: no reply, and no status message of a turn,
      // nor an edit of one. Main's bot goes on with its own meanwhile (its deliveries looked at
      // every five minutes, Grafana's alerts to its operator), which are not the branch's.
      assert.deepEqual((await tg.calls()).filter(deliversATurn), []);
      // The branch's database has the turn main's does not.
      assert.ok(Number(await onDatabase(BRANCH_NAMESPACE, "select count(*) from state.messages")) > Number(messages));
    });

    test("the branch's lake loader sleeps while the branch is idle, and a turn on the branch wakes it, which loads it", async () => {
      const loader = ref("Deployment", componentName("lake-loader"), BRANCH_NAMESPACE);
      const replicas = async () => (await kube.get<V1Deployment>(loader))?.spec?.replicas ?? 0;
      for (const deadline = Date.now() + 600_000; (await replicas()) > 0; await sleep(10_000)) {
        if (Date.now() > deadline) assert.fail("the branch's lake loader never went to sleep");
      }
      await branch.say("and again");
      await branch.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
      const loaded = async () => {
        const [pod] = (await kube.list<V1Pod>("Pod", { namespace: BRANCH_NAMESPACE, labelSelector: "app.kubernetes.io/component=lake-loader" })).filter(({ status }) => status?.phase === "Running");
        return pod?.metadata?.name ? (await kube.logs(BRANCH_NAMESPACE, pod.metadata.name, "loader").catch(() => "")).includes('"message":"loaded"') : false;
      };
      for (const deadline = Date.now() + 300_000; !(await loaded()); await sleep(3000)) {
        if (Date.now() > deadline) assert.fail("the branch's lake loader did not wake and load for the turn");
      }
    });

    test("alasio lake reconcile --branch reconciles the branch's lake against its own catalog, as a Job in its namespace, and finds it whole", async () => {
      assert.deepEqual((await alasioOk("lake", "reconcile", "--branch", BRANCH)).trim().split("\n"), ["the lake lost no file"]);
      assert.equal(await kube.get(ref("Job", componentName("lake-reconcile"), BRANCH_NAMESPACE)), null);
    });

    test("the branch's credentials are its own: main's compute takes neither its password nor its compute's token", async () => {
      const passwordOf = async (namespace: string) => decodeURIComponent(new URL(await kube.secret(namespace, "alasio-database", "url")).password);
      const compute = await kube.runningPod(NAMESPACE, "alasio-neon-compute");
      // By the pod's address, as alasio connects, not the loopback compute_ctl trusts.
      const loginWith = async (password: string) => (await kube.execOk(NAMESPACE, compute, [
        "sh",
        "-c",
        'PGPASSWORD="$1" psql -h "$(hostname -i | cut -d" " -f1)" -p 55433 -U alasio -d alasio -Atc "select current_user" 2>/dev/null || echo refused',
        "sh",
        password,
      ])).trim();
      assert.deepEqual([await loginWith(await passwordOf(NAMESPACE)), await loginWith(await passwordOf(BRANCH_NAMESPACE))], ["alasio", "refused"]);
      const control = await kube.runningPod(NAMESPACE, "alasio-neon-control");
      const specStatus = async (id: string, token: string) => (await kube.execOk(NAMESPACE, control, [
        "node",
        "-e",
        'fetch("http://127.0.0.1:8080/compute/api/v2/computes/" + process.argv[1] + "/spec", { headers: { authorization: "Bearer " + process.argv[2] } }).then((r) => process.stdout.write(String(r.status)))',
        "--",
        id,
        token,
      ])).trim();
      const branchToken = await kube.secret(BRANCH_NAMESPACE, "alasio-neon-compute", "NEON_CONTROL_PLANE_TOKEN");
      assert.deepEqual([await specStatus(`branch-${BRANCH}`, branchToken), await specStatus("alasio", branchToken)], ["200", "403"]);
    });

    test("the branch's telemetry is in main's lake, tagged with the branch", async () => {
      await untilInLake("trace of the branch's alasio", `select count(*) as n from otel.traces where ServiceName = 'alasio' and ResourceAttributes['alasio.branch'] = '${BRANCH}'`);
    });

    test("a folder workspace main mounted is refused on the branch, saying why, and so is mounting one", { skip: !HOST_PROFILE && "folder workspaces are for a single node" }, async () => {
      await branch.say("hi", FOLDER_CHAT);
      await branch.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && /hit an error: This is the branch environment e2e, .* A folder is this machine's own files/u.test(call.payload.text ?? ""));
      await branch.say("/workspace e2e-folder", FOLDER_CHAT);
      await branch.waitFor((call) => Number(call.payload.chat_id) === FOLDER_CHAT && /^This is the branch environment e2e, .* A folder is this machine's own files/mu.test(call.payload.text ?? ""));
    });

    test("the branch's alasio, compute, read replica and lake's loader, while it loads, fit the run's cluster, as the metrics server measures them", async () => {
      const deadline = Date.now() + 300_000;
      let measured: readonly (KubernetesObject & { containers?: { usage?: { memory?: string } }[] })[] = [];
      // Its alasio, compute and read replica, and its loader where it is awake.
      const running = async () => (await kube.list<V1Pod>("Pod", { namespace: BRANCH_NAMESPACE })).filter(({ status }) => status?.phase === "Running").length;
      for (; Date.now() < deadline; await sleep(10_000)) {
        measured = await kube.list("PodMetrics", { namespace: BRANCH_NAMESPACE }).catch(() => []);
        if (measured.length >= 3 && measured.length >= (await running())) break;
      }
      const pods = await kube.list<V1Pod>("Pod", { namespace: BRANCH_NAMESPACE });
      for (const { metadata, containers } of measured) {
        const node = pods.find((pod) => pod.metadata?.name === metadata?.name)?.spec?.nodeName;
        console.error(`# measured: ${metadata?.name} on ${node} uses ${containers?.map(({ usage }) => usage?.memory).join(" + ")}`);
      }
      assert.ok(measured.length >= 3, "the metrics server measured the branch's pods");
      if (AGENTS === 0) assert.equal(new Set(pods.map((pod) => pod.spec?.nodeName)).size, 1);
    });

    test("the branch's compute sleeps once nothing has had a session on it for its minute, and its first connection, through main's proxy, wakes it", async () => {
      // Its alasio and its lake's loader stopped, which hold sessions on it, the loader's scaler paused at none.
      await kube.patch(ref("ScaledObject", "alasio-lake-loader", BRANCH_NAMESPACE), { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": "0" } } });
      for (const name of ["alasio", "alasio-lake-loader"]) await kube.patch(ref("Deployment", name, BRANCH_NAMESPACE), { spec: { replicas: 0 } });
      const compute = ref("Deployment", "alasio-neon-compute", BRANCH_NAMESPACE);
      // Asleep once its sleep is through: scaled to none, and its pod gone, which serves on
      // until it is, so a connection meanwhile reaches the pod its sleep is stopping.
      const asleep = async () => {
        const deployment = await kube.get<V1Deployment>(compute);
        if (deployment?.spec?.replicas !== 0) return false;
        return (await kube.list<V1Pod>("Pod", { namespace: BRANCH_NAMESPACE, labelSelector: selectorOf(deployment.spec.selector.matchLabels ?? {}) })).length === 0;
      };
      const deadline = Date.now() + 300_000;
      while (!(await asleep())) {
        assert.ok(Date.now() < deadline, "the branch's compute did not sleep");
        await sleep(5000);
      }
      // With the branch's own credentials, as its alasio connects.
      const proxy = await kube.forward(NAMESPACE, "alasio-neon-proxy", 5432);
      try {
        const url = new URL(await kube.secret(BRANCH_NAMESPACE, "alasio-database", "url"));
        Object.assign(url, { hostname: "127.0.0.1", port: String(proxy.port) });
        const started = Date.now();
        const client = new pg.Client({ connectionString: url.toString(), connectionTimeoutMillis: 60_000 });
        await client.connect();
        try {
          const { rows } = await client.query<{ messages: number }>("select count(*)::int as messages from state.messages");
          console.error(`# the branch's compute woke in ${Date.now() - started} ms`);
          assert.ok(rows[0] && rows[0].messages > 0);
        } finally {
          await client.end();
        }
      } finally {
        proxy.close();
      }
      assert.equal((await kube.get<V1Deployment>(compute))?.spec?.replicas, 1);
    });

    test("alasio branch delete refuses while a workspace of the branch's sessions is bound, and with --force leaves nothing of the branch, its workspaces deleted, and main's lake maintenance deletes files again", async () => {
      const { branches } = JSON.parse(await neonControl("/branches")) as { branches: { name: string; timelineId: string }[] };
      const timeline = branches.find(({ name }) => name === BRANCH)?.timelineId;
      assert.ok(timeline);
      // Its session's workspace bound, as its alasio, stopped since, would bind it.
      await bindBranchSession(BRANCH, volumeId);
      const refused = await alasio("branch", "delete", BRANCH);
      assert.notEqual(refused.code, 0, refused.stdout);
      assert.match(refused.stderr, new RegExp(`its sessions?'s? workspaces? [^\\n]*\\b${volumeId}\\b[^\\n]* bound; --force deletes it all the same`, "u"));
      assert.ok(await kube.get(ref("Namespace", BRANCH_SESSIONS)));
      // Its bot told to deliver nowhere, as the branch's stand-in is told.
      await alasioOkWith({ TELEGRAM_API_ROOT: branchTelegram?.base }, "branch", "delete", BRANCH, "--force");
      assert.equal(await alasioOk("branch", "list"), "alasio has no branch environments.\n");
      for (const namespace of [BRANCH_NAMESPACE, BRANCH_SESSIONS]) assert.equal(await kube.get(ref("Namespace", namespace)), null);
      // Nor the policy that held its harness pools' pods to its templates, the cluster's.
      for (const kind of ["ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"] as const) assert.equal(await kube.get(ref(kind, `alasio-harness-pool-pods-${BRANCH}`)), null, kind);
      // Nothing of its sessions' workspaces is left in workspace storage, as each node mounts it.
      for (const agent of (await nodeAgents()).values()) {
        assert.equal(await kube.execOk(NAMESPACE, agent, ["sh", "-c", `ls -A "$0" 2>/dev/null || true`, `${WORKSPACES_ROOT}/${BRANCH_SESSIONS}`], { container: "node-agent" }), "");
      }
      const { tenantId } = JSON.parse(await kube.secret(NAMESPACE, "alasio-neon-root", "secrets.json")) as { tenantId: string };
      const controller = await kube.runningPod(NAMESPACE, "alasio-neon-storage-controller");
      const found = await kube.execOk(NAMESPACE, controller, ["sh", "-c", 'curl -sS -o /dev/null -w "%{http_code}" -H "authorization: Bearer $CONTROL_PLANE_JWT_TOKEN" "$0"', `http://127.0.0.1:1234/v1/tenant/${tenantId}/timeline/${timeline}`]);
      assert.equal(found, "404");
      await maintained("deleted files again", (line) => !line.includes("keptFilesFor"));
      // Main's sandbox gateway serves the branch no more, and nothing of it restarted.
      // Let go of as the gateway finds its environments anew, within its refresh (src/gateway/environments.ts).
      for (const deadline = Date.now() + 120_000; ; await sleep(5000)) {
        const served = await servesBranch(BRANCH);
        if (served.status === 403) {
          assert.match(served.said, new RegExp(`there is no environment ${BRANCH} of sessions`, "u"));
          break;
        }
        // Until then it finds no binding of the branch's, or is forbidden to look for one, its role there gone with the namespace.
        assert.ok(served.status === 409 || (served.status === 503 && served.said.includes("is forbidden")), `${served.status}: ${served.said}`);
        assert.ok(Date.now() < deadline, "main's gateway still serves the deleted branch");
      }
      assert.deepEqual(await mainSandboxService(), mainService);
      // Main goes on as it was.
      await tg.say("and main?");
      await tg.waitFor((call) => call.method === "sendRichMessage" && call.payload.rich_message?.markdown === ANSWER);
    });
  });
}

/** What alasio installs on this machine as the host target, and what its cluster leaves there: none of it is left once it is removed. */
const INSTALLED_HERE = [
  "/usr/local/bin/k3s",
  "/usr/local/bin/k3s-uninstall.sh",
  "/usr/local/lib/alasio",
  "/usr/local/bin/containerd-stargz-grpc",
  "/usr/local/bin/stargz-fuse-manager",
  "/etc/systemd/system/k3s.service",
  "/etc/systemd/system/k3s.service.d",
  "/etc/systemd/system/stargz-snapshotter.service",
  "/etc/containerd-stargz-grpc",
  "/var/lib/containerd-stargz-grpc",
  "/etc/rancher",
  "/var/lib/rancher",
  "/var/lib/kubelet",
  "/var/lib/alasio",
  "/etc/sysctl.d/60-alasio-inotify.conf",
];

if (inShard("wake")) {
  /**
   * A press waking alasio from none, as an operator's of a panel's button it sent awake: answered well within Telegram's expiry of
   * a callback query, undocumented, of about fifteen seconds (ANSWER_WITHIN_MS), every time of SAMPLES, its callback query's answer
   * the wake's first. Each sample's steps said, timed from the press, by when kubelet took each line: the webhook intake's taking
   * it, KEDA's scaling alasio up as its operator logs it, alasio's container's start, its first line, its Telegram app's start,
   * and the answer; and what KEDA's looks at the log's lags cost the log's broker while alasio sleeps, its CPU over a minute of it.
   */
  describe("a press waking alasio from none", () => {
    /** How many presses the gate takes, each from alasio asleep. */
    const SAMPLES = 12;
    /** How soon each must be answered: five seconds within Telegram's expiry, which it does not say. */
    const ANSWER_WITHIN_MS = 10_000;
    /** How long the broker's CPU is watched with alasio asleep, KEDA alone asking it of its groups. */
    const ASLEEP_WATCH_MS = 60_000;
    /**
     * The stack's CronJobs that run every few minutes, JuiceFS's upkeep, whose runs fall within a wake as often as not: one run
     * of each made as the first press is, which pulls none of its images, run on the stack's nodes, where they are already.
     */
    const FREQUENT = [componentName("juicefs-sessions"), componentName("juicefs-dump")];

    /** alasio upped at `scaling`, or the default scale where none: what it is installed with, and what KEDA scales it to. */
    const scaledTo = async (scaling?: { readonly min: number; readonly max: number }) => {
      const { configFile } = paths();
      const config = JSON.parse(readFileSync(configFile, "utf8"));
      if (scaling) config.install.alasio.scaling = scaling;
      else delete config.install.alasio.scaling;
      writeFileSync(configFile, JSON.stringify(config));
      await alasioOk("up", "--timeout", "20m");
    };

    // The gate's alone, the default scale, from none: the suites before read alasio's pod and reach it, as the shard's
    // installation runs one.
    before(async () => {
      await scaledTo();
      telegram = await forward(TELEGRAM);
      tg = operator(telegram.base);
      await tg.waitFor((call) => call.method === "setMyCommands", 300_000).catch(() => {});
    });

    // Held at one again for the suites after, as the shard's installation runs it.
    after(async () => {
      try {
        await scaledTo({ min: 1, max: 1 });
        await until("one alasio ready", async () => {
          const deployment = await alasioDeployment();
          return deployment?.spec?.replicas === 1 && deployment.status?.readyReplicas === 1 ? true : undefined;
        }, 600_000);
      } finally {
        telegram?.close();
      }
    });

    const alasioDeployment = () => kube.get<V1Deployment>(ref("Deployment", RELEASE, NAMESPACE));
    /** alasio's pods, but those being deleted. */
    const alasioPods = async () => (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("alasio")) })).filter(({ metadata }) => !metadata?.deletionTimestamp);
    /** What the stand-in recorded since the `since`th call, and how many in all. */
    const callsOf = async (since = 0) => (await (await fetch(`${telegram?.base}/control/calls?since=${since}`)).json()) as CallsListing;
    /** Up to which update the webhook intake has taken, answering the stand-in's delivery of it once it is in the log. */
    const committed = async () => ((await (await fetch(`${telegram?.base}/control/committed`)).json()) as { updateId: number }).updateId;
    /** The lines of `container` of `pod` from `since`, each with when kubelet took it. */
    const linesOf = async (pod: string, container: string, since: number) =>
      (await kube.logs(NAMESPACE, pod, container, { timestamps: true }).catch(() => "")).split("\n").flatMap((line) => {
        const at = Date.parse(line.slice(0, line.indexOf(" ")));
        return Number.isFinite(at) && at >= since ? [{ at, text: line.slice(line.indexOf(" ") + 1) }] : [];
      });
    /** The CPU the log's broker has used, in seconds, as its pod's cgroup counts it on its node. */
    const brokerCpuSeconds = async () => {
      const pod = await kube.get<V1Pod>(ref("Pod", `${componentName("log")}-0`, NAMESPACE));
      const uid = pod?.metadata?.uid ?? "";
      const node = TARGET === "host" ? "" : pod?.spec?.nodeName ?? "";
      // Its pod's cgroup, named after its uid, with its dashes or, by systemd's driver, underscores.
      const said = await onNode(node, `d=$(find /sys/fs/cgroup -maxdepth 6 -type d \\( -name "*pod${uid}*" -o -name "*pod${uid.replaceAll("-", "_")}*" \\) | head -n 1); sed -n "s/^usage_usec //p" "$d/cpu.stat"`).catch(() => "");
      // Unmeasured, not failed, where its node keeps it otherwise: the gate is the answer's.
      return said.trim() === "" ? Number.NaN : Number(said.trim()) / 1e6;
    };

    /** A run of the CronJob `name` made now, as its schedule makes one: a Job of its template, whose name it is. */
    const fire = async (name: string) => {
      const job = `${name}-wake`;
      const template = (await kube.get<V1CronJob>(ref("CronJob", name, NAMESPACE)))?.spec?.jobTemplate;
      assert.ok(template?.spec, `no CronJob ${name}`);
      const run: V1Job = { apiVersion: "batch/v1", kind: "Job", metadata: { name: job, namespace: NAMESPACE, labels: template.metadata?.labels ?? {} }, spec: template.spec };
      await kube.apply(run);
      return job;
    };
    /** What kubelet said of the images of the Job `job`'s pods, once it has said it of each of their containers. */
    const pulledFor = (job: string) =>
      until(`${job}'s images pulled or found`, async () => {
        const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: `job-name=${job}` });
        const names = new Set(pods.map(({ metadata }) => metadata?.name));
        const containers = pods.flatMap(({ spec }) => [...(spec?.initContainers ?? []), ...(spec?.containers ?? [])]).length;
        const pulled = (await kube.list<CoreV1Event>("Event", { namespace: NAMESPACE })).filter(({ involvedObject, reason }) => reason === "Pulled" && names.has(involvedObject.name)).map(({ message }) => message ?? "");
        return pods.length > 0 && pulled.length >= containers ? pulled : undefined;
      }, 300_000);

    test(`a press is answered within ${ANSWER_WITHIN_MS / 1000} s of it, every time of ${SAMPLES}, alasio woken from none by it`, { timeout: 120 * 60_000 }, async (t) => {
      const samples: number[] = [];
      /** The nodes alasio ran on so far, each sample's. */
      const ranOn = new Set<string>();
      const nodes = (await kube.list<V1Node>("Node")).map(({ metadata }) => metadata?.name ?? "");
      for (let sample = 1; sample <= SAMPLES; sample += 1) {
        // A panel's button, sent awake: /service's Close.
        await tg.calls();
        await tg.say("/service");
        const panel = await tg.waitFor((call) => /^Service$/mu.test(call.payload.text ?? "") && tg.buttons(call).some(({ text }) => text === "Close"));
        const close = tg.buttons(panel).find(({ text }) => text === "Close");
        assert.ok(close && "callback_data" in close, JSON.stringify(panel.payload));
        // Asleep: scaled to none by KEDA once nothing waited for its cooldown, its pod gone.
        await until("alasio asleep", async () => ((await alasioDeployment())?.spec?.replicas === 0 && (await alasioPods()).length === 0 ? true : undefined), 15 * 60_000).catch(async (error: unknown) => {
          // What kept it awake: its ScaledObject, as KEDA reads its triggers, the HPA it made, and the harnesses bound.
          const scaled = await kube.get<KubernetesObject & { spec?: unknown; status?: unknown }>(ref("ScaledObject", RELEASE, NAMESPACE));
          const hpa = await kube.get<KubernetesObject & { status?: unknown }>(ref("HorizontalPodAutoscaler", `keda-hpa-${RELEASE}`, NAMESPACE)).catch(() => null);
          const bound = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: BINDING_LABEL })).map(({ metadata }) => metadata?.annotations?.["alasio.dev/binding-key"]);
          assert.fail(`${error instanceof Error ? error.message : String(error)}: alasio at ${(await alasioDeployment())?.spec?.replicas} replica(s); its ScaledObject ${JSON.stringify({ spec: scaled?.spec, status: scaled?.status })}; its HPA ${JSON.stringify(hpa?.status)}; bound ${JSON.stringify(bound)}`);
        });
        if (sample === 1) {
          // At the polling the installation sets, then at KEDA's five seconds, alasio's ScaledObject patched for a minute: what an
          // environment's looks at the log's lags cost its broker, each environment's ScaledObject asking it of its own groups.
          const scaledObject = ref("ScaledObject", RELEASE, NAMESPACE);
          const brokerAt = async () => {
            const [from, at] = [await brokerCpuSeconds(), Date.now()];
            await sleep(ASLEEP_WATCH_MS);
            return ((await brokerCpuSeconds()) - from) / ((Date.now() - at) / 1000);
          };
          const polling = (await kube.get<KubernetesObject & { spec?: { pollingInterval?: number } }>(scaledObject))?.spec?.pollingInterval;
          const asSet = await brokerAt();
          await kube.patch(scaledObject, { spec: { pollingInterval: 5 } });
          const atFive = await brokerAt().finally(() => kube.patch(scaledObject, { spec: { pollingInterval: polling } }));
          t.diagnostic(`# the log's broker, alasio asleep: ${asSet.toFixed(4)} CPU with KEDA polling alasio's ScaledObject each ${polling} s, ${atFive.toFixed(4)} each 5 s; an environment's polling each ${polling} s costs ${(asSet - atFive).toFixed(4)} CPU more, three ${(3 * (asSet - atFive)).toFixed(4)}`);
        }
        // The last woken onto a node it never ran on, the others cordoned, where the cluster has one: its image there already, held
        // there as on each of alasio's nodes (cli/src/manifests/image-holder.ts), not pulled for the wake.
        const elsewhere = sample === SAMPLES && nodes.some((node) => !ranOn.has(node)) ? [...ranOn] : [];
        for (const node of elsewhere) await kube.patch(ref("Node", node), { spec: { unschedulable: true } });
        const fired = sample === 1 ? await Promise.all(FREQUENT.map(fire)) : [];
        const mark = (await callsOf()).total;
        const taken = await committed();
        const pressed = Date.now();
        await tg.press(close.callback_data);
        const seen: Record<string, number> = {};
        const at = (step: string, when: number) => void (seen[step] ??= (when - pressed) / 1000);
        let answered: number | undefined;
        for (const deadline = pressed + 5 * 60_000; answered === undefined; await sleep(100)) {
          assert.ok(Date.now() < deadline, `the press of sample ${sample} was never answered`);
          if ((await committed()) > taken) at("in the log", Date.now());
          if (((await alasioDeployment())?.spec?.replicas ?? 0) > 0) at("scaled", Date.now());
          answered = (await callsOf(mark)).calls.find((call) => call.method === "answerCallbackQuery")?.at;
        }
        at("answered", answered);
        // What KEDA's operator logged of scaling alasio up, and alasio of its start.
        const operator = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE })).find(({ metadata }) => metadata?.name?.startsWith(componentName("keda-operator")));
        const scaledUp = (await linesOf(operator?.metadata?.name ?? "", "keda-operator", pressed)).find(({ text }) => /ScaleTarget/u.test(text) && /"alasio"/u.test(text));
        if (scaledUp) at("KEDA scaled it", scaledUp.at);
        for (const pod of await alasioPods()) {
          const started = pod.status?.containerStatuses?.find(({ name }) => name === "alasio")?.state?.running?.startedAt;
          if (started) at("container started", new Date(started).getTime());
          const lines = await linesOf(pod.metadata?.name ?? "", "alasio", pressed);
          if (lines[0]) at("first line", lines[0].at);
          const telegramStarted = lines.find(({ text }) => /Starting Telegram/u.test(text));
          if (telegramStarted) at("Telegram started", telegramStarted.at);
        }
        for (const node of elsewhere) await kube.patch(ref("Node", node), { spec: { unschedulable: null } });
        const woken = (await alasioPods())[0];
        const wokenOn = woken?.spec?.nodeName ?? "";
        if (elsewhere.length > 0) {
          assert.ok(!ranOn.has(wokenOn), `woken onto ${wokenOn}, which it ran on before`);
          const pulled = (await kube.list<CoreV1Event>("Event", { namespace: NAMESPACE })).filter(({ involvedObject, reason }) => involvedObject.name === woken?.metadata?.name && reason === "Pulled").map(({ message }) => message ?? "");
          t.diagnostic(`# sample ${sample} woken onto ${wokenOn}, which never ran alasio: ${pulled.join("; ") || "no pull said"}`);
          assert.ok(pulled.every((message) => /already present on machine/u.test(message)), `its image pulled for the wake: ${pulled.join("; ")}`);
        }
        for (const job of fired) {
          const pulled = await pulledFor(job);
          t.diagnostic(`# sample ${sample}, ${job} run as it was pressed: ${pulled.join("; ")}`);
          assert.ok(pulled.every((message) => /already present on machine/u.test(message)), `${job} pulled its images for its run: ${pulled.join("; ")}`);
          await kube.remove(ref("Job", job, NAMESPACE));
        }
        ranOn.add(wokenOn);
        samples.push(answered - pressed);
        const said = `# sample ${sample}: ${Object.entries(seen).sort(([, a], [, b]) => a - b).map(([step, seconds]) => `${step} ${seconds.toFixed(1)} s`).join(", ")}`;
        console.error(said);
        t.diagnostic(said);
      }
      const sorted = [...samples].sort((a, b) => a - b);
      t.diagnostic(`# answered in ${sorted.map((ms) => (ms / 1000).toFixed(1)).join(", ")} s; p50 ${((sorted[Math.floor(sorted.length / 2)] ?? 0) / 1000).toFixed(1)} s, p100 ${((sorted.at(-1) ?? 0) / 1000).toFixed(1)} s`);
      assert.ok(sorted.every((ms) => ms < ANSWER_WITHIN_MS), `answered in ${sorted.map((ms) => (ms / 1000).toFixed(1)).join(", ")} s, past ${ANSWER_WITHIN_MS / 1000} s`);
    });

    test("logs and status say alasio is asleep while it is, since when and what wakes it, and logs prints what the lake keeps of its last run", { timeout: 20 * 60_000 }, async () => {
      const asleep = /^alasio runs no pod: asleep at no replica( since \S+)?, as KEDA lets it while nothing waits for it, woken by what waits on telegram\.main, /mu;
      // Its last run's, which it logged to the lake as it ran: the gate's last press, answered. Asked again until the lake has
      // loaded them, which it does a while after they are sent, and of alasio asleep again where something woke it meanwhile.
      const lastRun = /^Its logs of its last run, since it started at \S+, as the lake keeps them:$/mu;
      const statusAsleep = /^ {2}Deployment alasio\/alasio: asleep at no replica/mu;
      // Its pods all gone, those stopping among them, whose logs `logs` prints while they are there.
      const podsLeft = async () => (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("alasio")) })).length;
      let [logged, status] = ["", ""];
      await until("alasio asleep, and its last run's logs in the lake", async () => {
        if ((await alasioDeployment())?.spec?.replicas !== 0 || (await podsLeft()) > 0) return undefined;
        [logged, status] = [await alasioOk("logs"), await alasioOk("status")];
        return asleep.test(logged) && lastRun.test(logged) && statusAsleep.test(status) ? true : undefined;
      }, 15 * 60_000).catch((error: unknown) => assert.fail(`${error instanceof Error ? error.message : String(error)}, logs last saying:\n${logged}\nand status:\n${status}`));
      assert.match(logged, asleep);
      assert.match(logged, lastRun);
      assert.match(status, statusAsleep);
    });
  });
}

describe("alasio uninstall --purge", { skip: KEEP && "the run keeps the cluster" }, () => {
  test("removes alasio and the cluster on this machine, with all they keep, and keeps the config", async () => {
    const { configFile, kubeconfig, storage } = paths();
    assert.equal(
      await alasioOk("uninstall", "--purge", "--yes"),
      TARGET === "host"
        ? `alasio and k3s on this machine are removed, with gVisor, stargz-snapshotter and all their data; the config at ${configFile} is kept.\n`
        : `alasio and the cluster ${CLUSTER} are removed, with all their data; the config at ${configFile} is kept.\n`,
    );
    assert.ok(!existsSync(storage), `${storage} is left`);
    assert.ok(!existsSync(kubeconfig), `${kubeconfig} is left`);
    assert.ok(existsSync(configFile));
    const status = await alasio("status");
    assert.equal(status.code, 1);
    if (TARGET === "host") {
      assert.equal(status.stdout, "k3s on this machine:\n  not installed\n");
      assert.equal(status.stderr, "alasio: there is no k3s on this machine yet: alasio up installs it\n");
      const left = INSTALLED_HERE.filter((path) => existsSync(path));
      assert.deepEqual(left, [], left.length > 0 ? await onNode("", `ls -laR ${left.join(" ")} 2>&1 | head -50`) : "");
      // Nothing of k3s's, its containerd's or gVisor's runs on, by the executables of what runs.
      const running = "for process in /proc/[0-9]*; do readlink \"$process/exe\" 2>/dev/null; done | grep -E '^(/usr/local/bin/k3s|/usr/local/lib/alasio/gvisor/|/var/lib/rancher/k3s/)' || true";
      assert.equal(await onNode("", running), "");
    } else {
      assert.match(status.stdout, new RegExp(`^cluster ${CLUSTER}, in Docker .*:\n {2}not made\n$`, "u"));
      assert.equal(status.stderr, `alasio: there is no cluster ${CLUSTER} yet: alasio up makes it\n`);
    }
  });
});
