/**
 * What the clusters alasio makes on this machine, in Docker (./docker.ts) and on the
 * machine itself (./host.ts), share of k3s: how kubelet is set, the registries containerd
 * pulls from, the host aliases CoreDNS resolves, containerd's files, which pull images
 * through stargz-snapshotter's daemon and keep the gVisor releases as runtimes, and their
 * RuntimeClasses, nodes ready since they started, the kubeconfig k3s writes made the
 * operator's, and waits for all that.
 */
import { randomUUID } from "node:crypto";
import { dirname, posix } from "node:path";

import { type Cluster, KubeConfig, type User, type V1Node, type V1Pod, type V1RuntimeClass } from "@kubernetes/client-node";
import { Duration, Effect, FileSystem, type PlatformError, Schedule, Schema } from "effect";

import pins from "../../../cluster/node/pins.json" with { type: "json" };
import { ATTACH_MOUNT, ATTACHED_FILES, CONTAINERD, copiesOnWrite, evictsAndReopensFiles, excludesFromRestoreValidation, gvisorDirectory, gvisorHandler, gvisorRuntimeClass, holdsRestoreBulk, recordsWorkingSetAfterSave } from "../../../src/node-agent/names.ts";
import type { KubeApi } from "../kube/api.ts";
import { SNAPSHOTTER, STARGZ_ROOT, STARGZ_SOCKET } from "./stargz.ts";

/** What a cluster's up is given beyond the kubeconfig it writes. */
export interface UpOptions<E> {
  /** Run on the cluster's API before up stops the pods that run on it, as restarting k3s or making a node anew does: nothing unless given. */
  readonly beforeRestart?: Effect.Effect<void, E, KubeApi> | undefined;
}

/** A name the cluster's DNS resolves to an address, as an /etc/hosts line says. */
export interface HostAlias {
  readonly ip: string;
  readonly hostnames: readonly string[];
}

/** A registry's TLS: files in the nodes, and whether its certificate goes unchecked. */
export interface RegistryTls {
  readonly caFile?: string;
  readonly certFile?: string;
  readonly keyFile?: string;
  readonly insecureSkipVerify?: boolean;
}

/**
 * The registries the nodes' containerd pulls from, as k3s's registries.yaml says them:
 * the endpoints that stand for a registry, by its host, in the order they are tried, with
 * how image names are rewritten there; and a registry's TLS, by its host.
 */
export interface Registries {
  readonly mirrors?: Readonly<Record<string, { readonly endpoint: readonly string[]; readonly rewrite?: Readonly<Record<string, string>> }>>;
  readonly configs?: Readonly<Record<string, { readonly tls: RegistryTls }>>;
}

/**
 * How often, in seconds, kubelet reports its node's status though nothing of it changed
 * (KUBELET_CONFIG): as often as it looks at it (its nodeStatusUpdateFrequency, 10 s by
 * default). After its first report, and after one of a change, the next comes up to half of
 * this sooner or later, so k3s's network policy controller starts within some 15 s of beginning
 * to wait for one. A report is a patch of the node's status, a few kilobytes, to the API server.
 */
export const NODE_STATUS_REPORT_SECONDS = 10;

/**
 * What a k3s server is given in its environment: its embedded datastore, kine, gives a
 * compaction's transaction 2 minutes (KINE_COMPACT_TIMEOUT), not 5 seconds. The kine of k3s
 * v1.37 (v0.17.1) runs the transaction's statements without that deadline: a DELETE slower
 * than it, as one is on a disk a sandbox's save is writing to, runs to completion regardless,
 * and its commit then fails on the transaction the deadline rolled back, which ends k3s whole
 * (kine#790). A longer deadline only stops that fatal commit. A k3s whose kine is v0.17.3 or
 * later gives the statements the deadline, which ends such a DELETE instead, and needs none
 * of this.
 */
export const K3S_SERVER_ENV: readonly string[] = ["KINE_COMPACT_TIMEOUT=2m"];

/** Where a node's kubelet config file is, which k3s copies among its own kubelet's (KUBELET_ARGS). */
export const KUBELET_CONFIG_PATH = "/etc/rancher/k3s/kubelet.yaml";

/**
 * What kubelet takes from its config file alone:
 *
 * - a container over its memory's limit has the kernel kill its largest process alone
 *   (singleProcessOOMKill), as a build or a dev server an agent runs in a folder instance or a
 *   harness's pod is, rather than every process in it, as kubelet has the kernel do on cgroup v2
 *   otherwise: the container, its bayma or harness and their REPL sessions, lives on, and the
 *   exec that ran it says it was killed;
 * - its node's status is reported every NODE_STATUS_REPORT_SECONDS whether or not it changed
 *   (nodeStatusReportFrequency), not every 5 minutes. k3s starts its network policy controller,
 *   kube-router, only once the node's Ready condition has been reported since k3s started
 *   (k3s's pkg/agent/netpol), and kubelet reports an unchanged status only that often, its
 *   first report after its own start up to half of it sooner or later; a kubelet that reported
 *   as it started, before the controller looked, has it wait for that next report, 2.5 to 7.5
 *   minutes by default. Until the controller starts, the rules of the pods that ran before k3s
 *   started stay as they were, and a pod started since has none: its network policies are not
 *   in force, and a restore into it is not resumed (src/node-agent/agent.ts), after every start
 *   of k3s, an upgrade's or systemd's after k3s ended.
 */
export const KUBELET_CONFIG = [
  "# kubelet as alasio's cluster runs it, beside what k3s gives it: alasio up writes this file.",
  "apiVersion: kubelet.config.k8s.io/v1beta1",
  "kind: KubeletConfiguration",
  "singleProcessOOMKill: true",
  `nodeStatusReportFrequency: ${NODE_STATUS_REPORT_SECONDS}s`,
  "",
].join("\n");

/**
 * kubelet's settings, as its arguments say them, for a machine the cluster shares with
 * everything else on it:
 *
 * - its disk: kubelet evicts only when the disk is nearly full, and collects unused images
 *   only then, so images in use are not evicted;
 * - its memory: what k3s itself takes (its server, containerd and the containers' shims,
 *   about 1.3 GB) and the system beside it are reserved, so pods are scheduled against
 *   what is left rather than the whole machine; and kubelet evicts pods, those furthest
 *   over their requests first, as agents' small requests put theirs, while 1.5 GiB has
 *   been short for 30 s, each given EVICTION_MAX_POD_GRACE_SECONDS at most to stop in, and
 *   at once while 1 GiB is: before the kernel kills a process of its choosing, as it does
 *   once the machine has none left, whatever else on it, outside the cluster, holds memory
 *   kubelet does not count;
 * - and its config file (KUBELET_CONFIG): what kubelet takes there alone.
 */
/**
 * The longest a pod kubelet evicts while memory has been short for a while (eviction-soft)
 * is given to stop in, of its own grace, which kubelet otherwise cuts to none: a session's
 * sandbox's, its bayma holding its stop for its snapshot as long as its snapshot stop wait
 * says (sessions.snapshots.stopWait, 60 s by default) and then stopping (30 s), among them,
 * so its save is whole.
 */
export const EVICTION_MAX_POD_GRACE_SECONDS = 120;

export const KUBELET_ARGS: readonly string[] = [
  "kube-reserved=cpu=250m,memory=1Gi",
  "system-reserved=cpu=250m,memory=512Mi",
  "eviction-hard=imagefs.available<5%,nodefs.available<5%,memory.available<1Gi",
  "eviction-soft=memory.available<1536Mi",
  "eviction-soft-grace-period=memory.available=30s",
  `eviction-max-pod-grace-period=${EVICTION_MAX_POD_GRACE_SECONDS}`,
  "eviction-minimum-reclaim=imagefs.available=1%,nodefs.available=1%",
  "image-gc-high-threshold=98",
  "image-gc-low-threshold=95",
  `config=${KUBELET_CONFIG_PATH}`,
];

/**
 * `reference` as Docker's references normalize it, as containerd's CRI names the image it
 * pulls: with its registry, docker.io where it names none, and library/ for one of
 * docker.io's own.
 */
export function normalizedReference(reference: string): string {
  const [first = "", ...rest] = reference.split("/");
  if (rest.length > 0 && (first.includes(".") || first.includes(":") || first === "localhost")) return reference;
  return `docker.io/${rest.length > 0 ? reference : `library/${reference}`}`;
}

/**
 * The pods' sandbox image, k3s's own (its --pause-image's default, cluster/node/pins.json's
 * k3s.pauseImage), by the name containerd's CRI pins it by, so that neither kubelet's
 * collection of unused images nor a prune of the node's images deletes it. k3s writes the
 * name it is given as containerd's pinned sandbox image, and the CRI pins an image only where
 * that is the name it pulls by, normalized: k3s's default, "rancher/mirrored-pause:...", pins
 * nothing. Unpinned, it is deleted while pods run on its snapshot, as no container is of it,
 * and pulled again by the next pod onto that snapshot, which containerd fetches no layer of:
 * recorded without its layer's content, which a node whose snapshotter changes cannot make a
 * pod without, as one moved onto stargz-snapshotter's daemon could not. So it is no check of
 * an image's content that keeps a node sound: an image stargz-snapshotter's daemon pulls
 * lazily is recorded without its layers' content by design.
 */
export const SANDBOX_IMAGE = normalizedReference(pins.k3s.pauseImage);

/**
 * The pod annotations containerd passes on to gVisor's runtimes, and drops otherwise:
 * those alasio's fork of gVisor restores a sandbox by, the CPU features its sandboxes are
 * held to, and gVisor's hints for a pod's mounts.
 */
const GVISOR_POD_ANNOTATIONS = ["dev.gvisor.internal.restore.*", "dev.gvisor.internal.cpufeatures", "dev.gvisor.spec.mount.*"];

/**
 * The files of k3s's containerd on a node pulling images through stargz-snapshotter's
 * daemon and running each of gVisor's `releases`, by their paths: the containerd template,
 * k3s's own configuration with the CRI's images pulled through the daemon (./stargz.ts),
 * and a runtime for each release, which runs that release's shim; and each runtime's runsc
 * options, which run that release's runsc, and, where `systemd` runs the machine, place
 * its sandboxes' cgroups through systemd, as kubelet does there; a release at or past
 * `evictsAndReopensFilesSince` (cluster/node/pins.json's) evicts its gofer's cached files
 * before a checkpoint's pause and reopens a restore's in parallel, and one at or past
 * `excludesFromRestoreValidationSince` (pins.json's too) checks none of the files an attach
 * writes anew at every restore; one at or past `holdsRestoreBulkSince` (pins.json's too) reads
 * a restored sandbox's memory it does not touch first only slowly until it has run a while;
 * and, where `copiesOnWriteSince` names a release (the
 * installation's target asks for copy-on-write saves, and pins.json names the first release
 * that takes them), one at or past it takes copy-on-write checkpoints. alasio writes them on
 * the machine (the host target), and puts them into each node's container (the cluster in
 * Docker). Pure, for tests.
 */
export function containerdFiles(
  releases: readonly string[],
  {
    systemd,
    evictsAndReopensFilesSince = pins.gvisor.evictsAndReopensFilesSince,
    excludesFromRestoreValidationSince = pins.gvisor.excludesFromRestoreValidationSince,
    holdsRestoreBulkSince = pins.gvisor.holdsRestoreBulkSince,
    copiesOnWriteSince = "",
  }: { readonly systemd: boolean; readonly holdsRestoreBulkSince?: string; readonly evictsAndReopensFilesSince?: string; readonly excludesFromRestoreValidationSince?: string; readonly copiesOnWriteSince?: string },
): ReadonlyMap<string, string> {
  const optionsPath = (release: string) => `${CONTAINERD}/${gvisorHandler(release)}.toml`;
  const runtime = (release: string) => {
    const table = `plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.${gvisorHandler(release)}`;
    return [
      "",
      `[${table}]`,
      `  runtime_type = "io.containerd.runsc.v1"`,
      `  runtime_path = "${gvisorDirectory(release)}/containerd-shim-runsc-v1"`,
      `  pod_annotations = [${GVISOR_POD_ANNOTATIONS.map((annotation) => `"${annotation}"`).join(", ")}]`,
      "",
      `[${table}.options]`,
      `  TypeUrl = "io.containerd.runsc.v1.options"`,
      `  ConfigPath = "${optionsPath(release)}"`,
    ];
  };
  const options = (release: string) => [
    `# runsc's options for gVisor ${release}, containerd's runtime ${gvisorHandler(release)}: that release's runsc,`,
    "# which restores a sandbox from its snapshot directly, checking every file it reopens is the one saved, and in",
    "# the background: the sandbox runs once what it touched first is back, the rest of its memory read after.",
    `binary_name = "${gvisorDirectory(release)}/runsc"`,
    "restore_direct = true",
    "restore_background = true",
    "",
    "[runsc_config]",
    `  restore-validate-files = "all"`,
    ...(excludesFromRestoreValidation(release, excludesFromRestoreValidationSince)
      ? [
          `  # But for the files an attach writes into a pod's directory, mounted at ${ATTACH_MOUNT} (src/node-agent/names.ts`,
          "  # ATTACHED_FILES), anew for every restore by design: a process that held one open at the checkpoint would fail",
          "  # the restore otherwise. The rest of the mount is checked, the workspace attached under it among it.",
          `  restore-validate-files-exclude = "${ATTACHED_FILES.map((name) => posix.join(ATTACH_MOUNT, name)).join(",")}"`,
        ]
      : []),
    "  # The pages a sandbox writes are tracked from its first checkpoint or restore on, by write-protecting them, so",
    "  # that the node agent's next checkpoint of it saves only those (src/node-agent/agent.ts); and the pages it",
    "  # touches in its first seconds after a restore are recorded, for its next restore to read first.",
    `  dirty-tracking = "wp"`,
    `  working-set-window = "3s"`,
    ...(recordsWorkingSetAfterSave(release, pins.gvisor.recordsWorkingSetAfterSaveSince)
      ? [
          "  # So are those it touches first after a live checkpoint, where it holds no set to save, so that a restore",
          "  # of a sandbox never restored before reads first what it touches first too.",
          `  working-set-after-save = "if-none"`,
        ]
      : []),
    ...(holdsRestoreBulk(release, holdsRestoreBulkSince)
      ? [
          "  # A restore reads those at once, and the rest of the sandbox's memory one read at a time until it has run for",
          "  # this long, its first answer behind it: read at full speed, the rest takes the processor's time the restore,",
          "  # the resume and that answer wait on. A sandbox that waits for much of the rest ends the hold itself.",
          `  restore-bulk-hold = "5s"`,
        ]
      : []),
    ...(evictsAndReopensFiles(release, evictsAndReopensFilesSince)
      ? [
          "  # A checkpoint evicts the files the gofer caches, which it does not save, while the sandbox runs, just before it",
          "  # pauses it, which then evicts only those cached since: tens of milliseconds out of the pause of a sandbox that",
          "  # looked many up. A restore reopens the files the checkpoint holds 8 at once, each once its directory is: about",
          "  # as many lookups as their tree is deep rather than as it has files, each a few milliseconds on a root",
          "  # filesystem freshly mounted for the restored pod.",
          `  save-dentry-eviction = "running"`,
          `  restore-file-parallelism = "8"`,
        ]
      : []),
    "  # A checkpoint ends the sandbox's TCP connections through its network device, whose link saves and restores",
    "  # none (fdbased, without SaveRestore): a checkpoint that stops the sandbox aborts and closes each as it saves",
    "  # it, and a live one marks each, to be closed in a sandbox restored from it (the fork's",
    "  # pkg/tcpip/transport/tcp/endpoint_state.go, beforeSave and Restore, as live TCP migration is not allowed).",
    "  # Those over its loopback, whose link saves and restores them, are saved and restored with it, open. So a",
    "  # sandbox restored holds no connection beyond itself whose timers would send while it is left paused, before",
    "  # its pod's network policies are in force (src/node-agent/agent.ts resume); one restored keeps none anyway,",
    "  # as its pod has another address.",
    `  allow-live-tcp-migration = "false"`,
    ...(copiesOnWrite(release, copiesOnWriteSince)
      ? [
          "  # A checkpoint pauses the sandbox only to take its save point, and writes its memory while the sandbox runs,",
          "  # each page copied before the sandbox's first write to it; a release keeps it paused until its memory is",
          "  # written, unless the node agent aborts the release for a bind of its session (runsc checkpoint",
          "  # --abort-release), and the sandbox then runs on, its image a live checkpoint's (src/node-agent/agent.ts).",
          `  cow = "on"`,
        ]
      : []),
    "  # A sandbox's memory is backed by small pages alone. Linux's folio_split() (00527733d0dc8, v6.15), which",
    "  # truncation uses since 7460b470a131, races folio_try_get() over the page cache's xarray until v7.0 and stable",
    "  # 6.18.20 (577a1f495fd7, \"mm/huge_memory: fix a folio_split() race condition with folio_try_get()\"): on a",
    "  # host whose shmem huge pages are advise or always, about one restore in 50 to 100 found some of a sandbox's",
    "  # memory zeroed, or holding another page's. Where shmem_enabled is never, this changes nothing.",
    `  app-huge-pages = "false"`,
    ...(systemd ? ["  # Where systemd runs the machine, kubelet's cgroups are systemd's, and runsc places its sandboxes' through it too.", `  systemd-cgroup = "true"`] : []),
  ];
  const file = (lines: readonly string[]) => `${lines.join("\n")}\n`;
  return new Map([
    [`${CONTAINERD}/config-v3.toml.tmpl`, file([
      `{{ template "base" . }}`,
      "",
      "# Images pulled through stargz-snapshotter's daemon (cli/src/cluster/stargz.ts), which mounts an eStargz layer",
      "# lazily: k3s, its snapshotter set to none, says nothing of the CRI's images, and alasio says it here, the",
      "# snapshot annotations the daemon reads passed.",
      "[plugins.'io.containerd.cri.v1.images']",
      `  snapshotter = "${SNAPSHOTTER}"`,
      "  disable_snapshot_annotations = false",
      "  use_local_image_pull = true",
      "",
      `[proxy_plugins.${SNAPSHOTTER}]`,
      `  type = "snapshot"`,
      `  address = "${STARGZ_SOCKET}"`,
      `[proxy_plugins.${SNAPSHOTTER}.exports]`,
      `  root = "${STARGZ_ROOT}/"`,
      `  enable_remote_snapshot_annotations = "true"`,
      "",
      "# Each gVisor release alasio keeps, a runtime of its own, runsc-RELEASE (its dots made dashes), which runs that",
      "# release's shim, with the pod annotations gVisor reads, and the runsc options beside this file.",
      ...releases.flatMap(runtime),
    ])],
    ...releases.map((release) => [optionsPath(release), file(options(release))] as const),
  ]);
}

/** The labels of the RuntimeClasses alasio makes, which tell them from others'. */
export const GVISOR_RUNTIME_CLASS_LABELS = { "app.kubernetes.io/managed-by": "alasio", "app.kubernetes.io/component": "gvisor" };

/** The RuntimeClass of gVisor's current release, which new sandboxes run with (gvisorRuntimeClasses). */
export const GVISOR_RUNTIME_CLASS = "gvisor";

/** The annotation of a RuntimeClass of alasio's naming the gVisor release it runs, as `alasio up` reads what the cluster keeps (../kept-releases.ts). */
export const GVISOR_RELEASE_ANNOTATION = "alasio.dev/gvisor-release";

/**
 * The RuntimeClasses of gVisor's `releases`, the current first: `gvisor`, which new
 * sandboxes run with, the current release's, and `gvisor-RELEASE` (as a DNS label) for
 * each, which a sandbox snapshotted under that release is restored with. Pure, for tests.
 */
export function gvisorRuntimeClasses(releases: readonly string[]): V1RuntimeClass[] {
  const runtimeClass = (name: string, release: string): V1RuntimeClass => ({
    apiVersion: "node.k8s.io/v1",
    kind: "RuntimeClass",
    metadata: { name, labels: GVISOR_RUNTIME_CLASS_LABELS, annotations: { [GVISOR_RELEASE_ANNOTATION]: release } },
    handler: gvisorHandler(release),
  });
  return [
    ...releases.slice(0, 1).map((release) => runtimeClass(GVISOR_RUNTIME_CLASS, release)),
    ...releases.map((release) => runtimeClass(gvisorRuntimeClass(release), release)),
  ];
}

/**
 * Of the cluster's RuntimeClasses, `existing`, the names of those to delete before
 * `desired` are applied: alasio's that are not desired, as of a release no longer kept,
 * and those desired with another handler, which a RuntimeClass cannot change. Pure, for
 * tests.
 */
export function staleRuntimeClasses(existing: readonly V1RuntimeClass[], desired: readonly V1RuntimeClass[]): string[] {
  const handlers = new Map(desired.map(({ metadata, handler }) => [metadata?.name, handler]));
  return existing.flatMap(({ metadata, handler }) => {
    const ours = Object.entries(GVISOR_RUNTIME_CLASS_LABELS).every(([key, value]) => metadata?.labels?.[key] === value);
    const wanted = handlers.get(metadata?.name);
    return (wanted === undefined ? ours : wanted !== handler) ? [metadata?.name ?? ""] : [];
  });
}

/** k3s's registries.yaml of `registries`, written as JSON, which YAML reads as it is. Pure, for tests. */
export function registriesYaml({ mirrors = {}, configs = {} }: Registries): string {
  return JSON.stringify({
    mirrors,
    configs: Object.fromEntries(
      Object.entries(configs).map(([host, { tls }]) => [
        host,
        { tls: { ca_file: tls.caFile, cert_file: tls.certFile, key_file: tls.keyFile, insecure_skip_verify: tls.insecureSkipVerify } },
      ]),
    ),
  });
}

/**
 * CoreDNS's NodeHosts, a hosts file, with `aliases`: k3s keeps a line for each node in
 * it, which stays, and every other line is the cluster's aliases, which are replaced.
 * Pure, for tests.
 */
export function nodeHostsWith(nodeHosts: string, nodes: readonly string[], aliases: readonly HostAlias[]): string {
  const kept = nodeHosts.split("\n").filter((line) => line.trim().split(/\s+/u).slice(1).some((host) => nodes.includes(host)));
  return [...kept, ...aliases.map(({ ip, hostnames }) => `${ip} ${hostnames.join(" ")}`)].join("\n");
}

/**
 * Whether `node` is ready by a Ready condition its kubelet reported since `started`, in
 * milliseconds since the epoch: one from before, which a node stopped while ready keeps
 * until its kubelet reports again, is not yet the node's. The condition's heartbeat is to
 * the second.
 */
export const readySince = (node: V1Node, started: number): boolean =>
  node.status?.conditions?.some(({ type, status, lastHeartbeatTime }) =>
    type === "Ready" && status === "True" && lastHeartbeatTime !== undefined && new Date(lastHeartbeatTime).getTime() >= Math.floor(started / 1000) * 1000
  ) ?? false;

/**
 * Of the pods the API server has bound to a node (`bound`), those its kubelet does not serve
 * yet (`served`, the pods it lists as its own), by their namespace and name: each that has
 * not ended, nor is being deleted. A node reports itself ready before its kubelet, started
 * anew, has taken its pods back; until it has, what is asked of one through the API server, an
 * exec or its logs, is answered 404, though the pod's own status, from before, says it runs.
 */
export function unservedPods(bound: readonly V1Pod[], served: readonly V1Pod[]): string[] {
  const serving = new Set(served.map((pod) => pod.metadata?.uid));
  return bound
    .filter((pod) => pod.status?.phase !== "Succeeded" && pod.status?.phase !== "Failed" && pod.metadata?.deletionTimestamp === undefined)
    .filter((pod) => !serving.has(pod.metadata?.uid))
    .map((pod) => `${pod.metadata?.namespace}/${pod.metadata?.name}`);
}

/**
 * The kubeconfig k3s wrote (`k3sYaml`), named `cluster`, and pointed at `server` when
 * given; null when it is not a kubeconfig with a cluster and a user, as while k3s writes it.
 */
export function clusterKubeconfig(k3sYaml: string, cluster: string, server?: string): string | null {
  const written = new KubeConfig();
  try {
    written.loadFromString(k3sYaml);
  } catch {
    return null;
  }
  const current: Cluster | null = written.getCurrentCluster();
  const user: User | null = written.getCurrentUser();
  if (!current || !user) return null;
  const named = new KubeConfig();
  named.loadFromOptions({
    clusters: [{ ...current, name: cluster, server: server ?? current.server }],
    users: [{ ...user, name: cluster }],
    contexts: [{ name: cluster, cluster, user: cluster }],
    currentContext: cluster,
  });
  return named.exportConfig();
}

/** Writes `content`, a kubeconfig, to `path`, readable by its owner alone: whole, beside it, then moved over it. */
export const writeKubeconfig = Effect.fnUntraced(function*(path: string, content: string): Effect.fn.Return<void, PlatformError.PlatformError, FileSystem.FileSystem> {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(dirname(path), { recursive: true, mode: 0o700 });
  const written = `${path}.${randomUUID()}`;
  yield* fs.writeFileString(written, content, { flag: "wx", mode: 0o600 });
  yield* fs.rename(written, path);
});

/** The cluster did not come up in time: what it was waited for, and why it last was not. */
export class ClusterNotReady extends Schema.TaggedError<ClusterNotReady>()("ClusterNotReady", {
  cluster: Schema.String,
  waitingFor: Schema.String,
  /** How long it was given, in seconds. */
  within: Schema.Number,
  reason: Schema.String,
}) {
  override get message(): string {
    return `${this.cluster} was not ready within ${this.within}s, waiting for ${this.waitingFor}: ${this.reason}`;
  }
}

/** What a wait for the cluster has not seen yet; the wait's ClusterNotReady says it when it gives up. */
export class NotYet extends Schema.TaggedError<NotYet>()("NotYet", {
  message: Schema.String,
}) {}

/** How long each wait for a cluster may take, and how often it looks. */
export interface Waits {
  readonly readyTimeout: Duration.Input;
  readonly poll: Duration.Input;
}

/** A cluster's first start pulls k3s's own images, so each wait is given minutes. */
export const WAITS: Waits = { readyTimeout: "5 minutes", poll: "1 second" };

/**
 * A wait for `cluster` (as a sentence names it): `check` once it succeeds, tried every
 * `poll` for `readyTimeout`; why it last failed, when it never does.
 */
export const awaitReady = (cluster: string, { readyTimeout, poll }: Waits) =>
<A, R>(waitingFor: string, check: Effect.Effect<A, { readonly message: string }, R>): Effect.Effect<A, ClusterNotReady, R> =>
  Effect.logInfo(`waiting for ${waitingFor}`).pipe(
    Effect.andThen(
      check.pipe(
        Effect.mapError((error) => new ClusterNotReady({ cluster, waitingFor, within: Duration.toSeconds(readyTimeout), reason: error.message })),
        Effect.retry(Schedule.max([Schedule.spaced(poll), Schedule.during(readyTimeout)])),
      ),
    ),
  );
