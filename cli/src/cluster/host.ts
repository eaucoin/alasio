/**
 * The cluster alasio makes on this machine outside Docker: k3s on the machine itself, a
 * node of it as ./node.ts makes one, with gVisor, whose API alasio reaches with a copy of
 * k3s's kubeconfig, the operator's own, beside the config.
 *
 * up asks root (./root.ts), all at once, for what is not as this version and the config
 * say: the inotify limits raised when they are too low, k3s's configuration written when
 * its files differ from those alasio wrote, gVisor's releases installed and removed, and
 * k3s installed, when their pins differ from what alasio installed, k3s started or
 * restarted when that is what it needs, and its kubeconfig read when k3s started anew, or
 * the operator's copy is missing or its certificate near its end. An up that changes
 * nothing asks root for nothing. Then, as the operator, through the API, it waits for the
 * node, gives CoreDNS the host aliases and applies gVisor's RuntimeClasses, as the cluster
 * in Docker has them.
 *
 * The host aliases are CoreDNS's alone: pods resolve them, and the machine resolves names
 * as it always has, as k3s runs on the machine itself rather than in a container whose
 * /etc/hosts alasio writes.
 */
import { spawn } from "node:child_process";
import { X509Certificate } from "node:crypto";

import { KubeConfig, type V1ConfigMap, type V1Node, type V1Pod, type V1RuntimeClass } from "@kubernetes/client-node";
import { Context, type Duration, Effect, FileSystem, Layer, type PlatformError, Schedule, Schema } from "effect";

import type { Registries } from "../config.ts";
import { keptReleases, releasesInUse, snapshotReleases } from "../kept-releases.ts";
import { kind, KubeApi, type KubeApiError, type KubeconfigUnusable } from "../kube/api.ts";
import {
  awaitReady,
  clusterKubeconfig,
  type ClusterNotReady,
  GVISOR_RUNTIME_CLASS,
  gvisorRuntimeClasses,
  type HostAlias,
  nodeHostsWith,
  NotYet,
  readySince,
  unservedPods,
  staleRuntimeClasses,
  type UpOptions,
  WAITS,
  writeKubeconfig,
} from "./k3s.ts";
import { forgetInotifyStep, inotifyStep, Machine, under } from "./machine.ts";
import {
  type Artifact,
  type ChecksumMismatch,
  checked,
  CLUSTER_NETWORKS,
  ConfigureNode,
  type Download,
  downloads,
  filesDigest,
  type Firewall,
  gvisorReleases,
  InstallGvisor,
  InstallStargz,
  InstallK3s,
  NODE_PINS,
  type NodeConfig,
  nodeFiles,
  type NodePins,
  type NodeStamp,
  OpenFirewall,
  PullImages,
  ReadKubeconfig,
  readStamp,
  RemoveGvisor,
  RemoveNode,
  RemoveStorage,
  SERVICE,
  STARGZ_SERVICE,
  StartK3s,
  StopK3s,
} from "./node.ts";
import { RemoveImages } from "./old-images.ts";
import { Root, type RootError, type RootStep } from "./root.ts";
import { ConfigureSwap, RemoveSwap, SWAP_SERVICE, swapDigest } from "./swap.ts";

/** How the cluster names itself in what alasio says. */
const CLUSTER = "k3s on this machine";

/** A systemd service's state: whether it is installed, its activity (active, inactive, failed...), and whether it starts at boot. */
export interface UnitState {
  readonly loaded: boolean;
  readonly active: string;
  readonly enabled: boolean;
}

/** systemd cannot say how a service is: it does not run this machine, or systemctl is not there. */
export class SystemdUnavailable extends Schema.TaggedError<SystemdUnavailable>()("SystemdUnavailable", {
  reason: Schema.String,
}) {
  override get message(): string {
    return `k3s runs on this machine as a service of systemd, and ${this.reason}: run alasio in Docker here (alasio init --target docker), ` +
      "or give it a cluster elsewhere with alasio init --kubeconfig";
  }
}

/** systemd's services on this machine, as everyone reads them. */
export class Systemd extends Context.Service<Systemd, {
  readonly unit: (name: string) => Effect.Effect<UnitState, SystemdUnavailable>;
}>()("alasio/cluster/Systemd") {
  /** As `systemctl show` says them. */
  static readonly layer: Layer.Layer<Systemd> = Layer.succeed(
    Systemd,
    Systemd.of({
      unit: (name) =>
        Effect.callback<UnitState, SystemdUnavailable>((resume) => {
          const child = spawn("systemctl", ["show", name, "--property=LoadState,ActiveState,UnitFileState"], { stdio: ["ignore", "pipe", "pipe"] });
          let stdout = "";
          let stderr = "";
          child.stdout.on("data", (chunk: Buffer) => (stdout += chunk));
          child.stderr.on("data", (chunk: Buffer) => (stderr += chunk));
          child.on("error", (cause) => resume(Effect.fail(new SystemdUnavailable({ reason: `systemctl did not start: ${cause.message}` }))));
          child.on("close", (code) => {
            if (code !== 0) return resume(Effect.fail(new SystemdUnavailable({ reason: `systemctl show exited with ${code}: ${stderr.trim()}` })));
            const properties = new Map(stdout.split("\n").map((line) => [line.slice(0, line.indexOf("=")), line.slice(line.indexOf("=") + 1)] as const));
            resume(Effect.succeed({
              loaded: properties.get("LoadState") === "loaded",
              active: properties.get("ActiveState") ?? "",
              enabled: properties.get("UnitFileState") === "enabled",
            }));
          });
          return Effect.sync(() => child.kill());
        }),
    }),
  );
}

/** How many times a release is asked for before its download has failed. */
const DOWNLOAD_TRIES = 5;

/** A download failed: what, and why. */
export class DownloadFailed extends Schema.TaggedError<DownloadFailed>()("DownloadFailed", {
  url: Schema.String,
  reason: Schema.String,
}) {
  override get message(): string {
    return `${this.url} could not be downloaded: ${this.reason}`;
  }
}

/** The releases of k3s, gVisor and stargz-snapshotter a node is made of: those pinned, and how what they pin is downloaded. */
export class NodeReleases extends Context.Service<NodeReleases, {
  readonly pins: NodePins;
  readonly fetch: (url: string) => Effect.Effect<Uint8Array, DownloadFailed>;
}>()("alasio/cluster/NodeReleases") {
  /**
   * This version's pins, downloaded over HTTPS with Node's fetch, which follows redirects: asked again, DOWNLOAD_TRIES times
   * in all, each wait twice the last, where the host could not be reached or answered that it cannot now (429, or a 5xx).
   */
  static readonly layer: Layer.Layer<NodeReleases> = Layer.succeed(
    NodeReleases,
    NodeReleases.of({
      pins: NODE_PINS,
      fetch: (url) =>
        Effect.tryPromise({
          try: async (signal) => {
            const response = await fetch(url, { signal });
            if (!response.ok) throw Object.assign(new Error(`it answered ${response.status} ${response.statusText}`), { final: response.status < 500 && response.status !== 429 });
            return new Uint8Array(await response.arrayBuffer());
          },
          catch: (cause) => cause,
        }).pipe(
          Effect.retry({ times: DOWNLOAD_TRIES - 1, schedule: Schedule.exponential("1 second"), while: (cause) => !(cause as { readonly final?: boolean } | null)?.final }),
          Effect.mapError((cause) => new DownloadFailed({ url, reason: cause instanceof Error ? cause.message : String(cause) })),
        ),
    }),
  );
}

/** k3s is installed on this machine, but not by alasio, which leaves it be. */
export class ForeignK3s extends Schema.TaggedError<ForeignK3s>()("ForeignK3s", {}) {
  override get message(): string {
    return "k3s is installed on this machine, but not by alasio, which leaves it as it is: run alasio in it with " +
      "alasio init --kubeconfig /etc/rancher/k3s/k3s.yaml, or uninstall it first (k3s-uninstall.sh)";
  }
}

/** What the cluster on this machine is made with. */
export interface HostClusterOptions {
  /** The directory persistent volumes are made in (k3s's local-path). */
  readonly storagePath: string;
  readonly hostAliases?: readonly HostAlias[];
  /** The registries the node pulls from; containerd's defaults unless given. */
  readonly registries?: typeof Registries.Type;
  /** Whether its stargz-snapshotter serves the session image's files through FUSE passthrough (./stargz.ts); it does unless told not to. */
  readonly imagePassthrough?: boolean;
  /** Whether the gVisor releases that take copy-on-write checkpoints take them (./k3s.ts containerdFiles); none unless told to. */
  readonly copyOnWriteSaves?: boolean;
  /** How long each wait for the cluster may take, and how often it looks. */
  readonly readyTimeout?: Duration.Input;
  readonly poll?: Duration.Input;
}

/** The operator's copy of k3s's kubeconfig: current, missing (or not one), or with a certificate near its end. */
export type KubeconfigState = "current" | "missing" | "expiring";

/** A copy whose certificate ends within this many days is read anew, k3s renewing it first. */
const RENEW_WITHIN_DAYS = 30;

/** The state of the kubeconfig `text` (null when there is none) at `now`; one that cannot be read is missing. Pure, for tests. */
export function kubeconfigState(text: string | null, now: Date): KubeconfigState {
  const config = new KubeConfig();
  let ends: Date | null;
  try {
    config.loadFromString(text ?? "");
    const certificate = config.getCurrentUser()?.certData;
    ends = certificate ? new Date(new X509Certificate(Buffer.from(certificate, "base64")).validTo) : null;
  } catch {
    return "missing";
  }
  if (!config.getCurrentCluster() || !config.getCurrentUser()) return "missing";
  return ends !== null && ends.getTime() - now.getTime() < RENEW_WITHIN_DAYS * 24 * 60 * 60 * 1000 ? "expiring" : "current";
}

/**
 * What the node needs of root: the cluster's networks let in through the active firewall,
 * its files written, gVisor's releases installed and removed, stargz-snapshotter installed,
 * k3s installed, restarted or started, and its kubeconfig read, after renewing it.
 */
export interface NodePlan {
  readonly firewall: Firewall | null;
  readonly configure: boolean;
  readonly gvisor: { readonly install: readonly string[]; readonly remove: readonly string[] };
  readonly stargz: boolean;
  readonly k3s: "install" | "restart" | "start" | null;
  readonly kubeconfig: boolean;
  readonly renew: boolean;
}

/**
 * What the node needs of root, by what alasio installed (`stamp`), the files that
 * configure it (by their digest), its service, the operator's kubeconfig, and the
 * firewall active on the machine, which lets the cluster's networks in once alasio has
 * seen to it: the gVisor releases pinned and not installed are installed, and those
 * installed and not `kept` (../kept-releases.ts) removed. Pure, for tests.
 */
export function planNode(pins: NodePins, { stamp, config, unit, kubeconfig, firewall, kept }: {
  readonly stamp: NodeStamp | null;
  readonly config: string;
  readonly unit: UnitState;
  readonly kubeconfig: KubeconfigState;
  readonly firewall: Firewall | null;
  readonly kept: readonly string[];
}): NodePlan {
  const opened = stamp?.firewall?.tool === firewall && CLUSTER_NETWORKS.every((network) => stamp?.firewall?.networks.includes(network));
  const configure = stamp?.config !== config;
  const pinned = gvisorReleases(pins);
  const installed = stamp?.gvisor ?? [];
  const gvisor = { install: pinned.filter((release) => !installed.includes(release)), remove: installed.filter((release) => !kept.includes(release)) };
  const stargz = stamp?.stargz !== pins.stargz.version;
  const k3s = stamp?.k3s !== pins.k3s.version || !unit.loaded
    ? "install"
    : configure || gvisor.install.length > 0 || gvisor.remove.length > 0 || stargz
    ? "restart"
    : unit.active !== "active" || !unit.enabled
    ? "start"
    : null;
  const startsAnew = k3s === "install" || k3s === "restart";
  return {
    firewall: firewall !== null && !opened ? firewall : null,
    configure,
    gvisor,
    stargz,
    k3s,
    kubeconfig: k3s !== null || kubeconfig !== "current",
    renew: kubeconfig === "expiring" && !startsAnew,
  };
}

/**
 * The steps that make alasio's swap for frozen sessions (./swap.ts) as `reclaim` says, by what
 * alasio installed of it (`stamp`), the digest of what it is made of now, and its service:
 * configured where reclaims are on and it is not there, or its service is not active; removed,
 * then configured again, where what it is made of changed, never restarted for a change (its
 * pages pulled back by the removal, room checked first); removed where reclaims are off. Pure,
 * for tests.
 */
export function planSwap({ reclaim, stamp, digest, unit }: {
  readonly reclaim: boolean;
  readonly stamp: NodeStamp | null;
  readonly digest: string;
  readonly unit: UnitState;
}): readonly (typeof ConfigureSwap.Type | typeof RemoveSwap.Type)[] {
  const installed = stamp?.swap;
  // Removed where its stamp says it is installed, or its service is there with no stamp, as one whose stamp went: what is on
  // the machine, not the stamp alone.
  if (!reclaim) return installed || unit.loaded ? [RemoveSwap.make({ force: false })] : [];
  if (!installed) return [ConfigureSwap.make({})];
  if (installed.digest !== digest) return [RemoveSwap.make({ force: false }), ConfigureSwap.make({})];
  return unit.active === "active" ? [] : [ConfigureSwap.make({})];
}

/** k3s's service, stargz-snapshotter's daemon's, which k3s's starts, and what alasio installed, when anything. */
export interface HostClusterStatus {
  readonly unit: UnitState;
  readonly snapshotter: UnitState;
  readonly installed: NodeStamp | null;
}

/** How bringing the cluster up fails. */
export type HostClusterError =
  | SystemdUnavailable
  | ForeignK3s
  | DownloadFailed
  | ChecksumMismatch
  | RootError
  | ClusterNotReady
  | KubeconfigUnusable
  | PlatformError.PlatformError;

/** The cluster on this machine of the options its layer was given. */
export class HostCluster extends Context.Service<HostCluster, {
  /**
   * Makes this machine a node, or what of it is not as it should be, as root, and starts
   * it; writes a kubeconfig that reaches it to `kubeconfig` (0600) when there is a new one
   * to; waits until the node is ready; then gives CoreDNS the host aliases and applies
   * gVisor's RuntimeClasses, deleting those of releases no longer kept: those it pins, and
   * every other installed that a snapshot names, a pod may run, or `gvisor` runs the pods
   * made next with, as read as it begins and again just before root removes one, are kept
   * (../kept-releases.ts), the others removed, their sandboxes stopped. Of a k3s that runs, it
   * pulls `images` as it downloads what it installs, before it changes anything; and, where it would
   * install it anew or restart it, runs `beforeRestart` first, on the cluster's API, as an upgrade
   * waits on it for what the pods that stop hold.
   */
  readonly up: <E = never>(kubeconfig: string, options?: UpOptions<E>) => Effect.Effect<void, HostClusterError | E>;
  /** Stops k3s, as root, keeping everything; nothing when it is not installed. */
  readonly down: Effect.Effect<void, SystemdUnavailable | ForeignK3s | RootError | PlatformError.PlatformError>;
  /**
   * Removes k3s, gVisor and stargz-snapshotter, as root, and the file the inotify limits
   * are raised in; with `storage`, its storage directory too.
   */
  readonly remove: (options: { readonly storage: boolean }) => Effect.Effect<void, SystemdUnavailable | ForeignK3s | RootError | PlatformError.PlatformError>;
  /**
   * alasio's swap for frozen sessions made as `reclaim` says (planSwap), as root: run once alasio is applied, its node agents
   * rolled, so that none reclaims to a swap not there, and each has let go of the pods it opened before it goes.
   */
  readonly swap: (reclaim: boolean) => Effect.Effect<void, SystemdUnavailable | ForeignK3s | RootError | PlatformError.PlatformError>;
  /**
   * Deletes, as root, the images of `repositories` this machine's k3s holds that nothing runs, but those whose digests `keep`
   * has (./old-images.ts): run before an upgrade pulls its own.
   */
  readonly removeImages: (images: { readonly repositories: readonly string[]; readonly keep: readonly string[] }) => Effect.Effect<void, RootError>;
  /** k3s's service and what alasio installed, refusing a k3s alasio did not install. */
  readonly status: Effect.Effect<HostClusterStatus, SystemdUnavailable | ForeignK3s | PlatformError.PlatformError>;
}>()("alasio/cluster/HostCluster") {
  static readonly layer = (options: HostClusterOptions): Layer.Layer<HostCluster, never, FileSystem.FileSystem | Machine | Systemd | Root | NodeReleases> =>
    Layer.effect(HostCluster, makeHostCluster(options));
}

const makeHostCluster = Effect.fnUntraced(function*({
  storagePath,
  hostAliases = [],
  registries,
  imagePassthrough = true,
  copyOnWriteSaves = false,
  readyTimeout = WAITS.readyTimeout,
  poll = WAITS.poll,
}: HostClusterOptions): Effect.fn.Return<HostCluster["Service"], never, FileSystem.FileSystem | Machine | Systemd | Root | NodeReleases> {
  const fs = yield* FileSystem.FileSystem;
  const machine = yield* Machine;
  const systemd = yield* Systemd;
  const root = yield* Root;
  const { pins, fetch } = yield* NodeReleases;
  const onMachine = <A, E>(effect: Effect.Effect<A, E, FileSystem.FileSystem | Machine>) =>
    effect.pipe(Effect.provideService(FileSystem.FileSystem, fs), Effect.provideService(Machine, machine));
  /** The node's configuration, its containerd's runtimes those of the gVisor releases `kept`. */
  const configOf = (kept: readonly string[]): NodeConfig => ({ role: "server", storagePath, ...(registries ? { registries } : {}), gvisor: [...kept], imagePassthrough, copyOnWriteSaves });
  const waitFor = awaitReady(CLUSTER, { readyTimeout, poll });

  /** The firewall active on this machine, which lets in only what it is told to: ufw, as its config says, or firewalld, as its service is; none. */
  const activeFirewall = Effect.gen(function*() {
    const ufw = under(machine.root, "/etc/ufw/ufw.conf");
    if ((yield* fs.exists(ufw)) && /^ENABLED=yes$/mu.test(yield* fs.readFileString(ufw))) return "ufw" as const;
    return (yield* systemd.unit("firewalld")).active === "active" ? ("firewalld" as const) : null;
  });

  /** What alasio installed, refusing a k3s it did not. */
  const installed = Effect.gen(function*() {
    const unit = yield* systemd.unit(SERVICE);
    const stamp = yield* onMachine(readStamp);
    if (unit.loaded && stamp === null) return yield* new ForeignK3s();
    return { unit, stamp };
  });

  /** `download` fetched into `directory`, as `name`, and checked against its pin. */
  const fetched = Effect.fnUntraced(function*(directory: string, name: string, download: Download): Effect.fn.Return<Artifact, DownloadFailed | ChecksumMismatch | PlatformError.PlatformError> {
    yield* Effect.logInfo(`downloading ${download.url}`);
    const content = yield* Effect.flatMap(fetch(download.url), (fetchedContent) => checked(download, fetchedContent));
    const path = `${directory}/${name}`;
    yield* fs.writeFile(path, content);
    return { path, ...download };
  });

  /** The node ready, by a Ready condition reported since `since`. */
  const nodeReady = (since: number) =>
    Effect.flatMap(KubeApi, (kube) => kube.list<V1Node>(kind("Node"))).pipe(
      Effect.flatMap((nodes) => {
        const waiting = nodes.filter((node) => !readySince(node, since)).map((node) => node.metadata?.name ?? "");
        if (nodes.length === 0) return Effect.fail(new NotYet({ message: "no node has registered yet" }));
        return waiting.length === 0 ? Effect.succeed(nodes) : Effect.fail(new NotYet({ message: `not reported ready since started: ${waiting.join(", ")}` }));
      }),
    );

  /** Each of `nodes`' kubelet serving every pod bound to it that has not ended (unservedPods), as an exec of one is to reach it. */
  const podsServed = (nodes: readonly V1Node[]): Effect.Effect<void, KubeApiError | NotYet, KubeApi> =>
    Effect.gen(function*() {
      const kube = yield* KubeApi;
      const waiting: string[] = [];
      for (const node of nodes) {
        const name = node.metadata?.name ?? "";
        const bound = yield* kube.list<V1Pod>(kind("Pod"), { fieldSelector: `spec.nodeName=${name}` });
        waiting.push(...unservedPods(bound, yield* kube.nodePods(name)));
      }
      if (waiting.length > 0) return yield* new NotYet({ message: `its kubelet serves ${waiting.length} of its pods not yet: ${waiting.slice(0, 5).join(", ")}${waiting.length > 5 ? ", …" : ""}` });
    });

  /** CoreDNS's NodeHosts with the host aliases, patched only when they differ, and only over the version read. */
  const applyHostAliases = (nodes: readonly V1Node[]): Effect.Effect<void, KubeApiError | NotYet, KubeApi> =>
    Effect.gen(function*() {
      const kube = yield* KubeApi;
      const coredns = yield* kube.get<V1ConfigMap>({ ...kind("ConfigMap"), namespace: "kube-system", name: "coredns" });
      if (!coredns) return yield* new NotYet({ message: "k3s has not made CoreDNS's ConfigMap yet" });
      const nodeHosts = coredns.data?.["NodeHosts"] ?? "";
      const desired = nodeHostsWith(nodeHosts, nodes.map((node) => node.metadata?.name ?? ""), hostAliases);
      if (desired === nodeHosts) return;
      yield* kube.patch(
        { ...kind("ConfigMap"), namespace: "kube-system", name: "coredns" },
        { metadata: { resourceVersion: coredns.metadata?.resourceVersion }, data: { NodeHosts: desired } },
        "alasio",
      );
    });

  /** gVisor's RuntimeClasses of the releases `kept` applied, those of releases no longer kept, or with another handler, deleted first. */
  const applyRuntimeClasses = (kept: readonly string[]): Effect.Effect<void, KubeApiError, KubeApi> => Effect.gen(function*() {
    const kube = yield* KubeApi;
    const desired = gvisorRuntimeClasses(kept);
    for (const name of staleRuntimeClasses(yield* kube.list<V1RuntimeClass>(kind("RuntimeClass")), desired)) {
      yield* kube.remove({ ...kind("RuntimeClass"), name });
      yield* Effect.logInfo(`deleted RuntimeClass ${name}`);
    }
    yield* Effect.forEach(desired, (runtimeClass) => kube.apply(runtimeClass), { discard: true });
  });

  /**
   * Has the k3s that runs, whose API `kubeconfig` reaches, pull what `images` says, as root, where it
   * says any: what cannot be is left to the pods that run it, and said, as nothing depends on it.
   */
  const pullAhead = (kubeconfig: string, images: Effect.Effect<readonly string[], never, KubeApi>): Effect.Effect<void> =>
    Effect.gen(function*() {
      const pulled = yield* Effect.provide(images, KubeApi.layer({ path: kubeconfig }));
      if (pulled.length > 0) yield* root.run([PullImages.make({ images: pulled })]);
    }).pipe(Effect.catch((error) => Effect.logWarning(`the images the cluster's pods run next were not pulled ahead: ${error.message}`)));

  const up = Effect.fnUntraced(function*<E = never>(kubeconfig: string, { beforeRestart, images }: UpOptions<E> = {}): Effect.fn.Return<void, HostClusterError | E> {
    const { unit, stamp } = yield* installed;
    // Made by the operator, whose it stays, though k3s makes the volumes in it as root.
    yield* fs.makeDirectory(storagePath, { recursive: true });
    const copy = (yield* fs.exists(kubeconfig)) ? yield* fs.readFileString(kubeconfig) : null;
    // What the snapshots name, and what the cluster may run, of a cluster that runs, read before anything of it changes, and
    // again just before root removes a release (below); neither known of one that does not, whose sandboxes may run on
    // without k3s.
    const installedReleases = stamp?.gvisor ?? [];
    const read = <A>(what: Effect.Effect<A | null, never, KubeApi>, none: A) =>
      installedReleases.length === 0
        ? Effect.succeed(none)
        : unit.active === "active" && copy !== null
        ? what.pipe(Effect.provide(KubeApi.layer({ path: kubeconfig })), Effect.catch(() => Effect.succeed(null)))
        : Effect.succeed(null);
    const pinned = gvisorReleases(pins);
    /** The releases kept now, as keptReleases says, each kept only as the cluster may run it said so. */
    const keptNow = Effect.gen(function*() {
      const named = yield* read(snapshotReleases, new Map<string, readonly string[]>());
      const runs = yield* read(releasesInUse, { pods: new Map<string, readonly string[]>(), current: null });
      const now = keptReleases(pinned, installedReleases, named, runs);
      for (const release of now.filter((release) => !pinned.includes(release) && named !== null && !named.has(release))) {
        const pods = runs?.pods.get(release);
        if (pods) yield* Effect.logInfo(`keeping gVisor ${release}, which no snapshot names, as pods may run it: ${pods.join(", ")}`);
        else if (runs?.current === release) yield* Effect.logInfo(`keeping gVisor ${release}, which no snapshot names, as the RuntimeClass ${GVISOR_RUNTIME_CLASS} runs the pods made next with it, until this up makes it anew`);
      }
      return now;
    });
    const kept = yield* keptNow;
    const firewall = yield* activeFirewall;
    const planOf = (releases: readonly string[]) => {
      const config = configOf(releases);
      return { config, plan: planNode(pins, { stamp, config: filesDigest(nodeFiles(config)), unit, kubeconfig: kubeconfigState(copy, new Date()), firewall, kept: releases }) };
    };
    const first = planOf(kept);
    const raise = yield* onMachine(inotifyStep);
    const started = first.plan.k3s === null && !first.plan.renew ? 0 : Date.now();
    const { outcome, releases } = yield* Effect.scoped(Effect.gen(function*() {
      const { plan } = first;
      // Downloaded as the operator, and read by root, which checks them again.
      const directory = plan.gvisor.install.length > 0 || plan.stargz || plan.k3s === "install" ? yield* fs.makeTempDirectoryScoped({ prefix: "alasio-node-" }) : "";
      const from = downloads(pins);
      const fetchedIf = (needed: boolean, name: string, download: Download) => (needed ? fetched(directory, name, download) : Effect.succeed(null));
      const running = unit.active === "active" && copy !== null;
      // All at once, and the images its pods run next pulled beside them, while what the cluster runs serves on.
      const [installs, stargz, binary, script] = yield* Effect.all([
        Effect.forEach(
          [...from.gvisor].filter(([release]) => plan.gvisor.install.includes(release)),
          ([release, download]) => Effect.map(fetched(directory, `gvisor-${release}.tar.zstd`, download), (archive) => InstallGvisor.make({ release, archive })),
          { concurrency: "unbounded" },
        ),
        fetchedIf(plan.stargz, "stargz-snapshotter.tar.gz", from.stargz),
        fetchedIf(plan.k3s === "install", "k3s", from.k3s),
        fetchedIf(plan.k3s === "install", "install.sh", from.installScript),
        running && images ? pullAhead(kubeconfig, images) : Effect.void,
      ], { concurrency: "unbounded" });
      // Once all it needs is there, so that as little as can be starts on the cluster between this and its restart.
      if (beforeRestart && running && (plan.k3s === "install" || plan.k3s === "restart")) {
        yield* Effect.provide(beforeRestart({ stopsPods: plan.k3s === "install" || plan.stargz }), KubeApi.layer({ path: kubeconfig }));
      }
      // Read again just before a release is removed, as the downloads and the wait may have taken long: a pod made
      // meanwhile, under the RuntimeClass gvisor, which runs the current release until this up makes it anew, or a
      // snapshot taken meanwhile, keeps its release; none planned to be kept is removed for a read that cannot tell.
      const releases = plan.gvisor.remove.length === 0 ? kept : [...new Set([...kept, ...(yield* keptNow)])];
      const { config, plan: final } = releases.length === kept.length ? first : planOf(releases);
      const steps: RootStep[] = [
        ...(raise ? [raise] : []),
        ...(final.firewall ? [OpenFirewall.make({ firewall: final.firewall, networks: CLUSTER_NETWORKS })] : []),
        ...(final.configure ? [ConfigureNode.make({ config })] : []),
        ...installs,
        ...final.gvisor.remove.map((release) => RemoveGvisor.make({ release })),
        ...(stargz ? [InstallStargz.make({ version: pins.stargz.version, ...(stamp?.stargz ? { previous: stamp.stargz } : {}), archive: stargz })] : []),
        ...(binary && script ? [InstallK3s.make({ version: pins.k3s.version, ...(stamp?.k3s ? { previous: stamp.k3s } : {}), role: config.role, binary, script })] : []),
        ...(final.k3s === "restart" || final.k3s === "start" ? [StartK3s.make({ restart: final.k3s === "restart" })] : []),
        ...(final.kubeconfig ? [ReadKubeconfig.make({ renew: final.renew })] : []),
      ];
      return { outcome: yield* root.run(steps), releases };
    }));
    if (outcome.kubeconfig) {
      // k3s's own wrote it, a kubeconfig with a cluster and a user.
      yield* Effect.provideService(writeKubeconfig(kubeconfig, clusterKubeconfig(outcome.kubeconfig, "alasio") ?? ""), FileSystem.FileSystem, fs);
      yield* Effect.logInfo(`wrote the kubeconfig of ${CLUSTER} to ${kubeconfig}`);
    }
    yield* Effect.gen(function*() {
      const nodes = yield* waitFor("its node", nodeReady(started));
      // Started anew, its kubelet takes its pods back after it reports itself ready.
      if (started > 0) yield* waitFor("its node's pods", podsServed(nodes));
      yield* waitFor("CoreDNS's NodeHosts", applyHostAliases(nodes));
      yield* waitFor("gVisor's RuntimeClasses", applyRuntimeClasses(releases));
    }).pipe(Effect.provide(KubeApi.layer({ path: kubeconfig })));
    yield* Effect.logInfo(`${CLUSTER} is up`);
  });

  return HostCluster.of({
    up,

    down: Effect.gen(function*() {
      if (!(yield* installed).unit.loaded) return;
      yield* root.run([StopK3s.make({})]);
      yield* Effect.logInfo(`stopped ${CLUSTER}`);
    }),

    remove: ({ storage }) =>
      Effect.gen(function*() {
        const { unit, stamp } = yield* installed;
        const forget = yield* onMachine(forgetInotifyStep);
        yield* root.run([
          ...(unit.loaded || stamp !== null
            ? [RemoveNode.make({ ...(stamp?.firewall ? { firewall: { tool: stamp.firewall.tool, added: stamp.firewall.added } } : {}), ...(stamp?.swap ? { swap: true } : {}) })]
            : []),
          ...(storage && (yield* fs.exists(storagePath)) ? [RemoveStorage.make({ path: storagePath })] : []),
          ...(forget ? [forget] : []),
        ]);
      }),

    swap: (reclaim) =>
      Effect.gen(function*() {
        const { stamp } = yield* installed;
        const steps = planSwap({ reclaim, stamp, digest: swapDigest(), unit: yield* systemd.unit(SWAP_SERVICE) });
        if (steps.length > 0) yield* root.run(steps);
      }),

    removeImages: (images) => Effect.asVoid(root.run([RemoveImages.make(images)])),

    status: Effect.map(Effect.all([installed, systemd.unit(STARGZ_SERVICE)]), ([{ unit, stamp }, snapshotter]) => ({ unit, snapshotter, installed: stamp })),
  });
});
