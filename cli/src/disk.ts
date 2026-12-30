/**
 * The cluster's nodes' disks, as alasio weighs them. An upgrade pulls the images it runs next beside
 * those it replaces, gigabytes of them, and kubelet evicts a node's pods, alasio's among them, once
 * its disk has less free than its eviction threshold (./cluster/k3s.ts KUBELET_ARGS): so what the
 * upgrade needs is estimated first, of the images' manifests at their registries, and held to what
 * each node has free above that threshold. And what fills a disk, by what it is, as
 * `alasio status` says it.
 */
import type { V1Node, V1PersistentVolume, V1Pod } from "@kubernetes/client-node";
import { Duration, Effect, Option, Schema } from "effect";

import { memoryBytes, memoryText } from "./capacity.ts";
import { digestsIn, repositoryOf } from "./cluster/old-images.ts";
import { runIn } from "./commands/common.ts";
import { kind, KubeApi, type KubeApiError, type KubeletConfiguration } from "./kube/api.ts";
import { selectorOf } from "./kube/rollout.ts";
import { NAMESPACE, selectorLabels } from "./manifests/common.ts";
import { type Layer, layersOf } from "./registry.ts";

/** A node's disk, as its kubelet weighs it to evict: what it holds, has free, and evicts below. */
export interface NodeDisk {
  readonly node: string;
  readonly capacityBytes: number;
  readonly availableBytes: number;
  readonly evictsBelowBytes: number;
}

/** What kubelet's thresholds are where its configuration is not read: those alasio starts its kubelets with (./cluster/k3s.ts KUBELET_ARGS). */
const EVICTS_BELOW = "5%";

/** Below what a kubelet of `config` evicts for `signal`, of a disk of `capacityBytes`. Pure, for tests. */
export function diskThresholdBytes(config: KubeletConfiguration | null, signal: "nodefs.available" | "imagefs.available", capacityBytes: number): number {
  const threshold = config?.evictionHard?.[signal] ?? config?.evictionSoft?.[signal] ?? EVICTS_BELOW;
  const percent = /^([0-9.]+)%$/u.exec(threshold.trim());
  return percent ? (Number(percent[1]) / 100) * capacityBytes : memoryBytes(threshold);
}

/** How long a kubelet is waited for, past which its node's disk is taken as not known. */
const KUBELET_WAIT = Duration.seconds(10);

/** The disk each node keeps its images on, as its kubelet says; a node whose kubelet does not say is left out. */
export const nodeDisks: Effect.Effect<readonly NodeDisk[], KubeApiError, KubeApi> = Effect.gen(function*() {
  const kube = yield* KubeApi;
  const nodes = yield* kube.list<V1Node>(kind("Node"));
  const disks = yield* Effect.forEach(nodes, ({ metadata }) =>
    Effect.gen(function*() {
      const node = metadata?.name ?? "";
      const stats = yield* kube.nodeStats(node);
      const disk = stats.node?.runtime?.imageFs ?? stats.node?.fs;
      if (disk?.capacityBytes === undefined || disk.availableBytes === undefined) return [];
      const config = yield* kube.kubeletConfig(node).pipe(Effect.orElseSucceed(() => null));
      return [{ node, capacityBytes: disk.capacityBytes, availableBytes: disk.availableBytes, evictsBelowBytes: diskThresholdBytes(config, "imagefs.available", disk.capacityBytes) }];
    }).pipe(Effect.timeoutOption(KUBELET_WAIT), Effect.map(Option.getOrElse(() => [])), Effect.orElseSucceed(() => [])), { concurrency: 8 });
  return disks.flat();
});

/** The annotation of an eStargz layer that says what it holds unpacked. */
const UNCOMPRESSED = "io.containers.estargz.uncompressed-size";

/** What a layer pulled whole takes unpacked, of what it does as it is pulled, about, as those of alasio's images were measured to. */
const UNPACKED_RATIO = 3;

/**
 * What `layer` takes of a node's disk: an eStargz one, read as it is used and kept unpacked alone,
 * what it says it holds; any other what is pulled, which containerd keeps, and what that unpacks to. Pure, for tests.
 */
export function layerBytes({ size, annotations }: Layer): number {
  const uncompressed = Number(annotations?.[UNCOMPRESSED]);
  return Number.isFinite(uncompressed) && uncompressed > 0 ? uncompressed : size * (1 + UNPACKED_RATIO);
}

/** What pulling images takes: of layers the node has none of yet; and the images whose layers could not be read, counted as none. */
export interface PullNeed {
  readonly bytes: number;
  readonly unread: readonly string[];
}

/** What pulling `images` takes on a node that holds `held`, about, a layer several share once. */
export const pullNeed = (images: readonly string[], held: readonly string[], layers: typeof layersOf = layersOf): Effect.Effect<PullNeed> =>
  Effect.gen(function*() {
    const read = (all: readonly string[]) => Effect.forEach(all, (image) => layers(image).pipe(Effect.map((of) => ({ image, layers: of })), Effect.orElseSucceed(() => ({ image, layers: null }))), { concurrency: 8 });
    const [wanted, there] = yield* Effect.all([read(images), images.length === 0 ? Effect.succeed([]) : read(held)], { concurrency: 2 });
    const had = new Set(there.flatMap(({ layers: of }) => (of ?? []).map(({ digest }) => digest)));
    const fresh = new Map(wanted.flatMap(({ layers: of }) => (of ?? []).filter(({ digest }) => !had.has(digest)).map((layer) => [layer.digest, layerBytes(layer)] as const)));
    return { bytes: [...fresh.values()].reduce((sum, bytes) => sum + bytes, 0), unread: wanted.filter(({ layers: of }) => of === null).map(({ image }) => image) };
  });

/** What an upgrade leaves free above what kubelet evicts below, besides what its images take: what the cluster writes meanwhile, and what the estimate is short by. */
const MARGIN_BYTES = 2 ** 30;

/** What the node `disk` is short of, for `need` to be pulled there, `freed` deleted first; 0 where it is not. Pure, for tests. */
export const shortBytes = ({ availableBytes, evictsBelowBytes }: NodeDisk, need: number, freed = 0): number => Math.max(0, need + evictsBelowBytes + MARGIN_BYTES - availableBytes - freed);

/** The upgrade's images would leave a node's disk less free than its kubelet evicts pods below. */
export class NoDiskForUpgrade extends Schema.TaggedError<NoDiskForUpgrade>()("NoDiskForUpgrade", {
  node: Schema.String,
  need: Schema.Number,
  available: Schema.Number,
  evictsBelow: Schema.Number,
  short: Schema.Number,
}) {
  override get message(): string {
    return `the images this upgrade pulls take about ${memoryText(this.need)}, and ${this.node}'s disk has ${memoryText(this.available)} free, of which its kubelet keeps ` +
      `${memoryText(this.evictsBelow)}, stopping the node's pods below it: free about ${memoryText(this.short)} more, and upgrade then (alasio status says what holds the disk), ` +
      "or upgrade all the same with --ignore-disk";
  }
}

/** What the upgrade's pull comes to on each node, in lines: what it needs, what each has, and what deleting `freed` of old images first gives; none where it pulls nothing the nodes lack. */
export function describeDisk(disks: readonly NodeDisk[], { bytes, unread }: PullNeed, freed: number): string[] {
  if (bytes === 0 && unread.length === 0) return [];
  return [
    `the images it pulls take about ${memoryText(bytes)} of each node's disk${freed > 0 ? `, once it has deleted those earlier releases left, ${memoryText(freed)} or more` : ""}`,
    ...disks.map(({ node, capacityBytes, availableBytes, evictsBelowBytes }) =>
      `  ${node}: ${memoryText(availableBytes)} free of ${memoryText(capacityBytes)}, its pods stopped below ${memoryText(evictsBelowBytes)}`
    ),
    ...unread.map((image) => `  not counted, as its registry did not say its size: ${image}`),
  ];
}

/**
 * What `node` holds of images `old` says are earlier releases', which an upgrade deletes first, as the node says them, each as
 * it was pulled, and so less than deleting it frees.
 */
export const oldImageBytes = (node: V1Node, { repositories, keep }: { readonly repositories: readonly string[]; readonly keep: readonly string[] }): number =>
  (node.status?.images ?? []).filter(({ names }) =>
    (names ?? []).length > 0 && (names ?? []).every((name) => name.includes("@") && repositories.includes(repositoryOf(name)) && !digestsIn(name).some((digest) => keep.includes(digest)))
  ).reduce((sum, { sizeBytes }) => sum + (sizeBytes ?? 0), 0);

/** Where the node agent, of the node's processes, sees the node's files (src/node-agent/server.ts NODE_ROOT). */
const NODE_ROOT = "/proc/1/root";
/** How long the node's files are counted for, past which what was not counted is said as not known. */
const COUNT_SECONDS = 30;

/** What a node's disk holds of one kind: its name as said, and the bytes it takes; null where it was not counted. */
export interface Held {
  readonly what: string;
  readonly bytes: number | null;
}

/** Where a node keeps what alasio's cluster does, but its volumes, by what it is. */
const NODE_PATHS: readonly { readonly what: string; readonly paths: readonly string[] }[] = [
  { what: "images", paths: ["/var/lib/rancher/k3s/agent/containerd", "/var/lib/containerd-stargz-grpc/snapshotter"] },
  { what: "the sessions' image, as its pods have read it", paths: ["/var/lib/containerd-stargz-grpc/stargz"] },
  { what: "sessions' snapshots and workspaces, cached", paths: ["/var/lib/alasio/snapshots", "/var/lib/alasio/juicefs-cache"] },
  { what: "swap for frozen sessions", paths: ["/var/lib/alasio/swap"] },
];

/** What a volume holds, by its claim's name. Pure, for tests. */
export function volumeHolds(claim: string): string {
  if (/seaweedfs-volume/u.test(claim)) return "the object store";
  if (/neon-(pageserver|safekeeper|controller-db)/u.test(claim)) return "the database, as its servers keep it";
  if (/-log-/u.test(claim)) return "logs";
  if (/valkey|filer-store|seaweedfs|juicefs/u.test(claim)) return "metadata, and its backups";
  return "other volumes";
}

/** What each bucket of the object store holds, by the bucket's name, where it is one of alasio's own. */
const BUCKETS: Readonly<Record<string, string>> = {
  neon: "the database and its history",
  lake: "the lake",
  backups: "backups",
  workspaces: "sessions' workspaces",
  snapshots: "sessions' snapshots",
};

/**
 * The script that says, of a node, in lines `<index> <bytes>`, what each of `paths` takes; and in lines
 * `bucket <name> <bytes>` what each bucket's volumes do of the object store's at `stores`, whose files are named by it.
 */
const countScript = (paths: readonly string[], stores: readonly string[]): string => {
  const quoted = (path: string) => `'${NODE_ROOT}${path.replaceAll("'", "'\\''")}'`;
  return [
    ...paths.map((path, index) => `[ -e ${quoted(path)} ] && n=$(timeout ${COUNT_SECONDS} du -sxB1 ${quoted(path)} 2>/dev/null) && echo "${index} ${"$"}{n%%[!0-9]*}"`),
    ...stores.map((path) => `find ${quoted(path)} -xdev -name '*_*.dat' -printf 'bucket %f %b\\n' 2>/dev/null`),
    "true",
  ].join("\n");
};

/** What `printed` by countScript says each path takes, by its index, and each bucket. Pure, for tests. */
export function counted(printed: string): { readonly paths: ReadonlyMap<number, number>; readonly buckets: ReadonlyMap<string, number> } {
  const paths = new Map<number, number>();
  const buckets = new Map<string, number>();
  for (const line of printed.split("\n")) {
    const path = /^(\d+) (\d+)$/u.exec(line);
    if (path) paths.set(Number(path[1]), Number(path[2]));
    const file = /^bucket (.+)_\d+\.dat (\d+)$/u.exec(line);
    // In blocks of 512 bytes.
    if (file) buckets.set(file[1] ?? "", (buckets.get(file[1] ?? "") ?? 0) + Number(file[2]) * 512);
  }
  return { paths, buckets };
}

/** A node's disk, and what it holds. */
export interface NodeStorage {
  readonly disk: NodeDisk;
  readonly held: readonly Held[];
  /** Of the object store's, what each bucket's volumes hold. */
  readonly buckets: readonly Held[];
}

/** The path on its node of `volume`, and the node, where it is of one node's disk. */
const pathOf = ({ spec }: V1PersistentVolume): { readonly path: string; readonly nodes: readonly string[] } | null => {
  const path = spec?.local?.path ?? spec?.hostPath?.path;
  if (path === undefined) return null;
  const nodes = (spec?.nodeAffinity?.required?.nodeSelectorTerms ?? []).flatMap(({ matchExpressions }) => (matchExpressions ?? []).filter(({ key }) => key === "kubernetes.io/hostname").flatMap(({ values }) => values ?? []));
  return { path, nodes };
};

/** What each node's disk holds, by what it is, counted by its node agent; what one does not count is left out. */
export const nodeStorage: Effect.Effect<readonly NodeStorage[], KubeApiError, KubeApi> = Effect.gen(function*() {
  const kube = yield* KubeApi;
  const [disks, volumes, agents] = yield* Effect.all([
    nodeDisks,
    kube.list<V1PersistentVolume>(kind("PersistentVolume")),
    kube.list<V1Pod>(kind("Pod"), { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("node-agent")) }),
  ], { concurrency: 3 });
  return yield* Effect.forEach(disks, (disk) =>
    Effect.gen(function*() {
      const agent = agents.find(({ spec, status }) => spec?.nodeName === disk.node && status?.phase === "Running");
      const none: NodeStorage = { disk, held: [], buckets: [] };
      if (agent === undefined) return none;
      const kept = volumes.flatMap((volume) => {
        const at = pathOf(volume);
        const claim = volume.spec?.claimRef?.name ?? "";
        return at === null || (at.nodes.length > 0 && !at.nodes.includes(disk.node)) ? [] : [{ what: volumeHolds(claim), path: at.path }];
      });
      const asked = [...NODE_PATHS.flatMap(({ what, paths }) => paths.map((path) => ({ what, path }))), ...kept];
      const stores = kept.filter(({ what }) => what === volumeHolds("seaweedfs-volume")).map(({ path }) => path);
      const { stdout } = yield* runIn({ namespace: NAMESPACE, pod: agent.metadata?.name ?? "", container: "node-agent" }, ["sh", "-c", countScript(asked.map(({ path }) => path), stores)]);
      const { paths, buckets } = counted(stdout);
      const sums = new Map<string, number>();
      for (const [index, { what }] of asked.entries()) if (paths.has(index)) sums.set(what, (sums.get(what) ?? 0) + (paths.get(index) ?? 0));
      return {
        disk,
        held: [...sums].map(([what, bytes]) => ({ what, bytes })),
        buckets: [...buckets].map(([bucket, bytes]) => ({ what: BUCKETS[bucket] ?? `the bucket ${bucket}`, bytes })),
      };
    }).pipe(Effect.orElseSucceed((): NodeStorage => ({ disk, held: [], buckets: [] }))), { concurrency: 4 });
});

/** Within how much of what its kubelet evicts below a disk is warned of: a twentieth of it, as what kubelet keeps is, or 5 GiB, as an upgrade's images take, whichever is more. */
const WARN_BYTES = 5 * 2 ** 30;

/** What a node's disk holds, in lines, the most first, what is under a hundredth of a GiB left out; and a warning where its kubelet is near stopping its pods. */
export function describeStorage({ disk, held, buckets }: NodeStorage): string[] {
  const { node, capacityBytes, availableBytes, evictsBelowBytes } = disk;
  const sized = (all: readonly Held[]) => all.flatMap(({ what, bytes }) => (bytes !== null && bytes >= 2 ** 30 / 100 ? [{ what, bytes }] : [])).toSorted((a, b) => b.bytes - a.bytes);
  const kinds = sized(held);
  const rest = capacityBytes - availableBytes - kinds.reduce((sum, { bytes }) => sum + bytes, 0);
  const left = availableBytes - evictsBelowBytes;
  return [
    `${node}'s disk: ${memoryText(availableBytes)} free of ${memoryText(capacityBytes)}, its pods stopped below ${memoryText(evictsBelowBytes)}`,
    ...(left < Math.max(WARN_BYTES, capacityBytes / 20)
      ? [`  Warning: ${left > 0 ? `${memoryText(left)} more and kubelet stops` : "kubelet stops"} the node's pods, alasio's among them, for want of disk: free some, or give it a larger one`]
      : []),
    ...kinds.flatMap(({ what, bytes }) => [
      `  ${memoryText(bytes)} ${what}`,
      ...(what === volumeHolds("seaweedfs-volume") ? sized(buckets).map((bucket) => `    ${memoryText(bucket.bytes)} ${bucket.what}`) : []),
    ]),
    ...(kinds.length > 0 && rest >= 2 ** 30 / 100 ? [`  ${memoryText(rest)} everything else on it, not the cluster's`] : []),
  ];
}
