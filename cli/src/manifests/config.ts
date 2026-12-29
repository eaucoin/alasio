/**
 * How alasio is installed: the settings an operator chooses, which alasio's command line
 * keeps in its config file as plain JSON, checked here: what is refused is said by its
 * key, and why. Every key may be left out for its default, and alasio's own images
 * default to this package's (../release.ts).
 *
 * A map of quantities given for resources adds to its defaults rather than replacing
 * them, so `{ "limits": { "cpu": "2" } }` keeps the default memory limit.
 */
import { isIPv4 } from "node:net";

import type { V1Affinity, V1EnvFromSource, V1Toleration } from "@kubernetes/client-node";
import { Effect, Predicate, Result, Schema, SchemaGetter, SchemaIssue } from "effect";

import { memoryBytes, memoryText } from "../capacity.ts";
import { EVICTION_MAX_POD_GRACE_SECONDS } from "../cluster/k3s.ts";
import { POOLS, restorePodName } from "../../../src/gateway/names.ts";
import { BAYMA_CONTAINER, BAYMA_STOP_SECONDS, SOCKET_PATH_MAX, standbyContainerSocket } from "../../../src/kube/sandbox-shape.ts";
import { type Language, LANGUAGES, LOADING_STALL_LEAST_SECONDS, LOADING_STALL_MOST_SECONDS, LOADING_STALL_SECONDS, NODE_AGENT_MEMORY_FLOOR } from "../../../src/node-agent/names.ts";
import { IMAGES } from "../release.ts";

/** The install configuration is not what alasio installs from; the message says which key and why. */
export class InstallConfigError extends Schema.TaggedError<InstallConfigError>()("InstallConfigError", {
  message: Schema.String,
}) {}

/** `schema`, which is `value` (as the config file would hold it) when its key is left out. */
export const defaulted = <S extends Schema.Top>(schema: S, value: S["Encoded"]) => schema.pipe(Schema.withDecodingDefaultKey(Effect.succeed(value)));

/** A string that matches `pattern`, which `message` says it must otherwise. */
export const matching = (pattern: RegExp, message: string) => Schema.String.check(Schema.isPattern(pattern, { message }));

const NAME = /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/u;

/**
 * How a restore from the bucket reads it unless the config says (sessions.snapshots.restoreReads):
 * straight from the store by URLs, as a test of two nodes has shown a restore read it across them.
 */
export const RESTORE_READS_DEFAULT = "presigned";

const Namespace = matching(NAME, "must be a namespace name");

/**
 * The longest name main's sessions' namespace may have: the one namespace whose sessions are
 * restored, and so kept in standbys (src/gateway/snapshots.ts, src/gateway/standbys.ts), whose
 * shims listen on sockets named after it on their nodes, the longest of them a container's own
 * (standbyContainerSocket), of bayma's container in a restore's pod of the pool of the longest
 * name. A longer one would leave that path past what a Unix socket's may be (SOCKET_PATH_MAX),
 * where no shim can listen. A branch environment's sessions are never restored.
 */
export const SESSIONS_NAMESPACE_MAX = SOCKET_PATH_MAX -
  Math.max(...Object.values(POOLS).map((pool) => standbyContainerSocket("", restorePodName(pool, "0".repeat(7)), BAYMA_CONTAINER).length));

const SessionsNamespace = Namespace.check(
  Schema.isMaxLength(SESSIONS_NAMESPACE_MAX, {
    message: `must be at most ${SESSIONS_NAMESPACE_MAX} characters long, as its standbys' sockets on their nodes are named after it, in a path no longer than a Unix socket's may be`,
  }),
);
const SecretName = matching(/^[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?$/u, "must be a Secret's name");
/** A Secret's name, or empty for none. */
const OptionalSecretName = matching(/^(|[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?)$/u, "must be a Secret's name, or empty");
export const NonEmpty = Schema.String.check(Schema.isMinLength(1, { message: "must not be empty" }));
export const AbsolutePath = matching(/^\//u, "must be an absolute path");
/** An http(s) URL, or empty for none. */
export const OptionalUrl = matching(/^(|https?:\/\/.+)$/u, "must be an http(s) URL, or empty");
const Id = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0, { message: "must be a user or group id" }));
const Bucket = matching(/^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/u, "must be a bucket's name");
const Size = matching(/^[0-9]+(\.[0-9]+)?(Ki|Mi|Gi|Ti|Pi|k|M|G|T|P)?$/u, "must be a storage size, such as 20Gi");
const PullPolicy = Schema.Literals(["Always", "IfNotPresent", "Never"]);
/** An image's digest, or empty for an image not pinned. */
const Digest = matching(/^(|sha256:[0-9a-f]{64})$/u, "must be a sha256 digest, or empty");

/** A JSON object, which the API server checks as the object it is (a toleration, say) when alasio is applied. */
const object = <T>() => Schema.declare((value): value is T => Predicate.isObject(value), { message: "must be an object" });

/** An image: its repository, its tag (this package's version when empty), and its digest, if pinned. */
const Image = (image: { readonly repository: string; readonly tag: string; readonly digest: string }) =>
  defaulted(
    Schema.Struct({
      repository: defaulted(NonEmpty, image.repository),
      tag: defaulted(Schema.String, image.tag),
      digest: defaulted(Digest, image.digest),
    }),
    {},
  );

/** A resource quantity; one given as a number (`2` CPUs) is that number's quantity. */
const Quantity = Schema.Union([Schema.String, Schema.Finite.pipe(Schema.decodeTo(Schema.String, { decode: SchemaGetter.String(), encode: SchemaGetter.Number() }))]);
const Quantities = Schema.Record(Schema.String, Quantity);
type Quantities = typeof Quantities.Type;

/** Quantities that add to `defaults`, or replace theirs. */
const quantities = (defaults: Quantities) =>
  defaulted(
    Quantities.pipe(
      Schema.decodeTo(Schema.Record(Schema.String, Schema.String), {
        decode: SchemaGetter.transform((given) => ({ ...defaults, ...given })),
        encode: SchemaGetter.passthrough(),
      }),
    ),
    {},
  );

/**
 * A container's resources, its requests and limits over `defaults`. What keeps the stack
 * up, the object store, the Valkeys, Neon's services, KEDA, the log, the sandbox service
 * and the collector, requests by default its VPA target on a box (which carries VPA's own
 * margin of 15 %), or what it was seen to use there with 15 % more where that is more, and
 * no less than it did before: kubelet, short of memory, evicts first the pods that use more
 * than they request, whatever their priority (./sizing.ts), and these then use less. VPA
 * sizes them from there as it measures them. A memory limit given under the default request is requested too, as no pod
 * requests more than its limit.
 */
const Resources = (defaults: { readonly requests: Quantities; readonly limits: Quantities }) =>
  defaulted(
    Schema.Struct({ requests: quantities(defaults.requests), limits: quantities(defaults.limits) }).pipe(
      Schema.decodeTo(Schema.Struct({ requests: Schema.Record(Schema.String, Schema.String), limits: Schema.Record(Schema.String, Schema.String) }), {
        decode: SchemaGetter.transform(({ requests, limits }) => {
          const { memory } = limits;
          const under = memory !== undefined && requests["memory"] === defaults.requests["memory"] && memoryBytes(memory) < memoryBytes(requests["memory"] ?? "0");
          return { requests: under ? { ...requests, memory } : requests, limits };
        }),
        encode: SchemaGetter.passthrough(),
      }),
    ),
    {},
  );

/** How many replicas a component runs: from `min` to `max`. */
export interface Scale {
  readonly min: number;
  readonly max: number;
}

const Count = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0, { message: "must be a number of replicas, 0 or more" }));

/**
 * How many partitions each environment's Telegram topic has: as many as its alasios may be at
 * most, each reading some, a chat's updates all in one, by its key. Fixed, as one added moves a
 * chat's later updates to another partition, ahead of its earlier ones where those are still to
 * be read: a topic is given more only while its alasio is stopped, as a cut-over stops it, with
 * nothing left to read (src/log/access.ts).
 */
export const TELEGRAM_PARTITIONS = 6;

/** What a component's scale may be beyond `min <= max`, as its component allows. */
interface ScaleLimits {
  /** Whether it is of the floor, what never sleeps, so its `min` is at least 1. */
  readonly floor: boolean;
  /** Whether a scaler moves it between `min` and `max`; without one, they are equal. */
  readonly scaled: boolean;
  /** The most replicas it runs, if any. */
  readonly most?: number;
}

/** What is wrong with `scale`, given `limits`: the key, and why; none when nothing is. */
function scaleProblem({ min, max }: Scale, { floor, scaled, most }: ScaleLimits): { readonly path: ReadonlyArray<string>; readonly issue: string } | undefined {
  if (min > max) return { path: ["max"], issue: "must be at least min" };
  if (floor && min === 0) return { path: ["min"], issue: "must be at least 1: it never sleeps" };
  if (!scaled && min !== max) return { path: ["max"], issue: "must equal min: nothing scales it between them" };
  if (most !== undefined && max > most) return { path: ["max"], issue: `must be at most ${most}` };
  return undefined;
}

/**
 * A component's scale, `scaling`, as every component declares it: `{ min, max }`, how
 * many replicas it runs. Equal, they fix the count; apart, the component's scaler moves
 * it between them; a `min` of 0 lets it sleep. One left out is its default, moved as far
 * as the other given needs: `{ min: 2 }` of a scale of 1 is 2 to 2.
 */
const Scaling = (defaults: Scale, limits: ScaleLimits) =>
  defaulted(
    Schema.Struct({ min: Schema.optionalKey(Count), max: Schema.optionalKey(Count) }).pipe(
      Schema.decodeTo(Schema.Struct({ min: Count, max: Count }).check(Schema.makeFilter((scale) => scaleProblem(scale, limits))), {
        decode: SchemaGetter.transform(({ min, max }) => ({
          min: min ?? Math.min(defaults.min, max ?? defaults.min),
          max: max ?? Math.max(defaults.max, min ?? defaults.max),
        })),
        encode: SchemaGetter.transform((scale) => scale),
      }),
    ),
    {},
  );

/** A volume: its size, and its StorageClass, the cluster's default when empty. */
const Storage = (size: string) => defaulted(Schema.Struct({ size: defaulted(Size, size), storageClassName: defaulted(Schema.String, "") }), {});

const Env = defaulted(Schema.Record(Schema.String, Schema.String), {});
const NodeSelector = defaulted(Schema.Record(Schema.String, Schema.String), {});
const Tolerations = defaulted(Schema.Array(object<V1Toleration>()), []);
const Affinity = defaulted(object<V1Affinity>(), {});
const Ids = defaulted(Schema.Array(Id), []);

/** A path of the machine the host profile mounts into alasio and each folder's bayma. */
const HostMount = Schema.Struct({
  name: matching(NAME, "must be a volume name"),
  hostPath: AbsolutePath,
  mountPath: AbsolutePath,
  readOnly: defaulted(Schema.Boolean, false),
  /** What must be at hostPath; empty checks nothing. */
  type: defaulted(Schema.Literals(["", "Directory", "DirectoryOrCreate", "File", "FileOrCreate", "Socket", "CharDevice", "BlockDevice"]), ""),
});

const Alasio = Schema.Struct({
  /** The bot's token and who may use it: a Secret with keys `token` and `allowedUserIds`. */
  telegram: Schema.Struct({ existingSecret: SecretName.annotateKey({ messageMissingKey: "is required: the Secret of the bot's token and allowed users" }) })
    .annotateKey({ messageMissingKey: "is required, with existingSecret" }),
  /** The harness a new conversation uses; empty leaves alasio's default. */
  defaultHarness: defaulted(Schema.Literals(["", "claude", "codex"]), ""),
  /** Claude Code's login: a Secret whose `key` holds a token from `claude setup-token`; none finds it in alasio's home. */
  claude: defaulted(Schema.Struct({ existingSecret: defaulted(OptionalSecretName, ""), key: defaulted(NonEmpty, "token") }), {}),
  env: Env,
  envFrom: defaulted(Schema.Array(object<V1EnvFromSource>()), []),
  resources: Resources({ requests: { cpu: "250m", memory: "768Mi" }, limits: { memory: "8Gi" } }),
  /** Whom alasio runs as, unless the host profile says. */
  runAsUser: defaulted(Id, 1000),
  runAsGroup: defaulted(Id, 1000),
  supplementalGroups: Ids,
  nodeSelector: NodeSelector,
  tolerations: Tolerations,
  affinity: Affinity,
  /**
   * How many alasios each environment runs: between `min` and `max`, as KEDA scales them on
   * what waits on their environment's topics and on its bound harnesses
   * (cli/src/manifests/alasio.ts); at most as many as its Telegram topic has partitions. None
   * while nothing waits, woken by the first update, event or harness bound; as many as drive
   * its conversations at once, each conversation by the one holding its worker's claim
   * (src/codex/worker-claims.ts).
   */
  scaling: Scaling({ min: 0, max: 3 }, { floor: false, scaled: true, most: TELEGRAM_PARTITIONS }),
  /**
   * How often KEDA looks at what alasio scales on, its relay of the Codex login, and the sandbox
   * and harness pools, in seconds: each second, as alasio asleep wakes only once KEDA has looked
   * and seen what waits, a press waiting on its answer within Telegram's 15 s above all, and a
   * bind that finds no free pod in its pool waits on that look too. Each look asks the log for
   * its groups' lags, a few requests of each environment's, and the gateway for each pool's
   * binds waiting.
   */
  pollingSeconds: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be at least 1" })), 1),
  /** How long none of what alasio scales on must have been seen before KEDA scales it back to `min`, in seconds. */
  cooldownSeconds: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0, { message: "must be 0 or more" })), 300),
  /**
   * The relay of each environment's Codex login to its harness pools' pods (src/codex/relay.ts,
   * cli/src/manifests/codex-login.ts): between `min` and `max`, as KEDA keeps it up while any of
   * the environment's Codex harnesses is bound, at none otherwise unless `min` says.
   */
  codexLogin: defaulted(Schema.Struct({
    scaling: Scaling({ min: 0, max: 1 }, { floor: false, scaled: true }),
    resources: Resources({ requests: { cpu: "10m", memory: "128Mi" }, limits: { memory: "512Mi" } }),
  }), {}),
});

/**
 * alasio's telemetry: everything (alasio's, its harnesses', bayma's, the lake's and the
 * stack's) goes through the stack's collector, by the log, to the lake, and to
 * otlpEndpoint too when one is set.
 */
const Telemetry = Schema.Struct({
  /** Where the collector also sends all it receives; empty sends it to the lake alone. */
  otlpEndpoint: defaulted(OptionalUrl, ""),
  otlpProtocol: defaulted(Schema.Literals(["http/protobuf", "http/json", "grpc"]), "http/protobuf"),
  /** A Secret whose `headersKey` holds the headers otlpEndpoint is sent, in OTEL_EXPORTER_OTLP_HEADERS's form. */
  headersSecret: defaulted(OptionalSecretName, ""),
  headersKey: defaulted(NonEmpty, "headers"),
  resourceAttributes: defaulted(Schema.String, ""),
  /** The port the sandbox service's receiver takes session sandboxes' telemetry on. */
  receiverPort: defaulted(Schema.Int.check(Schema.isBetween({ minimum: 1024, maximum: 65535 }, { message: "must be a port from 1024 to 65535" })), 4318),
  /** How many days of telemetry the lake keeps. */
  retentionDays: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be at least 1" })), 30),
  /**
   * The stack's collector, through which all of it goes, in two parts on one image
   * (images.collector): its gateway, which every producer exports to and which writes it to
   * the log, scaling on its CPU where min and max are apart; and its scraper, one replica,
   * which scrapes the stack and exports what it scrapes to the gateway.
   */
  collector: defaulted(
    Schema.Struct({
      gateway: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: true }),
          resources: Resources({ requests: { cpu: "50m", memory: "144Mi" }, limits: { memory: "512Mi" } }),
        }),
        {},
      ),
      scraper: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "50m", memory: "128Mi" }, limits: { memory: "512Mi" } }) }), {}),
    }),
    {},
  ),
});

/**
 * Sessions' whole-sandbox snapshots, taken where they run under gVisor
 * (sessions.runtimeClassName), by the node agent on each node sessions run on.
 */
const Snapshots = Schema.Struct({
  /**
   * How long a session's bayma runs no exec before its sandbox is snapshotted and its pod let
   * go: a duration such as 5m. Until then its pod is evicted by no drain, and its node is
   * removed by no node autoscaler (cli/src/manifests/disruption.ts boundBudget), so a drain
   * waits this long after a session's last exec, and longer for a session that goes on working.
   */
  releaseAfter: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) > 0 || "must be a duration such as 5m")), "5m"),
  /**
   * How often a session whose execs run is snapshotted live, its sandbox running on, from
   * that long after they began: the snapshot its pod, ended where it is, is restored from,
   * while bayma's state generation is still the one it caught. A duration such as 10m.
   */
  liveEvery: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) > 0 || "must be a duration such as 10m")), "10m"),
  /**
   * How long a session's bayma holds its stop when its pod is ended by other than alasio,
   * as a drain, another eviction through the API server (a preemption's, a NoExecute
   * taint's) or a deletion ends it, for alasio to snapshot it first as it releases a session
   * (bayma's --stop-wait-ms): its pod's grace period is this and 30 s more for bayma's own
   * stop. More than 15 s, as alasio looks for ending pods every 15 s, and at most as long as,
   * with bayma's 30 s, kubelet gives a pod it evicts as memory has been short a while
   * (EVICTION_MAX_POD_GRACE_SECONDS, of cli/src/cluster/k3s.ts), so its save is whole then too. The node agents run as a DaemonSet, which a drain leaves in
   * place. Each node snapshots two such sessions at a time, the others waiting their turn; one
   * whose snapshot fails, or whose turn comes once its bayma holds its stop no more, comes
   * back from bayma's checkpoints. A pod that ends where it is, with no grace or the kubelet's
   * own, as its sandbox's crash, an OOM kill, an eviction for the node's pressure, soft or
   * hard, or a graceful shutdown of its node ends it, takes no snapshot: the kubelet deletes
   * no pod first, and says why it ends one only once it has ended. The next turn brings it
   * back from its live snapshot while that still holds it, and otherwise from bayma's
   * checkpoints. A pod deleted outright, as kubectl delete --force or the removal of its Node
   * deletes it, or one ended that alasio is not running to see, as on a single node that a
   * drain empties of alasio too, the gateway releases as broken, and the next turn binds
   * another, whose bayma starts from its checkpoints, moving on from its live snapshot, which
   * no restore takes after. A duration
   * such as 90s.
   */
  stopWait: defaulted(
    Schema.String.check(Schema.makeFilter((duration) => {
      const seconds = durationSeconds(duration) ?? 0;
      const most = EVICTION_MAX_POD_GRACE_SECONDS - BAYMA_STOP_SECONDS;
      return (seconds > 15 && seconds <= most) || `must be a duration of more than 15s and at most ${most}s, as its pod stops within what kubelet gives one it evicts, such as 60s`;
    })),
    // The most: longer than a gateway's Lease goes unrenewed before another takes on what it was at (src/binder/bindings.ts
    // BINDING_TIMEOUT_MS), so a pod that ends as the gateway that was releasing it did is saved by the other.
    "90s",
  ),
  /**
   * How long a session's release may wait on a restore of its sandbox from the bucket that
   * still reads it, its save waiting for the pages it has not read, without one byte of them
   * served: past it, once the save has run a minute, that restore's reads are refused, so its
   * save fails, and the session comes back from bayma's checkpoints, rather than stay paused as
   * long as the store is away. A store that answers, however slowly, is not cut while it can
   * serve the rest within what alasio waits for a save (src/node-agent/names.ts
   * LOADING_SAVE_FLOOR_SECONDS). A duration of 30s at least, bayma's hook's own bound, and 9m at
   * most, such as 90s.
   */
  loadingStallWait: defaulted(
    Schema.String.check(Schema.makeFilter((duration) => {
      const seconds = durationSeconds(duration) ?? 0;
      return (seconds >= LOADING_STALL_LEAST_SECONDS && seconds <= LOADING_STALL_MOST_SECONDS) ||
        `must be a duration of ${LOADING_STALL_LEAST_SECONDS}s to ${LOADING_STALL_MOST_SECONDS / 60}m, such as 90s`;
    })),
    `${LOADING_STALL_SECONDS}s`,
  ),
  /** The most of snapshots each node keeps on its disk, for restores there. */
  nodeCache: defaulted(Size, "5Gi"),
  /**
   * Whether a snapshot's image is uploaded in one pass: each of its files hashed as it uploads,
   * all of them at once; the images it refers to, which its parent's manifest says the bucket
   * holds, looked at only once it is committed; and its manifest written beside its commit. A
   * release is durable in the store sooner by the hashes' read, the uploads one after another,
   * and the store's round trips that waited on each other: some 5 to 25% sooner, its live saves'
   * some 20%, their pauses as long. On unless set off.
   */
  onePassSaves: defaulted(Schema.Boolean, true),
  /**
   * Whether a restore from the bucket keeps its snapshot's pages metadata on the node, all a
   * delta of its image reads of it, so that the restored session's next save is a delta of it,
   * as one restored from the node's cache's is, rather than its whole memory again until the
   * node has fetched the image whole: some 7 times fewer bytes and a quarter of the time to
   * durable, for a save within the minutes a 1 GiB image takes to fetch. On unless set off.
   */
  deltaAfterColdRestore: defaulted(Schema.Boolean, true),
  /**
   * Whether a restore from the bucket, under a gVisor release that can, writes the pages it reads
   * through to its node's snapshot cache, so the node need not download the snapshot again for
   * the session's next one (src/node-agent/agent.ts fetchLater); off unless said, as it slows
   * the restore's loading on a node whose cache and store share a disk.
   */
  restoreWritesCache: defaulted(Schema.Boolean, false),
  /**
   * How a restore from the bucket reads it: `proxy`, through its node's agent, which signs each
   * read for it (src/node-agent/store-proxy.ts); or `presigned`, under a gVisor release that can,
   * straight from the store by a URL the agent presigns of each file it reads, holding no
   * credentials, its reads followed by what its gofer counts, its node admitted to the bundled
   * store's S3 port, as every node is, by its addresses (src/node-agent/store-urls.ts,
   * src/gateway/store-admission.ts), sparing the agent the work of the proxy. Chosen here, at install time,
   * and said by the agent's metric alasio.node_agent.restore_read_path; a restore never falls
   * back from one to the other. RESTORE_READS_DEFAULT, `presigned`, unless said. A node's
   * addresses are taken to be those of k3s's CNI, flannel, whose host-side interfaces a node
   * reaches the store's pods from: under another, its restores by URLs reach the store on no node
   * but the store's own, so an installation on one reads through the agents, `proxy`.
   */
  restoreReads: defaulted(Schema.Literals(["proxy", "presigned"]), RESTORE_READS_DEFAULT),
  /**
   * The node agent, which takes snapshots on its node and prepares them there. Its memory
   * request is its own, as measured (NODE_AGENT_OWN_BYTES, src/node-agent/names.ts); its
   * limit is at least that and its budget of what it holds written and not yet on the disk
   * (NODE_AGENT_MEMORY_FLOOR, 224 MiB), and leaves room over both for the page cache it
   * reads through, which the kernel reclaims under it. Its CPU request is its weight when its
   * node's CPU is all taken, as a save beside a restore takes it: at 250m, against a session's
   * 100m and the store's 20m, what it does for the node's restores (prepare, standby restore,
   * resume) waits less on a save's sandbox and store; at 20m it waited a third of a restore's
   * time beside a release, against 6 % unloaded. It is a quarter of a core of the node's
   * allocatable CPU held for it (cores less kube-reserved's and system-reserved's 250m each).
   */
  nodeAgent: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "250m", memory: "160Mi" }, limits: { memory: "512Mi" } }) }), {}),
});

/**
 * The webhook intake (./webhook.ts), the one thing of alasio's the internet reaches,
 * which Telegram delivers each environment's bot's updates to, on `port` of
 * `publicAddress`, over HTTPS with a certificate of its own that alasio uploads to
 * Telegram as it registers each bot. How it is reached its target makes (`exposure`,
 * alasio's own to say): on this machine's address, from k3s on it, which then needs
 * `publicAddress` to be that address, and binds it alone, leaving the machine's other
 * addresses' port to whatever has it; on its node's, in Docker, whose port the machine
 * maps; or through a LoadBalancer Service. `publicAddress` is the address Telegram is told,
 * which its certificate is made for: the machine's, or the LoadBalancer's, or a name of
 * either. On a machine's or a node's address it runs one replica. `sources` are the
 * networks it takes its port from on this machine's address or a LoadBalancer's, its
 * NetworkPolicy's and the LoadBalancer's: Telegram's, as its Bot API's guide to webhooks
 * lists them (core.telegram.org/bots/webhooks), which Telegram may change; a change shows
 * in each bot's getWebhookInfo as a last error, which alasio logs and alasio status says,
 * each pointing here, where it is set.
 */
const Webhook = Schema.Struct({
  publicAddress: defaulted(matching(/^(|(\d{1,3}\.){3}\d{1,3}|[a-z0-9]([-a-z0-9.]{0,251}[a-z0-9])?)$/u, "must be an IPv4 address or a host name, or empty"), ""),
  /** One of the ports Telegram delivers to. */
  port: defaulted(Schema.Literals([443, 80, 88, 8443]), 443),
  exposure: defaulted(Schema.Literals(["hostAddress", "node", "loadBalancer"]), "node"),
  sources: defaulted(
    Schema.Array(matching(/^[0-9.]+\/[0-9]{1,2}$/u, "must be an IPv4 CIDR")).check(Schema.isMinLength(1, { message: "must list a network at least" })),
    ["149.154.160.0/20", "91.108.4.0/22"],
  ),
  scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false }),
  resources: Resources({ requests: { cpu: "10m", memory: "48Mi" }, limits: { memory: "192Mi" } }),
});

/**
 * The least memory the log's broker is given: the heap of 512 MiB it is run at (./log.ts),
 * and the JVM's own beside it.
 */
export const LOG_MEMORY = "768Mi";

/** A segment of the log's partitions at most: what its retention deletes at once, a closed one. */
export const LOG_SEGMENT_BYTES = 64 * 1024 * 1024;

/** How many partitions the log's telemetry topics have together: three topics, of as many as the lake's intake runs replicas at most. */
const telemetryPartitions = (config: Pick<InstallConfig, "lake">): number => 3 * Math.max(1, config.lake.intake.scaling.max);

/**
 * How many bytes each partition of the log's telemetry topics keeps at most: three
 * quarters of a node's volume shared among them, the rest Telegram's topics' and KRaft's,
 * less the segment each writes beside those it keeps, as retention deletes closed segments
 * alone.
 */
/** How much longer than the filer store's backups go back the log keeps its records: the day a restore and the lake's reconciliation take, and more. */
export const LOG_RETENTION_MARGIN_HOURS = 24;

/**
 * How far back the filer store's backups go, in hours: `keep` of them, taken on `schedule`
 * at a fixed minute of every hour, of every Nth hour, or of a fixed hour each day; null for a
 * schedule of another form, which is not known so.
 */
export function filerStoreBackupHours({ schedule, keep }: { readonly schedule: string; readonly keep: number }): number | null {
  const [minute = "", hour = "", ...rest] = schedule.trim().split(/\s+/u);
  if (rest.length !== 3 || rest.some((field) => field !== "*") || !/^[0-9]+$/u.test(minute)) return null;
  const every = hour === "*" ? 1 : /^\*\/([1-9][0-9]*)$/u.exec(hour)?.[1];
  if (every !== undefined) return Number(every) * keep;
  return /^[0-9]+$/u.test(hour) ? 24 * keep : null;
}

export function telemetryRetentionBytes(config: Pick<InstallConfig, "log" | "lake">): number {
  return Math.floor((memoryBytes(config.log.storage.size) * 3) / 4 / telemetryPartitions(config)) - LOG_SEGMENT_BYTES;
}

/**
 * The log (./log.ts), beside Neon: Apache Kafka in KRaft, its partitions' segments on a
 * volume of each of its nodes, which KRaft's metadata, its principals and ACLs among it,
 * is on too. Its nodes are brokers and KRaft's controllers both, 1, or 3 in a quorum, their
 * count set as the log is made and never changed after, as KRaft's voters are fixed. It is
 * a buffer, not a store: what it holds is kept for `retention`, within its volume, the lake
 * keeping what is read from it. That is also what the lake's telemetry is refilled from where
 * the lake loses files, as a restore of the filer store's oldest backup loses what was written
 * since (filerStoreBackupHours): so it keeps them, and a day more, LOG_RETENTION_MARGIN_HOURS.
 */
const Log = Schema.Struct({
  scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false, most: 3 }),
  retention: defaulted(matching(/^[1-9][0-9]*h$/u, "must be a number of hours, such as 24h"), "72h"),
  storage: Storage("4Gi"),
  resources: Resources({ requests: { cpu: "100m", memory: "912Mi" }, limits: { memory: "1Gi" } }),
});

const Sessions = Schema.Struct({
  namespace: defaulted(SessionsNamespace, "alasio-sessions"),
  createNamespace: defaulted(Schema.Boolean, true),
  /** The RuntimeClass sessions run under, gVisor's, whose checkpoints their snapshots are. */
  runtimeClassName: defaulted(matching(/^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$/u, "must name a RuntimeClass, gVisor's"), "gvisor"),
  /** A new session's workspace: its quota, of workspace storage. */
  storage: defaulted(Schema.Struct({ size: defaulted(Size, "10Gi") }), {}),
  resources: Resources({ requests: { cpu: "250m", memory: "512Mi" }, limits: { cpu: "2", memory: "2Gi" } }),
  /** The resolvers sessions with internet access use. */
  fullModeNameservers: defaulted(
    Schema.Array(Schema.String.check(Schema.makeFilter((address) => isIPv4(address) || "must be an IPv4 address"))).check(
      Schema.isMinLength(1, { message: "must list from one to three resolvers" }),
      Schema.isMaxLength(3, { message: "must list from one to three resolvers" }),
    ),
    ["1.1.1.1", "8.8.8.8"],
  ),
  /** What sessions with internet access may not reach. */
  blockedCidrs: defaulted(
    Schema.Array(matching(/^[0-9.]+\/[0-9]{1,2}$/u, "must be an IPv4 CIDR")),
    ["0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16", "172.16.0.0/12", "192.168.0.0/16", "224.0.0.0/4", "240.0.0.0/4"],
  ),
  nodeSelector: NodeSelector,
  tolerations: Tolerations,
  snapshots: defaulted(Snapshots, {}),
  /**
   * The languages of the sandboxes' image besides Python and Bun, which every node keeps on its disk: `keep`, those it keeps
   * too, of `c` (C and C++), `csharp`, `go`, `lean` and `rust`, or `all`. Any other is fetched from the registry as a session
   * first uses it, what it reads alone, and deleted once none has for `unusedFor`, or sooner, an hour from its last use at the
   * soonest, where the disk is short (src/node-agent/languages.ts). None by default, as they are most of the image. On the nodes
   * alasio makes: a cluster's own pull the image whole.
   */
  languages: defaulted(
    Schema.Struct({
      keep: defaulted(Schema.Union([Schema.Literal("all"), Schema.Array(Schema.Literals(Object.keys(LANGUAGES) as Language[]))]), []),
      unusedFor: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) >= 60 || "must be a duration of a minute or more, such as 168h")), "168h"),
    }),
    {},
  ),
  /**
   * The sandbox pools' free pods, of each of a session's internets (cli/src/manifests/
   * sandbox-gateway.ts): `min` kept running before any is bound, more made, to `max`, for
   * the binds that wait for one.
   */
  pools: Scaling({ min: 1, max: 10 }, { floor: false, scaled: true }),
  /** The sandbox gateway, which binds a session's workspace to a pool's pod. */
  gateway: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "20m", memory: "256Mi" }, limits: { memory: "256Mi" } }) }), {}),
  /**
   * Whether a chat's session is promoted, restored ahead of its turn as the chat's message reaches the webhook intake, which
   * asks the gateway for it, alasio telling the gateway which session each chat's last turn ran in (src/gateway/promotes.ts);
   * and, on the host profile, a folder chat's folder instance, made ahead of its turn where it was let go, the gateway keeping
   * which one each chat's last turn ran in across its restarts (src/gateway/folder-hints.ts).
   */
  promote: defaulted(Schema.Boolean, false),
  /**
   * Whether an idle session is frozen rather than released, its sandbox paused on its node, kept with all it holds and its
   * pod's request, and thawed as it is asked of again, once its last save is in the store (src/gateway/sessions.ts).
   */
  freeze: defaulted(Schema.Boolean, false),
  /**
   * Whether a frozen session held long enough is reclaimed: its sandbox's memory but what it used last moved to alasio's swap on
   * its node, encrypted (cli/src/cluster/swap.ts, src/node-agent/reclaim.ts), and read back as its
   * thaw touches it. On a machine alasio installs k3s on alone (the host target), where idle sessions are frozen.
   */
  reclaim: defaulted(Schema.Boolean, false),
  /**
   * The longest a frozen session is held past its last request, where idle sessions are frozen, whatever the tier policy says
   * (src/gateway/tiers.ts), never less than `snapshots.releaseAfter`: an hour by default, as a frozen session holds its pod's
   * request, which nothing else may take, until a soak says how long holds may run; none, null, the policy alone deciding.
   */
  frozenHoldMax: defaulted(Schema.NullOr(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) > 0 || "must be a duration such as 2h"))), "1h"),
  /**
   * What the pods of a node outside alasio's namespaces request of its memory, which the sandbox gateway does not read, as it
   * reckons a node's room for a promote's or a restore's pod, and keeps a sandbox's request of it free beside frozen sessions
   * (src/gateway/node-memory.ts): k3s's own on alasio's own nodes; on a cluster whose nodes run other pods, what those request.
   */
  otherPodsReserve: defaulted(Size, "256Mi"),
  /** The session telemetry receiver, which bound pods' bayma exports to. */
  receiver: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "20m", memory: "160Mi" }, limits: { memory: "256Mi" } }) }), {}),
});

/**
 * Conversations' harnesses (cli/src/manifests/harness-pools.ts): each conversation's harness
 * host runs in a pod of its harness's pool, bound to it by the sandbox gateway while it has work
 * and let go of once it has had none for `pools.releaseAfter`; each pool keeps
 * `pools.scaling.min` free, and makes more, to its max, for the binds that wait for one. A
 * session conversation's pod holds its harness alone, its commands run in its session's
 * sandbox; a folder conversation's holds what its harness runs there too, as Codex's shell
 * runs its commands in the folder, builds and dev servers among them.
 */
const Harness = Schema.Struct({
  pools: defaulted(
    Schema.Struct({
      scaling: Scaling({ min: 1, max: 5 }, { floor: false, scaled: true }),
      releaseAfter: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) > 0 || "must be a duration such as 5m")), "5m"),
    }),
    {},
  ),
  session: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "100m", memory: "384Mi" }, limits: { memory: "1536Mi" } }) }), {}),
  folder: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "100m", memory: "512Mi" }, limits: { memory: "3Gi" } }) }), {}),
  /**
   * Whether a session conversation's session is bound as its harness's pod is, the two at once,
   * rather than once its harness is bound (src/harness/pooled-host.ts): so a released session's
   * restore and its harness's pod overlap, which shortens such a turn's wait by the harness's bind.
   */
  bindSessionAhead: defaulted(Schema.Boolean, true),
});

/** The bayma this release's sandboxes' image is made of (sandbox/agent/Dockerfile), as an installation names another for its folder instances. */
export const HOST_BAYMA_IMAGE = {
  repository: "ghcr.io/eaucoin/bayma",
  tag: "0.15.21",
  digest: "sha256:e81a3d345ace84feea89dac755dbf3311d1778917e085ef0092f9abe76ac3de9",
} as const;

const Host = Schema.Struct({
  /** The host profile: folder workspaces on the machine's own files. Privileged, for a single-node cluster the operator owns. */
  enabled: defaulted(Schema.Boolean, false),
  namespace: defaulted(Namespace, "alasio-host"),
  createNamespace: defaulted(Schema.Boolean, true),
  /**
   * The bayma of the folder instances: the sandboxes' own image unless the installation names another, so the machine holds one
   * copy of its languages, kept as `sessions.languages` says.
   */
  baymaImage: defaulted(Schema.NullOr(Image(HOST_BAYMA_IMAGE)), null),
  /** The operator's user and home, which alasio and each folder's bayma run as and in. */
  uid: defaulted(Id, 1000),
  gid: defaulted(Id, 1000),
  supplementalGroups: Ids,
  home: defaulted(AbsolutePath, "/home/operator"),
  /** Where folder workspaces' bayma keeps its state, under a mount. */
  stateRoot: defaulted(AbsolutePath, "/home/operator/.alasio/bayma"),
  /** How long a folder conversation's instance runs no exec before it is released, its REPL sessions saved whole as it stops (src/gateway/folders.ts). */
  releaseAfter: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) > 0 || "must be a duration such as 1h")), "1h"),
  mounts: defaulted(Schema.Array(HostMount), []),
  /** The directory folder workspaces are created under, a path of the mounts; empty leaves alasio's default. */
  workspaceRoot: defaulted(matching(/^(|\/.*)$/u, "must be an absolute path, or empty"), ""),
  /** Whether alasio's home is the operator's rather than its volume. */
  alasioHome: defaulted(Schema.Boolean, true),
  env: Env,
  /**
   * A folder instance's, the operator's workbench in its folder: its request what a box's instance was seen to use at its
   * peak, 1.9 GiB, with 15 % more, in 16Mi steps; its limit room for a typecheck and two test processes beside its REPLs.
   */
  resources: Resources({ requests: { cpu: "100m", memory: "2240Mi" }, limits: { memory: "4Gi" } }),
});

/** A service of Neon's with a volume. */
const NeonStored = (size: string, resources: Parameters<typeof Resources>[0]) =>
  defaulted(Schema.Struct({ storage: Storage(size), resources: Resources(resources) }), {});

/** A service of Neon's without one. */
const NeonService = (resources: Parameters<typeof Resources>[0]) => defaulted(Schema.Struct({ resources: Resources(resources) }), {});

const Neon = Schema.Struct({
  image: Image({
    repository: "neondatabase/neon",
    tag: "release-9129",
    digest: "sha256:166022a72bf9983eba96d061d794f4740edbd4c3301e66202c1180acce9a323c",
  }),
  computeImage: Image({
    repository: "neondatabase/compute-node-v17",
    tag: "release-compute-9073",
    digest: "sha256:ed6a613231d7026b4df8b00563444b9f33745370a3b3f0a2183e723f460ba974",
  }),
  controllerDbImage: Image({
    repository: "postgres",
    tag: "17-bookworm",
    digest: "sha256:639ab7ceb90e13123085b741fb31ef493fba25463002f6da665352e7b534b652",
  }),
  /** Whom Neon's services run as, owning their volumes. */
  runAsUser: defaulted(Id, 1000),
  runAsGroup: defaulted(Id, 1000),
  safekeepers: defaulted(
    Schema.Struct({
      /** How many safekeepers hold each timeline's WAL: a count, which neon-control registers them by. */
      scaling: Scaling({ min: 3, max: 3 }, { floor: true, scaled: false, most: 7 }),
      storage: Storage("20Gi"),
      resources: Resources({ requests: { cpu: "50m", memory: "96Mi" }, limits: { memory: "1Gi" } }),
    }),
    {},
  ),
  pageserver: defaulted(
    Schema.Struct({
      /**
       * How many pageservers serve the tenant's shards: a count, each registering itself
       * with the storage controller, which keeps it; lowered, alasio up refuses, saying so.
       */
      scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false }),
      storage: Storage("50Gi"),
      resources: Resources({ requests: { cpu: "100m", memory: "256Mi" }, limits: { memory: "4Gi" } }),
    }),
    {},
  ),
  storageController: NeonService({ requests: { cpu: "20m", memory: "64Mi" }, limits: { memory: "512Mi" } }),
  storageBroker: NeonService({ requests: { cpu: "20m", memory: "64Mi" }, limits: { memory: "256Mi" } }),
  controllerDb: NeonStored("2Gi", { requests: { cpu: "50m", memory: "64Mi" }, limits: { memory: "512Mi" } }),
  /** neon-control, alasio's stand-in for Neon's control plane: a count, its replicas sharing its record of the branches. */
  control: defaulted(
    Schema.Struct({
      scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false }),
      resources: Resources({ requests: { cpu: "20m", memory: "112Mi" }, limits: { memory: "256Mi" } }),
    }),
    {},
  ),
  /** Neon's proxy, which every client of the computes connects through, and which wakes them: a count. */
  proxy: defaulted(
    Schema.Struct({
      scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false }),
      resources: Resources({ requests: { cpu: "20m", memory: "128Mi" }, limits: { memory: "256Mi" } }),
    }),
    {},
  ),
  compute: defaulted(
    Schema.Struct({
      /** How long the compute may have no client session before it sleeps, until the next connection wakes it: a duration of 1m or more. */
      suspendAfter: defaulted(
        Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) >= 60 || "must be a duration of 1m or more, such as 5m")),
        "5m",
      ),
      resources: Resources({ requests: { cpu: "250m", memory: "384Mi" }, limits: { memory: "4Gi" } }),
    }),
    {},
  ),
  /**
   * How many shards the storage controller splits alasio's tenant into, across the
   * pageservers: a power of two, at most 16. A split is one-way, as Neon merges no shards:
   * raised, the tenant is split; lowered, alasio up refuses, saying so.
   */
  shards: defaulted(
    Schema.Int.check(Schema.makeFilter((shards) => (shards >= 1 && shards <= 16 && (shards & (shards - 1)) === 0) || "must be a power of two from 1 to 16")),
    1,
  ),
  /**
   * How long the database's history is kept: how far back a branch can be made from, or the
   * database read as it was; and how long past it what Neon deletes from the bucket stays there,
   * to recover from a deletion that should not have been. Each is a duration of an hour or more,
   * a day by default; the bucket holds that much of what the database wrote beside its data, so
   * shorter ones suit a small disk.
   */
  history: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) >= 3600 || "must be a duration of an hour or more, such as 24h")), "24h"),
  recoverable: defaulted(Schema.String.check(Schema.makeFilter((duration) => (durationSeconds(duration) ?? 0) >= 3600 || "must be a duration of an hour or more, such as 24h")), "24h"),
  /** Each branch's read replica, which its lake loads from, beside its primary: smaller, as it serves the loader alone. */
  readReplica: defaulted(
    Schema.Struct({ resources: Resources({ requests: { cpu: "100m", memory: "192Mi" }, limits: { memory: "1Gi" } }) }),
    {},
  ),
  /**
   * A daily logical dump of alasio's database to the object store, and a copy of
   * JuiceFS's newest dump of workspace storage's metadata beside it; of each, the last
   * `keep` kept.
   */
  backup: defaulted(
    Schema.Struct({
      enabled: defaulted(Schema.Boolean, true),
      schedule: defaulted(Schema.String.check(Schema.isMinLength(9, { message: "must be a cron schedule" })), "17 3 * * *"),
      keep: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be at least 1" })), 14),
    }),
    {},
  ),
  nodeSelector: NodeSelector,
  tolerations: Tolerations,
});

/** The Valkey of workspace storage's metadata and of the object store's filers. */
const VALKEY_IMAGE = { repository: "valkey/valkey", tag: "9.1.2-alpine", digest: "sha256:48332870af354a799964c0012ae1194a0bf2bf894eb508f945810596dc2d8d11" };

/** What an entry of the filer store, an object or a directory, takes in its Valkey: 1,339 bytes as measured, rounded up. */
const FILER_STORE_ENTRY_BYTES = 1400;

/** The filer store's `maxmemory` for `entries`: what they take and a quarter more, in whole 64 MiB. */
export function filerStoreMaxmemoryBytes(entries: number): number {
  const unit = 64 * 2 ** 20;
  return Math.ceil((entries * FILER_STORE_ENTRY_BYTES * 1.25) / unit) * unit;
}

const ObjectStore = Schema.Struct({
  /**
   * SeaweedFS, run beside Neon, as its parts: masters, which place objects on volume
   * servers, which keep them; filers, which keep the store's namespace in a Valkey of its
   * own, the filer store, so every filer sees what any has written; and S3 gateways, on the
   * filers. Each takes its scale; the gateways', apart, scale on their CPU.
   */
  bundled: defaulted(
    Schema.Struct({
      enabled: defaulted(Schema.Boolean, true),
      image: Image({
        repository: "chrislusf/seaweedfs",
        tag: "4.54",
        digest: "sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15",
      }),
      /**
       * How many copies of each object are kept, as SeaweedFS's replication says it: 000,
       * one; 00N, N more, each on another volume server, so N + 1 of them at least. A copy
       * outlives a disk's loss only on another disk: volume servers whose volumes are on one
       * disk, as local-path's are on one node's, lose every copy with it, and need room
       * there for all of them. Where copies are kept, each volume server is on a node of
       * its own while there are as many, one left unplaced rather than beside another, and
       * what a lost server held is copied again, each hour, onto the others. Changed, it
       * holds for what is written from then on at once, and for what was written before
       * from the next hour's lifecycle pass, which sets each volume's own to it and copies
       * each that lacks copies; until then, those are kept as they were.
       */
      replication: defaulted(matching(/^00[0-9]$/u, "must be 000, or 00N for N more copies, each on another volume server"), "000"),
      /**
       * The masters, 1, or 3 in Raft, each with a volume of its state; their count is set
       * as the store is made, and never changed after: fewer would lose what their Raft
       * keeps, and one master's state, made without peers, is no Raft's that more could join.
       */
      masters: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false, most: 3 }),
          storage: Storage("1Gi"),
          resources: Resources({ requests: { cpu: "10m", memory: "208Mi" }, limits: { memory: "512Mi" } }),
        }),
        {},
      ),
      /**
       * The volume servers, each keeping objects on a volume of its own. Their count is
       * lowered only once those it would remove hold no volumes, moved to the others first.
       */
      volumeServers: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false }),
          storage: Storage("100Gi"),
          /** The most volumes each keeps, each up to 1GiB. */
          volumes: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(30, { message: "must be at least 30" })), 200),
          /**
           * The disk each leaves free. Once its disk has less free, a volume server takes no
           * more writes; once none takes any, nor does the store, as each of its filers'
           * writes is logged to a volume: `alasio status`, the Stack health dashboard and an
           * alert say how near each is.
           */
          minFreeSpace: defaulted(matching(/^[0-9]+(KiB|MiB|GiB|TiB)$/u, "must be a size in KiB, MiB, GiB or TiB"), "5GiB"),
          /**
           * Its limit holds the page cache its reads go through, which the kernel charges to
           * it: under 2Gi it reclaimed and read again about as much as it served, for half as
           * much CPU more again. Its request is its working set, which leaves out that cache,
           * kept inactive: up to 569 MiB, as objects are uploaded.
           */
          resources: Resources({ requests: { cpu: "50m", memory: "576Mi" }, limits: { memory: "4Gi" } }),
        }),
        {},
      ),
      /** The filers, started one after another. */
      filers: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: false }),
          resources: Resources({ requests: { cpu: "20m", memory: "368Mi" }, limits: { memory: "1Gi" } }),
        }),
        {},
      ),
      /** The S3 gateways, the store's endpoint. */
      gateways: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: true }),
          // Room for what its GETs hold in flight, 1 GiB at most, beside the rest
          // (./object-store.ts gatewayUploadBufferMiB).
          resources: Resources({ requests: { cpu: "20m", memory: "576Mi" }, limits: { memory: "2Gi" } }),
        }),
        {},
      ),
      /**
       * The filers' store: a Valkey of its own, its memory sized for `entries`, the store's
       * objects and directories, as about 1.4 KB each, with a quarter more. Full, it
       * refuses writes, and the store with it: an alert says when it nears that.
       */
      filerStore: defaulted(
        Schema.Struct({
          image: Image(VALKEY_IMAGE),
          storage: Storage("2Gi"),
          entries: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(10_000, { message: "must be at least 10000" })), 150_000),
          resources: Resources({ requests: { cpu: "10m", memory: "176Mi" }, limits: { memory: "512Mi" } }),
          /**
           * A snapshot of the filer store on `schedule`, hourly, onto a volume of its own,
           * the last `keep` kept. One put back rolls the store's namespace back to when it
           * was taken, so what was written since is lost, as an hour's at most. On a
           * cluster of several nodes the volume is made on another node than the filer
           * store's where one can take it, so a node's loss takes one of the two alone; on
           * a single node, its disk's loss takes both.
           */
          backups: defaulted(
            Schema.Struct({
              enabled: defaulted(Schema.Boolean, true),
              schedule: defaulted(Schema.String.check(Schema.isMinLength(9, { message: "must be a cron schedule" })), "23 * * * *"),
              keep: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(1, { message: "must be at least 1" })), 48),
              storage: Storage("10Gi"),
            }),
            {},
          ),
        }),
        {},
      ),
    }),
    {},
  ),
  /**
   * Or an S3-compatible store of the operator's: its endpoint, region, and a Secret with
   * `accessKey` and `secretKey`; and a Secret of the same
   * keys for a key of the store's that reaches the snapshots bucket alone, which only the
   * node agents hold, as what writes that bucket writes what they restore as root: the
   * first key may not write it, and Neon's setup, which tries, refuses one that can. The
   * store must honour conditional requests, `If-Match` on a PUT and a DELETE and
   * `If-None-Match: *` on a PUT, each checked with its write, as AWS's S3 does: the node agents
   * commit and spend a workspace's snapshots only as the bucket holds them as read. Each agent
   * proves its store does once it serves, with an object of its own under `.alasio/probes/`, and
   * stops, saying so, on a store that ignores them or says it implements none (501)
   * (src/node-agent/s3.ts checkConditions); one whose probe fails otherwise, as a key refused
   * the bucket (403) or a store not reached, serves on, warning, and proves it again later, its
   * commits and spends failing meanwhile as that store answers them.
   */
  external: defaulted(
    Schema.Struct({
      endpoint: defaulted(OptionalUrl, ""),
      region: defaulted(NonEmpty, "us-east-1"),
      existingSecret: defaulted(OptionalSecretName, ""),
      snapshotsSecret: defaulted(OptionalSecretName, ""),
    }),
    {},
  ),
  buckets: defaulted(
    Schema.Struct({
      neon: defaulted(Bucket, "neon"),
      lake: defaulted(Bucket, "lake"),
      backups: defaulted(Bucket, "backups"),
      /** Workspace storage's data; an external store must have it already, as it must the others. */
      workspaces: defaulted(Bucket, "workspaces"),
      /** Session sandboxes' snapshots, when sessions run under gVisor (sessions.runtimeClassName); an external store must have it then, as it must the others. */
      snapshots: defaulted(Bucket, "snapshots"),
    }),
    {},
  ),
});

/** The seconds of a duration, as alasio's settings and JuiceFS take one (1h, 1h30m, 90s), or null when it is none. */
export function durationSeconds(duration: string): number | null {
  const match = /^(?:([0-9]+)h)?(?:([0-9]+)m)?(?:([0-9]+)s)?$/u.exec(duration);
  if (!match || duration === "") return null;
  return Number(match[1] ?? 0) * 3600 + Number(match[2] ?? 0) * 60 + Number(match[3] ?? 0);
}

/**
 * The cron schedule of something done every `duration`: of whole minutes, 5 or more, that
 * divide an hour, at those minutes of each hour; of whole hours that divide a day, on the
 * hour, at those hours of each day; null for another, which no cron line keeps evenly. Pure, for tests.
 */
export function everyIntervalCron(duration: string): string | null {
  const seconds = durationSeconds(duration);
  if (seconds === null || seconds < 300 || seconds % 60 !== 0) return null;
  const minutes = seconds / 60;
  if (minutes < 60) return 60 % minutes === 0 ? `*/${minutes} * * * *` : null;
  const hours = minutes / 60;
  if (!Number.isInteger(hours) || 24 % hours !== 0) return null;
  return hours === 24 ? "0 0 * * *" : `0 */${hours} * * *`;
}

/** Valkey, the file system's metadata engine. */
const Valkey = Schema.Struct({
  image: Image(VALKEY_IMAGE),
  /** Its snapshots and append-only file. */
  storage: Storage("2Gi"),
  /** What it may hold, half its memory limit, leaving room for the fork that writes its snapshots; about a million files at 384mb. */
  maxmemory: defaulted(matching(/^[0-9]+(kb|mb|gb)$/u, "must be an amount of memory such as 384mb"), "384mb"),
  resources: Resources({ requests: { cpu: "20m", memory: "64Mi" }, limits: { memory: "768Mi" } }),
});

/**
 * Workspace storage: each session's workspace a directory of one JuiceFS file system, its
 * metadata in a Valkey of alasio's own and its data in the object store's `workspaces`
 * bucket, which each node mounts whole (./sandbox-gateway.ts workspaceMount). The sandbox
 * service runs on it alone.
 */
const WorkspaceStorage = Schema.Struct({
  /** The file system's name, which its data is kept under in the bucket. */
  name: defaulted(matching(/^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$/u, "must be a JuiceFS file system name"), "workspaces"),
  /** How many days a deleted file is kept in the file system's trash, 0 for none; set as the file system is first made. */
  trashDays: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0, { message: "must be 0 or more" })), 1),
  /** How often the file system's metadata is dumped to its bucket's meta/ (./workspace-storage.ts metadataDump): a schedule a cron line keeps, as everyIntervalCron says. */
  backupInterval: defaulted(
    Schema.String.check(Schema.makeFilter((duration) => everyIntervalCron(duration) !== null || "must be 5m or more, of whole minutes that divide an hour or whole hours that divide a day, such as 1h")),
    "1h",
  ),
  /** Each mount's read cache on its node's disk, in MiB. */
  cacheSizeMiB: defaulted(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0, { message: "must be 0 or more" })), 1024),
  /** JuiceFS's command line, Community Edition, which its admin jobs run: of the version the nodes' mount is (../../../Dockerfile). */
  image: Image({
    repository: "juicedata/mount",
    tag: "ce-v1.4.1",
    digest: "sha256:ab99388a397fe52575fdeb84a9e017c3c594a6b07d63966cd4805bbf6f172673",
  }),
  valkey: defaulted(Valkey, {}),
  /** Each node's mount of the file system, which the node agent attaches session workspaces from (./sandbox-gateway.ts). */
  mount: defaulted(Schema.Struct({ resources: Resources({ requests: { cpu: "50m", memory: "128Mi" }, limits: { memory: "1Gi" } }) }), {}),
});

/** A container of a controller alasio installs: its pinned image and its resources. */
const ControllerContainer = (image: Parameters<typeof Image>[0], resources: Parameters<typeof Resources>[0]) =>
  defaulted(Schema.Struct({ image: Image(image), resources: Resources(resources) }), {});

/**
 * How alasio's components scale: KEDA, which moves a component's replicas between its
 * scale's min and max on what its ScaledObject names; VPA, which sizes every workload's
 * requests from what it uses; each installed once per cluster, and off where the cluster
 * has its own already, which alasio then uses; and headroom for a node autoscaler.
 */
const Autoscaling = Schema.Struct({
  /**
   * KEDA (kedacore/keda v2.21.0), as its release's manifest installs it, but that it reads
   * Secrets in its own namespace alone, and of what ScaledObjects scale, Deployments and
   * StatefulSets, and runs no ScaledJob's Jobs (./keda.ts): a cluster whose ScaledObjects
   * scale custom resources, or authenticate through TriggerAuthentications in their own
   * namespaces, or whose ScaledJobs run, brings a KEDA of its own, which enabled false uses.
   */
  keda: defaulted(
    Schema.Struct({
      enabled: defaulted(Schema.Boolean, true),
      operator: ControllerContainer(
        { repository: "ghcr.io/kedacore/keda", tag: "2.21.0", digest: "sha256:81fe6547ce8d1cc29273f887b76507e9b853e5bc1f875ec23fe60061a38ed809" },
        { requests: { cpu: "20m", memory: "112Mi" }, limits: { memory: "512Mi" } },
      ),
      metricsApiServer: ControllerContainer(
        { repository: "ghcr.io/kedacore/keda-metrics-apiserver", tag: "2.21.0", digest: "sha256:255375037fe592732eeb554743aae360c2da88cf0b9b1258d0a987ef885f0881" },
        { requests: { cpu: "10m", memory: "80Mi" }, limits: { memory: "256Mi" } },
      ),
      admissionWebhooks: ControllerContainer(
        { repository: "ghcr.io/kedacore/keda-admission-webhooks", tag: "2.21.0", digest: "sha256:e1969628cca6123e32eea13c47c75817091af2657fa68d9d0d58a8620d1b75b1" },
        { requests: { cpu: "10m", memory: "48Mi" }, limits: { memory: "256Mi" } },
      ),
    }),
    {},
  ),
  /** VPA (kubernetes/autoscaler vertical-pod-autoscaler-1.8.0), as its deploy/ installs it, with its chart's certificate Job. */
  vpa: defaulted(
    Schema.Struct({
      enabled: defaulted(Schema.Boolean, true),
      recommender: ControllerContainer(
        { repository: "registry.k8s.io/autoscaling/vpa-recommender", tag: "1.8.0", digest: "sha256:e743e3a7e58a614f850063dba5df88eec5a19cf4cc43edb2050248df2d7dd8d3" },
        { requests: { cpu: "20m", memory: "64Mi" }, limits: { memory: "512Mi" } },
      ),
      updater: ControllerContainer(
        { repository: "registry.k8s.io/autoscaling/vpa-updater", tag: "1.8.0", digest: "sha256:1d0229e52f90f645f1ee2e86ddfac8f451d166777c2aab066b9c5ab5e8bc5d5c" },
        { requests: { cpu: "10m", memory: "32Mi" }, limits: { memory: "256Mi" } },
      ),
      admissionController: ControllerContainer(
        { repository: "registry.k8s.io/autoscaling/vpa-admission-controller", tag: "1.8.0", digest: "sha256:3d94f53e4c5a6891b8b32af545dda975e45842486432b69475afaf8df278d23d" },
        { requests: { cpu: "10m", memory: "32Mi" }, limits: { memory: "256Mi" } },
      ),
      /** What makes the admission controller's certificate, and gives its webhook the CA. */
      certgenImage: Image({
        repository: "registry.k8s.io/ingress-nginx/kube-webhook-certgen",
        tag: "v1.6.9",
        digest: "sha256:01038e7de14b78d702d2849c3aad72fd25903c4765af63cf16aa3398f5d5f2dd",
      }),
    }),
    {},
  ),
  /**
   * Whether alasio's pods take the places of pods of lower priority to be scheduled where
   * there is no room for them (./priorities.ts): alasio's own, and, on a cluster it shares,
   * the cluster's others, of priority 0 unless their class says; or wait for room. So true
   * on a cluster alasio makes, and false on one a kubeconfig reaches, unless said
   * (installConfigOf in ../config.ts).
   */
  preemption: defaulted(Schema.Boolean, true),
  /**
   * Placeholder pods, each requesting `resources`, which any pod takes the place of: room a
   * node autoscaler keeps ready, of use only where one runs, and where pods preempt. None
   * unless a fixed count is given.
   */
  headroom: defaulted(
    Schema.Struct({
      scaling: Scaling({ min: 0, max: 0 }, { floor: false, scaled: false }),
      image: Image({ repository: "registry.k8s.io/pause", tag: "3.10.1", digest: "sha256:278fb9dbcca9518083ad1e11276933a2e96f23de604a3a08cc3c80002767d24c" }),
      resources: Resources({ requests: { cpu: "500m", memory: "512Mi" }, limits: {} }),
    }),
    {},
  ),
});

/** The variables of its homes a harness pool's pod sets itself, its own (./harness-pools.ts), which alasio.env, given to its pods too, may not set while they run. */
const HARNESS_POD_HOMES =["HOME", "CODEX_HOME"] as const;

/** What a configuration must also hold, given what it turns off: the issue of the first it lacks. */
function completeness(config: typeof InstallStruct.Type): { readonly path: ReadonlyArray<string>; readonly issue: string } | undefined {
  const { webhook } = config;
  if (webhook.exposure === "hostAddress" && webhook.publicAddress && !/^(\d{1,3}\.){3}\d{1,3}$/u.test(webhook.publicAddress)) {
    return { path: ["webhook", "publicAddress"], issue: "must be this machine's public IPv4 address, which Telegram delivers to and the webhook intake binds alone: alasio init finds it" };
  }
  if (webhook.exposure !== "loadBalancer" && webhook.scaling.min > 1) {
    return { path: ["webhook", "scaling"], issue: "must be 1 where the webhook intake binds its node's port, which one pod holds" };
  }
  if (!config.objectStore.bundled.enabled) {
    if (!config.objectStore.external.endpoint) return { path: ["objectStore", "external", "endpoint"], issue: "is required when objectStore.bundled.enabled is false" };
    if (!config.objectStore.external.existingSecret) return { path: ["objectStore", "external", "existingSecret"], issue: "is required with an external object store" };
    if (!config.objectStore.external.snapshotsSecret) {
      return { path: ["objectStore", "external", "snapshotsSecret"], issue: "is required with an external object store: a key that reaches the snapshots bucket alone" };
    }
  }
  const homes = HARNESS_POD_HOMES.find((name) => name in config.alasio.env);
  if (homes !== undefined) {
    return { path: ["alasio", "env", homes], issue: "must not be set: a harness pool's pod has a home and a Codex home of its own, which it sets itself" };
  }
  const { bundled } = config.objectStore;
  if (bundled.masters.scaling.min === 2) return { path: ["objectStore", "bundled", "masters", "scaling"], issue: "must be 1 or 3: two masters elect no leader once one is gone" };
  const copies = Number(bundled.replication.slice(2)) + 1;
  if (bundled.volumeServers.scaling.min < copies) {
    return { path: ["objectStore", "bundled", "volumeServers", "scaling"], issue: `must be at least ${copies}, one for each copy objectStore.bundled.replication keeps` };
  }
  if (memoryBytes(bundled.filerStore.resources.limits["memory"] ?? "0") < 2 * filerStoreMaxmemoryBytes(bundled.filerStore.entries)) {
    return {
      path: ["objectStore", "bundled", "filerStore", "resources", "limits", "memory"],
      issue: `must be at least ${memoryText(2 * filerStoreMaxmemoryBytes(bundled.filerStore.entries))}, twice what its entries take, for the fork that writes its snapshots`,
    };
  }
  const { nodeAgent } = config.sessions.snapshots;
  if (memoryBytes(nodeAgent.resources.limits["memory"] ?? "0") < NODE_AGENT_MEMORY_FLOOR) {
    return {
      path: ["sessions", "snapshots", "nodeAgent", "resources", "limits", "memory"],
      issue: `must be at least ${memoryText(NODE_AGENT_MEMORY_FLOOR)}: the node agent's own memory, and what a restore holds written and not yet on the disk`,
    };
  }
  if (config.log.scaling.min === 2) return { path: ["log", "scaling"], issue: "must be 1 or 3: two of KRaft's voters elect no leader once one is gone" };
  if (memoryBytes(config.log.resources.limits["memory"] ?? "0") < memoryBytes(LOG_MEMORY)) {
    return { path: ["log", "resources", "limits", "memory"], issue: `must be at least ${LOG_MEMORY}: a heap of 512 MiB, and the JVM's own` };
  }
  const backedUp = bundled.enabled && bundled.filerStore.backups.enabled ? filerStoreBackupHours(bundled.filerStore.backups) : null;
  if (backedUp !== null && Number(config.log.retention.slice(0, -1)) < backedUp + LOG_RETENTION_MARGIN_HOURS) {
    return {
      path: ["log", "retention"],
      issue: `must be at least ${backedUp + LOG_RETENTION_MARGIN_HOURS}h: the filer store's backups go back ${backedUp}h (objectStore.bundled.filerStore.backups), ` +
        `a restore of the oldest loses the lake's telemetry written since, which the log refills only while it holds it, and a day more`,
    };
  }
  if (telemetryRetentionBytes(config) < LOG_SEGMENT_BYTES) {
    const least = Math.ceil((telemetryPartitions(config) * 2 * LOG_SEGMENT_BYTES * 4) / 3);
    return {
      path: ["log", "storage", "size"],
      issue: `must be at least ${memoryText(least)}: each of the telemetry topics' ${telemetryPartitions(config)} partitions keeps a segment of ${memoryText(LOG_SEGMENT_BYTES)} at least beside the one it writes, in three quarters of it`,
    };
  }
  if (config.sessions.reclaim && !config.sessions.freeze) {
    return { path: ["sessions", "reclaim"], issue: "must be false unless sessions.freeze is true: only a frozen session is reclaimed" };
  }
  if (config.sessions.reclaim && webhook.exposure !== "hostAddress") {
    return { path: ["sessions", "reclaim"], issue: "must be false unless alasio installs k3s on this machine (the host target), whose swap it sets up as root" };
  }
  if (config.autoscaling.headroom.scaling.min > 0 && !config.autoscaling.preemption) {
    return { path: ["autoscaling", "headroom", "scaling"], issue: "must be 0 when autoscaling.preemption is false, as no pod takes a placeholder's place then" };
  }
  return undefined;
}

const InstallStruct = Schema.Struct({
  images: defaulted(
    Schema.Struct({
      alasio: Image(IMAGES.alasio),
      agent: Image(IMAGES.agent),
      lake: Image(IMAGES.lake),
      grafana: Image(IMAGES.grafana),
      log: Image(IMAGES.log),
      collector: Image(IMAGES.collector),
      webhook: Image(IMAGES.webhook),
      pullPolicy: defaulted(PullPolicy, "IfNotPresent"),
    }),
    {},
  ),
  /** Pull Secrets for private registries, in alasio's namespace and the sessions and host ones. */
  imagePullSecrets: defaulted(Schema.Array(SecretName), []),
  /** alasio itself; its telegram.existingSecret has no default, so every configuration says it. */
  alasio: Alasio.annotateKey({ messageMissingKey: "is required, with telegram.existingSecret" }),
  telemetry: defaulted(Telemetry, {}),
  sessions: defaulted(Sessions, {}),
  host: defaulted(Host, {}),
  harness: defaulted(Harness, {}),
  neon: defaulted(Neon, {}),
  objectStore: defaulted(ObjectStore, {}),
  workspaceStorage: defaulted(WorkspaceStorage, {}),
  log: defaulted(Log, {}),
  webhook: defaulted(Webhook, {}),
  /**
   * The analytics lake, in DuckLake: its loader, which loads it from Neon while alasio says
   * it wrote transcripts and sleeps otherwise; its maintenance, main's, in passes on a
   * schedule; its readers, main's, which Grafana and alasio lake read it through, scaled on
   * the queries waiting on them, never below one; and its telemetry intake, which writes
   * what the log holds of the stack's telemetry to it, scaled on how much is waiting there,
   * to none while nothing is.
   */
  lake: defaulted(
    Schema.Struct({
      enabled: defaulted(Schema.Boolean, true),
      loader: defaulted(
        Schema.Struct({
          /** None while nothing is left to load, which KEDA wakes; one, never two, as a load is not parallel. At one, it never sleeps, and needs no KEDA. */
          scaling: Scaling({ min: 0, max: 1 }, { floor: false, scaled: true, most: 1 }),
          resources: Resources({ requests: { cpu: "100m", memory: "512Mi" }, limits: { memory: "1536Mi" } }),
        }),
        {},
      ),
      maintenance: defaulted(
        Schema.Struct({
          /** When its daily pass runs, away from Neon's backup; the telemetry's files are merged hourly besides. */
          schedule: defaulted(Schema.String.check(Schema.isMinLength(9, { message: "must be a cron schedule" })), "17 2 * * *"),
          resources: Resources({ requests: { cpu: "50m", memory: "256Mi" }, limits: { memory: "1Gi" } }),
        }),
        {},
      ),
      query: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: true }),
          resources: Resources({ requests: { cpu: "50m", memory: "128Mi" }, limits: { memory: "1Gi" } }),
        }),
        {},
      ),
      intake: defaulted(
        Schema.Struct({
          scaling: Scaling({ min: 0, max: 2 }, { floor: false, scaled: true }),
          resources: Resources({ requests: { cpu: "50m", memory: "256Mi" }, limits: { memory: "1Gi" } }),
        }),
        {},
      ),
    }),
    {},
  ),
  /**
   * Grafana, with the lake: dashboards and alerts on it, alerting through the Telegram bot;
   * alasio grafana reaches it. Two replicas or more are its high availability, which sends
   * each alert once; min and max apart scale it on its CPU.
   */
  grafana: defaulted(
    Schema.Struct({
      enabled: defaulted(Schema.Boolean, true),
      scaling: Scaling({ min: 1, max: 1 }, { floor: true, scaled: true }),
      resources: Resources({ requests: { cpu: "50m", memory: "256Mi" }, limits: { memory: "768Mi" } }),
    }),
    {},
  ),
  /** NetworkPolicies confining sessions, folder workspaces' bayma and Neon. */
  networkPolicies: defaulted(Schema.Struct({ enabled: defaulted(Schema.Boolean, true) }), {}),
  autoscaling: defaulted(Autoscaling, {}),
});

/** The install configuration: what the config file holds, every key left out its default. */
export const InstallConfig = InstallStruct.check(Schema.makeFilter(completeness));

export type InstallConfig = typeof InstallConfig.Type;
/** What the config file holds. */
export type InstallConfigFile = typeof InstallConfig.Encoded;
/** An image of the configuration's. */
export type Image = InstallConfig["images"]["alasio"];

const formatIssue = SchemaIssue.makeFormatterStandardSchemaV1();

/** The first thing wrong with a configuration: the key's path, then what it must be. */
export function describeIssue(issue: SchemaIssue.Issue): string {
  const [first] = formatIssue(issue).issues;
  const path = first?.path?.map((segment) => String(Predicate.hasProperty(segment, "key") ? segment.key : segment)).join(".") ?? "";
  return [path, first?.message ?? "is not what alasio installs from"].filter(Boolean).join(" ");
}

/** The configuration in `input`, parsed JSON, checked, with its defaults: a key alasio does not know is refused. */
export const decodeInstallConfig = (input: unknown): Result.Result<InstallConfig, InstallConfigError> =>
  Result.mapError(
    Schema.decodeUnknownResult(InstallConfig)(input, { onExcessProperty: "error" }),
    (error) => new InstallConfigError({ message: describeIssue(error.issue) }),
  );
