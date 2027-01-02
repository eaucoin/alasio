/**
 * The Kubernetes API, as alasio's command line calls it, over @alasio/kubernetes: objects applied,
 * read, listed, patched and deleted as the plain JSON the API server takes and gives, with a
 * kubeconfig's credentials, commands run in containers, and connections forwarded to pods.
 *
 * Objects are addressed by their kind, as KINDS lists those alasio reads or makes, so
 * no discovery is needed.
 */
import { once } from "node:events";
import type { Duplex, Readable, Writable } from "node:stream";

import { type Kind as Described, KINDS as KUBERNETES, Kubernetes, type KubernetesError, KubeconfigUnusable, type KubernetesObject as Object, layer as cluster, type TerminalSize } from "@alasio/kubernetes";
import { layer as machine } from "@effect/platform-node/NodeServices";
import * as NodeStream from "@effect/platform-node/NodeStream";
import type { KubernetesObject, V1Pod } from "@kubernetes/client-node";
import { Context, Duration, Effect, Layer, Option, Queue, Schema, Stream } from "effect";

export { KubeconfigUnusable };

/** A kind of object: its API version and kind, as an object of it says them. */
export interface Kind {
  readonly apiVersion: string;
  readonly kind: string;
}

/** An object, by its kind, its namespace (none for a cluster-scoped one) and its name. */
export interface ObjectRef extends Kind {
  readonly namespace?: string | undefined;
  readonly name: string;
}

/** An object as the command line reads one, of any kind: what every object has, and whatever else its own has. */
const Undescribed = Schema.Struct({
  apiVersion: Schema.optionalKey(Schema.String),
  kind: Schema.optionalKey(Schema.String),
  metadata: Schema.optionalKey(Schema.Struct({ name: Schema.optionalKey(Schema.String), namespace: Schema.optionalKey(Schema.String), uid: Schema.optionalKey(Schema.String) })),
});

/** The kinds alasio's command line reads or makes, by name. */
const KINDS = {
  ...KUBERNETES,
  ScaledObject: { apiVersion: "keda.sh/v1alpha1", kind: "ScaledObject", plural: "scaledobjects", namespaced: true },
  TriggerAuthentication: { apiVersion: "keda.sh/v1alpha1", kind: "TriggerAuthentication", plural: "triggerauthentications", namespaced: true },
  VerticalPodAutoscaler: { apiVersion: "autoscaling.k8s.io/v1", kind: "VerticalPodAutoscaler", plural: "verticalpodautoscalers", namespaced: true },
  // What the cluster's metrics server measures its pods and nodes using now.
  PodMetrics: { apiVersion: "metrics.k8s.io/v1beta1", kind: "PodMetrics", plural: "pods", namespaced: true },
  NodeMetrics: { apiVersion: "metrics.k8s.io/v1beta1", kind: "NodeMetrics", plural: "nodes", namespaced: false },
} as const;

export type KindName = keyof typeof KINDS;

/** The kind of that name. */
export function kind(name: KindName): Kind {
  return { apiVersion: KINDS[name].apiVersion, kind: name };
}

/** The resource of `kind`; a kind not in KINDS is a defect of the caller's. */
function resource({ apiVersion, kind: name }: Kind): Described<Object> {
  const found = globalThis.Object.hasOwn(KINDS, name) ? KINDS[name as KindName] : undefined;
  if (found?.apiVersion !== apiVersion) throw new Error(`alasio does not know the kind ${name} of ${apiVersion}`);
  return { ...found, schema: Undescribed };
}

/** The reference of `object`, by its own kind, namespace and name. */
export function refOf(object: KubernetesObject): ObjectRef {
  return { apiVersion: object.apiVersion ?? "", kind: object.kind ?? "", namespace: object.metadata?.namespace, name: object.metadata?.name ?? "" };
}

/** `ref` as people read it: `Kind namespace/name`, or `Kind name` when it is in no namespace. */
export function describeRef(ref: ObjectRef): string {
  return `${ref.kind} ${ref.namespace ? `${ref.namespace}/` : ""}${ref.name}`;
}

/** The API refused a call, or could not be reached: the status it answered with, when it answered. */
export class KubeApiError extends Schema.TaggedError<KubeApiError>()("KubeApiError", {
  /** The call, as its method and path. */
  call: Schema.String,
  /** The API's HTTP status (404 for absent, 409 for a conflict), when it answered. */
  status: Schema.optional(Schema.Number),
  /** How long the API said to wait before asking again, in seconds (its Retry-After), when it said. */
  retryAfterSeconds: Schema.optional(Schema.Number),
  /** What the API answered, or why it could not be reached. */
  reason: Schema.String,
}) {
  override get message(): string {
    return `Kubernetes ${this.status === undefined ? "could not be reached for" : `answered ${this.status} to`} ${this.call}: ${this.reason}`;
  }
}

/** A command run in a container came to no exit code. */
export class KubeExecError extends Schema.TaggedError<KubeExecError>()("KubeExecError", {
  message: Schema.String,
}) {}

/** Whether `error` is the API's answer `status`. */
export const hasStatus = (status: number) => (error: KubeApiError): boolean => error.status === status;

/** A kubeconfig, and the context of it to use: the default kubeconfig (KUBECONFIG, or ~/.kube/config) when no path is given, its current context when no context is. */
export interface KubeconfigRef {
  readonly path?: string | undefined;
  readonly context?: string | undefined;
}

/** A kubelet's configuration, as far as alasio reads it: its eviction thresholds, by signal. */
/** What a kubelet measures of a filesystem of its node's. */
export interface FilesystemStats {
  readonly availableBytes?: number;
  readonly capacityBytes?: number;
}

/** What a kubelet measures of its node (`/stats/summary`): its own filesystem, and the one its images are kept on. */
export interface NodeStats {
  readonly node?: { readonly fs?: FilesystemStats; readonly runtime?: { readonly imageFs?: FilesystemStats } };
}

export interface KubeletConfiguration {
  readonly evictionSoft?: Readonly<Record<string, string>>;
  readonly evictionHard?: Readonly<Record<string, string>>;
}

/** What `list` is given beyond the kind. */
export interface ListOptions {
  /** The namespace listed; every namespace when none is given. */
  readonly namespace?: string | undefined;
  readonly labelSelector?: string | undefined;
  readonly fieldSelector?: string | undefined;
}

/** What `logs` is given beyond the pod. */
export interface LogOptions {
  readonly container: string;
  readonly follow?: boolean | undefined;
  readonly sinceSeconds?: number | undefined;
  /** What the container's instance before this one logged, which ended, rather than this one's. */
  readonly previous?: boolean | undefined;
  /** Its last lines alone, this many. */
  readonly tailLines?: number | undefined;
  /** Each line led by when kubelet took it, RFC 3339. */
  readonly timestamps?: boolean | undefined;
}

/** A container a command is run in. */
export interface ContainerRef {
  readonly namespace: string;
  readonly pod: string;
  readonly container: string;
}

/** A pod a connection is forwarded to. */
export interface PodRef {
  readonly namespace: string;
  readonly pod: string;
}

/** Where a command run by `exec` reads and writes; `tty` gives it a terminal, whose size follows `stdout`'s. */
export interface ExecStreams {
  readonly stdin: Readable | null;
  readonly stdout: Writable;
  readonly stderr: Writable;
  readonly tty: boolean;
}

/** The manager alasio applies its objects as, which owns every field it sets. */
export const FIELD_MANAGER = "alasio";

/** The Kubernetes API a kubeconfig reaches, as alasio's command line calls it. */
export class KubeApi extends Context.Service<KubeApi, {
  /** The API server's URL. */
  readonly server: string;
  /** Server-side applies `object` as `fieldManager` (FIELD_MANAGER unless given), taking over fields other managers set: the object as applied. */
  readonly apply: (object: KubernetesObject, fieldManager?: string) => Effect.Effect<KubernetesObject, KubeApiError>;
  /** Server-side applies `object` as FIELD_MANAGER as a dry run, which changes nothing: the object as it would be, or why the API server refuses it. */
  readonly dryApply: (object: KubernetesObject) => Effect.Effect<KubernetesObject, KubeApiError>;
  /** The object, or null when there is none. */
  readonly get: <T extends KubernetesObject = KubernetesObject>(ref: ObjectRef) => Effect.Effect<T | null, KubeApiError>;
  readonly list: <T extends KubernetesObject = KubernetesObject>(kind: Kind, options?: ListOptions) => Effect.Effect<readonly T[], KubeApiError>;
  /** A JSON merge patch, as `fieldManager`. */
  readonly patch: (ref: ObjectRef, patch: object, fieldManager: string) => Effect.Effect<KubernetesObject, KubeApiError>;
  /** Deletes it, with its dependents in the background, a pod given `graceSeconds` to stop where given, even one stopping already; one already gone is not an error. */
  readonly remove: (ref: ObjectRef, options?: { readonly graceSeconds?: number }) => Effect.Effect<void, KubeApiError>;
  /** What the container writes to its log, as it writes it while `follow`. */
  readonly logs: (namespace: string, pod: string, options: LogOptions) => Stream.Stream<Uint8Array, KubeApiError>;
  /** Runs `command` in the container with `streams`: its exit code. Interrupting it closes the exec. */
  readonly exec: (target: ContainerRef, command: readonly string[], streams: ExecStreams) => Effect.Effect<number, KubeApiError | KubeExecError>;
  /** Forwards `connection` to `port` of the pod, as the API server's port-forward does, until either end closes it; interrupting it closes both. */
  readonly portForward: (target: PodRef, port: number, connection: Duplex) => Effect.Effect<void, KubeApiError>;
  /** The pods the kubelet of `node` lists as its own, as the API server's proxy of it answers. */
  readonly nodePods: (node: string) => Effect.Effect<readonly V1Pod[], KubeApiError>;
  /** The configuration the kubelet of `node` runs with, as the API server's proxy of its /configz answers: its eviction thresholds among it. */
  readonly kubeletConfig: (node: string) => Effect.Effect<KubeletConfiguration, KubeApiError>;
  /** What the kubelet of `node` measures of it, as the API server's proxy of its /stats/summary answers: its disk among it. */
  readonly nodeStats: (node: string) => Effect.Effect<NodeStats, KubeApiError>;
  /** The values now of the external metric `name` in `namespace`, of what `labelSelector` selects, as the API's external metrics answer them (KEDA's). */
  readonly externalMetric: (namespace: string, name: string, labelSelector: string) => Effect.Effect<readonly string[], KubeApiError>;
}>()("alasio/kube/KubeApi") {
  /**
   * The API `kubeconfig` reaches, a call it is too busy for asked again for BUSY_WITHIN at most,
   * and never past `busyUntil`, in milliseconds since the epoch, where given: the deadline of the
   * command it serves.
   */
  static readonly layer = (kubeconfig: KubeconfigRef, { busyUntil }: { readonly busyUntil?: number } = {}): Layer.Layer<KubeApi, KubeconfigUnusable> =>
    Layer.effect(KubeApi, Effect.map(Kubernetes, overClient)).pipe(
      Layer.provide(cluster(kubeconfig, { patience: { withinMs: Duration.toMillis(BUSY_WITHIN), until: busyUntil } })),
      Layer.provide(machine),
    );
}

/** How long a call the API is too busy for is asked again for, at most, from its first ask. */
export const BUSY_WITHIN = Duration.minutes(1);

/** `error`, as alasio's command line knows it. */
const failed = (error: KubernetesError): KubeApiError =>
  error._tag === "KubernetesRefused"
    ? new KubeApiError({ call: error.call, status: error.status, reason: error.reason, ...(error.retryAfterSeconds === undefined ? {} : { retryAfterSeconds: error.retryAfterSeconds }) })
    : new KubeApiError({ call: error.call, reason: error.reason });

/** What the API answers, as the command line has it: client-node's types of objects say dates where the API gives their text. */
const asked = <A>(call: Effect.Effect<unknown, KubernetesError>): Effect.Effect<A, KubeApiError> => Effect.mapError(call, failed) as Effect.Effect<A, KubeApiError>;

/** An object as plain JSON. */
const plain = (object: object): Object & Schema.JsonObject => JSON.parse(JSON.stringify(object)) as Object & Schema.JsonObject;

/** Writes `data` to `stream`, and waits where it takes no more for now. */
const written = (stream: Writable, data: Uint8Array): Effect.Effect<void> =>
  Effect.suspend(() => (stream.write(data) ? Effect.void : Effect.ignore(Effect.tryPromise(() => once(stream, "drain")))));

/** The size of `terminal` now, and each it has after. */
const sizesOf = (terminal: Writable & { readonly columns?: number; readonly rows?: number }): Stream.Stream<TerminalSize> =>
  Stream.callback<TerminalSize>((queue) =>
    Effect.acquireRelease(
      Effect.sync(() => {
        const say = () => void (terminal.columns && terminal.rows ? Queue.offerUnsafe(queue, { columns: terminal.columns, rows: terminal.rows }) : undefined);
        say();
        terminal.on("resize", say);
        return say;
      }),
      (say) => Effect.sync(() => terminal.off("resize", say)),
    ));

/** What a kubelet and the metrics API answer, as far as alasio reads it. */
const Pods = Schema.Struct({ items: Schema.optionalKey(Schema.Array(Undescribed)) });
const Values = Schema.Struct({ items: Schema.optionalKey(Schema.Array(Schema.Struct({ value: Schema.String }))) });
const Filesystem = Schema.Struct({ availableBytes: Schema.optionalKey(Schema.Number), capacityBytes: Schema.optionalKey(Schema.Number) });
const Stats = Schema.Struct({
  node: Schema.optionalKey(Schema.Struct({ fs: Schema.optionalKey(Filesystem), runtime: Schema.optionalKey(Schema.Struct({ imageFs: Schema.optionalKey(Filesystem) })) })),
});
const Thresholds = Schema.Record(Schema.String, Schema.String);
const Configz = Schema.Struct({ kubeletconfig: Schema.optionalKey(Schema.Struct({ evictionSoft: Schema.optionalKey(Thresholds), evictionHard: Schema.optionalKey(Thresholds) })) });

const UTF8 = new TextEncoder();

/** What `readable` gives until it ends or can be read no more, as bytes: a stream of Node's may give text, whose UTF-8 is what is meant. */
export const bytesFrom = (readable: Readable): Stream.Stream<Uint8Array> =>
  NodeStream.fromReadable<Uint8Array | string>({ evaluate: () => readable, closeOnDone: false }).pipe(
    Stream.catch(() => Stream.empty),
    Stream.map((chunk) => (typeof chunk === "string" ? UTF8.encode(chunk) : chunk)),
  );

/** `kube`, called as the command line calls it. */
function overClient(kube: Kubernetes["Service"]): KubeApi["Service"] {
  const ofNode = (node: string, path: string) => `/api/v1/nodes/${encodeURIComponent(node)}/proxy/${path}`;
  return KubeApi.of({
    server: kube.server,
    apply: (object, fieldManager = FIELD_MANAGER) => asked(kube.apply(resource(refOf(object)), plain(object), { fieldManager })),
    dryApply: (object) => asked(kube.apply(resource(refOf(object)), plain(object), { fieldManager: FIELD_MANAGER, dryRun: true })),
    get: (ref) => asked(Effect.map(kube.read(resource(ref), ref), Option.getOrNull)),
    list: (kind, options) => asked(kube.list(resource(kind), options)),
    patch: (ref, patch, fieldManager) => asked(kube.patch(resource(ref), ref, plain(patch), { fieldManager })),
    remove: (ref, options) => asked(kube.remove(resource(ref), ref, options)),
    externalMetric: (namespace, name, labelSelector) =>
      asked(Effect.map(kube.ask(`/apis/external.metrics.k8s.io/v1beta1/namespaces/${encodeURIComponent(namespace)}/${encodeURIComponent(name)}`, Values, { labelSelector }), ({ items = [] }) => items.map(({ value }) => value))),
    nodePods: (node) => asked<readonly V1Pod[]>(Effect.map(kube.ask(ofNode(node, "pods"), Pods), ({ items = [] }) => items)),
    nodeStats: (node) => asked(kube.ask(ofNode(node, "stats/summary"), Stats)),
    kubeletConfig: (node) => asked(Effect.map(kube.ask(ofNode(node, "configz"), Configz), ({ kubeletconfig = {} }) => kubeletconfig)),
    logs: (namespace, pod, options) => Stream.mapError(kube.logs({ namespace, pod }, options), failed),
    exec: (target, command, { stdin, stdout, stderr, tty }) =>
      kube.exec(target, command, {
        ...(stdin === null ? {} : { stdin: bytesFrom(stdin) }),
        ...(tty ? { terminal: sizesOf(stdout) } : {}),
      }).pipe(
        Stream.runFoldEffect(() => 0, (last, output) => ("exitCode" in output ? Effect.succeed(output.exitCode) : Effect.as(written(output.from === "stdout" ? stdout : stderr, output.data), last))),
        Effect.mapError((error) => (error._tag === "CommandLost" ? new KubeExecError({ message: error.message }) : failed(error))),
      ),
    portForward: (target, port, connection) =>
      Effect.scoped(Effect.gen(function*() {
        const forwarded = yield* kube.portForward(target, port);
        const sent = Stream.runForEach(bytesFrom(connection), forwarded.send);
        const closed = Effect.callback<void>((resume) => void connection.once("close", () => resume(Effect.void)));
        // Until either end closes it: one that has said all it will still hears.
        yield* Effect.raceFirst(closed, Effect.raceFirst(Stream.runForEach(forwarded.received, (data) => written(connection, data)), Effect.andThen(sent, Effect.never)));
      })).pipe(Effect.mapError(failed), Effect.ensuring(Effect.sync(() => connection.destroy()))),
  });
}
