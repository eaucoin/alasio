/**
 * alasio's one door to the Kubernetes API (decision 001 of the Kubernetes design): a
 * narrow client over @alasio/kubernetes, so the modules that drive workloads take
 * this small service and their tests a fake of it.
 *
 * In a pod it authenticates as the pod's ServiceAccount; elsewhere (tests, a developer's
 * machine) as the current context of `KUBECONFIG` or ~/.kube/config.
 */
import { isDeepStrictEqual } from "node:util";

import { type Cluster, KINDS, type Kind, Kubernetes, type KubernetesObject as Described, type KubernetesError, layer, layerOf } from "@alasio/kubernetes";
import { layer as machine } from "@effect/platform-node/NodeServices";
import type { KubeConfig, KubernetesObject, V1Status } from "@kubernetes/client-node";
import { Context, Effect, Layer, Option, Predicate, Redacted, Result, Schema, Stream } from "effect";

/** What `exec` is given beyond the command. */
export interface ExecOptions {
  /** The most stdout may hold; the command is ended past it. */
  readonly maxBytes?: number;
}

/** What a command run by `exec` came to. */
export interface ExecResult {
  readonly exitCode: number;
  readonly stdout: Buffer;
  readonly stderr: string;
}

/**
 * A change a watch saw: an object added, modified or deleted; or a bookmark, which marks the
 * version the watch has seen up to, and, annotated `k8s.io/initial-events-end`, that every
 * object there was as it began has been sent.
 */
export interface WatchEvent {
  readonly type: "ADDED" | "MODIFIED" | "DELETED" | "BOOKMARK";
  readonly object: KubernetesObject;
}

/** The annotation of the bookmark that ends a watch's initial events. */
export const INITIAL_EVENTS_END = "k8s.io/initial-events-end";

/** The API refused a call, or could not be reached: the status it answered with, when it answered. */
export class KubeApiError extends Schema.TaggedError<KubeApiError>()("KubeApiError", {
  /** The API's HTTP status (404 for absent, 409 for a conflict), when it answered. */
  status: Schema.optional(Schema.Number),
  cause: Schema.Defect(),
}) {
  /** What a call failed with, with the status the API answered with, where it answered. */
  static of(cause: unknown): KubeApiError {
    const status = Predicate.hasProperty(cause, "status") ? cause.status : Predicate.hasProperty(cause, "code") ? cause.code : undefined;
    return new KubeApiError({ status: Predicate.isNumber(status) ? status : undefined, cause });
  }

  override get message(): string {
    return this.cause instanceof Error ? this.cause.message : String(this.cause);
  }
}

/** A command `exec` ran in a container came to no exit code: its output overflowed, or the exec itself failed. */
export class KubeExecError extends Schema.TaggedError<KubeExecError>()("KubeExecError", {
  message: Schema.String,
}) {}

/** Whether `error` is the API's answer `status`. */
export const hasStatus = (status: number) => (error: KubeApiError): boolean => error.status === status;

/** Whether `value` is a JSON object, which a merge patch merges key by key. */
const isJsonObject = (value: unknown): value is Readonly<Record<string, unknown>> =>
  typeof value === "object" && value !== null && !Array.isArray(value);

/**
 * The JSON merge patch (RFC 7386) that makes `from` into `to`: objects patched key by key,
 * with null for each key `to` has no value for, and anything else, arrays included,
 * given whole. A merge patch cannot set a null, so a null in `to` is a key it lacks.
 */
export function mergePatch(from: unknown, to: unknown): unknown {
  if (!isJsonObject(from) || !isJsonObject(to)) return to;
  const patch: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(from)) {
    if (value !== undefined && to[key] === undefined) patch[key] = null;
  }
  for (const [key, value] of Object.entries(to)) {
    if (value === undefined || isDeepStrictEqual(from[key], value)) continue;
    patch[key] = mergePatch(from[key], value);
  }
  return patch;
}

/**
 * How long a watch hears nothing before its connection is taken for lost and the watch
 * fails: one and a half times the minute between the bookmarks the API server sends a watch
 * that asks for them, however quiet what it watches.
 */
export const WATCH_SILENCE_MS = 90_000;

const ref = (apiVersion: string, kind: string, namespace: string, name: string) => ({ apiVersion, kind, metadata: { namespace, name } });

/**
 * What a merge patch of the object sends: `patch`, addressed to the object, whose name
 * and namespace sit in its metadata beside what `patch` changes there.
 */
export function patchBody(apiVersion: string, kind: string, namespace: string, name: string, patch: object): KubernetesObject {
  const target = ref(apiVersion, kind, namespace, name);
  const metadata = Predicate.hasProperty(patch, "metadata") && isJsonObject(patch.metadata) ? patch.metadata : {};
  return { ...patch, ...target, metadata: { ...metadata, ...target.metadata } };
}

/**
 * The Kubernetes API, as alasio calls it. Objects are addressed by `apiVersion`, `kind`,
 * namespace and name, so one set of calls serves every kind alike.
 */
export class KubeClient extends Context.Service<KubeClient, {
  /** The object, or null when there is none. */
  readonly read: (apiVersion: string, kind: string, namespace: string, name: string) => Effect.Effect<KubernetesObject | null, KubeApiError>;
  /** The objects of `kind` in the namespace whose labels `labelSelector` selects, and whose fields `fieldSelector` does, if given. */
  readonly list: (apiVersion: string, kind: string, namespace: string, labelSelector: string, fieldSelector?: string) => Effect.Effect<readonly KubernetesObject[], KubeApiError>;
  /** The created object; fails with status 409 when it exists. */
  readonly create: <T extends KubernetesObject>(object: T) => Effect.Effect<T, KubeApiError>;
  /** Replaces it whole, at its `metadata.resourceVersion`. */
  readonly replace: <T extends KubernetesObject>(object: T) => Effect.Effect<T, KubeApiError>;
  /** A JSON merge patch. */
  readonly patch: (apiVersion: string, kind: string, namespace: string, name: string, patch: object) => Effect.Effect<KubernetesObject, KubeApiError>;
  /**
   * A strategic merge patch of the pod's status, as kubelet's own updates are merged: its
   * conditions by their type.
   */
  readonly patchPodStatus: (namespace: string, name: string, patch: object) => Effect.Effect<void, KubeApiError>;
  /**
   * The objects `plural` of `apiVersion` in the namespace that `labelSelector` selects, and
   * `fieldSelector` where given, as they change: first every one there is, as ADDED, then a
   * bookmark annotated INITIAL_EVENTS_END, then each change, until the API ends the watch, as
   * it does now and then, when the stream ends; a watch that fails, or hears nothing for
   * WATCH_SILENCE_MS, not even a bookmark, fails it. Given `from`, a resourceVersion it saw,
   * each change since then alone, and bookmarks: 410 where the API server keeps no change from
   * that far back.
   */
  readonly watch: (apiVersion: string, plural: string, namespace: string, labelSelector: string, from?: string, fieldSelector?: string) => Stream.Stream<WatchEvent, KubeApiError>;
  /**
   * Deletes it, with its dependents in the background; one already gone is not an error.
   * Given `resourceVersion`, only as it is at that version: 409 when it has changed since.
   */
  readonly remove: (apiVersion: string, kind: string, namespace: string, name: string, resourceVersion?: string) => Effect.Effect<void, KubeApiError>;
  /**
   * Runs `command` in the container: `{ exitCode, stdout, stderr }`, stdout of at most
   * `maxBytes` (the command is ended past it). Interrupting it closes the exec.
   */
  readonly exec: (
    namespace: string,
    pod: string,
    container: string,
    command: readonly string[],
    options?: ExecOptions,
  ) => Effect.Effect<ExecResult, KubeApiError | KubeExecError>;
}>()("alasio/kube/KubeClient") {
  /** The API of the cluster alasio runs in, or of the kubeconfig it is given (KUBECONFIG, or ~/.kube/config). */
  static readonly layer: Layer.Layer<KubeClient> = Layer.effect(KubeClient, Effect.map(Kubernetes, overClient)).pipe(
    Layer.provide(layer()),
    Layer.provide(machine),
    Layer.orDie,
  );
}

/** An object, as its API has it. */
type Ours = Described;

/** An object as plain JSON, a date in it as Kubernetes writes one. */
const plain = (object: object): Ours & Schema.JsonObject => JSON.parse(JSON.stringify(object)) as Ours & Schema.JsonObject;

/** What was asked of the API, as the modules that drive workloads know its objects: client-node's types of them say dates where the API gives their text. */
const asked = <A>(call: Effect.Effect<unknown, KubernetesError>): Effect.Effect<A, KubeApiError> => Effect.mapError(call, KubeApiError.of) as Effect.Effect<A, KubeApiError>;

/** The kind that is `kind`, or of the plural `kind`, of `apiVersion`; one alasio asks nothing of is a defect of the caller's. */
function kindOf(apiVersion: string | undefined, kind: string | undefined): Kind<Ours> {
  const found = Object.values(KINDS).find((each) => each.apiVersion === apiVersion && (each.kind === kind || each.plural === kind));
  if (found === undefined) throw new Error(`alasio does not know the kind ${kind} of ${apiVersion}`);
  return found as unknown as Kind<Ours>;
}

/** `kube`, called as the modules that drive workloads call it. */
function overClient(kube: Kubernetes["Service"]): KubeClient["Service"] {
  return KubeClient.of({
    read: (apiVersion, kind, namespace, name) => asked(Effect.map(kube.read(kindOf(apiVersion, kind), { namespace, name }), Option.getOrNull)),
    list: (apiVersion, kind, namespace, labelSelector, fieldSelector) => asked(kube.list(kindOf(apiVersion, kind), { namespace, labelSelector, fieldSelector })),
    create: (object) => asked(kube.create(kindOf(object.apiVersion, object.kind), plain(object))),
    replace: (object) => asked(kube.replace(kindOf(object.apiVersion, object.kind), plain(object))),
    patch: (apiVersion, kind, namespace, name, patch) => asked(kube.patch(kindOf(apiVersion, kind), { namespace, name }, plain(patchBody(apiVersion, kind, namespace, name, patch)))),
    watch: (apiVersion, plural, namespace, labelSelector, from, fieldSelector) =>
      kube.watch(kindOf(apiVersion, plural), { namespace, labelSelector, fieldSelector }, from).pipe(
        Stream.map((event) =>
          event.type === "BOOKMARK"
            ? { type: event.type, object: { metadata: { resourceVersion: event.resourceVersion, ...(event.caughtUp ? { annotations: { [INITIAL_EVENTS_END]: "true" } } : {}) } } }
            : { type: event.type, object: event.object as unknown as KubernetesObject }),
        Stream.mapError(KubeApiError.of),
      ),
    patchPodStatus: (namespace, name, patch) => Effect.asVoid(asked(kube.patch(KINDS.Pod, { namespace, name }, plain(patch), { status: true, strategic: true }))),
    remove: (apiVersion, kind, namespace, name, resourceVersion) => asked(kube.remove(kindOf(apiVersion, kind), { namespace, name }, { resourceVersion })),
    exec: (namespace, pod, container, command, { maxBytes } = {}) =>
      kube.run({ namespace, pod, container }, command, maxBytes === undefined ? {} : { maxBytes }).pipe(
        Effect.map(({ exitCode, stdout, stderr }): ExecResult => ({ exitCode, stdout: Buffer.from(stdout), stderr })),
        Effect.mapError((error) => (error._tag === "CommandLost" ? new KubeExecError({ message: error.message }) : KubeApiError.of(error))),
      ),
  });
}

/** The cluster, and who asks it, of `kubeConfig`'s current context. */
function clusterOf(kubeConfig: KubeConfig): Cluster {
  const cluster = kubeConfig.getCurrentCluster();
  const user = kubeConfig.getCurrentUser();
  const decoded = (data: string | undefined) => (data === undefined ? undefined : Buffer.from(data, "base64").toString("utf8"));
  const [ca, cert, key] = [decoded(cluster?.caData), decoded(user?.certData), decoded(user?.keyData)];
  return {
    server: cluster?.server ?? "",
    tls: { ...(ca === undefined ? {} : { ca }), ...(cert === undefined ? {} : { cert }), ...(key === undefined ? {} : { key }) },
    authorization: Effect.succeed(user?.token === undefined ? Option.none() : Option.some(Redacted.make(`Bearer ${user.token}`))),
  };
}

/** The client over `kubeConfig`, its watches failing after `watchSilenceMs` of silence. */
export function makeKubeClient(kubeConfig: KubeConfig, { watchSilenceMs = WATCH_SILENCE_MS }: { readonly watchSilenceMs?: number } = {}): KubeClient["Service"] {
  return Effect.runSync(Effect.map(Kubernetes, overClient).pipe(Effect.provide(layerOf(clusterOf(kubeConfig), { watchSilence: watchSilenceMs }))));
}

/** The exit code a `pods/exec` status reports: 0 on success, the process's own otherwise. */
export function exitCodeOf(status: V1Status): Result.Result<number, KubeExecError> {
  if (status.status === "Success") return Result.succeed(0);
  const cause = status.details?.causes?.find((entry) => entry.reason === "ExitCode");
  if (cause) return Result.succeed(Number(cause.message));
  return Result.fail(new KubeExecError({ message: `exec failed: ${status.message ?? status.reason ?? "unknown error"}` }));
}
