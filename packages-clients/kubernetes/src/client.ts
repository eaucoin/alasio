/** A cluster's API, and everything alasio asks of it. */
import { V1ObjectMeta } from "@alasio/kubernetes-generated";
import {
  layerNodeHttpOptions,
  type HttpAgentOptions,
} from "@effect/platform-node/NodeHttpClient";
import {
  Bytes,
  Context,
  Duration,
  Effect,
  type FileSystem,
  Layer,
  Option,
  type Path,
  Schema,
  type Scope,
  Stream,
} from "effect";
import { HttpClient } from "effect/http";
import { type ChildProcessSpawner } from "effect/process";

import { type Cluster, clusterOf, type KubeconfigRef } from "./cluster.ts";
import {
  CommandLost,
  hasStatus,
  type KubeconfigUnusable,
  type KubernetesError,
  KubernetesRefused,
  KubernetesUnreachable,
} from "./errors.ts";
import {
  type Call,
  callsOf,
  decoded,
  describe,
  type Patience,
  unreachable,
} from "./http.ts";
import {
  type Kind,
  type KubernetesObject,
  type ObjectName,
  pathOf,
  pathOfObject,
  type Selection,
} from "./kinds.ts";
import {
  type ContainerName,
  exec,
  type Forwarded,
  type Input,
  type Output,
  portForward,
} from "./streams.ts";

/** Whose the fields are that alasio sets. */
export const FIELD_MANAGER = "alasio";

/**
 * A change a watch saw: an object added, changed or removed; or how far it has seen, which it says
 * now and then, and, where `caughtUp`, that it has said every object there was as it began.
 */
export type WatchEvent<T> =
  | {
      readonly type: "ADDED" | "MODIFIED" | "DELETED";
      readonly object: T;
    }
  | {
      readonly type: "BOOKMARK";
      readonly resourceVersion: string;
      readonly caughtUp: boolean;
    };

/** What a command run to its end came to. */
export interface Ran {
  readonly exitCode: number;
  readonly stdout: Uint8Array;
  readonly stderr: string;
}

/** Which of a container's log is read. */
export interface LogOptions {
  readonly container: string;
  readonly follow?: boolean | undefined;
  readonly sinceSeconds?: number | undefined;
  /** That of the one before this one, which ended. */
  readonly previous?: boolean | undefined;
  readonly tailLines?: number | undefined;
  /** Whether each line begins with when it was written. */
  readonly timestamps?: boolean | undefined;
}

/** How an object is applied. */
export interface ApplyOptions {
  readonly fieldManager?: string;
  /** Changes nothing, and says what would come of it. */
  readonly dryRun?: boolean;
}

/** How an object is patched. */
export interface PatchOptions {
  readonly fieldManager?: string;
  /** Of an object whose status is changed apart from it, that. */
  readonly status?: boolean;
  /** Merges lists by their items' keys, as the API's types say, and not as a whole. */
  readonly strategic?: boolean;
}

/** How an object is removed. */
export interface RemoveOptions {
  /** Only as it is at this version: 409 where it has changed since. */
  readonly resourceVersion?: string | undefined;
  /** How long a pod has to stop, even one that is stopping. */
  readonly graceSeconds?: number | undefined;
}

/** A cluster. */
export class Kubernetes extends Context.Service<
  Kubernetes,
  {
    readonly server: string;
    /** The object, where there is one. */
    readonly read: <T extends KubernetesObject>(
      kind: Kind<T>,
      name: ObjectName,
    ) => Effect.Effect<Option.Option<T>, KubernetesError>;
    readonly list: <T extends KubernetesObject>(
      kind: Kind<T>,
      selection?: Selection,
    ) => Effect.Effect<ReadonlyArray<T>, KubernetesError>;
    /**
     * The objects selected, as they change: every one there is, as ADDED, a bookmark that has
     * `caughtUp`, then each change, until the API ends the watch, as it does now and then. One that
     * hears nothing for as long as it should have heard a bookmark in fails. From a version it saw,
     * each change since alone: 410 where the API no longer knows that far back.
     */
    readonly watch: <T extends KubernetesObject>(
      kind: Kind<T>,
      selection?: Selection,
      from?: string,
    ) => Stream.Stream<WatchEvent<T>, KubernetesError>;
    /** Makes `object`: 409 where there is one. */
    readonly create: <T extends KubernetesObject>(
      kind: Kind<T>,
      object: T,
    ) => Effect.Effect<T, KubernetesError>;
    /** Makes an object what `object` is, whole: 409 where it is not of its resourceVersion. */
    readonly replace: <T extends KubernetesObject>(
      kind: Kind<T>,
      object: T,
    ) => Effect.Effect<T, KubernetesError>;
    /** Has the API make the object what `object` says it is, whoever said otherwise before. */
    readonly apply: <T extends KubernetesObject>(
      kind: Kind<T>,
      object: T,
      options?: ApplyOptions,
    ) => Effect.Effect<T, KubernetesError>;
    /** Changes what `patch` says of the object, a null taking what it is of away. */
    readonly patch: <T extends KubernetesObject>(
      kind: Kind<T>,
      name: ObjectName,
      patch: Schema.JsonObject,
      options?: PatchOptions,
    ) => Effect.Effect<T, KubernetesError>;
    /** Removes the object, and then what is its. One already gone is no failure. */
    readonly remove: <T extends KubernetesObject>(
      kind: Kind<T>,
      name: ObjectName,
      options?: RemoveOptions,
    ) => Effect.Effect<void, KubernetesError>;
    /** What `path` is answered with, for what is no object: what a kubelet or a metrics server says. */
    readonly ask: <T>(
      path: string,
      schema: Schema.Decoder<T>,
      query?: Readonly<Record<string, string | undefined>>,
    ) => Effect.Effect<T, KubernetesError>;
    readonly logs: (
      pod: { readonly namespace: string; readonly pod: string },
      options: LogOptions,
    ) => Stream.Stream<Uint8Array, KubernetesError>;
    /** Runs `command` in the container: what it writes, and last how it exits. */
    readonly exec: (
      container: ContainerName,
      command: ReadonlyArray<string>,
      input?: Input,
    ) => Stream.Stream<Output, KubernetesError | CommandLost>;
    /** Runs `command` in the container to its end; one that writes over `maxBytes` is lost. */
    readonly run: (
      container: ContainerName,
      command: ReadonlyArray<string>,
      options?: { readonly maxBytes?: number },
    ) => Effect.Effect<Ran, KubernetesError | CommandLost>;
    readonly portForward: (
      pod: { readonly namespace: string; readonly pod: string },
      port: number,
    ) => Effect.Effect<Forwarded, KubernetesError, Scope.Scope>;
  }
>()("@alasio/kubernetes/Kubernetes") {}

/** What a cluster is asked with. */
export interface KubernetesOptions {
  readonly patience?: Patience;
  /** How long a watch hears nothing before its connection is taken for lost. */
  readonly watchSilence?: Duration.Input;
}

/** One and a half times the minute between the bookmarks a watch is sent, however quiet what it watches. */
const WATCH_SILENCE = Duration.seconds(90);
const RUN_MAX_BYTES = 16 * 1024 * 1024;
const PATIENCE: Patience = { withinMs: 0 };

const INITIAL_EVENTS_END = "k8s.io/initial-events-end";

const Watched = Schema.fromJsonString(
  Schema.Struct({
    type: Schema.Literals([
      "ADDED",
      "MODIFIED",
      "DELETED",
      "BOOKMARK",
      "ERROR",
    ]),
    object: Schema.Json,
  }),
);
const Bookmark = Schema.Struct({ metadata: V1ObjectMeta });
const WatchOver = Schema.Struct({
  code: Schema.optionalKey(Schema.Number),
  message: Schema.optionalKey(Schema.String),
});

const listOf = <T>(kind: Kind<T & KubernetesObject>) =>
  Schema.Struct({
    items: Schema.optionalKey(Schema.Array(kind.schema)),
  });

const text = (value: number | boolean | undefined): string | undefined =>
  value === undefined ? undefined : String(value);

const JSON_BODY = "application/json";

/** What is sent of `object`, which says what it is. */
const bodyOf = <T extends KubernetesObject>(
  { apiVersion, kind }: Kind<T>,
  object: T,
) =>
  Effect.orDie(
    Schema.decodeUnknownEffect(Schema.Json)({
      apiVersion,
      kind,
      ...object,
    }),
  );

const nameOf = ({ metadata }: KubernetesObject): ObjectName => ({
  namespace: metadata?.namespace,
  name: metadata?.name ?? "",
});

const make = Effect.fnUntraced(function* (
  cluster: Cluster,
  { patience = PATIENCE, watchSilence = WATCH_SILENCE }: KubernetesOptions,
) {
  const { ask, open } = callsOf(
    cluster,
    yield* HttpClient.HttpClient,
    patience,
  );

  const run = Effect.fnUntraced(function* (
    container: ContainerName,
    command: ReadonlyArray<string>,
    { maxBytes = RUN_MAX_BYTES }: { readonly maxBytes?: number } = {},
  ) {
    const gathered = yield* Stream.runFoldEffect(
      exec(cluster, container, command, {}),
      () => ({
        stdout: Array.of<Uint8Array>(),
        stderr: Array.of<Uint8Array>(),
        size: 0,
        exitCode: 0,
      }),
      (held, output) => {
        if ("exitCode" in output) {
          return Effect.succeed({ ...held, exitCode: output.exitCode });
        }
        held[output.from].push(output.data);
        const size =
          held.size + (output.from === "stdout" ? output.data.length : 0);
        return size > maxBytes
          ? Effect.fail(
              new CommandLost({
                command: command[0] ?? "",
                pod: `${container.namespace}/${container.pod}`,
                reason: `what it writes is over ${maxBytes} bytes`,
              }),
            )
          : Effect.succeed({ ...held, size });
      },
    );
    return {
      exitCode: gathered.exitCode,
      stdout: Bytes.concat(gathered.stdout),
      stderr: new TextDecoder().decode(Bytes.concat(gathered.stderr)),
    } satisfies Ran;
  });

  return Kubernetes.of({
    server: cluster.server,
    read: (kind, name) =>
      ask({ method: "GET", path: pathOfObject(kind, name) }, kind.schema).pipe(
        Effect.map(Option.some),
        Effect.catchIf(hasStatus(404), () => Effect.succeedNone),
      ),
    list: (kind, { namespace, labelSelector, fieldSelector } = {}) =>
      Effect.map(
        ask(
          {
            method: "GET",
            path: pathOf(kind, namespace),
            query: { labelSelector, fieldSelector },
          },
          listOf(kind),
        ),
        // What is in a list does not say what it is of.
        ({ items = [] }) =>
          items.map((item) => ({
            ...item,
            apiVersion: kind.apiVersion,
            kind: kind.kind,
          })),
      ),
    watch: <T extends KubernetesObject>(
      kind: Kind<T>,
      { namespace, labelSelector, fieldSelector }: Selection = {},
      from?: string,
    ) => {
      const call: Call = {
        method: "GET",
        path: pathOf(kind, namespace),
        query: {
          watch: "true",
          allowWatchBookmarks: "true",
          labelSelector,
          fieldSelector,
          ...(from === undefined
            ? {
                sendInitialEvents: "true",
                resourceVersionMatch: "NotOlderThan",
              }
            : { resourceVersion: from }),
        },
      };
      const silent = new KubernetesUnreachable({
        call: describe(call),
        reason: `the watch heard nothing for ${Duration.format(Duration.fromInputUnsafe(watchSilence))}`,
      });
      const event = Effect.fnUntraced(function* (
        line: string,
      ): Effect.fn.Return<WatchEvent<T>, KubernetesError> {
        const { type, object } = yield* Effect.mapError(
          Schema.decodeEffect(Watched)(line),
          unreachable(call),
        );
        if (type === "ERROR") {
          const { code, message } = yield* decoded(call, WatchOver)(object);
          return yield* new KubernetesRefused({
            call: describe(call),
            status: code ?? 500,
            reason: message ?? "the watch failed",
          });
        }
        if (type === "BOOKMARK") {
          const { metadata } = yield* decoded(call, Bookmark)(object);
          return {
            type,
            resourceVersion: metadata.resourceVersion ?? "",
            caughtUp: metadata.annotations?.[INITIAL_EVENTS_END] === "true",
          };
        }
        return { type, object: yield* decoded(call, kind.schema)(object) };
      });
      return Stream.unwrap(
        Effect.map(
          Effect.timeoutOrElse(open(call), {
            duration: watchSilence,
            orElse: () => silent,
          }),
          ({ stream }) =>
            stream.pipe(
              Stream.mapError(unreachable(call)),
              Stream.timeoutOrElse({
                duration: watchSilence,
                orElse: () => Stream.fail(silent),
              }),
              Stream.decodeText,
              Stream.splitLines,
              Stream.filter((line) => line !== ""),
              Stream.mapEffect(event),
            ),
        ),
      );
    },
    create: (kind, object) =>
      Effect.flatMap(bodyOf(kind, object), (content) =>
        ask(
          {
            method: "POST",
            path: pathOf(kind, object.metadata?.namespace),
            body: { contentType: JSON_BODY, content },
          },
          kind.schema,
        ),
      ),
    replace: (kind, object) =>
      Effect.flatMap(bodyOf(kind, object), (content) =>
        ask(
          {
            method: "PUT",
            path: pathOfObject(kind, nameOf(object)),
            body: { contentType: JSON_BODY, content },
          },
          kind.schema,
        ),
      ),
    apply: (kind, object, { fieldManager = FIELD_MANAGER, dryRun } = {}) =>
      Effect.flatMap(bodyOf(kind, object), (content) =>
        ask(
          {
            method: "PATCH",
            path: pathOfObject(kind, nameOf(object)),
            query: {
              fieldManager,
              force: "true",
              dryRun: dryRun === true ? "All" : undefined,
            },
            body: { contentType: "application/apply-patch+yaml", content },
          },
          kind.schema,
        ),
      ),
    patch: (
      kind,
      name,
      content,
      { fieldManager = FIELD_MANAGER, status = false, strategic = false } = {},
    ) =>
      ask(
        {
          method: "PATCH",
          path: `${pathOfObject(kind, name)}${status ? "/status" : ""}`,
          query: { fieldManager },
          body: {
            contentType: strategic
              ? "application/strategic-merge-patch+json"
              : "application/merge-patch+json",
            content,
          },
        },
        kind.schema,
      ),
    remove: (kind, name, { resourceVersion, graceSeconds } = {}) =>
      ask(
        {
          method: "DELETE",
          path: pathOfObject(kind, name),
          query: {
            propagationPolicy: "Background",
            gracePeriodSeconds: text(graceSeconds),
          },
          ...(resourceVersion !== undefined && {
            body: {
              contentType: JSON_BODY,
              content: { preconditions: { resourceVersion } },
            },
          }),
        },
        Schema.Json,
      ).pipe(
        Effect.catchIf(hasStatus(404), () => Effect.void),
        Effect.asVoid,
      ),
    ask: (path, schema, query) =>
      ask(
        { method: "GET", path, ...(query !== undefined && { query }) },
        schema,
      ),
    logs: ({ namespace, pod }, options) => {
      const call: Call = {
        method: "GET",
        path: `/api/v1/namespaces/${encodeURIComponent(namespace)}/pods/${encodeURIComponent(pod)}/log`,
        query: {
          container: options.container,
          follow: text(options.follow),
          sinceSeconds: text(options.sinceSeconds),
          previous: text(options.previous),
          tailLines: text(options.tailLines),
          timestamps: text(options.timestamps),
        },
      };
      return Stream.unwrap(
        Effect.map(open(call), ({ stream }) =>
          Stream.mapError(stream, unreachable(call)),
        ),
      );
    },
    exec: (container, command, input = {}) =>
      exec(cluster, container, command, input),
    run,
    portForward: (pod, port) => portForward(cluster, pod, port),
  });
});

const agentOf = ({ tls, proxy }: Cluster): HttpAgentOptions => ({
  // A call takes the connection of one before it, rather than shake hands anew.
  keepAlive: true,
  ...tls,
  ...(proxy !== undefined && {
    proxyEnv: { HTTP_PROXY: proxy, HTTPS_PROXY: proxy },
  }),
});

/** `cluster`, asked as `options` say, over an HTTP client that reaches it. */
export const layerOver = (
  cluster: Cluster,
  options: KubernetesOptions = {},
): Layer.Layer<Kubernetes, never, HttpClient.HttpClient> =>
  Layer.effect(Kubernetes, make(cluster, options));

/** `cluster`, asked as `options` say. */
export const layerOf = (
  cluster: Cluster,
  options?: KubernetesOptions,
): Layer.Layer<Kubernetes> =>
  Layer.provide(
    layerOver(cluster, options),
    layerNodeHttpOptions(agentOf(cluster)),
  );

/** The cluster `ref` names, or the one this runs in. */
export const layer = (
  ref?: KubeconfigRef,
  options?: KubernetesOptions,
): Layer.Layer<
  Kubernetes,
  KubeconfigUnusable,
  ChildProcessSpawner.ChildProcessSpawner | FileSystem.FileSystem | Path.Path
> =>
  Layer.unwrap(
    Effect.map(clusterOf(ref), (cluster) => layerOf(cluster, options)),
  );
