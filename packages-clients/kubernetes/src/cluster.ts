/**
 * The cluster asked: that of the pod this runs in, by its service account, or the one a kubeconfig
 * names.
 */
import { failureMessage } from "@alasio/core/failure";
import { Config, Effect, FileSystem, Option, Path, Schema } from "effect";
import { type ChildProcessSpawner } from "effect/process";

import {
  type Authorization,
  contentIn,
  credentialsOf,
  tokenIn,
} from "./credentials.ts";
import { KubeconfigUnusable } from "./errors.ts";
import { contextIn, given } from "./kubeconfig.ts";

/** What a connection to the cluster is made with. */
export interface Tls {
  readonly ca?: string;
  readonly cert?: string;
  readonly key?: string;
  /** The name its certificate is for, where that is not the server's. */
  readonly servername?: string;
  readonly rejectUnauthorized?: boolean;
}

/** A cluster, and who asks it. */
export interface Cluster {
  /** Its API server's URL, which no slash ends. */
  readonly server: string;
  readonly tls: Tls;
  /** The HTTP proxy it is reached through, where one is. */
  readonly proxy?: string;
  /** What a call is made with, asked for each. */
  readonly authorization: Effect.Effect<Authorization, KubeconfigUnusable>;
}

/** A kubeconfig, and which context of it: that of KUBECONFIG or ~/.kube/config, and its current one. */
export interface KubeconfigRef {
  readonly path?: string | undefined;
  readonly context?: string | undefined;
}

const SERVICE_ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount";

/** The kubeconfigs there are where none is named: those of KUBECONFIG, or ~/.kube/config. */
const defaults = Effect.gen(function* () {
  const path = yield* Path.Path;
  const fs = yield* FileSystem.FileSystem;
  const said = yield* Config.String("KUBECONFIG").pipe(Config.withDefault(""));
  const files = said.split(":").filter((each) => each !== "");
  if (files.length > 0) {
    return files;
  }
  const home = yield* Config.String("HOME").pipe(Config.withDefault("/"));
  const file = path.join(home, ".kube", "config");
  return (yield* fs.exists(file)) ? [file] : [];
});

const unusable = (kubeconfig: string) => (error: unknown) =>
  new KubeconfigUnusable({ kubeconfig, reason: failureMessage(error) });

/** The cluster of the pod this runs in, where it runs in one that may ask it. */
const ownCluster = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const host = yield* Config.String("KUBERNETES_SERVICE_HOST").pipe(
    Config.withDefault(""),
  );
  const port = yield* Config.String("KUBERNETES_SERVICE_PORT").pipe(
    Config.withDefault("443"),
  );
  const file = `${SERVICE_ACCOUNT}/token`;
  if (host === "" || !(yield* fs.exists(file))) {
    return Option.none<Cluster>();
  }
  const token = yield* tokenIn(file);
  return Option.some<Cluster>({
    server: `https://${host.includes(":") ? `[${host}]` : host}:${port}`,
    tls: { ca: yield* fs.readFileString(`${SERVICE_ACCOUNT}/ca.crt`) },
    authorization: Effect.mapError(
      token,
      unusable("of the pod's service account"),
    ),
  });
});

/** The cluster of the context `name` of the kubeconfigs `files`. */
const clusterIn = Effect.fnUntraced(function* (
  files: ReadonlyArray<string>,
  name: string | undefined,
  called: string,
) {
  const { cluster, user } = yield* contextIn(files, name);
  const { entry, beside } = cluster;
  const server = (entry.server ?? "http://localhost:8080").replace(/\/+$/u, "");
  const authority = entry["certificate-authority"];
  const ca = yield* contentIn(
    entry["certificate-authority-data"],
    authority === undefined ? undefined : beside(authority),
  );
  const { cert, key, authorization } = yield* credentialsOf(user, {
    server,
    ca,
  });
  const servername = given(entry["tls-server-name"]);
  const proxy = given(entry["proxy-url"]);
  return {
    server,
    tls: {
      ...(ca !== undefined && { ca }),
      ...(cert !== undefined && { cert }),
      ...(key !== undefined && { key }),
      ...(servername !== undefined && { servername }),
      ...(entry["insecure-skip-tls-verify"] === true && {
        rejectUnauthorized: false,
      }),
    },
    ...(proxy !== undefined && { proxy }),
    authorization: Effect.mapError(authorization, unusable(called)),
  } satisfies Cluster;
});

/** The cluster `ref` names; where it names no kubeconfig and there is none, that of the pod this runs in. */
export const clusterOf = (
  ref: KubeconfigRef = {},
): Effect.Effect<
  Cluster,
  KubeconfigUnusable,
  ChildProcessSpawner.ChildProcessSpawner | FileSystem.FileSystem | Path.Path
> => {
  const called = given(ref.path) ?? "of KUBECONFIG or ~/.kube/config";
  return Effect.gen(function* () {
    const path = given(ref.path);
    const files = path === undefined ? yield* defaults : [path];
    const own = files.length === 0 ? yield* ownCluster : Option.none<Cluster>();
    return Option.isSome(own)
      ? own.value
      : yield* clusterIn(files, ref.context, called);
  }).pipe(
    Effect.mapError((error) =>
      Schema.is(KubeconfigUnusable)(error) ? error : unusable(called)(error),
    ),
  );
};
