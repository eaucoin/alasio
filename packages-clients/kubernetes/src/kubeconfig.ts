/** Kubeconfigs, read as kubectl reads them: of several, the first to name a thing says what it is. */
import { Effect, FileSystem, Option, Path, Schema } from "effect";
import { Yaml } from "effect/encoding";

import { withoutNulls } from "./nulls.ts";

const text = Schema.optionalKey(Schema.String);
const flag = Schema.optionalKey(Schema.Boolean);

const ClusterEntry = Schema.Struct({
  server: text,
  "certificate-authority": text,
  "certificate-authority-data": text,
  "insecure-skip-tls-verify": flag,
  "tls-server-name": text,
  "proxy-url": text,
});

/** A program that gives credentials. */
const Exec = Schema.Struct({
  apiVersion: text,
  command: Schema.String,
  args: Schema.optionalKey(Schema.Array(Schema.String)),
  env: Schema.optionalKey(
    Schema.Array(Schema.Struct({ name: Schema.String, value: Schema.String })),
  ),
  provideClusterInfo: flag,
});
export type Exec = typeof Exec.Type;

const UserEntry = Schema.Struct({
  token: text,
  tokenFile: text,
  "client-certificate": text,
  "client-certificate-data": text,
  "client-key": text,
  "client-key-data": text,
  username: text,
  password: text,
  exec: Schema.optionalKey(Exec),
  "auth-provider": Schema.optionalKey(
    Schema.Struct({
      name: Schema.String,
      config: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
    }),
  ),
});

const Kubeconfig = Schema.Struct({
  "current-context": text,
  clusters: Schema.optionalKey(
    Schema.Array(Schema.Struct({ name: Schema.String, cluster: ClusterEntry })),
  ),
  users: Schema.optionalKey(
    Schema.Array(
      Schema.Struct({
        name: Schema.String,
        user: Schema.optionalKey(UserEntry),
      }),
    ),
  ),
  contexts: Schema.optionalKey(
    Schema.Array(
      Schema.Struct({
        name: Schema.String,
        context: Schema.Struct({ cluster: text, user: text }),
      }),
    ),
  ),
});

/** What a kubeconfig has of some kind, and how what it names is found, which is from where it is. */
interface From<A> {
  readonly entry: A;
  readonly beside: (file: string) => string;
}

/** A context: the cluster it is of, and who asks it. */
export interface Context {
  readonly cluster: From<typeof ClusterEntry.Type>;
  readonly user: From<typeof UserEntry.Type>;
}

/** No context of a kubeconfig's is what was asked for. */
export class NoContext extends Schema.TaggedError<NoContext>()("NoContext", {
  reason: Schema.String,
}) {
  override get message(): string {
    return this.reason;
  }
}

/** What is given, an empty one being none. */
export const given = (value: string | undefined): string | undefined =>
  value === "" ? undefined : value;

/** The context `name` of the kubeconfigs `files`, or their current one. */
export const contextIn = Effect.fnUntraced(function* (
  files: ReadonlyArray<string>,
  name: string | undefined,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const read = yield* Effect.forEach(
    files,
    Effect.fnUntraced(function* (file) {
      const source = yield* fs.readFileString(file);
      const parsed = yield* Effect.flatMap(
        Effect.fromResult(Yaml.parse(source)),
        Schema.decodeUnknownEffect(Schema.Json),
      );
      const config = yield* Schema.decodeUnknownEffect(Kubeconfig)(
        withoutNulls(parsed ?? {}),
      );
      return {
        config,
        beside: (other: string) => path.resolve(path.dirname(file), other),
      };
    }),
  );
  const first = <A>(
    of: (config: typeof Kubeconfig.Type) => A | undefined,
  ): Option.Option<From<A>> =>
    Option.fromUndefinedOr(
      read.flatMap(({ config, beside }) => {
        const entry = of(config);
        return entry === undefined ? [] : [{ entry, beside }];
      })[0],
    );

  const current = first((config) => given(config["current-context"]));
  const wanted =
    given(name) ?? Option.getOrUndefined(current)?.entry ?? "(none)";
  const context = first(({ contexts }) =>
    contexts?.find((each) => each.name === wanted),
  );
  if (Option.isNone(context)) {
    const has = read.flatMap(
      ({ config }) => config.contexts?.map((each) => each.name) ?? [],
    );
    return yield* new NoContext({
      reason:
        given(name) === undefined
          ? `its context ${wanted} names no cluster`
          : `it has no context ${wanted}, only ${has.join(", ") || "none"}`,
    });
  }
  const of = context.value.entry.context;
  const cluster = first(
    ({ clusters }) =>
      clusters?.find((each) => each.name === of.cluster)?.cluster,
  );
  if (Option.isNone(cluster)) {
    return yield* new NoContext({
      reason: `its context ${wanted} names no cluster`,
    });
  }
  const user = first(
    ({ users }) => users?.find((each) => each.name === of.user)?.user,
  );
  return {
    cluster: cluster.value,
    user: Option.getOrElse(user, () => ({
      entry: {},
      beside: cluster.value.beside,
    })),
  } satisfies Context;
});
