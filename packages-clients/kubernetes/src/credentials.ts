/** Who asks a cluster: by what its kubeconfig's user is given, or has a program give. */
import { failureMessage } from "@alasio/core/failure";
import {
  Clock,
  Duration,
  Effect,
  FileSystem,
  Option,
  Redacted,
  Ref,
  Schema,
} from "effect";
import { Base64 } from "effect/encoding";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

import { type Context, type Exec, given } from "./kubeconfig.ts";
import { withoutNulls } from "./nulls.ts";

/** How long a token read from a file is used before it is read again, as what keeps the file changes it. */
const TOKEN_KEPT = Duration.minutes(1);
/** How long before it expires a credential a program gave is asked for anew. */
const RENEWED_BEFORE_MS = 60_000;

/** An `Authorization`, where there is one. */
export type Authorization = Option.Option<Redacted.Redacted>;

const bearer = (token: string): Authorization =>
  Option.some(Redacted.make(`Bearer ${token}`));

/** What a program that gives credentials writes. */
const Credential = Schema.Struct({
  token: Schema.optionalKey(Schema.String),
  clientCertificateData: Schema.optionalKey(Schema.String),
  clientKeyData: Schema.optionalKey(Schema.String),
  expirationTimestamp: Schema.optionalKey(Schema.String),
});
type Credential = typeof Credential.Type;
const Written = Schema.Struct({ status: Credential });

/** A program gave no credentials. */
export class NoCredentials extends Schema.TaggedError<NoCredentials>()(
  "NoCredentials",
  { command: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `${this.command} gave no credentials: ${this.reason}`;
  }
}

/** The token `file` holds now, as it changes. */
export const tokenIn = Effect.fnUntraced(function* (file: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* Effect.cachedWithTTL(
    Effect.map(fs.readFileString(file), (read) => bearer(read.trim())),
    TOKEN_KEPT,
  );
});

const isOver = ({ expirationTimestamp }: Credential, now: number): boolean =>
  expirationTimestamp !== undefined &&
  now + RENEWED_BEFORE_MS >= Date.parse(expirationTimestamp);

/** What the program `exec` gives, which is run again once what it last gave is over. */
const givenBy = Effect.fnUntraced(function* (
  exec: Exec,
  cluster: { readonly server: string; readonly ca: string | undefined },
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const info = {
    apiVersion: exec.apiVersion ?? "client.authentication.k8s.io/v1",
    kind: "ExecCredential",
    spec: {
      interactive: false,
      ...(exec.provideClusterInfo === true && {
        cluster: {
          server: cluster.server,
          ...(cluster.ca !== undefined && {
            "certificate-authority-data": Base64.encode(cluster.ca),
          }),
        },
      }),
    },
  };
  const command = ChildProcess.make(exec.command, exec.args ?? [], {
    stdin: "ignore",
    stderr: "inherit",
    extendEnv: true,
    env: {
      ...Object.fromEntries(
        (exec.env ?? []).map(({ name, value }) => [name, value]),
      ),
      KUBERNETES_EXEC_INFO: JSON.stringify(info),
    },
  });
  const run = spawner.string(command).pipe(
    Effect.flatMap(Schema.decodeEffect(Schema.fromJsonString(Schema.Json))),
    Effect.flatMap((written) =>
      Schema.decodeUnknownEffect(Written)(withoutNulls(written)),
    ),
    Effect.mapError(
      (error) =>
        new NoCredentials({
          command: exec.command,
          reason: failureMessage(error),
        }),
    ),
  );
  const kept = yield* Ref.make(Option.none<Credential>());
  return Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const held = Option.filter(
      yield* Ref.get(kept),
      (each) => !isOver(each, now),
    );
    if (Option.isSome(held)) {
      return held.value;
    }
    const { status } = yield* run;
    yield* Ref.set(kept, Option.some(status));
    return status;
  });
});

/** Who asks: the certificate they ask by, and the `Authorization` of each call. */
export const credentialsOf = Effect.fnUntraced(function* (
  { entry, beside }: Context["user"],
  cluster: { readonly server: string; readonly ca: string | undefined },
) {
  const fs = yield* FileSystem.FileSystem;
  if (entry.exec !== undefined) {
    const credential = yield* givenBy(entry.exec, cluster);
    const first = yield* credential;
    return {
      cert: first.clientCertificateData,
      key: first.clientKeyData,
      authorization: Effect.map(credential, ({ token }) =>
        Option.flatMap(Option.fromUndefinedOr(given(token)), bearer),
      ),
    };
  }
  const contentOf = (data: string | undefined, file: string | undefined) =>
    contentIn(data, file === undefined ? undefined : beside(file)).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
    );
  const cert = yield* contentOf(
    entry["client-certificate-data"],
    entry["client-certificate"],
  );
  const key = yield* contentOf(entry["client-key-data"], entry["client-key"]);

  const token =
    given(entry.token) ?? given(entry["auth-provider"]?.config?.["id-token"]);
  if (token !== undefined) {
    return { cert, key, authorization: Effect.succeed(bearer(token)) };
  }
  const file = given(entry.tokenFile);
  if (file !== undefined) {
    return { cert, key, authorization: yield* tokenIn(beside(file)) };
  }
  const username = given(entry.username);
  const pair = Base64.encode(`${username ?? ""}:${entry.password ?? ""}`);
  return {
    cert,
    key,
    authorization: Effect.succeed(
      username === undefined
        ? Option.none()
        : Option.some(Redacted.make(`Basic ${pair}`)),
    ),
  };
});

/** What is given as itself, in base64, or as the file it is in; undefined where it is neither. */
export const contentIn = Effect.fnUntraced(function* (
  data: string | undefined,
  file: string | undefined,
) {
  const fs = yield* FileSystem.FileSystem;
  const encoded = given(data);
  if (encoded !== undefined) {
    return yield* Effect.fromResult(Base64.decodeString(encoded));
  }
  const at = given(file);
  return at === undefined ? undefined : yield* fs.readFileString(at);
});
