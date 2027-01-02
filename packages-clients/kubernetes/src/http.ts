/** Calls of a cluster's API: how each is sent, and what it is answered with. */
import { failureMessage } from "@alasio/core/failure";
import { LISTS } from "@alasio/kubernetes-generated";
import {
  Clock,
  Duration,
  Effect,
  Option,
  Redacted,
  Schema,
  type Scope,
} from "effect";
import {
  HttpClient,
  HttpClientRequest,
  type HttpClientResponse,
  type HttpMethod,
} from "effect/http";

import { type Cluster } from "./cluster.ts";
import {
  type KubernetesError,
  KubernetesRefused,
  KubernetesUnreachable,
  KubernetesUnreadable,
} from "./errors.ts";
import { withoutNulls } from "./nulls.ts";

/** A call of the API. */
export interface Call {
  readonly method: HttpMethod.HttpMethod;
  readonly path: string;
  readonly query?: Readonly<Record<string, string | undefined>>;
  readonly body?: {
    readonly contentType: string;
    readonly content: Schema.Json;
  };
}

/** How long a cluster too busy to answer is asked again for. */
export interface Patience {
  /** From the first time it is asked, in milliseconds. */
  readonly withinMs: number;
  /** In milliseconds since the epoch: what the call is part of is over then. */
  readonly until?: number | undefined;
}

/** A call, as it is named in what comes of it. */
export const describe = ({ method, path }: Call): string => `${method} ${path}`;

export const unreachable =
  (call: Call) =>
  (cause: unknown): KubernetesUnreachable =>
    new KubernetesUnreachable({
      call: describe(call),
      reason: failureMessage(cause),
    });

/** What a call is sent with of who asks. */
export const authorized = (
  cluster: Cluster,
  call: Call,
): Effect.Effect<Readonly<Record<string, string>>, KubernetesUnreachable> =>
  Effect.mapBoth(cluster.authorization, {
    onFailure: unreachable(call),
    onSuccess: Option.match({
      onNone: () => ({}),
      onSome: (authorization) => ({
        authorization: Redacted.value(authorization),
      }),
    }),
  });

const Refusal = Schema.fromJsonString(
  Schema.Struct({ message: Schema.String }),
);

const secondsOf = (header: string | undefined): number | undefined => {
  const seconds = Number(header?.trim() || Number.NaN);
  return Number.isFinite(seconds) && seconds >= 0 ? seconds : undefined;
};

/** What `response`, a refusal, says of why. */
const refusalOf = Effect.fnUntraced(function* (
  call: Call,
  response: HttpClientResponse.HttpClientResponse,
) {
  const text = yield* Effect.mapError(response.text, unreachable(call));
  const retryAfterSeconds = secondsOf(response.headers["retry-after"]);
  return yield* new KubernetesRefused({
    call: describe(call),
    status: response.status,
    reason: Option.match(Schema.decodeOption(Refusal)(text), {
      onSome: ({ message }) => message,
      onNone: () => text.trim() || "no message",
    }),
    ...(retryAfterSeconds !== undefined && { retryAfterSeconds }),
  });
});

/**
 * The statuses of a cluster too busy to answer, or that timed a call out: it may answer one asked
 * again. A 500 says the call itself failed, which asking again need not change.
 */
const BUSY: ReadonlySet<number> = new Set([429, 503, 504]);
const WAIT_MS = 1000;
const WAIT_AT_MOST_MS = 10_000;

const isRefusal = Schema.is(KubernetesRefused);
const isBusy = (error: KubernetesError): error is KubernetesRefused =>
  isRefusal(error) && BUSY.has(error.status);

/**
 * `asked`, asked again while the cluster is too busy for it, as `patience` says: after as long as
 * the answer says, or a wait that doubles. What fails then is the last answer. A cluster may have
 * done what it answers so, behind a time limit of its own, so only what comes to the same done twice
 * is asked again.
 */
const again = <A, R>(
  asked: Effect.Effect<A, KubernetesError, R>,
  { withinMs, until = Number.POSITIVE_INFINITY }: Patience,
): Effect.Effect<A, KubernetesError, R> =>
  Effect.flatMap(Clock.currentTimeMillis, (began) => {
    const over = Math.min(began + withinMs, until);
    const attempt = (wait: number): Effect.Effect<A, KubernetesError, R> =>
      Effect.catchIf(
        asked,
        isBusy,
        Effect.fnUntraced(function* (
          error: KubernetesRefused,
        ): Effect.fn.Return<A, KubernetesError, R> {
          const now = yield* Clock.currentTimeMillis;
          const said = error.retryAfterSeconds;
          const next = said === undefined ? wait : said * 1000;
          if (now + next > over) {
            return yield* error;
          }
          yield* Effect.sleep(Duration.millis(next));
          return yield* attempt(Math.min(wait * 2, WAIT_AT_MOST_MS));
        }),
      );
    return attempt(WAIT_MS);
  });

/** The methods that come to the same done twice, as alasio uses them: it changes things by patches that set them. */
const REPEATABLE: ReadonlySet<HttpMethod.HttpMethod> = new Set([
  "GET",
  "PATCH",
  "DELETE",
]);

/** How a cluster's API is called. */
export interface Calls {
  /** The answer to `call`, for as long as the scope is open. */
  readonly open: (
    call: Call,
  ) => Effect.Effect<
    HttpClientResponse.HttpClientResponse,
    KubernetesError,
    Scope.Scope
  >;
  /** What `call` is answered with, read as `schema`; what that does not name is kept. */
  readonly ask: <T>(
    call: Call,
    schema: Schema.Decoder<T>,
  ) => Effect.Effect<T, KubernetesError>;
}

/** `json`, where it is as `schema` says; what that does not name is kept. */
export const decoded =
  <T>(call: Call, schema: Schema.Decoder<T>) =>
  (json: Schema.Json): Effect.Effect<T, KubernetesUnreadable> => {
    const value = withoutNulls(json, LISTS);
    return Schema.is(schema)(value)
      ? Effect.succeed(value)
      : Effect.flatMap(
          Effect.orDie(Effect.flip(Schema.decodeUnknownEffect(schema)(value))),
          ({ message }) =>
            new KubernetesUnreadable({ call: describe(call), reason: message }),
        );
  };

/** The calls of `cluster`, over `http`. */
export const callsOf = (
  cluster: Cluster,
  http: HttpClient.HttpClient,
  patience: Patience,
): Calls => {
  const client = HttpClient.withScope(http);
  const open: Calls["open"] = Effect.fnUntraced(function* (call) {
    const request = HttpClientRequest.make(call.method)(
      `${cluster.server}${call.path}`,
      {
        urlParams: call.query,
        headers: yield* authorized(cluster, call),
        acceptJson: true,
      },
    );
    const response = yield* client
      .execute(
        call.body === undefined
          ? request
          : HttpClientRequest.bodyText(
              request,
              JSON.stringify(call.body.content),
              call.body.contentType,
            ),
      )
      .pipe(
        Effect.mapError(unreachable(call)),
        // What a program records of its HTTP has each request already.
        Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
      );
    return response.status < 400 ? response : yield* refusalOf(call, response);
  });
  return {
    open,
    ask: (call, schema) => {
      const asked = Effect.scoped(
        Effect.flatMap(open(call), ({ json }) =>
          Effect.mapError(json, unreachable(call)),
        ),
      ).pipe(Effect.flatMap(decoded(call, schema)));
      return REPEATABLE.has(call.method) ? again(asked, patience) : asked;
    },
  };
};
