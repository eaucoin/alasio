/** Telegram's Bot API, as a bot calls it. */
import { failureMessage } from "@alasio/core/failure";
import { METHODS, ResponseParameters } from "@alasio/telegram-generated";
import {
  Context,
  Duration,
  Effect,
  Layer,
  Option,
  Redacted,
  Schema,
} from "effect";
import { HttpBody, HttpClient, HttpClientError } from "effect/http";

import {
  type TelegramError,
  TelegramRefused,
  TelegramUnreachable,
  TelegramUnreadable,
} from "./errors.ts";

/** A method of the Bot API's. */
export type Method = keyof typeof METHODS;

/** What `M` is told. */
export type Parameters<M extends Method> =
  (typeof METHODS)[M]["parameters"]["Type"];

/** What `M` answers with. */
export type Answer<M extends Method> = (typeof METHODS)[M]["result"]["Type"];

/** A file sent with a call, whose parameters name it `attach://<name>`. */
export interface Upload {
  readonly name: string;
  readonly fileName: string;
  readonly content: Uint8Array;
}

/** Where a bot's API is, and which bot it is. */
export interface Bot {
  /** Telegram's own, or a server of the Bot API that is one's own. */
  readonly root: string;
  readonly token: Redacted.Redacted;
}

export const TELEGRAM = "https://api.telegram.org";

/** How long a call waits for its answer, and one that carries a file. */
const ANSWERED_WITHIN = Duration.seconds(30);
const CARRIED_WITHIN = Duration.minutes(2);

const Answered = Schema.fromJsonString(
  Schema.Struct({ ok: Schema.Literal(true), result: Schema.Json }),
);
const Refusal = Schema.fromJsonString(
  Schema.Struct({
    ok: Schema.Literal(false),
    description: Schema.optionalKey(Schema.String),
    parameters: Schema.optionalKey(ResponseParameters),
  }),
);

export class Telegram extends Context.Service<
  Telegram,
  {
    /** What `method` answers, told `parameters`, with `uploads`. */
    readonly call: <M extends Method>(
      method: M,
      parameters: Parameters<M>,
      uploads?: ReadonlyArray<Upload>,
    ) => Effect.Effect<Answer<M>, TelegramError>;
    /** The content of a file Telegram has at `path`, which getFile says. */
    readonly download: (
      path: string,
    ) => Effect.Effect<Uint8Array, TelegramError>;
  }
>()("@alasio/telegram/Telegram") {}

const partOf = (value: Schema.Json): string =>
  typeof value === "string" ? value : JSON.stringify(value);

const formOf = (
  parameters: Readonly<Record<string, Schema.Json | undefined>>,
  uploads: ReadonlyArray<Upload>,
): FormData => {
  const form = new FormData();
  for (const [name, value] of Object.entries(parameters)) {
    if (value !== undefined) {
      form.append(name, partOf(value));
    }
  }
  for (const { name, fileName, content } of uploads) {
    form.append(name, new Blob([new Uint8Array(content)]), fileName);
  }
  return form;
};

/** Why a request came to no answer, without where it was to, which the token is in. */
const reasonOf = ({ reason }: HttpClientError.HttpClientError): string =>
  reason.cause === undefined
    ? "its answer was lost"
    : failureMessage(reason.cause);

const unreachable =
  (method: string) =>
  (error: HttpClientError.HttpClientError): TelegramUnreachable =>
    new TelegramUnreachable({ method, reason: reasonOf(error) });

/** `asked`, for as long as it may take, in no span, as what is asked is at an address that holds the token. */
const within = <A>(
  method: string,
  time: Duration.Duration,
  asked: Effect.Effect<A, TelegramError>,
): Effect.Effect<A, TelegramError> =>
  asked.pipe(
    Effect.timeoutOrElse({
      duration: time,
      orElse: () =>
        Effect.fail(
          new TelegramUnreachable({
            method,
            reason: `no answer within ${Duration.format(time)}`,
          }),
        ),
    }),
    Effect.provideService(HttpClient.TracerDisabledWhen, () => true),
  );

/** What `text` refuses, where it is as Telegram refuses. */
const refusalOf = (
  method: string,
  status: number,
  text: string,
): TelegramRefused =>
  Option.match(Schema.decodeOption(Refusal)(text), {
    onNone: () => new TelegramRefused({ method, status }),
    onSome: ({ description, parameters }) =>
      new TelegramRefused({
        method,
        status,
        ...(description !== undefined && { description }),
        ...(parameters?.retry_after !== undefined && {
          retryAfterSeconds: parameters.retry_after,
        }),
      }),
  });

/** What a call answered with `json` came to; what its result's Schema does not name is kept. */
const resultOf = <M extends Method>(
  method: M,
  json: Schema.Json,
): Effect.Effect<Answer<M>, TelegramUnreadable> => {
  const schema: Schema.Decoder<Answer<M>> = METHODS[method].result;
  return Schema.is(schema)(json)
    ? Effect.succeed(json)
    : Effect.flatMap(
        Effect.orDie(Effect.flip(Schema.decodeUnknownEffect(schema)(json))),
        ({ message }) => new TelegramUnreadable({ method, reason: message }),
      );
};

const make = Effect.fnUntraced(function* ({ root, token }: Bot) {
  const http = yield* HttpClient.HttpClient;
  const at = root.replace(/\/+$/u, "");
  const secret = `bot${Redacted.value(token)}`;

  const ask = <M extends Method>(
    method: M,
    parameters: Parameters<M>,
    uploads: ReadonlyArray<Upload>,
  ): Effect.Effect<Answer<M>, TelegramError> =>
    Effect.gen(function* () {
      const response = yield* http.post(`${at}/${secret}/${method}`, {
        body:
          uploads.length === 0
            ? HttpBody.jsonUnsafe(parameters)
            : HttpBody.formData(formOf(parameters, uploads)),
      });
      const text = yield* response.text;
      const answered = Schema.decodeOption(Answered)(text);
      return Option.isSome(answered) && response.status < 400
        ? yield* resultOf(method, answered.value.result)
        : yield* refusalOf(method, response.status, text);
    }).pipe(
      Effect.catchIf(HttpClientError.isHttpClientError, (error) =>
        Effect.fail(unreachable(method)(error)),
      ),
    );

  return Telegram.of({
    call: (method, parameters, uploads = []) =>
      within(
        method,
        uploads.length === 0 ? ANSWERED_WITHIN : CARRIED_WITHIN,
        ask(method, parameters, uploads),
      ),
    download: (path) =>
      within(
        "getFile",
        CARRIED_WITHIN,
        Effect.gen(function* () {
          const response = yield* http.get(`${at}/file/${secret}/${path}`);
          return response.status < 400
            ? new Uint8Array(yield* response.arrayBuffer)
            : yield* refusalOf("getFile", response.status, "");
        }).pipe(
          Effect.catchIf(HttpClientError.isHttpClientError, (error) =>
            Effect.fail(unreachable("getFile")(error)),
          ),
        ),
      ),
  });
});

/** Telegram's Bot API for `bot`, over the HTTP client there is. */
export const layer = (
  bot: Bot,
): Layer.Layer<Telegram, never, HttpClient.HttpClient> =>
  Layer.effect(Telegram, make(bot));
