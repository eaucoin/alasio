/** What Telegram is asked, and what is made of its answers. */
import { expect, test } from "@alasio/testing";
import { Effect, Fiber, Redacted, Tracer } from "effect";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { TestClock } from "effect/testing";

import { layer, Telegram } from "../src/index.ts";

interface Asked {
  readonly at: string;
  readonly said: unknown;
}

/** What a request says: a form's parts, a file's with its name, or its text. */
const saidIn = async (sent: Request): Promise<Record<string, string> | string> => {
  if (sent.headers.get("content-type")?.startsWith("multipart/") !== true) {
    return sent.text();
  }
  const parts = [...(await sent.formData()).entries()].map(
    async ([name, part]) =>
      [
        name,
        typeof part === "string"
          ? part
          : `${part.name}: ${await part.text()}`,
      ] as const,
  );
  return Object.fromEntries(await Promise.all(parts));
};

/** `use` of a bot whose every call is answered with `status` and `answer`; and what was asked. */
const answered = <A, E>(
  { status = 200, answer }: { status?: number; answer: string },
  use: (telegram: Telegram["Service"]) => Effect.Effect<A, E>,
) => {
  const asked: Array<Asked> = [];
  const http = HttpClient.make((request) =>
    Effect.gen(function* () {
      const sent = yield* Effect.orDie(HttpClientRequest.toWeb(request));
      const said = yield* Effect.promise(() => saidIn(sent));
      asked.push({ at: `${sent.method} ${sent.url}`, said });
      return HttpClientResponse.fromWeb(
        request,
        new Response(answer, { status }),
      );
    }),
  );
  return Effect.flatMap(Telegram, use).pipe(
    Effect.provide(
      layer({ root: "http://telegram/", token: Redacted.make("7:secret") }),
    ),
    Effect.provideService(HttpClient.HttpClient, http),
    Effect.map((result) => ({ result, asked })),
  );
};

const CHAT = { id: 7, type: "private" };
const SENT = { message_id: 3, date: 1, chat: CHAT };

test(
  "a call is a method's parameters in JSON, and comes to its result, whatever else is in it",
  Effect.gen(function* () {
    const result = { ...SENT, effect_id: "new" };
    expect(
      yield* answered(
        { answer: JSON.stringify({ ok: true, result }) },
        (telegram) =>
          telegram.call("sendMessage", { chat_id: 7, text: "Hello" }),
      ),
    ).toEqual({
      result,
      asked: [
        {
          at: "POST http://telegram/bot7:secret/sendMessage",
          said: '{"chat_id":7,"text":"Hello"}',
        },
      ],
    });
  }),
);

test(
  "a call with files is a form, a field of it that is no text in JSON",
  Effect.gen(function* () {
    const { asked } = yield* answered(
      { answer: JSON.stringify({ ok: true, result: [SENT] }) },
      (telegram) =>
        telegram.call(
          "sendMediaGroup",
          { chat_id: 7, media: [{ type: "photo", media: "attach://one" }] },
          [
            {
              name: "one",
              fileName: "one.png",
              content: new TextEncoder().encode("pixels"),
            },
          ],
        ),
    );
    expect(asked).toEqual([
      {
        at: "POST http://telegram/bot7:secret/sendMediaGroup",
        said: {
          chat_id: "7",
          media: '[{"type":"photo","media":"attach://one"}]',
          one: "one.png: pixels",
        },
      },
    ]);
  }),
);

/** What a call refused with `status` and `answer` fails with. */
const refused = (status: number, answer: string) =>
  answered({ status, answer }, (telegram) =>
    Effect.flip(telegram.call("getMe", {})),
  ).pipe(Effect.map(({ result }) => result));

test(
  "a refusal says why, and how long to wait, where Telegram does",
  Effect.gen(function* () {
    expect(
      yield* refused(
        429,
        JSON.stringify({
          ok: false,
          description: "Too Many Requests",
          parameters: { retry_after: 5 },
        }),
      ),
    ).toMatchObject({
      message: "Telegram answered 429 to getMe: Too Many Requests",
      retryAfterSeconds: 5,
    });
    expect(yield* refused(502, "<html>")).toMatchObject({
      message: "Telegram answered 502 to getMe: no reason",
    });
  }),
);

test(
  "an answer that is not as Telegram's API says is unreadable, and names where",
  Effect.gen(function* () {
    const { result } = yield* answered(
      { answer: JSON.stringify({ ok: true, result: { file_id: 1 } }) },
      (telegram) => Effect.flip(telegram.call("getFile", { file_id: "one" })),
    );
    expect(result.message).toInclude('["file_id"]');
  }),
);

test(
  "a file's content is asked for where the bot's files are",
  Effect.gen(function* () {
    const { result, asked } = yield* answered(
      { answer: "content" },
      (telegram) => telegram.download("photos/one.jpg"),
    );
    expect([new TextDecoder().decode(result), asked[0]?.at]).toEqual([
      "content",
      "GET http://telegram/file/bot7:secret/photos/one.jpg",
    ]);
  }),
);

test(
  "a call that is not answered fails in time, and no span holds the token",
  Effect.gen(function* () {
    const spans: Array<string> = [];
    const call = yield* Effect.flatMap(Telegram, (telegram) =>
      telegram.call("getMe", {}),
    ).pipe(
      Effect.flip,
      Effect.provide(
        layer({ root: "http://telegram", token: Redacted.make("7:secret") }),
      ),
      Effect.provideService(
        HttpClient.HttpClient,
        HttpClient.make(() => Effect.never),
      ),
      Effect.withTracer(
        Tracer.make({
          span: (options) => {
            spans.push(options.name);
            return new Tracer.NativeSpan(options);
          },
        }),
      ),
      Effect.forkChild,
    );
    yield* TestClock.adjust("30 seconds");
    expect((yield* Fiber.join(call)).message).toBe(
      "Telegram could not be reached for getMe: no answer within 30s",
    );
    expect(spans).toEqual([]);
  }),
);
