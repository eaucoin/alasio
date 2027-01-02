/** What is done in a pod over a WebSocket: the channels a command's streams are on, and a port's. */
import { expect, live } from "@alasio/testing";
import { Effect, Option, Redacted, Stream } from "effect";

import { Kubernetes, layerOf, type Output } from "../src/index.ts";

const ONE = { namespace: "sessions", pod: "one", container: "main" };
const encoder = new TextEncoder();
const decoder = new TextDecoder();

const message = (channel: number, data: string): Uint8Array =>
  Uint8Array.of(channel, ...encoder.encode(data));
const status = (value: unknown) => message(3, JSON.stringify(value));
const FAILED = {
  status: "Failure",
  details: { causes: [{ reason: "ExitCode", message: "3" }] },
};

/** A cluster that says `says` to who connects, and then, told a thing, what `replies` has to it. */
const connecting = Effect.fnUntraced(function* (
  says: ReadonlyArray<Uint8Array>,
  replies: (told: Uint8Array) => ReadonlyArray<Uint8Array> = () => [],
) {
  const asked: Array<string> = [];
  const server = yield* Effect.acquireRelease(
    Effect.sync(() =>
      Bun.serve({
        port: 0,
        hostname: "127.0.0.1",
        fetch: (request, self) => {
          const { pathname, search } = new URL(request.url);
          asked.push(
            `${request.headers.get("authorization")} ${request.headers.get("sec-websocket-protocol")} ${pathname}${search}`,
          );
          return pathname.includes("/gone/") || !self.upgrade(request)
            ? new Response("no such pod", { status: 404 })
            : undefined;
        },
        websocket: {
          open: (socket) => {
            for (const each of says) {
              socket.send(each);
            }
            if (replies(new Uint8Array()).length === 0 && says.length > 0) {
              socket.close();
            }
          },
          message: (socket, told) => {
            const bytes =
              typeof told === "string" ? encoder.encode(told) : told;
            for (const each of replies(bytes)) {
              socket.send(each);
            }
          },
        },
      }),
    ),
    (running) => Effect.promise(() => running.stop(true)),
  );
  return {
    asked,
    layer: layerOf({
      server: `http://127.0.0.1:${server.port}`,
      tls: {},
      authorization: Effect.succeed(Option.some(Redacted.make("Bearer t"))),
    }),
  };
});

const readable = (outputs: ReadonlyArray<Output>) =>
  outputs.map((output) =>
    "exitCode" in output
      ? output
      : { from: output.from, data: decoder.decode(output.data) },
  );

live(
  "a command run to its end comes to its streams and its exit code",
  Effect.gen(function* () {
    const { asked, layer } = yield* connecting([
      message(1, ""),
      message(1, "a"),
      message(2, "no"),
      message(1, "b"),
      status(FAILED),
    ]);
    const ran = yield* Effect.provide(
      Effect.flatMap(Kubernetes, (kube) => kube.run(ONE, ["ls", "-l"])),
      layer,
    );
    expect({ ...ran, stdout: decoder.decode(ran.stdout) }).toEqual({
      exitCode: 3,
      stdout: "ab",
      stderr: "no",
    });
    expect(asked).toEqual([
      "Bearer t v5.channel.k8s.io /api/v1/namespaces/sessions/pods/one/exec?container=main&stdin=false&stdout=true&stderr=true&tty=false&command=ls&command=-l",
    ]);
  }),
);

live(
  "a command reads what it is given to its end, in a terminal of the size it is given",
  Effect.gen(function* () {
    const told: Array<string> = [];
    const { asked, layer } = yield* connecting([], (bytes) => {
      if (bytes.length === 0) {
        return [];
      }
      told.push(`${bytes[0]} ${decoder.decode(bytes.subarray(1))}`);
      return told.length === 3
        ? [message(1, "done"), status({ status: "Success" })]
        : [];
    });
    const outputs = yield* Effect.provide(
      Effect.flatMap(Kubernetes, (kube) =>
        Stream.runCollect(
          kube.exec(ONE, ["sh"], {
            stdin: Stream.make(encoder.encode("hello")),
            terminal: Stream.make({ columns: 80, rows: 24 }),
          }),
        ),
      ),
      layer,
    );
    expect(readable(outputs)).toEqual([
      { from: "stdout", data: "done" },
      { exitCode: 0 },
    ]);
    expect(told.toSorted()).toEqual([
      "0 hello",
      "255 \0",
      '4 {"Width":80,"Height":24}',
    ]);
    expect(asked[0]).toContain("stdin=true&stdout=true&stderr=false&tty=true");
  }),
);

for (const [what, says, pod, reason] of [
  [
    "ends with no status",
    [message(1, "a")],
    "one",
    '"ls" in sessions/one: it ended without a status',
  ],
  [
    "did not run",
    [status({ status: "Failure", message: "no such program" })],
    "one",
    '"ls" in sessions/one: no such program',
  ],
  [
    "writes more than it may",
    [message(1, "abcd"), message(1, "e"), status({ status: "Success" })],
    "one",
    '"ls" in sessions/one: what it writes is over 4 bytes',
  ],
  [
    "is of a pod that is gone",
    [],
    "gone",
    "Kubernetes could not be reached for GET /api/v1/namespaces/sessions/pods/gone/exec: Unexpected server response: 404",
  ],
] as const) {
  live(
    `a command that ${what} is lost: ${reason}`,
    Effect.gen(function* () {
      const { layer } = yield* connecting(says);
      const lost = yield* Effect.provide(
        Effect.flatMap(Kubernetes, (kube) =>
          Effect.flip(kube.run({ ...ONE, pod }, ["ls"], { maxBytes: 4 })),
        ),
        layer,
      );
      expect(lost.message).toBe(reason);
    }),
  );
}

live(
  "a pod's port is connected to, and what goes wrong there ends the connection",
  Effect.gen(function* () {
    const port = Uint8Array.of(80, 0);
    const { asked, layer } = yield* connecting(
      [Uint8Array.of(0, ...port), Uint8Array.of(1, ...port)],
      (told) =>
        told.length === 0 ? [told] : [told, message(1, "nothing listens")],
    );
    yield* Effect.gen(function* () {
      const kube = yield* Kubernetes;
      const { send, received } = yield* kube.portForward(ONE, 80);
      yield* send(encoder.encode("ping"));
      const heard: Array<string> = [];
      const failed = yield* Effect.flip(
        Stream.runForEach(received, (data) =>
          Effect.sync(() => {
            heard.push(decoder.decode(data));
          }),
        ),
      );
      expect(heard).toEqual(["ping"]);
      expect(failed.message).toBe(
        "Kubernetes could not be reached for GET /api/v1/namespaces/sessions/pods/one/portforward: nothing listens",
      );
    }).pipe(Effect.scoped, Effect.provide(layer));
    expect(asked).toEqual([
      "Bearer t v4.channel.k8s.io /api/v1/namespaces/sessions/pods/one/portforward?ports=80",
    ]);
  }),
);
