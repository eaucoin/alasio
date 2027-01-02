/**
 * What is done in a pod over a WebSocket, whose every message begins with the number of the channel
 * it is of: a command's streams, or a connection to one of the pod's ports.
 */
import { V1Status } from "@alasio/kubernetes-generated";
import { WebSocket } from "@effect/platform-node/NodeWS";
import {
  Bytes,
  Cause,
  Effect,
  Option,
  Predicate,
  Schema,
  type Scope,
  Stream,
} from "effect";
import { Socket } from "effect/socket";

import { type Cluster } from "./cluster.ts";
import {
  CommandLost,
  type KubernetesError,
  KubernetesUnreachable,
} from "./errors.ts";
import { authorized, type Call, decoded, describe } from "./http.ts";

/** A container of a pod. */
export interface ContainerName {
  readonly namespace: string;
  readonly pod: string;
  readonly container: string;
}

/** A terminal's size. */
export interface TerminalSize {
  readonly columns: number;
  readonly rows: number;
}

/** What a command run in a container is given. */
export interface Input {
  /** What it reads, which ends with this. It reads none where this is not given. */
  readonly stdin?: Stream.Stream<Uint8Array>;
  /** A terminal, whose size follows this. */
  readonly terminal?: Stream.Stream<TerminalSize>;
}

/** What comes of a command: what it writes, and at last how it exits. */
export type Output =
  | { readonly from: "stdout" | "stderr"; readonly data: Uint8Array }
  | { readonly exitCode: number };

/** A message: the channel it is of, and what it says there. */
interface Message {
  readonly channel: number;
  readonly data: Uint8Array;
}

const STDIN = 0;
const STDOUT = 1;
const STDERR = 2;
const STATUS = 3;
const RESIZE = 4;
const CLOSE = 255;

const encoder = new TextEncoder();

const messageOf = (frame: Uint8Array | string): Message => {
  const bytes = typeof frame === "string" ? encoder.encode(frame) : frame;
  return { channel: bytes[0] ?? CLOSE, data: bytes.subarray(1) };
};

/** A WebSocket of `call`'s, of the subprotocol `protocol`: what it says, and how it is told things. */
const connect = Effect.fnUntraced(function* (
  cluster: Cluster,
  call: Call,
  query: ReadonlyArray<[string, string]>,
  protocol: string,
) {
  const headers = yield* authorized(cluster, call);
  const url = `${cluster.server.replace(/^http/u, "ws")}${call.path}?${new URLSearchParams([...query])}`;
  const lost = (error: Socket.SocketError): KubernetesUnreachable =>
    new KubernetesUnreachable({
      call: describe(call),
      reason:
        "cause" in error.reason &&
        Predicate.hasProperty(error.reason.cause, "message")
          ? String(error.reason.cause.message)
          : error.message,
    });
  const socket = yield* Socket.fromWebSocket(
    Effect.acquireRelease(
      Effect.sync(
        () => new WebSocket(url, [protocol], { headers, ...cluster.tls }),
      ),
      (opened) =>
        Effect.sync(() => {
          opened.close();
        }),
    ),
    { disableReconnects: true },
  );
  /** What a connection ends by, which where it was closed is no failure. */
  const ended = (
    error: Socket.SocketError,
  ): Effect.Effect<never, KubernetesError | Cause.Done> =>
    Predicate.isTagged(error.reason, "SocketCloseError")
      ? Cause.done()
      : Effect.fail(lost(error));
  const reader = yield* Effect.mapError(socket.reader, lost);
  const writer = yield* socket.writer;
  return {
    messages: Stream.map(
      Stream.fromPull(Effect.succeed(Effect.catch(reader.pull, ended))),
      messageOf,
    ),
    send: (channel: number, data: Uint8Array) =>
      Effect.mapError(
        writer.write(Bytes.concat([Uint8Array.of(channel), data])),
        lost,
      ),
  };
});

/** How a command exited, as its status says; none where it says it did not. */
const exitOf = ({ status, details }: V1Status): Option.Option<number> =>
  status === "Success"
    ? Option.some(0)
    : Option.map(
        Option.fromUndefinedOr(
          details?.causes?.find(({ reason }) => reason === "ExitCode")?.message,
        ),
        Number,
      );

const Status = Schema.fromJsonString(Schema.Json);

/** Runs `command` in the container, until it exits or the scope closes. */
export const exec = (
  cluster: Cluster,
  { namespace, pod, container }: ContainerName,
  command: ReadonlyArray<string>,
  { stdin, terminal }: Input,
): Stream.Stream<Output, KubernetesError | CommandLost> => {
  const call: Call = {
    method: "GET",
    path: `/api/v1/namespaces/${encodeURIComponent(namespace)}/pods/${encodeURIComponent(pod)}/exec`,
  };
  const lost = (reason: string) =>
    new CommandLost({
      command: command[0] ?? "",
      pod: `${namespace}/${pod}`,
      reason,
    });
  return Stream.unwrap(
    Effect.gen(function* () {
      const { messages, send } = yield* connect(
        cluster,
        call,
        [
          ["container", container],
          ["stdin", String(stdin !== undefined)],
          ["stdout", "true"],
          ["stderr", String(terminal === undefined)],
          ["tty", String(terminal !== undefined)],
          ...command.map((each): [string, string] => ["command", each]),
        ],
        // The first that can say that stdin has ended, as Kubernetes has since 1.30.
        "v5.channel.k8s.io",
      );
      yield* Effect.forkScoped(
        Stream.runForEach(stdin ?? Stream.empty, (data) =>
          send(STDIN, data),
        ).pipe(
          Effect.andThen(
            stdin === undefined
              ? Effect.void
              : send(CLOSE, Uint8Array.of(STDIN)),
          ),
          // A command that reads no more may have ended, which its output says.
          Effect.ignore,
        ),
      );
      yield* Effect.forkScoped(
        Stream.runForEach(terminal ?? Stream.empty, ({ columns, rows }) =>
          send(
            RESIZE,
            encoder.encode(JSON.stringify({ Width: columns, Height: rows })),
          ),
        ).pipe(Effect.ignore),
      );
      const exited = Effect.fnUntraced(function* (data: Uint8Array) {
        const status = yield* Schema.decodeEffect(Status)(
          new TextDecoder().decode(data),
        ).pipe(
          Effect.mapError(({ message }) => lost(message)),
          Effect.flatMap(decoded(call, V1Status)),
        );
        return yield* Option.match(exitOf(status), {
          onNone: () =>
            Effect.fail(
              lost(status.message ?? status.reason ?? "it exited with no code"),
            ),
          onSome: (exitCode) => Effect.succeed<Output>({ exitCode }),
        });
      });
      const outputs = messages.pipe(
        Stream.filter(
          ({ channel, data }) =>
            channel === STATUS ||
            (data.length > 0 && (channel === STDOUT || channel === STDERR)),
        ),
        Stream.mapEffect(({ channel, data }) =>
          channel === STATUS
            ? exited(data)
            : Effect.succeed<Output>({
                from: channel === STDOUT ? "stdout" : "stderr",
                data,
              }),
        ),
      );
      return outputs.pipe(
        Stream.concat(Stream.fail(lost("it ended without a status"))),
        Stream.takeUntil((output) => "exitCode" in output),
      );
    }),
  );
};

/** A connection to a pod's port. */
export interface Forwarded {
  readonly received: Stream.Stream<Uint8Array, KubernetesError>;
  readonly send: (data: Uint8Array) => Effect.Effect<void, KubernetesError>;
}

/** A connection to `port` of the pod, for as long as the scope is open. */
export const portForward = Effect.fnUntraced(function* (
  cluster: Cluster,
  { namespace, pod }: Omit<ContainerName, "container">,
  port: number,
): Effect.fn.Return<Forwarded, KubernetesError, Scope.Scope> {
  const call: Call = {
    method: "GET",
    path: `/api/v1/namespaces/${encodeURIComponent(namespace)}/pods/${encodeURIComponent(pod)}/portforward`,
  };
  const { messages, send } = yield* connect(
    cluster,
    call,
    [["ports", String(port)]],
    "v4.channel.k8s.io",
  );
  return {
    // Of the two channels one is the connection, and the other what goes wrong with it. Each begins
    // by saying which port it is of.
    received: messages.pipe(
      Stream.mapAccum(
        (): ReadonlySet<number> => new Set(),
        (begun, message) =>
          begun.has(message.channel)
            ? [begun, [message]]
            : [new Set([...begun, message.channel]), []],
      ),
      Stream.mapEffect(({ channel, data }) =>
        channel === 0
          ? Effect.succeed(data)
          : Effect.fail(
              new KubernetesUnreachable({
                call: describe(call),
                reason: new TextDecoder().decode(data),
              }),
            ),
      ),
    ),
    send: (data) => send(0, data),
  };
});
