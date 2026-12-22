/**
 * alasio's client of the sandbox gateway (../gateway/sessions.ts, ../binder/server.ts), which
 * holds its environment's session workspaces: each reached by a caller's token alasio mints
 * itself, of the workspace's key (`sessionfs:<volume id>`), naming its environment and its
 * internet, as the gateway places it, signed by its environment's own key of the gateway's
 * caller key (../binder/names.ts environmentKey), which the gateway checks by the environment
 * the token names. alasio holds no binding: the gateway binds the workspace to a pod of its
 * pool as it is reached, and lets it go once it is idle.
 *
 * - `endpoint`: bayma's, the gateway's /mcp, which it passes to the bound pod, binding it first,
 *   with a caller's token good for TOKEN_TTL_MS; or, for a harness bound in a pool, which is
 *   given it with a turn and may reach it for hours on, with no turn of alasio's, held to that
 *   harness's binding, good for as long as that is held (../binder/server.ts).
 * - `bind`: binds the workspace ahead of any request (POST /bind), asked again every few seconds
 *   while the gateway's pool has no pod for it (503), until BIND_WAIT_MS.
 * - `release`: lets its binding go (POST /release), saved whole first where it is snapshotted.
 * - `hint`: tells the gateway that a chat's turn ran in it (PUT /hints/<environment>/<chat>), for
 *   the gateway to promote it ahead of the chat's next turn (../gateway/promotes.ts), with its
 *   conversation's idle gaps, binned (`{ gaps }`), for its tier policy's decision log (../gateway/tiers.ts), where it tells
 *   them; its body empty where it does not. A folder instance's turn tells it too (`folders.hint`),
 *   with a caller's token of the instance's key, its body empty.
 * - `create`, `remove`, `quota`, `list`, `readFile`, `writeFile`, `fork`: the workspace itself,
 *   as the gateway answers them, through its node agents (POST and DELETE /workspace,
 *   GET /workspace/quota, GET /workspace/all, GET and PUT /workspace/files, POST /workspace/forks);
 *   a file's write asked again every few seconds while the gateway answers it 503, as a node's
 *   mount of workspace storage does not hold its workspace's quota yet, or is handed over, or
 *   where its answer did not come once its connection was made, as of a gateway's pod
 *   stopping under it, until FILE_WRITE_WAIT_MS: a write of the file whole, which written twice
 *   writes the same.
 *
 * Each call is passed to the gateway as ./gateway-passing.ts says, as alasio's loopback passes a
 * harness's (../mcp/bayma-proxy.ts): asked again while the gateway is not reached, as while it
 * starts again, for GATEWAY_RESTART_MS, and after its Retry-After where it says it passed it to
 * no pod, as it does stopping. What the gateway refuses is a GatewayError with its status and
 * what it said.
 *
 * A harness pool's pod has no key to mint tokens by: it reaches its conversation's
 * workspace by the tokens its turns give it (GivenTokens), the latest of each key's, and none
 * of a key no turn gave.
 */
import { Clock, Duration, Effect, Schedule, Schema } from "effect";

import { type HeldTo, mintToken } from "../binder/tokens.ts";
import { folderBindMs, folderKey } from "../gateway/names.ts";
import { type GatewayPassing, passToGateway } from "./gateway-passing.ts";
import { sessionKey } from "./names.ts";

/** Where an instance's bayma serves MCP, through the gateway, and the bearer to reach it with. */
export interface BaymaEndpoint {
  readonly url: string;
  readonly headers: Readonly<Record<string, string>>;
}

/** A session's internet, as its pool is chosen by it. */
export type NetMode = "none" | "full";

/**
 * How long a caller's token alasio mints is good for: minutes, past the start of any one call of
 * the gateway's, which is when the gateway takes it, as each call, and each request a harness
 * makes of its bayma (../mcp/bayma-proxy.ts), mints its own; a harness bound in a pool is given
 * one held to its binding instead. So a token taken from a log or a process is of little use.
 */
export const TOKEN_TTL_MS = 5 * 60_000;
/** How long a bind asked ahead is asked again for, while the gateway's pool has no pod for it. */
export const BIND_WAIT_MS = 5 * 60_000;
/**
 * How long a file's write is asked again for, while the gateway answers it 503, or is not
 * reached: past a gateway's rollout, a node's mount of workspace storage's handover to its
 * successor, and two of JuiceFS's heartbeats (12 s), at which the mount loads a workspace's new
 * quota (../node-agent/workspaces.ts), with room.
 */
const FILE_WRITE_WAIT_MS = 60_000;
/** How long a call of the gateway's may take, in ms, but a bind's and a release's, which wait for a pod and a save. */
const CALL_TIMEOUT_MS = 60_000;
/** How long a bind or a release may take, in ms: a restore's, or a save's, with room; the longest any call of the gateway's takes. */
export const LONG_CALL_TIMEOUT_MS = 10 * 60_000;
/** How long a folder instance's bind or release may take, in ms: as long as the gateway gives a bind of it, with room. */
const FOLDER_CALL_TIMEOUT_MS = folderBindMs() + 60_000;

/** What the gateway refused, or what failed reaching it. */
export class GatewayError extends Schema.TaggedError<GatewayError>()("GatewayError", {
  call: Schema.String,
  status: Schema.optional(Schema.Number),
  reason: Schema.String,
}) {
  override get message(): string {
    return `the sandbox gateway did not ${this.call}${this.status === undefined ? "" : ` (${this.status})`}: ${this.reason}`;
  }
}

/**
 * A folder instance's bind failed, the gateway saying why, its pod deleted (../gateway/
 * folders.ts); `held` where its binds failed one after another, so the gateway binds it again
 * only as its caller asks.
 */
export class FolderBindFailed extends Schema.TaggedError<FolderBindFailed>()("FolderBindFailed", { reason: Schema.String, held: Schema.Boolean }) {
  override get message(): string {
    return this.reason;
  }
}

/** What the gateway says of a failed bind: why, and whether it holds the key. */
const BindRefusal = Schema.Struct({ reason: Schema.optional(Schema.String), held: Schema.optional(Schema.Boolean) });

/** What the gateway says a folder instance's bind under way waits on. */
const StartingAnswer = Schema.Struct({ starting: Schema.NullOr(Schema.String) });

/** A bind refused as its pool had no pod for it in time, or a write as its workspace's mount was not ready for it, to be asked again after what it said. */
class NotYet extends Schema.TaggedError<NotYet>()("NotYet", { reason: Schema.String }) {}

/** A write the gateway was not reached for, its request failing or not answered in time, to be asked again. */
class Unreached extends Schema.TaggedError<Unreached>()("Unreached", { reason: Schema.String }) {}

/** A workspace's quota, as the gateway reads it back. */
export interface Quota {
  readonly capacityBytes: number;
  readonly usedBytes: number;
}

/** The gateway's session workspaces, as the module says. */
export interface GatewayWorkspaces {
  /** bayma's endpoint, its bearer good for TOKEN_TTL_MS; or, for a harness bound in a pool, held to that harness's binding `held` instead, good for as long as it is. */
  readonly endpoint: (volumeId: string, mode: NetMode, held?: HeldTo) => Effect.Effect<BaymaEndpoint, GatewayError>;
  readonly bind: (volumeId: string, mode: NetMode) => Effect.Effect<void, GatewayError>;
  readonly release: (volumeId: string, mode: NetMode) => Effect.Effect<void, GatewayError>;
  /** Tells the gateway that the chat `chat`'s turn ran in the workspace, of its internet `mode`, and its conversation's idle gaps `gaps`, binned (../gateway/gaps.ts), where given. */
  readonly hint: (volumeId: string, mode: NetMode, chat: string, gaps: readonly number[] | null) => Effect.Effect<void, GatewayError>;
  /** Makes the workspace, of the gateway's quota; again, its quota set anew. */
  readonly create: (volumeId: string) => Effect.Effect<void, GatewayError>;
  /** Deletes the workspace, its snapshots with it, as it does one there is not; refused, 409, while it is bound. */
  readonly remove: (volumeId: string) => Effect.Effect<void, GatewayError>;
  /** Its quota, or null where it has none, as it has none where it is not there. */
  readonly quota: (volumeId: string) => Effect.Effect<Quota | null, GatewayError>;
  /** The names of the environment's workspaces there are. */
  readonly list: Effect.Effect<readonly string[], GatewayError>;
  /** Its file at `path`, `workspace/...` or `home/...`, of `maxBytes` at most. */
  readonly readFile: (volumeId: string, path: string, maxBytes: number) => Effect.Effect<Uint8Array, GatewayError>;
  /** Writes `bytes` into its file at `path`, `workspace/...` or `home/...`, its directories made. */
  readonly writeFile: (volumeId: string, path: string, bytes: Uint8Array) => Effect.Effect<void, GatewayError>;
  /** Makes `into`, a workspace of `environment`, a clone of it, given its snapshot where it was released into one. */
  readonly fork: (volumeId: string, into: { readonly environment: string; readonly workspace: string }) => Effect.Effect<void, GatewayError>;
  /** Folder conversations' instances (../gateway/folders.ts), each of a conversation under a harness: its bayma's endpoint, its bind ahead of any request, and its release. */
  readonly folders: {
    readonly endpoint: (scope: FolderScope, held?: HeldTo) => Effect.Effect<BaymaEndpoint, GatewayError>;
    /** Its bind, once, as its pod is made and its bayma starts: refused, saying why, where it failed, or the gateway holds it; `retry` binds one held. */
    readonly bind: (scope: FolderScope, options?: { readonly retry?: boolean }) => Effect.Effect<void, GatewayError | FolderBindFailed>;
    readonly release: (scope: FolderScope) => Effect.Effect<void, GatewayError>;
    /** Tells the gateway that the chat `chat`'s turn ran in it, for the promote of the chat's next message (../gateway/promotes.ts). */
    readonly hint: (scope: FolderScope, chat: string) => Effect.Effect<void, GatewayError>;
    /** What a bind of it under way waits on, worded to follow "its folder's bayma" (whose image is being pulled); null where none is. */
    readonly starting: (scope: FolderScope) => Effect.Effect<string | null, GatewayError>;
  };
}

/** A folder conversation under a harness, whose instance it is. */
export interface FolderScope {
  readonly harness: string;
  readonly threadKey: string;
}

/** What makeGatewayWorkspaces is given: the gateway's address, alasio's environment's name, and its own key of the gateway's caller key, which it mints its tokens by. */
export interface GatewayWorkspacesOptions {
  readonly url: string;
  readonly environment: string;
  readonly callerKey: Buffer;
}

/** The gateway as a harness pool's pod reaches it: its address, and the caller's token of a key, as a turn gave it; failing where none did. */
export interface GivenTokens {
  readonly url: string;
  readonly given: (key: string) => Effect.Effect<string, GatewayError>;
}

const QuotaAnswer = Schema.Struct({ capacityBytes: Schema.Number, usedBytes: Schema.Number });
const AllAnswer = Schema.Struct({ workspaces: Schema.Array(Schema.String) });

/** The gateway's session workspaces, as the module says, by alasio's environment's key, or by the tokens given; asked as `passing` says but for tests (./gateway-passing.ts). */
export function makeGatewayWorkspaces(options: GatewayWorkspacesOptions | GivenTokens, passing: GatewayPassing = {}): GatewayWorkspaces {
  const base = options.url.replace(/\/+$/u, "");
  /**
   * A caller's token of the key `key`: minted, of alasio's environment and what `said` says
   * beside it, good for TOKEN_TTL_MS from now, or held to the binding `held` instead; or as given.
   */
  const tokenFor = (key: string, said: Readonly<Record<string, string>>, held?: HeldTo): Effect.Effect<string, GatewayError> => {
    if ("given" in options) return options.given(key);
    const { callerKey, environment } = options;
    return Effect.map(Clock.currentTimeMillis, (now) =>
      mintToken(callerKey, held ? { key, held, issued: now, options: { environment, ...said } } : { key, expires: now + TOKEN_TTL_MS, options: { environment, ...said } }));
  };
  /** A caller's token of `volumeId`'s key, its internet `mode`. */
  const tokenOf = (volumeId: string, mode: NetMode, held?: HeldTo) => tokenFor(sessionKey(volumeId), { mode }, held);

  /** Asks the gateway `method path` of `volumeId`'s, with `body`: its status and its body. */
  const ask = (what: string, volumeId: string, mode: NetMode, method: string, path: string, options: { readonly body?: Uint8Array | string; readonly timeoutMs?: number } = {}) =>
    askAs(what, tokenOf(volumeId, mode), method, path, options);

  /**
   * Asks the gateway `method path` by the token `tokenOf` makes, with `body`: its status and its
   * body. Passed again while the gateway is not reached, as while it starts again, or says it
   * passed it to no pod, as it does stopping, as ./gateway-passing.ts says: nothing of it reached
   * the gateway, so asking again does nothing twice, a bind's, a release's and a write's alike.
   */
  const askAs = (what: string, tokenOf: Effect.Effect<string, GatewayError>, method: string, path: string, { body, timeoutMs = CALL_TIMEOUT_MS, retryWithinMs }: { readonly body?: Uint8Array | string; readonly timeoutMs?: number; readonly retryWithinMs?: number } = {}) =>
    Effect.gen(function*() {
      const token = yield* tokenOf;
      const sent = body === undefined ? Buffer.alloc(0) : Buffer.from(body);
      const headers = { authorization: `Bearer ${token}`, ...(body === undefined ? {} : { "content-length": String(sent.length) }), ...(typeof body === "string" ? { "content-type": "application/json" } : {}) };
      return yield* Effect.callback<{ readonly status: number; readonly bytes: Uint8Array }, GatewayError>((resume) => {
        const failed = (error: Error) => resume(Effect.fail(new GatewayError({ call: what, reason: error.message })));
        const stop = passToGateway({
          ...passing,
          method,
          body: sent,
          retryWithinMs,
          target: () => Promise.resolve({ url: new URL(`${base}${path}`), headers }),
          answered: (answer) => {
            const chunks: Buffer[] = [];
            answer.on("data", (chunk: Buffer) => chunks.push(chunk));
            answer.on("end", () => resume(Effect.succeed({ status: answer.statusCode ?? 0, bytes: new Uint8Array(Buffer.concat(chunks)) })));
            answer.on("error", failed);
          },
          failed,
        });
        return Effect.sync(stop);
      }).pipe(Effect.timeoutOrElse({ duration: Duration.millis(timeoutMs), orElse: () => Effect.fail(new GatewayError({ call: what, reason: `it did not answer within ${timeoutMs / 1000} s` })) }));
    });

  /** What the gateway said of a refusal: its `error`, where it said one as JSON, else its text. */
  const said = (bytes: Uint8Array): string => {
    const text = Buffer.from(bytes).toString("utf8");
    try {
      const parsed = JSON.parse(text) as { readonly error?: unknown };
      return typeof parsed.error === "string" ? parsed.error : text;
    } catch {
      return text;
    }
  };
  /** `answer`, a failure where its status is not `ok`. */
  const expect = (what: string, ok: readonly number[]) => (answer: { readonly status: number; readonly bytes: Uint8Array }) =>
    ok.includes(answer.status) ? Effect.succeed(answer) : Effect.fail(new GatewayError({ call: what, status: answer.status, reason: said(answer.bytes) }));
  const json = <A, I>(what: string, schema: Schema.Codec<A, I>) => (bytes: Uint8Array) =>
    Schema.decodeUnknownEffect(Schema.fromJsonString(schema))(Buffer.from(bytes).toString("utf8")).pipe(
      Effect.mapError((error) => new GatewayError({ call: what, reason: `its answer is not one: ${error.message}` })),
    );

  /** Binds the key of the token `tokenOf` makes ahead of any request, asked again while the gateway has no pod for it, until BIND_WAIT_MS. */
  const bindBy = (what: string, tokenOf: Effect.Effect<string, GatewayError>): Effect.Effect<void, GatewayError> =>
    askAs(what, tokenOf, "POST", "/bind", { timeoutMs: LONG_CALL_TIMEOUT_MS }).pipe(
      Effect.flatMap((answer): Effect.Effect<void, GatewayError | NotYet> => {
        if (answer.status === 200) return Effect.void;
        if (answer.status === 503) return Effect.fail(new NotYet({ reason: said(answer.bytes) }));
        return Effect.fail(new GatewayError({ call: what, status: answer.status, reason: said(answer.bytes) }));
      }),
      Effect.retry({
        while: (error) => error._tag === "NotYet",
        schedule: Schedule.max([Schedule.spaced("2 seconds"), Schedule.during(BIND_WAIT_MS)]),
      }),
      Effect.catchTag("NotYet", (error) => Effect.fail(new GatewayError({ call: what, status: 503, reason: error.reason }))),
    );

  return {
    endpoint: (volumeId, mode, held) => Effect.map(tokenOf(volumeId, mode, held), (token) => ({ url: `${base}/mcp`, headers: { Authorization: `Bearer ${token}` } })),
    bind: (volumeId, mode) => bindBy(`bind ${volumeId}`, tokenOf(volumeId, mode)),
    folders: {
      endpoint: ({ harness, threadKey }, held) => Effect.map(tokenFor(folderKey(harness, threadKey), {}, held), (token) => ({ url: `${base}/mcp`, headers: { Authorization: `Bearer ${token}` } })),
      // Once: its bind waits as its pod is made and its bayma starts, and one asked again would fail as it did; but for one the
      // gateway says it passed to no pod, as while an upgrade puts another in its place, asked again until that one binds it.
      bind: ({ harness, threadKey }, { retry = false } = {}) => {
        const what = `bind the folder instance of ${threadKey} under ${harness}`;
        return askAs(what, tokenFor(folderKey(harness, threadKey), retry ? { retry: "1" } : {}), "POST", "/bind", { timeoutMs: FOLDER_CALL_TIMEOUT_MS, retryWithinMs: BIND_WAIT_MS }).pipe(
          Effect.flatMap(({ status, bytes }): Effect.Effect<void, GatewayError | FolderBindFailed> => {
            if (status === 200) return Effect.void;
            if (status !== 503) return Effect.fail(new GatewayError({ call: what, status, reason: said(bytes) }));
            const refusal = Schema.decodeUnknownOption(Schema.fromJsonString(BindRefusal))(Buffer.from(bytes).toString("utf8"));
            const { reason, held } = refusal._tag === "Some" ? refusal.value : {};
            return Effect.fail(new FolderBindFailed({ reason: reason ?? said(bytes), held: held ?? false }));
          }),
        );
      },
      release: ({ harness, threadKey }) => {
        const what = `release the folder instance of ${threadKey} under ${harness}`;
        return askAs(what, tokenFor(folderKey(harness, threadKey), {}), "POST", "/release", { timeoutMs: FOLDER_CALL_TIMEOUT_MS }).pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
      },
      hint: ({ harness, threadKey }, chat) => {
        const what = `tell that chat ${chat}'s turn ran in the folder instance of ${threadKey} under ${harness}`;
        // Of its own environment, as its token names it: a harness pool's pod, given tokens alone, tells nothing.
        if ("given" in options) return Effect.fail(new GatewayError({ call: what, reason: "a harness pool's pod tells no hint" }));
        return askAs(what, tokenFor(folderKey(harness, threadKey), {}), "PUT", `/hints/${encodeURIComponent(options.environment)}/${encodeURIComponent(chat)}`).pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
      },
      starting: ({ harness, threadKey }) => {
        const what = `say what the bind of the folder instance of ${threadKey} under ${harness} waits on`;
        return askAs(what, tokenFor(folderKey(harness, threadKey), {}), "GET", "/folders/starting").pipe(
          Effect.flatMap(expect(what, [200])),
          Effect.flatMap(({ bytes }) => json(what, StartingAnswer)(bytes)),
          Effect.map(({ starting }) => starting),
        );
      },
    },
    release: (volumeId, mode) => {
      const what = `release ${volumeId}`;
      return ask(what, volumeId, mode, "POST", "/release", { timeoutMs: LONG_CALL_TIMEOUT_MS }).pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
    },
    hint: (volumeId, mode, chat, gaps) => {
      const what = `tell that chat ${chat}'s turn ran in ${volumeId}`;
      // Of its own environment, as its token names it: a harness pool's pod, given tokens alone, tells nothing.
      if ("given" in options) return Effect.fail(new GatewayError({ call: what, reason: "a harness pool's pod tells no hint" }));
      return ask(what, volumeId, mode, "PUT", `/hints/${encodeURIComponent(options.environment)}/${encodeURIComponent(chat)}`, gaps === null ? {} : { body: JSON.stringify({ gaps }) }).pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
    },
    create: (volumeId) => {
      const what = `make the workspace ${volumeId}`;
      return ask(what, volumeId, "none", "POST", "/workspace").pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
    },
    remove: (volumeId) => {
      const what = `delete the workspace ${volumeId}`;
      return ask(what, volumeId, "none", "DELETE", "/workspace").pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
    },
    quota: (volumeId) => {
      const what = `read the quota of ${volumeId}`;
      return ask(what, volumeId, "none", "GET", "/workspace/quota").pipe(
        Effect.flatMap(expect(what, [200, 404])),
        Effect.flatMap(({ status, bytes }) => (status === 404 ? Effect.succeed(null) : json(what, QuotaAnswer)(bytes))),
      );
    },
    // Of any workspace's key: the environment's own, listed whole.
    list: Effect.suspend(() => {
      const what = "list the workspaces";
      return ask(what, "list", "none", "GET", "/workspace/all").pipe(
        Effect.flatMap(expect(what, [200])),
        Effect.flatMap(({ bytes }) => json(what, AllAnswer)(bytes)),
        Effect.map(({ workspaces }) => workspaces),
      );
    }),
    readFile: (volumeId, path, maxBytes) => {
      const what = `read ${path} of ${volumeId}`;
      return ask(what, volumeId, "none", "GET", `/workspace/files?${new URLSearchParams({ path, max: String(maxBytes) })}`).pipe(
        Effect.flatMap(expect(what, [200])),
        Effect.map(({ bytes }) => bytes),
      );
    },
    writeFile: (volumeId, path, bytes) => {
      const what = `write ${path} of ${volumeId}`;
      // Its token had first, as one there is none of is no matter of asking again.
      return Effect.flatMap(tokenOf(volumeId, "none"), (token) =>
        askAs(what, Effect.succeed(token), "PUT", `/workspace/files?${new URLSearchParams({ path })}`, { body: bytes }).pipe(
          // Its answer not come once its connection was made, as of a gateway's pod stopping under it, or not within its time: asked again too, as the write is of the file whole, so one that went through and is asked again writes the same. (One whose connection was never made is passed again as every call is, ./gateway-passing.ts.)
          Effect.mapError((error) => new Unreached({ reason: error.reason })),
          Effect.flatMap((answer): Effect.Effect<void, GatewayError | NotYet> => {
            if (answer.status === 204) return Effect.void;
            if (answer.status === 503) return Effect.fail(new NotYet({ reason: said(answer.bytes) }));
            return Effect.fail(new GatewayError({ call: what, status: answer.status, reason: said(answer.bytes) }));
          }),
          Effect.retry({
            while: (error) => error._tag === "NotYet" || error._tag === "Unreached",
            schedule: Schedule.max([Schedule.spaced("2 seconds"), Schedule.during(FILE_WRITE_WAIT_MS)]),
          }),
          Effect.catchTag("NotYet", (error) => Effect.fail(new GatewayError({ call: what, status: 503, reason: error.reason }))),
          Effect.catchTag("Unreached", (error) => Effect.fail(new GatewayError({ call: what, reason: error.reason }))),
        ));
    },

    fork: (volumeId, into) => {
      const what = `fork ${volumeId} into ${into.environment}'s ${into.workspace}`;
      return ask(what, volumeId, "none", "POST", "/workspace/forks", { body: JSON.stringify(into) }).pipe(Effect.flatMap(expect(what, [204])), Effect.asVoid);
    },
  };
}
