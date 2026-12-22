/**
 * The harness host as alasio reaches it where its conversations' harnesses run in pools of
 * their own: each conversation's `alasio harness`, bound by the sandbox gateway to a pod of its
 * harness's pool (../gateway/harnesses.ts), reached through the gateway's front
 * (./remote-host.ts), each call bearing a caller's token of the conversation's harness's key
 * (harness:<conversation>), minted as the call is made, of its environment, its harness and
 * its workspace's kind as its mount says now, so a token is never kept past its time, nor past
 * a conversation's switching its harness or its workspace.
 *
 * What only reads what a binding has (its status, its background work, its turn steered or
 * stopped) binds nothing: of a conversation bound nowhere, nothing runs, and a hold of the
 * store's keeps it busy, as a bound pod's host would say (HarnessHost.status). A reservation binds it ahead (POST /bind), as
 * a turn is about to start, asked again while the front cannot bind it yet, as a pod slow to
 * serve after its node started again is, what it waits on told the reservation's caller, who
 * says it in the turn's status message; then holds it at its host. A turn and a fresh session
 * reach the pod bound then, given the binding's grant (./grant.ts), kept as the conversation's
 * as it is bound, which the pod reaches the conversation's rows by and no other's. Each turn
 * is given its workspace's bayma as alasio brings it up, as the host there has no key to
 * (TurnStart.bayma): a session's, a branch's inherited session forked first, bound beside the
 * turn, which starts without waiting for it: its model thinks while its session is restored, and
 * what its harness asks of its bayma before then the gateway holds until it serves. Where sessions
 * are bound ahead, that bind begins as the reservation binds the harness. A folder
 * instance's, bound, as the reservation binds the harness, beside it, so its pod's start overlaps
 * the harness's bind, what a long
 * bind of it waits on said in the turn's status, its chat told of a bind that failed. Its
 * bearer stops at no time, but is held to the binding of the conversation's harness the bind
 * ahead answers with, good for as long as that is held (../binder/server.ts): the pod's
 * harness, and the work it leaves going on, reach bayma for as long as the pod is bound, with no
 * turn of alasio's to renew it, and alasio asleep. Where sessions are promoted, each Telegram
 * chat's turn tells the gateway which session, or folder instance, it runs in (hinted), for the
 * gateway to restore or make it ahead of the chat's next turn (../gateway/promotes.ts).
 *
 * Each Codex turn is given a token for its environment's relay of its Codex login
 * (../codex/relay.ts), good for CODEX_LOGIN_TTL_MS, renewed every `renewMs` for as long as the
 * turn runs (HarnessHost.renewCodexLogin), and, a folder conversation's, the operator's Codex
 * configuration, as no pod holds the login; the turn starts once the relay answers, which KEDA
 * keeps up while a Codex harness is bound, at none otherwise, its status saying so meanwhile.
 * alasio keeps the login fresh before the turn and as it renews its token
 * (../codex/login-refresh.ts), by its own app-server, under the store's lock, as the relay does. alasio's own pod is held busy for as long as it drives a turn (../kube/busy.ts),
 * since it is alasio that takes the turn's answer to its chat. The operator's panels are alasio's (./panels.ts): a fork of a session, and a thread's
 * goals, of the conversation's pod, bound ahead for them (forkSession, goals).
 */
import { Clock, Effect, Exit, Fiber, Layer, Option, Result, Schedule, Schema, type Scope } from "effect";

import { type HeldTo, mintToken } from "../binder/tokens.ts";
import { codexConfiguration } from "../codex/configuration.ts";
import { type CodexLoginRefused, CodexLoginFreshness } from "../codex/login-refresh.ts";
import { gapCounts } from "../gateway/gaps.ts";
import { harnessKey } from "../gateway/names.ts";
import { BusyPods } from "../kube/busy.ts";
import { HostBayma } from "../mcp/bayma.ts";
import { Store } from "../persistence/store.ts";
import { BIND_WAIT_MS, TOKEN_TTL_MS } from "../sandbox/gateway-client.ts";
import type { FolderBindFailed, GatewayError } from "../sandbox/gateway-client.ts";
import { SessionSandboxes } from "../sandbox/index.ts";
import { parseWorkspace } from "../workspace/kind.ts";
import { type ConversationHarness, HarnessHost, type TurnBayma, type TurnCodex, type TurnRequest } from "./host.ts";
import { HarnessHostError } from "./index.ts";
import { grantDigest, grantKey, harnessGrant } from "./grant.ts";
import { CODEX_HARNESS, type HarnessName, poolLoginKey } from "./names.ts";
import { type RemoteHost, remoteHost } from "./remote-host.ts";

/** How often a harness the front cannot bind yet is asked to be bound again. */
const BIND_RETRY = "2 seconds";
/** What a turn says it waits on while its conversation's harness is being bound. */
export const HARNESS_BINDING = "its harness, whose pod is being readied";
/** How long a Codex turn's token for alasio's relay of its login is good for: minutes, so one taken from a pod is of little use. */
const CODEX_LOGIN_TTL_MS = 10 * 60_000;
/** How often a running Codex turn's token is renewed, by default: well within its time. */
const CODEX_LOGIN_RENEW_MS = 3 * 60_000;
/** What a Codex turn says it waits on while its environment's relay of its Codex login starts, as one at none does once a Codex harness is bound. */
export const CODEX_LOGIN_RELAY = "the relay of its Codex login, which is starting";
/** How long a Codex turn waits for the relay of its Codex login to answer before it starts anyway: past a pod's start, as KEDA scales the relay up once a Codex harness is bound. */
const CODEX_RELAY_WAIT_MS = 3 * 60_000;
/** How long one ask of the relay waits for its answer. */
const CODEX_RELAY_ASK_MS = 2_000;
/** How often the relay is asked again while it does not answer. */
const CODEX_RELAY_RETRY = "1 second";

/** What a Telegram conversation's id begins with, its chat's id after it (../persistence/conversation-repository.ts). */
const TELEGRAM_CONVERSATION = "telegram:";

/** How many of a conversation's latest idle gaps each of its turns' hints tells the gateway, binned: its recent habits, not its whole history. */
const GAPS_TOLD = 500;

/** How often a call of one binding is made again of the binding the conversation's harness was bound to anew instead, at most: its pod gone once, and once more as it was. */
const MOVED_RETRIES = 2;

/** What the front says as it refuses a bind: why, and whether it holds the key, bound again only as its caller asks. */
const BindRefusal = Schema.Struct({ error: Schema.String, reason: Schema.optional(Schema.String), held: Schema.optional(Schema.Boolean) });

/** What the front answers a bind with: the binding, its Lease's uid, and the namespace that is in. */
const Bound = Schema.Struct({ binding: Schema.String, namespace: Schema.String });

/** The front cannot bind the conversation's harness yet, saying why. */
class BindNotYet extends Schema.TaggedError<BindNotYet>()("BindNotYet", { reason: Schema.String }) {}

/**
 * The front alasio reaches its pools' hosts through: its address, and alasio's environment's
 * name and its own key of the gateway's caller key; where its Codex login is relayed to its
 * pools' pods (../codex/login-relay.ts), its Codex home, whose login it keeps fresh and whose
 * configuration a folder conversation's Codex is given, and how often a running Codex turn's
 * token is renewed (CODEX_LOGIN_RENEW_MS unless a test says).
 */
export interface PooledHostOptions {
  readonly url: string;
  readonly environment: string;
  readonly callerKey: Buffer;
  readonly codexLogin: { readonly url: string; readonly home: string; readonly renewMs?: number };
  /** Tells the lake's loader of what a pod committed, as each turn of its ends, the pod telling it nothing itself; nothing where none is given. */
  readonly written?: (() => void) | undefined;
  /** Whether a session conversation's session is bound as its harness is reserved (sessionBound), rather than once its turn starts: not unless given. */
  readonly bindSessionAhead?: boolean | undefined;
  /** Whether each Telegram chat's turn tells the gateway which session it ran in, for its promotes (hinted): not unless given. */
  readonly hintSessions?: boolean | undefined;
  /** Whether its hints carry its conversation's idle gaps, for the gateway's tier policy's decision log, where sessions are frozen (hinted): not unless given. */
  readonly hintGaps?: boolean | undefined;
}

/** The bind of the session `volumeId` begun, a fiber of the scope's: whether it was bound, what failed of it logged, as a turn it runs beside may have started. */
const boundBeside = (sandboxes: SessionSandboxes["Service"], volumeId: string): Effect.Effect<Fiber.Fiber<boolean>, never, Scope.Scope> =>
  Effect.forkScoped(sandboxes.bindSession(volumeId).pipe(
    Effect.as(true),
    Effect.catch((error) => Effect.as(Effect.logWarning(`session ${volumeId} could not be bound beside its turn: ${error.message}`), false)),
  ));

/** The host of each conversation, bound in its harness's pool, as the module says. */
export const pooledHarnessHost = ({ url, environment, callerKey, codexLogin, written = () => {}, bindSessionAhead = false, hintSessions = false, hintGaps = false }: PooledHostOptions): Layer.Layer<HarnessHost, never, Store | CodexLoginFreshness> =>
  Layer.effect(
    HarnessHost,
    Effect.gen(function*() {
      const store = yield* Store;
      const { fresh: loginFresh } = yield* CodexLoginFreshness;
      const sandboxes = Option.getOrNull(yield* Effect.serviceOption(SessionSandboxes));
      const hostBayma = Option.getOrNull(yield* Effect.serviceOption(HostBayma));
      const busyPods = Option.getOrNull(yield* Effect.serviceOption(BusyPods));

      /** A caller's token of the conversation's harness's key, placed by `harness` and `workingDirectory`'s kind, good for TOKEN_TTL_MS from now. */
      const tokenOf = (conversationId: string, harness: HarnessName, workingDirectory: string) =>
        Effect.map(Clock.currentTimeMillis, (now) =>
          mintToken(callerKey, {
            key: harnessKey(conversationId),
            expires: now + TOKEN_TTL_MS,
            options: { environment, harness, workspace: parseWorkspace(workingDirectory)?.kind === "sessionfs" ? "session" : "folder" },
          }));
      /** The binding of each conversation's harness its reservation bound ahead, while it is reserved: what its turn's bayma is held to. */
      const reserved = new Map<string, HeldTo>();
      /** The bind of each reserved conversation's session its reservation began, beside its harness's (sessionBound). */
      const sessionBinds = new Map<string, Fiber.Fiber<boolean>>();
      /** The bind of each reserved conversation's folder instance its reservation began, beside its harness's (folderBound), which its turn's bayma waits for. */
      const folderBinds = new Map<string, Fiber.Fiber<Result.Result<void, GatewayError | FolderBindFailed>>>();
      /** A conversation bound nowhere: nothing runs in it, since ever, and a hold of the store's keeps it as it would anywhere. */
      const unbound = (conversationId: string) =>
        Effect.map(store.isConversationHeld(conversationId), (held) => ({ busy: held, running: false, cliInitiated: false, held, idleSince: 0 }));
      /** The conversation's host, its calls bearing `token`, and, where the caller bound one, for that binding alone, giving its grant. */
      const hostBy = (token: Effect.Effect<string, HarnessHostError>, bound?: { readonly binding: string; readonly grant: string }) => remoteHost({ url, token, unbound, bound });
      const grantsKey = grantKey(callerKey);
      /** The grant of the binding `held` of the conversation's harness, kept as the conversation's, as the module says. */
      const grantOf = (conversationId: string, held: HeldTo): string => harnessGrant(grantsKey, conversationId, held.binding);
      const granted = (conversationId: string, held: HeldTo): Effect.Effect<string, HarnessHostError> => {
        const grant = grantOf(conversationId, held);
        return Effect.as(store.issueHarnessGrant(conversationId, held.binding, grantDigest(grant)), grant).pipe(
          Effect.mapError((error) => new HarnessHostError({ reason: `its harness's grant could not be kept: ${error.message}` })),
        );
      };
      /**
       * `call`, of the binding `first` of the conversation's harness alone, its grant kept as the
       * conversation's first; made again of the binding the front says it is bound to instead,
       * where it was bound anew meanwhile, as a pod gone is, that one's grant kept and given in
       * its place, MOVED_RETRIES times at most, so no pod is ever given another binding's grant:
       * what it answered, and the binding it answered of.
       */
      const onBinding = <A, E, R>(
        conversationId: string,
        first: HeldTo,
        call: (held: HeldTo, bound: { readonly binding: string; readonly grant: string }) => Effect.Effect<A, E | HarnessHostError, R>,
      ): Effect.Effect<readonly [A, HeldTo], E | HarnessHostError, R> =>
        Effect.gen(function*() {
          let held = first;
          for (let moves = 0; ; moves += 1) {
            const grant = yield* granted(conversationId, held);
            const answered = yield* Effect.result(call(held, { binding: held.binding, grant }));
            if (Result.isSuccess(answered)) return [answered.success, held] as const;
            const moved = answered.failure instanceof HarnessHostError ? answered.failure.moved : undefined;
            if (!moved || moves >= MOVED_RETRIES) return yield* Effect.fail(answered.failure);
            yield* Effect.logInfo(`${conversationId}'s harness was bound anew, from ${held.binding} to ${moved.binding}: its call is made again of that one`);
            held = { ...held, ...moved };
          }
        });
      /**
       * `call` of the conversation's host, as its mount places it now, given its token's making
       * and its workspace; or, where it has no harness in a workspace, so that nothing is bound
       * for it, what `none` says.
       */
      const onHost = <A, E, R>(conversationId: string, call: (host: RemoteHost, token: Effect.Effect<string>, workingDirectory: string, harness: HarnessName) => Effect.Effect<A, E, R>, none: Effect.Effect<A, E, R>) =>
        Effect.flatMap(store.getMount(conversationId), ({ harness, workingDirectory }) => {
          if (!harness || !workingDirectory) return none;
          const token = tokenOf(conversationId, harness, workingDirectory);
          return call(hostBy(token), token, workingDirectory, harness);
        });

      /** What a long bind of the turn `start`'s waits on, said in its status message, as a harness says what its turn waits on (TurnPersistence.setWaiting). */
      const waitingOf = (start: TurnRequest) => (what: string | null) =>
        store.turnPersistence(start.conversationId, start.epoch).setWaiting(what).pipe(
          Effect.catch((error) => Effect.logWarning(`could not say thread=${start.conversationId} waits on ${what ?? "nothing"}: ${error.message}`)),
        );

      /**
       * The conversation's harness bound ahead (POST /bind) with the caller's token `token` makes,
       * asked again every BIND_RETRY while the front cannot bind it yet (503), as its pool has no
       * pod serving for it in time, until BIND_WAIT_MS, what it waits on told `waiting` meanwhile,
       * and nothing once bound: its binding, which its turns' bayma is held to; one the front
       * holds, its binds having failed one after another, is not asked again, as it is bound again
       * only as its caller asks.
       */
      const boundAhead = (conversationId: string, token: Effect.Effect<string>, waiting: (what: string | null) => Effect.Effect<void>): Effect.Effect<HeldTo, HarnessHostError> => {
        let waited = false;
        const once = Effect.flatMap(token, (bearer) =>
          Effect.tryPromise({
            try: async (signal) => {
              const answer = await fetch(`${url}/bind`, { method: "POST", headers: { authorization: `Bearer ${bearer}` }, signal });
              return { status: answer.status, said: await answer.text() };
            },
            catch: (cause) => new HarnessHostError({ reason: cause instanceof Error ? cause.message : String(cause) }),
          })).pipe(
            Effect.flatMap(({ status, said }): Effect.Effect<HeldTo, HarnessHostError | BindNotYet> => {
              if (status === 200) {
                return Schema.decodeUnknownEffect(Schema.fromJsonString(Bound))(said).pipe(
                  Effect.map(({ binding, namespace }) => ({ key: harnessKey(conversationId), binding, namespace })),
                  Effect.mapError((error) => new HarnessHostError({ reason: `the sandbox gateway's bind answered no binding: ${error.message}` })),
                );
              }
              const refusal = Option.getOrNull(Schema.decodeUnknownOption(Schema.fromJsonString(BindRefusal))(said));
              const why = `the sandbox gateway answered ${status}: ${refusal ? `${refusal.error}${refusal.reason ? ` (${refusal.reason})` : ""}` : said}`;
              if (status === 503 && refusal?.held !== true) {
                return Effect.andThen(waited ? Effect.void : Effect.andThen(Effect.sync(() => void (waited = true)), waiting(HARNESS_BINDING)), Effect.fail(new BindNotYet({ reason: why })));
              }
              return Effect.fail(new HarnessHostError({ reason: why }));
            }),
          );
        return once.pipe(
          Effect.retry({ while: (error) => error._tag === "BindNotYet", schedule: Schedule.max([Schedule.spaced(BIND_RETRY), Schedule.during(BIND_WAIT_MS)]) }),
          Effect.catchTag("BindNotYet", (error) => Effect.fail(new HarnessHostError({ reason: error.reason }))),
          Effect.ensuring(Effect.suspend(() => (waited ? waiting(null) : Effect.void))),
        );
      };

      /**
       * `call` of the conversation's host as `of` places it, its harness bound ahead first and the
       * call for that binding alone, giving its grant (onBinding): what it answered.
       */
      const onBound = <A, E>(of: ConversationHarness, call: (host: RemoteHost) => Effect.Effect<A, E | HarnessHostError>): Effect.Effect<A, E | HarnessHostError> =>
        Effect.gen(function*() {
          const token = tokenOf(of.conversationId, of.harness, of.workingDirectory);
          const held = yield* boundAhead(of.conversationId, token, () => Effect.void);
          const [answered] = yield* onBinding(of.conversationId, held, (_held, bound) => call(hostBy(token, bound)));
          return answered;
        });

      /**
       * The bind of the session of `workingDirectory`, where it is a session's, begun as a
       * reservation begins its harness's bind, as a turn needs both: so that the session's restore
       * and the harness's pool's pod overlap, not one after the other. A fiber of the
       * reservation's scope (boundBeside). None where the workspace is no session's, or sessions are
       * not bound ahead.
       */
      const sessionBound = (workingDirectory: string) => {
        const workspace = parseWorkspace(workingDirectory);
        return !bindSessionAhead || !sandboxes || workspace?.kind !== "sessionfs" ? Effect.succeed(null) : boundBeside(sandboxes, workspace.volumeId);
      };

      /**
       * The bind of the folder instance of `conversationId` under `harness`, where `workingDirectory` is a folder and the
       * deployment has folder instances, begun as a reservation begins its harness's bind, as a turn needs both: so its pod's
       * start, after a release, overlaps the harness's bind, not one after the other. A fiber of the reservation's scope, which
       * its turn's bayma waits for (FolderBaymaScope ahead); what fails of it is its turn's to say. None otherwise.
       */
      const folderBound = (conversationId: string, harness: HarnessName, workingDirectory: string) =>
        !hostBayma || parseWorkspace(workingDirectory)?.kind !== "folder"
          ? Effect.succeed(null)
          : Effect.forkScoped(Effect.result(hostBayma.bindAhead({ harness, threadKey: conversationId })));

      /**
       * Tells the gateway, in the background, which session, or folder instance, the turn `start` runs in, where it is a Telegram
       * chat's turn, so the gateway promotes it as the chat's next message comes (../gateway/promotes.ts): only a
       * Telegram conversation has a chat the webhook intake names; and, where sessions are frozen (`hintGaps`), its
       * conversation's latest GAPS_TOLD idle gaps, binned, which its tier policy logs with its decisions (../gateway/tiers.ts),
       * kept for the decision log, from which a learned policy may later be fitted; no hold depends on them. Where none are, no
       * gap is read nor told, as nothing logs them. What fails of it is logged: a promote is a head start alone.
       */
      const hinted = (start: TurnRequest): Effect.Effect<void> => {
        const workspace = parseWorkspace(start.workingDirectory);
        if (!hintSessions || !start.conversationId.startsWith(TELEGRAM_CONVERSATION)) return Effect.void;
        // A folder instance's turn, where the deployment has folder instances: its key alone, with no gaps, as no folder instance is
        // frozen, nor its idle gaps logged.
        if (workspace?.kind === "folder") {
          if (!hostBayma) return Effect.void;
          return Effect.asVoid(Effect.forkDetach(hostBayma.hint({ harness: start.harness, threadKey: start.conversationId }, start.chatId).pipe(
            Effect.catch((error) => Effect.logWarning(`could not tell the gateway thread=${start.conversationId}'s turn ran in its folder instance: ${error.message}`)),
          )));
        }
        if (!sandboxes || workspace?.kind !== "sessionfs") return Effect.void;
        const gaps = hintGaps ? Effect.map(store.conversationGaps(start.conversationId, GAPS_TOLD), gapCounts) : Effect.succeed(null);
        const told = Effect.flatMap(gaps, (counts) => sandboxes.hint(workspace.volumeId, start.chatId, counts));
        return Effect.asVoid(Effect.forkDetach(told.pipe(
          Effect.catch((error) => Effect.logWarning(`could not tell the gateway thread=${start.conversationId}'s turn ran in ${workspace.volumeId}: ${error.message}`)),
        )));
      };

      /** The bayma of the turn `start`'s workspace, brought up for it, its bearer held to the binding `held` of the conversation's harness, as the module says. */
      const baymaOf = (start: TurnRequest, held: HeldTo): Effect.Effect<TurnBayma, never, Scope.Scope> =>
        Effect.gen(function*() {
          const workspace = parseWorkspace(start.workingDirectory);
          if (workspace?.kind === "sessionfs") {
            if (!sandboxes) return { endpoint: null, notice: "This deployment offers no session filesystems, so this turn runs without bayma's tools." };
            // Its bind, begun by its reservation or now, not waited for: only one that has failed already is made again first, as its turn may say why.
            const binding = sessionBinds.get(start.conversationId) ?? (yield* boundBeside(sandboxes, workspace.volumeId));
            const ended = binding.pollUnsafe();
            const failed = ended !== undefined && Exit.isSuccess(ended) && !ended.value;
            return yield* Effect.andThen(failed ? sandboxes.bindSession(workspace.volumeId) : Effect.void, sandboxes.reachSession(workspace.volumeId, held)).pipe(
              Effect.map(({ bayma }): TurnBayma => ({ endpoint: bayma, notice: null })),
              Effect.catch((error) => Effect.succeed<TurnBayma>({ endpoint: null, notice: `Session ${workspace.volumeId}: its bayma did not start (${error.message}). This turn runs without bayma's tools.` })),
            );
          }
          if (!hostBayma) return { endpoint: null, notice: "This deployment offers no folder workspaces' bayma, so this turn runs without bayma's REPL tools." };
          const ahead = folderBinds.get(start.conversationId);
          const outcome = yield* hostBayma.ensure({ harness: start.harness, threadKey: start.conversationId, workingDirectory: start.workingDirectory, chatId: start.chatId, waiting: waitingOf(start), held, ...(ahead ? { ahead } : {}) });
          return outcome.server ? { endpoint: { url: outcome.server.url, headers: outcome.server.headers }, notice: null } : { endpoint: null, notice: outcome.notice };
        });

      const loginKey = poolLoginKey(callerKey);
      /**
       * Waits until the relay of the Codex login answers, as any answer says it serves, refused as
       * an ask bearing no token is, for CODEX_RELAY_WAIT_MS at most, the turn's status saying what
       * it waits on meanwhile; past that, the turn starts anyway, and its Codex says what it found.
       */
      const relayAnswers = (waiting: (what: string | null) => Effect.Effect<void>): Effect.Effect<void> => {
        const ask = Effect.tryPromise(() => fetch(`${codexLogin.url}/models`, { signal: AbortSignal.timeout(CODEX_RELAY_ASK_MS) })).pipe(Effect.flatMap((answer) => Effect.promise(() => answer.body?.cancel() ?? Promise.resolve())));
        return Effect.gen(function*() {
          if (Result.isSuccess(yield* Effect.result(ask))) return;
          yield* waiting(CODEX_LOGIN_RELAY);
          const answered = yield* ask.pipe(Effect.retry(Schedule.spaced(CODEX_RELAY_RETRY)), Effect.timeoutOption(CODEX_RELAY_WAIT_MS), Effect.orElseSucceed(() => Option.none()), Effect.ensuring(waiting(null)));
          if (Option.isNone(answered)) yield* Effect.logWarning(`the relay of the Codex login at ${codexLogin.url} did not answer in ${CODEX_RELAY_WAIT_MS / 1000} s: the turn starts anyway`);
        });
      };
      /** A token of the conversation's Codex turn for alasio's relay of its login, good for CODEX_LOGIN_TTL_MS, the login kept fresh first; none where it is refused. */
      const loginOf = (conversationId: string): Effect.Effect<TurnCodex["login"], CodexLoginRefused> =>
        Effect.andThen(loginFresh, Effect.map(Clock.currentTimeMillis, (now) => ({ url: codexLogin.url, token: mintToken(loginKey, { key: harnessKey(conversationId), expires: now + CODEX_LOGIN_TTL_MS }) })));
      /** What a Codex turn of `start`'s is given of its login, a token of the turn's for alasio's relay, and, a folder conversation's, the operator's Codex configuration; none for another harness's. */
      const codexOf = (start: TurnRequest): Effect.Effect<TurnCodex | null, CodexLoginRefused> =>
        Effect.gen(function*() {
          if (start.harness !== CODEX_HARNESS) return null;
          // Its login first, as one refused fails the turn at once, whether the relay answers or not.
          const login = yield* loginOf(start.conversationId);
          yield* relayAnswers(waitingOf(start));
          const home = parseWorkspace(start.workingDirectory)?.kind === "sessionfs" ? null : yield* codexConfiguration(codexLogin.home);
          return { login, home };
        });
      /** The token of the Codex turn `start`'s renewed on `host` every renewMs, for as long as it runs, as the module says. */
      const renewing = (host: RemoteHost, start: TurnRequest): Effect.Effect<void> =>
        Effect.flatMap(loginOf(start.conversationId), (login) => host.renewCodexLogin(start.conversationId, login)).pipe(
          Effect.catch((error) => Effect.logWarning(`thread=${start.conversationId}'s Codex login could not be renewed: ${error.message}`)),
          Effect.delay(codexLogin.renewMs ?? CODEX_LOGIN_RENEW_MS),
          Effect.forever,
        );

      return HarnessHost.of({
        // The binding it bound ahead kept for as long as it is reserved, which its turn's bayma is
        // held to: by a reservation the host made alone, and let go of by that one alone, so a
        // reservation refused, as another holds the conversation, leaves the other's as it is.
        reserve: (conversationId, waiting = () => Effect.void) =>
          onHost(conversationId, (_host, token, workingDirectory, harness) =>
            Effect.gen(function*() {
              const binding = yield* sessionBound(workingDirectory);
              const folder = yield* folderBound(conversationId, harness, workingDirectory);
              const [made, held] = yield* onBinding(conversationId, yield* boundAhead(conversationId, token, waiting), (_held, bound) => hostBy(token, bound).reserve(conversationId));
              if (made) {
                yield* Effect.acquireRelease(
                  Effect.sync(() => {
                    reserved.set(conversationId, held);
                    if (binding) sessionBinds.set(conversationId, binding);
                    if (folder) folderBinds.set(conversationId, folder);
                  }),
                  () =>
                    Effect.sync(() => {
                      if (reserved.get(conversationId) === held) reserved.delete(conversationId);
                      if (binding && sessionBinds.get(conversationId) === binding) sessionBinds.delete(conversationId);
                      if (folder && folderBinds.get(conversationId) === folder) folderBinds.delete(conversationId);
                    }),
                );
              }
              return made;
            }), Effect.succeed(false)),
        startTurn: (start) =>
          Effect.gen(function*() {
            if (busyPods) yield* busyPods.hold;
            const reservedTo = reserved.get(start.conversationId);
            if (!reservedTo) return yield* new HarnessHostError({ reason: `a turn of ${start.conversationId} was started with its harness reserved for none` });
            const codex = yield* codexOf(start);
            const token = tokenOf(start.conversationId, start.harness, start.workingDirectory);
            // Of the binding reserved, or the one its harness is bound to anew, its pod gone: the turn's row saying it runs on that one, which
            // a loss of another binding, heard late, leaves be (Store.stageLostRecovery), its bayma held to it, and its grant given.
            const [result] = yield* onBinding(start.conversationId, reservedTo, (held, bound) =>
              Effect.gen(function*() {
                yield* store.setTurnBinding(start.conversationId, start.epoch, held.binding);
                yield* hinted(start);
                const bayma = yield* baymaOf(start, held);
                const host = hostBy(token, bound);
                if (codex) yield* Effect.forkScoped(renewing(host, start));
                return yield* host.startTurn({ ...start, bayma, codex });
              }).pipe(Effect.scoped)).pipe(
                // What the turn committed, the lake's to load once it ends, however it ends.
                Effect.ensuring(Effect.sync(written)),
              );
            return result;
          }).pipe(Effect.scoped),
        // Of the binding the conversation's harness has now, binding none: a turn of one let go of, its pod gone, is known nowhere.
        attach: (turn) => onHost(turn.conversationId, (host) => host.attach(turn), Effect.succeed({ _tag: "Unknown" } as const)),
        steer: (conversationId, prompt, fileIds) => onHost(conversationId, (host) => host.steer(conversationId, prompt, fileIds), Effect.succeedNone),
        interrupt: (conversationId, reason) =>
          onHost(conversationId, (host) => host.interrupt(conversationId, reason), Effect.succeed(false)).pipe(
            Effect.catchTag("StoreError", (error) => Effect.fail(new HarnessHostError({ reason: error.message }))),
          ),
        status: (conversationId) => onHost(conversationId, (host) => host.status(conversationId), unbound(conversationId)),
        backgroundWork: (conversationId) => onHost(conversationId, (host) => host.backgroundWork(conversationId), Effect.succeed(false)),
        drain: (conversationId) => onHost(conversationId, (host) => host.drain(conversationId), Effect.succeed(true)),
        renewCodexLogin: (conversationId, login) =>
          onHost(conversationId, (host) => host.renewCodexLogin(conversationId, login), Effect.void).pipe(
            Effect.catchTag("StoreError", (error) => Effect.fail(new HarnessHostError({ reason: error.message }))),
          ),
        // Bound ahead first, as a reservation is, so the pod is given its grant, as what its harness makes of a fresh session it may keep at once.
        startFreshSession: (params) => onBound(params, (host) => host.startFreshSession(params)),
        // Of the conversation's pod, bound for it, as only its harness holds its sessions' app-server state.
        forkSession: (params) => onBound(params, (host) => host.forkSession(params)),
        goals: (of) => ({
          read: (params) => onBound(of, (host) => host.goals(of).read(params)),
          set: (params) => onBound(of, (host) => host.goals(of).set(params)),
          clear: (params) => onBound(of, (host) => host.goals(of).clear(params)),
          waitForTurnId: (threadId, timeoutMs) => onBound(of, (host) => host.goals(of).waitForTurnId(threadId, timeoutMs)),
        }),
      });
    }),
  );
