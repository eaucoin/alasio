/**
 * The sandbox gateway's promotes: a chat's session restored ahead of its turn, as the chat's
 * message reaches the webhook intake, so the restore overlaps what the turn waits on first, its
 * model's first answer and its harness's bind, rather than coming after them.
 *
 * - The hints. As a turn binds its conversation's session, alasio tells the gateway which
 *   session the chat's turn ran in (`PUT /hints/<environment>/<chat>`, with a caller's token of
 *   the session's key, which names its internet too: 204), and, in its body, where it says any, as
 *   it does where idle sessions are frozen, its conversation's idle gaps, counted in bins (`{ gaps }`, ./gaps.ts), which the tier policy
 *   logs with its decisions (./tiers.ts), kept for the decision log, from which a learned policy
 *   may later be fitted; no hold depends on them: how long each gap between its turns was, binned,
 *   and nothing else of them; 400 for another body. The gateway keeps one per chat, the
 *   last told, HINTS_KEPT at most, the least recently told let go first: in memory alone, holding
 *   no message's content, and forgotten as the gateway starts again, after which each chat's next
 *   turn tells it again. A promote is a head start alone, so one missed costs no more than a turn
 *   without it does.
 * - The promote. The webhook intake asks `POST /promote` `{ environment, chat }` of a chat's
 *   message it wrote to the log, with its own token (./names.ts promoteToken), answered 202 at
 *   once, whatever comes of it (401 for another token, 400 for another body). The gateway binds
 *   the session the chat's hint names itself, as no caller does, with no harness's binding: its
 *   restore from the snapshot it was released into, on a node with room for it (below); the
 *   binding is the session's as any is, under its Lease. So the turn's own bind, as it comes,
 *   finds it bound, or, while the restore runs, waits for it under its Lease, as a bind of a key
 *   another binder has under way does (../binder/binder.ts), and restores nothing again. A
 *   session with no snapshot to restore is bound by none, as a free pod's attach gains its turn
 *   little; one bound and frozen (./sessions.ts) is thawed, as a bind of it thaws it, then stamped
 *   active and held for its turn as a restored one is, so the sweep does not freeze it again
 *   before its turn comes; one bound already otherwise, or being bound by another, as a turn's bind
 *   may be, or being released, is left as it is: a release holds its Lease marked releasing
 *   (markReleasing) until its save is through, so no promote restores a session while it is being
 *   saved, and one that reaches the Lease after a release began waits for it. A promote whose bind
 *   found the session bound by another after all, its own make never run, holds nothing.
 * - The hold. A promoted session is held for its turn for PROMOTE_HOLD_MS, none frozen meanwhile
 *   (./sessions.ts holdTurn), then, where no bind claimed it, released again, as an idle one is
 *   (./sessions.ts releaseUnclaimed): saved where it changed, then ended. A bind claims it before
 *   it is through, by an update of its Lease, conditioned on its version, that moves the stamp of
 *   the promote's own bind (../binder/binder.ts Bound heldAt), as the promote marked the Lease
 *   held (../binder/bindings.ts PROMOTED_ANNOTATION), whenever the front's own stamp is written:
 *   the release is of the Lease with no other stamp, read as it is marked releasing, by its version; and
 *   never of a session whose bayma runs an exec or has one asked, as a turn's requests are
 *   stamped no oftener than the front's throttle.
 * - The limits, each refusing a promote outright, nothing bound: one promote at a time of a
 *   session (PROMOTES_PER_SESSION); PROMOTE_RESTORES_AT_ONCE restores of promotes at once; none
 *   while a bind this replica runs of a pool of its environment's sessions waits for a pod; none on
 *   a node under memory pressure, or within PROMOTE_MEMORY_MARGIN_BYTES of it, nor on one without the room its
 *   pod requests, the pods of the other promotes' restores under way, and a sandbox's request to
 *   spare beside; and its restore releases no frozen session for its room (./sessions.ts place),
 *   nor does its pod while it waits for one (./sessions.ts promoting). Its pod is of a class one
 *   below a turn's (cli/src/manifests/priorities.ts), so where both wait for room a turn's is placed
 *   first. So a promote takes room to spare as this replica sees it: another replica's waiting
 *   binds, and harness pods waiting for room, are not counted, and a turn's pod may still wait
 *   behind a promote's restore that took the last room before it came.
 *
 * - A folder chat's (./folders.ts). As a turn of main's chat runs in a folder instance, alasio
 *   tells the gateway so too (`PUT /hints/<environment>/<chat>`, with a caller's token of the
 *   instance's key), which the gateway keeps beside the sessions' hints, and records where its
 *   restarts do not forget it (./folder-hints.ts): a chat with no hint in memory, as after the
 *   gateway started again, is promoted by what was recorded, so no folder chat's message finds
 *   none. A session's hint of a chat forgets its folder instances. The promote of a folder
 *   instance bound already stamps it active, so its idle release does not come between the message
 *   and its turn (`kept`, counted, said nowhere, as every message of a chat in a folder counts
 *   one); of one released, binds it as its turn would, with no harness's binding, by the same
 *   limits, its pod of its template's class, and holds it for its turn as a restored session is,
 *   releasing it again where none claims it; of one being released, or whose binds failed one
 *   after another, so its caller alone binds it again, is refused. A promote never freezes, nor
 *   thaws, a folder instance, which is never frozen.
 *
 * Each promote is counted by how it came out (PROMOTES), of a session or a folder instance
 * (`alasio.gateway.promote.kind`): `bound`, its session claimed by a bind
 * within its hold; `wasted`, released unclaimed; `no-hint`; `refused-<why>`, refused by a limit
 * or as its session is bound already, or being bound or released (`session`, `restores`,
 * `pressure`, `room`, `waiting`, `bound`, `releasing`), or as its folder instance's binds failed
 * one after another (`held`); `unrestorable`, its session having no snapshot to restore;
 * `thawed`, its session frozen and thawed for it; `kept`, its folder instance bound already and
 * stamped active; `failed`, its bind or thaw failing; and `gone`,
 * its binding released by another before its hold ended.
 */
import { timingSafeEqual } from "node:crypto";

import type { V1Node } from "@kubernetes/client-node";
import { Cause, Clock, Effect, Schema, type Scope } from "effect";

import { BIND_POLL_MS, type Binder, BindStepFailed, type MakePod } from "../binder/binder.ts";
import { activeAt, BINDING_TIMEOUT_MS, type BindingLease, frozen, markPromoted, readLease, RELEASED_ANNOTATION, RELEASING_ANNOTATION, stale, touchLease } from "../binder/bindings.ts";
import type { Pool } from "../binder/names.ts";
import type { Answer, Operation } from "../binder/server.ts";
import type { TokenClaims } from "../binder/tokens.ts";
import { KubeClient } from "../kube/client.ts";
import { underMemoryPressure } from "../node-agent/names.ts";
import type { NodeAgents } from "../sandbox/node-agents.ts";
import { sessionKey, volumeIdOfKey } from "../sandbox/names.ts";
import { meter } from "../telemetry/index.ts";
import { withLogScope } from "../shared/log.ts";
import type { Environments } from "./environments.ts";
import type { FolderHints } from "./folder-hints.ts";
import type { Folders } from "./folders.ts";
import { GAP_BIN_COUNT, isGapCounts } from "./gaps.ts";
import { chatConversation, folderOfKey } from "./names.ts";
import { OTHER_PODS_REQUEST_BYTES, requestRoomOn } from "./node-memory.ts";
import type { NetMode, Sessions } from "./sessions.ts";
import type { TierInputs } from "./tiers.ts";

/** The count of promotes, by how each came out, as the module says. */
export const PROMOTES = "alasio.gateway.promotes";
const promotes = meter.createCounter(PROMOTES, {
  description: "Promotes of chats' sessions and folder instances ahead of their turns, by how each came out: bound, wasted, no-hint, refused-<why> (session, restores, pressure, room, waiting, bound, releasing, held), unrestorable, thawed, kept, failed or gone",
});

/** How many chats' hints the gateway keeps at most: far more chats than a node's sessions, each a few dozen bytes. */
export const HINTS_KEPT = 10_000;

/**
 * How long a promoted session is held for its turn's bind before it is released again: past the
 * long tail of a model's first answer and of a harness pool's cold bind, which the turn's bind of
 * its session comes after.
 */
export const PROMOTE_HOLD_MS = 120_000;

/**
 * How long a promote waits for a release of its session that is through, what comes after its save under way (its pod's end,
 * its agent's detach, then its Lease let go), before it restores it, as a turn's own bind would wait for it: one past it is
 * refused, as one whose save runs is at once.
 */
export const PROMOTE_RELEASE_WAIT_MS = 10_000;

/** How many promotes of one session run at once: one, a promote's restore and hold its own until it comes out. */
export const PROMOTES_PER_SESSION = 1;

/**
 * How many promotes' restores run at once, of every node's together: a restore reads its
 * snapshot's pages at the node's disk and network, which a turn's own binds need too. Counted
 * over the gateway's nodes as one, as a promote's node is chosen within its restore, so each node
 * runs no more than these.
 */
export const PROMOTE_RESTORES_AT_ONCE = 2;

/**
 * How far above the threshold its kubelet evicts below a node's available memory stays for a promote to restore there: a
 * sandbox's own request. A promote is speculative, a session restored that no turn may claim, so it stops short of eviction,
 * not at it: a node within this margin of its threshold is under pressure for a promote (../node-agent/names.ts
 * underMemoryPressure), as its MemoryPressure condition, or its available memory as its agent reads it (GET /memory,
 * MemAvailable), says.
 */
export const PROMOTE_MEMORY_MARGIN_BYTES = 512 * 1024 ** 2;

/** How a promote came out, as PROMOTES counts it: `refused-waiting` where a bind of a pool of its environment's sessions waits for a pod. */
export type PromoteOutcome =
  | "bound"
  | "wasted"
  | "no-hint"
  | `refused-${"session" | "restores" | "pressure" | "room" | "waiting" | "bound" | "releasing" | "held"}`
  | "unrestorable"
  | "thawed"
  | "kept"
  | "failed"
  | "gone";

/** What a promote is of: a session or a folder instance (alasio.gateway.promote.kind). */
type Kind = "session" | "folder";

/** A chat's hint: the session its last turn ran in, by its volume, and that session's internet; or the folder instance it ran in, by its key. */
type Hint = { readonly kind: "session"; readonly volumeId: string; readonly mode: NetMode } | { readonly kind: "folder"; readonly key: string };

/** What the webhook intake asks a promote of. */
const PromoteAsked = Schema.Struct({ environment: Schema.String, chat: Schema.String });

/** A chat's id, as Telegram gives it and the intake passes it on: a number, as text. */
const CHAT = /^-?[0-9]{1,20}$/u;

/** What makePromotes is given, as the module says. */
export interface PromotesOptions {
  readonly environments: Environments;
  readonly sessions: Pick<Sessions, "place" | "releaseUnclaimed" | "promoting" | "holdTurn" | "pools">;
  readonly binder: Binder["Service"];
  readonly agents: NodeAgents;
  /** The webhook intake's token (./names.ts promoteToken). */
  readonly token: string;
  /** The memory a sandbox's pod of each internet requests, as its pool's template says it. */
  readonly requestBytes: (mode: NetMode) => number;
  /** The namespaces whose pods hold a node's room, which the gateway reads (./node-memory.ts): the pool's of each environment's sessions alone unless given. */
  readonly roomNamespaces?: Effect.Effect<readonly string[]> | undefined;
  /** What the pods of a node outside those namespaces request of its memory, as a node's room counts it (./node-memory.ts): OTHER_PODS_REQUEST_BYTES unless given. */
  readonly otherPodsReserveBytes?: number | undefined;
  /** How long a promoted session is held: PROMOTE_HOLD_MS unless a test says. */
  readonly holdMs?: number;
  /** How long a promote waits for a release of its session that is through: PROMOTE_RELEASE_WAIT_MS unless a test says. */
  readonly releaseWaitMs?: number;
  /** What the tier policy reads of each session, which its conversation's gaps and its promotes' outcomes are told (./tiers.ts): none told unless given. */
  readonly inputs?: TierInputs | undefined;
  /** The folder instances, main's alone, promoted as their chats' messages come, and their hints, where there are folder instances; none promoted unless given. */
  readonly folders?: {
    readonly main: string;
    readonly instances: Pick<Folders, "pool" | "place" | "releaseUnclaimed" | "requestBytes">;
    readonly hints: FolderHints;
  } | undefined;
}

/** The gateway's promotes; see makePromotes. */
export interface Promotes {
  /** Answers alasio's hints (`/hints/...`), as the module says. */
  readonly operate: (claims: TokenClaims, operation: Operation) => Effect.Effect<Answer>;
  /** Answers the webhook intake's promote (`POST /promote`) of its Authorization and body, as the module says, the promote running on in the background. */
  readonly promote: (authorization: string | undefined, body: Uint8Array) => Effect.Effect<Answer>;
  /** Promotes the session `chat`'s hint names in `environment`, as the module says: how it came out, once it has. */
  readonly promoted: (environment: string, chat: string) => Effect.Effect<PromoteOutcome>;
}

/** The gateway's promotes, as the module says, what they run in the background running while the scope lasts. */
export const makePromotes = Effect.fnUntraced(function*(
  { environments, sessions, binder, agents, token, requestBytes, holdMs = PROMOTE_HOLD_MS, releaseWaitMs = PROMOTE_RELEASE_WAIT_MS, inputs, roomNamespaces, otherPodsReserveBytes = OTHER_PODS_REQUEST_BYTES, folders }: PromotesOptions,
): Effect.fn.Return<Promotes, never, KubeClient | Scope.Scope> {
  const kube = yield* KubeClient;
  const scope = yield* Effect.scope;
  /** Each chat's hint, by its environment and chat, the least recently told first. */
  const hints = new Map<string, Hint>();
  /** How many promotes of each session run now, by its environment and volume. */
  const promoting = new Map<string, number>();
  /**
   * The chats whose promotes were refused as their session's runs, by its environment and volume, while it runs: each said
   * once in the log per promote, as every message of a chat in its hold is refused so, and counted each time.
   */
  const refusedWhile = new Map<string, Set<string>>();
  /** The folder instances whose promotes were refused as their binds failed one after another, while they are held: each said once in the log. */
  const refusedHeld = new Set<string>();
  /** How many promotes' restores run now. */
  let restoring = 0;
  const roomIn = roomNamespaces ?? Effect.map(environments.current, (current) => current.map(({ namespace }) => namespace));

  const counted = (outcome: PromoteOutcome, kind: Kind = "session"): Effect.Effect<PromoteOutcome> =>
    Effect.sync(() => (promotes.add(1, { "alasio.gateway.promote.outcome": outcome, "alasio.gateway.promote.kind": kind }), outcome));

  /**
   * Whether `node` may take a promote's restore whose pod requests `wanted` bytes: `pressure`, under memory pressure or within
   * PROMOTE_MEMORY_MARGIN_BYTES of it, as its MemoryPressure condition and its agent's MemAvailable say, its kubelet's threshold
   * taken as alasio starts its kubelets with; `full`, what it has for pods less what its pods that have not ended request under what
   * the `restores` promotes' restores under way, this one among them, whose pods may not be made yet, want, and a sandbox's
   * request `spare` beside, so a turn's own bind finds room still; or `room`.
   */
  const roomOn = (node: string, wanted: number, restores: number, spare: number): Effect.Effect<{ readonly room: "room" | "pressure" | "full"; readonly why: string }> =>
    Effect.gen(function*() {
      const conditions = ((yield* kube.read("v1", "Node", "", node)) as V1Node | null)?.status?.conditions ?? [];
      const pressure = conditions.some(({ type, status }) => type === "MemoryPressure" && status === "True");
      const availableBytes = yield* agents.availableMemory(node);
      if (underMemoryPressure({ pressure, availableBytes, evictsBelowBytes: null }, PROMOTE_MEMORY_MARGIN_BYTES)) {
        return { room: "pressure" as const, why: `${node} is under memory pressure, or within its margin of it, ${pressure ? "its kubelet says" : `${availableBytes} bytes available`}` };
      }
      const room = yield* requestRoomOn(kube, node, yield* roomIn, otherPodsReserveBytes);
      const asked = wanted * restores + spare;
      return room !== null && room >= asked
        ? { room: "room" as const, why: `${node} has ${room} bytes of room` }
        : { room: "full" as const, why: `${node} has ${room ?? "no known"} bytes of room, ${asked} asked` };
    }).pipe(
      // A node that cannot be asked is taken as having no room, as nothing says it has.
      Effect.catch((error) => Effect.as(Effect.logWarning(`could not ask whether ${node} has room for a promote: ${error.message}`), { room: "full" as const, why: `${node} could not be asked` })),
    );
  /** `outcome` of the promote of chat `chat` of `environment`, a refusal or a session with nothing to restore, counted, and logged with `why`. */
  const refusedFor = (environment: string, chat: string, outcome: PromoteOutcome, why: string, kind: Kind = "session"): Effect.Effect<PromoteOutcome> =>
    Effect.andThen(Effect.logInfo(`the promote of chat ${chat} of ${environment}: ${outcome}, ${why}`), counted(outcome, kind));

  /** `outcome` of the promote of `key` of `pool` counted, and told the tier policy, which charges its session's release a wasted promote as often as its promotes are wasted. */
  const charged = (pool: Pool, key: string, outcome: "bound" | "wasted"): Effect.Effect<PromoteOutcome> =>
    Effect.andThen(Effect.sync(() => inputs?.promoted(pool.namespace, volumeIdOfKey(key) ?? "", outcome === "wasted")), counted(outcome));

  /**
   * Holds the binding of `key` of `pool` to `pod` for its turn's bind, for holdMs, then, where no bind claimed it, its Lease
   * stamped active by none since the promote's own bind stamped it at `heldAt`, releases it, never where a turn's exec runs
   * in it (./sessions.ts releaseUnclaimed).
   */
  const hold = (pool: Pool, key: string, pod: string, heldAt: number): Effect.Effect<PromoteOutcome> =>
    Effect.gen(function*() {
      yield* Effect.sleep(holdMs);
      const lease = yield* readLease(pool, key);
      if (lease?.spec?.holderIdentity !== pod || lease.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined) return yield* counted("gone");
      if (activeAt(lease) !== heldAt) return yield* charged(pool, key, "bound");
      const done = yield* sessions.releaseUnclaimed(pool, key, pod, heldAt);
      if (done === "kept") return yield* charged(pool, key, "bound");
      if (done === "unbound" || done === "busy") return yield* counted("gone");
      yield* Effect.logInfo(`released ${key}, promoted ${holdMs / 1000} s ago, which no bind claimed`);
      return yield* charged(pool, key, "wasted");
    }).pipe(
      Effect.provideService(KubeClient, kube),
      Effect.catch((error) => Effect.andThen(Effect.logWarning(`releasing ${key}, promoted and claimed by no bind, failed: ${error.message}`), charged(pool, key, "wasted"))),
    );

  /**
   * Holds the binding of the folder instance `key` to `pod` for its turn's bind, for holdMs, then, where no bind claimed it, its
   * Lease stamped active by none since the promote's own bind stamped it at `heldAt`, releases it, never where a turn's exec runs
   * in it (./folders.ts releaseUnclaimed).
   */
  const holdFolder = (of: NonNullable<typeof folders>, key: string, pod: string, heldAt: number): Effect.Effect<PromoteOutcome> =>
    Effect.gen(function*() {
      const { pool } = of.instances;
      yield* Effect.sleep(holdMs);
      const lease = yield* readLease(pool, key);
      if (lease?.spec?.holderIdentity !== pod || lease.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined) return yield* counted("gone", "folder");
      if (activeAt(lease) !== heldAt) return yield* counted("bound", "folder");
      const done = yield* of.instances.releaseUnclaimed(key, pod, heldAt);
      if (done === "kept") return yield* counted("bound", "folder");
      if (done === "unbound" || done === "busy") return yield* counted("gone", "folder");
      yield* Effect.logInfo(`released ${key}, promoted ${holdMs / 1000} s ago, which no bind claimed`);
      return yield* counted("wasted", "folder");
    }).pipe(
      Effect.provideService(KubeClient, kube),
      Effect.catch((error) => Effect.andThen(Effect.logWarning(`releasing ${key}, promoted and claimed by no bind, failed: ${error.message}`), counted("wasted", "folder"))),
    );

  /**
   * The folder instance main's chat `chat`'s last turn ran in, as recorded where the gateway's restarts do not forget it
   * (./folder-hints.ts), kept in memory then as its hint; none where there are no folder instances, `environment` is not
   * main, or none is recorded, as of a chat in a session.
   */
  const recalled = (environment: string, chat: string): Effect.Effect<Hint | undefined> =>
    Effect.gen(function*() {
      if (!folders || environment !== folders.main) return undefined;
      const key = yield* folders.hints.recalled(chat).pipe(
        Effect.catch((error) => Effect.as(Effect.logWarning(`reading which folder instance chat ${chat}'s last turn ran in failed: ${error.message}`), null)),
      );
      if (key === null) return undefined;
      const hint: Hint = { kind: "folder", key };
      // Unless a turn told one meanwhile.
      if (!hints.has(`${environment}/${chat}`)) hints.set(`${environment}/${chat}`, hint);
      return hint;
    });

  /**
   * Promotes the folder instance `key`, main's chat `chat`'s, as the module says: stamped active where it is bound already;
   * bound, with no harness's binding, and held for its turn, where it is released; refused where it is being bound by
   * another or released, where its binds failed one after another, or by the limits a session's promote is held to.
   */
  const promotedFolder = (environment: string, chat: string, key: string, of: NonNullable<typeof folders>): Effect.Effect<PromoteOutcome> =>
    Effect.gen(function*() {
      const { pool } = of.instances;
      const refused = (outcome: PromoteOutcome, why: string) => refusedFor(environment, chat, outcome, why, "folder");
      const slot = `${environment}/${key}`;
      if ((promoting.get(slot) ?? 0) >= PROMOTES_PER_SESSION) {
        const said = refusedWhile.get(slot) ?? new Set<string>();
        refusedWhile.set(slot, said);
        if (said.has(chat)) return yield* counted("refused-session", "folder");
        said.add(chat);
        return yield* refused("refused-session", `${key} is being promoted already, or held for its turn; said once while it is`);
      }
      const read = readLease(pool, key).pipe(Effect.provideService(KubeClient, kube));
      const lease = yield* read;
      // Being released: its turn's own bind waits for the release, and makes it anew after, as a promote would.
      if (lease?.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined) return yield* refused("refused-releasing", `${key} is being released`);
      // Bound already: stamped active, so its idle release does not come between the message and its turn; said nowhere, as
      // every message of a chat in a folder comes so.
      if (lease?.spec?.holderIdentity) {
        yield* touchLease(pool, key, yield* Clock.currentTimeMillis).pipe(Effect.provideService(KubeClient, kube));
        return yield* counted("kept", "folder");
      }
      if (lease && !stale(lease, BINDING_TIMEOUT_MS, yield* Clock.currentTimeMillis)) return yield* refused("refused-bound", `${key} is being bound`);
      if (restoring >= PROMOTE_RESTORES_AT_ONCE) return yield* refused("refused-restores", `${restoring} promotes' restores are under way`);
      const placement = yield* of.instances.place(key, { environment });
      // Its binds failed one after another: bound again only as its caller asks, said once while it is held.
      const held = placement.held ? yield* placement.held : null;
      if (held !== null) {
        const said = refusedHeld.has(key);
        refusedHeld.add(key);
        return said ? yield* counted("refused-held", "folder") : yield* refused("refused-held", held);
      }
      refusedHeld.delete(key);
      // Taken at once, before anything is asked, so promotes asked together are limited as they come.
      promoting.set(slot, (promoting.get(slot) ?? 0) + 1);
      restoring += 1;
      let restoringNow = true;
      return yield* Effect.gen(function*() {
        const own = (yield* environments.named(environment))?.namespace;
        const waiting = yield* Effect.forEach((yield* sessions.pools).filter(({ namespace }) => namespace === own), binder.waiting);
        if (waiting.some((count) => count > 0)) return yield* refused("refused-waiting", `a bind of a pool of ${environment}'s sessions waits for a pod`);
        // A node under no memory pressure with room for its pod's request, those of the other promotes' restores under way, and a
        // sandbox's request to spare beside, for a turn's own bind; its pod placed by the scheduler, of its template.
        const { nodes } = yield* agents.releaseNodes;
        const spare = requestBytes("none");
        const rooms = yield* Effect.forEach(nodes, (node) => roomOn(node, of.instances.requestBytes, restoring, spare), { concurrency: "unbounded" });
        if (!rooms.some(({ room }) => room === "room")) {
          const outcome = rooms.length > 0 && rooms.every(({ room }) => room === "pressure") ? "refused-pressure" : "refused-room";
          return yield* refused(outcome, rooms.length === 0 ? "no node has an agent to say its room" : rooms.map(({ why }) => why).join("; "));
        }
        const bound = yield* binder.bind(pool, key, placement).pipe(Effect.exit);
        if (bound._tag === "Failure") {
          const why = Cause.squash(bound.cause);
          yield* Effect.logInfo(`the promote of ${key} bound nothing: ${why instanceof Error ? why.message : String(why)}`);
          return yield* counted("failed", "folder");
        }
        // Its binds' failures forgotten, as a bind that went through forgets them; one that failed is not counted, a head start alone.
        yield* placement.settled?.(null) ?? Effect.void;
        // Bound by another, a turn's bind that took the Lease between, its own bind joining it: left to it, held by none.
        const heldAt = bound.value.heldAt;
        if (heldAt === undefined) return yield* counted("refused-bound", "folder");
        yield* Effect.logInfo(`promoted ${key}, of chat ${chat} of ${environment}, into ${bound.value.pod}`);
        yield* markPromoted(pool, key, heldAt).pipe(
          Effect.provideService(KubeClient, kube),
          Effect.catch((error) => Effect.logWarning(`marking ${key}'s Lease held by its promote failed: ${error.message}`)),
        );
        restoring -= 1;
        restoringNow = false;
        return yield* holdFolder(of, key, bound.value.pod, heldAt);
      }).pipe(
        Effect.catch((error) => Effect.andThen(Effect.logWarning(`the promote of chat ${chat} of ${environment} failed: ${error.message}`), counted("failed", "folder"))),
        Effect.ensuring(Effect.sync(() => {
          if (restoringNow) restoring -= 1;
          const left = (promoting.get(slot) ?? 1) - 1;
          if (left > 0) promoting.set(slot, left);
          else {
            promoting.delete(slot);
            refusedWhile.delete(slot);
          }
        })),
      );
    }).pipe(Effect.catch((error) => Effect.andThen(Effect.logWarning(`the promote of chat ${chat} of ${environment} failed: ${error.message}`), counted("failed", "folder"))));

  const promoted = (environment: string, chat: string): Effect.Effect<PromoteOutcome> =>
    Effect.gen(function*() {
      const hint = hints.get(`${environment}/${chat}`) ?? (yield* recalled(environment, chat));
      if (!hint) return yield* refusedFor(environment, chat, "no-hint", "no turn of it was told of since this gateway started");
      if (hint.kind === "folder") return folders ? yield* promotedFolder(environment, chat, hint.key, folders) : yield* refusedFor(environment, chat, "no-hint", "it has no folder instances", "folder");
      const slot = `${environment}/${hint.volumeId}`;
      if ((promoting.get(slot) ?? 0) >= PROMOTES_PER_SESSION) {
        const said = refusedWhile.get(slot) ?? new Set<string>();
        refusedWhile.set(slot, said);
        if (said.has(chat)) return yield* counted("refused-session");
        said.add(chat);
        return yield* refusedFor(environment, chat, "refused-session", `${hint.volumeId} is being promoted already, or held for its turn; said once while it is`);
      }
      if (restoring >= PROMOTE_RESTORES_AT_ONCE) return yield* refusedFor(environment, chat, "refused-restores", `${restoring} promotes' restores are under way`);
      // Taken at once, before anything is asked, so promotes asked together are limited as they come.
      promoting.set(slot, (promoting.get(slot) ?? 0) + 1);
      restoring += 1;
      let restoringNow = true;
      const restored = Effect.sync(() => {
        if (restoringNow) restoring -= 1;
        restoringNow = false;
      });
      return yield* Effect.gen(function*() {
        const key = sessionKey(hint.volumeId);
        const options = { environment, mode: hint.mode };
        const placed = yield* sessions.place(key, options);
        const { pool } = placed;
        const read = readLease(pool, key).pipe(Effect.provideService(KubeClient, kube));
        let lease = yield* read;
        // A release through, its pod's end and its Lease's under way, waited for, as a turn's bind waits for it, for
        // releaseWaitMs at most, then restored from the snapshot it saved; one whose save runs, or past that, refused. Its slot
        // of the restores under way given back while it waits, so a waiting promote holds none, nor asks room of a node for
        // another's, and taken again after, as one asked then would take it.
        const ending = (now: BindingLease | null) => now?.metadata?.annotations?.[RELEASED_ANNOTATION] !== undefined && now.metadata.annotations[RELEASING_ANNOTATION] !== undefined;
        if (ending(lease)) {
          yield* restored;
          for (const until = (yield* Clock.currentTimeMillis) + releaseWaitMs; ending(lease) && (yield* Clock.currentTimeMillis) < until;) {
            yield* Effect.sleep(BIND_POLL_MS);
            lease = yield* read;
          }
          if (lease?.metadata?.annotations?.[RELEASING_ANNOTATION] === undefined) {
            if (restoring >= PROMOTE_RESTORES_AT_ONCE) return yield* refusedFor(environment, chat, "refused-restores", `${restoring} promotes' restores are under way`);
            restoring += 1;
            restoringNow = true;
          }
        }
        if (lease?.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined) {
          return yield* refusedFor(environment, chat, "refused-releasing", `${key} is being released${ending(lease) ? `, its release through but not ended within ${releaseWaitMs / 1000} s` : ", its save under way"}`);
        }
        // Frozen, thawed, as a bind of it thaws it, its binding left as it is; then stamped active and held for its turn, as a
        // restore's promote holds its session, so it is not frozen again before its turn comes.
        if (lease?.spec?.holderIdentity && frozen(lease)) {
          const thawedNow = yield* binder.bind(pool, key, placed).pipe(Effect.exit);
          if (thawedNow._tag === "Failure") {
            yield* Effect.logInfo(`the promote of ${key} could not thaw it: ${Cause.pretty(thawedNow.cause)}`);
            return yield* counted("failed");
          }
          const now = yield* Clock.currentTimeMillis;
          yield* touchLease(pool, key, now).pipe(Effect.provideService(KubeClient, kube), Effect.catch((error) => Effect.logWarning(`could not stamp ${key}, thawed by its promote, active: ${error.message}`)));
          yield* sessions.holdTurn(pool, key, now + holdMs);
          return yield* counted("thawed");
        }
        // Bound already, or being bound by another, as a turn's bind may be: left to it.
        if (lease?.spec?.holderIdentity || (lease && !stale(lease, BINDING_TIMEOUT_MS, yield* Clock.currentTimeMillis))) {
          return yield* refusedFor(environment, chat, "refused-bound", `${key} is bound to ${lease?.spec?.holderIdentity ?? "a pod"}, or being bound`);
        }
        // None while a bind of its pool waits for a pod: a promote takes room to spare alone.
        const waiting = yield* Effect.forEach((yield* sessions.pools).filter(({ namespace }) => namespace === pool.namespace), binder.waiting);
        if (waiting.some((count) => count > 0)) return yield* refusedFor(environment, chat, "refused-waiting", `a bind of a pool of ${pool.namespace} waits for a pod`);
        // The nodes it may be restored on: under no memory pressure, with room for its pod's request, those of the other promotes'
        // restores under way, and a sandbox's request to spare beside, for a turn's own bind.
        const { nodes } = yield* agents.releaseNodes;
        const wanted = requestBytes(hint.mode);
        const rooms = yield* Effect.forEach(nodes, (node) => roomOn(node, wanted, restoring, wanted), { concurrency: "unbounded" });
        const open = new Set(nodes.filter((_, index) => rooms[index]?.room === "room"));
        if (open.size === 0) {
          const outcome = rooms.length > 0 && rooms.every(({ room }) => room === "pressure") ? "refused-pressure" : "refused-room";
          return yield* refusedFor(environment, chat, outcome, rooms.length === 0 ? "no node has an agent to restore it" : rooms.map(({ why }) => why).join("; "));
        }
        // Its restore alone, a promote's, which releases no frozen session for its room: where there is nothing to restore, it binds nothing.
        const placement = yield* sessions.place(key, options, open, true);
        let unrestorable = false;
        const make: MakePod = (labels, annotations, binding) =>
          Effect.flatMap(placement.make?.(labels, annotations, binding) ?? Effect.succeed(null), (pod) => {
            if (pod) return Effect.succeed(pod);
            unrestorable = true;
            return Effect.fail(new BindStepFailed({ reason: "it has no snapshot to restore" }));
          });
        const bound = yield* sessions.promoting(pool, key, binder.bind(pool, key, { ...placement, make })).pipe(Effect.ensuring(restored), Effect.exit);
        if (bound._tag === "Failure") {
          if (unrestorable) return yield* refusedFor(environment, chat, "unrestorable", `${key} has no snapshot to restore`);
          const why = Cause.squash(bound.cause);
          yield* Effect.logInfo(`the promote of ${key} bound nothing: ${why instanceof Error ? why.message : String(why)}`);
          return yield* counted("failed");
        }
        // Bound by another, a turn's bind that took the Lease between, its own bind joining it: left to it, held by none.
        const heldAt = bound.value.heldAt;
        if (heldAt === undefined) return yield* counted("refused-bound");
        yield* Effect.logInfo(`promoted ${key}, of chat ${chat} of ${environment}, into ${bound.value.pod}`);
        // Its Lease marked held by this promote, which a turn's bind claims before it is through (../binder/bindings.ts
        // PROMOTED_ANNOTATION); one a bind claimed already is left as it is.
        yield* markPromoted(pool, key, heldAt).pipe(
          Effect.provideService(KubeClient, kube),
          Effect.catch((error) => Effect.logWarning(`marking ${key}'s Lease held by its promote failed: ${error.message}`)),
        );
        yield* sessions.holdTurn(pool, key, heldAt + holdMs);
        return yield* hold(pool, key, bound.value.pod, heldAt);
      }).pipe(
        Effect.catch((error) => Effect.andThen(Effect.logWarning(`the promote of chat ${chat} of ${environment} failed: ${error.message}`), counted("failed"))),
        Effect.ensuring(Effect.andThen(restored, Effect.sync(() => {
          const left = (promoting.get(slot) ?? 1) - 1;
          if (left > 0) promoting.set(slot, left);
          else {
            promoting.delete(slot);
            refusedWhile.delete(slot);
          }
        }))),
      );
    }).pipe(withLogScope("promotes"));

  const refused = (status: number, error: string): Answer => ({ status, json: { error } });

  const operate = (claims: TokenClaims, { method, path, body }: Operation): Effect.Effect<Answer> =>
    Effect.gen(function*() {
      const asked = /^\/hints\/([^/]+)\/([^/]+)$/u.exec(path);
      if (!asked || method !== "PUT") return refused(404, `there is no ${method} ${path}`);
      const [environment, chat] = [decoded(asked[1] ?? ""), decoded(asked[2] ?? "")];
      // Its own environment's chat alone, as its token names it, of a session's key, or of a folder instance's, main's alone.
      const named = claims.options?.["environment"] === environment ? yield* environments.named(environment) : null;
      if (named === null) return refused(403, `a hint is of its own environment's chats, not ${environment}'s`);
      const folder = folderOfKey(claims.key);
      if (folder && (!folders || environment !== folders.main)) return refused(403, `a hint of a folder instance is main's alone, where there are folder instances, not ${environment}'s`);
      const volumeId = volumeIdOfKey(claims.key);
      const mode = claims.options?.["mode"];
      if (!folder && (!volumeId || (mode !== "none" && mode !== "full"))) return refused(400, "a hint is a session's, of its internet, as its token says it, or a folder instance's");
      if (!CHAT.test(chat)) return refused(400, "a hint is of a chat, by its id");
      // A folder instance's of the chat's own conversation alone.
      if (folder && folder.conversation !== chatConversation(chat)) return refused(400, `a hint of a folder instance is of its own chat's, not of ${folder.conversation}`);
      const gaps = gapsOf(body);
      if (gaps === undefined) return refused(400, `a hint's body is none, or { gaps }, a count for each of ${GAP_BIN_COUNT} bins of a gap`);
      const slot = `${environment}/${chat}`;
      const before = hints.get(slot);
      const hint: Hint = folder ? { kind: "folder", key: claims.key } : { kind: "session", volumeId: volumeId ?? "", mode: mode === "full" ? "full" : "none" };
      if (hint.kind === "session" && gaps !== null) inputs?.setGaps(named.namespace, hint.volumeId, gaps);
      // Recorded where the gateway's restarts do not forget it, a folder instance's; a session's forgetting the chat's folder
      // instances, as one of its turns ran in a folder before, or this gateway has not heard of it since it started. What fails
      // of either is said, and the hint kept in memory all the same.
      if (folders && environment === folders.main && (hint.kind === "folder" || before?.kind !== "session")) {
        yield* (hint.kind === "folder" ? folders.hints.told(chat, hint.key) : folders.hints.forgetChat(chat)).pipe(
          Effect.catch((error) => Effect.logWarning(`recording which folder instance chat ${chat}'s turn ran in failed: ${error.message}`)),
        );
      }
      hints.delete(slot);
      hints.set(slot, hint);
      for (const [oldest] of hints) {
        if (hints.size <= HINTS_KEPT) break;
        hints.delete(oldest);
      }
      return { status: 204 };
    });

  const promote = (authorization: string | undefined, body: Uint8Array): Effect.Effect<Answer> =>
    Effect.gen(function*() {
      if (!sameToken(authorization ?? "", `Bearer ${token}`)) return refused(401, "no promote's token");
      const asked = Schema.decodeUnknownOption(Schema.fromJsonString(PromoteAsked))(Buffer.from(body).toString("utf8"));
      if (asked._tag === "None" || !CHAT.test(asked.value.chat)) return refused(400, "a promote is { environment, chat }, a chat's id");
      // Answered at once: the promote runs on in the gateway's scope, its intake waiting on none of it.
      yield* Effect.forkIn(promoted(asked.value.environment, asked.value.chat), scope);
      return { status: 202 };
    });

  return { operate, promote, promoted };
});

/** The gaps a hint's body `body` says, as GAP_BINS count them (./gaps.ts): null where it is empty, as it says none; undefined where it is not a hint's body. */
function gapsOf(body: Uint8Array): readonly number[] | null | undefined {
  if (body.length === 0) return null;
  try {
    const said: unknown = JSON.parse(Buffer.from(body).toString("utf8"));
    const gaps = typeof said === "object" && said !== null ? (said as Record<string, unknown>)["gaps"] : undefined;
    return isGapCounts(gaps) ? gaps : undefined;
  } catch {
    return undefined;
  }
}

/** `segment` of a path, decoded; empty where it is no segment encoded as one is. */
function decoded(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return "";
  }
}

/** Whether `given` is `expected`, compared in a time that says nothing of either but their lengths. */
function sameToken(given: string, expected: string): boolean {
  const [a, b] = [Buffer.from(given), Buffer.from(expected)];
  return a.length === b.length && timingSafeEqual(a, b);
}
