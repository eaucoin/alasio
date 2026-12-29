/**
 * The binder: a key bound to a pod of its pool, by ./bindings.ts's Leases and labels, for as
 * long as it has work, and released after. It knows nothing of what its pools run.
 *
 * A bind of a key bound already finds its pod; one whose binding another binder has under
 * way waits for it; one whose binding is this call's gets a pod by the pool's way to (a claim
 * of a free pod, unless the caller makes one itself, as a restore does, which it may decline
 * to, as it finds under the binding's Lease, for the claim), names it the
 * Lease's holder, and waits for it to serve. Where the pool has no free pod, the bind waits,
 * up to `waitMs`, counted waiting meanwhile, so the pool is scaled for it;
 * one that gives up releases its Lease. A binder that ended part way leaves what it was at to the next bind of its key: a
 * release is finished as its caller's `release` does it, its pod saved, never deleted unsaved; and a pod it had restored,
 * and let run, is taken as the binding's where the caller's `adopt` says it is whole. And one cut off from the API server for
 * as long as makes its Lease another's to take makes sure it is its own still (Holding) just before it deletes a pod, as its
 * steps do before they write what a next bind reads. A Lease naming a pod gone, or going, as one deleted by hand or
 * evicted, is released as its caller's `release` does it, so that what the pod held is kept, and the key bound anew.
 *
 * How long each binding this binder made took, from the bind asked to its pod serving, is
 * BIND_DURATION's, by its pool and how its pod came: `warm`, a free pod claimed at once;
 * `cold`, waited for, as its pool was scaled; `made`, its own, as a restore makes one.
 *
 * A key bound to a pod frozen, as its Lease's tier says (./bindings.ts frozen), is not served by
 * it until it is thawed, as kubelet calls a frozen pod Ready all the same: a bind of it thaws it,
 * as its caller's `thaw` does, then marks its Lease running again, then thaws it once more, as
 * another replica's freeze may have paused it between the two, before it is through; one given
 * no way to thaw it waits, as for its pod to serve; and the key's binding as it is now (`bound`)
 * is none meanwhile.
 *
 * A pool's pod whose readiness is its binder's, gated on SERVING_CONDITION (./names.ts) with no
 * readiness probe of kubelet's, is said serving by the bind that waits for it, once it accepts
 * on its port: so it serves without a probe period's wait, and stays Ready while it is frozen.
 *
 * Each bind and release is traced, step by step, its spans saying its key, its pool, and what
 * `attributesOf` says of the key beside: a bind's Lease taken, its pod got and readied, and its
 * wait for the pod to serve; a release's step before, and its end, a trace of its own, linked to
 * the release's, where it runs on in the background.
 */
import { randomUUID } from "node:crypto";
import { connect } from "node:net";

import type { V1Pod } from "@kubernetes/client-node";
import { Clock, Context, Effect, Exit, Fiber, Layer, Schema, Semaphore } from "effect";

import { hasStatus, type KubeApiError, KubeClient } from "../kube/client.ts";
import { type Attributes, currentTraceparent, meter, withAlasioSpan } from "../telemetry/index.ts";
import {
  ACTIVE_ANNOTATION,
  activeAt,
  BINDING_TIMEOUT_MS,
  type BindingLease,
  boundPod,
  claim,
  claimPromoted,
  finished,
  frozen,
  holdLease,
  markReleased,
  markReleasing,
  markTier,
  PROMOTED_ANNOTATION,
  readLease,
  RELEASED_ANNOTATION,
  RELEASING_ANNOTATION,
  releaseLease,
  renewLease,
  running,
  serving,
  stale,
  type Taken,
  takeLease,
  touchLease,
  unmarkReleasing,
} from "./bindings.ts";
import { boundAnnotations, boundLabels, KEY_ANNOTATION, type Pool, POOL_LABEL, SERVING_CONDITION } from "./names.ts";

/** How often a bind looks again, for a free pod, a binding another has under way, or its pod serving. */
export const BIND_POLL_MS = 250;
/** How long a bind's try of a pod's port waits to connect, as kubelet's tcpSocket probe waits by default. */
const ACCEPT_TIMEOUT_MS = 1_000;

/**
 * Whether `pod`'s readiness is its binder's to say (SERVING_CONDITION), and not said yet: the port it accepts on, its
 * first container port, where so; null where not.
 */
const awaitsServing = (pod: V1Pod): number | null => {
  const gated = (pod.spec?.readinessGates ?? []).some(({ conditionType }) => conditionType === SERVING_CONDITION);
  const said = (pod.status?.conditions ?? []).some(({ type, status }) => type === SERVING_CONDITION && status === "True");
  return gated && !said ? (pod.spec?.containers.flatMap(({ ports }) => ports ?? [])[0]?.containerPort ?? null) : null;
};

/** Whether `address` accepts a TCP connection on `port` within ACCEPT_TIMEOUT_MS: one made and closed, as kubelet's tcpSocket probe makes one. */
const accepts = (address: string, port: number): Effect.Effect<boolean> =>
  Effect.callback<boolean>((resume) => {
    const socket = connect({ host: address, port, timeout: ACCEPT_TIMEOUT_MS });
    const said = (accepted: boolean) => {
      socket.destroy();
      resume(Effect.succeed(accepted));
    };
    socket.once("connect", () => said(true));
    socket.once("timeout", () => said(false));
    socket.once("error", () => said(false));
    return Effect.sync(() => socket.destroy());
  });
/**
 * How often a bind renews its Lease while its binding is under way, by default: a sixth of
 * ./bindings.ts's BINDING_TIMEOUT_MS, so it is taken over only after five renewals in a row
 * have not reached the API server, as when its binder has ended, however long the binding
 * takes.
 */
export const RENEW_MS = 10_000;

/**
 * What Binder.layer is given: how long a bind waits, and how often a binding under way is renewed, and after how long unrenewed
 * it is stale; and what the spans of a key's binds and releases say of it beside its key, none unless given.
 */
export interface BinderOptions {
  readonly waitMs: number;
  readonly renewMs?: number;
  readonly staleMs?: number;
  readonly attributesOf?: (key: string) => Attributes;
}

/** The histogram of how long the bindings a binder made took, as the module says. */
export const BIND_DURATION = "alasio.binder.bind.duration";
const bindDuration = meter.createHistogram(BIND_DURATION, {
  description: "How long a binding took, from its bind asked to its pod serving, by its pool and how its pod came: warm, cold or made",
  unit: "s",
});

/** How a binding's pod came, as the module says. */
type PodStart = "warm" | "cold" | "made";

/**
 * A key bound: its binding, its Lease's uid; its pod, and the pod's address; and, where this bind got its pod itself, rather
 * than finding the key bound or joining another's bind of it, when it named the pod its Lease's holder, as its active stamp
 * says it (./bindings.ts holdLease).
 */
export interface Bound {
  readonly binding: string;
  readonly pod: string;
  readonly address: string;
  readonly heldAt?: number;
  /** Where its bind thawed it: its Lease is marked running, and stamped active, in the background (runningAgain), not yet. */
  readonly marking?: true;
  /**
   * Where it was served as its caller's watches said its Lease and its pod, nothing read (BindOptions known): a pod being
   * deleted, or a binding being released, they have yet to say, is passed a request it never gets; its caller reads them
   * afresh then, and binds again.
   */
  readonly watched?: true;
}

/** A bind that gave up: no pod of its pool came free, or its pod did not serve, within its wait. */
export class BindTimeout extends Schema.TaggedError<BindTimeout>()("BindTimeout", {
  key: Schema.String,
  pool: Schema.String,
  waited: Schema.Literals(["free pod", "binding", "pod serving"]),
}) {
  override get message(): string {
    return `${this.key} was not bound in pool ${this.pool} in time: it waited for ${this.waited === "free pod" ? "a free pod" : this.waited === "binding" ? "another binder's binding of it" : "its pod to serve"}`;
  }
}

/**
 * Makes the pod of a binding itself, rather than claim one: given the labels and annotations
 * the pod is to carry from the first, and the binding, its Lease's uid, the pod made; or null,
 * where it makes none after all, as it finds under the binding's Lease, for a free pod to be
 * claimed instead.
 */
/**
 * Whether the Lease a bind or a release is under way by is its binder's still, renewed as it is asked: true, and none takes it
 * over for as long as makes one stale from then; false once another has. It fails where the API server does not answer.
 */
export type Holding = Effect.Effect<boolean, KubeApiError>;

export type MakePod = (labels: Readonly<Record<string, string>>, annotations: Readonly<Record<string, string>>, binding: string) => Effect.Effect<V1Pod | null, KubeApiError | BindStepFailed>;

/**
 * Readies the pod got for a binding before it is the binding's, as by attaching what it
 * serves: given the pod, the binding, its Lease's uid, and whether the Lease is the bind's still.
 */
export type PreparePod = (pod: V1Pod, binding: string, holding: Holding) => Effect.Effect<void, BindStepFailed>;

/** Thaws the pod of a binding found frozen (../binder/bindings.ts frozen), its sandbox run again, before it serves the binding. */
export type ThawPod = (pod: V1Pod) => Effect.Effect<void, BindStepFailed>;

/**
 * What a bind is given beyond its pool and key: a pod's maker, where it makes its own, and
 * what readies the pod; what thaws a pod found frozen; how long it may take in all, waiting for
 * another's bind or release of its key among it, where its pod takes longer to get than the
 * binder's `waitMs`; and what asks the release under way of its key's pod to be aborted,
 * `abortRelease`, where one can be, so that the pod runs on for the bind rather than be released
 * and the key bound anew: whether it was asked, or could not be (false), as its caller says, once;
 * it is asked again, at most every ABORT_ASK_MS, where it fails, as one asked before the
 * release's save began does.
 */
export interface BindOptions {
  readonly make?: MakePod | undefined;
  readonly prepare?: PreparePod | undefined;
  readonly thaw?: ThawPod | undefined;
  /**
   * How a release of the key's binding that its releaser left part way is finished, and one whose pod is gone, or going, released:
   * as given nothing, its pod is deleted as it is, and its Lease let go.
   */
  readonly release?: ReleaseSteps<{ readonly message: string }, { readonly message: string }> | undefined;
  /**
   * Whether `pod`, which a binder that ended before it named it the Lease's holder left bound to the key, holds what the binding
   * serves, whole and readied: taken as the binding's then, rather than deleted and another got. None is unless given.
   */
  readonly adopt?: ((pod: V1Pod) => Effect.Effect<boolean, BindStepFailed>) | undefined;
  readonly waitMs?: number | undefined;
  /**
   * What its caller's watches say of the key's binding: its Lease and its pod, as they were last heard of. Taken as they are the
   * first time a bind looks, which so reads neither of the API server: a frozen pod is thawed, a Lease changed since failing the
   * bind's mark of it, which looks again, reading them; a running pod serving as it was heard of is served at once, as a route
   * the front knows is. Of a Lease being released, or a pod not serving, the bind reads them, as given nothing.
   */
  readonly known?: { readonly lease: BindingLease; readonly pod: V1Pod } | null | undefined;
  /**
   * Of one frozen, its Lease marked running after the bind is through, in the background, as its caller passes its request on
   * meanwhile (runningAgain), rather than before; the bind's Bound says so (marking). A front's binds, a request waiting on them.
   */
  readonly markAfter?: boolean | undefined;
  readonly abortRelease?: ((pod: string) => Effect.Effect<boolean, { readonly message: string }>) | undefined;
}

/**
 * How often a bind that waits for its key's release asks again that the release be aborted (BindOptions abortRelease), where the
 * ask failed: often, as the window an abort can be asked in, a copy-on-write save's copy, may be shorter than a second.
 */
export const ABORT_ASK_MS = 200;

/** How many times the mark of a thawed binding's Lease is tried, a request's active stamp moving it between, before it is given up. */
const MARK_TRIES = 5;

/** What of the binding `lease` says whose it is and how it stands: its holder, its labels, and its annotations but its active stamp. */
const standing = (lease: BindingLease): string =>
  JSON.stringify([
    lease.spec?.holderIdentity ?? null,
    Object.entries(lease.metadata?.labels ?? {}).toSorted(([a], [b]) => a.localeCompare(b)),
    Object.entries(lease.metadata?.annotations ?? {}).filter(([name]) => name !== ACTIVE_ANNOTATION).toSorted(([a], [b]) => a.localeCompare(b)),
  ]);

/** Whether `now` is the binding `read`, moved since only by a request's active stamp of it (./bindings.ts touchLease). */
const onlyStamped = (read: BindingLease, now: BindingLease): boolean => standing(read) === standing(now);

/** Whether `now` is the Lease `held` its holder last wrote, moved since only by a request's active stamp of it: renewed since by none, as another that took it would have. */
const heldStill = (held: BindingLease, now: BindingLease): boolean => onlyStamped(held, now) && now.metadata?.uid === held.metadata?.uid && now.spec?.renewTime === held.spec?.renewTime;

/** Whether `pod` is labelled bound to `key` in `pool`, as a read of the pod bound to it there finds one (./bindings.ts boundPod). */
const ofPool = (pod: V1Pod, pool: Pool, key: string): boolean => Object.entries(boundLabels(pool, key)).every(([name, value]) => pod.metadata?.labels?.[name] === value);

/**
 * A step of a bind its caller gives, making or readying its pod, failed: why; and whether this
 * binder is `superseded`, another taking its place whose own bind of the key would not fail so; and whether its pod is `left`
 * for the next bind to take on as it is (BindOptions adopt): neither deleted then, nor its Lease let go, which goes stale for it.
 */
export class BindStepFailed extends Schema.TaggedError<BindStepFailed>()("BindStepFailed", {
  reason: Schema.String,
  superseded: Schema.optional(Schema.Boolean),
  left: Schema.optional(Schema.Boolean),
}) {
  override get message(): string {
    return this.reason;
  }
}

/**
 * How long a pod's containers are waited for to stop past the end of its deletion's grace, as its deletionTimestamp says it:
 * kubelet's SIGKILL of what runs on, then its report of them stopped.
 */
const STOP_MARGIN_MS = 30_000;
/** A pod's termination grace where its spec says none, as the API server defaults it. */
const DEFAULT_GRACE_SECONDS = 30;

/**
 * Waits until the containers of `pool`'s pod `name` have all stopped, or it is gone: what was read of it last, null once
 * gone. STOP_MARGIN_MS at most past the end of its deletion's grace, as its deletionTimestamp says it, however long its
 * grace is; or, while its deletion is not asked yet, as its binder asks it after a readying that failed, past its grace from
 * the wait's start on.
 */
export const containersStopped = (pool: Pool, name: string): Effect.Effect<V1Pod | null, KubeApiError | BindStepFailed, KubeClient> =>
  Effect.gen(function*() {
    const kube = yield* KubeClient;
    const started = yield* Clock.currentTimeMillis;
    for (;;) {
      const ending = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
      if (!ending || (ending.status?.containerStatuses ?? []).every(({ state }) => state?.terminated)) return ending;
      const deletion = ending.metadata?.deletionTimestamp;
      const graceEnds = deletion === undefined ? started + (ending.spec?.terminationGracePeriodSeconds ?? DEFAULT_GRACE_SECONDS) * 1000 : new Date(deletion).getTime();
      if ((yield* Clock.currentTimeMillis) >= graceEnds + STOP_MARGIN_MS) {
        return yield* new BindStepFailed({ reason: `${name}'s containers had not stopped ${STOP_MARGIN_MS / 1000} s past the end of its termination grace` });
      }
      yield* Effect.sleep(500);
    }
  });

/**
 * How a release of a key went: its binding released; its binding ended, released already by a
 * release that was through, whose end of its pod failed after (`ended`), so it is told of as
 * released once; none, the key bound nowhere; none, as another binder is binding or
 * releasing it now; or none, its binding kept as its release's `unless` says.
 */
export type Released = "released" | "ended" | "unbound" | "busy" | "kept";

/** A binding being released, as its steps are given it: its pod, its binding, its Lease's uid, and whether the release holds it still. */
export interface Releasing {
  readonly pod: string;
  readonly binding: string;
  readonly holding: Holding;
}

/**
 * What a release runs of the binding it releases: `before`, as a checkpoint of its pod, the
 * release through once it is done; and `after`, what of its pod is ended once it is through,
 * run in the background, as a pod's containers take seconds to stop, which no caller of the
 * release need wait for.
 */
export interface ReleaseSteps<E, F> {
  readonly before?: ((bound: Releasing) => Effect.Effect<void, E>) | undefined;
  readonly after?: ((bound: Releasing) => Effect.Effect<void, F>) | undefined;
  /**
   * Whether the binding is kept rather than released, as its Lease is read for the release, which is marked releasing by an
   * update conditioned on the version that was read: so nothing that moves the Lease between the two, as a stamp of a request
   * of it does, is missed. None kept unless given.
   */
  readonly unless?: ((lease: BindingLease) => boolean) | undefined;
}

export class Binder extends Context.Service<Binder, {
  /** The key bound in the pool, as the module says. */
  readonly bind: (pool: Pool, key: string, options?: BindOptions) => Effect.Effect<Bound, KubeApiError | BindTimeout | BindStepFailed>;
  /**
   * Releases the key's binding, binds of it waiting meanwhile: `before` run, as a checkpoint
   * of its pod, then `after`, then its pod deleted, then its Lease; where `pod` is given, only
   * a binding of that pod, as one found ending, and none bound since, which is unbound to it.
   * How it went (Released), once `before` is done: what comes after it runs on in the
   * background, binds of the key waiting for it still, and a release asked again meanwhile
   * finds none to release; where it fails, the binding is kept, marked released still, for the
   * next release to end, which says it `ended`.
   */
  readonly release: <E = never, F extends { readonly message: string } = never>(pool: Pool, key: string, steps?: ReleaseSteps<E, F>, pod?: string) => Effect.Effect<Released, KubeApiError | E>;
  /**
   * Runs `effect` holding the key's binding Lease, as a bind holds it under way, renewed the
   * while, binds of it waiting meanwhile; then lets it go: what `effect` came to, or null,
   * `effect` not run, where the key is bound, or being bound or released by another binder.
   * One whose release was through, what comes after it under way, is waited for, up to the
   * binder's `waitMs`, as its caller was told it is released.
   */
  readonly hold: <A, E>(pool: Pool, key: string, effect: Effect.Effect<A, E>) => Effect.Effect<{ readonly value: A } | null, KubeApiError | E>;
  /** How many binds of the pool wait for a free pod now, in this binder. */
  readonly waiting: (pool: Pool) => Effect.Effect<number>;
  /** The key's binding as it is now, its pod serving it, not frozen; null where it has none so, binding nothing, thawing nothing, and taking no Lease. */
  readonly bound: (pool: Pool, key: string) => Effect.Effect<Bound | null, KubeApiError>;
  /** This replica, as its Leases under way name it, and its freezes' marks of their Leases do (FROZEN_BY_ANNOTATION). */
  readonly replica: string;
}>()("alasio/binder/Binder") {
  /** On the KubeClient, each bind waiting up to `waitMs`. */
  static readonly layer = ({ waitMs, renewMs = RENEW_MS, staleMs = BINDING_TIMEOUT_MS, attributesOf = () => ({}) }: BinderOptions): Layer.Layer<Binder, never, KubeClient> =>
    Layer.effect(
      Binder,
      Effect.gen(function*() {
        const kube = yield* KubeClient;
        /** What the spans of `key`'s bind or release in `pool` say of it. */
        const keyAttributes = (pool: Pool, key: string): Attributes => ({ "alasio.sandbox.key": key, "alasio.binder.pool": pool.name, "k8s.namespace.name": pool.namespace, ...attributesOf(key) });
        /** `effect` as the step `name` of a bind or release of `key` in `pool`, in a span of its own. */
        const step = (name: string, pool: Pool, key: string) => withAlasioSpan(name, { attributes: keyAttributes(pool, key) });
        const provide = <A, E>(effect: Effect.Effect<A, E, KubeClient>) => Effect.provideService(effect, KubeClient, kube);
        // This replica, as its Leases under way name it.
        const binder = randomUUID();
        const waits = new Map<string, number>();
        // The marks of thawed bindings' Leases under way in the background, by pool and key, which a release of the key waits for
        // first, so it reads the Lease as its mark left it rather than fail on it as on a bind under way.
        const marks = new Map<string, Fiber.Fiber<void>>();
        const poolKey = (pool: Pool) => `${pool.namespace}/${pool.name}`;

        /**
         * After a bind thawed `pod`, the frozen pod of `key`'s binding by `lease`, and passed its request on: its Lease marked running
         * and stamped active at `at`, by an update conditioned on the version read, then its pod thawed again with `thaw`. A freeze
         * whose mark of the Lease wrote nothing new, the Lease saying frozen already, may have paused it between the thaw and the
         * mark: the thaw after undoes that, whoever froze it; one that pauses it after the mark is refused, or thaws it at once, as it
         * reads the Lease moved. A Lease that moved meanwhile is read again: only stamped since, by a request of the binding, all
         * else of it as the bind read it, it is marked again; changed otherwise, frozen since by any freeze, named or not, being
         * released, bound anew, marked running by another bind, or let go, it is that one's to say, the request's active stamp
         * alone written, so a freeze that paused it after reads it moved and thaws it. Never a tier its pod is not in: no freeze is
         * ever written over, and a request is never passed to a paused pod, its Lease saying it runs.
         */
        const runningAgain = (pool: Pool, key: string, lease: BindingLease, pod: V1Pod, thaw: ThawPod, at: number): Effect.Effect<void> =>
          Effect.gen(function*() {
            let current = lease;
            for (let tries = 1; ; tries += 1) {
              const marked = yield* provide(markTier(current, "T0", { [ACTIVE_ANNOTATION]: String(at) }));
              if (marked) {
                yield* thaw(pod).pipe(step("alasio.binder.thaw", pool, key));
                return;
              }
              const now = yield* provide(readLease(pool, key));
              const stamped = now !== null && onlyStamped(lease, now);
              if (!stamped || tries >= MARK_TRIES) {
                if (now !== null && now.spec?.holderIdentity === lease.spec?.holderIdentity) yield* provide(touchLease(pool, key, at));
                if (stamped) yield* Effect.logWarning(`${key}'s Lease was not marked running after its bind thawed its pod, ${tries} times: its pod's agent's sweep thaws it once its record is stale`);
                return;
              }
              current = now;
            }
          }).pipe(
            Effect.catch((error) => Effect.logWarning(`marking ${key}'s Lease running after its bind thawed its pod failed: ${error.message}`)),
            step("alasio.binder.mark", pool, key),
          );

        /**
         * What `write`, an update of the Lease `held` this binder holds conditioned on its version, came to; written again on the
         * Lease as it is now where a request's stamp alone moved it (heldStill), as a stamp takes it from nobody; null where another
         * took it over, or it is gone.
         */
        const asHeld = <A>(held: BindingLease, write: (lease: BindingLease) => Effect.Effect<A | null, KubeApiError, KubeClient>): Effect.Effect<A | null, KubeApiError> =>
          provide(Effect.gen(function*() {
            const kube = yield* KubeClient;
            let current = held;
            for (;;) {
              const written = yield* write(current);
              if (written !== null) return written;
              const now = (yield* kube.read("coordination.k8s.io/v1", "Lease", held.metadata?.namespace ?? "", held.metadata?.name ?? "")) as BindingLease | null;
              if (now === null || now.metadata?.resourceVersion === current.metadata?.resourceVersion || !heldStill(held, now)) return null;
              current = now;
            }
          }));

        /** Lets the Lease `held` this binder holds go, but where another took it over. */
        const letGo = (held: BindingLease): Effect.Effect<void, KubeApiError> =>
          asHeld(held, (lease) => releaseLease(lease).pipe(Effect.as(true as const), Effect.catchIf(hasStatus(409), () => Effect.succeed(null)))).pipe(Effect.asVoid);

        /** Counts a bind of `pool` waiting for a free pod while `effect` runs. */
        const waitingFor = <A, E>(pool: Pool, effect: Effect.Effect<A, E>): Effect.Effect<A, E> =>
          Effect.acquireUseRelease(
            Effect.sync(() => void waits.set(poolKey(pool), (waits.get(poolKey(pool)) ?? 0) + 1)),
            () => effect,
            () => Effect.sync(() => void waits.set(poolKey(pool), (waits.get(poolKey(pool)) ?? 1) - 1)),
          );

        /**
         * The binding `binding`'s pod `name` once it serves, by `deadline`. A pod whose readiness is its binder's
         * (SERVING_CONDITION) is said serving once it accepts on its port, running, its condition set true then.
         */
        const servingBy = (pool: Pool, key: string, binding: string, name: string, deadline: number): Effect.Effect<Bound, KubeApiError | BindTimeout> =>
          Effect.gen(function*() {
            for (;;) {
              const pod = (yield* kube.read("v1", "Pod", pool.namespace, name)) as V1Pod | null;
              if (pod && serving(pod) && pod.status?.podIP) return { binding, pod: name, address: pod.status.podIP };
              const port = pod && pod.status?.podIP && running(pod) ? awaitsServing(pod) : null;
              if (port !== null && (yield* accepts(pod?.status?.podIP ?? "", port))) {
                const now = new Date(yield* Clock.currentTimeMillis).toISOString();
                yield* kube.patchPodStatus(pool.namespace, name, { status: { conditions: [{ type: SERVING_CONDITION, status: "True", lastTransitionTime: now, reason: "Accepting" }] } });
                continue;
              }
              if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "pod serving" });
              yield* Effect.sleep(BIND_POLL_MS);
            }
          });

        /**
         * A pod for the binding whose Lease this bind took: one made, or a free one claimed,
         * waited for while `lost` says the Lease is still this bind's. One bound to the key
         * already, as by a binder that ended after it claimed it, is taken where the Lease was taken
         * over from that binder and `adopt` says it is whole; else deleted first, the Lease made
         * sure of: a pod serves one binding, as it was got for it.
         */
        const podFor = (
          pool: Pool,
          key: string,
          binding: string,
          { make, adopt }: BindOptions,
          deadline: number,
          { over, lost, holding }: { readonly over: boolean; readonly lost: () => boolean; readonly holding: Holding },
        ): Effect.Effect<{ readonly pod: V1Pod; readonly start: PodStart; readonly adopted?: true }, KubeApiError | BindTimeout | BindStepFailed> =>
          Effect.gen(function*() {
            const already = yield* provide(boundPod(pool, key));
            if (already?.metadata?.name) {
              if (over && adopt && !already.metadata.deletionTimestamp && !finished(already) && (yield* adopt(already))) {
                yield* Effect.logInfo(`${key} is bound to ${already.metadata.name}, which a binder that ended before it was through had readied`);
                return { pod: already, start: "made" as const, adopted: true as const };
              }
              if (!(yield* holding)) return yield* new BindTimeout({ key, pool: pool.name, waited: "binding" });
              yield* kube.remove("v1", "Pod", pool.namespace, already.metadata.name);
            }
            const made = make ? yield* make(boundLabels(pool, key), boundAnnotations(key), binding) : null;
            if (made) return { pod: made, start: "made" as const };
            const claimed = yield* provide(claim(pool, key));
            if (claimed) return { pod: claimed, start: "warm" as const };
            return yield* waitingFor(pool, Effect.gen(function*() {
              for (;;) {
                yield* Effect.sleep(BIND_POLL_MS);
                if (lost()) return yield* new BindTimeout({ key, pool: pool.name, waited: "binding" });
                const pod = yield* provide(claim(pool, key));
                if (pod) return { pod, start: "cold" as const };
                if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "free pod" });
              }
            }));
          });

        /**
         * Runs `work` with the Lease `lease` this binder holds renewed every `renewMs` the while,
         * however long it takes, as a restore or a checkpoint may take minutes, so that another
         * binder takes it over only once this one has stopped renewing it; `work` is told
         * whether a renewal found it taken over meanwhile, and what renews it now to say so (Holding). Then the renewals are stopped, none
         * under way, and what `work` came to is given with the Lease as last renewed, or null
         * where it was taken over; where `work` failed, `failed` is given the Lease as last
         * renewed first.
         */
        const renewing = <A, E>(
          lease: BindingLease,
          work: (lost: () => boolean, holding: Holding) => Effect.Effect<A, E>,
          failed: (lease: BindingLease) => Effect.Effect<void>,
        ): Effect.Effect<{ readonly value: A; readonly lease: BindingLease | null }, E> =>
          Effect.gen(function*() {
            let held = lease;
            let lost = false;
            const turn = yield* Semaphore.make(1);
            const renew = Effect.gen(function*() {
              const again = yield* asHeld(held, renewLease).pipe(Effect.orElseSucceed(() => held));
              if (again) held = again;
              else lost = true;
            }).pipe(Semaphore.withPermit(turn));
            const holding: Holding = Effect.gen(function*() {
              if (lost) return false;
              const again = yield* asHeld(held, renewLease);
              if (again) held = again;
              else lost = true;
              return !lost;
            }).pipe(Semaphore.withPermit(turn));
            const renewer = yield* Effect.forkChild(Effect.forever(Effect.andThen(Effect.sleep(renewMs), renew)));
            const value = yield* work(() => lost, holding).pipe(
              Effect.ensuring(Fiber.interrupt(renewer).pipe(Semaphore.withPermit(turn))),
              Effect.tapError(() => failed(held)),
            );
            return { value, lease: lost ? null : held };
          });

        /**
         * Binds `key` with the Lease `taken` this bind took: a pod got for it (podFor) and
         * readied (`prepare`), its Lease renewed the while (renewing), then the pod named its
         * holder. The Lease and the pod's name, or null where another binder took the Lease over
         * meanwhile, which then gets a pod of its own. A bind that gets no pod, or cannot ready
         * the one it got, which is then deleted, lets the Lease go.
         */
        const underWay = (pool: Pool, key: string, { lease: taken, over }: { readonly lease: BindingLease; readonly over: boolean }, options: BindOptions, deadline: number): Effect.Effect<{ readonly lease: BindingLease; readonly name: string; readonly start: PodStart } | null, KubeApiError | BindTimeout | BindStepFailed> =>
          Effect.gen(function*() {
            let start: PodStart = "warm";
            const { prepare } = options;
            let left = false;
            const readied = (lost: () => boolean, holding: Holding) =>
              Effect.gen(function*() {
                const got = yield* podFor(pool, key, taken.metadata?.uid ?? "", options, deadline, { over, lost, holding }).pipe(
                  Effect.tap(({ start: came }) => Effect.annotateCurrentSpan({ "alasio.binder.start": came })),
                  step("alasio.binder.pod_for", pool, key),
                );
                const pod = got.pod;
                start = got.start;
                if (prepare && !got.adopted) {
                  yield* prepare(pod, taken.metadata?.uid ?? "", holding).pipe(
                    step("alasio.binder.readied", pool, key),
                    // Taken over meanwhile, its pod is the other binder's to take, or to delete.
                    Effect.tapError((error) =>
                      (error.left === true ? Effect.sync(() => ((left = true), false)) : holding).pipe(
                        Effect.orElseSucceed(() => true),
                        Effect.flatMap((held) => (held ? kube.remove("v1", "Pod", pool.namespace, pod.metadata?.name ?? "") : Effect.void)),
                        Effect.ignore,
                      )),
                  );
                }
                return pod;
              });
            // A bind that gets no pod readied lets the Lease go, as last renewed, for the next to take.
            const { value: pod, lease } = yield* renewing(taken, readied, (held) => (left ? Effect.void : letGo(held).pipe(Effect.ignore)));
            const name = pod.metadata?.name ?? "";
            const holding = lease ? yield* asHeld(lease, (now) => holdLease(now, name)) : null;
            return holding ? { lease: holding, name, start } : null;
          });

        /** Whether `lease` is of a binding whose release was through, what of its pod comes after it under way by `now`. */
        const releaseEnding = (lease: BindingLease, now: number): boolean =>
          lease.metadata?.annotations?.[RELEASED_ANNOTATION] !== undefined && lease.metadata.annotations[RELEASING_ANNOTATION] !== undefined && !stale(lease, staleMs, now);

        /** Deletes `pool`'s pod `pod` of a binding released, then its Lease `held`, but where it changed since. */
        const ended = (pool: Pool, pod: string, held: BindingLease): Effect.Effect<void, KubeApiError> =>
          Effect.gen(function*() {
            yield* kube.remove("v1", "Pod", pool.namespace, pod);
            yield* letGo(held);
          });

        /**
         * Ends the binding of `pool`'s pod `pod` whose release is through, its Lease `held`:
         * `after` run, its Lease renewed the while, then ended, where this release holds it still. Where
         * `after` fails, the binding is kept, no longer marked releasing, and the failure given.
         */
        const ending = <F>(pool: Pool, pod: string, held: BindingLease, after: (holding: Holding) => Effect.Effect<void, F>): Effect.Effect<void, KubeApiError | F> =>
          Effect.gen(function*() {
            const { lease } = yield* renewing(held, (_, holding) => after(holding), (renewed) => asHeld(renewed, unmarkReleasing).pipe(Effect.ignore));
            if (lease) yield* ended(pool, pod, lease);
          });

        /**
         * Releases `key`'s binding, of the pod `only` alone where it is given: its Lease marked
         * releasing, by an update conditioned on the version read, so of two releases one alone
         * goes on, and binds of the key wait for it; `before` run, its Lease renewed the while;
         * then its pod deleted, then its Lease; where there is an `after`, ended so in the
         * background once it is run (ending), its Lease marked released first, so a release
         * asked again meanwhile finds none to release, while binds of the key wait on. Where
         * `before` fails, the binding is kept, no longer marked releasing, and the failure given;
         * where `after` fails, it is kept so too, marked released still, and the failure logged,
         * for the next release to end it, which runs its own steps and says it `ended`, the
         * binding released once. A release whose releaser stopped renewing its Lease, as a
         * gateway ended part way through it, is taken on so, from where it was marked: else a
         * binding no bind comes for would keep its pod for good.
         */
        const releaseBinding = <E, F extends { readonly message: string }>(pool: Pool, key: string, { before, after, unless }: ReleaseSteps<E, F>, only?: string): Effect.Effect<Released, KubeApiError | E> =>
          Effect.gen(function*() {
            // A thawed binding's mark under way here let end first.
            const marking = marks.get(`${poolKey(pool)}/${key}`);
            if (marking) yield* Fiber.await(marking);
            const lease = yield* provide(readLease(pool, key));
            const pod = lease?.spec?.holderIdentity;
            // A bind under way whose binder stopped renewing it binds nothing: none to release.
            if (!lease || (!pod && stale(lease, staleMs, yield* Clock.currentTimeMillis))) return "unbound";
            // Bound to another pod since, as the key was bound anew: none of `only`'s to release.
            if (only !== undefined && pod && pod !== only) return "unbound";
            // Released already: what comes after under way, none to release again; or failed, ended now, released once.
            const already = lease.metadata?.annotations?.[RELEASED_ANNOTATION] !== undefined;
            // One whose releaser stopped renewing it, as its gateway ended part way, is no release under way: this one takes it on.
            const underWay = lease.metadata?.annotations?.[RELEASING_ANNOTATION] !== undefined && !stale(lease, staleMs, yield* Clock.currentTimeMillis);
            if (already && underWay) return "unbound";
            if (!pod || underWay) return "busy";
            if (!already && unless?.(lease)) return "kept";
            const done = already ? "ended" : "released";
            const marked = yield* provide(markReleasing(lease, binder));
            if (!marked) return "busy";
            const binding = marked.metadata?.uid ?? "";
            const { lease: held } = yield* renewing(marked, (_, holding) => (before ? before({ pod, binding, holding }).pipe(step("alasio.binder.release.save", pool, key)) : Effect.void), (renewed) =>
              asHeld(renewed, unmarkReleasing).pipe(Effect.ignore));
            // Taken over meanwhile, as this binder was cut off from the API server for as long: what comes after is that one's.
            if (!held) return done;
            if (!after) {
              yield* ended(pool, pod, held).pipe(step("alasio.binder.release.end", pool, key));
              return done;
            }
            const through = already ? held : yield* asHeld(held, markReleased);
            if (!through) return done;
            const releasedIn = yield* Effect.sync(currentTraceparent);
            yield* Effect.forkDetach(ending(pool, pod, through, (holding) => after({ pod, binding, holding })).pipe(
              Effect.catch((error) => Effect.logWarning(`${key}'s release was through, but ending its pod ${pod} failed: ${error.message}`)),
              withAlasioSpan("alasio.binder.release.end", { attributes: keyAttributes(pool, key), parent: null, links: releasedIn === null ? [] : [releasedIn] }),
            ));
            return done;
          }).pipe(
            Effect.tap((done) => Effect.annotateCurrentSpan({ "alasio.binder.release.outcome": done })),
            step("alasio.binder.release", pool, key),
          );

        const bind = (pool: Pool, key: string, options: BindOptions = {}): Effect.Effect<Bound, KubeApiError | BindTimeout | BindStepFailed> =>
          Effect.gen(function*() {
            const asked = yield* Clock.currentTimeMillis;
            const deadline = asked + (options.waitMs ?? waitMs);
            // What its caller's watches say of its binding, used as it is the first time round: nothing read of the API server. Only
            // of a pod of the pool asked, as the pod read would be (boundPod): the key bound in another pool, as a conversation's
            // harness switched, is bound anew in this one, its Lease let go, never served by the other's pod.
            let known = options.known !== undefined && options.known !== null && options.known.lease.metadata?.annotations?.[KEY_ANNOTATION] === key &&
                !options.known.lease.metadata.annotations[RELEASING_ANNOTATION] && options.known.lease.spec?.holderIdentity === options.known.pod.metadata?.name &&
                options.known.pod.metadata?.namespace === pool.namespace && ofPool(options.known.pod, pool, key)
              ? options.known
              : null;
            // Of the release this bind waits for, whether its abort was asked, or could not be (abortRelease), and when it was last tried.
            let abortSettled = false;
            let abortTriedAt = Number.NEGATIVE_INFINITY;
            for (;;) {
              const looked = yield* Clock.currentTimeMillis;
              const said = known;
              known = null;
              const taken: Taken = said ? { taken: false, lease: said.lease } : yield* provide(takeLease(pool, key, binder, staleMs)).pipe(
                Effect.tap(({ taken: took }) => Effect.annotateCurrentSpan({ "alasio.binder.lease.taken": took })),
                step("alasio.binder.lease", pool, key),
              );
              if (taken.taken) {
                const bound = yield* underWay(pool, key, taken, options, deadline);
                if (bound === null) continue;
                const served = yield* servingBy(pool, key, bound.lease.metadata?.uid ?? "", bound.name, deadline).pipe(step("alasio.binder.serving", pool, key));
                const took = ((yield* Clock.currentTimeMillis) - asked) / 1000;
                yield* Effect.annotateCurrentSpan({ "alasio.binder.start": bound.start });
                bindDuration.record(took, { "alasio.binder.pool": pool.name, "k8s.namespace.name": pool.namespace, "alasio.binder.start": bound.start });
                const heldAt = activeAt(bound.lease);
                return heldAt === null ? served : { ...served, heldAt };
              }
              const holder = taken.lease.spec?.holderIdentity;
              if (taken.lease.metadata?.annotations?.[RELEASING_ANNOTATION]) {
                // Being released: waited for, so the key binds after, from what the release left;
                // one whose releaser stopped renewing it, ended, is finished here first, its pod saved as a release of it saves it,
                // where the caller says how: failed, the binding is kept, its pod running on, for the next look to find.
                if (stale(taken.lease, staleMs, yield* Clock.currentTimeMillis)) {
                  if (options.release && holder) {
                    yield* Effect.logWarning(`${key}'s release was left part way, as its gateway ended: a bind of it finishes it`);
                    yield* releaseBinding(pool, key, options.release, holder).pipe(
                      Effect.catch((error) => Effect.logWarning(`${key}'s release, left part way, could not be finished, so its binding is kept: ${error.message}`)),
                    );
                    if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "binding" });
                    yield* Effect.sleep(BIND_POLL_MS);
                    continue;
                  }
                  yield* kube.remove("v1", "Pod", pool.namespace, holder ?? "");
                  yield* provide(releaseLease(taken.lease)).pipe(Effect.catchIf(hasStatus(409), () => Effect.void));
                  continue;
                }
                // Its save under way, not through: asked to be aborted where it can be, so that its pod runs on for this bind, its
                // release failing, which keeps the binding (releaseBinding), for the next look to find served.
                const now = yield* Clock.currentTimeMillis;
                const through = taken.lease.metadata?.annotations?.[RELEASED_ANNOTATION] !== undefined;
                if (options.abortRelease && holder && !through && !abortSettled && now - abortTriedAt >= ABORT_ASK_MS) {
                  abortTriedAt = now;
                  abortSettled = yield* options.abortRelease(holder).pipe(
                    Effect.as(true),
                    Effect.catch((error) => Effect.logInfo(`${key}'s release, which a bind waits for, was not aborted yet: ${error.message}`).pipe(Effect.as(false))),
                    step("alasio.binder.release.abort", pool, key),
                  );
                }
              } else if (holder) {
                const leaseRead = yield* Clock.currentTimeMillis;
                const pod = said ? said.pod : yield* provide(boundPod(pool, key));
                if (pod?.metadata?.name === holder && !pod.metadata.deletionTimestamp) {
                  // Ended, as kubelet's eviction of it ends it: never thawed, nor waited on to serve, but its binding's release waited
                  // for, as one under way is, so the key binds after, from what the release left.
                  if (finished(pod)) {
                    if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "binding" });
                    yield* Effect.sleep(BIND_POLL_MS);
                    continue;
                  }
                  if (frozen(taken.lease)) {
                    // Frozen: thawed, then its Lease marked running, before it serves; looked at again where the Lease changed
                    // meanwhile, or, given no way to thaw it, until it is thawed, as its pod is waited for to serve.
                    if (!options.thaw) {
                      if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "pod serving" });
                      yield* Effect.sleep(BIND_POLL_MS);
                      continue;
                    }
                    const thawing = yield* Clock.currentTimeMillis;
                    const thawedNow = yield* options.thaw(pod).pipe(step("alasio.binder.thaw", pool, key), Effect.exit);
                    // Of a pod as its caller's watches said it, gone or changed since: looked at again, of the API server.
                    if (Exit.isFailure(thawedNow)) {
                      if (said) continue;
                      return yield* Effect.failCause(thawedNow.cause);
                    }
                    const thawedAt = yield* Clock.currentTimeMillis;
                    // Marked running, and stamped active, then, or in the background where its caller says, its request passed on
                    // meanwhile (runningAgain).
                    const marking = runningAgain(pool, key, taken.lease, pod, options.thaw, thawedAt);
                    if (options.markAfter) {
                      const slot = `${poolKey(pool)}/${key}`;
                      const fiber: Fiber.Fiber<void> = yield* Effect.forkDetach(marking.pipe(Effect.ensuring(Effect.sync(() => (marks.get(slot) === fiber ? marks.delete(slot) : undefined)))));
                      marks.set(slot, fiber);
                    }
                    else yield* marking;
                    const done = yield* Clock.currentTimeMillis;
                    yield* Effect.logInfo(
                      `thawed ${key}'s pod ${holder} for a bind in ${thawedAt - asked} ms: its Lease read in ${leaseRead - looked} ms, its pod in ` +
                        `${thawing - leaseRead} ms, thawed in ${thawedAt - thawing} ms; its Lease marked running ${options.markAfter ? "after" : `in ${done - thawedAt} ms`}` +
                        ", then thawed again",
                    );
                    // Served at once where it served as it was read, as a frozen pod does, Ready all the while (SERVING_CONDITION).
                    if (serving(pod) && pod.status?.podIP) return { binding: taken.lease.metadata?.uid ?? "", pod: holder, address: pod.status.podIP, ...(options.markAfter ? { marking: true as const } : {}) };
                  }
                  // A promote's, held for its turn: claimed before the bind is through, by its version, so the hold's release, by the
                  // version it read, never ends it, however late the front's own stamp; looked at again, reading it, where it moved.
                  if (taken.lease.metadata?.annotations?.[PROMOTED_ANNOTATION] !== undefined) {
                    const claimed = yield* provide(claimPromoted(taken.lease, yield* Clock.currentTimeMillis)).pipe(step("alasio.binder.claim", pool, key));
                    if (claimed === null) continue;
                  }
                  // Running, serving as its caller's watches heard of it: served at once, as a route the front knows is, nothing read.
                  if (said && !frozen(taken.lease) && serving(pod) && pod.status?.podIP) return { binding: taken.lease.metadata?.uid ?? "", pod: holder, address: pod.status.podIP, watched: true as const };
                  return yield* servingBy(pool, key, taken.lease.metadata?.uid ?? "", holder, deadline).pipe(step("alasio.binder.serving", pool, key));
                }
                // Its pod gone, or going, as its node's drain deletes it: released as its caller says how, so that what it holds is
                // saved as it ends, or what was saved of it recorded, before the key is bound anew. A release that failed is tried
                // again, never its Lease let go with nothing said of what it held.
                if (options.release && taken.lease.metadata?.labels?.[POOL_LABEL] === pool.name) {
                  yield* releaseBinding(pool, key, options.release, holder).pipe(
                    Effect.catch((error) => Effect.logWarning(`${key}'s pod ${holder} is gone, or going, and its binding could not be released yet: ${error.message}`)),
                  );
                  if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "binding" });
                  yield* Effect.sleep(BIND_POLL_MS);
                  continue;
                }
                // Of a caller that keeps nothing of its pods, or bound in another pool: its Lease let go, as it was read.
                yield* provide(releaseLease(taken.lease)).pipe(Effect.catchIf(hasStatus(409), () => Effect.void));
                continue;
              }
              if ((yield* Clock.currentTimeMillis) >= deadline) return yield* new BindTimeout({ key, pool: pool.name, waited: "binding" });
              yield* Effect.sleep(BIND_POLL_MS);
            }
          }).pipe(step("alasio.binder.bind", pool, key));

        const hold = <A, E>(pool: Pool, key: string, effect: Effect.Effect<A, E>): Effect.Effect<{ readonly value: A } | null, KubeApiError | E> =>
          Effect.gen(function*() {
            const deadline = (yield* Clock.currentTimeMillis) + waitMs;
            let taken = yield* provide(takeLease(pool, key, binder, staleMs));
            // A binding whose release was through, what of its pod comes after it under way, is waited for, as its
            // releaser's caller was told it is released.
            while (!taken.taken && releaseEnding(taken.lease, yield* Clock.currentTimeMillis) && (yield* Clock.currentTimeMillis) < deadline) {
              yield* Effect.sleep(BIND_POLL_MS);
              taken = yield* provide(takeLease(pool, key, binder, staleMs));
            }
            if (!taken.taken) return null;
            const { value, lease } = yield* renewing(taken.lease, () => effect, (held) => letGo(held).pipe(Effect.ignore));
            if (lease) yield* letGo(lease);
            return { value };
          });

        const bound = (pool: Pool, key: string): Effect.Effect<Bound | null, KubeApiError> =>
          Effect.gen(function*() {
            const lease = yield* provide(readLease(pool, key));
            const holder = lease?.spec?.holderIdentity;
            if (!lease || !holder || lease.metadata?.annotations?.[RELEASING_ANNOTATION] || frozen(lease)) return null;
            const pod = yield* provide(boundPod(pool, key));
            if (pod?.metadata?.name !== holder || !serving(pod) || !pod.status?.podIP) return null;
            return { binding: lease.metadata?.uid ?? "", pod: holder, address: pod.status.podIP };
          });

        return Binder.of({
          bind,
          bound,
          hold,
          release: (pool, key, steps = {}, pod) => releaseBinding(pool, key, steps, pod),
          waiting: (pool) => Effect.sync(() => waits.get(poolKey(pool)) ?? 0),
          replica: binder,
        });
      }),
    );
}
