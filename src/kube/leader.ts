/**
 * One of a Deployment's replicas chosen to do what only one may do at a time, by a Lease each
 * of them asks for: the replica that holds it, renewing it each time it asks, is the leader,
 * and the others are not. A Lease whose holder has not renewed it for its duration, as each
 * replica's own clock counts from when it last saw it change, is taken over, so a leader that
 * ended, or that cannot reach the API server, is followed within that duration. Each write is
 * of the version read, so of two replicas asking at once, one alone takes it: the other's
 * write fails with 409, and it is not the leader. Nothing relies on the clocks of two replicas
 * agreeing: the holder's renewTime is written, for whoever reads the Lease, and never read.
 */
import { type V1Lease, V1MicroTime } from "@kubernetes/client-node";
import { Effect } from "effect";

import { hasStatus, type KubeApiError, KubeClient } from "./client.ts";

/**
 * Which Lease, of which namespace, the replica `identity` asks for, held for `durationMs` after
 * each renewal, renewed every `renewEveryMs` at least; `now` the replica's clock, in
 * milliseconds, a monotonic one, which no change of the machine's time moves (performance.now),
 * but for tests.
 */
export interface LeaderOptions {
  readonly namespace: string;
  readonly name: string;
  readonly identity: string;
  readonly durationMs: number;
  readonly renewEveryMs: number;
  readonly now?: () => number;
}

/**
 * The replica's leadership, as the module says: `leads` asks for the Lease, renewing it where
 * the replica holds it, taking it where no one does or where its holder let it lapse, and
 * answers whether the replica is the leader now, asked once each time before what only the
 * leader does, more often than the Lease's duration; `fresh`, whether it still is, of its last
 * renewal by its own clock, asked before each step of that, as one that took longer than the
 * Lease's duration less a renewal's spacing may have let another take it; and `release`, on
 * the replica's stop, which lets the Lease go where it holds it, so another takes it at once.
 */
export const makeLeader = ({ namespace, name, identity, durationMs, renewEveryMs, now = () => performance.now() }: LeaderOptions) => {
  /** The version of the Lease last seen, and when, by this replica's clock. */
  let seen: { readonly version: string; readonly at: number } | null = null;
  /** When this replica last wrote the Lease, holding it, by its clock; null where it holds it not. */
  let renewed: number | null = null;

  const spec = (held: V1Lease["spec"] | undefined): NonNullable<V1Lease["spec"]> => {
    const taken = held?.holderIdentity !== identity;
    // The machine's time, which whoever reads the Lease reads; never read here.
    const wall = Date.now();
    return {
      ...held,
      holderIdentity: identity,
      leaseDurationSeconds: Math.ceil(durationMs / 1000),
      // Of microseconds, as the API server reads a Lease's times: one of a Date's milliseconds alone it refuses, 400.
      renewTime: new V1MicroTime(wall),
      ...(taken ? { acquireTime: new V1MicroTime(wall), leaseTransitions: (held?.leaseTransitions ?? -1) + 1 } : {}),
    };
  };

  /** Whether the write `write` went through: as the version it wrote is then seen; false where another's came first. */
  const wrote = (write: Effect.Effect<V1Lease, KubeApiError>, at: number) =>
    write.pipe(
      Effect.map((lease) => {
        seen = { version: lease.metadata?.resourceVersion ?? "", at };
        renewed = at;
        return true;
      }),
      Effect.catchIf(hasStatus(409), () => Effect.sync(() => (renewed = null, false))),
    );

  const leads: Effect.Effect<boolean, KubeApiError, KubeClient> = Effect.gen(function*() {
    const kube = yield* KubeClient;
    const lease = (yield* kube.read("coordination.k8s.io/v1", "Lease", namespace, name)) as V1Lease | null;
    const at = now();
    if (lease === null) {
      return yield* wrote(kube.create<V1Lease>({ apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name, namespace }, spec: spec(undefined) }), at);
    }
    const version = lease.metadata?.resourceVersion ?? "";
    if (seen?.version !== version) seen = { version, at };
    const holder = lease.spec?.holderIdentity;
    const lapsed = holder === undefined || holder === "" || at - seen.at >= durationMs;
    if (holder !== identity && !lapsed) {
      renewed = null;
      return false;
    }
    return yield* wrote(kube.replace<V1Lease>({ ...lease, spec: spec(lease.spec) }), at);
  });

  const fresh: Effect.Effect<boolean> = Effect.sync(() => renewed !== null && now() - renewed < durationMs - renewEveryMs);

  const release: Effect.Effect<void, never, KubeClient> = Effect.gen(function*() {
    if (renewed === null) return;
    renewed = null;
    const kube = yield* KubeClient;
    const lease = (yield* kube.read("coordination.k8s.io/v1", "Lease", namespace, name)) as V1Lease | null;
    if (lease?.spec?.holderIdentity !== identity) return;
    yield* kube.replace<V1Lease>({ ...lease, spec: { ...lease.spec, holderIdentity: "" } });
  }).pipe(Effect.catch((error) => Effect.logWarning(`the Lease ${namespace}/${name} could not be let go: ${error.message}`)));

  return { leads, fresh, release };
};
