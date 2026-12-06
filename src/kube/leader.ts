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

/** Which Lease, of which namespace, the replica `identity` asks for, held for `durationMs` after each renewal; `now` its clock, in milliseconds. */
export interface LeaderOptions {
  readonly namespace: string;
  readonly name: string;
  readonly identity: string;
  readonly durationMs: number;
  readonly now?: () => number;
}

/**
 * The replica's leadership, as the module says: `leads` asks for the Lease, renewing it where
 * the replica holds it, taking it where no one does or where its holder let it lapse, and
 * answers whether the replica is the leader now. Asked once each time before what only the
 * leader does, more often than the Lease's duration.
 */
export const makeLeader = ({ namespace, name, identity, durationMs, now = Date.now }: LeaderOptions) => {
  /** The version of the Lease last seen, and when, by this replica's clock. */
  let seen: { readonly version: string; readonly at: number } | null = null;

  const spec = (at: number, held: V1Lease["spec"] | undefined): NonNullable<V1Lease["spec"]> => {
    const taken = held?.holderIdentity !== identity;
    return {
      ...held,
      holderIdentity: identity,
      leaseDurationSeconds: Math.ceil(durationMs / 1000),
      // Of microseconds, as the API server reads a Lease's times: one of a Date's milliseconds alone it refuses, 400.
      renewTime: new V1MicroTime(at),
      ...(taken ? { acquireTime: new V1MicroTime(at), leaseTransitions: (held?.leaseTransitions ?? -1) + 1 } : {}),
    };
  };

  /** Whether the write `write` went through: as the version it wrote is then seen; false where another's came first. */
  const wrote = (write: Effect.Effect<V1Lease, KubeApiError>, at: number) =>
    write.pipe(
      Effect.map((lease) => {
        seen = { version: lease.metadata?.resourceVersion ?? "", at };
        return true;
      }),
      Effect.catchIf(hasStatus(409), () => Effect.succeed(false)),
    );

  const leads: Effect.Effect<boolean, KubeApiError, KubeClient> = Effect.gen(function*() {
    const kube = yield* KubeClient;
    const lease = (yield* kube.read("coordination.k8s.io/v1", "Lease", namespace, name)) as V1Lease | null;
    const at = now();
    if (lease === null) {
      return yield* wrote(kube.create<V1Lease>({ apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name, namespace }, spec: spec(at, undefined) }), at);
    }
    const version = lease.metadata?.resourceVersion ?? "";
    if (seen?.version !== version) seen = { version, at };
    const holder = lease.spec?.holderIdentity;
    const lapsed = holder === undefined || holder === "" || at - seen.at >= durationMs;
    if (holder !== identity && !lapsed) return false;
    return yield* wrote(kube.replace<V1Lease>({ ...lease, spec: spec(at, lease.spec) }), at);
  });

  return { leads };
};
