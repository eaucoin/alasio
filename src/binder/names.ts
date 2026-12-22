/**
 * What the binder's bindings are known by (./bindings.ts): the labels and annotations of a
 * pool's pods and of their Leases, and how a key names them. Free of anything but Node's own,
 * so the command line, which renders the pools, takes it without the binder.
 */
import { createHash, createHmac } from "node:crypto";

import { BUSY_ANNOTATIONS } from "../kube/busy-label.ts";

/** The label of a pool's pods, its name. */
export const POOL_LABEL = "alasio.dev/pool";
/** The label of a pool's free pods, which its Deployment's selector selects with POOL_LABEL. */
export const FREE_LABEL = "alasio.dev/free";
/** The label of a bound pod, and of its Lease: its key's hash. */
export const BINDING_LABEL = "alasio.dev/binding";
/** The annotation of a bound pod, and of its Lease: its key. */
export const KEY_ANNOTATION = "alasio.dev/binding-key";
/**
 * The condition of the readiness gate of a pool's pod whose readiness its binder owns, in place of a readiness probe of
 * kubelet's: set true by the bind that waits for the pod to serve, once it accepts on its port, as kubelet's tcpSocket
 * probe would find it (./binder.ts), and never set false. So the pod stays Ready while its sandbox is paused, which no
 * probe of kubelet's survives (cli/src/manifests/sandbox-gateway.ts).
 */
export const SERVING_CONDITION = "alasio.dev/serving";

/**
 * How long a release its caller asks waits at most for its binding's requests under way to end:
 * well within the caller's own wait for it (../sandbox/gateway-client.ts LONG_CALL_TIMEOUT_MS),
 * and past any one call of an exec's, which bayma yields from within minutes. One open longer is
 * taken as stuck, and the release goes on, saying so (./server.ts). Here, so the command line,
 * which bounds its wait for a folder instance's release by it, takes it without the binder.
 */
export const RELEASE_HOLD_MS = 5 * 60_000;

/** The header of a request that binds nothing: passed on where its key is bound, and otherwise answered as unbound (./server.ts). */
export const NO_BIND_HEADER = "x-alasio-bind";

/** A pool: its name and namespace. */
export interface Pool {
  readonly name: string;
  readonly namespace: string;
}

/**
 * The key of the environment `environment`'s callers, of the gateway's caller key `master`:
 * its HMAC of the environment's name, hex, a key as the text its Secret holds is, as the
 * master is; so each environment's alasio, given its own alone, signs tokens of its own
 * environment's sessions alone (./tokens.ts).
 */
export const environmentKey = (master: Buffer, environment: string): Buffer =>
  Buffer.from(createHmac("sha256", master).update(`environment:${environment}`).digest("hex"));

/** The hash of `key` its Lease and pod are named and labelled by: a label's value at most. */
export const keyHash = (key: string): string => createHash("sha256").update(key).digest("hex").slice(0, 40);

/** The name of the Lease of `key`'s binding. */
export const leaseName = (key: string): string => `binding-${keyHash(key)}`;

/** The labels of a pool's free pods, as its Deployment's template and selector give them. */
export const freeLabels = (pool: Pool): Readonly<Record<string, string>> => ({ [POOL_LABEL]: pool.name, [FREE_LABEL]: "true" });

/** The labels of a pod of `pool` bound to `key`. */
export const boundLabels = (pool: Pool, key: string): Readonly<Record<string, string>> => ({ [POOL_LABEL]: pool.name, [BINDING_LABEL]: keyHash(key) });

/** The annotations of a pod bound to `key`: the key, and what keeps its node from being removed while it is. */
export const boundAnnotations = (key: string): Readonly<Record<string, string>> => ({ [KEY_ANNOTATION]: key, ...BUSY_ANNOTATIONS });

/**
 * The header of an answer the front gives a request it passed to no pod, nothing of it sent
 * past the front (./server.ts), so that its caller may send it again, after its Retry-After: an
 * MCP call's among them, which a pod given it may have run.
 */
export const NOT_PASSED_HEADER = "x-alasio-not-passed";

/**
 * How long the gateway's pod is given to stop (its terminationGracePeriodSeconds): its front's
 * calls under way let end within it, past its linger (./server.ts STOP_CALLS_MS, STOP_LINGER_MS),
 * with room for what stops after the front.
 */
export const STOP_GRACE_SECONDS = 35;

/**
 * How the gateway's pod's readiness is probed: so long as its front, stopping, answers no
 * probe, a pod deleted as its Deployment's one replica is a target still, until it is marked
 * unready after these (./server.ts STOP_LINGER_MS).
 */
export const GATEWAY_READINESS = { periodSeconds: 5, failureThreshold: 3 } as const;

/** Where a bound pod tells the front of what its harness did on its own, for its caller's control plane, with its binding's token (./server.ts relay). */
export const EVENTS_PATH = "/events";

/**
 * The header of a request for the binding it names alone, by its Lease's uid, as one that gives
 * that binding's pod its grant is (src/harness/grant.ts): where its key is bound to another now,
 * bound anew as the request came or before, it is passed to no pod, and answered 409 `{ moved:
 * { binding, namespace } }`, the binding it is bound to now, for its caller to ask again of that
 * one (./server.ts).
 */
export const PINNED_HEADER = "x-alasio-binding";

/**
 * The header of a request the front asks of itself, beside its callers' (./early.ts), and what it
 * says: `asked`, of a pod's server through this replica; `peer`, of what another replica knows of
 * one alone, which its answer says too where it does. Its span says it is the front's own, and its
 * pod is sent none of it.
 */
export const OWN_HEADER = "x-alasio-own";
export const OWN = { asked: "true", peer: "peer" } as const;
