/**
 * The connections the front keeps open to each bound pod between the requests it passes there
 * (./proxy.ts), so a turn's next request to its session's bayma does not connect anew: an agent
 * of the pod's own, keeping at most UPSTREAM_IDLE_SOCKETS idle sockets of UPSTREAM_SOCKETS for
 * UPSTREAM_IDLE_MS each, by the pod's namespace and name.
 *
 * bayma closes its idle connections as it is saved (its sandbox hook's `ending`) and after its
 * own keep-alive timeout, so a socket kept here may be one its server has let go of:
 *
 * - every socket kept of a pod is dropped before the gateway asks the pod's node agent for any
 *   save of it, a release's, a drain's, a live save's or a freeze's (`drop`), so none is kept
 *   across one;
 * - UPSTREAM_IDLE_MS is below bayma's keep-alive timeout, so the front never takes a socket its
 *   server let go of for being idle;
 * - and a socket taken all the same as its server let it go, gone before any byte of the request
 *   went out on it, is a request its server had none of, passed again once on a socket of its own
 *   (./proxy.ts); one gone after is not, as its server may have run it.
 */
import { Agent } from "node:http";

/**
 * How long a socket is kept idle: below the keep-alive timeout of the bayma alasio pins, 10
 * minutes (its server's --keep-alive-ms unless told, which it says as `Keep-Alive: timeout=600`),
 * after which bayma's server ends it, so the front never takes one its server let go of for that.
 */
export const UPSTREAM_IDLE_MS = 9 * 60_000;
/** How many sockets to a pod are open at once, and how many of them are kept idle. */
export const UPSTREAM_SOCKETS = 16;
export const UPSTREAM_IDLE_SOCKETS = 4;

/** The front's connections to the bound pods, as the module says. */
export interface Upstreams {
  /** The agent of the pod `pod` of `namespace`, made as it is first asked for. */
  readonly agentOf: (namespace: string, pod: string) => Agent;
  /** Ends every idle socket kept of the pod `pod` of `namespace`, its agent forgotten, as the module says. */
  readonly drop: (namespace: string, pod: string) => void;
  /** How many pods have an agent now. */
  readonly size: () => number;
  /** Ends every socket kept of every pod. */
  readonly close: () => void;
}

/** The front's connections to the bound pods, as the module says; each kept idle `idleMs`. */
export function makeUpstreams({ idleMs = UPSTREAM_IDLE_MS }: { readonly idleMs?: number } = {}): Upstreams {
  const agents = new Map<string, Agent>();
  const slot = (namespace: string, pod: string) => `${namespace}/${pod}`;
  return {
    agentOf: (namespace, pod) => {
      const known = agents.get(slot(namespace, pod));
      if (known) return known;
      const made = new Agent({ keepAlive: true, timeout: idleMs, maxSockets: UPSTREAM_SOCKETS, maxFreeSockets: UPSTREAM_IDLE_SOCKETS, scheduling: "lifo" });
      agents.set(slot(namespace, pod), made);
      return made;
    },
    // Its idle sockets ended; those that carry a request under way, as an exec's or an event stream's, left to it, each ended
    // as its request is through rather than kept, the next request taking a socket of a new agent.
    drop: (namespace, pod) => {
      const known = agents.get(slot(namespace, pod));
      if (!known) return;
      agents.delete(slot(namespace, pod));
      known.on("free", (socket) => socket.destroy());
      for (const sockets of Object.values(known.freeSockets)) for (const socket of sockets ?? []) socket.destroy();
    },
    size: () => agents.size,
    close: () => {
      for (const agent of agents.values()) agent.destroy();
      agents.clear();
    },
  };
}
