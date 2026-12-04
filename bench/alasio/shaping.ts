/**
 * Whether a run's clients of the store reached it through the profile's toxiproxy (./node.ts shapeAgents): the counts
 * the benchmark takes of how they reached it, and what they say of a run.
 */

/** How each node's clients of the store reached it, as counted since shapeAgents put the profile between them. */
export interface Shaping {
  /** Per node and network namespace: the connections sent to toxiproxy, those it accepted, and those that reached the store otherwise. */
  readonly [nodeAndWhere: string]: { readonly sent: number; readonly accepted: number; readonly unshaped: number };
}

/**
 * Why the store was not reached as the profile shapes it between `before` and `after` (shaping's counts), or null: a
 * connection that reached the store's Service other than through toxiproxy, or toxiproxy accepting other than the
 * connections sent to it, on any node.
 */
export function shapingBroken(profile: string, before: Shaping, after: Shaping): string | null {
  const broken = Object.entries(after).flatMap(([where, now]) => {
    const was = before[where] ?? { sent: 0, accepted: 0, unshaped: 0 };
    const sent = now.sent - was.sent;
    const accepted = now.accepted - was.accepted;
    const unshaped = now.unshaped - was.unshaped;
    return unshaped === 0 && sent === accepted ? [] : [`${where}: ${unshaped} connections to the store unshaped, ${sent} sent to toxiproxy, ${accepted} accepted by it`];
  });
  return broken.length === 0 ? null : `the store was reached other than through ${profile}'s toxiproxy: ${broken.join("; ")}`;
}
