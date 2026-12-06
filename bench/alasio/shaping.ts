/**
 * Whether a run's clients of the store reached it through the profile's toxiproxy (./node.ts shapeAgents): the counts
 * the benchmark takes of how they reached it, and what they say of a run, and of the canary that proves the count of
 * what went around toxiproxy counts; how the restores of the release under test read the store; and how what shaped
 * the store is taken off the node.
 */
import { restoresByUrl } from "../../src/node-agent/names.ts";


/** Of one network namespace of a node: the connections sent to toxiproxy, those it accepted, and those that reached the store otherwise. */
export interface Counts {
  readonly sent: number;
  readonly accepted: number;
  readonly unshaped: number;
}

/** How each node's clients of the store reached it, as counted since shapeAgents put the profile between them, by node and namespace (`<node> agent`, `<node> node`). */
export interface Shaping {
  readonly [nodeAndWhere: string]: Counts;
}

/** What a run must have sent the store: through toxiproxy on an emulated profile, the node agents' saves always, and the nodes' own restores where they read the store by URLs. */
export interface Expected {
  readonly emulated: boolean;
  readonly byUrls: boolean;
}

/** The change of `where`'s counts from `before` to `after`, nothing counted where it was not before. */
const change = (before: Shaping, after: Shaping, where: string): Counts => {
  const was = before[where] ?? { sent: 0, accepted: 0, unshaped: 0 };
  const now = after[where] ?? was;
  return { sent: now.sent - was.sent, accepted: now.accepted - was.accepted, unshaped: now.unshaped - was.unshaped };
};

/**
 * Why the store was not reached as the profile shapes it between `before` and `after` (shaping's counts), or null: a
 * connection that reached the store's Service other than through toxiproxy, or toxiproxy accepting other than the
 * connections sent to it, on any node; or no connection sent to toxiproxy where the run must have sent some (`expected`),
 * as one whose counts do not count, or whose clients reached the store some other way, has none.
 */
export function shapingBroken(profile: string, before: Shaping, after: Shaping, expected: Expected): string | null {
  if (!expected.emulated) return null;
  const broken = Object.keys(after).flatMap((where) => {
    const { sent, accepted, unshaped } = change(before, after, where);
    return unshaped === 0 && sent === accepted ? [] : [`${where}: ${unshaped} connections to the store unshaped, ${sent} sent to toxiproxy, ${accepted} accepted by it`];
  });
  const sentFrom = (namespace: "agent" | "node") => Object.keys(after).filter((where) => where.endsWith(` ${namespace}`)).reduce((sum, where) => sum + change(before, after, where).sent, 0);
  if (sentFrom("agent") === 0) broken.push("no node agent sent toxiproxy a connection, as every run's saves upload through it");
  if (expected.byUrls && sentFrom("node") === 0) broken.push("no node sent toxiproxy a connection of its own, as every run's restores from the bucket read the store by URLs from there");
  return broken.length === 0 ? null : `the store was reached other than through ${profile}'s toxiproxy: ${broken.join("; ")}`;
}

/**
 * Why the canary, one connection to the store from each network namespace that toxiproxy is meant not to see, did not
 * show the count of what went around it counting, or null: each namespace's count of connections unshaped moved by
 * exactly one, and nothing sent to toxiproxy for it.
 */
export function canaryBroken(before: Shaping, after: Shaping): string | null {
  const broken = Object.keys(before).flatMap((where) => {
    const { sent, accepted, unshaped } = change(before, after, where);
    return unshaped === 1 && sent === 0 && accepted === 0 ? [] : [`${where}: ${unshaped} connections unshaped, ${sent} sent to toxiproxy, ${accepted} accepted by it`];
  });
  return broken.length === 0 ? null : `the canary's connections around toxiproxy were not counted as one each: ${broken.join("; ")}`;
}

/** How a toxiproxy's counts are read: the connections it accepted, as its log says them, and those sent to it, as the rule that sends them counts them. */
export interface CountsRead {
  readonly accepted: () => Promise<number>;
  readonly sent: () => Promise<number>;
}

/**
 * A toxiproxy's connections sent and accepted, read at once, as a connection the read falls between, sent and not yet
 * accepted, or accepted after its send was read, would make them differ: those accepted, read on either side of those
 * sent, until the three agree, within `withinMs`, pausing `pauseMs` between tries; the last read where they never do.
 */
export async function settledCounts(read: CountsRead, withinMs: number, pauseMs = 100): Promise<{ readonly sent: number; readonly accepted: number }> {
  const deadline = Date.now() + withinMs;
  for (;;) {
    const acceptedBefore = await read.accepted();
    const sent = await read.sent();
    const accepted = await read.accepted();
    if ((acceptedBefore === accepted && accepted === sent) || Date.now() >= deadline) return { sent, accepted };
    await new Promise((resolve) => setTimeout(resolve, pauseMs));
  }
}

/**
 * How the restores of `release` read the snapshots bucket where the node agents are told `since`, the first release that
 * reads by URLs (RESTORES_BY_URL_SINCE_VARIABLE): by URLs where it names one and `release` is at or past it; through the
 * agents' proxy otherwise, as the agents restore an older release.
 */
export const readPathOf = (since: string, release: string): "presigned" | "proxy" => (since !== "" && restoresByUrl(release, since) ? "presigned" : "proxy");

/**
 * The shell loop that deletes, from `chain` of `table`, every rule `comment` names, one at a time by its number, and fails
 * at once where a deletion does, rather than try it forever.
 */
export const rulesDeleted = (table: string, chain: string, comment: string): string =>
  `while n=$(iptables -t ${table} -L ${chain} --line-numbers -n | awk '/\\/\\* ${comment} \\*\\// { print $1; exit }'); [ -n "$n" ]; do iptables -t ${table} -D ${chain} "$n" || exit 1; done`;

/** `tearDown`, then `unshape`, whatever came of `tearDown`, as what shaped the store outlives the installation otherwise. */
export async function tornDown(tearDown: () => Promise<void>, unshape: () => Promise<void>): Promise<void> {
  try {
    await tearDown();
  } finally {
    await unshape();
  }
}
