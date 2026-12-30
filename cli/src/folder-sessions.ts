/**
 * What becomes of folder conversations' open REPL sessions as an upgrade changes the image their
 * bayma runs from. Each folder instance is let go as its template changes, its REPL sessions'
 * processes saved whole (./folders.ts releaseFolders), and the bayma of the new image restores
 * them so where it has the runtime they are of as it was, which most releases leave most runtimes;
 * else they come back from their checkpoints, their live state and what they ran in the
 * background lost. bayma's image says each runtime's digest in a label, which alasio's agent image
 * carries on, so the two are told apart before anything is changed. A session conversation's REPL
 * sessions are saved with their whole sandbox, its image's files among it, and lose nothing.
 */
import type { KubernetesObject, V1ConfigMap, V1Pod } from "@kubernetes/client-node";
import { Effect, Option, Schema } from "effect";

import { runIn } from "./commands/common.ts";
import { kind, KubeApi } from "./kube/api.ts";
import { selectorOf } from "./kube/rollout.ts";
import { NAMESPACE, selectorLabels } from "./manifests/common.ts";
import { GATEWAY } from "./manifests/sandbox-gateway.ts";
import { labelsOf } from "./registry.ts";

/** The label of bayma's image that says each runtime's digest, as JSON. */
export const RUNTIMES_LABEL = "io.github.eaucoin.bayma.runtimes";

const Runtimes = Schema.fromJsonString(Schema.Record(Schema.String, Schema.String));

/** Of the gateway's configuration `config`, the image its folder instances' bayma runs from, and where their state is kept. */
const Folders = Schema.fromJsonString(Schema.Struct({
  folders: Schema.NullOr(Schema.Struct({
    stateRoot: Schema.String,
    template: Schema.Struct({ spec: Schema.Struct({ containers: Schema.Array(Schema.Struct({ name: Schema.String, image: Schema.String })) }) }),
  })),
}));
export function foldersOf(config: string | undefined): { readonly image: string; readonly stateRoot: string } | null {
  const decoded = Schema.decodeUnknownOption(Folders)(config);
  if (decoded._tag === "None" || decoded.value.folders === null) return null;
  const { stateRoot, template } = decoded.value.folders;
  const image = template.spec.containers.find(({ name }) => name === "bayma")?.image;
  return image === undefined ? null : { image, stateRoot };
}

/**
 * Prints, as JSON, how many open REPL sessions of each runtime the folder instances' baymas keep
 * under the state root it is given that have live state to lose: those that run, and those whose
 * processes are saved.
 */
const COUNT = `
const { readdirSync, readFileSync } = require("node:fs");
const { join } = require("node:path");
const under = (path) => { try { return readdirSync(path); } catch { return []; } };
const root = process.argv[1];
const counts = {};
for (const harness of under(root)) for (const conversation of under(join(root, harness))) {
  const sessions = join(root, harness, conversation, "sessions");
  for (const file of under(sessions)) {
    if (!file.endsWith(".json")) continue;
    try {
      const { runtimeId, status, closed, durabilityMode, processSnapshot } = JSON.parse(readFileSync(join(sessions, file), "utf8"));
      if (closed || durabilityMode !== "checkpointed" || !(processSnapshot || String(status).startsWith("live"))) continue;
      counts[runtimeId] = (counts[runtimeId] ?? 0) + 1;
    } catch {}
  }
}
console.log(JSON.stringify(counts));
`;
const Counts = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Number));

/**
 * The images of bayma 0.15.19, whose label says no digests: its own, as alasio's folder instances
 * ran it, and the agent image of alasio 10.0.43; and its runtimes' digests.
 */
const UNLABELLED = /\/bayma:0\.15\.19(@|$)|\/alasio-agent:10\.0\.43(@|$)/u;
const UNLABELLED_RUNTIMES: Readonly<Record<string, string>> = {
  bun: "0ccf4ff197dc38cfa8e6d6babf08fccba290ff40cdde3de1389fec034f7977fb",
  python: "a40355446a24ef78fcd901d85affa674d7cd7dfdd9c6340f8b3eeb7e525b1c08",
  "dotnet-script": "c03685006478263ccab4c1a96cffc48294bc69e917771a71fbc6d39ddf628b21",
  rust: "a6723ce7aed65322db42ad0848c38d2a012788d19609eb54763c731aa178b037",
  c: "474041ea5b7e2c23687c06b58e2b8c396ee1a8f44b2906e6757c784c09f57dad",
  cpp: "474041ea5b7e2c23687c06b58e2b8c396ee1a8f44b2906e6757c784c09f57dad",
  lean: "b4e2b41a4074868363e2ae0be5b4d3c5c419e2d800ad93d25cb1461f305f5763",
  go: "fd4225cc8bd721ce82b1a2fed0a046e3480b07a6983f7f22757daf0999d458aa",
};

/** What `labels`, those of `image`, say of its runtimes: each one's digest; null where they do not, and it is none known. Pure, for tests. */
export const runtimesIn = (image: string, labels: Readonly<Record<string, string>>): Readonly<Record<string, string>> | null =>
  Option.getOrElse(Schema.decodeUnknownOption(Runtimes)(labels[RUNTIMES_LABEL]), () => (UNLABELLED.test(image) ? UNLABELLED_RUNTIMES : null));

/** `counts`, by runtime, as said: how many in all, and of each. */
const saidCounts = (counts: Readonly<Record<string, number>>): string => Object.entries(counts).sort(([a], [b]) => a.localeCompare(b)).map(([runtime, count]) => `${count} ${runtime}`).join(", ");

/**
 * What the upgrade does to the folders' open REPL sessions, `counts` of them of each runtime, as
 * bayma's image changes from one of the runtimes `before` to one of `after`, each by its digest;
 * null where an image does not say. Pure, for tests.
 */
export function describeSessions(counts: Readonly<Record<string, number>>, before: Readonly<Record<string, string>> | null, after: Readonly<Record<string, string>> | null): string[] {
  const all = Object.values(counts).reduce((sum, count) => sum + count, 0);
  if (all === 0) return [];
  const are = (count: number) => `${count} open REPL session${count === 1 ? "" : "s"}`;
  const lost = "lose their live state, and what they run in the background, coming back from their checkpoints alone, as each is told when it next runs";
  if (before === null || after === null) {
    return [`bayma changes, and which of the folder conversations' ${are(all)} (${saidCounts(counts)}) the new one brings back whole could not be told: any it does not ${lost}`];
  }
  const changed = Object.fromEntries(Object.entries(counts).filter(([runtime]) => before[runtime] === undefined || before[runtime] !== after[runtime]));
  const losing = Object.values(changed).reduce((sum, count) => sum + count, 0);
  if (losing === 0) return [`bayma changes, and the folder conversations' ${are(all)} come back whole`];
  return [`bayma changes: of the folder conversations' ${are(all)}, ${losing} (${saidCounts(changed)}) ${lost}${losing < all ? "; the others come back whole" : ""}`];
}

/**
 * What the upgrade to the installation of `objects` does to the folders' open REPL sessions, as describeSessions says it, the
 * cluster's gateway running with `liveGateway`; none where their image is the same, there are none, or they cannot be counted.
 */
export const sessionsThrough = (liveGateway: string | undefined, objects: readonly KubernetesObject[]): Effect.Effect<readonly string[], never, KubeApi> =>
  Effect.gen(function*() {
    const live = foldersOf(liveGateway);
    const next = foldersOf((objects.find(({ kind: of, metadata }) => of === "ConfigMap" && metadata?.namespace === NAMESPACE && metadata.name === GATEWAY) as V1ConfigMap | undefined)?.data?.["config.json"]);
    if (live === null || next === null || live.image === next.image) return [];
    const kube = yield* KubeApi;
    const [agent] = (yield* kube.list<V1Pod>(kind("Pod"), { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("node-agent")) })).filter(({ status }) => status?.phase === "Running");
    if (agent === undefined) return [];
    // As the node's own processes see it, as the node agent does.
    const { stdout } = yield* runIn({ namespace: NAMESPACE, pod: agent.metadata?.name ?? "", container: "node-agent" }, ["node", "-e", COUNT, `/proc/1/root${live.stateRoot}`]);
    const counts = yield* Schema.decodeUnknownEffect(Counts)(stdout.trim());
    if (Object.keys(counts).length === 0) return [];
    const runtimesOf = (image: string) => labelsOf(image).pipe(Effect.orElseSucceed(() => ({})), Effect.map((labels) => runtimesIn(image, labels)));
    const [before, after] = yield* Effect.all([runtimesOf(live.image), runtimesOf(next.image)], { concurrency: 2 });
    return describeSessions(counts, before, after);
  }).pipe(Effect.catch((error) => Effect.succeed([`what becomes of the folder conversations' open REPL sessions could not be told: ${error.message}`])));
