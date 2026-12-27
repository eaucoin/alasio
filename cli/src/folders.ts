/**
 * The folder conversations' instances, as the command line sees and restarts them, through
 * the sandbox gateway (src/gateway/folders.ts): what `alasio status` says of each, and
 * `alasio folder restart`, which lets a conversation's instances go, saved whole, so its next
 * message makes them anew. Each asked by main's token, signed by main's own key.
 */
import { isDeepStrictEqual } from "node:util";

import type { KubernetesObject, V1ConfigMap, V1Pod } from "@kubernetes/client-node";
import { Duration, Effect, Schema } from "effect";

import { POOL_LABEL, RELEASE_HOLD_MS } from "../../src/binder/names.ts";
import { CLAUDE_HARNESS, CODEX_HARNESS, harnessDisplayName } from "../../src/harness/names.ts";
import { FOLDER_GONE_MS, FOLDER_HINT_LABEL, FOLDER_POOL, folderKey, RELEASE_VERSION_LABEL } from "../../src/gateway/names.ts";
import { MAIN_ENVIRONMENT_NAME } from "../../src/branch/names.ts";
import { callAs, type GatewayCall, GatewayUnreached } from "./gateway-calls.ts";
import { hasStatus, kind, KubeApi, type KubeApiError, refOf } from "./kube/api.ts";
import { NAMESPACE } from "./manifests/common.ts";
import { GATEWAY } from "./manifests/sandbox-gateway.ts";

/** A folder instance, as the gateway lists it. */
const FolderInstance = Schema.Struct({
  key: Schema.String,
  harness: Schema.String,
  conversation: Schema.String,
  pod: Schema.NullOr(Schema.String),
  boundAt: Schema.NullOr(Schema.String),
  lastExecAt: Schema.NullOr(Schema.String),
  failing: Schema.NullOr(Schema.Struct({ reason: Schema.String, at: Schema.String, times: Schema.Number, held: Schema.Boolean })),
});
export type FolderInstance = typeof FolderInstance.Type;
const Listed = Schema.Struct({ folders: Schema.Array(FolderInstance) });

/** Calls the gateway as main, for `key`: what it answered. */
const asMain = (key: string, method: GatewayCall["method"], path: string) => callAs(MAIN_ENVIRONMENT_NAME, key, method, path);

/** The folder instances, bound or whose last bind failed, as the gateway lists them; or why they could not be read. */
export type FolderListing = { readonly listed: readonly FolderInstance[] } | { readonly unread: string };
export const folderInstances: Effect.Effect<FolderListing, never, KubeApi> = asMain("folders", "GET", "/folders").pipe(
  Effect.flatMap(({ status, text }) => (status === 200 ? Effect.succeed(text) : Effect.fail(new GatewayUnreached({ reason: `it answered ${status}: ${text}` })))),
  Effect.flatMap((text) => Schema.decodeUnknownEffect(Schema.fromJsonString(Listed))(text)),
  Effect.map(({ folders }): FolderListing => ({ listed: folders })),
  Effect.catch((error) => Effect.succeed({ unread: error.message })),
);

/** How long ago `at` was, of `now`, as people say it: in seconds, minutes, hours, or days. */
export function ago(at: string, now: number): string {
  const seconds = Math.max(0, Math.round((now - Date.parse(at)) / 1000));
  if (seconds < 120) return `${seconds}s`;
  const minutes = Math.round(seconds / 60);
  return minutes < 120 ? `${minutes}m` : minutes < 48 * 60 ? `${Math.round(minutes / 60)}h` : `${Math.round(minutes / (24 * 60))}d`;
}

/**
 * What `alasio status` says of the folder instances `listed`, at `now`, a line each: its
 * conversation and harness; bound, to which pod, for how long, and when its bayma last ran an
 * exec, or released; and its binds' last failure, how many in a row, and whether it is held.
 * Pure, for tests.
 */
export function describeFolders(listing: FolderListing, now: number): string[] {
  if ("unread" in listing) return [`folder instances: not seen, as the sandbox gateway did not list them: ${listing.unread}`];
  if (listing.listed.length === 0) return ["folder instances: none bound"];
  return ["folder instances:", ...listing.listed.map(({ conversation, harness, pod, boundAt, lastExecAt, failing }) => {
    const of = `  ${conversation} under ${harnessDisplayName(harness === CLAUDE_HARNESS || harness === CODEX_HARNESS ? harness : null)}`;
    const bound = pod === null ? "released" : `bound to ${pod}${boundAt === null ? "" : ` for ${ago(boundAt, now)}`}, ${lastExecAt === null ? "running an exec, or none yet" : `its last exec ${ago(lastExecAt, now)} ago`}`;
    const failed = failing === null
      ? ""
      : `; its last bind failed ${ago(failing.at, now)} ago, ${failing.times} in a row${failing.held ? ", so it is bound again only as the operator asks (Retry now, or alasio folder restart)" : ""}: ${failing.reason}`;
    return `${of}: ${bound}${failed}`;
  })];
}

/**
 * Whether the folder instances' pod template the sandbox gateway's configuration of `objects`
 * gives differs from the one of `liveGateway`, the configuration the cluster's gateway runs
 * (its ConfigMap's config.json), where that has folder instances: those bound hold the template
 * they were made of, its memory's request among it, until they are let go. The release its
 * label says (RELEASE_VERSION_LABEL) is not read: a release that changes nothing else of it lets
 * none go. Pure, for tests.
 */
export function folderTemplateChanged(liveGateway: string | undefined, objects: readonly KubernetesObject[]): boolean {
  const templateOf = (config: string | undefined): unknown => {
    let template: { readonly metadata?: { readonly labels?: Readonly<Record<string, string>> } } | null;
    try {
      template = (JSON.parse(config ?? "null") as { readonly folders?: { readonly template?: typeof template } | null } | null)?.folders?.template ?? null;
    } catch {
      return null;
    }
    if (template?.metadata?.labels?.[RELEASE_VERSION_LABEL] === undefined) return template;
    const { [RELEASE_VERSION_LABEL]: _release, ...labels } = template.metadata.labels;
    return { ...template, metadata: { ...template.metadata, labels } };
  };
  const live = templateOf(liveGateway);
  if (live === null) return false;
  const gateway = objects.find(({ kind, metadata }) => kind === "ConfigMap" && metadata?.namespace === NAMESPACE && metadata.name === GATEWAY) as V1ConfigMap | undefined;
  return !isDeepStrictEqual(live, templateOf(gateway?.data?.["config.json"]));
}

/**
 * Of the cluster's pods, those an upgrade lets go before it applies the workloads
 * (releaseFolders), which the room it weighs before it changes anything counts as gone, as the
 * apply's own weighing, once they are, does: the folder instances' pods, of the folder
 * namespace of `liveGateway`, the configuration the cluster's gateway runs, where the template
 * the gateway's configuration of `objects` gives is another (folderTemplateChanged); none
 * otherwise. Pure, for tests.
 */
export function letGoFirst(liveGateway: string | undefined, objects: readonly KubernetesObject[]): ((pod: V1Pod) => boolean) | undefined {
  if (!folderTemplateChanged(liveGateway, objects)) return undefined;
  let namespace: unknown;
  try {
    namespace = (JSON.parse(liveGateway ?? "null") as { readonly folders?: { readonly namespace?: unknown } | null } | null)?.folders?.namespace;
  } catch {
    return undefined;
  }
  if (typeof namespace !== "string") return undefined;
  return ({ metadata }) => metadata?.namespace === namespace && metadata.labels?.[POOL_LABEL] === FOLDER_POOL;
}

/**
 * Lets every folder instance bound go, saved whole as it stops, as `alasio folder restart`
 * does, so the next message makes it anew, of the template the gateway then has: what an
 * upgrade runs before it applies the workloads where the folder template changes
 * (folderTemplateChanged), so an instance holds what it requests by the old template no longer,
 * through the rest of the upgrade. Each call of the gateway, its listing and each release, is
 * given `withinMs` (FOLDER_RELEASE_WITHIN_MS but for tests), as a gateway may take a call and
 * never answer it. One the gateway does not let go, or answer, in time, or a listing it does not
 * answer, is said, as a warning the upgrade shows, and the upgrade goes on.
 */
export const releaseFolders = ({ withinMs = FOLDER_RELEASE_WITHIN_MS }: { readonly withinMs?: number } = {}): Effect.Effect<void, never, KubeApi> =>
  Effect.gen(function*() {
    const within = Duration.millis(withinMs);
    const listing = yield* folderInstances.pipe(Effect.timeoutOrElse({ duration: within, orElse: () => Effect.succeed<FolderListing>({ unread: `it did not answer within ${withinMs / 1000}s` }) }));
    if ("unread" in listing) return yield* Effect.logWarning(`the folder instances were not confirmed let go before the workloads were applied, as the sandbox gateway did not list them: ${listing.unread}`);
    yield* Effect.forEach(listing.listed.filter(({ pod }) => pod !== null), ({ key, conversation, harness }) => {
      const failed = (why: string) => Effect.logWarning(`${conversation}'s folder instance under ${harness} was not confirmed let go before the workloads were applied, and may hold its old template's request until it is: ${why}`);
      return asMain(key, "POST", "/release").pipe(
        Effect.timeoutOrElse({ duration: within, orElse: () => Effect.succeed({ status: 0, text: `the sandbox gateway did not answer within ${withinMs / 1000}s` }) }),
        Effect.flatMap(({ status, text }) =>
          status === 204
            ? Effect.logInfo(`let ${conversation}'s folder instance under ${harness} go, saved, before applying the workloads, as its template changes`)
            : failed(status === 0 ? text : `the sandbox gateway answered ${status}: ${text}`)
        ),
        Effect.catch((error) => failed(error.message)),
      );
    }, { concurrency: 4, discard: true });
  });

/**
 * How long the gateway is given to answer a call of releaseFolders: as long as a release may take
 * in all, the gateway's hold first, while requests to the instance's bayma under way end
 * (RELEASE_HOLD_MS), then its wait for the instance's pod to be gone (FOLDER_GONE_MS: its
 * termination grace, as the gateway makes its pod, in which its bayma dumps its REPL sessions,
 * and the minute past it); and a minute more for the call's own way.
 */
export const FOLDER_RELEASE_WITHIN_MS = RELEASE_HOLD_MS + FOLDER_GONE_MS + 60_000;

/**
 * Lets the folder instances of `conversation` go, each harness's, saved whole as each stops,
 * so the next message makes them anew: what to say of each.
 */
export const restartFolder = (conversation: string): Effect.Effect<string[], GatewayUnreached | KubeApiError, KubeApi> =>
  Effect.forEach([CLAUDE_HARNESS, CODEX_HARNESS] as const, (harness) =>
    Effect.map(asMain(folderKey(harness, conversation), "POST", "/release"), ({ status, text }) =>
      status === 204
        ? `${harnessDisplayName(harness)}: its folder instance of ${conversation} is let go, its REPL sessions saved, its failed binds forgotten; the next message makes it anew`
        : status === 409
        ? `${harnessDisplayName(harness)}: its failed binds of ${conversation} are forgotten, but it is being started or stopped now, so it was not let go: ask again in a moment`
        : `${harnessDisplayName(harness)}: the sandbox gateway did not let it go (${status}): ${text}`));

/**
 * Deletes every folder instance's hint the sandbox gateway recorded in the folder namespace
 * `namespace` (src/gateway/folder-hints.ts), which no workload of the installation's holds, as
 * alasio is removed and keeps its namespaces: how many there were.
 */
export const forgetFolderHints = (namespace: string): Effect.Effect<number, KubeApiError, KubeApi> =>
  Effect.gen(function*() {
    const kube = yield* KubeApi;
    const hints = yield* kube.list(kind("Lease"), { namespace, labelSelector: `${FOLDER_HINT_LABEL}=true` });
    yield* Effect.forEach(hints, (lease) => kube.remove(refOf(lease)).pipe(Effect.catchIf(hasStatus(404), () => Effect.void)), { concurrency: 8, discard: true });
    return hints.length;
  });
