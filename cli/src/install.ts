/**
 * Installing alasio from the operator's config: its install configuration, with the
 * Secrets alasio names as the cluster has them, made into its objects (its namespace,
 * which its Secrets are in before anything else of it is, and its manifests), checked
 * against the cluster's autoscalers, its object store's layout and scale, Neon's storage
 * (./neon-storage.ts), and the objects the cluster has, applied, and waited for; main's route
 * given the webhook intake before it starts, and main's bot registered with Telegram once it
 * serves it (./webhook.ts).
 */
import type { KubernetesObject, V1Namespace } from "@kubernetes/client-node";
import { Effect, Result, Schema } from "effect";

import { type ApiServer, readApiServer } from "./api-server.ts";
import { gvisorReleases as gvisorReleasesOf, NODE_PINS } from "./cluster/node.ts";
import { digestsIn, FORMER_REPOSITORIES, repositoryOf } from "./cluster/old-images.ts";
import { installConfigOf, type OperatorConfig, OperatorConfigError, targetKind } from "./config.ts";
import { folderTemplateChanged, releaseFolders } from "./folders.ts";
import { type BaselineDecision, decideCpuBaseline, recordedBaseline, sameBaseline, surveyCpu } from "./cpu-baseline.ts";
import { clusterReleases } from "./kept-releases.ts";
import { describeRef, hasStatus, kind, KubeApi, type KubeApiError, refOf } from "./kube/api.ts";
import { type ApplyError, applyInstallation, installed, labelled, WORKLOADS } from "./kube/apply.ts";
import { type AutoscalerMismatch, checkAutoscalers } from "./kube/autoscalers.ts";
import { checkObjectStoreLayout, checkObjectStoreScale, type ObjectStoreScaleRefused } from "./kube/object-store-scale.ts";
import type { NotReadyInTime, RolloutFailed, WaitOptions } from "./kube/rollout.ts";
import type { CpuBaseline, Kept } from "./manifests/alasio.ts";
import { labels, NAMESPACE, RELEASE } from "./manifests/common.ts";
import { mountServices as mountServicesOf } from "./manifests/sandbox-gateway.ts";
import type { InstallConfig } from "./manifests/config.ts";
import { type Carried, carriedFrom, manifests, NOTHING_CARRIED } from "./manifests/index.ts";
import { checkNeonStorage, type PageserversLowered, type ShardsLowered, type StorageDatabaseUnread, type StorageUnverified } from "./neon-storage.ts";
import { botChecksum, ensureBotChecksumKey, readBotChecksumKey, readClaudeToken, readTelegramBot, type TelegramBot } from "./secrets.ts";
import type { TelegramBotApi, WebhookError } from "./telegram.ts";
import { ensureRoute, registerBot, type WebhookNotServing } from "./webhook.ts";

/** alasio's namespace. */
const NAMESPACE_OBJECT: V1Namespace = { apiVersion: "v1", kind: "Namespace", metadata: { name: NAMESPACE, labels: labels("alasio") } };

/** The UIDs of the Services `names` of alasio's namespace, as the nodes' mount reaches them by address (../manifests/sandbox-gateway.ts mountServices), each by its name, null where it is not there. */
export const readMountServices = (names: readonly string[]) =>
  Effect.gen(function*() {
    const api = yield* KubeApi;
    const read = yield* Effect.forEach(names, (name) => Effect.map(api.get({ ...kind("Service"), namespace: NAMESPACE, name }), (service) => [name, service?.metadata?.uid ?? null] as const));
    return Object.fromEntries(read) as Kept["mountServices"];
  });

/** The objects of the installation `config` describes, with what it carries forward from the one it replaces. */
export function installationObjects(config: InstallConfig, carried: Carried = NOTHING_CARRIED): readonly KubernetesObject[] {
  return [NAMESPACE_OBJECT, ...manifests(config, carried)];
}

/** The images every pod spec in `objects` names, wherever its kind keeps it. */
const imagesIn = (objects: readonly KubernetesObject[]): ReadonlySet<string> => {
  const images = new Set<string>();
  const read = (value: unknown): void => {
    if (typeof value !== "object" || value === null) return;
    for (const [field, held] of Object.entries(value)) {
      if (field === "image" && typeof held === "string") images.add(held);
      else read(held);
    }
  };
  for (const object of objects) read("spec" in object ? object.spec : undefined);
  return images;
};

/**
 * The images the installation `config` describes runs that no workload the cluster has of it does,
 * but for those its Jobs alone run, which are gone from the cluster once run: none where they cannot be told, which the apply
 * says itself.
 */
export const newImages = (config: OperatorConfig): Effect.Effect<readonly string[], never, KubeApi> =>
  Effect.gen(function*() {
    const running = imagesIn(yield* installedWorkloads);
    return [...imagesIn(installationObjects(yield* installConfig(config)).filter((object) => object.kind !== "Job"))].filter((image) => !running.has(image)).sort();
  }).pipe(Effect.catch(() => Effect.succeed([])));

/** The images `workloads` run, each once. */
export const imagesRun = (workloads: readonly KubernetesObject[]): readonly string[] => [...imagesIn(workloads)];

/** The release of alasio the installation's `workloads` are of, as alasio's own says; null where it is not among them. */
export const releaseOf = (workloads: readonly KubernetesObject[]): string | null =>
  workloads.find((object) => object.kind === "Deployment" && object.metadata?.name === RELEASE)?.metadata?.labels?.["app.kubernetes.io/version"] ?? null;

/** The workloads the cluster has of the installation, of every kind that names images and is kept. */
export const installedWorkloads: Effect.Effect<KubernetesObject[], KubeApiError, KubeApi> = installed([...WORKLOADS, "CronJob" as const].map(kind));

/**
 * The repositories whose images an upgrade to the installation `config` describes deletes the old ones of, and the digests it
 * keeps (./cluster/old-images.ts), of the workloads `before` it replaces: the repositories of its own images, of those it
 * replaces and of those releases before ran; and the digests of its own, of those it replaces, and of those any
 * workload or pod of the cluster names, whoever's.
 */
export const imagesToKeep = (config: OperatorConfig, before: readonly KubernetesObject[]): Effect.Effect<{ readonly repositories: readonly string[]; readonly keep: readonly string[] }, KubeApiError | OperatorConfigError, KubeApi> =>
  Effect.gen(function*() {
    const kube = yield* KubeApi;
    const ours = [...installationObjects(yield* installConfig(config)), ...before];
    const named = yield* Effect.forEach([...WORKLOADS, "CronJob", "Job", "Pod"] as const, (name) => kube.list(kind(name)));
    return { repositories: [...new Set([...[...imagesIn(ours)].map(repositoryOf), ...FORMER_REPOSITORIES])].sort(), keep: digestsIn([ours, named]).sort() };
  });

/** alasio's namespace, applied as the installation's, so its Secrets can be written before the rest of it is. */
export const applyNamespace: Effect.Effect<void, KubeApiError, KubeApi> = Effect.flatMap(KubeApi, (kube) => kube.apply(labelled(NAMESPACE_OBJECT))).pipe(
  Effect.asVoid,
);

/** The configuration names no address for Telegram to deliver to. */
export class PublicAddressNotSet extends Schema.TaggedError<PublicAddressNotSet>()("PublicAddressNotSet", {}) {
  override get message(): string {
    return "install.webhook.publicAddress is not set: the address Telegram delivers the bot's updates to, which the webhook intake's certificate is made for; alasio init asks for it";
  }
}

/** The bot's Secret allows no user: alasio would answer no one, as it admits no one by default. */
export class NoUserAllowed extends Schema.TaggedError<NoUserAllowed>()("NoUserAllowed", {}) {
  override get message(): string {
    return "the bot allows no Telegram user (alasio-telegram's allowedUserIds is empty), and alasio admits no one but those it allows: alasio init --allowed-user-ids gives it them";
  }
}

/** The cluster has no bot's Secret: alasio has not been given its bot. */
export class BotNotSet extends Schema.TaggedError<BotNotSet>()("BotNotSet", {}) {
  override get message(): string {
    return "alasio has no Telegram bot in this cluster yet: alasio init gives it one";
  }
}

/** The install configuration of `config`, which names Claude Code's Secret when the cluster has it. */
export const installConfig = Effect.fnUntraced(function*(config: OperatorConfig): Effect.fn.Return<InstallConfig, KubeApiError | OperatorConfigError, KubeApi> {
  const claude = (yield* readClaudeToken) !== null;
  const install = installConfigOf(config.install, { claude, target: targetKind(config.target) });
  if (Result.isFailure(install)) return yield* new OperatorConfigError({ path: config.path, reason: install.failure });
  return install.success;
});

/**
 * What an installation came to: its bot, whether Claude Code has a token, where sessions are
 * snapshotted their CPU baseline, whether what is to reach the API server alone reaches any
 * address, as where the API server is could not be read, and, where it runs degraded, the
 * workloads that wait for room alone, each cheap to make again, why each waits (./kube/rollout.ts
 * awaitRunning).
 */
export interface Installed {
  readonly bot: TelegramBot;
  readonly claude: boolean;
  readonly cpuBaseline: BaselineDecision | null;
  readonly apiServerUnconfined: boolean;
  readonly waitsForRoom: readonly string[];
}

/** Whether the installation `settings` confines what reaches its API server to it, by NetworkPolicies, but could not, as `apiServer` was not read. */
export const apiServerUnconfined = (settings: InstallConfig, apiServer: ApiServer | null): boolean =>
  apiServer === null && settings.networkPolicies.enabled;

/** An object the cluster has that cannot take this release's of it, and why, as a dry run of its apply said. */
const Refusal = Schema.Struct({ object: Schema.String, reason: Schema.String });

/**
 * The cluster has objects of the installation that cannot take this release's of them, as
 * applying each as a dry run said, all of them told at once: nothing is applied, as one
 * refused midway would leave the installation half of one release, half of the other.
 */
export class ObjectRefused extends Schema.TaggedError<ObjectRefused>()("ObjectRefused", { refused: Schema.NonEmptyArray(Refusal) }) {
  override get message(): string {
    const [first, ...more] = this.refused;
    return more.length === 0
      ? `the cluster's ${first.object} cannot take this release's of it (${first.reason}), so alasio applies nothing`
      : `the cluster's objects cannot take this release's of them, so alasio applies nothing:\n${this.refused.map(({ object, reason }) => `  ${object}: ${reason}`).join("\n")}`;
  }
}

/**
 * Refuses `objects` where the cluster has any that cannot take this release's of it, each
 * applied as a dry run, every one refused told at once. A Job, whose pod template cannot
 * change, is left out: it is run afresh, one of its name deleted first (./kube/apply.ts).
 */
const checkApplicable = (objects: readonly KubernetesObject[]): Effect.Effect<void, KubeApiError | ObjectRefused, KubeApi> =>
  Effect.flatMap(KubeApi, (kube) =>
    Effect.forEach(objects.filter(({ kind }) => kind !== "Job"), (object) => {
      const ref = refOf(object);
      return Effect.flatMap(kube.get(ref), (live) =>
        live
          ? kube.dryApply(labelled(object)).pipe(
            Effect.as(null),
            Effect.catchIf(hasStatus(422), (error) => Effect.succeed({ object: describeRef(ref), reason: error.reason })),
          )
          : Effect.succeed(null));
    }, { concurrency: 8 }).pipe(
      Effect.flatMap((each) => {
        const refused = each.filter((refusal) => refusal !== null).sort((a, b) => a.object.localeCompare(b.object));
        const [first, ...more] = refused;
        return first === undefined ? Effect.void : Effect.fail(new ObjectRefused({ refused: [first, ...more] }));
      }),
    ));

/** The installation `config` describes, as checkInstallation finds it, with what its objects carry forward. */
interface Checked {
  readonly bot: TelegramBot;
  readonly settings: InstallConfig;
  readonly objects: readonly KubernetesObject[];
  /** The sandbox gateway's configuration the cluster runs, as its ConfigMap holds it, which carries its pools' templates before the current ones and the CPU baseline they hold sessions to. */
  readonly liveGateway: string | undefined;
  readonly recorded: CpuBaseline;
  /** The releases the cluster keeps, as its RuntimeClasses say, which the sessions' snapshots restore with. */
  readonly gvisorReleases: readonly string[];
  /** The checksum of the bot's Secret alasio's pod carries (../secrets.ts botChecksum), null where the Secret has no key for it yet. */
  readonly checksum: string | null;
  /** Where the cluster's API server is, null where it cannot be read (./api-server.ts). */
  readonly apiServer: ApiServer | null;
  /** The UIDs of the Services the nodes' mount reaches by address, as the cluster has them before this up (Kept mountServices). */
  readonly mountServices: Kept["mountServices"];
}

/**
 * The installation `config` describes, with its bot, refused where applying it would not do:
 * with no bot set, or one that allows no user, with no address for Telegram to deliver to,
 * against the cluster's own autoscalers, its object store's layout and scale, or Neon's
 * storage (./neon-storage.ts), or where an object the cluster has cannot take this release's
 * of it. Its objects carry forward what the installation they replace recorded.
 */
export const checkInstallation = Effect.fnUntraced(function*(
  config: OperatorConfig,
  wait?: WaitOptions,
): Effect.fn.Return<
  Checked,
  KubeApiError | NotReadyInTime | RolloutFailed | AutoscalerMismatch | ObjectStoreScaleRefused | BotNotSet | NoUserAllowed | PublicAddressNotSet | OperatorConfigError | PageserversLowered | ShardsLowered | StorageDatabaseUnread | StorageUnverified | ObjectRefused,
  KubeApi
> {
  const bot = yield* readTelegramBot;
  if (!bot) return yield* new BotNotSet();
  if (bot.allowedUserIds.length === 0) return yield* new NoUserAllowed();
  const settings = yield* installConfig(config);
  if (!settings.webhook.publicAddress) return yield* new PublicAddressNotSet();
  const { liveGateway, baseline: recorded } = yield* recordedBaseline;
  const gvisorReleases = yield* clusterReleases(gvisorReleasesOf(NODE_PINS));
  // None where the bot's Secret has no key for it yet, as up gives it one before it checks (ensureBotChecksumKey).
  const key = yield* readBotChecksumKey;
  const checksum = key === null ? null : botChecksum(bot, key);
  const apiServer = yield* readApiServer;
  const mountServices = yield* readMountServices(mountServicesOf(settings));
  const objects = installationObjects(settings, carriedFrom(settings, { cpuBaseline: recorded, gvisorReleases, botChecksum: checksum, apiServer, mountServices }, liveGateway));
  yield* checkAutoscalers(objects, settings);
  yield* checkObjectStoreLayout(objects);
  yield* checkObjectStoreScale(objects);
  yield* checkNeonStorage(settings, wait);
  yield* checkApplicable(objects);
  return { bot, settings, objects, liveGateway, recorded, gvisorReleases, checksum, apiServer, mountServices };
});

/**
 * Applies the installation `config` describes, once its bot is set, waits until it runs,
 * and has Telegram deliver main's bot's updates to it. Where the folder instances' template
 * changes, the bound ones are let go, saved, before any workload is applied. It holds sessions, which are
 * snapshotted, to the CPU baseline it recorded before, then to the one the node agents' pods
 * then say (./cpu-baseline.ts), applied again where that differs.
 */
export const install = Effect.fnUntraced(function*(
  config: OperatorConfig,
  options: WaitOptions,
): Effect.fn.Return<
  Installed,
  ApplyError | AutoscalerMismatch | ObjectStoreScaleRefused | BotNotSet | NoUserAllowed | PublicAddressNotSet | OperatorConfigError | PageserversLowered | ShardsLowered | StorageDatabaseUnread | StorageUnverified | ObjectRefused | WebhookNotServing | WebhookError,
  KubeApi | TelegramBotApi
> {
  yield* ensureBotChecksumKey;
  const { bot, settings, objects, liveGateway, recorded, gvisorReleases, checksum, apiServer, mountServices } = yield* checkInstallation(config, options);
  const route = yield* ensureRoute("main", bot.allowedUserIds);
  // The folder instances let go, saved, before the workloads are applied where their template changes, so none holds the
  // memory the old one requests while the workloads roll beside it (./folders.ts releaseFolders).
  const waits = yield* applyInstallation(objects, options, folderTemplateChanged(liveGateway, objects) ? { beforeWorkloads: releaseFolders() } : {});
  yield* registerBot(settings, "main", bot, route, options);
  const installed = { bot, claude: settings.alasio.claude.existingSecret !== "", apiServerUnconfined: apiServerUnconfined(settings, apiServer) };
  const decision = decideCpuBaseline(yield* surveyCpu, recorded);
  // Carried from the installation before this one, as the first apply carried it.
  const again = sameBaseline(decision.baseline, recorded)
    ? null
    : yield* applyInstallation(installationObjects(settings, carriedFrom(settings, { cpuBaseline: decision.baseline, gvisorReleases, botChecksum: checksum, apiServer, mountServices }, liveGateway)), options);
  return { ...installed, cpuBaseline: decision, waitsForRoom: again ?? waits };
});
