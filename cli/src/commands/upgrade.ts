/** `alasio upgrade`: `up` with this version of the package's images, saying what changes; refused while a branch environment another release made exists. */
import type { KubernetesObject, V1PodSpec } from "@kubernetes/client-node";
import { Clock, Console, Duration, Effect } from "effect";
import { Command, Flag } from "effect/cli";

import { refuseBranchesOfOtherReleases } from "../branches.ts";
import { untilHarnessesReleased } from "../bound-harnesses.ts";
import { loadConfig, type OperatorConfig, reclaims } from "../config.ts";
import { letGoFirst } from "../folders.ts";
import { checkInstallation, install, installationObjects, installConfig, installedWorkloads, newImages, releaseOf } from "../install.ts";
import { roomForInstallation } from "../kube/apply.ts";
import { splitPolicies } from "../kube/policies.ts";
import { describeRoomPlan, NoRoomForUpgrade } from "../kube/room.ts";
import { VERSION } from "../release.ts";
import { describeTarget, kubeApi, resolveTarget } from "../target.ts";
import { timeoutFlag, waitOptions } from "./common.ts";
import { announce, ensureCluster, ensureSwap, refuseFirst, removeOldImages } from "./up.ts";

const WORKLOADS = ["Deployment", "StatefulSet", "CronJob"] as const;

/** A workload's pod spec, wherever its kind keeps it. */
type Workload = KubernetesObject & { spec?: { template?: { spec?: V1PodSpec }; jobTemplate?: { spec?: { template?: { spec?: V1PodSpec } } } } };

/** The images each workload of `objects` runs, by its name. */
function imagesOf(objects: readonly KubernetesObject[]): ReadonlyMap<string, string> {
  return new Map(
    objects
      .filter((object) => WORKLOADS.some((name) => name === object.kind))
      .map((object) => {
        const { spec } = object as Workload;
        const pod = spec?.template?.spec ?? spec?.jobTemplate?.spec?.template?.spec;
        const images = [...(pod?.initContainers ?? []), ...(pod?.containers ?? [])].map(({ image }) => image ?? "");
        return [object.metadata?.name ?? "", [...new Set(images)].join(", ")] as const;
      }),
  );
}

/** What changes from the images `before` to those `after`, one line a workload, with the version of alasio's own. */
function imageChanges(before: { readonly version: string | null; readonly images: ReadonlyMap<string, string> }, after: ReadonlyMap<string, string>): string[] {
  if (before.version === null) return [`alasio is not installed yet: installing ${VERSION}`];
  const changed = [...after].filter(([name, images]) => before.images.get(name) !== images);
  if (changed.length === 0) return [`alasio ${before.version} already runs this version's images; applying it again`];
  return [
    before.version === VERSION ? `alasio ${VERSION}, with other images:` : `alasio ${before.version} → ${VERSION}:`,
    ...changed.map(([name, images]) => `  ${name}: ${before.images.get(name) ?? "(new)"} → ${images}`),
  ];
}

/**
 * What an upgrade to this version refuses: a branch environment another release made, what applying alasio refuses, or
 * workloads that would ask more room than the nodes have unrequested as they roll (../kube/room.ts), the folder instances
 * it lets go first counted as gone (../folders.ts letGoFirst), and, where that is short, Grafana and the lake's readers
 * too, as the apply then lets them go until the rest have rolled (../kube/room.ts letGoForRoomOf), its plan printed then:
 * the plan's lines otherwise, as describeRoomPlan says them, none where the room is not known.
 */
const refusals = (config: OperatorConfig) =>
  Effect.gen(function*() {
    yield* refuseBranchesOfOtherReleases(VERSION);
    const { objects, liveGateway } = yield* checkInstallation(config);
    const plan = yield* roomForInstallation(objects, letGoFirst(liveGateway, objects));
    if (plan === null) return [];
    const lines = describeRoomPlan(plan);
    if (plan.added > plan.room) {
      yield* Console.log(lines.join("\n"));
      return yield* new NoRoomForUpgrade({ added: plan.added, room: plan.room });
    }
    return lines;
  });

export const upgrade = Command.make("upgrade", {
  timeout: timeoutFlag,
  check: Flag.Boolean("check").pipe(
    Flag.withDefault(false),
    Flag.withDescription("Check only, changing nothing, that alasio would upgrade: fail with what it would refuse, if anything"),
  ),
  now: Flag.Boolean("now").pipe(
    Flag.withDefault(false),
    Flag.withDescription(
      "Where the upgrade stops the cluster's pods, as one to another release of k3s may, stop them without waiting for the conversations' harnesses to be released: each turn running is ended, and run again on a harness of its own",
    ),
  ),
}, ({ timeout, check, now }) =>
  Effect.gen(function*() {
    const config = yield* loadConfig;
    const target = yield* resolveTarget(config);
    if (check) {
      const plan = yield* Effect.provide(refusals(config), kubeApi(target));
      return yield* Console.log([...plan, `alasio would upgrade ${describeTarget(target)} to ${VERSION}: it refuses nothing there now; nothing was changed.`].join("\n"));
    }
    // What it refuses, before it changes anything: on this machine before ensureCluster, of a cluster that answers (refuseFirst);
    // of one a kubeconfig reaches, which ensureCluster leaves be, here, before the install applies anything.
    if (target._tag === "Kubeconfig") yield* Effect.provide(Effect.asVoid(refusals(config)), kubeApi(target));
    else yield* refuseFirst(target, Effect.asVoid(refusals(config)), "refuse");
    // Before the new ones are pulled, as they may have left no room for them.
    yield* removeOldImages(target, config);
    // A harness bound on the cluster is released before its pod stops, where the restart may stop it, unless told not to wait.
    yield* ensureCluster(target, {
      images: newImages(config),
      beforeRestart: ({ stopsPods }) => Effect.andThen(splitPolicies, stopsPods && !now ? untilHarnessesReleased(waitOptions(timeout)) : Effect.void),
    });
    // The install's deadline, from when its waits start: what the API server is too busy for asked again until then at most.
    const busyUntil = (yield* Clock.currentTimeMillis) + Duration.toMillis(timeout);
    yield* Effect.provide(
      Effect.gen(function*() {
        const running = yield* installedWorkloads;
        const version = releaseOf(running);
        const desired = installationObjects(yield* installConfig(config));
        yield* Console.log(imageChanges({ version, images: imagesOf(running) }, imagesOf(desired)).join("\n"));
        yield* refuseBranchesOfOtherReleases(VERSION);
        yield* announce(target, yield* install(config, waitOptions(timeout)));
      }),
      kubeApi(target, { busyUntil }),
    );
    yield* ensureSwap(target, reclaims(config));
  })).pipe(
    Command.withShortDescription("Upgrade alasio to this version"),
    Command.withDescription(
      "Does what alasio up does, with the images this version of alasio's package pins, after saying which images change " +
        "and from which version of alasio, and, for k3s on this machine, with the k3s, gVisor and stargz-snapshotter it pins, saying which it " +
        "installs in place of which. It downloads those and pulls the images alasio runs next first, while alasio serves on; k3s restarted " +
        "leaves the cluster's pods running, and the turns in them. Where they may stop, as k3s of another release is installed, or a node in " +
        "Docker made anew, it first has each idle conversation's harness released, and waits for those that run a turn, for --timeout at most, " +
        "unless given --now, which ends the turns they run, each run again on a harness of its own. It upgrades main alone, and refuses while a branch environment another release of alasio " +
        "made exists, which would not run on what it changes: delete each first, and make it again once upgraded. What it refuses " +
        "it refuses before it changes anything, the room its workloads would ask as they roll among it, more than the nodes have " +
        "unrequested, printing then what each would ask and the room before and after it; where they are short of room without them, " +
        "it lets Grafana and the lake's readers go first, their dashboards and alerts away until the rest have rolled and they are put back, " +
        "as its plan says; on k3s on this machine, before it pulls any image, it deletes those only releases before the one it replaces ran, " +
        "which makes room for its own, keeping those of the one it replaces and any image anything on the cluster runs or names; with --check it checks for that alone, " +
        "printing that plan, changing nothing; on this machine, of " +
        "a cluster it made that does not answer, it can check nothing, so refuses. Run as npx alasio@latest upgrade to upgrade " +
        "to the latest release.",
    ),
  );
