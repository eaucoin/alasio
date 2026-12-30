/** `alasio upgrade`: `up` with this version of the package's images, saying what changes; refused while a branch environment another release made exists. */
import type { KubernetesObject, V1Node, V1PodSpec } from "@kubernetes/client-node";
import { Clock, Console, Duration, Effect } from "effect";
import { Command, Flag } from "effect/cli";

import { refuseBranchesOfOtherReleases } from "../branches.ts";
import { untilHarnessesReleased } from "../bound-harnesses.ts";
import { loadConfig, type OperatorConfig, reclaims } from "../config.ts";
import { describeDisk, NoDiskForUpgrade, nodeDisks, oldImageBytes, pullNeed, shortBytes } from "../disk.ts";
import { sessionsThrough } from "../folder-sessions.ts";
import { letGoFirst } from "../folders.ts";
import { checkInstallation, imagesRun, imagesToKeep, install, installationObjects, installConfig, installedWorkloads, newImages, releaseOf } from "../install.ts";
import { hasStatus, kind, KubeApi } from "../kube/api.ts";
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
 * the plan's lines otherwise, as describeRoomPlan says them, none where the room is not known; and what becomes of the
 * folder conversations' open REPL sessions (../folder-sessions.ts), in lines too.
 */
const refusals = (config: OperatorConfig) =>
  Effect.gen(function*() {
    yield* refuseBranchesOfOtherReleases(VERSION);
    const { objects, liveGateway } = yield* checkInstallation(config);
    const plan = yield* roomForInstallation(objects, letGoFirst(liveGateway, objects));
    const sessions = yield* sessionsThrough(liveGateway, objects);
    if (plan === null) return { room: [], sessions };
    const lines = describeRoomPlan(plan);
    if (plan.added > plan.room) {
      yield* Console.log(lines.join("\n"));
      return yield* new NoRoomForUpgrade({ added: plan.added, room: plan.room });
    }
    return { room: lines, sessions };
  });

/**
 * What the images the upgrade pulls take of each node's disk, in lines (../disk.ts), refused where one would be left less than
 * its kubelet evicts pods below, unless told not to. Those only releases before the installed one ran are deleted before any is
 * pulled where alasio runs k3s on this machine, so what they hold counts as free until then (`cleared` false).
 */
const diskFor = (config: OperatorConfig, { removes, cleared, ignored }: { readonly removes: boolean; readonly cleared: boolean; readonly ignored: boolean }) =>
  Effect.gen(function*() {
    const kube = yield* KubeApi;
    const running = yield* installedWorkloads;
    const [need, disks] = yield* Effect.all([pullNeed(yield* newImages(config), imagesRun(running)), nodeDisks], { concurrency: 2 });
    const old = removes && !cleared ? yield* imagesToKeep(config, running) : null;
    const nodes = old === null ? [] : yield* kube.list<V1Node>(kind("Node"));
    const freed = nodes.reduce((sum, node) => sum + (old === null ? 0 : oldImageBytes(node, old)), 0);
    const lines = describeDisk(disks, need, freed);
    for (const disk of ignored || need.bytes === 0 ? [] : disks) {
      const short = shortBytes(disk, need.bytes, freed);
      if (short > 0) {
        yield* Console.log(lines.join("\n"));
        return yield* new NoDiskForUpgrade({ node: disk.node, need: need.bytes, available: disk.availableBytes + freed, evictsBelow: disk.evictsBelowBytes, short });
      }
    }
    return lines;
  }).pipe(Effect.catchIf((error) => error._tag === "KubeApiError" && hasStatus(403)(error), () => Effect.succeed(["the room on the nodes' disks: not seen, as this kubeconfig may not read it"])));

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
  ignoreDisk: Flag.Boolean("ignore-disk").pipe(
    Flag.withDefault(false),
    Flag.withDescription("Upgrade even where the images it pulls are estimated to leave a node's disk less free than its kubelet stops the node's pods below"),
  ),
}, ({ timeout, check, now, ignoreDisk }) =>
  Effect.gen(function*() {
    const config = yield* loadConfig;
    const target = yield* resolveTarget(config);
    if (check) {
      const disk = { removes: target._tag === "Host", cleared: false, ignored: ignoreDisk };
      const plan = yield* Effect.provide(Effect.all([refusals(config), diskFor(config, disk)]), kubeApi(target));
      const [{ room, sessions }, disks] = plan;
      return yield* Console.log([...room, ...disks, ...sessions, `alasio would upgrade ${describeTarget(target)} to ${VERSION}: it refuses nothing there now; nothing was changed.`].join("\n"));
    }
    // What it refuses, before it changes anything: on this machine before ensureCluster, of a cluster that answers (refuseFirst);
    // of one a kubeconfig reaches, which ensureCluster leaves be, here, before the install applies anything.
    // What becomes of the folders' REPL sessions is said then too.
    const refused = Effect.flatMap(refusals(config), ({ sessions }) => sessions.length > 0 ? Console.log(sessions.join("\n")) : Effect.void);
    if (target._tag === "Kubeconfig") yield* Effect.provide(refused, kubeApi(target));
    else yield* refuseFirst(target, refused, "refuse");
    // Before the new ones are pulled, as they may have left no room for them.
    yield* removeOldImages(target, config);
    const disk = diskFor(config, { removes: target._tag === "Host", cleared: true, ignored: ignoreDisk });
    yield* Effect.provide(Effect.flatMap(disk, (lines) => lines.length > 0 ? Console.log(lines.join("\n")) : Effect.void), kubeApi(target));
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
        "printing that plan, changing nothing. It says about how much of each node's disk its images take, and refuses where that would leave less free " +
        "than kubelet stops the node's pods below, unless given --ignore-disk, and how many of the folder conversations' open REPL sessions come back " +
        "whole after it, and how many from their checkpoints alone, as bayma changes; on this machine, of " +
        "a cluster it made that does not answer, it can check nothing, so refuses. Run as npx alasio@latest upgrade to upgrade " +
        "to the latest release.",
    ),
  );
