/**
 * Applying an installation of alasio: its objects, every one labelled as the
 * installation's, server-side applied as alasio in the order what runs needs them: CRDs,
 * waited for until established; the admission policies; namespaces, and the cluster's classes
 * of pods; what pods run as and with, and where the API server
 * reaches its extensions (APIServices, webhooks); Jobs, each run to completion afresh
 * (the Neon setup, which makes the Secrets the stack mounts); once each policy of pods holds
 * them as applied, the workloads: those applied first (APPLIED_FIRST_ANNOTATION), waited for
 * until ready, then the rest; each that rolls with what it reads (ROLLS_WITH_CONFIG_ANNOTATION)
 * given the checksum of the ConfigMaps and Secrets it reads as they are then, and each whose pods
 * a release before labelled with its version kept so where that alone would replace them; each that names
 * others of them it waits for (APPLIED_AFTER_ANNOTATION) applied only once those are ready,
 * and each that names DaemonSets (APPLIED_ONCE_ROLLED_ANNOTATION) once those have rolled on the
 * Ready nodes they run a pod on, or ROLLED_WAIT has passed; then what
 * scales and sizes them, for KEDA and VPA, whose CRDs are established by then, with what
 * KEDA's scalers authenticate as. What the
 * installation had and no longer has is deleted, but for what holds data, and its
 * workloads are waited for until they run; a scaler it no longer has goes first, before the
 * workloads it scaled are applied.
 *
 * Removing it deletes what it has, by its label, but for what holds data unless that goes
 * too. What a controller of the installation holds with a finalizer (KEDA's ScaledObjects)
 * is deleted first, and waited for, while the controller runs to let go of it, or let go of
 * here where it has not within a minute, as it does not run.
 */
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";

import type { KubernetesObject, V1ConfigMap, V1Container, V1DaemonSet, V1Deployment, V1Pod, V1PodSpec, V1Secret, V1StatefulSet } from "@kubernetes/client-node";
import { Clock, Duration, Effect, Schedule, Schema } from "effect";

import { POLICY_PROBE_ANNOTATION, POLICY_PROBE_POD_ANNOTATION, POLICY_REVISION_ANNOTATION, type PolicyProbe, probeRefusal } from "../manifests/admission.ts";
import {
  APPLIED_AFTER_ANNOTATION,
  APPLIED_FIRST_ANNOTATION,
  APPLIED_ONCE_ROLLED_ANNOTATION,
  CONFIG_READ_ANNOTATION,
  RELEASE,
  ROLLS_WITH_CONFIG_ANNOTATION,
  VERSION_LABEL,
} from "../manifests/common.ts";
import { describeRef, FIELD_MANAGER, hasStatus, type Kind, kind, type KindName, KubeApi, type KubeApiError, type ObjectRef, refOf } from "./api.ts";
import { atNone, awaitPlatformRoom, letGoForRoomOf, makeRollPlan, type NoRoomForPlatform, type RoomPlan, roomPlanOf, STAMPED, withTemplateHash } from "./room.ts";
import { awaitGone, awaitReady, awaitRolled, awaitRunning, type NotReadyInTime, podSelectorOf, type RolloutFailed, selectorOf, type WaitOptions } from "./rollout.ts";

/** The label every object of an installation carries, whose value is the installation: what prune and removal find its objects by. */
const INSTALLATION_LABEL = "alasio.dev/installation";
/** The installation's objects, as a label selector. */
export const INSTALLATION_SELECTOR = selectorOf({ [INSTALLATION_LABEL]: RELEASE });

/** The kinds alasio makes, in the order it applies them; each phase's objects are applied together. */
const PHASES: readonly (readonly KindName[])[] = [
  ["CustomResourceDefinition"],
  // The admission policies before the namespaces, as a sessions' or the folders' namespace
  // admits privileged pods, which the policies alone hold to their templates.
  ["ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding"],
  ["Namespace", "PriorityClass"],
  [
    "ServiceAccount",
    "ClusterRole",
    "ClusterRoleBinding",
    "Role",
    "RoleBinding",
    "ConfigMap",
    "PersistentVolumeClaim",
    "Service",
    "NetworkPolicy",
    "PodDisruptionBudget",
    "APIService",
    "MutatingWebhookConfiguration",
    "ValidatingWebhookConfiguration",
  ],
  ["Job"],
  ["Deployment", "StatefulSet", "DaemonSet", "CronJob"],
  ["TriggerAuthentication", "ScaledObject", "VerticalPodAutoscaler"],
];

/** The phase of PHASES `object` is applied in, by its index; -1 where none applies it. */
const phaseOf = (object: KubernetesObject): number => PHASES.findIndex((phase) => phase.some((name) => name === object.kind));

/** The kinds alasio makes, in the order it applies them. */
const MADE_KINDS: readonly Kind[] = PHASES.flat().map(kind);

/** The kinds of the workloads alasio waits for until they run. */
export const WORKLOADS: readonly KindName[] = ["Deployment", "StatefulSet", "DaemonSet"];

/**
 * What holds data, which neither a prune nor a removal deletes unless asked to: volumes'
 * claims, the namespaces (with alasio's Secrets), and CRDs, whose deletion deletes every
 * object of theirs.
 */
const HOLDS_DATA: ReadonlySet<string> = new Set(["PersistentVolumeClaim", "Namespace", "CustomResourceDefinition"]);

/** Whether `ref` holds data (HOLDS_DATA). */
const holdsData = (ref: ObjectRef): boolean => HOLDS_DATA.has(ref.kind);

/** What a controller of the installation finalizes: KEDA lets go of a ScaledObject once it has stopped scaling it. */
const FINALIZED: ReadonlySet<string> = new Set(["ScaledObject"]);

/** The kinds of FINALIZED. */
const FINALIZED_KINDS: readonly Kind[] = MADE_KINDS.filter(({ kind }) => FINALIZED.has(kind));

/** How long a controller is given to let go of what it finalizes, past which it is taken not to run; the wait's timeout where that is shorter. */
const LET_GO = Duration.minutes(1);

/**
 * Deletes those of `objects` a controller finalizes (FINALIZED), and waits until they are
 * gone. One its controller has not let go of within LET_GO, as where it does not run (KEDA
 * gone, or failing), is let go of here: nothing else would.
 */
const removeFinalized = Effect.fnUntraced(function*(objects: readonly KubernetesObject[], options: WaitOptions): Effect.fn.Return<void, KubeApiError | NotReadyInTime | RolloutFailed, KubeApi> {
  const kube = yield* KubeApi;
  const finalized = objects.filter((object) => FINALIZED.has(object.kind ?? "")).map(refOf);
  if (finalized.length === 0) return;
  yield* Effect.forEach(finalized, (ref) => kube.remove(ref), { concurrency: 8, discard: true });
  const letGo = Duration.min(LET_GO, Duration.fromInputUnsafe(options.timeout));
  yield* awaitGone(finalized, { ...options, timeout: letGo }).pipe(Effect.catchTag("NotReadyInTime", () =>
    Effect.gen(function*() {
      const left = (yield* Effect.forEach(finalized, (ref) => kube.get(ref))).filter((object) => object !== null).map(refOf);
      yield* Effect.forEach(left, (ref) =>
        Effect.andThen(
          Effect.logInfo(`letting go of ${describeRef(ref)}, as its controller has not within ${Duration.toSeconds(letGo)}s`),
          kube.patch(ref, { metadata: { finalizers: null } }, FIELD_MANAGER),
        ).pipe(Effect.catchIf(hasStatus(404), () => Effect.void)), { discard: true });
      yield* awaitGone(left, options);
    })));
});

/** The installation's objects of `kinds` that are not `desired`. */
const staleOf = (desired: readonly KubernetesObject[], kinds: readonly Kind[]): Effect.Effect<KubernetesObject[], KubeApiError, KubeApi> => {
  const wanted = new Set(desired.map((object) => key(refOf(object))));
  return Effect.map(installed(kinds), (objects) => objects.filter((object) => !wanted.has(key(refOf(object)))));
};

/** Whether `object` is the installation's, by its label. */
export const ofInstallation = (object: KubernetesObject): boolean => object.metadata?.labels?.[INSTALLATION_LABEL] === RELEASE;

/** `object`, labelled as the installation's. */
export function labelled(object: KubernetesObject): KubernetesObject {
  return { ...object, metadata: { ...object.metadata, labels: { ...object.metadata?.labels, [INSTALLATION_LABEL]: RELEASE } } };
}

const key = (ref: ObjectRef): string => `${ref.apiVersion}/${ref.kind}/${ref.namespace ?? ""}/${ref.name}`;

/** How applying an installation fails. */
export type ApplyError = KubeApiError | NotReadyInTime | RolloutFailed | PolicyNotInForce | NoRoomForPlatform;

/** How long the policies of pods are waited for to hold them as applied before any workload is, at most, whatever the apply's timeout. */
const POLICY_IN_FORCE_MS = 60_000;
/** How often whether a policy holds pods as applied is asked. */
const POLICY_PROBE_EVERY = Duration.millis(200);

/** A policy of pods did not hold them as applied in time, so no workload was applied. */
export class PolicyNotInForce extends Schema.TaggedError<PolicyNotInForce>()("PolicyNotInForce", { policy: Schema.String, reason: Schema.String }) {
  override get message(): string {
    return `the admission policy ${this.policy} did not hold pods as applied within ${POLICY_IN_FORCE_MS / 1000} s (${this.reason}), so no workload was applied: none makes a pod the policy does not hold yet`;
  }
}

/** A probe the policy did not refuse as of its revision, made or refused otherwise: why. */
class NotYetInForce extends Schema.TaggedError<NotYetInForce>()("NotYetInForce", { reason: Schema.String }) {}

/**
 * Waits until the API server holds pods to each policy of pods of `objects` as they have it, at
 * its revision (../manifests/admission.ts probed), as a policy comes into force a moment after
 * it is applied: a pod a workload made before would be held to none, or to the policy's
 * revision before, which may refuse what this release's makes, as a standby's shape, or admit
 * what it no longer does. In force once it refuses a pod that probes it, made as a dry run,
 * saying its revision. One made, or refused otherwise, as by the revision before, or by a
 * namespace whose ServiceAccount is not made yet, is asked again, for POLICY_IN_FORCE_MS at most;
 * a probe the API server does not answer is given what is left of it, as the API carries no
 * timeout of its own for a call.
 */
const policiesInForce = Effect.fnUntraced(function*(objects: readonly KubernetesObject[]): Effect.fn.Return<void, PolicyNotInForce, KubeApi> {
  const kube = yield* KubeApi;
  const policies = objects.filter(({ kind: of, metadata }) => of === "ValidatingAdmissionPolicy" && metadata?.annotations?.[POLICY_PROBE_POD_ANNOTATION] !== undefined);
  yield* Effect.forEach(policies, ({ metadata }) => Effect.gen(function*() {
    const name = metadata?.name ?? "";
    const revision = metadata?.annotations?.[POLICY_REVISION_ANNOTATION] ?? "";
    const { namespace, labels } = JSON.parse(metadata?.annotations?.[POLICY_PROBE_POD_ANNOTATION] ?? "{}") as PolicyProbe;
    const probe = {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: "alasio-policy-probe", namespace, labels, annotations: { [POLICY_PROBE_ANNOTATION]: "true" } },
      spec: { containers: [{ name: "probe", image: "alasio-policy-probe" }] },
    };
    const until = (yield* Clock.currentTimeMillis) + POLICY_IN_FORCE_MS;
    const left = Effect.map(Clock.currentTimeMillis, (now) => Math.max(0, until - now));
    // What the last probe answered says why the policy is not yet in force, where the time runs out on one unanswered.
    let answered = "a pod that probes it was not answered";
    const asked = kube.dryApply(probe).pipe(
      Effect.matchEffect({
        onFailure: (error) => (error.reason.includes(name) && error.reason.includes(probeRefusal(revision)) ? Effect.void : Effect.fail(new NotYetInForce({ reason: error.reason }))),
        onSuccess: () => Effect.fail(new NotYetInForce({ reason: "a pod that probes it was made" })),
      }),
      Effect.tapError(({ reason }) => Effect.sync(() => void (answered = reason))),
    );
    const probed = Effect.flatMap(left, (ms) => Effect.timeoutOrElse(asked, { duration: Duration.millis(ms), orElse: () => Effect.fail(new NotYetInForce({ reason: answered })) }));
    // Asked again while there is time left for another ask after the wait before it.
    yield* probed.pipe(
      Effect.retry({ schedule: Schedule.spaced(POLICY_PROBE_EVERY), while: () => Effect.map(left, (ms) => ms > Duration.toMillis(POLICY_PROBE_EVERY)) }),
      Effect.mapError(({ reason }) => new PolicyNotInForce({ policy: name, reason })),
    );
  }), { concurrency: 4, discard: true });
});

/** The installation's objects of `kinds`, as it has them now: none of a kind whose CRD the cluster lacks. */
export const installed = (kinds: readonly Kind[]): Effect.Effect<KubernetesObject[], KubeApiError, KubeApi> =>
  Effect.flatMap(KubeApi, (kube) =>
    Effect.forEach(kinds, (each) => kube.list(each, { labelSelector: INSTALLATION_SELECTOR }).pipe(Effect.catchIf(hasStatus(404), () => Effect.succeed([]))), { concurrency: 4 }).pipe(
      Effect.map((lists) => lists.flat()),
    ));

/** Runs `job` to completion afresh: one of its name that ran before is deleted first, as a Job's pod template cannot change, and it is deleted once done. */
const runJob = Effect.fnUntraced(function*(job: KubernetesObject, options: WaitOptions): Effect.fn.Return<void, ApplyError, KubeApi> {
  const kube = yield* KubeApi;
  const ref = refOf(job);
  if (yield* kube.get(ref)) {
    yield* kube.remove(ref);
    yield* awaitGone([ref], options);
  }
  yield* Effect.logInfo(`running ${describeRef(ref)}`);
  yield* kube.apply(job);
  yield* awaitReady([ref], options);
  yield* kube.remove(ref);
});

/**
 * Deletes the installation's objects that are not `desired`, keeping what holds data; what
 * a controller finalizes first, until it is gone.
 */
const prune = Effect.fnUntraced(function*(desired: readonly KubernetesObject[], options: WaitOptions): Effect.fn.Return<void, ApplyError, KubeApi> {
  const kube = yield* KubeApi;
  // Workloads first, what they need after.
  const stale = yield* staleOf(desired, MADE_KINDS.toReversed());
  yield* removeFinalized(stale, options);
  for (const object of stale.filter(({ kind }) => !FINALIZED.has(kind ?? ""))) {
    const ref = refOf(object);
    if (holdsData(ref)) {
      yield* Effect.logInfo(`kept ${describeRef(ref)}, no longer part of alasio, as it holds data; alasio uninstall --purge deletes it`);
    } else {
      yield* kube.remove(ref);
      yield* Effect.logInfo(`deleted ${describeRef(ref)}, no longer part of alasio`);
    }
  }
});

/** The manager a workload's replicas are handed over to, from alasio, as its scaler comes to own them (handOverReplicas). */
export const HANDOVER_MANAGER = "alasio-handover";

/** A workload as its replicas' ownership is read: its replicas, and who manages its fields. */
interface Owned extends KubernetesObject {
  readonly spec?: { readonly replicas?: number };
}

/** Whether alasio's own applies own `object`'s replicas, as its managed fields say. */
function ownsReplicas({ metadata }: KubernetesObject): boolean {
  return (metadata?.managedFields ?? []).some(({ manager, operation, fieldsV1 }) => {
    const spec: unknown = (fieldsV1 as Record<string, unknown> | undefined)?.["f:spec"];
    return manager === FIELD_MANAGER && operation === "Apply" && typeof spec === "object" && spec !== null && "f:replicas" in spec;
  });
}

/**
 * Hands the replicas of a workload of `objects` rendered without them, as a scaler moves
 * them now (../manifests/common.ts replicasOf), over from alasio's applies, which set them
 * until now, to a manager of their own, at the count it runs: an apply that stops giving a
 * field its only manager gave deletes it, and a workload would drop to one replica until
 * its scaler raised it again. The scaler takes them over from there.
 */
const handOverReplicas = Effect.fnUntraced(function*(objects: readonly KubernetesObject[]): Effect.fn.Return<void, KubeApiError, KubeApi> {
  const kube = yield* KubeApi;
  const scaled = objects.filter((object) => (object.kind === "Deployment" || object.kind === "StatefulSet") && (object as Owned).spec?.replicas === undefined);
  yield* Effect.forEach(scaled, Effect.fnUntraced(function*(object) {
    const ref = refOf(object);
    const live = yield* kube.get<Owned>(ref);
    const replicas = live?.spec?.replicas;
    if (!live || replicas === undefined || !ownsReplicas(live)) return;
    yield* Effect.logInfo(`handing the replicas of ${describeRef(ref)} over to its scaler, at ${replicas}`);
    const metadata = { name: ref.name, ...(ref.namespace ? { namespace: ref.namespace } : {}) };
    const handedOver: Owned = { apiVersion: ref.apiVersion, kind: ref.kind, metadata, spec: { replicas } };
    yield* kube.apply(handedOver, HANDOVER_MANAGER);
  }), { concurrency: 8, discard: true });
});

/** A PriorityClass, as its value and preemption policy are read. */
interface PriorityClass extends KubernetesObject {
  readonly value?: number;
  readonly preemptionPolicy?: string;
}

/**
 * Deletes the PriorityClasses of `objects` whose value or preemption policy the cluster's
 * differs in, which cannot change, so they are made anew. A pod keeps the priority it
 * was given as it was made.
 */
const replaceChangedClasses = Effect.fnUntraced(function*(objects: readonly KubernetesObject[], options: WaitOptions): Effect.fn.Return<void, ApplyError, KubeApi> {
  const kube = yield* KubeApi;
  const changed = yield* Effect.filter(objects.filter(({ kind }) => kind === "PriorityClass") as PriorityClass[], (wanted) =>
    Effect.map(kube.get<PriorityClass>(refOf(wanted)), (live) =>
      live !== null && (live.value !== wanted.value || (live.preemptionPolicy ?? "PreemptLowerPriority") !== (wanted.preemptionPolicy ?? "PreemptLowerPriority"))));
  for (const { metadata } of changed) yield* Effect.logInfo(`replacing PriorityClass ${metadata?.name}, whose value and preemption cannot change`);
  yield* Effect.forEach(changed, (object) => kube.remove(refOf(object)), { discard: true });
  yield* awaitGone(changed.map(refOf), options);
});

/** The workloads of `objects` that `object` is applied only once they are ready, as its APPLIED_AFTER_ANNOTATION names them, in its order. */
const appliedOnceReady = (object: KubernetesObject, objects: readonly KubernetesObject[]): ObjectRef[] => {
  const refs = new Map(objects.map(refOf).map((ref) => [nameOf(ref), ref]));
  // In the order the annotation names them.
  return namedBy(object).flatMap((named) => refs.get(named) ?? []);
};

/** The DaemonSets of `objects` that `object` is applied only once they have rolled, as its APPLIED_ONCE_ROLLED_ANNOTATION names them. */
const appliedOnceRolled = (object: KubernetesObject, objects: readonly KubernetesObject[]): ObjectRef[] => {
  const refs = new Map(objects.filter(({ kind: of }) => of === "DaemonSet").map(refOf).map((ref) => [nameOf(ref), ref]));
  return namedBy(object, APPLIED_ONCE_ROLLED_ANNOTATION).flatMap((named) => refs.get(named) ?? []);
};

/** How long a workload is held for the DaemonSets it names to roll (APPLIED_ONCE_ROLLED_ANNOTATION) at most: ten minutes, or the apply's timeout where shorter. */
const ROLLED_WAIT: Duration.Input = "10 minutes";

/** How APPLIED_AFTER_ANNOTATION names `ref`. */
const nameOf = (ref: ObjectRef): string => `${ref.kind}/${ref.namespace ?? ""}/${ref.name}`;

/** What `object`'s APPLIED_AFTER_ANNOTATION names, or the annotation `annotation`'s. */
const namedBy = (object: KubernetesObject, annotation = APPLIED_AFTER_ANNOTATION): string[] => (object.metadata?.annotations?.[annotation] ?? "").split(",").filter(Boolean);

/**
 * What `object` of `batch`, one phase's of `objects`, names in its APPLIED_AFTER_ANNOTATION that
 * `objects` has in another phase: a manifest's mistake, as a wait is among its own phase's alone.
 * What `objects` has not, as a filer store where another object store serves the bucket, is no
 * mistake, and waited for by none.
 */
const namedElsewhere = (object: KubernetesObject, batch: readonly KubernetesObject[], objects: readonly KubernetesObject[]): string[] => {
  const inPhase = new Set(batch.map(refOf).map(nameOf));
  const installed = new Set(objects.map(refOf).map(nameOf));
  return [...namedBy(object), ...namedBy(object, APPLIED_ONCE_ROLLED_ANNOTATION)].filter((named) => installed.has(named) && !inPhase.has(named));
};

/**
 * `options` for a wait of those that share one timeout, the waits for what runs: those for the
 * workloads others wait for (APPLIED_AFTER_ANNOTATION) and the one for every workload after
 * them. Counted as though the wait began `spent` milliseconds before now, what those before it
 * waited, so the timeout bounds their waiting together, and nothing else an apply does between
 * them: its Jobs, its prune, or its wait for DaemonSets to roll, which ROLLED_WAIT bounds apart.
 */
const sharedAfter = (options: WaitOptions, spent: number): Effect.Effect<WaitOptions> =>
  Effect.map(Clock.currentTimeMillis, (now) => ({ ...options, since: now - spent }));

/** The ConfigMaps and Secrets the pods of `spec` read, each by its name, sorted: as volumes, projected or not, and as their containers' environment. */
export function configReadBy(spec: V1PodSpec | undefined): { readonly configMaps: readonly string[]; readonly secrets: readonly string[] } {
  const containers: readonly V1Container[] = [...(spec?.initContainers ?? []), ...(spec?.containers ?? [])];
  const volumes = spec?.volumes ?? [];
  const projected = volumes.flatMap(({ projected }) => projected?.sources ?? []);
  const envs = containers.flatMap(({ env = [] }) => env.map(({ valueFrom }) => valueFrom));
  const froms = containers.flatMap(({ envFrom = [] }) => envFrom);
  const named = (names: readonly (string | undefined)[]) => [...new Set(names.filter((name): name is string => !!name))].sort();
  return {
    configMaps: named([
      ...volumes.map(({ configMap }) => configMap?.name),
      ...projected.map(({ configMap }) => configMap?.name),
      ...envs.map((from) => from?.configMapKeyRef?.name),
      ...froms.map(({ configMapRef }) => configMapRef?.name),
    ]),
    secrets: named([
      ...volumes.map(({ secret }) => secret?.secretName),
      ...projected.map(({ secret }) => secret?.name),
      ...envs.map((from) => from?.secretKeyRef?.name),
      ...froms.map(({ secretRef }) => secretRef?.name),
    ]),
  };
}

/**
 * `object`, where it rolls with what it reads (ROLLS_WITH_CONFIG_ANNOTATION), its pod template
 * given CONFIG_READ_ANNOTATION: the checksum of what each ConfigMap and Secret its pods read
 * holds now, one not there as none, so that a change to any of them, a Secret a Job of this
 * apply made anew among them, replaces its pods; any other as it is.
 */
const withConfigRead = Effect.fnUntraced(function*(object: KubernetesObject): Effect.fn.Return<KubernetesObject, KubeApiError, KubeApi> {
  if (object.metadata?.annotations?.[ROLLS_WITH_CONFIG_ANNOTATION] !== "true") return object;
  const kube = yield* KubeApi;
  const workload = object as V1Deployment | V1StatefulSet | V1DaemonSet;
  const template = workload.spec?.template;
  const namespace = object.metadata?.namespace;
  const { configMaps, secrets } = configReadBy(template?.spec);
  const sorted = (data: Readonly<Record<string, string>> | undefined) => Object.entries(data ?? {}).sort(([a], [b]) => a.localeCompare(b));
  const read = yield* Effect.forEach([...configMaps.map((name) => ["ConfigMap", name] as const), ...secrets.map((name) => ["Secret", name] as const)], ([of, name]) =>
    Effect.map(kube.get<V1ConfigMap | V1Secret>({ ...kind(of), namespace, name }), (held) => [of, name, held === null ? null : [sorted(held.data), sorted("binaryData" in held ? held.binaryData : undefined)]]));
  const checksum = createHash("sha256").update(JSON.stringify(read)).digest("hex").slice(0, 16);
  const annotated: V1Deployment | V1StatefulSet | V1DaemonSet = {
    ...workload,
    spec: { ...workload.spec, template: { ...template, metadata: { ...template?.metadata, annotations: { ...template?.metadata?.annotations, [CONFIG_READ_ANNOTATION]: checksum } } } },
  } as V1Deployment | V1StatefulSet | V1DaemonSet;
  return annotated;
});

/** A workload whose pods its template makes. */
type Templated = V1Deployment | V1StatefulSet | V1DaemonSet;

/** `workload`, its pod template's label VERSION_LABEL `version`. */
const withVersion = (workload: Templated, version: string): Templated => {
  const template = workload.spec?.template;
  return { ...workload, spec: { ...workload.spec, template: { ...template, metadata: { ...template?.metadata, labels: { ...template?.metadata?.labels, [VERSION_LABEL]: version } } } } } as Templated;
};

/**
 * `object`, where its pods are given no release's version (../manifests/common.ts unversioned) and
 * the cluster's of it has one in its template, as a release that gave them one left it, with that
 * version kept where the template is otherwise as the cluster has it, as a dry run of the apply
 * says: so its pods run on, where they would all be replaced for the label's going alone. Any
 * other as it is.
 */
const withVersionKept = Effect.fnUntraced(function*(object: KubernetesObject): Effect.fn.Return<KubernetesObject, KubeApiError, KubeApi> {
  if (!WORKLOADS.some((name) => name === object.kind)) return object;
  const workload = object as Templated;
  if (workload.spec?.template.metadata?.labels?.[VERSION_LABEL] !== undefined) return object;
  const kube = yield* KubeApi;
  const live = (yield* kube.get<Templated>(refOf(object)))?.spec?.template;
  const version = live?.metadata?.labels?.[VERSION_LABEL];
  if (version === undefined) return object;
  const kept = withVersion(workload, version);
  // One the cluster refuses is refused as it is applied.
  const applied = yield* kube.dryApply(kept).pipe(Effect.catchIf(({ status }) => status !== undefined && status < 500, () => Effect.succeed(null)));
  return isDeepStrictEqual((applied as Templated | null)?.spec?.template, live) ? kept : object;
});

/** The workloads `objects` as an apply gives them now: with the checksum of what they read (withConfigRead), and the version the cluster's keep (withVersionKept). */
const asApplied = (objects: readonly KubernetesObject[]): Effect.Effect<readonly KubernetesObject[], KubeApiError, KubeApi> =>
  Effect.forEach(objects, (object) => Effect.flatMap(withConfigRead(object), withVersionKept), { concurrency: 8 });

/** `objects`, each Deployment and DaemonSet given the hash of its template, which says whether an apply rolls it (./room.ts). */
const stamped = (objects: readonly KubernetesObject[]): readonly KubernetesObject[] =>
  objects.map((object) => ((STAMPED as readonly string[]).includes(object.kind ?? "") ? withTemplateHash(object as V1Deployment | V1DaemonSet) : object));

/**
 * The room an apply of the installation `objects` would weigh as it rolls its workloads, as the
 * cluster is now: of its workloads as the apply gives them, labelled, given the checksum of what
 * they read as it is now and the hash of their templates, and of the cluster's of the installation
 * (./room.ts roomPlanOf), the pods `letGo` says the apply lets go before it rolls them counted
 * as gone, as they are by then; null where it is not known. What `alasio upgrade` weighs before
 * anything is changed, and `--check` alone, as the apply does again as it rolls them.
 */
export const roomForInstallation = Effect.fnUntraced(function*(objects: readonly KubernetesObject[], letGo?: (pod: V1Pod) => boolean): Effect.fn.Return<RoomPlan | null, KubeApiError, KubeApi> {
  const workloads = objects.map(labelled).filter((object) => PHASES.some((phase) => phase.includes("Deployment") && phase.some((name) => name === object.kind)));
  return yield* roomPlanOf(stamped(yield* asApplied(workloads)), yield* installed(STAMPED.map(kind)), letGo);
});

/** Whether `object` is applied before the rest of its phase (APPLIED_FIRST_ANNOTATION). */
const appliedFirst = (object: KubernetesObject): boolean => object.metadata?.annotations?.[APPLIED_FIRST_ANNOTATION] === "true";

/** The workloads of `objects`. */
const workloadsOf = (objects: readonly KubernetesObject[]): ObjectRef[] =>
  objects.filter((object) => WORKLOADS.some((name) => name === object.kind)).map(refOf);

/**
 * The least a Deployment let go for room is waited for once it is put back, whatever is left of
 * the apply's timeout: as long as Grafana takes to start, its database migrated (its liveness's
 * first look, 180 s, ../manifests/grafana.ts), and two minutes more.
 */
export const PUT_BACK_WAIT_MS = 5 * 60_000;

/**
 * Lets go the Deployments `letting`, an apply's of the installation's short of room
 * (../manifests/common.ts LET_GO_FOR_ROOM_ANNOTATION): each applied of no replicas, then their
 * pods waited for until gone, ending as they stop, within `withinMs`; one not gone by then is said,
 * and the apply goes on, as the room it waits for counts what is left of them.
 */
const lettingGo = Effect.fnUntraced(function*(letting: readonly KubernetesObject[], withinMs: number, poll: WaitOptions["poll"]): Effect.fn.Return<void, KubeApiError, KubeApi> {
  const kube = yield* KubeApi;
  yield* Effect.logInfo(`letting ${letting.map((object) => describeRef(refOf(object))).join(", ")} go before the workloads roll, as the nodes are short of room for the workloads otherwise: they are put back once the rest have rolled`);
  yield* Effect.forEach(atNone(letting, letting), (object) => kube.apply(object), { concurrency: 8, discard: true });
  const until = (yield* Clock.currentTimeMillis) + withinMs;
  for (;;) {
    const left = (yield* Effect.forEach(letting as readonly V1Deployment[], (deployment) =>
      kube.list<V1Pod>(kind("Pod"), { namespace: deployment.metadata?.namespace ?? "", labelSelector: podSelectorOf(deployment.spec?.selector.matchLabels ?? {}) }))).flat()
      .filter(({ status }) => status?.phase !== "Succeeded" && status?.phase !== "Failed");
    if (left.length === 0) return;
    if ((yield* Clock.currentTimeMillis) >= until) {
      return yield* Effect.logWarning(`${left.map(({ metadata }) => `${metadata?.namespace}/${metadata?.name}`).join(", ")}, let go for room, not gone within ${Math.round(withinMs / 1000)}s: going on`);
    }
    yield* Effect.sleep(poll);
  }
});

/**
 * Applies `objects` in the order of PHASES, as the module says, without waiting for their
 * workloads but those others wait for, within the timeout those waits share (sharedAfter): how
 * many milliseconds they waited. `beforeWorkloads` runs once what the workloads need is
 * applied, before the room they ask is weighed and any of them is applied. Where `letGone` is
 * given, as an installation's apply gives it, and the nodes are short of room for the workloads
 * as they roll, the Deployments an apply short of room lets go (./room.ts letGoForRoomOf) are let
 * go before them, applied of no replicas, and pushed onto it, each as it would be applied, for its
 * caller to put back once the rest have rolled.
 */
const applyPhases = Effect.fnUntraced(function*(
  objects: readonly KubernetesObject[],
  options: WaitOptions,
  beforeWorkloads: Effect.Effect<void, never, KubeApi> = Effect.void,
  letGone?: KubernetesObject[],
): Effect.fn.Return<number, ApplyError, KubeApi> {
  const kube = yield* KubeApi;
  const unplaced = objects.filter((object) => !MADE_KINDS.some((each) => each.kind === object.kind && each.apiVersion === object.apiVersion));
  if (unplaced.length > 0) return yield* Effect.die(new Error(`alasio does not apply ${unplaced.map((object) => describeRef(refOf(object))).join(", ")}`));
  // A wait named across phases refused before anything is applied, as one of its own phase's alone is waited for.
  for (const object of objects) {
    const elsewhere = namedElsewhere(object, objects.filter((each) => phaseOf(each) === phaseOf(object)), objects);
    if (elsewhere.length > 0) return yield* Effect.die(new Error(`${describeRef(refOf(object))} waits for ${elsewhere.join(", ")}, which ${elsewhere.length === 1 ? "is" : "are"} applied in another phase than its own, where it waits for none`));
  }
  yield* Effect.logInfo(`applying ${objects.length} objects to ${kube.server}`);
  let spent = 0;
  for (const phase of PHASES) {
    const kinds = objects.filter((object) => phase.some((name) => name === object.kind));
    // The workloads as what they read is now, the Jobs that make it run.
    let batch: readonly KubernetesObject[] = phase.includes("Deployment") ? yield* asApplied(kinds) : kinds;
    if (phase.includes("Job")) {
      // At once, as none of an installation's waits for another.
      yield* Effect.forEach(batch, (job) => runJob(job, options), { concurrency: "unbounded", discard: true });
      continue;
    }
    if (phase.includes("PriorityClass")) yield* replaceChangedClasses(batch, options);
    // How each part of the workloads is rolled, decided as it is applied (./room.ts makeRollPlan); as its manifest has it but for them.
    let rollPlan: { readonly plan: (part: readonly KubernetesObject[]) => Effect.Effect<readonly KubernetesObject[], KubeApiError, KubeApi> } = { plan: Effect.succeed };
    if (phase.includes("Deployment")) {
      // What runs first, as an upgrade lets the folder instances go, within what is left of the timeout the waits share, and
      // counted in it; one that has not ended by then is said, and the apply goes on.
      const hookBegan = yield* Clock.currentTimeMillis;
      const left = Math.max(0, Duration.toMillis(Duration.fromInputUnsafe(options.timeout)) - spent);
      yield* beforeWorkloads.pipe(Effect.timeoutOrElse({
        duration: Duration.millis(left),
        orElse: () => Effect.logWarning(`what runs before the workloads, letting the folder instances go, did not end within what was left of the apply's timeout, ${Math.round(left / 1000)}s: going on without it`),
      }));
      spent += (yield* Clock.currentTimeMillis) - hookBegan;
      // Each Deployment given the hash of its template, which says whether the apply rolls it (./room.ts). No pod of the
      // platform's rolled before the nodes have room for what they ask more, their surge pods among it, as none takes another
      // pod's place, nor any other rolled with a surge pod that is not cheap to make again.
      batch = stamped(batch);
      const live = yield* installed(STAMPED.map(kind));
      // Short of room for them, as the plan weighs it, those an apply short of room lets go let go first, of no replicas
      // through the rest of the apply, their pods gone, within what is left of the timeout the waits share.
      if (letGone) {
        const plan = yield* roomPlanOf(batch, live);
        if (plan?.forRoom) {
          const letting = letGoForRoomOf(batch);
          letGone.push(...letting);
          batch = atNone(batch, letting);
          const letBegan = yield* Clock.currentTimeMillis;
          yield* lettingGo(letting, Math.max(0, Duration.toMillis(Duration.fromInputUnsafe(options.timeout)) - spent), options.poll);
          spent += (yield* Clock.currentTimeMillis) - letBegan;
        }
      }
      const began = yield* Clock.currentTimeMillis;
      yield* awaitPlatformRoom(batch, live, yield* sharedAfter(options, spent));
      spent += (yield* Clock.currentTimeMillis) - began;
      rollPlan = makeRollPlan(batch, live);
      // No pod made by a workload before its policy holds it as applied.
      yield* policiesInForce(objects);
      yield* handOverReplicas(batch);
    }
    /**
     * Applies `part` of the phase's `batch`, as the module says, each that waits for others of the batch once they are
     * ready, or have rolled.
     */
    const applyPart = Effect.fnUntraced(function*(part: readonly KubernetesObject[]): Effect.fn.Return<void, ApplyError, KubeApi> {
      // Those that wait for others of theirs (APPLIED_AFTER_ANNOTATION) once the rest are applied, each once those are ready.
      const later = part.filter((object) => appliedOnceReady(object, batch).length > 0);
      // And, beside them, those held for DaemonSets to roll (APPLIED_ONCE_ROLLED_ANNOTATION), which ROLLED_WAIT bounds, and
      // which fail nothing: neither holds the other, nor does a wait of the first that fails keep the second from being applied.
      // None where the cluster has neither it nor any of those yet, as nothing of a release before runs then.
      const rolledFirst = yield* Effect.filter(part.filter((object) => !later.includes(object) && appliedOnceRolled(object, batch).length > 0), (object) =>
        Effect.map(Effect.forEach([refOf(object), ...appliedOnceRolled(object, batch)], (ref) => kube.get(ref)), (found) => found.some((each) => each !== null)));
      const now = yield* rollPlan.plan(part.filter((object) => !later.includes(object) && !rolledFirst.includes(object)));
      yield* Effect.forEach(now, (object) => kube.apply(object), { concurrency: 8, discard: true });
      const afterReady = Effect.forEach(later, (object) =>
        Effect.gen(function*() {
          const before = appliedOnceReady(object, batch);
          yield* Effect.logInfo(`applying ${describeRef(refOf(object))} once ${before.map(describeRef).join(", ")} ${before.length === 1 ? "is" : "are"} ready`);
          const began = yield* Clock.currentTimeMillis;
          yield* awaitReady(before, yield* sharedAfter(options, spent));
          spent += (yield* Clock.currentTimeMillis) - began;
          yield* Effect.forEach(yield* rollPlan.plan([object]), (planned) => kube.apply(planned), { discard: true });
        }), { discard: true });
      const afterRolled = Effect.forEach(rolledFirst, (object) =>
        Effect.gen(function*() {
          const sets = appliedOnceRolled(object, batch);
          // Never longer than the apply's own timeout.
          const rolledWait = Duration.min(Duration.fromInputUnsafe(ROLLED_WAIT), Duration.fromInputUnsafe(options.timeout));
          yield* Effect.logInfo(`applying ${describeRef(refOf(object))} once ${sets.map(describeRef).join(", ")} ${sets.length === 1 ? "has" : "have"} rolled on the Ready nodes ${sets.length === 1 ? "it runs" : "they run"} a pod on, ${Duration.format(rolledWait)} at most`);
          yield* Effect.forEach(sets, (set) => awaitRolled(set, { timeout: rolledWait, poll: options.poll }), { discard: true });
          yield* Effect.forEach(yield* rollPlan.plan([object]), (planned) => kube.apply(planned), { discard: true });
        }), { discard: true });
      const [readied, rolled] = yield* Effect.all([Effect.result(afterReady), Effect.result(afterRolled)], { concurrency: 2 });
      // Both failed, the one failure said, the apply failing with the other.
      if (readied._tag === "Failure" && rolled._tag === "Failure") yield* Effect.logError(`applying what was held for DaemonSets to roll failed too: ${rolled.failure.message}`);
      if (readied._tag === "Failure") return yield* readied.failure;
      if (rolled._tag === "Failure") return yield* rolled.failure;
    });
    // Those applied first, until ready, within the timeout the waits share; then the rest, once they are.
    const first = batch.filter(appliedFirst);
    if (first.length > 0) {
      yield* applyPart(first);
      const began = yield* Clock.currentTimeMillis;
      yield* Effect.logInfo(`applying the rest of the workloads once ${workloadsOf(first).map(describeRef).join(", ")} ${first.length === 1 ? "is" : "are"} ready`);
      yield* awaitReady(workloadsOf(first), yield* sharedAfter(options, spent));
      spent += (yield* Clock.currentTimeMillis) - began;
    }
    yield* applyPart(batch.filter((object) => !appliedFirst(object)));
    if (phase.includes("CustomResourceDefinition")) yield* awaitReady(batch.map(refOf), options);
  }
  return spent;
});

/**
 * Applies the installation `objects` are, deletes what it no longer has, and waits until its
 * workloads run, `beforeWorkloads` run before any workload is applied (applyPhases): nothing,
 * or, where those it still waits for wait for room alone, each cheap to make again, why each waits,
 * as it then ends degraded rather than failing (./rollout.ts awaitRunning), once they have for
 * `roomWaitSettlesMs` (ROOM_WAIT_SETTLES_MS but for tests). The Deployments it let go for room
 * (applyPhases) are put back once the rest run, and waited for as they are, for what is left of
 * the timeout or PUT_BACK_WAIT_MS, whichever is longer; and put back however the apply ends, failed
 * or interrupted, as they would stay of no replicas otherwise.
 */
export const applyInstallation = Effect.fnUntraced(function*(
  objects: readonly KubernetesObject[],
  options: WaitOptions,
  { beforeWorkloads, roomWaitSettlesMs }: { readonly beforeWorkloads?: Effect.Effect<void, never, KubeApi>; readonly roomWaitSettlesMs?: number } = {},
): Effect.fn.Return<readonly string[], ApplyError, KubeApi> {
  const kube = yield* KubeApi;
  const desired = objects.map(labelled);
  const letGone: KubernetesObject[] = [];
  let putBack = false;
  /** The Deployments let go for room put back, each as it would have been applied, once. */
  const puttingBack = Effect.suspend(() => {
    if (putBack || letGone.length === 0) return Effect.void;
    putBack = true;
    return Effect.andThen(
      Effect.logInfo(`putting ${letGone.map((object) => describeRef(refOf(object))).join(", ")} back, let go for room`),
      Effect.forEach(letGone, (object) => kube.apply(object), { concurrency: 8, discard: true }),
    );
  });
  return yield* Effect.gen(function*() {
    // A scaler no longer wanted goes before the workloads are applied, as it would set the
    // replicas they are given back to its own.
    yield* removeFinalized(yield* staleOf(desired, FINALIZED_KINDS), options);
    let spent = yield* applyPhases(desired, options, beforeWorkloads, letGone);
    yield* prune(desired, options);
    const gone = new Set(letGone.map((object) => key(refOf(object))));
    const began = yield* Clock.currentTimeMillis;
    const waits = yield* awaitRunning(workloadsOf(desired).filter((ref) => !gone.has(key(ref))), yield* sharedAfter(options, spent), roomWaitSettlesMs);
    if (letGone.length === 0) return waits;
    spent += (yield* Clock.currentTimeMillis) - began;
    yield* puttingBack;
    // From now, for what is left of the timeout, or PUT_BACK_WAIT_MS where that is longer.
    const left = Math.max(Duration.toMillis(Duration.fromInputUnsafe(options.timeout)) - spent, PUT_BACK_WAIT_MS);
    return [...waits, ...(yield* awaitRunning(workloadsOf(letGone), { poll: options.poll, timeout: Duration.millis(left) }, roomWaitSettlesMs))];
  }).pipe(
    // However it ends otherwise, what it let go is put back; a failure of that is said, the apply's own failure kept.
    Effect.onExit((exit) => (exit._tag === "Success" ? Effect.void : puttingBack.pipe(Effect.catch((error) => Effect.logWarning(`putting back what was let go for room failed: ${error.message}`))))),
  );
});

/**
 * Applies `objects`, of no installation (a branch environment's, which a prune of the
 * installation leaves be), and waits until their workloads run.
 */
export const applyObjects = Effect.fnUntraced(function*(objects: readonly KubernetesObject[], options: WaitOptions): Effect.fn.Return<void, ApplyError, KubeApi> {
  const spent = yield* applyPhases(objects, options);
  yield* awaitReady(workloadsOf(objects), yield* sharedAfter(options, spent));
});

/**
 * Deletes the installation's objects, but for what holds data unless `purge`, and with
 * `purge` waits until what holds data is gone: what it deleted.
 */
export const removeInstallation = Effect.fnUntraced(function*(
  { purge }: { readonly purge: boolean },
  options: WaitOptions,
): Effect.fn.Return<readonly ObjectRef[], KubeApiError | NotReadyInTime | RolloutFailed, KubeApi> {
  const kube = yield* KubeApi;
  yield* removeFinalized(yield* installed(MADE_KINDS.filter(({ kind }) => FINALIZED.has(kind))), options);
  const found = yield* installed(MADE_KINDS.toReversed());
  const removed = found.filter((object) => purge || !holdsData(refOf(object))).map(refOf);
  yield* Effect.forEach(removed, (ref) => kube.remove(ref), { concurrency: 8, discard: true });
  if (!purge) for (const ref of found.map(refOf).filter(holdsData)) yield* Effect.logInfo(`kept ${describeRef(ref)}, as it holds data`);
  if (purge) yield* awaitGone(removed.filter(holdsData), options);
  return removed;
});
