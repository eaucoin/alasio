/**
 * What the objects of an installation share: their names and labels, image references,
 * security contexts, and the pieces of pod specs several components have alike.
 *
 * Every object is named after the installation, `alasio`, and labelled as Kubernetes
 * recommends, managed by alasio. Names, and the labels that select pods, stay as they
 * are from one version to the next, as a workload's selector cannot change.
 */
import { createHash } from "node:crypto";
import { posix } from "node:path";

import type {
  V1Container,
  V1PolicyRule,
  V1Role,
  V1RoleBinding,
  V1EnvVar,
  V1LocalObjectReference,
  V1PersistentVolumeClaimSpec,
  V1PodSecurityContext,
  V1PodSpec,
  V1Probe,
  V1SecurityContext,
  V1Volume,
  V1VolumeMount,
} from "@kubernetes/client-node";

import { MOVABLE_LABEL } from "../../../src/gateway/names.ts";
import { imageReference } from "../images.ts";
import { VERSION } from "../release.ts";
import type { InstallConfig, Scale } from "./config.ts";

/** The namespace alasio runs in, which its objects are in unless they say another. */
export const NAMESPACE = "alasio";

/** alasio's server in its image: one program, which its first argument says what to be (src/program.ts). */
export const SERVER = "/opt/alasio/alasio";

/** The lake's program, in its image, each of its parts by its first argument (neon/lake/src/program.ts). */
export const LAKE = "/opt/lake/lake";

/**
 * The installation's name: alasio's own objects' name (its Deployment, ServiceAccount
 * and volume), the start of every other's, and the instance every object is labelled
 * with.
 */
export const RELEASE = "alasio";

/**
 * Where an alasio runs: main, in alasio's namespace, or a branch environment, a copy of
 * main's data with an alasio, a compute and a lake of its own in a namespace of its own
 * (./branch.ts), whose objects are named as main's are there. What is not branched (the
 * rest of Neon, the object store, the collector) is main's, which a branch reaches by
 * names that resolve from any namespace.
 */
export interface Environment {
  readonly namespace: string;
  /** The branch environment's name; null for main. */
  readonly branch: string | null;
}

/** main: alasio's own environment. */
export const MAIN_ENVIRONMENT: Environment = { namespace: NAMESPACE, branch: null };

export { BRANCH_LABEL } from "../../../src/branch/names.ts";

/** A component's name: `alasio-<component>`. */
export function componentName(component: string): string {
  return `${RELEASE}-${component}`;
}

/**
 * The annotation of a workload applied only once the workloads it names are ready, each
 * `<Kind>/<namespace>/<name>`, comma-separated, of those the installation has
 * (../kube/apply.ts): for a workload whose pods take their predecessors' sessions over as they
 * roll, which should not roll while what serves those sessions rolls too.
 */
export const APPLIED_AFTER_ANNOTATION = "alasio.dev/applied-after";

/**
 * The annotation of a workload applied only once the DaemonSets it names have rolled on the
 * Ready nodes they run a pod on, as APPLIED_AFTER_ANNOTATION names them, waited for ROLLED_WAIT
 * at most and applied regardless after it, said (../kube/rollout.ts awaitRolled): for a
 * workload that would rather not run beside the DaemonSet's pods of the release before, but
 * must not be held from running by a node that is not Ready, or a pod of the DaemonSet's that
 * crashes.
 */
export const APPLIED_ONCE_ROLLED_ANNOTATION = "alasio.dev/applied-once-rolled";

/**
 * The annotation of a workload applied, with every other of its phase that carries it, before
 * the rest of that phase, which is applied only once they are ready (../kube/apply.ts): for the
 * parts of a store the rest reads and writes, so that the window in which they restart is no
 * longer than their own restarts, and over before anything else restarts.
 */
export const APPLIED_FIRST_ANNOTATION = "alasio.dev/applied-first";

/**
 * The annotation of a workload whose pods are replaced as a ConfigMap or Secret they read
 * changes: as it is applied, after the ConfigMaps and the Jobs that make its Secrets, its pod
 * template is given CONFIG_READ_ANNOTATION (../kube/apply.ts), for a workload that reads them
 * as it starts alone, a Secret a Job makes, which no manifest holds to take a checksum of,
 * among them.
 */
export const ROLLS_WITH_CONFIG_ANNOTATION = "alasio.dev/rolls-with-config";

/**
 * The annotation of a workload whose pods, stopping for this many seconds, are deleted outright as an apply waits for
 * them, though their grace is longer (../kube/rollout.ts): for one whose pods of a release before hold a container no
 * signal ends, which would keep the workload away for the whole of a grace its server needs little of. Its servers each
 * hold their volume's lock (./volume-lock.ts), so the next waits for one that has not ended yet.
 */
export const STOPPED_WITHIN_ANNOTATION = "alasio.dev/stopped-within-seconds";

/** The annotation of the pod template of a workload that rolls with what it reads: a checksum of what each ConfigMap and Secret its pods read holds. */
export const CONFIG_READ_ANNOTATION = "checksum/config-read";

/**
 * The annotation, "true", of a Deployment whose pods an apply short of room lets go before it rolls
 * the workloads, and puts back once they have rolled (../kube/apply.ts): of the components alasio
 * does without a while, those that hold the most of a small node, Grafana and the lake's readers,
 * its dashboards and alerts away meanwhile. Only of one of a fixed count of replicas, whose
 * replicas alasio's apply owns, not KEDA (letGoForRoom).
 */
export const LET_GO_FOR_ROOM_ANNOTATION = "alasio.dev/let-go-for-room";

/** The annotations of a Deployment of `scale` that an apply short of room lets go first (LET_GO_FOR_ROOM_ANNOTATION): none where a scaler moves it. */
export function letGoForRoom(scale: Scale): { annotations?: Record<string, string> } {
  return scaled(scale) ? {} : { annotations: { [LET_GO_FOR_ROOM_ANNOTATION]: "true" } };
}

/** The value of APPLIED_AFTER_ANNOTATION, or of APPLIED_ONCE_ROLLED_ANNOTATION, that names `workloads`. */
export const appliedAfter = (workloads: readonly { readonly kind: string; readonly namespace: string; readonly name: string }[]): string =>
  workloads.map(({ kind, namespace, name }) => `${kind}/${namespace}/${name}`).join(",");

/** The Secret of a branch environment's token, which its parent forks the sessions it inherited for (src/branch/fork.ts). */
export const BRANCH_FORK_SECRET = componentName("branch-fork");

/**
 * The Secret of an environment's callers' key to the sandbox gateway, of the gateway's
 * (src/binder/names.ts environmentKey), in its alasio's namespace: main's, as Neon's setup
 * renders it, and a branch environment's, as `alasio branch create` writes it.
 */
export const SESSIONS_CALLER_SECRET = componentName("sessions-caller");

/**
 * The Secrets of an environment's relay of its Codex login (src/codex/relay.ts): its database
 * URL, as the relay's own role (neon/control/secrets.ts CODEX_LOGIN_ROLE); and the key it checks
 * the tokens of its harness pools' Codex turns by (src/codex/login-relay.ts poolLoginKey), made of
 * the environment's callers' key, which the relay holds none of. main's as Neon's setup renders
 * them, a branch environment's as `alasio branch create` writes them.
 */
export const CODEX_LOGIN_DATABASE_SECRET = componentName("codex-login-database");
export const CODEX_LOGIN_KEY_SECRET = componentName("codex-login-key");

/** A Neon service's name: `alasio-neon-<component>`. */
export function neonName(component: string): string {
  return componentName(`neon-${component}`);
}

export type Labels = Record<string, string>;

/** The labels every object of a component carries. */
export function labels(component: string): Labels {
  return {
    "app.kubernetes.io/name": "alasio",
    "app.kubernetes.io/instance": RELEASE,
    [VERSION_LABEL]: VERSION,
    "app.kubernetes.io/managed-by": "alasio",
    "app.kubernetes.io/part-of": "alasio",
    "app.kubernetes.io/component": component,
  };
}

/** The label of a pod cheap to make again (src/gateway/names.ts MOVABLE_LABEL says what it lets be done to it), and of no other. */
export const MOVABLE: Labels = { [MOVABLE_LABEL]: "true" };

/** The labels of a pod of the data stack (Neon, the object store, the lake), which its NetworkPolicy admits each other by. */
export function stackLabels(component: string): Labels {
  return { ...labels(component), "alasio.dev/stack": "neon" };
}

/** The label that says the release an object is of. */
export const VERSION_LABEL = "app.kubernetes.io/version";

/**
 * `of`, but the release's version: as a StatefulSet's claim template carries its labels, which
 * Kubernetes changes for none, so that the version would have every upgrade refused; and as the
 * pods do of what a release may leave as it is, the data stack, KEDA and VPA among them, which the
 * version alone would replace at every release. The pods of alasio and of its pools carry it, as
 * the node agents', whose release the sandbox gateway reads by it.
 */
export function unversioned(of: Labels): Labels {
  const { [VERSION_LABEL]: _version, ...kept } = of;
  return kept;
}

/** The labels that select a component's pods. */
export function selectorLabels(component: string): Labels {
  return { "app.kubernetes.io/name": "alasio", "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": component };
}

/** The scale of a component that runs one replica, always. */
export const ONE: Scale = { min: 1, max: 1 };

/**
 * The CPU each container of a CronJob's pod requests: the least a pod can, which gives its
 * cgroup the least weight there is (cpu.weight 1), so a run of the stack's upkeep, which
 * waits on nobody, yields the CPU to whatever runs beside it, a wake among them.
 */
export const BACKGROUND_CPU = "1m";

/** Whether a scaler moves a component of `scale` between its min and max. */
export const scaled = ({ min, max }: Scale): boolean => min !== max;

/** Whether a component of `scale` sleeps, none of its pods running, until its scaler wakes it. */
export const sleeps = ({ min }: Scale): boolean => min === 0;

/**
 * The replicas of a workload of `scale`: the count it fixes; or none where its scaler
 * moves it, which then owns the field, as applying alasio would take it back otherwise.
 */
export function replicasOf(scale: Scale): { replicas?: number } {
  return scaled(scale) ? {} : { replicas: scale.min };
}

/** The pod security context of a workload that runs restricted, as `uid` and `gid`. */
export function restrictedPod(uid: number, gid: number): V1PodSecurityContext {
  return { runAsNonRoot: true, runAsUser: uid, runAsGroup: gid, fsGroup: gid, seccompProfile: { type: "RuntimeDefault" } };
}

/** The security context of a container that runs restricted. */
export function restrictedContainer(): V1SecurityContext {
  return { allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] } };
}

/**
 * What a container of alasio's image is told where its pod shares the node's PIDs (hostPID):
 * tini, the image's entrypoint, is no PID 1 there, so it makes itself its program's subreaper,
 * reaping what the program leaves as it would as PID 1, rather than warn, each start, that it
 * cannot.
 */
export const TINI_SUBREAPER: V1EnvVar = { name: "TINI_SUBREAPER", value: "1" };

/** The resources of a short-lived helper container: an init container's, say. */
export function helperResources(): Pick<V1Container, "resources"> {
  return { resources: { requests: { cpu: "10m", memory: "16Mi" }, limits: { memory: "64Mi" } } };
}

/** `{ [key]: value }` when `value` holds anything, so an object says nothing of what was given empty. */
export function given<K extends string, V extends object>(key: K, value: V): { [P in K]?: V } {
  return Object.keys(value).length > 0 ? ({ [key]: value } as { [P in K]: V }) : {};
}

/** The variables of a record, in the order of their names, so an object lists them alike however they were given. */
export function envOf(variables: Readonly<Record<string, string>>): V1EnvVar[] {
  return Object.keys(variables).sort().map((name) => ({ name, value: variables[name] ?? "" }));
}

/** Whether the lake runs: when it is on. */
export function lakeRuns(config: InstallConfig): boolean {
  return config.lake.enabled;
}

/** Whether Grafana runs (./grafana.ts): when it is on, beside the lake, which it reads. */
export function grafanaRuns(config: InstallConfig): boolean {
  return config.grafana.enabled && lakeRuns(config);
}

/** Whether the stack's telemetry collector runs (./collector.ts): with the lake, or an endpoint to send to. */
export function collectorRuns(config: InstallConfig): boolean {
  return lakeRuns(config) || Boolean(config.telemetry.otlpEndpoint);
}

/** The port the collector takes OTLP over HTTP on. */
export const COLLECTOR_PORT = 4318;

/**
 * OpenTelemetry's standard variables, which alasio, the lake and Neon's compute export
 * with: to the collector, by a name that resolves from any namespace, as alasio passes
 * them on to its harnesses and folder workspaces' bayma; none when it does not run. A
 * branch environment's are its resource's `alasio.branch` too, so what it sends lands in
 * main's lake beside main's, told apart.
 */
export function otelEnv(config: InstallConfig, { branch }: Environment = MAIN_ENVIRONMENT): V1EnvVar[] {
  if (!collectorRuns(config)) return [];
  const resourceAttributes = [config.telemetry.resourceAttributes, ...(branch ? [`alasio.branch=${branch}`] : [])].filter(Boolean).join(",");
  return [
    { name: "OTEL_EXPORTER_OTLP_ENDPOINT", value: `http://${componentName("collector")}.${NAMESPACE}.svc:${COLLECTOR_PORT}` },
    { name: "OTEL_EXPORTER_OTLP_PROTOCOL", value: "http/protobuf" },
    ...(resourceAttributes ? [{ name: "OTEL_RESOURCE_ATTRIBUTES", value: resourceAttributes }] : []),
  ];
}

/** The pull secrets every pod is given. */
export function imagePullSecrets(config: InstallConfig): { imagePullSecrets?: V1LocalObjectReference[] } {
  return given("imagePullSecrets", config.imagePullSecrets.map((name) => ({ name })));
}

/** The host profile's mounts, as volumes. */
export function hostVolumes(config: InstallConfig): V1Volume[] {
  return config.host.mounts.map((mount) => ({ name: mount.name, hostPath: { path: mount.hostPath, ...(mount.type ? { type: mount.type } : {}) } }));
}

/** The host profile's mounts, as volume mounts. */
export function hostVolumeMounts(config: InstallConfig): V1VolumeMount[] {
  return config.host.mounts.map((mount) => ({ name: mount.name, mountPath: mount.mountPath, ...(mount.readOnly ? { readOnly: true } : {}) }));
}

/**
 * Where the files the operator sends are written in `home` (src/telegram/files.ts): of a folder
 * conversation's, the operator's own, which its harness's pod and its folder instance both mount,
 * so that its agent's tools and its bayma's code open the same file.
 */
export const receivedDir = (home: string): string => posix.join(home, ".alasio", "received");

/** The spec of a claim of `storage`. */
export function claimSpec(storage: InstallConfig["neon"]["pageserver"]["storage"]): V1PersistentVolumeClaimSpec {
  return {
    accessModes: ["ReadWriteOnce"],
    ...(storage.storageClassName ? { storageClassName: storage.storageClassName } : {}),
    resources: { requests: { storage: storage.size } },
  };
}

/** The Secret alasio reads its database URL and the lake role's verifier from, which Neon's setup makes. */
export const DATABASE_SECRET = `${RELEASE}-database`;

/**
 * The verifiers of the passwords of the roles alasio makes in its Neon for what reads it
 * beside alasio, given while that runs: the lake's query endpoint's, and Grafana's. Each
 * by its key in the database Secret, which the stack's setup writes it in, and the
 * variable that names its file to alasio (src/neon/connect.ts).
 */
export function roleVerifiers(config: InstallConfig): { readonly key: string; readonly variable: string }[] {
  return [
    ...(lakeRuns(config) ? [{ key: "lake-reader-verifier", variable: "ALASIO_LAKE_READER_VERIFIER_FILE" }] : []),
    ...(grafanaRuns(config) ? [{ key: "grafana-verifier", variable: "ALASIO_GRAFANA_VERIFIER_FILE" }] : []),
  ];
}

/** The object store's S3 endpoint, as pods in any namespace reach it, a branch environment's too. */
export function s3Endpoint(config: InstallConfig): string {
  return config.objectStore.bundled.enabled ? `http://${componentName("seaweedfs")}.${NAMESPACE}.svc:8333` : config.objectStore.external.endpoint;
}

/** What every pod of the data stack has in its spec: pull secrets, Neon's user, and placement. */
export function stackPodSpec(config: InstallConfig): Pick<V1PodSpec, "imagePullSecrets" | "securityContext" | "nodeSelector" | "tolerations"> {
  return {
    ...imagePullSecrets(config),
    securityContext: restrictedPod(config.neon.runAsUser, config.neon.runAsGroup),
    ...stackPlacement(config),
  };
}

/**
 * Where every pod of the data stack is placed, those that run as another user than Neon's
 * too: on Neon's nodes, as its nodeSelector and tolerations say.
 */
export function stackPlacement(config: InstallConfig): Pick<V1PodSpec, "nodeSelector" | "tolerations"> {
  return { ...given("nodeSelector", { ...config.neon.nodeSelector }), ...given("tolerations", [...config.neon.tolerations]) };
}

/**
 * A pod's shell command that runs `probe` every 2 s until it succeeds, before what follows it:
 * a new pod's NetworkPolicy applies a moment after it starts, as kube-router lets its address in
 * only as it next syncs, and what the pod reaches refuses it until then, so one that reaches
 * something first thing waits that out rather than fail at the first refusal.
 */
export const oncePolicyApplies = (probe: string): string => `until ${probe}; do sleep 2; done`;

/** An init container that waits until `url` answers 2xx, with Neon's image's curl. */
export function waitFor(config: InstallConfig, name: string, url: string): V1Container {
  return {
    name: `wait-for-${name}`,
    image: imageReference(config.neon.image),
    imagePullPolicy: "IfNotPresent",
    command: ["/bin/sh", "-c", 'until curl -fsS -o /dev/null --max-time 5 "$0"; do sleep 2; done', url],
    securityContext: restrictedContainer(),
    ...helperResources(),
  };
}

/** Until the bundled object store's buckets exist, nothing that stores in them starts: the init container that waits, if it is bundled. */
export function waitForObjectStore(config: InstallConfig): V1Container[] {
  return config.objectStore.bundled.enabled ? [waitFor(config, "object-store", `http://${componentName("seaweedfs")}:8333/healthz`)] : [];
}

/**
 * The probes of a container that is ready once `probe` succeeds: looked at every second until it first does, so what
 * waits for it goes on at once, as an upgrade waits for each part it rolls; then every `periodSeconds`, or never again
 * where none is given. One that has not succeeded within ten minutes is started again.
 */
export const readyOnce = (probe: V1Probe, periodSeconds?: number): Pick<V1Container, "startupProbe" | "readinessProbe"> => ({
  startupProbe: { ...probe, periodSeconds: 1, failureThreshold: 600 },
  ...(periodSeconds === undefined ? {} : { readinessProbe: { ...probe, periodSeconds } }),
});

/**
 * The lines a sidecar's script starts and ends with that stays once its work is done, as a container of a pod that serves
 * on must: PID 1, which the kernel sends no signal it has no handler for, it traps the SIGTERM its pod is stopped by and
 * ends on it, rather than hold its pod, stopped, for its whole grace.
 */
export const TRAP_TERM = "trap 'exit 0' TERM";
export const STAY_UNTIL_TERM = "sleep infinity & wait $!";

/** A shell script of `lines`, one to a line. */
export function script(...lines: string[]): string {
  return `${lines.join("\n")}\n`;
}

/** Object keys in order, at every depth, as Go's encoding/json writes a map's. */
function sortedKeys(_key: string, value: unknown): unknown {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? Object.fromEntries(Object.entries(value).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)))
    : value;
}

/**
 * `value` as JSON as Go's encoding/json writes it: keys sorted, so a value is always
 * written alike, and its checksum with it; `<`, `>`, `&` and the line separators
 * escaped; and, with `indent`, indented by it.
 */
export function goJson(value: unknown, indent?: string): string {
  return JSON.stringify(value, sortedKeys, indent).replace(/[<>&\u2028\u2029]/gu, (char) => `\\u${char.charCodeAt(0).toString(16).padStart(4, "0")}`);
}

/** The sha256 of `text`, in hex. */
export function sha256(text: string): string {
  return createHash("sha256").update(text).digest("hex");
}

/** A Role in `namespace` of `rules`, named for the ServiceAccount `account` of alasio's namespace, and its binding to it. */
export function accountRole(account: string, component: string, namespace: string, rules: V1PolicyRule[]): [V1Role, V1RoleBinding] {
  const metadata = { name: account, namespace, labels: labels(component) };
  return [
    { apiVersion: "rbac.authorization.k8s.io/v1", kind: "Role", metadata, rules },
    {
      apiVersion: "rbac.authorization.k8s.io/v1",
      kind: "RoleBinding",
      metadata,
      roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: account },
      subjects: [{ kind: "ServiceAccount", name: account, namespace: NAMESPACE }],
    },
  ];
}
