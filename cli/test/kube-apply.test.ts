/**
 * Applying an installation (cli/src/kube/apply.ts) to a fake Kubernetes API: checked
 * against the cluster's autoscalers (cli/src/kube/autoscalers.ts); in the order what runs
 * needs it, as plain JSON, labelled; pruned of what it no longer has but what holds data
 * and what serves volumes that remain; waited for, saying why what does not run does
 * not; and removed, what a controller finalizes before the controller, and a CSI driver
 * only once its volumes are gone.
 */
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer as createHttpServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { KubeConfig, type KubernetesObject, type V1ConfigMap, type V1DaemonSet, type V1Deployment, type V1Node, type V1Pod, type V1PodTemplateSpec } from "@kubernetes/client-node";
import { Effect, Logger, Result } from "effect";

import { installConfigOf } from "../src/config.ts";
import { POOL_LABEL, RELEASE_HOLD_MS } from "../../src/binder/names.ts";
import { FOLDER_RELEASE_WITHIN_MS, folderTemplateChanged, letGoFirst, releaseFolders } from "../src/folders.ts";
import { FOLDER_GONE_MS, FOLDER_POOL, folderPodSpec, RELEASE_VERSION_LABEL } from "../../src/gateway/names.ts";
import { installationObjects } from "../src/install.ts";
import { kind, KubeApi } from "../src/kube/api.ts";
import { applyInstallation, applyObjects, configReadBy, labelled, removeInstallation, roomForInstallation } from "../src/kube/apply.ts";
import { checkAutoscalers } from "../src/kube/autoscalers.ts";
import { describeRoomPlan, letGoForRoomOf, makeRollPlan, platformRoom, rollRoom, TEMPLATE_HASH_ANNOTATION, UNSURGED, withTemplateHash } from "../src/kube/room.ts";
import { awaitReady, awaitRolled, neverFits, READY_ONCE_BOUND_ANNOTATION, readiness, readinessOf, waitsForRoom } from "../src/kube/rollout.ts";
import { memoryBytes } from "../src/capacity.ts";
import { POLICY_PROBE_POD_ANNOTATION, POLICY_REVISION_ANNOTATION } from "../src/manifests/admission.ts";
import { APPLIED_ONCE_ROLLED_ANNOTATION, appliedAfter, STOPPED_WITHIN_ANNOTATION, VERSION_LABEL } from "../src/manifests/common.ts";
import type { VerticalPodAutoscaler } from "../src/manifests/sizing.ts";
import { VERSION } from "../src/release.ts";
import { MOVABLE_LABEL } from "../../src/gateway/names.ts";
import { type FakeKube, serveFakeKube } from "./support/fake-kube.ts";

const WAIT = { timeout: "2 seconds", poll: "10 millis" } as const;

/** The objects of an installation of `install`. */
function objectsOf(install: Record<string, unknown> = {}) {
  const config = installConfigOf(install, { claude: false, target: "docker" });
  if (Result.isFailure(config)) throw new Error(config.failure);
  return installationObjects(config.success);
}

interface Rig {
  readonly kube: FakeKube;
  readonly kubeconfig: string;
  readonly progress: string[];
  readonly run: <A, E>(effect: Effect.Effect<A, E, KubeApi>) => Promise<A>;
}

async function rig(t: TestContext, { busyFor }: { readonly busyFor?: number } = {}): Promise<Rig> {
  const kube = await serveFakeKube();
  // Its workloads' pods request what their templates do, as the room an apply weighs counts them.
  kube.podsRequest = true;
  const directory = mkdtempSync(join(tmpdir(), "alasio-apply-"));
  t.after(async () => {
    await kube.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const kubeconfig = join(directory, "kubeconfig");
  writeFileSync(kubeconfig, kube.kubeconfig);
  const progress: string[] = [];
  return {
    kube,
    kubeconfig,
    progress,
    run: (effect) =>
      Effect.runPromise(
        effect.pipe(
          // The deadline taken anew as each run starts, as a command takes its own as its install starts.
          Effect.provide(KubeApi.layer({ path: kubeconfig }, busyFor === undefined ? {} : { busyUntil: Date.now() + busyFor })),
          Effect.provide(Logger.layer([Logger.make(({ message }) => void progress.push(String(message)))])),
        ),
      ),
  };
}

/** The plural of the resource a change was to. */
const pluralOf = (path: string): string => path.split("/").at(-2) ?? "";

const PRIORITY_CLASS = "/apis/scheduling.k8s.io/v1/priorityclasses/mounts";

/** A node service, as an installation has one: its pods' PriorityClass, and its DaemonSet. */
function nodeServiceObjects() {
  return [
    { apiVersion: "scheduling.k8s.io/v1", kind: "PriorityClass", metadata: { name: "mounts" }, value: 0 },
    {
      apiVersion: "apps/v1",
      kind: "DaemonSet",
      metadata: { name: "node-service", namespace: "kube-system" },
      spec: { selector: { matchLabels: { app: "node-service" } }, template: { metadata: { labels: { app: "node-service" } }, spec: { containers: [{ name: "service", image: "example.com/node-service:1" }] } } },
    },
  ];
}

test("a workload whose pods a release before labelled with its version keeps that label while its template is otherwise as it was, so its pods run on, and loses it once anything else of it changes", async (t) => {
  const { kube, run } = await rig(t);
  const broker = (image: string, version?: string): V1Deployment => ({
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name: "broker", namespace: "alasio" },
    spec: { selector: { matchLabels: { app: "broker" } }, template: { metadata: { labels: { app: "broker", ...(version === undefined ? {} : { [VERSION_LABEL]: version }) } }, spec: { containers: [{ name: "broker", image }] } } },
  });
  const label = () => (kube.objects.get("/apis/apps/v1/namespaces/alasio/deployments/broker") as unknown as V1Deployment).spec?.template.metadata?.labels?.[VERSION_LABEL];
  await run(applyInstallation([broker("example.com/broker:1", "10.0.23")], WAIT));
  assert.equal(label(), "10.0.23");
  // Applied again of none, as by each release after it.
  for (let times = 0; times < 2; times++) {
    await run(applyInstallation([broker("example.com/broker:1")], WAIT));
    assert.equal(label(), "10.0.23");
  }
  await run(applyInstallation([broker("example.com/broker:2")], WAIT));
  assert.equal(label(), undefined);
  // One whose pods say their release has it as this release says it.
  await run(applyInstallation([broker("example.com/broker:2", "10.0.41")], WAIT));
  assert.equal(label(), "10.0.41");
});

test("an installation is applied as alasio, in the order what runs needs it, every object labelled as the installation's", async (t) => {
  const { kube, run } = await rig(t);
  await run(applyInstallation(objectsOf(), WAIT));

  const changes = kube.changes.map(({ method, path }) => `${method} ${pluralOf(path)}`);
  const first = (change: string) => changes.indexOf(change);
  const last = (change: string) => changes.lastIndexOf(change);
  assert.equal(changes[0], "PATCH customresourcedefinitions");
  assert.ok(last("PATCH customresourcedefinitions") < first("PATCH namespaces"));
  // The admission policies, which hold the pods of the namespaces that admit privileged pods, before those namespaces.
  assert.ok(first("PATCH validatingadmissionpolicies") > 0 && last("PATCH validatingadmissionpolicybindings") < first("PATCH namespaces"));
  assert.ok(last("PATCH namespaces") < first("PATCH serviceaccounts"));
  assert.ok(last("PATCH networkpolicies") < first("PATCH jobs"));
  // Where the API server reaches KEDA, with what pods run as and with; KEDA itself with the workloads.
  assert.ok(last("PATCH apiservices") < first("PATCH jobs") && last("PATCH validatingwebhookconfigurations") < first("PATCH jobs"));
  // The Jobs (the setup, and VPA's certificate's) run to completion, at once, and are deleted, before any workload is applied.
  assert.ok(first("PATCH jobs") < first("DELETE jobs"));
  assert.ok(last("DELETE jobs") < first("PATCH deployments"));
  assert.ok(last("DELETE jobs") < first("PATCH statefulsets"));
  assert.deepEqual(changes.filter((change) => change.startsWith("DELETE")), ["DELETE jobs", "DELETE jobs"]);

  for (const { method, contentType, query } of kube.changes.filter(({ method }) => method === "PATCH")) {
    assert.equal(contentType, "application/apply-patch+yaml", method);
    assert.equal(query.get("fieldManager"), "alasio");
    assert.equal(query.get("force"), "true");
  }
  // What the cluster makes of them, their pods and DaemonSets' revisions, and its node, aside.
  const stored = [...kube.objects.values()].filter(({ kind }) => kind !== "Pod" && kind !== "ControllerRevision" && kind !== "Node");
  // All but the Jobs, deleted once run.
  assert.equal(stored.length, objectsOf().filter(({ kind }) => kind !== "Job").length);
  for (const object of stored) assert.equal(object.metadata.labels?.["alasio.dev/installation"], "alasio", `${object.kind} ${object.metadata.name}`);
});

/** The revision of each policy of pods of `objects`, which a probe finds it holding pods at, by name. */
const probedRevisions = (objects: readonly KubernetesObject[]): Map<string, string> =>
  new Map(
    objects.flatMap(({ kind, metadata }) =>
      kind === "ValidatingAdmissionPolicy" && metadata?.annotations?.[POLICY_PROBE_POD_ANNOTATION] !== undefined ? [[metadata.name ?? "", metadata.annotations[POLICY_REVISION_ANNOTATION] ?? ""] as const] : []
    ),
  );

/** Whether `path` is a workload's, as an apply waits for the policies of pods before. */
const workloadPath = (path: string): boolean => /\/(deployments|statefulsets|daemonsets|cronjobs)\//u.test(path);

test("no workload is applied until each policy of pods holds them as applied, at its revision: the sandbox gateway makes no standby the policy before would hold", async (t) => {
  const { kube, run } = await rig(t);
  const first = objectsOf();
  await run(applyInstallation(first, WAIT));
  // Each probed, the sessions' and the harness pools', and each found holding pods at once, as the fake's do.
  const revisions = probedRevisions(first);
  assert.deepEqual([...revisions.keys()].toSorted(), ["alasio-harness-pool-pods", "alasio-sandbox-pods"]);
  assert.deepEqual(new Map(kube.probes.map(({ policy, revision }) => [policy, revision])), revisions);
  // A release whose sessions' template differs, their resolvers, and with it what their policy holds a pool's pod, a restore's and a standby to.
  const next = objectsOf({ sessions: { fullModeNameservers: ["9.9.9.9"] } });
  const policy = "alasio-sandbox-pods";
  assert.notEqual(probedRevisions(next).get(policy), revisions.get(policy));
  // The API server holds pods to the policy before for five probes more.
  kube.policyLag.set(policy, 5);
  const [changed, probed] = [kube.changes.length, kube.probes.length];
  await run(applyInstallation(next, WAIT));
  const answered = kube.probes.slice(probed).filter((probe) => probe.policy === policy);
  assert.deepEqual(answered.map(({ revision }) => revision), [...Array.from({ length: 5 }, () => revisions.get(policy)), probedRevisions(next).get(policy)]);
  const workloads = kube.changes.slice(changed).flatMap(({ method, path }, index) => (method === "PATCH" && workloadPath(path) ? [changed + index] : []));
  assert.ok(workloads.length > 0, "no workload was applied");
  assert.ok((answered.at(-1)?.after ?? Infinity) <= Math.min(...workloads), "a workload was applied before the policy held pods as applied");
});

test("an apply whose policy of pods never holds them as applied fails within a minute, naming it, and applies no workload", { timeout: 120_000 }, async (t) => {
  const { kube, run } = await rig(t);
  await run(applyInstallation(objectsOf(), WAIT));
  kube.policyLag.set("alasio-sandbox-pods", Number.MAX_SAFE_INTEGER);
  const changed = kube.changes.length;
  const error = await run(Effect.flip(applyInstallation(objectsOf({ sessions: { fullModeNameservers: ["9.9.9.9"] } }), WAIT)));
  assert.equal(error._tag, "PolicyNotInForce");
  assert.match(error.message, /^the admission policy alasio-sandbox-pods did not hold pods as applied within 60 s \(.*a probe of whether this policy holds pods, at revision [0-9a-f]{16}\), so no workload was applied: none makes a pod the policy does not hold yet$/u);
  assert.deepEqual(kube.changes.slice(changed).filter(({ path }) => workloadPath(path)), []);
});

test("an apply whose probe of a policy of pods the API server never answers fails within a minute too, naming it, saying what the last probe answered, and applies no workload", { timeout: 240_000 }, async (t) => {
  const { kube, run } = await rig(t);
  const policy = "alasio-sandbox-pods";
  const probing = objectsOf().find(({ kind, metadata }) => kind === "ValidatingAdmissionPolicy" && metadata?.name === policy)?.metadata?.annotations?.[POLICY_PROBE_POD_ANNOTATION];
  const { namespace } = JSON.parse(probing ?? "{}") as { readonly namespace?: string };
  assert.ok(namespace, `${policy} names no namespace to probe it in`);
  const probe = `PATCH /api/v1/namespaces/${namespace}/pods/alasio-policy-probe`;
  await run(applyInstallation(objectsOf(), WAIT));
  /** An apply of a release whose policy's revision differs, failed: its error, and that it applied no workload within a minute and a half. */
  const failed = async (nameservers: string) => {
    const changed = kube.changes.length;
    const asked = Date.now();
    const error = await run(Effect.flip(applyInstallation(objectsOf({ sessions: { fullModeNameservers: [nameservers] } }), WAIT)));
    assert.ok(Date.now() - asked < 90_000, `failed ${Date.now() - asked} ms on`);
    assert.deepEqual(kube.changes.slice(changed).filter(({ path }) => workloadPath(path)), []);
    assert.equal(error._tag, "PolicyNotInForce");
    return error.message;
  };
  // Never answered.
  kube.unanswered.add(probe);
  assert.equal(await failed("9.9.9.9"), `the admission policy ${policy} did not hold pods as applied within 60 s (a pod that probes it was not answered), so no workload was applied: none makes a pod the policy does not hold yet`);
  // Answered at the revision before for a while, then no more: what it last answered is said.
  kube.unanswered.delete(probe);
  kube.policyLag.set(policy, Number.MAX_SAFE_INTEGER);
  const hung = setTimeout(() => kube.unanswered.add(probe), 2_000);
  t.after(() => clearTimeout(hung));
  assert.match(await failed("8.8.8.8"), /^the admission policy alasio-sandbox-pods did not hold pods as applied within 60 s \(.*a probe of whether this policy holds pods, at revision [0-9a-f]{16}\), so no workload was applied: none makes a pod the policy does not hold yet$/u);
});

test("a call the API server is too busy for, answered 504, 503 or 429, is asked again, after the Retry-After it says, within its bound; one failed otherwise, or past the bound, fails as answered", async (t) => {
  const { kube, run } = await rig(t, { busyFor: 5_000 });
  const policy = "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/alasio-harness-pool-pods";
  // Timed out twice as it applies the installation, as an API server under load does, then served.
  kube.busy.set(`PATCH ${policy}`, [{ status: 504 }, { status: 503 }]);
  await run(applyInstallation(objectsOf(), WAIT));
  assert.ok(kube.get(policy), "the policy was not applied");
  assert.deepEqual(kube.busy.get(`PATCH ${policy}`), []);
  // Asked to wait 2 s, past its own first wait of 1 s: asked again no sooner.
  const pool = "/api/v1/namespaces/alasio";
  kube.busy.set(`GET ${pool}`, [{ status: 429, retryAfter: 2 }]);
  const asked = Date.now();
  assert.ok(await run(Effect.flatMap(KubeApi, (api) => api.get({ ...kind("Namespace"), name: "alasio" }))));
  assert.ok(Date.now() - asked >= 2_000, `asked again ${Date.now() - asked} ms on`);
  // A 500 is the call's own failure: not asked again.
  kube.busy.set(`GET ${pool}`, [{ status: 500 }]);
  const failed = await run(Effect.flip(Effect.flatMap(KubeApi, (api) => api.get({ ...kind("Namespace"), name: "alasio" }))));
  assert.equal(failed.status, 500);
  // Done behind the timeout, then answered 504: an apply asked again sets what it set; a delete asked again finds it gone, and is done.
  kube.busy.set(`PATCH ${policy}`, [{ status: 504, committed: true }]);
  const applied = kube.changes.length;
  const before = structuredClone(kube.get(policy));
  await run(Effect.flatMap(KubeApi, (api) => api.apply(kube.get(policy) as KubernetesObject)));
  assert.deepEqual(kube.changes.slice(applied).map(({ method }) => method), ["PATCH", "PATCH"]);
  assert.deepEqual(kube.get(policy)?.spec, before?.spec);
  kube.busy.set(`DELETE ${policy}`, [{ status: 504, committed: true }]);
  await run(Effect.flatMap(KubeApi, (api) => api.remove({ ...kind("ValidatingAdmissionPolicy"), name: "alasio-harness-pool-pods" })));
  assert.equal(kube.get(policy), undefined);
  // Asked to wait past the command's deadline: failing at once, as answered.
  kube.busy.set(`GET ${pool}`, [{ status: 503, retryAfter: 60 }]);
  const told = Date.now();
  assert.equal((await run(Effect.flip(Effect.flatMap(KubeApi, (api) => api.get({ ...kind("Namespace"), name: "alasio" }))))).status, 503);
  assert.ok(Date.now() - told < 1_000, `gave up ${Date.now() - told} ms on`);
  // Too busy past the command's deadline: failing as last answered, at it, not past it; its own
  // waits of 1 s and 2 s, the third, of 4 s, past the deadline 5 s on.
  kube.busy.set(`GET ${pool}`, Array.from({ length: 100 }, () => ({ status: 503 })));
  const since = Date.now();
  const gaveUp = await run(Effect.flip(Effect.flatMap(KubeApi, (api) => api.get({ ...kind("Namespace"), name: "alasio" }))));
  assert.equal(gaveUp.status, 503);
  assert.ok(Date.now() - since >= 2_500 && Date.now() - since <= 5_500, `gave up ${Date.now() - since} ms on`);
});

test("objects reach the API server as the manifests have them, keys client-node's model lacks included", async (t) => {
  const { kube, run } = await rig(t);
  await run(applyInstallation(objectsOf(), WAIT));
  const policy = kube.get("/apis/networking.k8s.io/v1/namespaces/alasio-sessions/networkpolicies/alasio-sandboxes");
  assert.deepEqual((policy?.spec?.["ingress"] as Array<{ from: unknown[] }>)[0]?.from.length, 1);
  const crd = kube.get("/apis/apiextensions.k8s.io/v1/customresourcedefinitions/scaledobjects.keda.sh");
  assert.match(JSON.stringify(crd), /"x-kubernetes-/u);
});

test("applying again deletes what the installation no longer has, but for what holds data and what is not its own", async (t) => {
  const { kube, progress, run } = await rig(t);
  await run(applyInstallation(objectsOf(), WAIT));
  // Something in alasio's namespace that is not the installation's.
  kube.put("deployments", { apiVersion: "apps/v1", kind: "Deployment", metadata: { name: "mine", namespace: "alasio" } });
  const before = kube.changes.length;

  await run(applyInstallation(
    objectsOf({
      sessions: { createNamespace: false },
      lake: { enabled: false },
      objectStore: { bundled: { filerStore: { backups: { enabled: false } } } },
    }),
    WAIT,
  ));

  const deleted = kube.changes.slice(before).filter(({ method }) => method === "DELETE").map(({ path }) => path);
  assert.ok(deleted.includes("/apis/apps/v1/namespaces/alasio/deployments/alasio-lake-query"));
  assert.ok(deleted.includes("/apis/apps/v1/namespaces/alasio/deployments/alasio-neon-compute-ro"));
  assert.ok(!deleted.includes("/api/v1/namespaces/alasio-sessions"));
  assert.ok(!deleted.includes("/api/v1/namespaces/alasio/persistentvolumeclaims/alasio-seaweedfs-filer-store-backups"));
  assert.ok(kube.get("/api/v1/namespaces/alasio-sessions"));
  assert.ok(kube.get("/api/v1/namespaces/alasio/persistentvolumeclaims/alasio-seaweedfs-filer-store-backups"));
  assert.ok(kube.get("/apis/apps/v1/namespaces/alasio/deployments/mine"));
  assert.ok(progress.includes("kept Namespace alasio-sessions, no longer part of alasio, as it holds data; alasio uninstall --purge deletes it"));
  assert.ok(progress.includes("kept PersistentVolumeClaim alasio/alasio-seaweedfs-filer-store-backups, no longer part of alasio, as it holds data; alasio uninstall --purge deletes it"), progress.join("\n"));
  assert.ok(progress.includes("deleted Deployment alasio/alasio-neon-compute-ro, no longer part of alasio"));
});

test("a Job of the installation's left from before, as by an apply interrupted, is deleted and run afresh, its pod template changed", async (t) => {
  const { kube, run } = await rig(t);
  const job = "/apis/batch/v1/namespaces/alasio/jobs/alasio-neon-setup";
  kube.put("jobs", { apiVersion: "batch/v1", kind: "Job", metadata: { name: "alasio-neon-setup", namespace: "alasio" }, spec: { template: { spec: { containers: [] } } } });
  await run(applyInstallation(objectsOf(), WAIT));
  const changes = kube.changes.filter(({ path }) => path === job).map(({ method }) => method);
  assert.deepEqual(changes, ["DELETE", "PATCH", "DELETE"]);
});

test("a workload that does not run is waited for until the timeout, which says why", async (t) => {
  const { kube, progress, run } = await rig(t);
  kube.stuck.add("alasio");
  const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "300 millis", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.equal(
    error.message,
    [
      "not ready within 0.3s, still waiting for:",
      "  Deployment alasio/alasio: 0 of 1 available",
      '    container alasio of pod alasio-0 is waiting: ImagePullBackOff: Back-off pulling image "ghcr.io/eaucoin/alasio:0.0.0-development"',
      '    warning: Failed: Failed to pull image "ghcr.io/eaucoin/alasio:0.0.0-development": not found',
    ].join("\n"),
  );
  assert.ok(progress.includes("waiting for alasio (0 of 1 available)"));
});

test("a workload one of whose pods stops within its grace, as a node agent's does while restores read the bucket through it, is waited for past the timeout until it is gone, the wait saying so", { timeout: 60_000 }, async (t) => {
  const { kube, progress, run } = await rig(t);
  kube.stuck.add("alasio-node-agent");
  const STOPPING = "/api/v1/namespaces/alasio/pods/alasio-node-agent-before";
  /** The agent's pod before, stopping as its grace lets it until `until`, and what it logged last; held there past it, as by a finalizer, until the test removes it. */
  const stopping = (until: Date) => {
    kube.put("pods", {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name: "alasio-node-agent-before",
        namespace: "alasio",
        labels: { "app.kubernetes.io/name": "alasio", "app.kubernetes.io/instance": "alasio", "app.kubernetes.io/component": "node-agent" },
        deletionTimestamp: until.toISOString(),
        finalizers: ["example.com/held"],
      },
      spec: { nodeName: "machine", containers: [{ name: "node-agent", image: "alasio" }] },
      status: { phase: "Running" },
    });
    kube.logs.set("alasio-node-agent-before/node-agent", "serving\nthe node agent of machine stops once the restores reading the snapshots bucket through it are done: 1 read it now\n");
  };
  const until = new Date(Date.now() + 60_000);
  stopping(until);
  let ended = false;
  // Its timeout well past a poll, so a look the event loop is late to is still within it.
  const applied = run(applyInstallation(objectsOf(), { timeout: "1 second", poll: "10 millis" })).finally(() => (ended = true));
  /** Waits until alasio says `line`, as it waits. */
  const said = async (line: string) => {
    for (let waited = 0; !progress.includes(line); waited++) {
      assert.ok(waited < 3000, `${line} was not said: ${progress.join("\n")}`);
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  };
  // Once it waits for every workload, saying for what, it waits on past its timeout: whenever that wait begins, after the
  // gateway's for the agents to roll, which that pod holds its bound.
  await said(`waiting for alasio-node-agent (0 of 1 nodes ready; pod alasio-node-agent-before on machine stopping, as it may until ${until.toISOString()}, last saying: the node agent of machine stops once the restores reading the snapshots bucket through it are done: 1 read it now)`);
  await new Promise((resolve) => setTimeout(resolve, 1500));
  assert.equal(ended, false);
  // What it last logged, alone read.
  assert.ok(kube.logReads.length > 0);
  assert.ok(kube.logReads.every((query) => query.get("tailLines") === "1"), kube.logReads.map(String).join("; "));
  // Gone, it waits on for the agent after it, for its timeout from the last look that found
  // it; ready: done. Its pod's going and the agent's readiness are each waited on apart, as a
  // look reads the agent, then its pods, and a look that read the agent before one changed and
  // its pods after would not see the two at once.
  kube.objects.delete(STOPPING);
  await said("waiting for alasio-node-agent (0 of 1 nodes ready)");
  assert.equal(ended, false);
  const agents = kube.get("/apis/apps/v1/namespaces/alasio/daemonsets/alasio-node-agent");
  assert.ok(agents);
  agents.status = { ...agents.status, numberReady: 1 };
  await applied;

  // One past its grace, which the kubelet ends, holds no wait.
  kube.stuck.add("alasio-node-agent");
  stopping(new Date(Date.now() - 1000));
  const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "300 millis", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /^not ready within 0\.3s, still waiting for:\n {2}DaemonSet alasio\/alasio-node-agent: 0 of 1 nodes ready; pod alasio-node-agent-before on machine stopping/u);
});

test("a pod of a workload that says how long its pods take to stop is let go of once it has been stopping for longer, though its grace has long left, and no other is", async (t) => {
  const { kube, progress, run } = await rig(t);
  const metadata = { name: "store", namespace: "alasio", generation: 1, annotations: { [STOPPED_WITHIN_ANNOTATION]: "15" } };
  kube.put("statefulsets", { apiVersion: "apps/v1", kind: "StatefulSet", metadata, spec: { replicas: 1, selector: { matchLabels: { app: "store" } } }, status: { observedGeneration: 1, updatedReplicas: 0 } } as never);
  /** Looks at the store a while, its pod stopping for `seconds` of a grace of a minute: the grace each of its deletions gave it. */
  const deletions = async (seconds: number) => {
    const from = kube.changes.length;
    kube.put("pods", {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: "store-0", namespace: "alasio", labels: { app: "store" }, deletionGracePeriodSeconds: 60, deletionTimestamp: new Date(Date.now() + (60 - seconds) * 1000).toISOString() },
      spec: { containers: [{ name: "store", image: "store" }] },
    });
    await run(Effect.exit(awaitReady([{ apiVersion: "apps/v1", kind: "StatefulSet", namespace: "alasio", name: "store" }], { timeout: "100 millis", poll: "10 millis" })).pipe(Effect.timeoutOption("400 millis")));
    return kube.changes.slice(from).filter(({ method, path }) => method === "DELETE" && path.endsWith("/pods/store-0")).map(({ query }) => query?.get("gracePeriodSeconds"));
  };
  assert.deepEqual(await deletions(5), []);
  assert.deepEqual(await deletions(20), ["0"]);
  assert.ok(progress.includes("letting pod store-0 go, stopping for 15s, longer than its server takes to end"));
});

test("a stopping pod whose container has ended is said to say nothing last, not what the kubelet answers in its log's place", async (t) => {
  const { kube, run } = await rig(t);
  for (const [logged, saying] of [
    ["serving\nstopping now\n", ", last saying: stopping now"],
    ["unable to retrieve container logs for containerd://5a9aca661f7f4f9ccc21f1425fec61d6c81964a5d156a8a42fdbafb138bdb0a3", ""],
  ] as const) {
    kube.stuck.add("alasio-node-agent");
    kube.put("pods", {
      apiVersion: "v1",
      kind: "Pod",
      metadata: {
        name: "alasio-node-agent-before",
        namespace: "alasio",
        labels: { "app.kubernetes.io/name": "alasio", "app.kubernetes.io/instance": "alasio", "app.kubernetes.io/component": "node-agent" },
        deletionTimestamp: new Date(Date.now() - 1000).toISOString(),
        finalizers: ["example.com/held"],
      },
      spec: { nodeName: "machine", containers: [{ name: "node-agent", image: "alasio" }] },
      status: { phase: "Running" },
    });
    kube.logs.set("alasio-node-agent-before/node-agent", logged);
    const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "300 millis", poll: "10 millis" })));
    assert.equal(error._tag, "NotReadyInTime");
    const pod = /pod alasio-node-agent-before on machine stopping, as it may until [^,;\n)]+(.*)$/mu.exec(error.message);
    assert.ok(pod, error.message);
    assert.equal(pod[1], saying, error.message);
  }
});

test("a Job that fails fails the apply, saying why, before any workload is applied", async (t) => {
  const { kube, run } = await rig(t);
  kube.failing.add("alasio-neon-setup");
  const error = await run(Effect.flip(applyInstallation(objectsOf(), WAIT)));
  assert.equal(error._tag, "RolloutFailed");
  assert.match(error.message, /^failed:\n {2}Job alasio\/alasio-neon-setup: BackoffLimitExceeded: Job has reached the specified backoff limit/u);
  assert.ok(!kube.changes.some(({ path }) => pluralOf(path) === "deployments"));
});

test("removing an installation keeps what holds data, and with purge deletes it too", async (t) => {
  const { kube, run } = await rig(t);
  await run(applyInstallation(objectsOf(), WAIT));
  await run(removeInstallation({ purge: false }, WAIT));
  // The cluster's own, its pods and its node, aside.
  const left = [...kube.objects.values()].filter(({ kind }) => kind !== "Pod" && kind !== "Node").map(({ kind, metadata }) => `${kind} ${metadata.name}`).sort();
  assert.deepEqual(left, [
    "CustomResourceDefinition cloudeventsources.eventing.keda.sh",
    "CustomResourceDefinition clustercloudeventsources.eventing.keda.sh",
    "CustomResourceDefinition clustertriggerauthentications.keda.sh",
    "CustomResourceDefinition scaledjobs.keda.sh",
    "CustomResourceDefinition scaledobjects.keda.sh",
    "CustomResourceDefinition triggerauthentications.keda.sh",
    "CustomResourceDefinition verticalpodautoscalercheckpoints.autoscaling.k8s.io",
    "CustomResourceDefinition verticalpodautoscalers.autoscaling.k8s.io",
    "Namespace alasio",
    "Namespace alasio-sessions",
    "PersistentVolumeClaim alasio-seaweedfs-filer-store-backups",
  ]);
  await run(removeInstallation({ purge: true }, WAIT));
  // But the cluster's node.
  assert.deepEqual([...kube.objects.keys()], ["/api/v1/nodes/machine"]);
});

test("what scales a workload is applied after the workloads, and a ScaledObject, which KEDA finalizes, is deleted and waited for before KEDA is, pruned or removed", async (t) => {
  const { kube, run } = await rig(t);
  const operator = "/apis/apps/v1/namespaces/alasio/deployments/alasio-keda-operator";
  const path = "/apis/keda.sh/v1alpha1/namespaces/alasio/scaledobjects/scaled";
  kube.finalizers.set("finalizer.keda.sh", operator);
  const scaledObject = { apiVersion: "keda.sh/v1alpha1", kind: "ScaledObject", metadata: { name: "scaled", namespace: "alasio" }, spec: { scaleTargetRef: { name: "alasio" } } };
  /** Applies the installation of `install` with the ScaledObject, which KEDA then finalizes. */
  const applyScaled = async (install: Record<string, unknown> = {}) => {
    await run(applyInstallation([...objectsOf(install), scaledObject], WAIT));
    const applied = kube.get(path);
    assert.ok(applied);
    applied.metadata["finalizers"] = ["finalizer.keda.sh"];
  };

  await applyScaled();
  const changes = kube.changes.map(({ method, path }) => `${method} ${pluralOf(path)}`);
  assert.ok(changes.lastIndexOf("PATCH deployments") < changes.indexOf("PATCH scaledobjects"));

  // The ScaledObject and KEDA both go, KEDA once it has let go of the ScaledObject.
  await run(applyInstallation(objectsOf({ autoscaling: { keda: { enabled: false } } }), WAIT));
  assert.equal(kube.get(path), undefined);
  assert.equal(kube.get(operator), undefined);

  await applyScaled();
  await run(removeInstallation({ purge: false }, WAIT));
  assert.equal(kube.get(path), undefined);
  const deleted = kube.changes.filter(({ method }) => method === "DELETE").map(({ path }) => path);
  assert.ok(deleted.lastIndexOf(path) < deleted.lastIndexOf(operator));
});

test("a workload whose scale becomes a range keeps the replicas it runs as its scaler takes them over, rather than dropping to one", async (t) => {
  const { kube, run } = await rig(t);
  const grafana = "/apis/apps/v1/namespaces/alasio/deployments/alasio-grafana";
  await run(applyInstallation(objectsOf({ grafana: { scaling: { min: 2, max: 2 } } }), WAIT));
  const before = kube.changes.length;
  await run(applyInstallation(objectsOf({ grafana: { scaling: { min: 2, max: 4 } } }), WAIT));
  assert.equal(kube.get(grafana)?.spec?.["replicas"], 2);
  const handedOver = kube.changes.slice(before).filter(({ path, query }) => path === grafana && query.get("fieldManager") === "alasio-handover");
  assert.equal(handedOver.length, 1);
  // Once handed over, applying again hands nothing over.
  const again = kube.changes.length;
  await run(applyInstallation(objectsOf({ grafana: { scaling: { min: 2, max: 4 } } }), WAIT));
  assert.deepEqual(kube.changes.slice(again).filter(({ query }) => query.get("fieldManager") === "alasio-handover"), []);
});

test("a scaler no longer wanted is gone before the workloads it scaled are applied, so it sets none of their replicas back", async (t) => {
  const { kube, run } = await rig(t);
  const scaledObject = "/apis/keda.sh/v1alpha1/namespaces/alasio/scaledobjects/alasio-grafana";
  await run(applyInstallation(objectsOf({ grafana: { scaling: { min: 1, max: 3 } } }), WAIT));
  assert.ok(kube.get(scaledObject));
  const before = kube.changes.length;
  await run(applyInstallation(objectsOf({ grafana: { scaling: { min: 2, max: 2 } } }), WAIT));
  const changes = kube.changes.slice(before).map(({ method, path }) => `${method} ${path}`);
  assert.ok(changes.indexOf(`DELETE ${scaledObject}`) >= 0 && changes.indexOf(`DELETE ${scaledObject}`) < changes.findIndex((change) => change.startsWith("PATCH /apis/apps/v1/")));
  assert.equal(kube.get(scaledObject), undefined);
  assert.equal(kube.get("/apis/apps/v1/namespaces/alasio/deployments/alasio-grafana")?.spec?.["replicas"], 2);
});

test("a ScaledObject whose controller does not run to let go of it is let go of, saying so, rather than waited for until the timeout", async (t) => {
  const { kube, progress, run } = await rig(t);
  // KEDA's finalizer, of an operator that is not there.
  kube.finalizers.set("finalizer.keda.sh", "/apis/apps/v1/namespaces/elsewhere/deployments/keda-operator");
  const path = "/apis/keda.sh/v1alpha1/namespaces/alasio/scaledobjects/alasio-grafana";
  await run(applyInstallation(objectsOf({ grafana: { scaling: { min: 1, max: 3 } } }), WAIT));
  const applied = kube.get(path);
  assert.ok(applied);
  applied.metadata["finalizers"] = ["finalizer.keda.sh"];
  await run(applyInstallation(objectsOf(), WAIT));
  assert.equal(kube.get(path), undefined);
  assert.ok(progress.includes("letting go of ScaledObject alasio/alasio-grafana, as its controller has not within 2s"));
});

test("a PriorityClass whose preemption changes, which cannot change, is made anew; one unchanged is left be", async (t) => {
  const { kube, run } = await rig(t);
  const floor = "/apis/scheduling.k8s.io/v1/priorityclasses/alasio-floor";
  await run(applyInstallation(objectsOf(), WAIT));
  assert.equal(kube.get(floor)?.["preemptionPolicy"], "PreemptLowerPriority");
  const before = kube.changes.length;
  await run(applyInstallation(objectsOf({ autoscaling: { preemption: false } }), WAIT));
  assert.equal(kube.get(floor)?.["preemptionPolicy"], "Never");
  const deleted = kube.changes.slice(before).filter(({ method }) => method === "DELETE").map(({ path }) => path);
  assert.deepEqual(deleted.filter((path) => path.includes("/priorityclasses/")).sort(), [
    "/apis/scheduling.k8s.io/v1/priorityclasses/alasio-component",
    floor,
    "/apis/scheduling.k8s.io/v1/priorityclasses/alasio-turn",
  ]);
  const again = kube.changes.length;
  await run(applyInstallation(objectsOf({ autoscaling: { preemption: false } }), WAIT));
  assert.deepEqual(kube.changes.slice(again).filter(({ method, path }) => method === "DELETE" && path.includes("/priorityclasses/")), []);
});

test("a PriorityClass the installation no longer has is pruned with the rest, a pod running under it left as it is", async (t) => {
  const { kube, run } = await rig(t);
  const bound = "/apis/scheduling.k8s.io/v1/priorityclasses/alasio-bound";
  const pod = "/api/v1/namespaces/alasio/pods/alasio-neon-safekeeper-2";
  // As the release before left it: its class of the StatefulSets their claims hold to a node, and a pod of one running under it.
  kube.put("priorityclasses", { apiVersion: "scheduling.k8s.io/v1", kind: "PriorityClass", metadata: { name: "alasio-bound", labels: { "alasio.dev/installation": "alasio" } }, value: 100_001 });
  const running = { apiVersion: "v1", kind: "Pod", metadata: { name: "alasio-neon-safekeeper-2", namespace: "alasio" }, spec: { priorityClassName: "alasio-bound", priority: 100_001, nodeName: "machine" }, status: { phase: "Running" } };
  kube.put("pods", running);
  await run(applyInstallation(objectsOf(), WAIT));
  assert.equal(kube.get(bound), undefined);
  assert.ok(kube.changes.some(({ method, path }) => method === "DELETE" && path === bound));
  // Each pod keeps the priority it was given, and its StatefulSet makes it again of the new revision, under the new class.
  assert.ok(!kube.changes.some(({ path }) => path === pod));
  assert.equal((kube.get(pod)?.spec as { priorityClassName?: string } | undefined)?.priorityClassName, "alasio-bound");
});

/** The memory the platform's workloads of `objects` ask, their replicas times what each pod requests. */
const platformAsks = (objects: readonly KubernetesObject[]): number =>
  (objects as readonly { kind?: string; spec?: { replicas?: number; template?: { spec?: { priorityClassName?: string; containers?: { resources?: { requests?: Record<string, string> } }[] } } } }[])
    .filter(({ kind, spec }) => (kind === "Deployment" || kind === "StatefulSet") && spec?.template?.spec?.priorityClassName === "alasio-platform")
    .reduce((sum, { spec }) => sum + (spec?.replicas ?? 1) * (spec?.template?.spec?.containers ?? []).reduce((all, { resources }) => all + memoryBytes(resources?.requests?.["memory"] ?? "0"), 0), 0);

test("rolls the platform's pods only once the nodes have room for what they ask beside the pods bound there, waiting for it, and fails having rolled none once the timeout runs out", async (t) => {
  const objects = objectsOf();
  const asks = platformAsks(objects);
  assert.ok(asks > 0);
  const GIB = 2 ** 30;
  const setUp = (kube: FakeKube) => {
    kube.put("nodes", { apiVersion: "v1", kind: "Node", metadata: { name: "machine" }, status: { allocatable: { memory: `${64 * GIB}` }, conditions: [{ type: "Ready", status: "True" }] } });
    // A session's pod bound on the node, leaving a GiB less than the platform asks.
    kube.put("pods", {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: "sandboxes-none-bound", namespace: "alasio-sessions" },
      spec: { nodeName: "machine", containers: [{ name: "bayma", image: "bayma", resources: { requests: { memory: `${64 * GIB - asks + GIB}` } } }] },
      status: { phase: "Running" },
    });
  };
  const rolled = (kube: FakeKube) => kube.changes.some(({ method, path }) => method === "PATCH" && path.endsWith("/statefulsets/alasio-seaweedfs-master"));

  // No room until the timeout: none of the platform's rolled, and why said.
  const short = await rig(t);
  setUp(short.kube);
  await assert.rejects(short.run(applyInstallation(objects, WAIT)), (error: Error) => {
    assert.match(error.message, /the platform's pods ask .* more memory than they hold, and the nodes had .* unrequested beside the pods there, the sessions' and harnesses' bound among them, within 2s: none of the platform's was rolled/u);
    return true;
  });
  assert.equal(rolled(short.kube), false);
  assert.ok(short.progress.some((line) => line.startsWith("the platform's pods ask ") && line.includes("waiting for room before rolling them")), short.progress.join("\n"));

  // Room once the session is released: rolled then.
  const freed = await rig(t);
  setUp(freed.kube);
  // Released once the apply says it waits.
  const releasing = setInterval(() => {
    if (!freed.progress.some((line) => line.includes("waiting for room before rolling them"))) return;
    freed.kube.drop("/api/v1/namespaces/alasio-sessions/pods/sandboxes-none-bound");
    clearInterval(releasing);
  }, 20);
  t.after(() => clearInterval(releasing));
  await freed.run(applyInstallation(objects, { timeout: "10 seconds", poll: "10 millis" }));
  assert.equal(rolled(freed.kube), true);
  assert.ok(freed.progress.some((line) => line.includes("waiting for room before rolling them")));

  // Room from the first: rolled without a wait.
  const roomy = await rig(t);
  roomy.kube.put("nodes", { apiVersion: "v1", kind: "Node", metadata: { name: "machine" }, status: { allocatable: { memory: `${64 * GIB}` }, conditions: [{ type: "Ready", status: "True" }] } });
  await roomy.run(applyInstallation(objects, WAIT));
  assert.equal(rolled(roomy.kube), true);
  assert.ok(!roomy.progress.some((line) => line.includes("waiting for room")));
});

test("the room for the platform's pods counts a folder instance as it is, by its own pod's request, and no pod that has ended", () => {
  const MIB = 2 ** 20;
  const node = { apiVersion: "v1", kind: "Node", metadata: { name: "machine" }, status: { allocatable: { memory: `${13_438 * MIB}` }, conditions: [{ type: "Ready", status: "True" }] } };
  const pod = (name: string, namespace: string, memory: string, phase: string) => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace },
    spec: { nodeName: "machine", containers: [{ name: "bayma", image: "bayma", resources: { requests: { memory } } }] },
    status: { phase },
  });
  // The folder instance as the gateway made it, requesting its 4Gi, beside one that ended.
  const folder = pod("folder-bayma-1", "alasio-host", "4Gi", "Running");
  const ended = pod("folder-bayma-0", "alasio-host", "4Gi", "Succeeded");
  assert.deepEqual(platformRoom([], [node], [folder, ended]), { added: 0, room: (13_438 - 4096) * MIB });
  assert.deepEqual(platformRoom([], [node], [{ ...folder, spec: { ...folder.spec, containers: [{ ...folder.spec.containers[0]!, resources: { requests: { memory: "2240Mi" } } }] } }]), { added: 0, room: (13_438 - 2240) * MIB });
});

/** `objects`' Deployments as the cluster runs them, applied of another template than theirs, as before an upgrade: each the apply rolls. */
const runningBefore = (objects: readonly KubernetesObject[], kinds: readonly string[] = ["Deployment"]): KubernetesObject[] =>
  objects.filter(({ kind: of }) => kinds.includes(of ?? "")).map((object) => ({ ...object, metadata: { ...object.metadata, annotations: { ...object.metadata?.annotations, [TEMPLATE_HASH_ANNOTATION]: "of-the-release-before" } } }));

/** A Ready node, `machine`, of `bytes` of memory for pods. */
const machineOf = (bytes: number) => ({ apiVersion: "v1", kind: "Node", metadata: { name: "machine" }, status: { allocatable: { memory: `${bytes}` }, conditions: [{ type: "Ready", status: "True" }] } });

/** The memory the surge pods of the Deployments `names` (`namespace/name`) of `objects` ask, each of one replica. */
const surgeOf = (objects: readonly KubernetesObject[], names: readonly string[]): number =>
  (objects as V1Deployment[]).filter(({ kind: of, metadata }) => of === "Deployment" && names.includes(`${metadata?.namespace}/${metadata?.name}`))
    .reduce((sum, { spec }) => sum + (spec?.template.spec?.containers ?? []).reduce((all, { resources }) => all + memoryBytes(resources?.requests?.["memory"] ?? "0"), 0), 0);

test("the room an apply waits for counts the surge pod of each of the platform's Deployments it rolls, and rolls each of the host profile's others without one where what is left has no room for it, those asking least keeping theirs; none it does not roll", () => {
  const objects = objectsOf({ host: { enabled: true, uid: 1001, gid: 1002, home: "/home/operator", mounts: [{ name: "home", hostPath: "/home/operator", mountPath: "/home/operator" }] } }).map((object) => (object.kind === "Deployment" || object.kind === "DaemonSet" ? withTemplateHash(object as V1Deployment) : object));
  const before = runningBefore(objects);
  const GIB = 2 ** 30;
  const platform = platformRoom(objects, [machineOf(64 * GIB) as V1Node], []);
  const roomy = rollRoom(objects, [machineOf(64 * GIB) as V1Node], [], before);
  assert.ok(platform && roomy);
  // Every Deployment rolled: the platform's surge pods counted beside what it asks more; the rest keep theirs, the room holding them.
  assert.ok(roomy.added > platform.added, `${roomy.added} against ${platform.added}`);
  assert.deepEqual(roomy.unsurged, []);
  // Room for what the platform asks alone: each other Deployment that would make a surge pod rolls without one, the lake's intake among them.
  const tight = rollRoom(objects, [machineOf(roomy.added) as V1Node], [], before);
  assert.ok(tight);
  assert.ok(tight.unsurged.includes("alasio/alasio-lake-intake"), tight.unsurged.join(", "));
  // None of them that is not cheap to make again: neither the platform's, nor the gateway, Neon's proxy or the receiver.
  const movable = new Set(objects.filter(({ kind: of }) => of === "Deployment").filter((object) => (object as V1Deployment).spec?.template.metadata?.labels?.[MOVABLE_LABEL] === "true").map(({ metadata }) => `${metadata?.namespace}/${metadata?.name}`));
  assert.deepEqual(tight.unsurged.filter((name) => !movable.has(name)), []);
  // Room for the surge pod that asks least: that one keeps it, and every other rolls without.
  const least = tight.unsurged.map((name) => [name, surgeOf(objects, [name])] as const).toSorted(([a, x], [b, y]) => x - y || a.localeCompare(b))[0];
  assert.ok(least);
  const one = rollRoom(objects, [machineOf(roomy.added + least[1]) as V1Node], [], before);
  assert.deepEqual(one?.unsurged, tight.unsurged.filter((name) => name !== least[0]));
  // As the cluster runs them already: nothing rolls, so no surge pod is counted, nor given up.
  const unchanged = rollRoom(objects, [machineOf(platform.added) as V1Node], [], objects);
  assert.ok(unchanged);
  assert.deepEqual([unchanged.room, unchanged.unsurged, unchanged.asks.filter(({ rolls }) => rolls).map(({ name }) => name)], [platform.added, [], []]);
});

test("an apply rolls a Deployment without a surge pod where the node has no room for it beside the platform's, and waits for room for the platform's surge pods, failing once its timeout runs out", async (t) => {
  const objects = objectsOf();
  const stamped = objects.map((object) => (object.kind === "Deployment" ? withTemplateHash(object as V1Deployment) : object));
  const before = runningBefore(stamped);
  const GIB = 2 ** 30;
  const measured = rollRoom(stamped, [machineOf(64 * GIB) as V1Node], [], before);
  const platform = platformRoom(stamped, [machineOf(64 * GIB) as V1Node], []);
  assert.ok(measured && platform && measured.added > platform.added);
  const setUp = (kube: FakeKube, memory: number) => {
    kube.put("nodes", machineOf(memory));
    for (const deployment of before) kube.put("deployments", labelled(deployment) as never);
  };
  const deployment = (kube: FakeKube, name: string) => kube.get(`/apis/apps/v1/namespaces/alasio/deployments/${name}`) as V1Deployment | undefined;
  // Room for the platform's, its surge pods among it, and for no other's: the lake's intake rolled without one, as said.
  const tight = await rig(t);
  setUp(tight.kube, measured.added);
  await tight.run(applyInstallation(objects, WAIT));
  assert.deepEqual(deployment(tight.kube, "alasio-lake-intake")?.spec?.strategy, UNSURGED);
  // The gateway, not cheap to make again, keeps its surge pod: the room waited for counted it.
  assert.notDeepEqual(deployment(tight.kube, "alasio-sandbox-gateway")?.spec?.strategy, UNSURGED);
  assert.ok(tight.progress.includes("rolling alasio/alasio-lake-intake without a surge pod, its old pod stopped before its new one is made, as the nodes have no room for both beside what else the apply asks"), tight.progress.join("\n"));
  // Room for both: rolled as its manifest says.
  const roomy = await rig(t);
  setUp(roomy.kube, 64 * GIB);
  await roomy.run(applyInstallation(objects, WAIT));
  assert.equal(deployment(roomy.kube, "alasio-lake-intake")?.spec?.strategy, undefined);
  // Room for what the platform asks more, but not for its surge pods beside: none of the platform's rolled, its timeout run out.
  const short = await rig(t);
  setUp(short.kube, platform.added);
  await assert.rejects(short.run(applyInstallation(objects, WAIT)), /the platform's pods ask .* more memory than they hold/u);
  assert.equal(short.kube.changes.some(({ method, path }) => method === "PATCH" && path.endsWith("/statefulsets/alasio-seaweedfs-master")), false);
});

test("what an apply runs before its workloads, as an upgrade lets the folder instances go, runs once what they need is applied, before any of them is, and before the room they ask is weighed", async (t) => {
  const objects = objectsOf();
  const GIB = 2 ** 30;
  const { kube, progress, run } = await rig(t);
  kube.put("nodes", machineOf(platformAsks(objects) + GIB));
  // A folder instance bound, holding 2 GiB, which leaves a GiB less than the platform asks.
  const folder = { apiVersion: "v1", kind: "Pod", metadata: { name: "bayma-0123456789abcdef-a1b2c", namespace: "alasio-host" }, spec: { nodeName: "machine", containers: [{ name: "bayma", image: "bayma", resources: { requests: { memory: `${2 * GIB}` } } }] }, status: { phase: "Running" } };
  kube.put("pods", folder);
  let at = -1;
  const released = Effect.sync(() => {
    at = kube.changes.length;
    kube.drop("/api/v1/namespaces/alasio-host/pods/bayma-0123456789abcdef-a1b2c");
  });
  await run(applyInstallation(objects, WAIT, { beforeWorkloads: released }));
  const workload = ({ method, path }: { readonly method: string; readonly path: string }) => method === "PATCH" && /\/(?:deployments|statefulsets|daemonsets)\//u.test(path);
  assert.ok(at > 0);
  // What the workloads need, the Jobs that make it among it, applied before; no workload.
  assert.ok(kube.changes.slice(0, at).some(({ method, path }) => method === "PATCH" && path.includes("/jobs/")));
  assert.equal(kube.changes.slice(0, at).some(workload), false);
  assert.ok(kube.changes.slice(at).some(workload));
  // The room weighed after: what the folder instance held, freed, waited for by none.
  assert.ok(!progress.some((line) => line.includes("waiting for room")), progress.join("\n"));
});

test("letting the folder instances go waits on a gateway that takes a call and never answers no longer than its bound, saying so, and an apply goes on past what runs before its workloads once its timeout runs out", async (t) => {
  const { kube, progress, run } = await rig(t);
  await run(applyInstallation(objectsOf(), WAIT));
  kube.put("secrets", { apiVersion: "v1", kind: "Secret", metadata: { name: "alasio-sessions-caller", namespace: "alasio" }, data: { "caller-key": Buffer.from("key").toString("base64") } });
  /** A gateway's front, forwarded to as the command line reaches it, which lists one folder instance bound, unless `listing` is false, and answers no release. */
  const wedged = async (listing: boolean) => {
    const front = createHttpServer((request, response) => {
      if (listing && request.method === "GET" && request.url === "/folders") {
        response.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ folders: [{ key: "folder:claude:c1", harness: "claude", conversation: "c1", pod: "bayma-0123456789abcdef-a1b2c", boundAt: null, lastExecAt: null, failing: null }] }));
      }
    });
    await new Promise<void>((resolve) => front.listen(0, "127.0.0.1", resolve));
    t.after(() => new Promise((resolve) => (front.close(resolve), front.closeAllConnections())));
    kube.forwarded.set("alasio-sandbox-gateway-0:8080", (front.address() as AddressInfo).port);
  };
  for (const [listing, said] of [
    [true, "c1's folder instance under claude was not confirmed let go before the workloads were applied, and may hold its old template's request until it is: the sandbox gateway did not answer within 0.5s"],
    [false, "the folder instances were not confirmed let go before the workloads were applied, as the sandbox gateway did not list them: it did not answer within 0.5s"],
  ] as const) {
    await wedged(listing);
    const began = Date.now();
    await run(releaseFolders({ withinMs: 500 }));
    assert.ok(Date.now() - began < 10_000, `it took ${Date.now() - began} ms`);
    assert.ok(progress.includes(said), progress.slice(-5).join("\n"));
  }
  // Of the gateway's real bound, as long as a release may take: its hold while requests under way end, then its wait for the
  // folder instance's pod to stop, its REPL sessions dumped, and the release's wait past it.
  const grace = (folderPodSpec({ containers: [] }, "", "").terminationGracePeriodSeconds ?? 0) * 1000;
  assert.ok(grace >= 600_000 && FOLDER_GONE_MS > grace && RELEASE_HOLD_MS >= 300_000, `a grace of ${grace} ms, a hold of ${RELEASE_HOLD_MS} ms`);
  assert.ok(FOLDER_RELEASE_WITHIN_MS > RELEASE_HOLD_MS + FOLDER_GONE_MS, `${FOLDER_RELEASE_WITHIN_MS} ms against a hold of ${RELEASE_HOLD_MS} ms and ${FOLDER_GONE_MS} ms for the pod to be gone`);
  // What runs before the workloads that never ends holds the apply its timeout's worth alone, the workloads applied after it.
  const changes = kube.changes.length;
  await run(applyInstallation(objectsOf(), WAIT, { beforeWorkloads: Effect.never }));
  assert.ok(progress.some((line) => line.startsWith("what runs before the workloads, letting the folder instances go, did not end within what was left of the apply's timeout")), progress.slice(-5).join("\n"));
  assert.ok(kube.changes.slice(changes).some(({ method, path }) => method === "PATCH" && path.endsWith("/deployments/alasio-sandbox-gateway")));
});

test("an upgrade lets the folder instances go before the workloads where the gateway's configuration gives them another template than the one its gateway runs, and only then", () => {
  const objects = objectsOf({ host: { enabled: true, uid: 1001, gid: 1002, home: "/home/operator", mounts: [{ name: "home", hostPath: "/home/operator", mountPath: "/home/operator" }] } });
  const gateway = objects.find(({ kind: of, metadata }) => of === "ConfigMap" && metadata?.name === "alasio-sandbox-gateway") as V1ConfigMap | undefined;
  const config = JSON.parse(gateway?.data?.["config.json"] ?? "{}") as { folders: { template: V1PodTemplateSpec } | null };
  assert.ok(config.folders);
  const live = (change: (template: V1PodTemplateSpec) => void) => {
    const before = structuredClone(config);
    if (before.folders) change(before.folders.template);
    return JSON.stringify(before);
  };
  assert.equal(folderTemplateChanged(JSON.stringify(config), objects), false);
  // The release before's template, which requested more memory.
  assert.equal(folderTemplateChanged(live((template) => void (template.spec!.containers[0]!.resources = { requests: { memory: "4Gi" } })), objects), true);
  // No folder instance runs where the gateway has none, nor where no gateway runs yet.
  assert.equal(folderTemplateChanged(JSON.stringify({ ...config, folders: null }), objects), false);
  assert.equal(folderTemplateChanged(undefined, objects), false);
  // The release the template is labelled with is not read: of another release, or of none, as one before labelled none, the same.
  assert.equal(config.folders.template.metadata?.labels?.[RELEASE_VERSION_LABEL], VERSION);
  assert.equal(folderTemplateChanged(live((template) => void (template.metadata!.labels![RELEASE_VERSION_LABEL] = "10.0.30")), objects), false);
  assert.equal(folderTemplateChanged(live((template) => void delete template.metadata!.labels![RELEASE_VERSION_LABEL]), objects), false);
});

test("the room an upgrade weighs before it changes anything counts the folder instances it lets go first as gone, where it lets them go, and those alone", () => {
  const objects = objectsOf({ host: { enabled: true, uid: 1001, gid: 1002, home: "/home/operator", mounts: [{ name: "home", hostPath: "/home/operator", mountPath: "/home/operator" }] } });
  const gateway = objects.find(({ kind: of, metadata }) => of === "ConfigMap" && metadata?.name === "alasio-sandbox-gateway") as V1ConfigMap | undefined;
  const config = JSON.parse(gateway?.data?.["config.json"] ?? "{}") as { folders: { namespace: string; template: V1PodTemplateSpec } | null };
  assert.ok(config.folders);
  const namespace = config.folders.namespace;
  const MIB = 2 ** 20;
  /** A pod on the machine, of `namespace`, labelled `labels`, requesting `mib`. */
  const podOf = (name: string, of: string, labels: Record<string, string>, mib: number) =>
    ({ metadata: { name, namespace: of, labels }, spec: { nodeName: "machine", containers: [{ name: "main", resources: { requests: { memory: `${mib}Mi` } } }] }, status: { phase: "Running" } }) as V1Pod;
  const folder = podOf("bayma-0123456789abcdef-a1b2c", namespace, { [POOL_LABEL]: FOLDER_POOL }, 2240);
  const pool = podOf("sandboxes-none-0", "alasio-sessions", { [POOL_LABEL]: "none" }, 512);
  const elsewhere = podOf("bayma-other", "elsewhere", { [POOL_LABEL]: FOLDER_POOL }, 256);
  // Of the release before's template, which requested more: its folder instances alone, of its folder namespace.
  const older = structuredClone(config);
  older.folders!.template.spec!.containers[0]!.resources = { requests: { memory: "4Gi" } };
  const letGo = letGoFirst(JSON.stringify(older), objects);
  assert.ok(letGo);
  assert.deepEqual([folder, pool, elsewhere].filter(letGo).map(({ metadata }) => metadata?.name), [folder.metadata?.name]);
  // Of the same template, none.
  assert.equal(letGoFirst(JSON.stringify(config), objects), undefined);
  // Weighed so: what the folder instance requests counted unrequested, and said.
  const node = [machineOf(8192 * MIB) as V1Node];
  const kept = rollRoom([], node, [folder, pool], []);
  const gone = rollRoom([], node, [folder, pool], [], { letGo });
  assert.ok(kept && gone);
  assert.equal(gone.room - kept.room, 2240 * MIB);
  assert.deepEqual(describeRoomPlan(gone).slice(0, 2), [
    "room on machine: 8192 MiB for pods, 512 MiB requested, 7680 MiB unrequested",
    "  the folder instances let go before the workloads roll: 1 pod, 2240 MiB requested, counted unrequested",
  ]);
  assert.deepEqual(describeRoomPlan(kept).slice(0, 2), ["room on machine: 8192 MiB for pods, 2752 MiB requested, 5440 MiB unrequested", "fits: asks 0 MiB of 5440 MiB unrequested, 5440 MiB left"]);
});

/** The pod of the Deployment `name` of `objects`, as the cluster runs it, `<name>-0`, on the machine, requesting `mib`. */
const runningPodOf = (objects: readonly KubernetesObject[], name: string, mib: number) => {
  const deployment = objects.find(({ kind: of, metadata }) => of === "Deployment" && metadata?.name === name) as V1Deployment | undefined;
  assert.ok(deployment, name);
  return {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: `${name}-0`, namespace: deployment.metadata?.namespace ?? "", labels: { ...deployment.spec?.selector.matchLabels } },
    spec: { nodeName: "machine", containers: [{ name: "main", image: "main", resources: { requests: { memory: `${mib}Mi` } } }] },
    status: { phase: "Running" },
  };
};

test("where the room is short without them, the plan lets Grafana and the lake's readers go before the workloads roll, said, their pods counted unrequested; not where it fits, nor of a scale KEDA moves", () => {
  const objects = objectsOf();
  const MIB = 2 ** 20;
  assert.deepEqual(letGoForRoomOf(objects).map(({ metadata }) => metadata?.name).toSorted(), ["alasio-grafana", "alasio-lake-query"]);
  const asks = rollRoom(objects, [machineOf(64 * 2 ** 30) as V1Node], [], [])?.added ?? 0;
  assert.ok(asks > 0);
  const pods = [runningPodOf(objects, "alasio-lake-query", 600), runningPodOf(objects, "alasio-grafana", 700)] as V1Pod[];
  // 300 MiB short with them, 1000 MiB to spare without: let go, said, and fitting.
  const short = rollRoom(objects, [machineOf(asks + 1000 * MIB) as V1Node], pods, []);
  assert.ok(short?.forRoom);
  assert.deepEqual([short.forRoom.names.toSorted(), short.forRoom.pods, short.forRoom.bytes], [["alasio/alasio-grafana", "alasio/alasio-lake-query"], 2, 1300 * MIB]);
  assert.ok(short.added <= short.room, `${short.added} of ${short.room}`);
  const said = describeRoomPlan(short).find((line) => line.includes("let go before the workloads roll, as the room is short without them"));
  assert.match(said ?? "", /^ {2}alasio\/alasio-(lake-query|grafana), alasio\/alasio-(lake-query|grafana) let go before the workloads roll, as the room is short without them, and put back once they have: 2 pods, 1300 MiB requested, counted unrequested$/u);
  // Room with them: kept, nothing said.
  const roomy = rollRoom(objects, [machineOf(asks + 2000 * MIB) as V1Node], pods, []);
  assert.equal(roomy?.forRoom, null);
  assert.ok(!describeRoomPlan(roomy!).some((line) => line.includes("let go before the workloads roll, as the room")));
  // Short even without them: let go all the same, and still short, as an upgrade refuses it.
  const shorter = rollRoom(objects, [machineOf(asks - 100 * MIB) as V1Node], pods, []);
  assert.ok(shorter?.forRoom && shorter.added > shorter.room);
  // Of a scale KEDA moves, its replicas KEDA's: never let go.
  const scaledUp = objectsOf({ lake: { query: { scaling: { min: 1, max: 2 } } } });
  assert.deepEqual(letGoForRoomOf(scaledUp).map(({ metadata }) => metadata?.name), ["alasio-grafana"]);
});

test("an apply short of room lets Grafana and the lake's readers go before it rolls the workloads, their pods gone first, and puts them back once the rest have rolled; however it ends, failed too", async (t) => {
  const objects = objectsOf();
  const MIB = 2 ** 20;
  const asks = rollRoom(objects, [machineOf(64 * 2 ** 30) as V1Node], [], [])?.added ?? 0;
  /** A cluster running both, of their requests, on a machine with `spare` MiB beyond what the apply asks, beside them, and a pod of `hog` MiB. */
  const setUp = (kube: FakeKube, spare: number, hog = 0) => {
    kube.put("nodes", machineOf(asks + spare * MIB));
    for (const name of ["alasio-lake-query", "alasio-grafana"]) {
      const deployment = objects.find(({ kind: of, metadata }) => of === "Deployment" && metadata?.name === name)!;
      kube.put("deployments", labelled(deployment) as never);
    }
    kube.put("pods", runningPodOf(objects, "alasio-lake-query", 600));
    kube.put("pods", runningPodOf(objects, "alasio-grafana", 700));
    if (hog > 0) kube.put("pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "hog", namespace: "other" }, spec: { nodeName: "machine", containers: [{ name: "hog", image: "hog", resources: { requests: { memory: `${hog}Mi` } } }] }, status: { phase: "Running" } });
  };
  const patches = (kube: FakeKube, name: string) =>
    kube.changes.flatMap(({ method, path, body }, at) => (method === "PATCH" && path.endsWith(`/deployments/${name}`) ? [{ at, replicas: (body as { spec?: { replicas?: number } } | undefined)?.spec?.replicas }] : []));
  const platformAt = (kube: FakeKube) => kube.changes.findIndex(({ method, path }) => method === "PATCH" && path.endsWith("/statefulsets/alasio-seaweedfs-master"));
  const replicasOf = (kube: FakeKube, name: string) => (kube.get(`/apis/apps/v1/namespaces/alasio/deployments/${name}`) as V1Deployment | undefined)?.spec?.replicas;

  // 300 MiB short with them: both let go of no replicas before the platform rolls, then put back, the apply through.
  const short = await rig(t);
  setUp(short.kube, 1000);
  await short.run(applyInstallation(objects, WAIT));
  for (const name of ["alasio-lake-query", "alasio-grafana"]) {
    const applied = patches(short.kube, name);
    assert.equal(applied[0]?.replicas, 0, `${name}: ${JSON.stringify(applied)}`);
    assert.ok((applied[0]?.at ?? Infinity) < platformAt(short.kube), name);
    assert.equal(applied.at(-1)?.replicas, 1, name);
    assert.ok((applied.at(-1)?.at ?? -1) > platformAt(short.kube), name);
    assert.equal(replicasOf(short.kube, name), 1, name);
    assert.ok(short.kube.get(`/api/v1/namespaces/alasio/pods/${name}-0`), name);
  }
  assert.ok(short.progress.some((line) => line === "letting Deployment alasio/alasio-lake-query, Deployment alasio/alasio-grafana go before the workloads roll, as the nodes are short of room for the workloads otherwise: they are put back once the rest have rolled"), short.progress.join("\n"));
  assert.ok(short.progress.includes("putting Deployment alasio/alasio-lake-query, Deployment alasio/alasio-grafana back, let go for room"));
  assert.ok(!short.progress.some((line) => line.includes("waiting for room before rolling them")), short.progress.join("\n"));

  // Room with them: never let go.
  const roomy = await rig(t);
  setUp(roomy.kube, 2000);
  await roomy.run(applyInstallation(objects, WAIT));
  assert.ok(patches(roomy.kube, "alasio-lake-query").every(({ replicas }) => replicas === 1));
  assert.ok(!roomy.progress.some((line) => line.startsWith("letting ") || line.startsWith("putting ")));

  // Short even without them, the platform never rolled as the timeout runs out: the apply fails, and they are put back.
  const failing = await rig(t);
  setUp(failing.kube, 1000, 1500);
  await assert.rejects(failing.run(applyInstallation(objects, WAIT)), /the platform's pods ask .* more memory than they hold/u);
  assert.equal(platformAt(failing.kube), -1);
  for (const name of ["alasio-lake-query", "alasio-grafana"]) {
    assert.deepEqual(patches(failing.kube, name).map(({ replicas }) => replicas), [0, 1], name);
    assert.equal(replicasOf(failing.kube, name), 1, name);
  }
  assert.ok(failing.progress.includes("putting Deployment alasio/alasio-lake-query, Deployment alasio/alasio-grafana back, let go for room"), failing.progress.join("\n"));
});

test("a pod waits for room where the scheduler finds no node with the memory or CPU it requests, said of the node it is least short on, and of what it lacks there", () => {
  const MIB = 2 ** 20;
  const node = (name: string, memory: number) => ({ ...machineOf(memory * MIB), metadata: { name } }) as V1Node;
  const holding = (name: string, on: string, memory: number) => ({ metadata: { name }, spec: { nodeName: on, containers: [{ name: "main", resources: { requests: { memory: `${memory}Mi` } } }] }, status: { phase: "Running" } }) as V1Pod;
  const pending = (message: string): V1Pod => ({
    metadata: { name: "alasio-lake-intake-0" },
    spec: { containers: [{ name: "intake", resources: { requests: { memory: "700Mi", cpu: "100m" } } }] },
    status: { phase: "Pending", conditions: [{ type: "PodScheduled", status: "False", reason: "Unschedulable", message }] },
  }) as V1Pod;
  const nodes = [node("node1", 13_400), node("node2", 2_000)];
  const pods = [holding("folder", "node1", 13_300), holding("grafana", "node2", 1_900)];
  assert.equal(waitsForRoom(pending("0/2 nodes are available: 2 Insufficient memory."), nodes, pods), "alasio-lake-intake-0 waits for room on node1: 600 MiB of memory short");
  // Of CPU too, where the nodes say what they have of it.
  const cpu = [{ ...nodes[0]!, status: { ...nodes[0]!.status, allocatable: { memory: `${13_400 * MIB}`, cpu: "120m" } } }];
  const busy = { ...pods[0]!, spec: { ...pods[0]!.spec, containers: [{ name: "main", resources: { requests: { memory: "13300Mi", cpu: "70m" } } }] } } as V1Pod;
  assert.equal(waitsForRoom(pending("0/1 nodes are available: 1 Insufficient cpu, 1 Insufficient memory."), cpu, [busy]), "alasio-lake-intake-0 waits for room on node1: 600 MiB of memory and 50m CPU short");
  // Not for room: asking more than any node has for pods, which no room freed makes up; or short of nothing, nothing ending there.
  assert.equal(waitsForRoom({ ...pending("1 Insufficient memory"), spec: { containers: [{ name: "intake", resources: { requests: { memory: "64Gi" } } }] } }, [node("node1", 4_096)], []), null);
  assert.equal(neverFits({ ...pending("1 Insufficient memory"), spec: { containers: [{ name: "intake", resources: { requests: { memory: "64Gi" } } }] } }, [node("node1", 4_096)]), "pod alasio-lake-intake-0 asks 64.0 GiB of memory, where a node has 4.0 GiB at most for pods: no node will ever take it as it is");
  assert.equal(waitsForRoom(pending("0/2 nodes are available: 2 Insufficient memory."), nodes, []), null);
  // Short of nothing but what a pod ending there frees: it waits for that.
  const ending = { ...holding("ending", "node1", 13_300), metadata: { name: "ending", deletionTimestamp: new Date() } } as V1Pod;
  assert.equal(waitsForRoom(pending("0/1 nodes are available: 1 Insufficient memory."), [node("node1", 14_100)], [ending]), "alasio-lake-intake-0 waits for room on node1, as the pods ending there free it");
  // Of the nodes it may be scheduled onto alone: pinned to a full node, it waits there, and never fits where it asks more than that
  // node has, however much room another node has.
  const labelled = (name: string, memory: number) => ({ ...node(name, memory), metadata: { name, labels: { "kubernetes.io/hostname": name } } }) as V1Node;
  const pinned = (memory: string): V1Pod => ({ ...pending("0/2 nodes are available: 1 Insufficient memory, 1 node(s) didn't match Pod's node affinity/selector."), spec: { nodeSelector: { "kubernetes.io/hostname": "full" }, containers: [{ name: "intake", resources: { requests: { memory } } }] } }) as V1Pod;
  const two = [labelled("full", 4_096), labelled("roomy", 16_384)];
  assert.equal(waitsForRoom(pinned("700Mi"), two, [holding("held", "full", 4_000)]), "alasio-lake-intake-0 waits for room on full: 604 MiB of memory short");
  assert.equal(neverFits(pinned("8Gi"), two), "pod alasio-lake-intake-0 asks 8.0 GiB of memory, where a node has 4.0 GiB at most for pods: no node will ever take it as it is");
  // Not for room: a taint, a claim's node, or scheduled.
  assert.equal(waitsForRoom(pending("0/2 nodes are available: 2 node(s) had untolerated taint {dedicated: gpu}."), nodes, pods), null);
  assert.equal(waitsForRoom({ ...pending("1 Insufficient memory"), spec: { ...pending("").spec!, nodeName: "node1" } }, nodes, pods), null);
});

test("an apply whose workloads still waited for, each cheap to make again, wait for room alone ends degraded, saying why each waits, once they have for a while or as its timeout runs out; the gateway, Neon's proxy or one of the platform's that waits fails it, as does a pod no node could hold, or one short of nothing", async (t) => {
  const objects = objectsOf();
  const MIB = 2 ** 20;
  // What the room waited for counts of a cluster that runs none of it yet: the platform's, and the DaemonSets'.
  const asks = rollRoom(objects, [machineOf(64 * 2 ** 30) as V1Node], [], [])?.added ?? 0;
  /**
   * Once `workload`'s pod is made, it is not scheduled, as the scheduler finds no node with the memory it asks, `memory`, 700Mi
   * unless given; the node then left 100 MiB beside what the other pods there hold, or, `held` false, a GiB.
   */
  const roomless = (kube: FakeKube, workload: string, { memory = "700Mi", held = true, namespace = "alasio" }: { readonly memory?: string; readonly held?: boolean; readonly namespace?: string } = {}) => {
    kube.put("nodes", machineOf(asks + 100 * MIB));
    kube.stuck.add(workload);
    const path = `/api/v1/namespaces/${namespace}/pods/${workload}-0`;
    const waiting = setInterval(() => {
      const made = kube.get(path);
      if (!made) return;
      if (!(made.status?.["phase"] === "Pending" && (made.status["conditions"] as { reason?: string }[] | undefined)?.[0]?.reason === "Unschedulable")) {
        kube.put("pods", {
          ...made,
          spec: { containers: [{ name: "main", image: "main", resources: { requests: { memory } } }] },
          status: { phase: "Pending", conditions: [{ type: "PodScheduled", status: "False", reason: "Unschedulable", message: "0/1 nodes are available: 1 Insufficient memory." }] },
        });
      }
      // The node kept so, as the rest of the apply's pods are made beside it.
      const others = [...kube.objects].filter(([at, object]) => at !== path && object.kind === "Pod" && object.spec?.["nodeName"] === "machine" && !["Succeeded", "Failed"].includes(String(object.status?.["phase"])))
        .reduce((sum, [, object]) => sum + ((object.spec?.["containers"] as { resources?: { requests?: Record<string, string> } }[] | undefined) ?? []).reduce((all, { resources }) => all + memoryBytes(resources?.requests?.["memory"] ?? "0"), 0), 0);
      kube.put("nodes", machineOf(others + (held ? 100 * MIB : 1024 * MIB)));
    }, 10);
    t.after(() => clearInterval(waiting));
  };
  const why = "alasio-lake-intake: alasio-lake-intake-0 waits for room on machine: 600 MiB of memory short";
  // Waiting for room alone as the timeout runs out: degraded, not failed.
  const late = await rig(t);
  roomless(late.kube, "alasio-lake-intake");
  assert.deepEqual(await late.run(applyInstallation(objects, { timeout: "3 seconds", poll: "10 millis" })), [why]);
  // Waiting so for a while, well within the timeout: degraded then.
  const settled = await rig(t);
  roomless(settled.kube, "alasio-lake-intake");
  const began = Date.now();
  assert.deepEqual(await settled.run(applyInstallation(objects, { timeout: "60 seconds", poll: "10 millis" }, { roomWaitSettlesMs: 1_000 })), [why]);
  assert.ok(Date.now() - began < 30_000);
  // One alasio cannot do without a while waiting so fails the apply, as it did before: the sandbox gateway, which serves every
  // message and makes the platform's room, Neon's proxy, before main's database, and one of the platform's.
  // And a pool's, of the turns' class, cheap to make again as its free pods are, but without which no conversation binds.
  for (const [workload, namespace] of [["alasio-sandbox-gateway", "alasio"], ["alasio-neon-proxy", "alasio"], ["alasio-keda-operator", "alasio"], ["harness-claude", "alasio"], ["sandboxes-none", "alasio-sessions"]] as const) {
    const failing = await rig(t);
    roomless(failing.kube, workload, { namespace });
    await assert.rejects(failing.run(applyInstallation(objects, { timeout: "3 seconds", poll: "10 millis" })), (error: Error) => {
      assert.match(error.message, new RegExp(`^not ready within [^\\n]*\\n  Deployment ${namespace}/${workload}: `, "u"), workload);
      return true;
    });
  }
  // One that asks more than the node has for pods at all waits for nothing: the apply fails, saying so.
  const never = await rig(t);
  roomless(never.kube, "alasio-lake-intake", { memory: "64Gi" });
  await assert.rejects(never.run(applyInstallation(objects, { timeout: "3 seconds", poll: "10 millis" })), (error: Error) => {
    assert.match(error.message, /pod alasio-lake-intake-0 asks 64\.0 GiB of memory, where a node has [0-9.]+ GiB at most for pods: no node will ever take it as it is/u);
    return true;
  });
  // One that a node has room for, though the scheduler said otherwise, waits for something else: the apply fails, with its own reason.
  const unshort = await rig(t);
  roomless(unshort.kube, "alasio-lake-intake", { memory: "50Mi", held: false });
  await assert.rejects(unshort.run(applyInstallation(objects, { timeout: "3 seconds", poll: "10 millis" })), (error: Error) => {
    assert.match(error.message, /pod alasio-lake-intake-0 is not scheduled: 0\/1 nodes are available: 1 Insufficient memory\./u);
    assert.doesNotMatch(error.message, /waits for room/u);
    return true;
  });
});

test("the room for a rolled Deployment counts its peak once: its surge pod beside its old ones, or what it grows by where that is more, not both", () => {
  const MIB = 2 ** 20;
  const GIB = 2 ** 30;
  /** A Deployment of the platform's, `name`, of `replicas` asking `memory` each, as the apply gives it its template's hash. */
  const deploymentOf = (name: string, replicas: number, memory: string) =>
    withTemplateHash({
      apiVersion: "apps/v1",
      kind: "Deployment",
      metadata: { name, namespace: "alasio" },
      spec: { replicas, selector: { matchLabels: { app: name } }, template: { metadata: { labels: { app: name } }, spec: { priorityClassName: "alasio-platform", containers: [{ name: "main", resources: { requests: { memory } } }] } } },
    });
  /** Its pods as the cluster runs them, of the template before, asking `memory` each. */
  const podsOf = (name: string, replicas: number, memory: string) =>
    Array.from({ length: replicas }, (_, at) => ({ metadata: { name: `${name}-${at}`, namespace: "alasio", labels: { app: name } }, spec: { nodeName: "machine", containers: [{ name: "main", resources: { requests: { memory } } }] }, status: { phase: "Running" } }) as V1Pod);
  const node = [machineOf(64 * GIB) as V1Node];
  const room = (deployment: V1Deployment, pods: V1Pod[]) => rollRoom([deployment], node, pods, runningBefore([deployment]))?.added;
  // Of one replica, from 512 MiB to 1 GiB: the old pod held, and the new one beside it, 1 GiB more, not its growth and its surge pod both.
  assert.equal(room(deploymentOf("one", 1, "1Gi"), podsOf("one", 1, "512Mi")), GIB);
  // Of four, one surging, from 512 MiB to 1 GiB: four new beside the last old one as it is replaced, 2.5 GiB more, beyond their growth, 2 GiB.
  assert.equal(room(deploymentOf("four", 4, "1Gi"), podsOf("four", 4, "512Mi")), 2.5 * GIB);
  // Shrinking, from 1 GiB to 512 MiB: its surge pod alone.
  assert.equal(room(deploymentOf("less", 1, "512Mi"), podsOf("less", 1, "1Gi")), 512 * MIB);
});

test("the room for a rolled DaemonSet counts its surge pods, as its maxSurge says, and what it grows by on each node it runs a pod on", () => {
  const MIB = 2 ** 20;
  const GIB = 2 ** 30;
  /** A DaemonSet, `name`, its pods asking `memory`, rolled with `maxSurge` where given, as the apply gives it its template's hash. */
  const setOf = (name: string, memory: string, maxSurge?: number) =>
    withTemplateHash({
      apiVersion: "apps/v1",
      kind: "DaemonSet",
      metadata: { name, namespace: "alasio" },
      spec: {
        selector: { matchLabels: { app: name } },
        ...(maxSurge === undefined ? {} : { updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxSurge, maxUnavailable: 0 } } }),
        template: { metadata: { labels: { app: name } }, spec: { priorityClassName: "alasio-floor", containers: [{ name: "main", resources: { requests: { memory } } }] } },
      },
    } as V1DaemonSet);
  /** Its pods as the cluster runs them, of the template before, one on each of `nodes`, asking `memory` each. */
  const podsOf = (name: string, nodes: readonly string[], memory: string) =>
    nodes.map((node) => ({ metadata: { name: `${name}-${node}`, namespace: "alasio", labels: { app: name } }, spec: { nodeName: node, containers: [{ name: "main", resources: { requests: { memory } } }] }, status: { phase: "Running" } }) as V1Pod);
  const nodes = ["one", "two"].map((name) => ({ ...machineOf(64 * GIB), metadata: { name } }) as V1Node);
  const room = (set: V1DaemonSet, pods: V1Pod[]) => rollRoom([set], nodes, pods, runningBefore([set], ["DaemonSet"]))?.added;
  // Surging on one node at a time, from 128 MiB to 256 MiB on two nodes: the new pod beside the old one on one node, the other
  // node's grown, 384 MiB; not its growth alone, 256 MiB.
  assert.equal(room(setOf("mount", "256Mi", 1), podsOf("mount", ["one", "two"], "128Mi")), 384 * MIB);
  // Of no surge, as a DaemonSet's default: what it grows by on each node, 256 MiB.
  assert.equal(room(setOf("agent", "256Mi"), podsOf("agent", ["one", "two"], "128Mi")), 256 * MIB);
});

test("the room for a DaemonSet that runs no pod yet counts a pod on each node its controller would run one on: cordoned, not Ready or under pressure as any other, of its selector and the taints it tolerates alone", () => {
  const MIB = 2 ** 20;
  const GIB = 2 ** 30;
  const set = withTemplateHash({
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name: "mount", namespace: "alasio" },
    spec: {
      selector: { matchLabels: { app: "mount" } },
      template: { metadata: { labels: { app: "mount" } }, spec: { nodeSelector: { "alasio.dev/mounts": "true" }, containers: [{ name: "main", resources: { requests: { memory: "100Mi" } } }] } },
    },
  } as V1DaemonSet);
  /** A node of the set's selector, `name`, as `change` makes it. */
  const nodeOf = (name: string, change: (node: V1Node) => void = () => {}) => {
    const node = { ...structuredClone(machineOf(64 * GIB)), metadata: { name, labels: { "alasio.dev/mounts": "true" } } } as V1Node;
    change(node);
    return node;
  };
  const nodes = [
    nodeOf("ready"),
    nodeOf("cordoned", (node) => void (node.spec = { unschedulable: true, taints: [{ key: "node.kubernetes.io/unschedulable", effect: "NoSchedule" }] })),
    nodeOf("unready", (node) => {
      node.status!.conditions = [{ type: "Ready", status: "False" }];
      node.spec = { taints: [{ key: "node.kubernetes.io/not-ready", effect: "NoExecute" }] };
    }),
    nodeOf("pressed", (node) => void (node.spec = { taints: [{ key: "node.kubernetes.io/memory-pressure", effect: "NoSchedule" }] })),
    // Of a taint it does not tolerate, and of no label of its selector: none there.
    nodeOf("dedicated", (node) => void (node.spec = { taints: [{ key: "dedicated", value: "gpu", effect: "NoSchedule" }] })),
    { ...nodeOf("unlabelled"), metadata: { name: "unlabelled" } } as V1Node,
  ];
  // A new DaemonSet, applied for the first time: what it grows by, a pod on each of the four.
  assert.equal(rollRoom([set], nodes, [], [])?.added, 4 * 100 * MIB);
});

test("the room counts a new pod at what VPA sizes it, where its VerticalPodAutoscaler sizes the pods it targets as they are made: its recommendation, or what the live pods request now, not its template's", () => {
  const MIB = 2 ** 20;
  const GIB = 2 ** 30;
  /** The object store's gateway, of the platform's, one replica asking 672 MiB by its template, as the apply gives it its hash. */
  const deployment = withTemplateHash({
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name: "alasio-seaweedfs", namespace: "alasio" },
    spec: {
      replicas: 1,
      selector: { matchLabels: { app: "s3" } },
      template: { metadata: { labels: { app: "s3" } }, spec: { priorityClassName: "alasio-platform", containers: [{ name: "s3", resources: { requests: { memory: "672Mi" } } }, { name: "buckets", resources: { requests: { memory: "16Mi" } } }] } },
    },
  } as V1Deployment);
  /** Its pod as the cluster runs it, VPA having resized its s3 container in place to `s3`, and as its node has given it `given`. */
  const podOf = (s3: string, given?: string) =>
    ({
      metadata: { name: "alasio-seaweedfs-0", namespace: "alasio", labels: { app: "s3" } },
      spec: { nodeName: "machine", containers: [{ name: "s3", resources: { requests: { memory: s3 } } }, { name: "buckets", resources: { requests: { memory: "16Mi" } } }] },
      status: { phase: "Running", ...(given ? { containerStatuses: [{ name: "s3", image: "s3", imageID: "", ready: true, restartCount: 0, resources: { requests: { memory: given } } }] } : {}) },
    }) as V1Pod;
  /** Its VerticalPodAutoscaler, of `mode`, of what `policy` says of its s3 container, recommending `target` where given. */
  const sizerOf = (mode: string, target?: string, policy: Record<string, unknown> = {}): VerticalPodAutoscaler => ({
    apiVersion: "autoscaling.k8s.io/v1",
    kind: "VerticalPodAutoscaler",
    metadata: { name: "alasio-seaweedfs", namespace: "alasio" },
    spec: { targetRef: { apiVersion: "apps/v1", kind: "Deployment", name: "alasio-seaweedfs" }, updatePolicy: { updateMode: mode }, resourcePolicy: { containerPolicies: [{ containerName: "s3", ...policy }] } },
    ...(target ? { status: { recommendation: { containerRecommendations: [{ containerName: "s3", target: { cpu: "50m", memory: target } }] } } } : {}),
  });
  const node = [machineOf(64 * GIB) as V1Node];
  const plan = (pod: V1Pod, sizers: VerticalPodAutoscaler[]) => rollRoom([deployment], node, [pod], runningBefore([deployment]), { sizers });
  const asked = (pod: V1Pod, sizers: VerticalPodAutoscaler[]) => plan(pod, sizers)?.added;
  // Resized in place to 760.7 MiB, as VPA recommends: its surge pod asks that, beside the 16 MiB VPA does not size.
  const resized = podOf("797652173");
  assert.equal(asked(resized, [sizerOf("InPlace", "797652173")]), 797652173 + 16 * MIB);
  // Recommending more than the pod runs with, as made before the recommendation grew, given to each pod at its start: the recommendation.
  assert.equal(asked(podOf("672Mi"), [sizerOf("Initial", "800Mi")]), 816 * MIB);
  // Recommending nothing yet: what the live pod requests now, the more of its spec and what its node has given it.
  assert.equal(asked(podOf("700Mi", "720Mi"), [sizerOf("InPlace")]), 736 * MIB);
  // VPA that sizes nothing as pods are made, or sizes their CPU alone, or none at all: the template's.
  assert.equal(asked(resized, [sizerOf("Off", "797652173")]), 688 * MIB);
  assert.equal(asked(resized, [sizerOf("InPlace", "797652173", { controlledResources: ["cpu"] })]), 688 * MIB);
  assert.equal(asked(resized, []), 688 * MIB);
  // Said so, in MiB, exactly.
  const lines = describeRoomPlan(plan(resized, [sizerOf("InPlace", "797652173")])!);
  assert.equal(lines[1], "  Deployment alasio/alasio-seaweedfs: rolls with 1 surge pod of 776.7 MiB each, as VPA sizes them, asking 776.7 MiB at its peak: 64759.3 MiB unrequested → 63982.6 MiB unrequested");
});

test("two parts of an apply decided at once are decided against each other: of room for one surge pod, one keeps it and the other rolls without", async (t) => {
  const MIB = 2 ** 20;
  const deploymentOf = (name: string): KubernetesObject => withTemplateHash({
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name, namespace: "alasio" },
    spec: { replicas: 1, selector: { matchLabels: { app: name } }, template: { metadata: { labels: { app: name, [MOVABLE_LABEL]: "true" } }, spec: { containers: [{ name: "main", image: "main", resources: { requests: { memory: "300Mi" } } }] } } },
  } as V1Deployment);
  const [a, b] = [deploymentOf("a"), deploymentOf("b")] as const;
  const { kube, run } = await rig(t);
  kube.put("nodes", machineOf(500 * MIB));
  const plan = makeRollPlan([a, b], runningBefore([a, b]));
  const [first, second] = await run(Effect.all([plan.plan([a]), plan.plan([b])], { concurrency: 2 }));
  const strategies = [first?.[0], second?.[0]].map((object) => (object as V1Deployment | undefined)?.spec?.strategy);
  assert.deepEqual(strategies.toSorted((x, y) => JSON.stringify(x ?? null).localeCompare(JSON.stringify(y ?? null))), [UNSURGED, undefined].toSorted((x, y) => JSON.stringify(x ?? null).localeCompare(JSON.stringify(y ?? null))));
});

test("an apply weighs the room as alasio upgrade --check weighs it, of the same plan, logged as it begins to roll the workloads", async (t) => {
  const objects = objectsOf();
  const GIB = 2 ** 30;
  const { kube, progress, run } = await rig(t);
  kube.put("nodes", machineOf(64 * GIB));
  for (const deployment of runningBefore(objects.map((object) => (object.kind === "Deployment" ? withTemplateHash(object as V1Deployment) : object)))) kube.put("deployments", labelled(deployment) as never);
  const checked = await run(roomForInstallation(objects));
  assert.ok(checked);
  const lines = describeRoomPlan(checked);
  assert.ok(lines.some((line) => line.startsWith("  Deployment alasio/alasio-sandbox-gateway: rolls with 1 surge pod of ")), lines.join("\n"));
  await run(applyInstallation(objects, WAIT));
  const at = progress.indexOf(lines[0]!);
  assert.ok(at >= 0, progress.join("\n"));
  assert.deepEqual(progress.slice(at, at + lines.length), lines);
});

test("a Deployment cheap to make again is rolled with or without its surge pod as the room is as it is applied, not as it was when the apply began: one held for a DaemonSet to roll is decided once it has, as the node agent holds the gateway", async (t) => {
  const MIB = 2 ** 20;
  /** A Deployment cheap to make again, `name`, of one replica asking `memory`, as `annotations` say it is applied. */
  const deploymentOf = (name: string, memory: string, annotations: Record<string, string> = {}): KubernetesObject => ({
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name, namespace: "alasio", annotations },
    spec: { replicas: 1, selector: { matchLabels: { app: name } }, template: { metadata: { labels: { app: name, [MOVABLE_LABEL]: "true" } }, spec: { containers: [{ name: "main", image: "main", resources: { requests: { memory } } }] } } },
  } as KubernetesObject);
  const agent: KubernetesObject = {
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name: "agent", namespace: "alasio" },
    spec: { selector: { matchLabels: { app: "agent" } }, template: { metadata: { labels: { app: "agent" } }, spec: { containers: [{ name: "agent", image: "agent" }] } } },
  } as KubernetesObject;
  const early = deploymentOf("early", "100Mi");
  // Applied once the DaemonSet has rolled, as the sandbox gateway is once the node agents have.
  const late = deploymentOf("late", "300Mi", { [APPLIED_ONCE_ROLLED_ANNOTATION]: appliedAfter([{ kind: "DaemonSet", namespace: "alasio", name: "agent" }]) });
  const hog = { apiVersion: "v1", kind: "Pod", metadata: { name: "hog", namespace: "other" }, spec: { nodeName: "machine", containers: [{ name: "hog", image: "hog", resources: { requests: { memory: "900Mi" } } }] }, status: { phase: "Running" } };
  /** An apply of the three, each Deployment rolled as the cluster has it of another template, the node of a GiB, the hog there or not as `at` says, `then` changing it once the DaemonSet is applied. */
  const applied = async (hogFirst: boolean, then: (kube: FakeKube) => void) => {
    const { kube, progress, run } = await rig(t);
    kube.put("nodes", machineOf(1024 * MIB));
    if (hogFirst) kube.put("pods", hog);
    for (const deployment of runningBefore([early, late])) kube.put("deployments", labelled(deployment) as never);
    kube.onChange = ({ method, path }) => {
      if (method !== "PATCH" || !path.endsWith("/daemonsets/agent")) return;
      kube.onChange = undefined;
      then(kube);
    };
    await run(applyInstallation([agent, early, late], WAIT));
    const strategy = (name: string) => (kube.get(`/apis/apps/v1/namespaces/alasio/deployments/${name}`) as V1Deployment | undefined)?.spec?.strategy;
    return { early: strategy("early"), late: strategy("late"), progress };
  };
  // Neither it nor the DaemonSet on the cluster yet, nothing of a release before runs for it to wait out.
  const fresh = await rig(t);
  await fresh.run(applyInstallation([agent, late], WAIT));
  assert.ok(!fresh.progress.some((line) => line.startsWith("applying Deployment alasio/late once")), fresh.progress.join("\n"));
  // Room for both as the apply begins, taken once the DaemonSet is applied: the late one, decided then, rolls without its surge pod.
  const shrunk = await applied(false, (kube) => kube.put("pods", hog));
  assert.deepEqual([shrunk.early, shrunk.late], [undefined, UNSURGED]);
  assert.ok(shrunk.progress.includes("rolling alasio/late without a surge pod, its old pod stopped before its new one is made, as the nodes have no room for both beside what else the apply asks"));
  // No room for the late one's as the apply begins, freed before it is applied: it keeps its surge pod.
  const grown = await applied(true, (kube) => kube.drop("/api/v1/namespaces/other/pods/hog"));
  assert.deepEqual([grown.early, grown.late], [undefined, undefined]);
});

test("PriorityClasses are applied with the namespaces, before what uses them; DaemonSets with the workloads, waited for", async (t) => {
  const { kube, run } = await rig(t);
  const objects = [...objectsOf(), ...nodeServiceObjects()];
  await run(applyInstallation(objects, WAIT));
  const changes = kube.changes.map(({ method, path }) => `${method} ${pluralOf(path)}`);
  const first = (change: string) => changes.indexOf(change);
  assert.ok(changes.lastIndexOf("PATCH customresourcedefinitions") < first("PATCH priorityclasses"));
  assert.ok(first("PATCH priorityclasses") < first("PATCH serviceaccounts"));
  assert.ok(first("PATCH priorityclasses") < first("PATCH persistentvolumeclaims"));
  assert.ok(first("DELETE jobs") < first("PATCH daemonsets"));
  assert.ok(kube.get(PRIORITY_CLASS));

  kube.stuck.add("node-service");
  const error = await run(Effect.flip(applyInstallation(objects, { timeout: "300 millis", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /^not ready within 0\.3s, still waiting for:\n {2}DaemonSet kube-system\/node-service: 0 of 1 nodes ready\n {4}container service of pod node-service-0 is waiting: ImagePullBackOff/u);
});

test("the nodes' mount of workspace storage is applied only once the Valkeys it reaches are ready, so its pods never take a FUSE session over as its metadata engine restarts", async (t) => {
  const { kube, run, progress } = await rig(t);
  const objects = objectsOf();
  const changed = (from = 0) => kube.changes.slice(from).filter(({ method }) => method === "PATCH").map(({ path }) => `${pluralOf(path)}/${path.split("/").at(-1)}`);
  // Its metadata engine never ready: the mount is not applied at all.
  kube.stuck.add("alasio-valkey");
  const error = await run(Effect.flip(applyInstallation(objects, { timeout: "300 millis", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /StatefulSet alasio\/alasio-valkey: /u);
  assert.ok(changed().includes("statefulsets/alasio-valkey"));
  assert.ok(!changed().includes("daemonsets/alasio-workspace-mount"), "the mount was applied as its metadata engine was not ready");
  // The sandbox gateway, held for the node agents alone, applied all the same, the Valkeys' wait holding it not.
  assert.ok(changed().includes("deployments/alasio-sandbox-gateway"), changed().join(", "));
  // Ready, the mount is applied after both Valkeys, said.
  kube.stuck.delete("alasio-valkey");
  const since = kube.changes.length;
  await run(applyInstallation(objects, WAIT));
  const order = changed(since);
  const mount = order.indexOf("daemonsets/alasio-workspace-mount");
  assert.ok(mount > order.indexOf("statefulsets/alasio-valkey") && mount > order.indexOf("statefulsets/alasio-seaweedfs-filer-store"), order.join(", "));
  assert.ok(progress.includes("applying DaemonSet alasio/alasio-workspace-mount once StatefulSet alasio/alasio-valkey, StatefulSet alasio/alasio-seaweedfs-filer-store are ready"), progress.join("\n"));
});

test("the sandbox gateway is applied once the node agents have rolled on the Ready nodes, one not Ready holding it not, one cordoned as any other; an agent that does not run holds it its bound at most, said by its node and why, and what comes after is applied all the same", async (t) => {
  const { kube, run, progress } = await rig(t);
  const objects = objectsOf();
  const agents = objects.find(({ kind: of, metadata }) => of === "DaemonSet" && metadata?.name === "alasio-node-agent");
  assert.ok(agents, "the installation has no node agents");
  const labels = (agents as { spec: { selector: { matchLabels: Record<string, string> } } }).spec.selector.matchLabels;
  const nodeOf = (name: string, ready: boolean, unschedulable = false) =>
    kube.objects.set(`/api/v1/nodes/${name}`, {
      apiVersion: "v1",
      kind: "Node",
      metadata: { name },
      spec: { unschedulable, taints: unschedulable ? [{ key: "node.kubernetes.io/unschedulable", effect: "NoSchedule" }] : [] },
      status: { conditions: [{ type: "Ready", status: ready ? "True" : "Unknown" }] },
    });
  /** An agent of the release before's on `node`, not ready. */
  const before = (node: string) =>
    kube.objects.set(`/api/v1/namespaces/alasio/pods/alasio-node-agent-${node}`, {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: `alasio-node-agent-${node}`, namespace: "alasio", labels: { ...labels, "controller-revision-hash": "before" } },
      spec: { nodeName: node },
      status: { phase: "Running", conditions: [{ type: "Ready", status: "False" }] },
    });
  // The cluster's one node is Ready; another is not, with an agent of the release before's on it.
  nodeOf("machine", true);
  nodeOf("gone-quiet", false);
  before("gone-quiet");
  const patched = (from: number) => kube.changes.slice(from).filter(({ method }) => method === "PATCH").map(({ path }) => `${pluralOf(path)}/${path.split("/").at(-1)}`);
  await run(applyInstallation(objects, WAIT));
  // Waited on neither.
  assert.ok(!progress.some((line) => line.startsWith("waiting for alasio-node-agent")), progress.join("\n"));
  const order = patched(0);
  assert.ok(order.indexOf("deployments/alasio-sandbox-gateway") > order.indexOf("daemonsets/alasio-node-agent"), order.join(", "));
  assert.ok(!progress.some((line) => line.startsWith("going on though")), progress.join("\n"));

  // A Ready node cordoned runs what is on it, sessions through its agent among them: its agent of the release before's holds
  // the gateway its bound, said.
  nodeOf("draining", true, true);
  before("draining");
  await run(applyInstallation(objects, { timeout: "500 millis", poll: "10 millis" }));
  const cordoned = progress.find((line) => line.startsWith("going on though DaemonSet alasio/alasio-node-agent has not rolled"));
  assert.ok(cordoned, progress.join("\n"));
  assert.match(cordoned, /node draining: pod alasio-node-agent-draining is Running/u);
  assert.doesNotMatch(cordoned, /gone-quiet|machine/u);
  kube.objects.delete("/api/v1/nodes/draining");
  kube.objects.delete("/api/v1/namespaces/alasio/pods/alasio-node-agent-draining");

  // Its agent on the Ready node does not run: the gateway applied once its bound has passed, said, and the phase after it.
  progress.length = 0;
  kube.stuck.add("alasio-node-agent");
  const since = kube.changes.length;
  const error = await run(Effect.flip(applyInstallation(objects, { timeout: "500 millis", poll: "10 millis" })));
  // The wait for every workload after the apply is its own, and fails as it did.
  assert.equal(error._tag, "NotReadyInTime");
  const after = patched(since);
  assert.ok(after.includes("deployments/alasio-sandbox-gateway"), after.join(", "));
  assert.ok(after.indexOf("deployments/alasio-sandbox-gateway") < after.findIndex((change) => change.startsWith("scaledobjects/") || change.startsWith("verticalpodautoscalers/")), after.join(", "));
  const warned = progress.find((line) => line.startsWith("going on though DaemonSet alasio/alasio-node-agent has not rolled"));
  assert.ok(warned, progress.join("\n"));
  assert.match(warned, /node machine: container [^ ]+ of pod alasio-node-agent-0 is waiting: ImagePullBackOff/u);
  assert.doesNotMatch(warned, /gone-quiet/u);
});

test("the sandbox gateway waits on a Ready node the node agents run on that has none of them yet, or one not yet scheduled, naming each; not on one whose taint they do not tolerate", async (t) => {
  const { kube, run, progress } = await rig(t);
  const objects = objectsOf();
  const agents = objects.find(({ kind: of, metadata }) => of === "DaemonSet" && metadata?.name === "alasio-node-agent");
  assert.ok(agents, "the installation has no node agents");
  const labels = (agents as { spec: { selector: { matchLabels: Record<string, string> } } }).spec.selector.matchLabels;
  const nodeOf = (name: string, taints: readonly Record<string, string>[] = []) =>
    kube.objects.set(`/api/v1/nodes/${name}`, { apiVersion: "v1", kind: "Node", metadata: { name }, spec: { taints }, status: { conditions: [{ type: "Ready", status: "True" }] } });
  nodeOf("machine");
  // One whose old agent is gone and whose new one is not yet made; one whose new one is made and not yet scheduled; one the
  // agents do not run on; and one whose network is not yet set up, which the controller gives a pod not on the host's
  // network no toleration of.
  nodeOf("between");
  nodeOf("scheduling");
  nodeOf("dedicated", [{ key: "example.com/dedicated", value: "other", effect: "NoSchedule" }]);
  nodeOf("unnetworked", [{ key: "node.kubernetes.io/network-unavailable", effect: "NoSchedule" }]);
  kube.objects.set("/api/v1/namespaces/alasio/pods/alasio-node-agent-scheduling", {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: "alasio-node-agent-scheduling", namespace: "alasio", labels },
    spec: { affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: ["scheduling"] }] }] } } } },
    status: { phase: "Pending" },
  });
  // The agents of the release before on the cluster, which the gateway waits out.
  kube.put("daemonsets", labelled(agents) as never);
  // Applied all the same once its bound has passed, the DaemonSet's own status saying its one pod ready.
  await run(applyInstallation(objects, { timeout: "500 millis", poll: "10 millis" }));
  const warned = progress.find((line) => line.startsWith("going on though DaemonSet alasio/alasio-node-agent has not rolled"));
  assert.ok(warned, progress.join("\n"));
  assert.match(warned, /node between: no pod of it yet/u);
  assert.match(warned, /node scheduling: pod alasio-node-agent-scheduling is Pending/u);
  assert.doesNotMatch(warned, /machine|dedicated|unnetworked/u);
});

test("a DaemonSet is waited on to roll on the nodes its controller runs its pods on: by the node its template names, its node selector, its required node affinity, and the taints its pods tolerate, its own and those its controller gives them", async (t) => {
  const { kube, run, progress } = await rig(t);
  const node = (name: string, labels: Record<string, string>, taints: readonly Record<string, string>[] = [], ready = true) =>
    kube.objects.set(`/api/v1/nodes/${name}`, { apiVersion: "v1", kind: "Node", metadata: { name, labels }, spec: { taints }, status: { conditions: [{ type: "Ready", status: ready ? "True" : "False" }] } });
  const ours = { pool: "sessions", zone: "a" };
  node("plain", ours);
  node("cordoned", ours, [{ key: "node.kubernetes.io/unschedulable", effect: "NoSchedule" }]);
  node("pressed", ours, [{ key: "node.kubernetes.io/memory-pressure", effect: "NoSchedule" }]);
  node("tolerated", ours, [{ key: "example.com/dedicated", value: "agents", effect: "NoExecute" }]);
  node("down", ours, [{ key: "node.kubernetes.io/not-ready", effect: "NoExecute" }], false);
  node("unnetworked", ours, [{ key: "node.kubernetes.io/network-unavailable", effect: "NoSchedule" }]);
  node("untolerated", ours, [{ key: "example.com/dedicated", value: "other", effect: "NoSchedule" }]);
  node("unselected", { ...ours, pool: "other" });
  node("elsewhere", { ...ours, zone: "b" });
  node("unlabelled", { pool: "sessions" });
  kube.put("daemonsets", {
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name: "node-service", namespace: "kube-system", uid: "node-service", generation: 1 },
    spec: {
      selector: { matchLabels: { app: "node-service" } },
      template: {
        metadata: { labels: { app: "node-service" } },
        spec: {
          containers: [{ name: "service", image: "example.com/node-service:1" }],
          nodeSelector: { pool: "sessions" },
          tolerations: [{ key: "example.com/dedicated", operator: "Equal", value: "agents" }],
          affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["a", "c"] }] }] } } },
        },
      },
    },
    status: { observedGeneration: 1, desiredNumberScheduled: 5, updatedNumberScheduled: 0, numberReady: 0 },
  });
  const rolled = await run(awaitRolled({ ...kind("DaemonSet"), namespace: "kube-system", name: "node-service" }, { timeout: "200 millis", poll: "10 millis" }));
  assert.equal(rolled, false);
  const warned = progress.find((line) => line.startsWith("going on though DaemonSet kube-system/node-service has not rolled"));
  assert.ok(warned, progress.join("\n"));
  const named = [...warned.matchAll(/node ([a-z-]+): no pod of it yet/gu)].map(([, name]) => name).sort();
  assert.deepEqual(named, ["cordoned", "plain", "pressed", "tolerated"]);
  // One whose template names its node runs a pod on that node alone.
  kube.put("daemonsets", {
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name: "pinned", namespace: "kube-system", uid: "pinned", generation: 1 },
    spec: {
      selector: { matchLabels: { app: "pinned" } },
      template: { metadata: { labels: { app: "pinned" } }, spec: { containers: [{ name: "service", image: "example.com/node-service:1" }], nodeName: "pressed" } },
    },
    status: { observedGeneration: 1, desiredNumberScheduled: 1, updatedNumberScheduled: 0, numberReady: 0 },
  });
  assert.equal(await run(awaitRolled({ ...kind("DaemonSet"), namespace: "kube-system", name: "pinned" }, { timeout: "200 millis", poll: "10 millis" })), false);
  const pinned = progress.find((line) => line.startsWith("going on though DaemonSet kube-system/pinned has not rolled"));
  assert.ok(pinned, progress.join("\n"));
  assert.deepEqual([...pinned.matchAll(/node ([a-z-]+): no pod of it yet/gu)].map(([, name]) => name), ["pressed"]);
});

test("a DaemonSet whose pods are unready only on nodes not Ready is as ready as it can be, so the apply is through; one with none ready on a Ready node, or with an unready one on a Ready node cordoned, is not", async (t) => {
  const { kube, run } = await rig(t);
  const node = (name: string, ready: boolean, cordoned = false) =>
    kube.objects.set(`/api/v1/nodes/${name}`, {
      apiVersion: "v1",
      kind: "Node",
      metadata: { name },
      spec: { unschedulable: cordoned, taints: cordoned ? [{ key: "node.kubernetes.io/unschedulable", effect: "NoSchedule" }] : [] },
      status: { conditions: [{ type: "Ready", status: ready ? "True" : "Unknown" }] },
    });
  // The node the fake runs the node agents' one pod on is not Ready, its pod not ready with it; another is, its agent of the
  // current revision ready, as the DaemonSet makes it.
  node("machine", false);
  node("other", true);
  kube.stuck.add("alasio-node-agent");
  const ofOther = "/api/v1/namespaces/alasio/pods/alasio-node-agent-other";
  const mirrored = setInterval(() => {
    const made = kube.get("/api/v1/namespaces/alasio/pods/alasio-node-agent-0");
    if (!made || !kube.objects.has("/api/v1/nodes/other")) return;
    kube.put("pods", { apiVersion: "v1", kind: "Pod", metadata: { name: "alasio-node-agent-other", namespace: "alasio", labels: { ...made.metadata.labels } }, spec: { nodeName: "other" }, status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }] } });
  }, 5);
  t.after(() => clearInterval(mirrored));
  await run(applyInstallation(objectsOf(), { timeout: "500 millis", poll: "10 millis" }));
  // Its every node not Ready, it runs nothing ready, and is not.
  kube.objects.delete("/api/v1/nodes/other");
  kube.objects.delete(ofOther);
  const none = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "500 millis", poll: "10 millis" })));
  assert.equal(none._tag, "NotReadyInTime");
  assert.match(none.message, /DaemonSet alasio\/alasio-node-agent: /u);
  // A Ready node, cordoned or not, whose agent is not ready, holds it as before.
  for (const cordoned of [false, true]) {
    node("machine", true, cordoned);
    const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "500 millis", poll: "10 millis" })));
    assert.equal(error._tag, "NotReadyInTime");
    assert.match(error.message, /DaemonSet alasio\/alasio-node-agent: /u);
  }
});

test("an apply whose wait for the workloads others are held for fails, and whose apply of those held for DaemonSets to roll fails too, says both", async (t) => {
  const { kube, run, progress } = await rig(t);
  const agents = objectsOf().find(({ kind: of, metadata }) => of === "DaemonSet" && metadata?.name === "alasio-node-agent");
  assert.ok(agents, "the installation has no node agents");
  kube.put("daemonsets", labelled(agents) as never);
  kube.stuck.add("alasio-valkey");
  kube.busy.set("PATCH /apis/apps/v1/namespaces/alasio/deployments/alasio-sandbox-gateway", [{ status: 422 }]);
  const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "300 millis", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /StatefulSet alasio\/alasio-valkey: /u);
  assert.ok(progress.some((line) => line.startsWith("applying what was held for DaemonSets to roll failed too: ")), progress.join("\n"));
});

test("the wait for the Valkeys the mount waits on and the wait for every workload share one timeout: a Valkey ready only late leaves the rest what is left of it", async (t) => {
  const { kube, run, progress } = await rig(t);
  kube.stuck.add("alasio-valkey");
  kube.stuck.add("alasio");
  /** When the mount began to wait for the Valkeys, as it says. */
  let waited: number | undefined;
  // Ready two thirds of the way through the timeout from that, as one slow to load its file is.
  const late = setInterval(() => {
    if (waited === undefined && progress.some((line) => line.startsWith("applying DaemonSet alasio/alasio-workspace-mount once"))) waited = Date.now();
    if (waited === undefined || Date.now() - waited < 2_700) return;
    clearInterval(late);
    const valkey = kube.get("/apis/apps/v1/namespaces/alasio/statefulsets/alasio-valkey");
    assert.ok(valkey);
    valkey.status = { ...valkey.status, readyReplicas: 1, availableReplicas: 1 };
  }, 10);
  t.after(() => clearInterval(late));
  const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "4 seconds", poll: "10 millis" })));
  assert.ok(waited !== undefined, "the mount waited for no Valkey");
  const took = Date.now() - waited;
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /Deployment alasio\/alasio: /u);
  assert.doesNotMatch(error.message, /alasio-valkey/u);
  // Said of the one timeout it was given.
  assert.match(error.message, /^not ready within 4s, /u);
  // Within its one timeout of the Valkey's wait, and what applying and saying why take: not a
  // second timeout after it, which would end it 6.7 s on at the soonest.
  assert.ok(took < 5_200, `failed ${took} ms after the Valkeys' wait began, given 4000 ms`);
});

/** The path of the Job `name` in alasio's namespace, as the fake keeps it. */
const jobPath = (name: string) => `/apis/batch/v1/namespaces/alasio/jobs/${name}`;

/**
 * Has the Job `name`, stuck running, complete `ms` after it is applied, as one that takes its
 * time does: when it completed, once it has, as the apply's pace under load is the runner's.
 */
function completesAfter(t: TestContext, kube: FakeKube, name: string, ms: number): { completedAt: number | null } {
  kube.stuck.add(name);
  const completion: { completedAt: number | null } = { completedAt: null };
  let appliedAt: number | null = null;
  const watching = setInterval(() => {
    const job = kube.get(jobPath(name));
    if (!job) return;
    appliedAt ??= Date.now();
    if (Date.now() - appliedAt < ms) return;
    clearInterval(watching);
    kube.stuck.delete(name);
    job.status = { conditions: [{ type: "Complete", status: "True", reason: "Complete", message: "" }] };
    completion.completedAt = Date.now();
  }, 10);
  t.after(() => clearInterval(watching));
  return completion;
}

test("what an apply does before its workloads' waits, a slow Job among it, takes nothing of the timeout those waits share", async (t) => {
  const { kube, run } = await rig(t);
  // A setup taking three quarters of the timeout, and alasio ready only a while after it: past the timeout from the start, within it from the waits.
  const setup = completesAfter(t, kube, "alasio-neon-setup", 1_500);
  kube.stuck.add("alasio");
  const ready = setInterval(() => {
    if (setup.completedAt === null || Date.now() - setup.completedAt < 1_500) return;
    clearInterval(ready);
    const alasio = kube.get("/apis/apps/v1/namespaces/alasio/deployments/alasio");
    assert.ok(alasio);
    alasio.status = { ...alasio.status, readyReplicas: 1, availableReplicas: 1 };
  }, 10);
  t.after(() => clearInterval(ready));
  await run(applyInstallation(objectsOf(), { timeout: "2 seconds", poll: "10 millis" }));
  assert.ok(setup.completedAt !== null && Date.now() - setup.completedAt >= 1_500, "alasio was ready before the test made it so");
});

test("a Valkey the mount waits for that is never ready, its wait begun well into the apply, fails it one timeout after that wait began, naming it", async (t) => {
  const { kube, run } = await rig(t);
  const setup = completesAfter(t, kube, "alasio-neon-setup", 1_500);
  kube.stuck.add("alasio-valkey");
  const error = await run(Effect.flip(applyInstallation(objectsOf(), { timeout: "2 seconds", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /^not ready within 2s, still waiting for:\n {2}StatefulSet alasio\/alasio-valkey: /u);
  // The Valkey's whole 2 s, from the wait that began as the Job completed, and what saying why takes.
  assert.ok(setup.completedAt !== null);
  const waited = Date.now() - setup.completedAt;
  assert.ok(waited >= 1_900 && waited < 3_500, `failed ${waited} ms after the Job completed`);
});

test("a workload's applied-after naming what the installation applies in another phase fails the apply, naming it; one naming what it has not waits for the rest alone", async (t) => {
  const { kube, run, progress } = await rig(t);
  const naming = (extra: string) => objectsOf().map((object) =>
    object.kind === "DaemonSet" && object.metadata?.name === "alasio-workspace-mount"
      ? { ...object, metadata: { ...object.metadata, annotations: { ...object.metadata.annotations, "alasio.dev/applied-after": `${object.metadata.annotations?.["alasio.dev/applied-after"]},${extra}` } } }
      : object
  );
  const configMap = objectsOf().find((object) => object.kind === "ConfigMap" && object.metadata?.namespace === "alasio");
  assert.ok(configMap?.metadata?.name);
  await assert.rejects(run(applyInstallation(naming(`ConfigMap/alasio/${configMap.metadata.name}`), WAIT)), new RegExp(`DaemonSet alasio/alasio-workspace-mount waits for ConfigMap/alasio/${configMap.metadata.name}, which is applied in another phase than its own`, "u"));
  // Refused before anything is applied.
  assert.deepEqual(kube.changes.filter(({ method }) => method === "PATCH"), []);
  await run(applyInstallation(naming("StatefulSet/alasio/alasio-nothing"), WAIT));
  assert.ok(progress.includes("applying DaemonSet alasio/alasio-workspace-mount once StatefulSet alasio/alasio-valkey, StatefulSet alasio/alasio-seaweedfs-filer-store are ready"), progress.join("\n"));
});

test("the object store's parts are applied first, and every other workload only once they are ready, so the store is back before anything that reads it restarts; a part never ready holds every other", async (t) => {
  const { kube, run, progress } = await rig(t);
  const objects = objectsOf();
  const parts = ["statefulsets/alasio-seaweedfs-master", "statefulsets/alasio-seaweedfs-volume", "statefulsets/alasio-seaweedfs-filer-store", "statefulsets/alasio-seaweedfs-filer", "deployments/alasio-seaweedfs"];
  const workloads = (from = 0) =>
    kube.changes.slice(from).filter(({ method, path }) => method === "PATCH" && /\/(deployments|statefulsets|daemonsets|cronjobs)\//u.test(path)).map(({ path }) => `${pluralOf(path)}/${path.split("/").at(-1)}`);
  kube.stuck.add("alasio-seaweedfs-master");
  const error = await run(Effect.flip(applyInstallation(objects, { timeout: "300 millis", poll: "10 millis" })));
  assert.equal(error._tag, "NotReadyInTime");
  assert.match(error.message, /StatefulSet alasio\/alasio-seaweedfs-master: /u);
  assert.deepEqual(workloads().sort(), [...parts].sort());
  kube.stuck.delete("alasio-seaweedfs-master");
  const since = kube.changes.length;
  await run(applyInstallation(objects, WAIT));
  const order = workloads(since);
  assert.deepEqual(order.slice(0, parts.length).sort(), [...parts].sort());
  assert.ok(order.length > parts.length, order.join(", "));
  assert.ok(progress.includes("applying the rest of the workloads once StatefulSet alasio/alasio-seaweedfs-master, StatefulSet alasio/alasio-seaweedfs-volume, StatefulSet alasio/alasio-seaweedfs-filer-store, StatefulSet alasio/alasio-seaweedfs-filer, Deployment alasio/alasio-seaweedfs are ready"), progress.join("\n"));
});

test("the ConfigMaps and Secrets a pod reads are read of its volumes, projected or not, and its containers' environment", () => {
  assert.deepEqual(configReadBy({
    initContainers: [{ name: "wait", env: [{ name: "A", valueFrom: { secretKeyRef: { name: "init-secret", key: "a" } } }] }],
    containers: [{
      name: "main",
      env: [{ name: "B", value: "b" }, { name: "C", valueFrom: { configMapKeyRef: { name: "env-map", key: "c" } } }, { name: "D", valueFrom: { secretKeyRef: { name: "env-secret", key: "d" } } }],
      envFrom: [{ secretRef: { name: "from-secret" } }, { configMapRef: { name: "from-map" } }],
    }],
    volumes: [
      { name: "a", secret: { secretName: "volume-secret" } },
      { name: "b", configMap: { name: "volume-map" } },
      { name: "c", projected: { sources: [{ configMap: { name: "projected-map" } }, { secret: { name: "projected-secret" } }, { secret: { name: "env-secret" } }] } },
      { name: "d", emptyDir: {} },
    ],
  }), {
    configMaps: ["env-map", "from-map", "projected-map", "volume-map"],
    secrets: ["env-secret", "from-secret", "init-secret", "projected-secret", "volume-secret"],
  });
  assert.deepEqual(configReadBy(undefined), { configMaps: [], secrets: [] });
});

test("a workload that rolls with what it reads is given, as it is applied, a checksum of each ConfigMap and Secret its pods read as they are then, a Secret no manifest holds among them; one that does not, none", async (t) => {
  const { kube, run } = await rig(t);
  const statefulSet = (name: string, rolls: boolean) => ({
    apiVersion: "apps/v1",
    kind: "StatefulSet",
    metadata: { name, namespace: "alasio", ...(rolls ? { annotations: { "alasio.dev/rolls-with-config": "true" } } : {}) },
    spec: {
      serviceName: name,
      selector: { matchLabels: { app: name } },
      template: {
        metadata: { labels: { app: name } },
        spec: {
          containers: [{ name: "part", image: "example.com/part:1", env: [{ name: "KEY", valueFrom: { secretKeyRef: { name: "part-key", key: "key" } } }] }],
          volumes: [{ name: "config", projected: { sources: [{ configMap: { name: "part-config" } }, { secret: { name: "part-certificate" } }] } }],
        },
      },
    },
  });
  const configMap = (toml: string) => ({ apiVersion: "v1", kind: "ConfigMap", metadata: { name: "part-config", namespace: "alasio" }, data: { "security.toml": toml } });
  // The Secrets a Job of the stack makes, there as the workloads are applied.
  const secret = (name: string, data: Record<string, string>) => kube.objects.set(`/api/v1/namespaces/alasio/secrets/${name}`, { apiVersion: "v1", kind: "Secret", metadata: { name, namespace: "alasio" }, data });
  secret("part-key", { key: "a2V5" });
  secret("part-certificate", { "tls.crt": "Y2VydA==", "tls.key": "a2V5" });
  const checksum = async (toml = "one") => {
    await run(applyObjects([configMap(toml), statefulSet("rolls", true), statefulSet("stays", false)], WAIT));
    const read = (name: string) => (kube.get(`/apis/apps/v1/namespaces/alasio/statefulsets/${name}`)?.["spec"] as { template?: { metadata?: { annotations?: Record<string, string> } } } | undefined)?.template?.metadata?.annotations;
    assert.equal(read("stays")?.["checksum/config-read"], undefined);
    return read("rolls")?.["checksum/config-read"];
  };
  const first = await checksum();
  assert.match(first ?? "", /^[0-9a-f]{16}$/u);
  // Nothing changed, nothing rolls.
  assert.equal(await checksum(), first);
  // A certificate made anew, a key, the ConfigMap, a Secret gone: each rolls it.
  secret("part-certificate", { "tls.crt": "Y2VydDI=", "tls.key": "a2V5" });
  const certificate = await checksum();
  secret("part-key", { key: "a2V5Mg==" });
  const key = await checksum();
  const toml = await checksum("two");
  kube.objects.delete("/api/v1/namespaces/alasio/secrets/part-key");
  const gone = await checksum("two");
  assert.equal(new Set([first, certificate, key, toml, gone]).size, 5);
});

test("a DaemonSet is ready once every node it schedules to runs its current pod, ready", () => {
  const daemonSet = (status: Record<string, number>) => ({ apiVersion: "apps/v1", kind: "DaemonSet", metadata: { name: "csi-node", generation: 2 }, status });
  assert.deepEqual(readiness(daemonSet({ observedGeneration: 1, desiredNumberScheduled: 3, updatedNumberScheduled: 3, numberReady: 3 })), { _tag: "Waiting", status: "not yet rolled out" });
  assert.deepEqual(readiness(daemonSet({ observedGeneration: 2, desiredNumberScheduled: 3, updatedNumberScheduled: 1, numberReady: 3 })), { _tag: "Waiting", status: "1 of 3 nodes updated" });
  assert.deepEqual(readiness(daemonSet({ observedGeneration: 2, desiredNumberScheduled: 3, updatedNumberScheduled: 3, numberReady: 2 })), { _tag: "Waiting", status: "2 of 3 nodes ready" });
  assert.deepEqual(readiness(daemonSet({ observedGeneration: 2, desiredNumberScheduled: 3, updatedNumberScheduled: 3, numberReady: 3 })), { _tag: "Ready" });
});

test("a sandbox pool's Deployment, whose pods are ready only once bound, is ready once a pod of each replica runs, ready or not; another, once each is available", async (t) => {
  const { kube, run } = await rig(t);
  const deployment = (annotated: boolean) => ({
    apiVersion: "apps/v1",
    kind: "Deployment",
    metadata: { name: "sandboxes-none", namespace: "alasio-sessions", generation: 1, ...(annotated ? { annotations: { [READY_ONCE_BOUND_ANNOTATION]: "true" } } : {}) },
    spec: { replicas: 2, selector: { matchLabels: { "alasio.dev/pool": "sandboxes-none", "alasio.dev/free": "true" } } },
    status: { observedGeneration: 1, replicas: 2, updatedReplicas: 2, availableReplicas: 0 },
  });
  const pod = (name: string, running: boolean, labels: Record<string, string> = { "alasio.dev/pool": "sandboxes-none", "alasio.dev/free": "true" }) => ({
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: "alasio-sessions", labels },
    status: { phase: running ? "Running" : "Pending", conditions: [{ type: "Ready", status: "False" }], containerStatuses: [{ name: "bayma", ready: false, state: running ? { running: {} } : { waiting: { reason: "ContainerCreating" } } }] },
  });
  kube.put("pods", pod("free-0", true));
  kube.put("pods", pod("free-1", false));
  // One bound, out of the Deployment's selector, is none of its.
  kube.put("pods", pod("bound-0", true, { "alasio.dev/pool": "sandboxes-none", "alasio.dev/binding": "0".repeat(40) }));
  const of = (object: KubernetesObject & { readonly status?: object }) => run(readinessOf(object));
  assert.deepEqual(await of(deployment(true)), { _tag: "Waiting", status: "1 of 2 running" });
  kube.put("pods", pod("free-1", true));
  assert.deepEqual(await of(deployment(true)), { _tag: "Ready" });
  assert.deepEqual(await of(deployment(false)), { _tag: "Waiting", status: "0 of 2 available" });
  // Its rollout not done: as a Deployment's.
  assert.deepEqual(await of({ ...deployment(true), status: { observedGeneration: 1, replicas: 3, updatedReplicas: 2 } }), { _tag: "Waiting", status: "1 old pods stopping" });
});

test("the API's refusals and what cannot be reached say which call, and why", async (t) => {
  const { kube, kubeconfig, run } = await rig(t);
  const get = Effect.flatMap(KubeApi, (api) => api.get({ apiVersion: "v1", kind: "Namespace", name: "alasio" }));
  writeFileSync(kubeconfig, kube.kubeconfig.replace("fake-kube-token", "wrong"));
  const refused = await run(Effect.flip(get));
  assert.equal(refused.message, "Kubernetes answered 401 to GET /api/v1/namespaces/alasio: Unauthorized");
  writeFileSync(kubeconfig, kube.kubeconfig);
  await kube.close();
  const unreachable = await run(Effect.flip(get));
  assert.match(unreachable.message, /^Kubernetes could not be reached for GET \/api\/v1\/namespaces\/alasio: connect ECONNREFUSED/u);
  const unusable = await Effect.runPromise(Effect.flip(Effect.provide(get, KubeApi.layer({ path: kubeconfig, context: "elsewhere" }))));
  assert.equal(unusable.message, `the kubeconfig ${kubeconfig} cannot be used: it has no context elsewhere, only fake`);
});

test("a call given up on as its kubeconfig's credential plugin still runs ends no process as its credentials come", async (t) => {
  const { kube, kubeconfig, run } = await rig(t);
  // The token got by a plugin that answers a second on, as an exec or OIDC one may take its time.
  const credential = JSON.stringify({ apiVersion: "client.authentication.k8s.io/v1", kind: "ExecCredential", status: { token: "fake-kube-token" } });
  const config = new KubeConfig();
  config.loadFromString(kube.kubeconfig);
  config.loadFromOptions({
    clusters: config.clusters,
    contexts: config.contexts,
    currentContext: config.currentContext,
    users: [{ name: "fake", exec: { apiVersion: "client.authentication.k8s.io/v1", command: process.execPath, args: ["-e", `setTimeout(() => console.log(${JSON.stringify(credential)}), 1000)`], interactiveMode: "Never" } }],
  });
  writeFileSync(kubeconfig, config.exportConfig());
  kube.put("namespaces", { apiVersion: "v1", kind: "Namespace", metadata: { name: "alasio" } });
  const get = Effect.flatMap(KubeApi, (api) => api.get({ ...kind("Namespace"), name: "alasio" }));
  const asked = Date.now();
  // The plugin runs as the cluster is first reached, within the call given up on.
  assert.equal((await Effect.runPromise(Effect.flip(Effect.timeout(Effect.provide(get, KubeApi.layer({ path: kubeconfig })), "200 millis"))))._tag, "TimeoutError");
  assert.ok(Date.now() - asked < 1_000, `gave up ${Date.now() - asked} ms on`);
  // Its credentials come as the test waits: the call given up on fails nothing as they do.
  await sleep(2_000);
  assert.equal((await run(get))?.metadata?.name, "alasio");
});

test("KEDA and VPA are installed where the cluster has none, refused where it has its own (or for KEDA another provider of external metrics), and the cluster's used where it has one", async (t) => {
  const { kube, run } = await rig(t);
  /** What checking the installation of `install`, with `objects` added, comes to. */
  const check = (install: Record<string, unknown>, objects: readonly KubernetesObject[] = []) => {
    const config = installConfigOf(install, { claude: false, target: "docker" });
    if (Result.isFailure(config)) throw new Error(config.failure);
    return run(Effect.result(checkAutoscalers([...installationObjects(config.success), ...objects], config.success))).then((result) => (Result.isFailure(result) ? result.failure.message : "fits"));
  };
  const without = (key: string) => ({ autoscaling: { [key]: { enabled: false } } });
  const scaledObject = { apiVersion: "keda.sh/v1alpha1", kind: "ScaledObject", metadata: { name: "alasio-grafana", namespace: "alasio" } };
  const verticalPodAutoscaler = { apiVersion: "autoscaling.k8s.io/v1", kind: "VerticalPodAutoscaler", metadata: { name: "alasio-lake", namespace: "alasio" } };
  const crd = (name: string) => kube.put("customresourcedefinitions", { apiVersion: "apiextensions.k8s.io/v1", kind: "CustomResourceDefinition", metadata: { name } });
  assert.equal(await check({}), "fits");
  assert.equal(await check(without("keda"), [scaledObject]), "this cluster has no KEDA, which scales alasio, alasio-codex-login, alasio-lake-loader, alasio-lake-intake, sandboxes-none, sandboxes-full, harness-codex, harness-claude, alasio-grafana: install.autoscaling.keda.enabled true installs alasio's");
  assert.match(await check(without("vpa")), /^this cluster has no VPA, which sizes alasio-keda-operator, .*alasio-lake.*: install\.autoscaling\.vpa\.enabled true installs alasio's$/u);
  // alasio, the relay of Codex's login, the lake's intake and loader, which KEDA wakes, the sandbox service's pools and the harness pools, each at a count of its own: nothing scaled.
  const fixed = { min: 1, max: 1 };
  assert.equal(await check({ ...without("keda"), alasio: { scaling: fixed, codexLogin: { scaling: fixed } }, lake: { intake: { scaling: fixed }, loader: { scaling: fixed } }, sessions: { pools: fixed }, harness: { pools: { scaling: fixed } } }), "fits");

  // alasio's own, installed, are no other's, and not the cluster's once alasio is told to use the cluster's.
  await run(applyInstallation(objectsOf(), WAIT));
  assert.equal(await check({}), "fits");
  assert.match(await check(without("vpa"), [verticalPodAutoscaler]), /^this cluster has no VPA, which sizes .*alasio-lake/u);

  kube.objects.clear();
  crd("scaledobjects.keda.sh");
  assert.equal(await check({}), "this cluster has a KEDA of its own already, and a cluster has one: install.autoscaling.keda.enabled false uses it");
  assert.equal(await check(without("keda"), [scaledObject]), "fits");
  crd("verticalpodautoscalers.autoscaling.k8s.io");
  assert.equal(await check(without("keda")), "this cluster has a VPA of its own already, and a cluster has one: install.autoscaling.vpa.enabled false uses it");
  assert.equal(await check({ autoscaling: { keda: { enabled: false }, vpa: { enabled: false } } }, [verticalPodAutoscaler]), "fits");

  kube.objects.clear();
  kube.put("apiservices", { apiVersion: "apiregistration.k8s.io/v1", kind: "APIService", metadata: { name: "v1beta1.external.metrics.k8s.io" }, spec: { service: { namespace: "monitoring", name: "prometheus-adapter" } } });
  assert.match(await check({}), /^this cluster's external metrics are served by monitoring\/prometheus-adapter already, /u);
});
