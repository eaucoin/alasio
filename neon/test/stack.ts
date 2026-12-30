/**
 * alasio's Neon as alasio installs it: its components killed, the whole stack stopped at
 * once, a safekeeper's volume lost, with nothing committed lost; a day of its history
 * kept, its garbage collected, its dumps restorable, its past readable, its branches
 * made, run and deleted, its compute reached through Neon's proxy alone and woken by
 * it, and its lake loading through main's read replica; on a cluster of three nodes, its
 * tenant split across two pageservers, drained and filled under a running compute, which
 * one starting on shards placed before is restarted from; and an upgrade that changes
 * nothing restarting none of it.
 *
 * Part of the end-to-end run (test/e2e/alasio.test.ts), which registers it with
 * neonStack() and has installed alasio before it runs; slow (about fifteen minutes).
 */
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { request as httpRequest } from "node:http";
import { after, before, describe, test } from "node:test";

import type { CoreV1Event, KubernetesObject, V1ConfigMap, V1CronJob, V1Deployment, V1EndpointSlice, V1Job, V1Node, V1Pod, V1PodSpec, V1StatefulSet } from "@kubernetes/client-node";
import { Effect } from "effect";
import pg, { type QueryResultRow } from "pg";

import { cpuMillis } from "../../cli/src/capacity.ts";
import type { ObjectRef } from "../../cli/src/kube/api.ts";
import { dataNodes } from "../../cli/src/kube/object-store-scale.ts";
import { selectorOf } from "../../cli/src/kube/rollout.ts";
import { componentName, NAMESPACE, neonName, RELEASE } from "../../cli/src/manifests/common.ts";
import { HARNESS_POOLS } from "../../cli/src/manifests/harness-pools.ts";
import { pageserverName, REPLICA_NAME } from "../../cli/src/manifests/neon.ts";
import { MASTER_ELECTION_TIMEOUT_S } from "../../cli/src/manifests/object-store.ts";
import { GATEWAY, GATEWAY_COMPONENT } from "../../cli/src/manifests/sandbox-gateway.ts";
import { FREE_LABEL, POOL_LABEL } from "../../src/binder/names.ts";
import { FREED_ROOM_REASON, WAITS_FOR_ROOM_REASON } from "../../src/gateway/names.ts";
import { takes } from "../../src/gateway/room.ts";
import { NeonRolloutStore } from "../../src/codex/rollouts/store.ts";
import { NeonSessionStore } from "../../src/harness/claude/session-store.ts";
import { AGENTS, alasioOk, type Forward, inContainer, kube, lakeQuery, nodeAgents, paths, reachability, ref, runCronJob } from "../../test/e2e/harness.ts";
import { makeS3Bucket, presignedUrl } from "../../src/node-agent/s3.ts";
import { makeStoreUrls, SIGNED_BEFORE_MS } from "../../src/node-agent/store-urls.ts";
import { sessionStoreConformance } from "../../test/support/session-store-conformance.ts";
import { type Branch, type BranchView, COMPUTE_PORT, computeId, MAIN, type ReadyBranch, replicaId, tokenSha256 } from "../control/branches.ts";
import { SERVING_LABEL, SUSPEND_AFTER } from "../control/endpoints.ts";
import { EXPIRY_TEST_AGES_VARIABLE, HORIZONS_KEY, lsnOf, segmentOf } from "../control/expiry.ts";
import { computeCtlToken, signToken } from "../control/jwt.ts";
import { COMPUTE_LOCKS } from "../control/record.ts";
import { scramVerifier } from "../control/scram.ts";
import type { StackSecrets } from "../control/secrets.ts";
import { GATHER_MS } from "../lake/src/loader.ts";

/** The stack's pods, by their labels. */
const STACK = selectorOf({ "app.kubernetes.io/instance": RELEASE, "alasio.dev/stack": "neon" });

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

// Set by the suite's first hook.
let forward: Forward | undefined;
let databaseUrl: string;
let pool: pg.Pool;

/** A query on a connection of its own, retried while the stack comes back. */
async function query<Row extends QueryResultRow = Record<string, unknown>>(
  sql: string,
  params?: unknown[],
  { attempts = 60 }: { readonly attempts?: number } = {},
): Promise<Row[]> {
  for (let attempt = 1; ; attempt++) {
    const client = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 10_000, query_timeout: 300_000 });
    client.on("error", () => {});
    let connected = false;
    try {
      await client.connect();
      connected = true;
      return (await client.query<Row>(sql, params)).rows;
    } catch (error) {
      // Connecting is retried; a query that reached the database is not.
      if (connected || attempt >= attempts) throw error;
      await sleep(2000);
    } finally {
      await client.end().catch(() => {});
    }
  }
}

/** The object store's gateways' pods that run now. */
async function gateways(): Promise<string[]> {
  const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "seaweedfs" }) });
  return pods.filter((pod) => pod.status?.phase === "Running" && !pod.metadata?.deletionTimestamp).map((pod) => pod.metadata?.name ?? "");
}

/**
 * The tests' own S3 identity, admin of every bucket, which no part of alasio is: each of
 * the stack's identities reaches its own buckets alone, and the tests make buckets of their
 * own. It is added as an operator would add one, through weed shell, signing its calls with
 * the filers' signing key, which their IAM service takes calls signed with alone, to the
 * filer's identities, which the gateways take beside those of their file, and removed after.
 */
const E2E_S3 = { user: "e2e", accessKey: `e2e${randomUUID().replaceAll("-", "").slice(0, 16)}`, secretKey: randomUUID() };

/** A shell's prelude that makes its aws commands the tests' own identity's. */
const AS_E2E = `export AWS_ACCESS_KEY_ID=${E2E_S3.accessKey} AWS_SECRET_ACCESS_KEY=${E2E_S3.secretKey}`;

/**
 * What weed shell answers `command`, run in a gateway's buckets container, as alasio makes its
 * buckets there, with the filers' signing key, as an operator who administers the store has it.
 */
async function weedShell(command: string): Promise<string> {
  const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
  const key = await kube.secret(NAMESPACE, componentName("seaweedfs-filer-security"), "filer-signing-key");
  const shell = `printf '%s\\n' "$1" | weed shell -master=${componentName("seaweedfs-master")}:9333 -filer=${componentName("seaweedfs-filer")}:8888`;
  return kube.execOk(NAMESPACE, gateway, ["env", `WEED_JWT_FILER_SIGNING_KEY=${key}`, "/bin/sh", "-c", shell, "sh", command], { container: "buckets" });
}

/** Adds the tests' own S3 identity, and waits until every gateway takes it. */
async function addE2eIdentity(): Promise<void> {
  await weedShell(`s3.configure -user=${E2E_S3.user} -actions=Admin -access_key=${E2E_S3.accessKey} -secret_key=${E2E_S3.secretKey} -apply`);
  for (const gateway of await gateways()) {
    const deadline = Date.now() + 120_000;
    while (!(await kube.execOk(NAMESPACE, gateway, ["/bin/sh", "-c", `${AS_E2E}; aws s3api --endpoint-url http://127.0.0.1:8333 list-buckets >/dev/null 2>&1 && echo taken || echo not`], { container: "lifecycle" })).includes("taken")) {
      assert.ok(Date.now() < deadline, `the gateway ${gateway} did not take the tests' own S3 identity`);
      await sleep(2000);
    }
  }
}

/** Waits until every workload of the stack is rolled out and ready, and the database answers. */
async function up() {
  const workloads = [...await kube.list<V1Deployment>("Deployment", { namespace: NAMESPACE, labelSelector: STACK }), ...await kube.list<V1StatefulSet>("StatefulSet", { namespace: NAMESPACE, labelSelector: STACK })];
  await kube.awaitReady(workloads.map((workload) => ref(workload.kind === "Deployment" ? "Deployment" : "StatefulSet", workload.metadata?.name ?? "", NAMESPACE)), "10 minutes");
  await query("select 1");
}

/** The stack's pods that run now. */
const runningPods = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: STACK, fieldSelector: "status.phase=Running" });

/** The name of a pod of the component. */
async function podOf(component: string): Promise<string> {
  const [pod] = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": component }) });
  assert.ok(pod?.metadata?.name, `${component} has no pod`);
  return pod.metadata.name;
}

/** Waits until none of `pods` is there any longer: each gone, or made anew under its name, as a StatefulSet's are. */
async function awaitReplaced(pods: readonly V1Pod[], timeoutMs = 120_000) {
  const deadline = Date.now() + timeoutMs;
  for (const pod of pods) {
    const name = pod.metadata?.name ?? "";
    while ((await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)))?.metadata?.uid === pod.metadata?.uid) {
      assert.ok(Date.now() < deadline, `${name} was not deleted`);
      await sleep(1000);
    }
  }
}

/** The pod of `name` made anew, once it runs ready. */
async function awaitPodReady(name: string, timeoutMs = 300_000) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const pod = await kube.get<V1Pod>(ref("Pod", name, NAMESPACE));
    if (pod?.status?.conditions?.some(({ type, status }) => type === "Ready" && status === "True")) return;
    assert.ok(Date.now() < deadline, `${name} is not ready: ${pod ? pod.status?.phase : "it was not made again"}`);
    await sleep(2000);
  }
}

/**
 * A second server of the StatefulSet `name`, on its pod 0's volume, as a pod deleted
 * outright is made anew while its server still runs: a pod of its template, its container
 * `server` alone and unprobed, as nothing waits for it to be ready, placed by nothing but its
 * volume, as the spread of the StatefulSet's pods would keep it from the first's node. Its
 * name, once its container runs.
 */
async function secondServer(name: string, server: string): Promise<string> {
  const template = (await kube.get<V1StatefulSet>(ref("StatefulSet", name, NAMESPACE)))?.spec?.template.spec;
  const container = template?.containers.find((each) => each.name === server);
  assert.ok(template && container, `${name} has no ${server}`);
  const { readinessProbe: _readiness, livenessProbe: _liveness, startupProbe: _startup, ...unprobed } = container;
  const { affinity: _affinity, topologySpreadConstraints: _spread, ...placed } = template;
  const second = `${name}-second`;
  const pod: V1Pod = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name: second, namespace: NAMESPACE },
    spec: { ...placed, containers: [unprobed], volumes: [...(template.volumes ?? []), { name: "data", persistentVolumeClaim: { claimName: `data-${name}-0` } }] },
  };
  await kube.apply(pod);
  try {
    for (const deadline = Date.now() + 300_000; !(await kube.get<V1Pod>(ref("Pod", second, NAMESPACE)))?.status?.containerStatuses?.[0]?.state?.running; await sleep(2000)) {
      assert.ok(Date.now() < deadline, `${second} does not run: ${await eventsOf(second, 5)}`);
    }
  } catch (error) {
    await kube.remove(ref("Pod", second, NAMESPACE)).catch(() => {});
    throw error;
  }
  return second;
}

/** The object store's parts behind its gateways, by component, on each of their ports but their metrics'. */
const STORE_PARTS_PORTS = [["seaweedfs-master", 9333], ["seaweedfs-master", 19333], ["seaweedfs-volume", 8080], ["seaweedfs-volume", 18080], ["seaweedfs-filer", 8888], ["seaweedfs-filer", 18888]] as const;

/**
 * A pod the object store's parts admit as they do the lifecycle pass, on every port of theirs
 * (cli/src/manifests/network-policies.ts), of the pass's own template: idle, with alasio's
 * image, the pass's configuration where it reads it, and a volume server's certificate at
 * /probe/volume. Its name, once it runs.
 */
async function storeProbe(): Promise<string> {
  const template = (await kube.get<V1CronJob>(ref("CronJob", componentName("seaweedfs-lifecycle"), NAMESPACE)))?.spec?.jobTemplate.spec?.template;
  const expiry = template?.spec?.containers.find(({ name }) => name === "neon-expiry");
  assert.ok(template?.spec && expiry, "the lifecycle pass has no expiry");
  const name = componentName("seaweedfs-probe");
  const pod: V1Pod = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: NAMESPACE, labels: template.metadata?.labels ?? {} },
    spec: {
      ...template.spec,
      restartPolicy: "Never",
      containers: [{
        name: "probe",
        image: expiry.image ?? assert.fail("the expiry names no image"),
        imagePullPolicy: expiry.imagePullPolicy ?? "IfNotPresent",
        args: ["sleep", "infinity"],
        securityContext: expiry.securityContext ?? {},
        resources: expiry.resources ?? {},
        volumeMounts: [{ name: "config", mountPath: "/etc/seaweedfs", readOnly: true }, { name: "volume", mountPath: "/probe/volume", readOnly: true }],
      }],
      volumes: [
        ...(template.spec.volumes ?? []),
        { name: "volume", secret: { secretName: componentName("seaweedfs-volume-security"), defaultMode: 0o440, items: ["tls.crt", "tls.key"].map((key) => ({ key, path: key })) } },
      ],
    },
  };
  await kube.apply(pod);
  try {
    for (const deadline = Date.now() + 300_000; !(await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)))?.status?.containerStatuses?.[0]?.state?.running; await sleep(2000)) {
      assert.ok(Date.now() < deadline, `${name} does not run: ${await eventsOf(name, 5)}`);
    }
  } catch (error) {
    await kube.remove(ref("Pod", name, NAMESPACE)).catch(() => {});
    throw error;
  }
  return name;
}

/**
 * Node code that makes a gRPC call to the host:port its first argument names, of a method no
 * server has, and prints "answered" where the server answers it, as it does past its TLS, with
 * a gRPC status, and "refused" where the connection ends first, as a TLS server's refusal does:
 * in plaintext, where its second argument says "plaintext"; over TLS, trusting the store's
 * authority alone, without a certificate where it says "anonymous", and with the certificate
 * of the directory it names otherwise. The server's name is not checked, as SeaweedFS's
 * clients do not check it. "unanswered" after ten seconds.
 */
const GRPC_CALL = String.raw`
const http2 = require("node:http2");
const fs = require("node:fs");
const [target, as] = process.argv.slice(1);
const done = (said) => { console.log(said); process.exit(0); };
const tls = as === "plaintext" ? null : {
  ca: fs.readFileSync("/etc/seaweedfs/tls/ca.crt"),
  ...(as === "anonymous" ? {} : { cert: fs.readFileSync(as + "/tls.crt"), key: fs.readFileSync(as + "/tls.key") }),
  checkServerIdentity: () => undefined,
};
setTimeout(() => done("unanswered"), 10000);
const session = http2.connect((tls ? "https://" : "http://") + target, tls ?? {});
session.on("error", () => done("refused"));
session.on("close", () => done("refused"));
const call = session.request({ ":method": "POST", ":path": "/alasio.Probe/Probe", "content-type": "application/grpc", te: "trailers" });
call.on("response", (headers) => { if (headers["grpc-status"] !== undefined) done("answered"); });
call.on("trailers", (trailers) => done(trailers["grpc-status"] === undefined ? "refused" : "answered"));
call.on("error", () => done("refused"));
call.end(Buffer.alloc(5));
`;

/** Node code that asks its second argument, a URL, by its first, a method, with its third as its bearer token where it is one: the status it is answered. */
const HTTP_CALL = String.raw`
const [method, url, bearer] = process.argv.slice(1);
fetch(url, { method, headers: bearer ? { authorization: "Bearer " + bearer } : {}, ...(method === "PUT" ? { body: "probe" } : {}) })
  .then((response) => console.log(response.status), (error) => console.log("unanswered: " + error.message));
`;

let privateKey: string;
const token = (scope: string) => signToken(privateKey, scope);

/** An HTTP call from inside a pod of the stack, whose image has curl. */
async function inside(pod: string, method: string, url: string, scope: string, body?: unknown) {
  const args = ["curl", "-sS", "-X", method, "-H", `authorization: Bearer ${token(scope)}`];
  if (body !== undefined) args.push("-H", "content-type: application/json", "-d", JSON.stringify(body));
  return await kube.execOk(NAMESPACE, pod, [...args, url]);
}

/** An HTTP call from inside a pod of the stack, as `inside` makes it, with `bearer`: its status, and what it answered. */
async function answeredInside(pod: string, method: string, url: string, bearer: string, body?: unknown): Promise<{ status: number; text: string }> {
  const args = ["curl", "-sS", "-w", "\n%{http_code}", "-X", method, "-H", `authorization: Bearer ${bearer}`];
  if (body !== undefined) args.push("-H", "content-type: application/json", "-d", JSON.stringify(body));
  const said = await kube.execOk(NAMESPACE, pod, [...args, url]);
  const end = said.lastIndexOf("\n");
  return { status: Number(said.slice(end + 1)), text: said.slice(0, end) };
}

/** Runs `command` in neon-control's pod: what it printed. */
const inControl = async (command: readonly string[]) => kube.execOk(NAMESPACE, await kube.runningPod(NAMESPACE, neonName("control")), command);

/** The spec neon-control's replica `pod` serves main's compute now, fetched with main's compute's token, as compute_ctl fetches it. */
async function servedSpec(pod: string): Promise<ServedComputeConfig> {
  const computeToken = await kube.secret(NAMESPACE, neonName("compute"), "NEON_CONTROL_PLANE_TOKEN");
  return JSON.parse(await kube.execOk(NAMESPACE, pod, [
    "node",
    "-e",
    'fetch("http://127.0.0.1:8080/compute/api/v2/computes/alasio/spec", { headers: { authorization: "Bearer " + process.argv[1] } }).then((r) => r.text()).then((t) => process.stdout.write(t))',
    // The token is random, and one starting with "-" would be read as an option of node's.
    "--",
    computeToken,
  ]));
}

/**
 * Asks the API server to merge-patch the object at `path` with `patch`, as neon-control's
 * ServiceAccount, from its pod, as a dry run, which admission sees whole and which changes
 * nothing: its status, and what it answered.
 */
async function patchedAsNeonControl(path: string, patch: unknown): Promise<{ status: number; text: string }> {
  const said = await kube.execOk(NAMESPACE, await kube.runningPod(NAMESPACE, neonName("control")), [
    "sh",
    "-c",
    'cd /var/run/secrets/kubernetes.io/serviceaccount && curl -sS -w "\n%{http_code}" --cacert ca.crt -H "Authorization: Bearer $(cat token)" ' +
    '-H "Content-Type: application/merge-patch+json" -X PATCH --data-binary @- "https://kubernetes.default.svc$0?dryRun=All"',
    path,
  ], { stdin: JSON.stringify(patch) });
  const end = said.lastIndexOf("\n");
  return { status: Number(said.slice(end + 1)), text: said.slice(0, end) };
}

/** The tenant of alasio's timelines; set by the suite's first hook. */
let tenantId: string;

/** Runs `sql` on neon-control's record, in the storage controller's Postgres: what psql printed. */
const onRecord = (sql: string) => kube.execOk(NAMESPACE, `${neonName("controller-db")}-0`, ["psql", "-U", "storage_controller", "-d", "storage_controller", "-Atc", sql], { container: "postgres" });

/** The branches as neon-control recorded them, in the storage controller's Postgres, read there. */
async function recorded(): Promise<Branch[]> {
  const rows = await onRecord("select branch from neon_control.branches");
  return rows.trim().split("\n").filter(Boolean).map((row) => JSON.parse(row) as Branch);
}

/** Main's timeline, as neon-control recorded it once the stack was up, and where it is placed. */
async function record(): Promise<{ tenantId: string; timelineId: string; safekeepers: ReadyBranch["safekeepers"] }> {
  const main = (await recorded()).find((branch): branch is ReadyBranch => branch.name === MAIN && branch.state === "ready");
  assert.ok(main, "neon-control has recorded main");
  return { tenantId, timelineId: main.timelineId, safekeepers: main.safekeepers };
}

/** A shard of the tenant: its id, as its pageserver names it, the tenant's own while it is of one shard, and the pod of the pageserver it is attached to. */
interface Shard {
  readonly id: string;
  readonly node: number;
  readonly pod: string;
}

/** An answer of the storage controller's API to `method` of `path`, asked from its pod with a token of the admin scope. */
async function controller<Body>(method: string, path: string, body?: unknown): Promise<Body> {
  const said = await inside(await podOf("neon-storage-controller"), method, `http://127.0.0.1:1234${path}`, "admin", body);
  return (said ? JSON.parse(said) : null) as Body;
}

/** The tenant's shards, as the storage controller locates them, in shard order: shard zero first, which answers for the tenant's timelines. */
async function shards(): Promise<Shard[]> {
  const located = await controller<{ shards: { shard_id: string; node_id: number }[] }>("GET", `/debug/v1/tenant/${tenantId}/locate`);
  return located.shards.map(({ shard_id, node_id }) => ({ id: shard_id, node: node_id, pod: `${neonName("pageserver")}-${node_id - 1}` }));
}

/** Shard zero of the tenant. */
async function shardZero(): Promise<Shard> {
  const [zero] = await shards();
  assert.ok(zero, "the tenant has no shard");
  return zero;
}

async function pageserverMetric(name: string, pod: string) {
  const metrics = await inside(pod, "GET", "http://127.0.0.1:9898/metrics", "pageserverapi");
  const line = metrics.split("\n").find((l) => l.startsWith(`${name} `));
  return Number(line?.split(" ")[1] ?? NaN);
}

/** Writes rows until stopped, counting only those whose commit returned. */
function writer(table: string) {
  const committed: number[] = [];
  let stopping = false;
  let next = 1;
  const done = (async () => {
    while (!stopping) {
      const client = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 10_000, query_timeout: 60_000 });
      client.on("error", () => {});
      try {
        await client.connect();
        while (!stopping) {
          const id = next++;
          await client.query(`insert into ${table} (id) values ($1)`, [id]);
          committed.push(id);
        }
      } catch {
        await sleep(500);
      } finally {
        await client.end().catch(() => {});
      }
    }
  })();
  return { committed, stop: async () => ((stopping = true), await done) };
}

/** What the sandbox gateway last logged of the room it makes for the platform's pods (src/gateway/room.ts), its scope's lines. */
async function roomSaid(): Promise<string> {
  const gateway = await kube.runningPod(NAMESPACE, GATEWAY);
  const logged = await kube.logs(NAMESPACE, gateway, GATEWAY_COMPONENT).catch((error: unknown) => (error instanceof Error ? error.message : String(error)));
  return logged.split("\n").filter((line) => line.startsWith("[room]")).slice(-20).join("\n") || "the gateway logged nothing of room";
}

/** What the cluster last said of the object `name`, a line an event. */
async function eventsOf(name: string, last: number): Promise<string> {
  const events = await kube.list<CoreV1Event>("Event", { namespace: NAMESPACE, fieldSelector: `involvedObject.name=${name}` });
  return events.slice(-last).map(({ type, reason, message }) => `${type} ${reason}: ${message?.trim()}`).join("\n");
}

/** What each container of `pod` logged, one after the other; why, for one that logged nothing that could be read. */
async function logsOf(pod: V1Pod): Promise<string> {
  const name = pod.metadata?.name ?? "";
  const containers = [...(pod.spec?.initContainers ?? []), ...(pod.spec?.containers ?? [])];
  const logged = await Promise.all(containers.map((container) => kube.logs(NAMESPACE, name, container.name).catch((error: unknown) => (error instanceof Error ? error.message : String(error)))));
  return logged.join("");
}

/**
 * A pod of the stack's own, labelled so the stack's NetworkPolicy admits it and placed
 * where the stack runs, whose nodes hold its images already, run to completion: its logs.
 * One that fails, or does not finish within `timeoutMs`, fails with its logs and its
 * last events.
 */
async function runPod(name: string, spec: V1PodSpec, { timeoutMs = 300_000 }: { readonly timeoutMs?: number } = {}) {
  const compute = await kube.get<V1Deployment>(ref("Deployment", neonName("compute"), NAMESPACE));
  const pod: V1Pod = {
    apiVersion: "v1",
    kind: "Pod",
    metadata: { name, namespace: NAMESPACE, labels: { "app.kubernetes.io/instance": RELEASE, "alasio.dev/stack": "neon", "app.kubernetes.io/component": "neon-test" } },
    spec: {
      restartPolicy: "Never",
      nodeSelector: compute?.spec?.template.spec?.nodeSelector ?? {},
      securityContext: { runAsNonRoot: true, runAsUser: 1000, runAsGroup: 1000, fsGroup: 1000, seccompProfile: { type: "RuntimeDefault" } },
      ...spec,
    },
  };
  await kube.apply(pod);
  try {
    const deadline = Date.now() + timeoutMs;
    let phase = "";
    while (Date.now() < deadline && !["Succeeded", "Failed"].includes(phase)) {
      await sleep(2000);
      phase = (await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)))?.status?.phase ?? "";
    }
    const logs = await logsOf(pod);
    if (phase !== "Succeeded") throw new Error(`pod ${name} ended ${phase || "unstarted"}:\n${logs}\n${await eventsOf(name, 15)}`);
    return logs;
  } finally {
    await kube.remove(ref("Pod", name, NAMESPACE)).catch(() => {});
  }
}

/** The CPU a pod of `spec` requests, in millicores, as the scheduler counts it: its containers', or an init container's where more, and its runtime's overhead. */
function cpuRequested({ containers, initContainers = [], overhead }: V1PodSpec): number {
  const of = (each: readonly { readonly resources?: { readonly requests?: Record<string, string> } }[]) => each.map(({ resources }) => cpuMillis(resources?.requests?.["cpu"] ?? "0"));
  return Math.max(of(containers).reduce((sum, millis) => sum + millis, 0), ...of(initContainers)) + cpuMillis(overhead?.["cpu"] ?? "0");
}

/** The image of the workload's first container. */
const image = (workload: V1Deployment | V1StatefulSet | null) => workload?.spec?.template.spec?.containers[0]?.image ?? "";
const restricted = { allowPrivilegeEscalation: false, capabilities: { drop: ["ALL"] } };

async function untilLoaded(check: () => Promise<boolean>, what: string) {
  const deadline = Date.now() + 300_000;
  let last: unknown;
  while (Date.now() < deadline) {
    last = await check().catch((error: unknown) => error);
    if (last === true) return;
    await sleep(3000);
  }
  assert.fail(`the lake never ${what}: ${last instanceof Error ? last.message : last}`);
}

/**
 * Tells main's lake loader transcripts were written, as alasio does once its stores have
 * committed them (src/neon/lake-wake.ts): a record on main's wake topic, written from
 * alasio's pod as its principal, which KEDA wakes the loader on.
 */
async function wakeLake() {
  const script = [
    'const { Producer } = await import("@platformatic/kafka");',
    'const { readFileSync } = await import("node:fs");',
    "const { ALASIO_LOG_BROKERS, ALASIO_LOG_USERNAME, ALASIO_LOG_PASSWORD_FILE, ALASIO_LAKE_WAKE_TOPIC } = process.env;",
    'const producer = new Producer({ clientId: "e2e", bootstrapBrokers: ALASIO_LOG_BROKERS.split(","), sasl: { mechanism: "SCRAM-SHA-512", username: ALASIO_LOG_USERNAME, password: readFileSync(ALASIO_LOG_PASSWORD_FILE, "utf8").trim() } });',
    'await producer.send({ messages: [{ topic: ALASIO_LAKE_WAKE_TOPIC, value: Buffer.from("{}") }] });',
    "await producer.close();",
  ].join("\n");
  // From alasio's directory in its image, where its packages resolve from.
  await kube.execOk(NAMESPACE, await kube.runningPod(NAMESPACE, RELEASE), ["sh", "-c", 'cd /opt/alasio && node --input-type=module -e "$1"', "node", script], { container: "alasio" });
}

/** main's lake loader. */
const LOADER = ref("Deployment", componentName("lake-loader"), NAMESPACE);

/**
 * Waits until main's lake loader is settled, none of its pods going: asleep, or awake while
 * KEDA holds it active, which it does for its cooldown past what woke it. A loader KEDA has
 * not found active since its ScaledObject was made, as one the stack's tests put back, is
 * put to sleep at KEDA's next poll, and a load under way as it stops finishes first, telling
 * the group of the record that woke it, which then wakes nothing.
 */
async function untilSettled() {
  const scaler = ref("ScaledObject", componentName("lake-loader"), NAMESPACE);
  for (const deadline = Date.now() + 360_000; ; await sleep(1000)) {
    const active = (await kube.get<KubernetesObject & { status?: { conditions?: { type: string; status: string }[] } }>(scaler))?.status?.conditions
      ?.some(({ type, status }) => type === "Active" && status === "True") ?? false;
    const loader = await kube.get<V1Deployment>(LOADER);
    const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(loader?.spec?.selector.matchLabels ?? {}) });
    const replicas = loader?.spec?.replicas ?? 0;
    if (!pods.some(({ metadata }) => metadata?.deletionTimestamp) && (active ? replicas > 0 : replicas === 0 && pods.length === 0)) return;
    assert.ok(Date.now() < deadline, `the lake's loader never settled: ${replicas} replicas, ${pods.length} pods, ${active ? "" : "not "}active`);
  }
}

/** Wakes main's lake loader (wakeLake), once settled, and waits until it is past its gathering of what woke it, into its load. */
async function untilLoading() {
  await untilSettled();
  await wakeLake();
  for (const deadline = Date.now() + 120_000; !(await kube.get<V1Deployment>(LOADER))?.status?.readyReplicas; await sleep(1000)) {
    if (Date.now() > deadline) {
      // What KEDA and the Deployment say of it: why it did not wake.
      const scaler = await kube.get<KubernetesObject & { status?: unknown }>(ref("ScaledObject", componentName("lake-loader"), NAMESPACE));
      const loader = await kube.get<V1Deployment>(LOADER);
      assert.fail(`the lake's loader never woke: its ScaledObject ${JSON.stringify(scaler?.status)}, its Deployment ${JSON.stringify({ replicas: loader?.spec?.replicas, status: loader?.status })}`);
    }
  }
  await sleep(GATHER_MS + 1500);
}

/** What the pageserver answers to which LSN a moment was at. */
interface LsnAtTimestamp {
  readonly kind: string;
  readonly lsn: string;
}

/** What the pageserver answers of a tenant's configuration, as far as this test reads it. */
interface TenantConfigAnswered {
  readonly effective_config: { readonly pitr_interval: string };
}

/** What neon-control serves a compute, as far as this test changes it. */
interface ServedComputeConfig {
  status?: unknown;
  spec: {
    mode: unknown;
    safekeeper_connstrings: string[];
    safekeepers_generation?: number;
    [field: string]: unknown;
  };
  [field: string]: unknown;
}

/** A volume of the object store's, as its master's /vol/status answers it, as far as this test reads it. */
interface Volume {
  readonly Id: number;
  readonly Collection: string;
  readonly CompactRevision: number;
  readonly DeletedByteCount: number;
}

/** What the object store's master answers at /vol/status: its volumes by data center, rack and server. */
interface VolumeStatus {
  readonly Volumes: { readonly DataCenters: Record<string, Record<string, Record<string, Volume[]>>> };
}

/** A branch as neon-control's API answers it. */
type Listed = BranchView;

/**
 * A test that, when it fails, says at once what neon-control, the storage controller and
 * main's compute last logged, as the tests after it may take long to fail in turn.
 */
function explainedTest(name: string, body: () => Promise<void>): void {
  test(name, async () => {
    try {
      await body();
    } catch (error) {
      const logged = async (component: string, container: string) => {
        const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": component }) });
        return Promise.all(pods.map(async ({ metadata }) => {
          const lines = (await kube.logs(NAMESPACE, metadata?.name ?? "", container).catch(String)).trimEnd().split("\n").slice(-60);
          return `--- ${metadata?.name} ${container}:\n${lines.join("\n")}`;
        }));
      };
      const said = await Promise.all([logged("neon-control", "neon-control"), logged("neon-storage-controller", "storage-controller"), logged("neon-compute", "compute")]);
      console.error(`# ${name} failed: ${error instanceof Error ? error.message : String(error)}\n${said.flat().join("\n")}`);
      throw error;
    }
  });
}

/** Registers the suite, which runs once the end-to-end run has installed alasio. */
export function neonStack(): void {
  describe("alasio's Neon, as alasio installs it", () => {
    before(async () => {
      privateKey = await kube.secret(NAMESPACE, neonName("root"), "auth_private_key.pem");
      const secrets: StackSecrets = JSON.parse(await kube.secret(NAMESPACE, neonName("root"), "secrets.json"));
      tenantId = secrets.tenantId;
      // Through Neon's proxy, as every client of the compute connects.
      forward = await kube.forward(NAMESPACE, neonName("proxy"), 5432);
      const url = new URL((await kube.secret(NAMESPACE, `${RELEASE}-database`, "url")).trim());
      url.hostname = "127.0.0.1";
      url.port = String(forward.port);
      databaseUrl = url.toString();
      await up();
      await addE2eIdentity();
      pool = new pg.Pool({ connectionString: databaseUrl, max: 4 });
      pool.on("error", () => {});
    });

    after(async () => {
      await pool?.end().catch(() => {});
      forward?.close();
      await weedShell(`s3.configure -user=${E2E_S3.user} -delete -apply`).catch(() => {});
    });

    let schemas = 0;
    sessionStoreConformance(async () => {
      const store = new NeonSessionStore(pool, { schema: `kube_conformance_${++schemas}` });
      await store.ensureSchema();
      return store;
    });

    // Before the database's tests, which then run on the tenant split.
    describe("its storage, scaled out", { skip: AGENTS < 2 && "one pageserver, where the cluster is of one node" }, () => {
      /** A pageserver as the storage controller describes it. */
      interface Node {
        readonly id: number;
        readonly availability: string;
        readonly scheduling: string;
        readonly listen_pg_addr: string;
      }

      /** Runs `sql` on main's compute as its superuser, from its pod: what psql printed. */
      const onCompute = async (sql: string) =>
        (await kube.execOk(NAMESPACE, await kube.runningPod(NAMESPACE, neonName("compute")), ["psql", "-h", "127.0.0.1", "-p", String(COMPUTE_PORT), "-U", "cloud_admin", "-d", "postgres", "-Atc", sql], { container: "compute" })).trim();

      /** The Services of the pageservers main's compute reads from now, one a shard, in shard order. */
      const computeReads = async () => (await onCompute("show neon.pageserver_connstring")).split(",").map((connstring) => new URL(connstring).hostname.split(".")[0]);

      /** The Services of the pageservers the shards are attached to, in shard order. */
      const attachedTo = async () => (await shards()).map(({ node }) => pageserverName(node - 1));

      /** Main's compute's pod, and how often its containers restarted, which a new layout must not change. */
      const computePod = async () => {
        const pod = await kube.get<V1Pod>(ref("Pod", await kube.runningPod(NAMESPACE, neonName("compute")), NAMESPACE));
        return { uid: pod?.metadata?.uid, restarts: pod?.status?.containerStatuses?.map(({ restartCount }) => restartCount) };
      };

      /** Waits until `check` holds, every two seconds for `timeoutMs`, three minutes unless given, saying `what` did not. */
      async function until(what: string, check: () => Promise<boolean>, timeoutMs = 180_000) {
        const deadline = Date.now() + timeoutMs;
        while (!(await check())) {
          assert.ok(Date.now() < deadline, what);
          await sleep(2000);
        }
      }

      /**
       * Waits until the secondary of each of `moving` on pageserver `node` is warm, having its
       * shard's heatmap and every layer in it: a drain or a fill moves a shard only to a
       * secondary whose lag it knows, and leaves the others where they are.
       */
      async function warmed(moving: readonly Shard[], node: number) {
        await until(`the secondaries on pageserver ${node} did not warm`, async () => {
          await controller("POST", `/v1/tenant/${tenantId}/secondary/download?wait_ms=10000`);
          const statuses = await Promise.all(moving.map(async ({ id }) =>
            JSON.parse(await inside(`${neonName("pageserver")}-${node - 1}`, "GET", `http://127.0.0.1:9898/v1/tenant/${id}/secondary/status`, "pageserverapi")) as {
              heatmap_mtime?: unknown;
              bytes_total?: unknown;
              bytes_downloaded?: unknown;
            }
          ));
          return statuses.every(({ heatmap_mtime, bytes_total, bytes_downloaded }) => Boolean(heatmap_mtime) && typeof bytes_total === "number" && bytes_downloaded === bytes_total);
        }, 300_000);
      }

      /** Brings alasio up with `neon.shards` `shards`, and `controls` replicas of neon-control. */
      async function upWith(shards: number, controls: number) {
        const { configFile } = paths();
        const config = JSON.parse(readFileSync(configFile, "utf8"));
        config.install.neon.shards = shards;
        config.install.neon.control = { ...config.install.neon.control, scaling: { min: controls, max: controls } };
        writeFileSync(configFile, JSON.stringify(config));
        return await alasioOk("up", "--timeout", "20m");
      }

      /** neon-control's replicas, by their pods' names. */
      const controls = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "neon-control" }), fieldSelector: "status.phase=Running" }))
          .filter((pod) => pod.metadata?.deletionTimestamp === undefined)
          .map((pod) => pod.metadata?.name ?? "");

      /** The pageservers' Services in the pageserver connstring of `config`, one a shard, in shard order. */
      const readsOf = (config: ServedComputeConfig) => String(config.spec["pageserver_connstring"]).split(",").map((connstring) => new URL(connstring).hostname.split(".")[0]);

      // As the database's tests after expect it: one replica of neon-control, on the split tenant.
      after(async () => {
        await upWith(2, 1);
      });

      explainedTest("registers each pageserver as its ordinal plus one, at its own Service's name", async () => {
        const nodes = await controller<Node[]>("GET", "/control/v1/node");
        assert.deepEqual(
          nodes.map(({ id, availability, listen_pg_addr }) => ({ id, availability, listen_pg_addr })).sort((a, b) => a.id - b.id),
          [{ id: 1, availability: "Active", listen_pg_addr: pageserverName(0) }, { id: 2, availability: "Active", listen_pg_addr: pageserverName(1) }],
        );
      });

      explainedTest("splits main's tenant as neon.shards is raised, under a client's writes, losing nothing, its compute reading the shards where they are without a restart, and every replica of neon-control serving them", async () => {
        assert.equal((await shards()).length, 1);
        const before = await computePod();
        await query("create table split (id int primary key)");
        const rows = writer("split");
        try {
          await upWith(2, 2);
          // By the replica of neon-control that leads, at its next round.
          await until("the tenant was not split", async () => (await shards()).length === 2);
        } finally {
          await rows.stop();
        }
        assert.deepEqual((await shards()).map(({ id }) => id), [`${tenantId}-0002`, `${tenantId}-0102`]);
        // The split's shards start where the tenant was; neon-control has one moved to the
        // other pageserver, once its secondary there is warm, each keeping a secondary on the other.
        await until("the shards were not placed across both pageservers, each with a secondary on the other", async () => {
          const described = await controller<{ shards: { node_attached: number | null; node_secondary: number[] }[] }>("GET", `/control/v1/tenant/${tenantId}`);
          return new Set(described.shards.map(({ node_attached }) => node_attached)).size === 2 &&
            described.shards.every(({ node_attached, node_secondary }) => node_secondary.length === 1 && node_secondary[0] !== node_attached);
        }, 600_000);
        // neon-control gave the running compute the new layout, and every replica of it, whichever
        // the storage controller notified, serves a compute starting now the same.
        await until("the compute does not read the shards where they are", async () => (await computeReads()).join() === (await attachedTo()).join());
        const replicas = await controls();
        assert.equal(replicas.length, 2);
        for (const pod of replicas) assert.deepEqual(readsOf(await servedSpec(pod)), await attachedTo(), pod);
        // In pages, as the storage controller split it.
        const { shard_params } = await controller<{ shard_params: { stripe_size: number } }>("GET", `/debug/v1/tenant/${tenantId}/locate`);
        assert.equal(await onCompute("select setting from pg_settings where name = 'neon.stripe_size'"), String(shard_params.stripe_size));
        assert.deepEqual(await computePod(), before);
        const present = new Set((await query<{ id: number }>("select id from split")).map(({ id }) => id));
        assert.ok(rows.committed.length > 0);
        assert.deepEqual(rows.committed.filter((id) => !present.has(id)), []);
      });

      explainedTest("refuses fewer shards than the tenant has, as Neon merges none, saying so", async () => {
        await assert.rejects(upWith(1, 2), /neon\.shards is 1, but alasio's Neon has 2 shards already, and Neon merges no shards: set it to 2 or more/u);
        await upWith(2, 2);
      });

      explainedTest("moves a drained pageserver's shards to the other, the compute following them with its session held, and back once filled", async () => {
        const before = await computePod();
        const held = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 60_000 });
        held.on("error", () => {});
        await held.connect();
        try {
          await held.query("create table drained (id int primary key)");
          await held.query("insert into drained select g from generate_series(1, 10000) g");
          // The drained shards' secondaries on the other pageserver warm first.
          await warmed((await shards()).filter(({ node }) => node === 2), 1);
          await controller("PUT", "/control/v1/node/2/drain");
          await until("node 2 was not drained", async () => (await controller<Node>("GET", "/control/v1/node/2")).scheduling === "PauseForRestart");
          assert.deepEqual((await shards()).map(({ node }) => node), [1, 1]);
          await until("the compute does not follow the drained shards", async () => (await computeReads()).join() === [pageserverName(0), pageserverName(0)].join());
          await held.query("insert into drained select g from generate_series(10001, 20000) g");
          assert.deepEqual((await held.query("select count(*)::int as n from drained")).rows, [{ n: 20000 }]);

          await controller("PUT", "/control/v1/node/2/config", { node_id: 2, scheduling: "Active" });
          await warmed(await shards(), 2);
          await controller("PUT", "/control/v1/node/2/fill");
          await until("node 2 was not filled", async () => new Set((await shards()).map(({ node }) => node)).size === 2);
          await until("the compute does not follow the filled shards", async () => (await computeReads()).join() === (await attachedTo()).join());
          assert.deepEqual((await held.query("select count(*)::int as n from drained")).rows, [{ n: 20000 }]);
        } finally {
          await held.end().catch(() => {});
        }
        assert.deepEqual(await computePod(), before);
      });

      explainedTest("fails a lost pageserver's shards over to their secondaries once the storage controller finds it offline, neon-control naming where they are, the compute following them without a restart, losing nothing committed", async () => {
        const set = ref("StatefulSet", neonName("pageserver"), NAMESPACE);
        /** Where neon-control's record has the tenant's shards: their pageservers' Services, in shard order. */
        const recorded = async () => {
          const layout = (await onRecord(`select layout from neon_control.layout where tenant_id = '${tenantId}'`)).trim();
          return (JSON.parse(layout) as { pageservers: string[] }).pageservers.map((address) => address.split(".")[0]);
        };
        const before = await computePod();
        await query("create table failed_over (id int primary key)");
        await query("insert into failed_over select g from generate_series(1, 10000) g");
        assert.equal(new Set((await shards()).map(({ node }) => node)).size, 2);
        // A failover makes a secondary attached, which serves at once once warm.
        await warmed((await shards()).filter(({ node }) => node === 2), 1);
        // Pageserver 2 lost, as its node would be: its pod gone, and none made again.
        await kube.patch(set, { spec: { replicas: 1 } });
        try {
          await until("node 2 did not go offline", async () => (await controller<Node>("GET", "/control/v1/node/2")).availability === "Offline", 300_000);
          await until("node 2's shards were not failed over to their secondaries on node 1", async () => (await shards()).every(({ node }) => node === 1), 300_000);
          await until("neon-control's record does not name pageserver 1 for every shard", async () => (await recorded()).join() === [pageserverName(0), pageserverName(0)].join());
          await until("the compute does not follow the shards failed over", async () => (await computeReads()).join() === [pageserverName(0), pageserverName(0)].join());
          await query("insert into failed_over select g from generate_series(10001, 20000) g");
          assert.deepEqual(await query("select count(*)::int as n from failed_over"), [{ n: 20000 }]);
          assert.deepEqual(await computePod(), before);
        } finally {
          await kube.patch(set, { spec: { replicas: 2 } });
          await until("node 2 did not come back", async () => (await controller<Node>("GET", "/control/v1/node/2")).availability === "Active", 600_000);
          // As the tests after expect them: one shard on each, as neon-control's round spreads them again.
          await until("the shards were not spread again", async () => new Set((await shards()).map(({ node }) => node)).size === 2, 600_000);
        }
      });

      explainedTest("restarts a compute that started on shards placed before, which never comes to run, once the storage controller notifies where they are, and gives a running one its spec live", async () => {
        const COMPUTE = ref("Deployment", neonName("compute"), NAMESPACE);
        // What the storage controller notifies of where the shards are.
        const located = await controller<{ shards: { node_id: number }[]; shard_params: { stripe_size: number } }>("GET", `/debug/v1/tenant/${tenantId}/locate`);
        const notification = { tenant_id: tenantId, stripe_size: located.shard_params.stripe_size, shards: located.shards.map(({ node_id }, shard_number) => ({ node_id, shard_number })) };
        /** Notifies `pod` of neon-control, as the storage controller does, until it answers 200: the statuses it answered. */
        const notified = async (pod: string) => {
          const answered: number[] = [];
          while (answered.at(-1) !== 200) {
            assert.ok(answered.length < 60, `neon-control answered ${answered.join(", ")}`);
            if (answered.length > 0) await sleep(5000);
            answered.push((await answeredInside(pod, "PUT", "http://127.0.0.1:8080/notify-attach", token("admin"), notification)).status);
          }
          return answered;
        };
        const [control] = await controls();
        assert.ok(control);

        // A running compute last given another layout is given its spec anew, live.
        const running = await computePod();
        await onRecord("update neon_control.compute_layouts set layout = '{\"pageservers\": [], \"stripeSize\": null}' where id = 'alasio'");
        assert.deepEqual(await notified(control), [200]);
        assert.deepEqual(await computePod(), running);
        assert.deepEqual(JSON.parse(await onRecord("select layout from neon_control.compute_layouts where id = 'alasio'")).pageservers, (await attachedTo()).map((name) => `${name}.${NAMESPACE}.svc.cluster.local:6400`));

        // One starting on a layout whose shard 1 is where shard 0 is, as one did in CI after
        // the whole stack restarted, never comes to run: compute_ctl stays in init. Notified,
        // or at the next round of the replica that leads, which sets the layout right on its
        // own, neon-control restarts it, as a 412 from a compute in init is answered.
        const RESTARTED_AT = "kubectl.kubernetes.io/restartedAt";
        const restartedAt = async () => (await kube.get<V1Deployment>(COMPUTE))?.spec?.template.metadata?.annotations?.[RESTARTED_AT];
        const recordedLayout = async () => JSON.parse(await onRecord(`select layout from neon_control.layout where tenant_id = '${tenantId}'`)) as { pageservers: string[] };
        const givenLayout = async () => (JSON.parse((await onRecord("select layout from neon_control.compute_layouts where id = 'alasio'")) || "null") as { pageservers: string[] } | null);
        try {
          const computePods = () => kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "neon-compute" }) });
          /** How compute_ctl says the compute is; null while it does not answer, as before it starts. */
          const statusOf = async () => {
            const answered = await answeredInside(control, "GET", `http://${neonName("compute")}.${NAMESPACE}.svc.cluster.local:3080/status`, computeCtlToken(privateKey, computeId(MAIN))).catch(() => null);
            return answered?.status === 200 ? (JSON.parse(answered.text) as { status: string }).status : null;
          };
          let stuck: string | undefined;
          let restartedBefore: string | undefined;
          for (let attempt = 1; stuck === undefined; attempt++) {
            assert.ok(attempt <= 3, "the leader's round set the layout right before the compute fetched its spec, or restarted it before its pod was read, three times");
            restartedBefore = await restartedAt();
            const old = (await computePods()).map(({ metadata }) => metadata?.uid);
            await kube.patch(COMPUTE, { spec: { replicas: 0 } });
            await until("the compute did not stop", async () => !(await computePods()).some(({ metadata }) => old.includes(metadata?.uid)));
            // Main's clients wake it at once: the stale layout is recorded before it may start.
            await onRecord(`update neon_control.layout set layout = jsonb_set(layout, '{pageservers,1}', layout->'pageservers'->0) where tenant_id = '${tenantId}'`);
            await onRecord("delete from neon_control.compute_layouts where id = 'alasio'");
            const stale = (await recordedLayout()).pageservers;
            await kube.patch(COMPUTE, { spec: { replicas: 1 } });
            // It fetches its spec with the stale layout, unless the leader's round set the record right first.
            await until("the compute did not fetch its spec", async () => (await givenLayout()) !== null || (await recordedLayout()).pageservers.join() !== stale.join());
            if ((await givenLayout())?.pageservers.join() !== stale.join()) continue;
            // The pod that fetched it, of the template before any restart: the leader's round may
            // have set the record right and restarted the compute already, its pod a new one,
            // which fetches its spec anew. Then none is, and it starts again.
            stuck = (await computePods()).find(({ metadata }) => metadata?.deletionTimestamp === undefined && metadata?.annotations?.[RESTARTED_AT] === restartedBefore)?.metadata?.uid;
          }
          // Notified, neon-control restarts it, and it starts on the shards where they are.
          await notified(control);
          assert.notEqual(await restartedAt(), restartedBefore, "neon-control did not restart the compute");
          await until("the compute did not come to run", async () => (await statusOf()) === "running", 300_000);
          // compute_ctl says so before its pod's readiness probe has passed, which computePod waits for.
          await kube.awaitReady([COMPUTE], "5 minutes");
          assert.notEqual((await computePod()).uid, stuck);
          assert.deepEqual(await computeReads(), await attachedTo());
          await query("select 1");
        } finally {
          // The layout recorded as it is, for the tests after, whatever failed.
          await notified(control);
        }
      });
    });

    describe("the database", () => {
      test("bootstraps its tenant and a timeline on three safekeepers", async () => {
        const { safekeepers } = await record();
        assert.deepEqual([...safekeepers.ids].sort(), [1, 2, 3]);
      });

      test("checkpoints hourly, as its spec says", async () => {
        assert.deepEqual(await query("select current_setting('checkpoint_timeout') as timeout, current_setting('max_wal_size') as wal"), [{ timeout: "1h", wal: "2GB" }]);
      });

      test("logs what a write changed of a page, never the whole page, as no page of a compute's is torn, so what the bucket keeps of its WAL is about what was written", async () => {
        assert.deepEqual(await query("select current_setting('full_page_writes') as pages"), [{ pages: "off" }]);
        await query("create table pages (id int primary key, said text)");
        await query("insert into pages select id, repeat('x', 200) from generate_series(1, 5000) as id");
        // As the compute's own user, as alasio's may not.
        await kube.execOk(NAMESPACE, await kube.runningPod(NAMESPACE, neonName("compute")), ["psql", "-h", "127.0.0.1", "-p", String(COMPUTE_PORT), "-U", "cloud_admin", "-d", "postgres", "-Atc", "checkpoint"], { container: "compute" });
        // The first change to each of a hundred pages after a checkpoint, which would log each whole; a page or two are, whatever the setting.
        const [explained] = await query<{ "QUERY PLAN": readonly { readonly Plan: { readonly "WAL FPI"?: number; readonly "WAL Bytes"?: number } }[] }>("explain (analyze, wal, format json) update pages set said = repeat('y', 200) where id % 50 = 0");
        const wal = explained?.["QUERY PLAN"][0]?.Plan ?? {};
        assert.ok((wal["WAL FPI"] ?? 0) < 20, JSON.stringify(wal));
        assert.ok((wal["WAL Bytes"] ?? 0) > 0 && (wal["WAL Bytes"] ?? 0) < 200_000, JSON.stringify(wal));
        await query("drop table pages");
      });

      test("gives a compute that runs through an upgrade the new release's settings live, its sessions kept", async () => {
        const pod = await kube.runningPod(NAMESPACE, neonName("compute"));
        const said = async (sql: string) => (await kube.execOk(NAMESPACE, pod, ["psql", "-h", "127.0.0.1", "-p", String(COMPUTE_PORT), "-U", "cloud_admin", "-d", "postgres", "-Atc", sql], { container: "compute" })).trim();
        const started = await said("select pg_postmaster_start_time()");
        // As an earlier release left it: on that release's settings, none recorded of it.
        const conf = await said("show config_file");
        await kube.execOk(NAMESPACE, pod, ["sed", "-i", "s/^full_page_writes *=.*/full_page_writes = on/", conf], { container: "compute" });
        await said("select pg_reload_conf()");
        for (const deadline = Date.now() + 10_000; await said("show full_page_writes") !== "on"; await sleep(500)) assert.ok(Date.now() < deadline, "the compute did not take the earlier settings");
        await onRecord(`update neon_control.compute_layouts set layout = layout - 'settings' where id = '${computeId(MAIN)}'`);
        for (const deadline = Date.now() + 120_000; await said("show full_page_writes") !== "off"; await sleep(2000)) assert.ok(Date.now() < deadline, "the compute was not given its settings anew");
        assert.equal(await said("select pg_postmaster_start_time()"), started, "it was restarted");
      });

      test("keeps a day of history, as its tenant is configured", async () => {
        const zero = await shardZero();
        const config: TenantConfigAnswered = JSON.parse(await inside(zero.pod, "GET", `http://127.0.0.1:9898/v1/tenant/${zero.id}/config`, "pageserverapi"));
        assert.equal(config.effective_config.pitr_interval, "1day");
      });

      test("lets neon-control change no more of a compute's Deployment than the annotation that restarts it", async () => {
        const path = `/apis/apps/v1/namespaces/${NAMESPACE}/deployments/${neonName("compute")}`;
        const annotated = (annotations: Record<string, string>) => ({ spec: { template: { metadata: { annotations } } } });
        assert.equal((await patchedAsNeonControl(path, annotated({ "kubectl.kubernetes.io/restartedAt": new Date().toISOString() }))).status, 200);
        try {
          const refused = [
            annotated({ "e2e.alasio.dev/other": "x" }),
            { spec: { template: { metadata: { generateName: "other-" } } } },
            { spec: { template: { spec: { containers: [{ name: "compute", image: "registry.k8s.io/pause:3.10.1" }] } } } },
            { spec: { minReadySeconds: 5 } },
            { metadata: { labels: { "e2e.alasio.dev/other": "x" } } },
          ];
          for (const patch of refused) {
            const { status, text } = await patchedAsNeonControl(path, patch);
            assert.ok(status === 422 && text.includes("ValidatingAdmissionPolicy 'alasio-compute-restarts'"), `${JSON.stringify(patch)}: ${status} ${text}`);
          }
        } finally {
          // The restart it let through rolled the compute: done, its old pod gone, before the tests after it count the stack's pods.
          await kube.awaitReady([ref("Deployment", neonName("compute"), NAMESPACE)], "5 minutes");
        }
      });

      test("lets neon-control change no more of a pod than a compute's serving label, which takes it off its Service as a sleep stops it", async () => {
        const pathOf = (pod: string) => `/api/v1/namespaces/${NAMESPACE}/pods/${pod}`;
        const compute = pathOf(await kube.runningPod(NAMESPACE, neonName("compute")));
        const labelled = (labels: Record<string, string | null>) => ({ metadata: { labels } });
        for (const serving of [null, "true"]) assert.equal((await patchedAsNeonControl(compute, labelled({ [SERVING_LABEL]: serving }))).status, 200, String(serving));
        const refused: [string, unknown][] = [
          [compute, labelled({ [SERVING_LABEL]: "false" })],
          [compute, labelled({ "e2e.alasio.dev/other": "x" })],
          [compute, { metadata: { annotations: { "e2e.alasio.dev/other": "x" } } }],
          [compute, { spec: { activeDeadlineSeconds: 60 } }],
          [pathOf(await kube.runningPod(NAMESPACE, neonName("proxy"))), labelled({ [SERVING_LABEL]: "true" })],
        ];
        for (const [path, patch] of refused) {
          const { status, text } = await patchedAsNeonControl(path, patch);
          assert.ok(status === 422 && text.includes("ValidatingAdmissionPolicy 'alasio-compute-serving'"), `${path} ${JSON.stringify(patch)}: ${status} ${text}`);
        }
      });

      test("an upgrade that changes nothing restarts nothing of the stack", async () => {
        // Its workloads' pods, by name and uid: not a Job's, which a CronJob starts at its minute
        // whatever an upgrade does, nor the lake loader's, which wakes and sleeps as alasio
        // writes, nor one stopping already, as a rollout or a scale-down before left it (its
        // Deployment is ready once it is deleted, though it runs out its grace), which goes
        // whatever an upgrade does.
        const pods = async () =>
          (await runningPods())
            .filter(({ metadata }) =>
              metadata?.deletionTimestamp === undefined
              && !metadata?.ownerReferences?.some(({ kind }) => kind === "Job")
              && metadata?.labels?.["app.kubernetes.io/component"] !== "lake-loader"
            )
            .map((pod) => `${pod.metadata?.name} ${pod.metadata?.uid}`).sort();
        const before = await pods();
        await alasioOk("upgrade", "--timeout", "10m");
        assert.deepEqual(await pods(), before);
      });

      explainedTest("keeps every row through the whole stack stopping at once", async () => {
        await query("create table kept (id int primary key)");
        await query("insert into kept select g from generate_series(1, 50000) g");
        const stopped = await runningPods();
        await Promise.all(stopped.map((pod) => kube.remove(ref("Pod", pod.metadata?.name ?? "", NAMESPACE))));
        await awaitReplaced(stopped);
        await up();
        assert.deepEqual(await query("select count(*)::int as n from kept"), [{ n: 50000 }]);
      });

      for (const component of ["neon-pageserver", "neon-safekeeper", "neon-compute", "neon-storage-controller", "seaweedfs", "seaweedfs-filer", "seaweedfs-volume"]) {
        test(`loses nothing committed when ${component} is killed mid-write`, async () => {
          const table = `crash_${component.replaceAll("-", "_")}`;
          await query(`create table ${table} (id int primary key)`);
          const rows = writer(table);
          await sleep(3000);
          await kube.kill(NAMESPACE, await podOf(component));
          await sleep(15_000);
          await rows.stop();
          await up();
          const present = new Set((await query<{ id: number }>(`select id from ${table}`)).map((row) => row.id));
          assert.ok(rows.committed.length > 0);
          assert.deepEqual(rows.committed.filter((id) => !present.has(id)), []);
        });
      }

      test("a second Postgres started on the storage controller's Postgres's volume, as a pod deleted outright is made anew while its server runs, serves nothing until the first has ended", async () => {
        const second = await secondServer(neonName("controller-db"), "postgres");
        try {
          // Long past what a Postgres that started anyway, recovering the data directory, would take to answer.
          await sleep(30_000);
          // No postmaster runs in it, and none answers.
          assert.doesNotMatch(await kube.execOk(NAMESPACE, second, ["sh", "-c", "cat /proc/[0-9]*/comm"]), /postgres/u);
          assert.doesNotMatch(await kube.execOk(NAMESPACE, second, ["sh", "-c", "pg_isready -h 127.0.0.1 -t 5 2>&1 || true"]), /accepting connections/u);
          assert.match(await kube.logs(NAMESPACE, second, "postgres"), /waiting for the Postgres that holds \/var\/lib\/postgresql\/data\/\.alasio-postgres\.lock to end/u);
          // The first serves on: neon-control's record is read in it.
          assert.equal((await onRecord("select 1")).trim(), "1");
        } finally {
          await kube.remove(ref("Pod", second, NAMESPACE));
        }
      });

      test("a safekeeper that lost its volume is rebuilt from its peers", async () => {
        const name = `${neonName("safekeeper")}-2`;
        const pod = await kube.get<V1Pod>(ref("Pod", name, NAMESPACE));
        assert.ok(pod);
        await kube.remove(ref("PersistentVolumeClaim", `data-${name}`, NAMESPACE));
        await kube.remove(ref("Pod", name, NAMESPACE));
        await awaitReplaced([pod]);
        await query("create table after_loss (id int primary key)");
        await query("insert into after_loss values (1)");
        await awaitPodReady(name);
        const { tenantId, timelineId } = await record();
        const url = `http://127.0.0.1:7676/v1/tenant/${tenantId}/timeline/${timelineId}`;
        const deadline = Date.now() + 180_000;
        let state = "";
        while (Date.now() < deadline) {
          state = await inside(name, "GET", url, "safekeeperdata").catch(() => "");
          if (state.includes("flush_lsn")) break;
          await sleep(5000);
        }
        assert.match(state, /flush_lsn/u);
        await query("insert into after_loss values (2)");
      });

      test("a safekeeper made again comes back on its node, whose room was taken, as the sandbox gateway deletes a pool's free pod there, enough and no more, or waits, saying why, where no pool's pod may run there, and none of the platform's pods preempts", async () => {
        const set = ref("StatefulSet", neonName("safekeeper"), NAMESPACE);
        const name = `${neonName("safekeeper")}-2`;
        const pod = await kube.get<V1Pod>(ref("Pod", name, NAMESPACE));
        const node = pod?.spec?.nodeName;
        assert.ok(pod && node);
        // Whether a pod of Claude's harness pool may run on its node, as the gateway reads it: on one node, it may; with two
        // agents, the run puts Neon on the server and the sessions, their pools' pods with them, on agent-0, so it may not, and
        // there is no free pool pod there to delete: the gateway then frees nothing, and says why the safekeeper waits.
        const pool = ref("Deployment", HARNESS_POOLS.claude, NAMESPACE);
        const target = await kube.get<V1Node>(ref("Node", node));
        assert.ok(target);
        const poolThere = takes(target, { spec: (await kube.get<V1Deployment>(pool))?.spec?.template.spec ?? { containers: [] } });
        assert.equal(poolThere, AGENTS < 2, `a pod of ${HARNESS_POOLS.claude} ${poolThere ? "may" : "may not"} run on ${node}, of ${AGENTS} agents`);
        const since = Date.now();
        // Two of three keep the quorum while it is away.
        await kube.patch(set, { spec: { replicas: 2 } });
        await awaitReplaced([pod]);
        // VPA's updater held until the safekeeper is back: a pod it resized in place would take the room the test leaves.
        const updater = ref("Deployment", componentName("vpa-updater"), NAMESPACE);
        const updating = await kube.get<V1Deployment>(updater);
        const others = (await kube.list<V1Node>("Node")).map(({ metadata }) => metadata?.name ?? "").filter((other) => other !== node);
        const cordoned = (unschedulable: boolean) => Promise.all(others.map((other) => kube.patch(ref("Node", other), { spec: { unschedulable } })));
        // A free pod of Claude's harness pool on its node, the pool one up, its scaler paused there, the other nodes cordoned as it is placed.
        const scaler = ref("ScaledObject", HARNESS_POOLS.claude, NAMESPACE);
        const scaled = await kube.get<KubernetesObject>(scaler);
        const replicas = (await kube.get<V1Deployment>(pool))?.spec?.replicas ?? 0;
        const free = selectorOf({ [POOL_LABEL]: HARNESS_POOLS.claude, [FREE_LABEL]: "true" });
        const before = new Set((await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: free })).map(({ metadata }) => metadata?.uid));
        const filler = `${RELEASE}-e2e-filler`;
        try {
          if (updating) {
            const updaters = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(updating.spec?.selector?.matchLabels ?? {}) });
            await kube.patch(updater, { spec: { replicas: 0 } });
            await awaitReplaced(updaters);
          }
          await cordoned(true);
          if (poolThere) {
            if (scaled) await kube.patch(scaler, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": String(replicas + 1) } } });
            else await kube.patch(pool, { spec: { replicas: replicas + 1 } });
            for (const deadline = Date.now() + 180_000; ; await sleep(2000)) {
              const placed = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: free })).some(({ metadata, spec, status }) => !before.has(metadata?.uid) && spec?.nodeName === node && status?.phase === "Running");
              if (placed) break;
              assert.ok(Date.now() < deadline, `no free pod of ${HARNESS_POOLS.claude} ran on ${node}`);
            }
            await cordoned(false);
          }
          // Where no pool's pod may run on its node, the other nodes stay cordoned until the safekeeper has waited, so no
          // component of the floor can move out to free its room either, and the gateway has nothing to free.
          // The rest of its node's room taken but for a millicore less than the safekeeper asks, by a pod held to the node, of
          // the platform's class, which takes no pod's place and whose place none takes, and which nothing frees: the room of
          // what ends there on its own taken too, a Job's pod's or one ending, so the filler runs once they have ended, and
          // what frees room after it is the gateway alone.
          const asks = cpuRequested((await kube.get<V1StatefulSet>(set))?.spec?.template.spec ?? { containers: [] });
          assert.ok(asks > 0, `the safekeeper asks ${asks}m of CPU`);
          const allocatable = await kube.get<V1Node>(ref("Node", node));
          const pods = (await kube.list<V1Pod>("Pod", { fieldSelector: `spec.nodeName=${node},status.phase!=Succeeded,status.phase!=Failed` }))
            .filter(({ metadata }) => !metadata?.deletionTimestamp && !(metadata?.ownerReferences ?? []).some(({ kind }) => kind === "Job"));
          const left = cpuMillis(allocatable?.status?.allocatable?.["cpu"] ?? "0") - pods.reduce((sum, { spec }) => sum + (spec ? cpuRequested(spec) : 0), 0);
          const fill = left - (asks - 1);
          // Where nothing is freed, the filler alone ends the wait, as it is deleted.
          assert.ok(poolThere || fill > 0, `${node} has ${left}m of CPU left, too little to fill`);
          if (fill > 0) {
            const safekeepers = await kube.get<V1StatefulSet>(set);
            const held: V1Pod = {
              apiVersion: "v1",
              kind: "Pod",
              metadata: { name: filler, namespace: NAMESPACE, labels: { "app.kubernetes.io/name": "e2e-filler" } },
              spec: {
                priorityClassName: `${RELEASE}-platform`,
                affinity: { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchFields: [{ key: "metadata.name", operator: "In", values: [node] }] }] } } },
                automountServiceAccountToken: false,
                terminationGracePeriodSeconds: 0,
                securityContext: { runAsNonRoot: true, runAsUser: 1000, runAsGroup: 1000, seccompProfile: { type: "RuntimeDefault" } },
                containers: [{ name: "filler", image: image(safekeepers), command: ["sleep", "infinity"], securityContext: restricted, resources: { requests: { cpu: `${fill}m` } } }],
              },
            };
            await kube.apply(held);
            for (const deadline = Date.now() + 300_000; (await kube.get<V1Pod>(ref("Pod", filler, NAMESPACE)))?.status?.phase !== "Running"; await sleep(2000)) {
              assert.ok(Date.now() < deadline, `the filler did not run on ${node}: ${await eventsOf(filler, 5)}`);
            }
          }
          await kube.patch(set, { spec: { replicas: 3 } });
          /** What the gateway told the safekeeper's pod `uid` of `reason`, if it did. */
          const toldOf = async (reason: string, uid: string | undefined) =>
            (await kube.list<CoreV1Event>("Event", { namespace: NAMESPACE, fieldSelector: `reason=${reason}` })).find(({ involvedObject }) => involvedObject.uid === uid);
          if (!poolThere) {
            // It waits, unscheduled, as the gateway tells it why: no free pool pod, no frozen session, no component that can move.
            let waiting: V1Pod | null = null;
            let told: CoreV1Event | undefined;
            for (const deadline = Date.now() + 120_000; !told; await sleep(2000)) {
              assert.ok(Date.now() < deadline, `the gateway told ${name} of no wait: ${await eventsOf(name, 10)}\n${await roomSaid()}`);
              waiting = await kube.get<V1Pod>(ref("Pod", name, NAMESPACE));
              told = await toldOf(WAITS_FOR_ROOM_REASON, waiting?.metadata?.uid);
            }
            assert.match(told.message ?? "", new RegExp(`waits for room on ${node}, lacking [^:]+: no free pool pod, no frozen session, no component that can move$`, "u"));
            assert.equal((await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)))?.spec?.nodeName, undefined, `${name} was scheduled as it waited`);
            // The filler gone, and the other nodes uncordoned, it comes back on its node by the scheduler alone, the gateway having freed nothing.
            await kube.remove(ref("Pod", filler, NAMESPACE));
            await cordoned(false);
            await awaitPodReady(name, 180_000);
            const back = await kube.get<V1Pod>(ref("Pod", name, NAMESPACE));
            assert.equal(back?.metadata?.uid, waiting?.metadata?.uid);
            assert.equal(back?.spec?.nodeName, node);
            const freed = await toldOf(FREED_ROOM_REASON, back?.metadata?.uid);
            assert.equal(freed, undefined, `the gateway freed room for ${name}, which nothing could free: ${freed?.message}`);
          } else {
            await awaitPodReady(name, 180_000);
            const back = await kube.get<V1Pod>(ref("Pod", name, NAMESPACE));
            assert.equal(back?.spec?.nodeName, node);
            // Freed by the gateway, as it told the safekeeper's pod: one free pod of a pool's, which is enough, and nothing of the floor.
            const told = await toldOf(FREED_ROOM_REASON, back?.metadata?.uid);
            assert.ok(told?.message, `the gateway told ${name} of no room it made: ${await eventsOf(name, 10)}\n${await roomSaid()}`);
            assert.equal(told.message.match(/deleted the free pool pod /gu)?.length, 1, told.message);
            assert.doesNotMatch(told.message, /of the floor/u);
          }
          // Nothing preempted while it came back by it, nor by any of the platform's pods, the filler among them, as the scheduler
          // names each preemptor by its uid. The pool's pod made again in the free pod's place, of the turns' class, may take a
          // component's place below it, as a pool's pod made may.
          const platform = new Set((await kube.list<V1Pod>("Pod", { namespace: NAMESPACE })).filter(({ spec }) => spec?.priorityClassName === `${RELEASE}-platform`).map(({ metadata }) => metadata?.uid));
          const preempted = (await kube.list<CoreV1Event>("Event", { fieldSelector: "reason=Preempted" }))
            .filter(({ lastTimestamp, eventTime, firstTimestamp }) => Date.parse(String(lastTimestamp ?? eventTime ?? firstTimestamp ?? "")) >= since - 1000)
            .filter(({ message }) => {
              const by = /Preempted by pod ([0-9a-f-]+)/u.exec(message ?? "")?.[1];
              return by === undefined || platform.has(by);
            });
          assert.deepEqual(preempted.map(({ involvedObject, message }) => `${involvedObject.namespace}/${involvedObject.name}: ${message}`), []);
        } finally {
          await cordoned(false);
          await kube.remove(ref("Pod", filler, NAMESPACE)).catch(() => {});
          if (scaled) await kube.patch(scaler, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": null } } });
          else await kube.patch(pool, { spec: { replicas } });
          await kube.patch(set, { spec: { replicas: 3 } });
          if (updating) await kube.patch(updater, { spec: { replicas: updating.spec?.replicas ?? 1 } });
        }
        await awaitPodReady(name);
      });

      test("garbage the pageserver collects is deleted from the object store, validated by the storage controller", async () => {
        const { timelineId } = await record();
        await query("create table churn (id int primary key, payload text)");
        for (let pass = 0; pass < 3; pass++) {
          await query("truncate churn");
          await query("insert into churn select g, repeat(md5(random()::text), 30) from generate_series(1, 60000) g");
        }
        // Shard zero's, on its pageserver, as each shard is collected alike.
        const zero = await shardZero();
        const before = await pageserverMetric("pageserver_deletion_queue_executed_total", zero.pod);
        const timeline = `http://127.0.0.1:9898/v1/tenant/${zero.id}/timeline/${timelineId}`;
        // The churn is in the shard's open in-memory layer, which the pageserver writes out as
        // an L0 layer only past checkpoint_distance (256 MiB) or checkpoint_timeout (10 min):
        // until then compaction finds nothing of it to compact, and nothing to delete. A
        // shorter timeout, for this test alone, writes it out within seconds.
        /** The tenant's configuration patched with `patch`, by the storage controller. */
        const patched = async (patch: object) => {
          const answered = await answeredInside(await podOf("neon-storage-controller"), "PATCH", "http://127.0.0.1:1234/v1/tenant/config", token("admin"), { tenant_id: tenantId, ...patch });
          assert.equal(answered.status, 200, answered.text);
        };
        await patched({ checkpoint_timeout: "5s" });
        // Compacted until it schedules a deletion, and no more: the deletion queue writes its
        // list out only once ten seconds pass with no deletion more (FRONTEND_DEFAULT_TIMEOUT
        // in pageserver/src/deletion_queue/list_writer.rs at release-9129), which compacting
        // every few seconds never lets happen.
        const submittedBefore = await pageserverMetric("pageserver_deletion_queue_submitted_total", zero.pod);
        let executed = before;
        try {
          const scheduling = Date.now() + 120_000;
          while ((await pageserverMetric("pageserver_deletion_queue_submitted_total", zero.pod)) <= submittedBefore) {
            assert.ok(Date.now() < scheduling, "compaction scheduled no deletion");
            const compacted = await answeredInside(zero.pod, "PUT", `${timeline}/compact?force_l0_compaction=true&force_repartition=true&force_image_layer_creation=true&wait_until_uploaded=true`, token("pageserverapi"));
            assert.equal(compacted.status, 200, compacted.text);
            await sleep(5000);
          }
        } finally {
          await patched({ checkpoint_timeout: null });
        }
        const deadline = Date.now() + 180_000;
        while (Date.now() < deadline && !(executed > before)) {
          await sleep(5000);
          executed = await pageserverMetric("pageserver_deletion_queue_executed_total", zero.pod);
        }
        if (!(executed > before)) {
          // What the pageserver's deletion queue and layers were, to say why.
          const metrics = (await inside(zero.pod, "GET", "http://127.0.0.1:9898/metrics", "pageserverapi")).split("\n").filter((line) => line.startsWith("pageserver_deletion_queue"));
          const layers = JSON.parse(await inside(zero.pod, "GET", `${timeline}/layer`, "pageserverapi")) as { historic_layers?: { kind: string; layer_file_name: string }[] };
          const deltas = (layers.historic_layers ?? []).filter(({ kind }) => kind === "Delta").map(({ layer_file_name }) => layer_file_name);
          const logged = async (pod: string, container: string, pattern: RegExp) =>
            (await kube.logs(NAMESPACE, pod, container).catch(String)).split("\n").filter((line) => pattern.test(line)).slice(-15).join("\n");
          const pageserver = await logged(zero.pod, "pageserver", /deletion|validat|upcall|generation/iu);
          const storageController = await logged(await podOf("neon-storage-controller"), "storage-controller", /validat|upcall/iu);
          assert.fail(`deletions executed: ${before} -> ${executed}; ${metrics.join("; ")}; ${deltas.length} delta layers: ${deltas.slice(0, 10).join(", ")}\n--- ${zero.pod}:\n${pageserver}\n--- storage controller:\n${storageController}`);
        }
        assert.equal(
          await pageserverMetric("pageserver_deletion_queue_validated_total", zero.pod),
          await pageserverMetric("pageserver_deletion_queue_executed_total", zero.pod),
        );
      });

      test("the object store's lifecycle pass reads the filer's log of changes to now, not a count of changes", async () => {
        const name = `lifecycle-${Date.now()}`;
        const template = (await kube.get<V1CronJob>(ref("CronJob", componentName("seaweedfs-lifecycle"), NAMESPACE)))?.spec?.jobTemplate;
        assert.ok(template?.spec);
        // A Job of the CronJob's template, as one it starts on its schedule is.
        const job: V1Job = { apiVersion: "batch/v1", kind: "Job", metadata: { name, namespace: NAMESPACE, labels: template.metadata?.labels ?? {} }, spec: template.spec };
        await kube.apply(job);
        try {
          await kube.awaitReady([ref("Job", name, NAMESPACE)], "10 minutes");
          const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "job-name": name }) });
          const logs = (await Promise.all(pods.map(logsOf))).join("");
          assert.match(logs, /running shards 0-15 \(event budget=0, /u);
          assert.match(logs, /shards 0-15 complete; cursors checkpointed/u);
        } finally {
          await kube.remove(ref("Job", name, NAMESPACE)).catch(() => {});
        }
      });

      /** Runs `script` in the gateway `pod`'s lifecycle container, as the tests' own S3 identity, its `s3api` at `endpoint` (its own, unless another's). */
      const onGateway = (pod: string, script: string) =>
        kube.execOk(NAMESPACE, pod, ["/bin/sh", "-c", `set -e; ${AS_E2E}; s3api() { endpoint=$1; shift; aws s3api --endpoint-url "http://$endpoint" "$@"; }; ${script}`], { container: "lifecycle" });

      /** The masters' pods that run now. */
      const masters = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "seaweedfs-master" }) }))
          .filter(({ status, metadata }) => status?.phase === "Running" && !metadata?.deletionTimestamp).map(({ metadata }) => metadata?.name ?? "");
      /**
       * What `master` answers at `path` of its HTTP port, in its pod; or, unnamed, the leading
       * master: each running master is asked in turn, as one that does not lead hands the request to
       * the one that does, from its own address, which a master takes no such request from.
       */
      const onMaster = async (path: string, master?: string) => {
        const asked = (pod: string) => kube.execOk(NAMESPACE, pod, ["wget", "-q", "-O", "-", `http://127.0.0.1:9333${path}`], { container: "master" });
        if (master !== undefined) return asked(master);
        const errors: string[] = [];
        for (const pod of await masters()) {
          try {
            return await asked(pod);
          } catch (error) {
            errors.push(`${pod}: ${error instanceof Error ? error.message : String(error)}`);
          }
        }
        return assert.fail(`no master answered ${path}: ${errors.join("; ") || "none runs"}`);
      };
      /** The pod of a part's address, as SeaweedFS names a server: its name in its headless Service, and a port. */
      const podOfAddress = (address: string) => address.split(".")[0] ?? "";

      test("each bucket written in parts holds SeaweedFS's rule for its uploads left incomplete, which the gateway, ready, gave it as an admin of the bucket, and workspace storage's none", async () => {
        const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
        /** The IDs of `bucket`'s lifecycle rules; none where it has no configuration of them. */
        const rules = async (bucket: string): Promise<string[]> => {
          const answer = await onGateway(gateway, `s3api 127.0.0.1:8333 get-bucket-lifecycle-configuration --bucket ${bucket} 2>&1 || true`);
          if (answer.includes("NoSuchLifecycleConfiguration")) return [];
          const { Rules }: { Rules: { ID: string }[] } = JSON.parse(answer);
          return Rules.map(({ ID }) => ID);
        };
        for (const bucket of ["neon", "lake", "backups", "snapshots"]) assert.deepEqual(await rules(bucket), ["abort-incomplete-uploads"], bucket);
        assert.deepEqual(await rules("workspaces"), []);
      });

      test("the object store's lifecycle pass expires what of Neon's bucket Neon needs no more: its replaced objects, its delete markers left alone, and its full WAL segments wholly a segment below their timeline's remote consistent LSN, none of those where the storage controller cannot tell it; and Neon reads, writes and restarts on what is left", { timeout: 1_800_000 }, async () => {
        const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
        // SeaweedFS's own rule of the bucket: its uploads left incomplete aborted after a day, alone.
        const rules: { Rules: { ID: string }[] } = JSON.parse(await kube.execOk(
          NAMESPACE,
          gateway,
          ["/bin/sh", "-c", 'AWS_ACCESS_KEY_ID="$ADMIN_KEY_ID" AWS_SECRET_ACCESS_KEY="$ADMIN_SECRET" aws s3api --endpoint-url http://127.0.0.1:8333 get-bucket-lifecycle-configuration --bucket neon'],
          { container: "lifecycle" },
        ));
        assert.deepEqual(rules.Rules.map(({ ID }) => ID), ["abort-incomplete-uploads"]);

        const { timelineId } = await record();
        const timeline = `${tenantId}/${timelineId}`;
        /** Every version of the bucket, as it lists them. */
        const versions = async () => {
          const listed: { Versions?: { Key: string; VersionId: string; IsLatest: boolean }[]; DeleteMarkers?: { Key: string; VersionId: string; IsLatest: boolean }[] } = JSON.parse(
            (await onGateway(gateway, "s3api 127.0.0.1:8333 list-object-versions --bucket neon --output json")) || "{}",
          );
          return { versions: listed.Versions ?? [], markers: listed.DeleteMarkers ?? [] };
        };
        /** The timeline's remote consistent LSN, the least of its shards', of the uploaded index and of the one validated. */
        const horizon = async () => {
          const described = await controller<{ shards: { remote_consistent_lsn: string; remote_consistent_lsn_visible?: string }[] }>("GET", `/control/v1/tenant/${tenantId}/timeline/${timelineId}`);
          const lsns = described.shards.flatMap(({ remote_consistent_lsn, remote_consistent_lsn_visible }) => [remote_consistent_lsn, ...(remote_consistent_lsn_visible ? [remote_consistent_lsn_visible] : [])]).map(lsnOf);
          assert.ok(lsns.length > 0 && lsns.every((lsn) => lsn !== null), JSON.stringify(described));
          return lsns.reduce<bigint>((least, lsn) => (lsn !== null && lsn < least ? lsn : least), lsns[0] ?? 0n);
        };
        /** The timeline's full WAL segments the bucket holds now, by their end, of their current versions. */
        const segments = async () => (await versions()).versions.filter(({ IsLatest }) => IsLatest).flatMap(({ Key }) => {
          const segment = segmentOf(Key);
          return segment?.timeline === timeline ? [{ key: Key, end: segment.end }] : [];
        });
        const SEGMENT = 16n * 1024n * 1024n;

        // WAL of six segments or more, uploaded by the safekeepers whole, and the pageserver's layers of it uploaded too, so its
        // remote consistent LSN is past it: the open layer written out within seconds, for this test alone, as the churn's.
        await query("create table expiry (id int primary key, payload text)");
        await query("insert into expiry select g, repeat(md5(g::text), 30) from generate_series(1, 100000) g");
        const [{ written } = { written: "" }] = await query<{ written: string }>("select pg_current_wal_flush_lsn()::text as written");
        const target = lsnOf(written) ?? assert.fail(`not an LSN: ${written}`);
        const configured = async (checkpoint_timeout: string | null) =>
          assert.equal((await answeredInside(await podOf("neon-storage-controller"), "PATCH", "http://127.0.0.1:1234/v1/tenant/config", token("admin"), { tenant_id: tenantId, checkpoint_timeout })).status, 200);
        await configured("5s");
        try {
          for (const deadline = Date.now() + 300_000; (await horizon()) < target; await sleep(5000)) {
            assert.ok(Date.now() < deadline, `the timeline's remote consistent LSN did not reach ${written}`);
          }
        } finally {
          await configured(null);
        }
        const below = async () => {
          const lsn = await horizon();
          return { lsn, segments: (await segments()).filter(({ end }) => end + SEGMENT <= lsn) };
        };
        for (const deadline = Date.now() + 300_000; (await below()).segments.length < 5; await sleep(5000)) {
          assert.ok(Date.now() < deadline, `the safekeepers uploaded ${(await segments()).length} full segments`);
        }

        /** A pass of the CronJob's, its expiry given `env` beside its own: what the expiry logged. */
        const pass = async (env: Readonly<Record<string, string>>) => {
          const name = `lifecycle-expiry-${Date.now()}`;
          const template = (await kube.get<V1CronJob>(ref("CronJob", componentName("seaweedfs-lifecycle"), NAMESPACE)))?.spec?.jobTemplate;
          assert.ok(template?.spec?.template.spec);
          const containers = template.spec.template.spec.containers.map((container) =>
            container.name === "neon-expiry" ? { ...container, env: [...(container.env ?? []).filter(({ name }) => !(name in env)), ...Object.entries(env).map(([name, value]) => ({ name, value }))] } : container
          );
          const job: V1Job = {
            apiVersion: "batch/v1",
            kind: "Job",
            metadata: { name, namespace: NAMESPACE, labels: template.metadata?.labels ?? {} },
            spec: { ...template.spec, template: { ...template.spec.template, spec: { ...template.spec.template.spec, containers } } },
          };
          await kube.apply(job);
          try {
            await kube.awaitReady([ref("Job", name, NAMESPACE)], "10 minutes");
            const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "job-name": name }) });
            return (await Promise.all(pods.map((pod) => kube.logs(NAMESPACE, pod.metadata?.name ?? "", "neon-expiry")))).join("");
          } finally {
            await kube.remove(ref("Job", name, NAMESPACE)).catch(() => {});
          }
        };
        // Everything old enough to go at once, for this test alone, but where said.
        const atOnce = { [EXPIRY_TEST_AGES_VARIABLE]: JSON.stringify({ pageserverNoncurrentMs: 0, safekeeperNoncurrentMs: 0, walSegmentMs: 0, walHorizonMs: 0 }) };
        // Those wholly a segment below the LSN before any pass: the passes below record an LSN no lower, once what the
        // installation's hourly passes recorded before the WAL above was written is forgotten.
        await onGateway(gateway, `s3api 127.0.0.1:8333 delete-object --bucket neon --key ${HORIZONS_KEY} >/dev/null`);
        const { lsn, segments: before } = await below();
        const keptAll = async () => {
          const kept = new Set((await segments()).map(({ key }) => key));
          assert.deepEqual(before.filter(({ key }) => !kept.has(key)), []);
        };

        // The LSN its timeline had a window ago not recorded yet, as on a first pass: no full segment goes, and it says why.
        const unrecorded = await pass({ [EXPIRY_TEST_AGES_VARIABLE]: JSON.stringify({ pageserverNoncurrentMs: 0, safekeeperNoncurrentMs: 0, walSegmentMs: 0 }) });
        assert.match(unrecorded, / 0 versions of full WAL segments \(0 bytes\), /u);
        assert.ok(unrecorded.includes(`full WAL segments of the timeline ${timeline} old enough to expire`) && unrecorded.includes("as no remote consistent LSN of its has been recorded 48 h ago or longer"), unrecorded);
        await keptAll();

        // Its storage controller not reached: no full segment goes, and it says which timeline's, and why.
        const unreached = await pass({ ...atOnce, STORAGE_CONTROLLER_URL: "http://127.0.0.1:9" });
        assert.match(unreached, / 0 versions of full WAL segments \(0 bytes\), /u);
        assert.ok(unreached.includes(`full WAL segments of the timeline ${timeline} old enough to expire`) && unreached.includes(`as the storage controller could not tell the remote consistent LSN of the timeline ${timeline}: `), unreached);
        await keptAll();

        // An object of the pageserver's part written over, and one deleted, as Neon's are.
        await onGateway(gateway, "echo one > /tmp/one; echo two > /tmp/two; for body in one two; do s3api 127.0.0.1:8333 put-object --bucket neon --key pageserver/e2e-expiry/replaced --body /tmp/$body >/dev/null; done");
        await onGateway(gateway, "s3api 127.0.0.1:8333 put-object --bucket neon --key pageserver/e2e-expiry/deleted --body /tmp/one >/dev/null; s3api 127.0.0.1:8333 delete-object --bucket neon --key pageserver/e2e-expiry/deleted >/dev/null");
        const ours = async () => {
          const { versions: held, markers } = await versions();
          return [...held, ...markers].filter(({ Key }) => Key.startsWith("pageserver/e2e-expiry/")).map(({ Key, IsLatest }) => `${Key.slice("pageserver/e2e-expiry/".length)} ${IsLatest ? "latest" : "noncurrent"}`).sort();
        };
        assert.deepEqual(await ours(), ["deleted latest", "deleted noncurrent", "replaced latest", "replaced noncurrent"]);

        // Reached: the full segments wholly a segment below the least LSN recorded within the window go, every version of
        // each, those below the one read before the passes among them, as do the replaced objects and the delete marker each
        // leaves alone; the current versions stay.
        const expired = await pass(atOnce);
        const deleted = /deleted (\d+) noncurrent versions of the pageserver's \(\d+ bytes\), (\d+) noncurrent versions of the safekeepers' \(\d+ bytes\), (\d+) versions of full WAL segments \(\d+ bytes\), (\d+) noncurrent versions of its own record and (\d+) delete markers left their key's only version/u.exec(expired);
        assert.ok(deleted, expired);
        const [, pageserver = "0", , wal = "0", own = "0", markers = "0"] = deleted;
        // Its own record, written at each pass before, replaced: those versions gone.
        assert.ok(Number(own) >= 1, expired);
        assert.ok(Number(pageserver) >= 2 && Number(wal) >= before.length && Number(markers) >= 1, expired);
        assert.deepEqual(await ours(), ["replaced latest"]);
        const left = await segments();
        assert.deepEqual(left.filter(({ end }) => end + SEGMENT <= lsn), []);
        assert.ok(left.every(({ end }) => end + SEGMENT > lsn), `segments ${left.map(({ key }) => key.split("/").at(-1)).join(", ")} past ${lsn}`);

        // Neon reads, writes, and comes back from its pageservers' and safekeepers' restarts on what is left.
        assert.deepEqual(await query("select count(*)::int as n from expiry"), [{ n: 100000 }]);
        await query("insert into expiry values (100001, 'after')");
        const restarted = (await runningPods()).filter(({ metadata }) => ["neon-pageserver", "neon-safekeeper"].includes(metadata?.labels?.["app.kubernetes.io/component"] ?? ""));
        assert.ok(restarted.length >= 4, restarted.map(({ metadata }) => metadata?.name).join(", "));
        await Promise.all(restarted.map((pod) => kube.remove(ref("Pod", pod.metadata?.name ?? "", NAMESPACE))));
        await awaitReplaced(restarted);
        await up();
        assert.deepEqual(await query("select count(*)::int as n, max(id) as last from expiry"), [{ n: 100001, last: 100001 }]);
        await query("insert into expiry values (100002, 'restarted')");
        assert.deepEqual(await query("select payload from expiry where id = 100002"), [{ payload: "restarted" }]);
        await onGateway(gateway, "s3api 127.0.0.1:8333 delete-object --bucket neon --key pageserver/e2e-expiry/replaced >/dev/null");
      });

      test("the object store, its objects kept twice, serves every one while a volume server holding them is away, and takes new ones", { skip: AGENTS < 2 && "three volume servers, on three nodes" }, async () => {
        const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
        const bucket = `replicated-${Date.now()}`;
        await onGateway(gateway, `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null; for n in $(seq 1 20); do head -c 65536 /dev/urandom > /tmp/$n; s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key $n --body /tmp/$n >/dev/null; done`);
        // Each of the bucket's volumes on two volume servers, as the masters say: they grow a
        // collection by another volume whenever none of its volumes takes a write at once, and
        // two volumes' servers need not be the same two.
        const status: VolumeStatus = JSON.parse(await onMaster("/vol/status"));
        const holders = new Map<number, string[]>();
        for (const [address, volumes] of Object.values(status.Volumes.DataCenters).flatMap((racks) => Object.values(racks)).flatMap((nodes) => Object.entries(nodes))) {
          for (const { Id } of volumes.filter(({ Collection }) => Collection === bucket)) holders.set(Id, [...(holders.get(Id) ?? []), address]);
        }
        const placed = [...holders].map(([id, on]) => `${id} on ${on.join(", ")}`).join("; ");
        assert.ok(holders.size > 0 && [...holders.values()].every((on) => on.length === 2), `the bucket's volumes: ${placed || "none"}`);
        // A volume server holding some of them.
        const away = podOfAddress([...holders.values()][0]?.[0] ?? "");
        const node = (await kube.get<V1Pod>(ref("Pod", away, NAMESPACE)))?.spec?.nodeName ?? assert.fail(`${away} runs on no node`);
        const registered = async () => dataNodes(JSON.parse(await onMaster("/dir/status"))).map(({ Url }) => podOfAddress(Url));
        // Its node takes no pod, and its pod, made anew, is placed nowhere else, beside another volume server.
        await kube.patch(ref("Node", node), { spec: { unschedulable: true } });
        try {
          await kube.kill(NAMESPACE, away);
          for (const deadline = Date.now() + 120_000; (await registered()).includes(away); await sleep(2000)) {
            if (Date.now() > deadline) assert.fail(`the masters still count ${away}`);
          }
          // While it is away: every object read back as written, and a new one taken.
          const read = await onGateway(gateway, `missing=0; for n in $(seq 1 20); do s3api 127.0.0.1:8333 get-object --bucket ${bucket} --key $n /tmp/back >/dev/null 2>&1 && cmp -s /tmp/$n /tmp/back || missing=$((missing + 1)); done; echo "missing $missing"; s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key new --body /tmp/1 >/dev/null && echo taken`);
          assert.match(read, /^missing 0$/mu);
          assert.match(read, /^taken$/mu);
          // And it was away throughout: unready, unplaced, and not among the masters' volume servers.
          const pod = await kube.get<V1Pod>(ref("Pod", away, NAMESPACE));
          assert.deepEqual([pod?.spec?.nodeName, pod?.status?.conditions?.find(({ type }) => type === "Ready")?.status ?? "False"], [undefined, "False"]);
          assert.ok(!(await registered()).includes(away), `the masters count ${away} again`);
        } finally {
          await kube.patch(ref("Node", node), { spec: { unschedulable: null } });
          await onGateway(gateway, `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
          await kube.awaitReady([ref("StatefulSet", componentName("seaweedfs-volume"), NAMESPACE)], "10 minutes");
        }
      });

      /**
       * How long after its leader is killed the store takes an object again, at most, the sum of what its parts wait on:
       * - the masters' election, which the test bounds at twice MASTER_ELECTION_TIMEOUT_S and 2 s: 8 s;
       * - a part's dial of the ended master, which a master that follows names its leader until then, sent before that
       *   master's pod, made anew, answers its address: gRPC's 20 s to connect, its requests meanwhile sent to the master
       *   that named it, which places nothing;
       * - the part's next connection, after the 1 s its master client waits between rounds: 1 s;
       * - the test's write asked again: its 0.5 s pause, then a bucket's creation, a put and a get by the AWS CLI, each
       *   sent again twice on a refusal: up to 10 s.
       * 8 + 20 + 1 + 10 = 39 s, so 40 s. Measured: 19 to 32 s.
       */
      const TAKEN_AGAIN_WITHIN_MS = 40_000;

      test("the object store's three masters elect another leader within seconds of theirs being killed, and the store takes and serves objects through it again by itself within 40 s", { skip: AGENTS < 2 && "three masters, on three nodes" }, async (t) => {
        const running = await masters();
        assert.equal(running.length, 3);
        /** What `master` says of the masters' Raft: whether it leads, and the leader it last heard of, which a master that follows says until it stands for election. */
        const statusOf = async (master: string) => {
          const { IsLeader, Leader } = JSON.parse(await onMaster("/cluster/status", master)) as { IsLeader?: boolean; Leader?: string };
          return { leads: IsLeader === true, leader: podOfAddress(Leader ?? "") };
        };
        // A leader is a pod's instance: the killed one's pod is made anew, under its name, which may be elected.
        const instance = async (pod: string) => (await kube.get<V1Pod>(ref("Pod", pod, NAMESPACE)))?.metadata?.uid ?? "";
        /** The master that leads, as it says of itself and another says of it, and that is not the instance `not`; or null. */
        const elected = async (not: string) => {
          const now = await masters();
          const said = await Promise.all(now.map(async (master) => ({ master, ...(await statusOf(master).catch(() => ({ leads: false, leader: "" }))) })));
          for (const { master, leads } of said) {
            if (leads && said.some((other) => other.master !== master && other.leader === master) && (await instance(master)) !== not) return master;
          }
          return null;
        };
        const leader = (await elected("")) ?? assert.fail("the masters agree on no leader");
        const killed = await instance(leader);
        /** The store's pods but the leader, each as its instance and its containers' restarts, which nothing is to change as the store finds its next leader. */
        const others = async () => {
          const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE }) });
          return pods
            .filter(({ metadata }) => /^seaweedfs(-master|-filer)?$/u.test(metadata?.labels?.["app.kubernetes.io/component"] ?? "") && metadata?.name !== leader)
            .map(({ metadata, status }) => `${metadata?.name} ${metadata?.uid} ${(status?.containerStatuses ?? []).map(({ restartCount }) => restartCount).join(",")}`)
            .toSorted();
        };
        const before = await others();
        await kube.kill(NAMESPACE, leader);
        const killedAt = Date.now();
        // Another elected once the masters that follow have heard nothing from it for their election timeout, twice it
        // at most, not as a master that follows still names the one killed, its pod made anew under its name.
        let next: string | null = null;
        for (; next === null && Date.now() - killedAt < 60_000; await sleep(250)) next = await elected(killed);
        const electedMs = Date.now() - killedAt;
        assert.ok(next !== null, "the masters elected no leader within 60 s of theirs being killed");
        assert.ok(electedMs <= 2 * MASTER_ELECTION_TIMEOUT_S * 1000 + 2000, `the masters elected ${next} ${electedMs} ms after ${leader} was killed`);
        // The store takes objects through it once its parts have heard of it, by themselves, a write refused meanwhile asked
        // again. A part whose master ended asks the others, which name it the leader they last heard of until they elect
        // another; it dials that ended master, its requests meanwhile sent to the master that named it, which places
        // nothing ("Not current leader"); and a dial sent before the ended master's pod, made anew, answers its address
        // waits gRPC's 20 s to connect (SeaweedFS 4.54's wdclient): 19 to 32 s from the kill, as measured.
        const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
        const bucket = `leader-${Date.now()}`;
        /** What the masters, the filers and the gateway logged since the leader was killed, as they found their next one. */
        const loggedSinceKilled = async () => {
          const parts = [...(await masters()).map((pod) => [pod, "master"] as const), ...[0, 1].map((ordinal) => [`${componentName("seaweedfs-filer")}-${ordinal}`, "filer"] as const), [gateway, "s3"] as const];
          const logged = await Promise.all(parts.map(async ([pod, container]) => {
            const lines = (await kube.logs(NAMESPACE, pod, container, { timestamps: true }).catch(String)).split("\n");
            return `--- ${pod} ${container}:\n${lines.filter((line) => Date.parse(line.split(" ")[0] ?? "") >= killedAt - 2000).join("\n")}`;
          }));
          return logged.join("\n");
        };
        try {
          let said = "";
          while (!/^same$/mu.test(said)) {
            if (Date.now() - killedAt > TAKEN_AGAIN_WITHIN_MS) assert.fail(`the store took no object within ${TAKEN_AGAIN_WITHIN_MS / 1000} s of ${leader} being killed, ${next} elected ${electedMs} ms after\n${await loggedSinceKilled()}`);
            said = await onGateway(gateway, `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null 2>&1 || s3api 127.0.0.1:8333 head-bucket --bucket ${bucket}; head -c 65536 /dev/urandom > /tmp/led; s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key led --body /tmp/led >/dev/null; s3api 127.0.0.1:8333 get-object --bucket ${bucket} --key led /tmp/back >/dev/null; cmp -s /tmp/led /tmp/back && echo same`).catch(() => "");
            if (!/^same$/mu.test(said)) await sleep(500);
          }
          const takenMs = Date.now() - killedAt;
          t.diagnostic(`the masters elected ${next} ${electedMs} ms after ${leader} was killed, and the store took an object ${takenMs} ms after`);
          assert.ok(takenMs <= TAKEN_AGAIN_WITHIN_MS, `the store took an object ${takenMs} ms after ${leader} was killed\n${await loggedSinceKilled()}`);
          // By itself: no other part of the store's was made anew or restarted for it.
          assert.deepEqual(await others(), before);
        } finally {
          await onGateway(gateway, `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
          await kube.awaitReady([ref("StatefulSet", componentName("seaweedfs-master"), NAMESPACE)], "10 minutes");
        }
      });

      test("the object store's parts refuse the stack's other pods and the node agents: the lake reaches a gateway's S3 port, and neither reaches its gRPC and metrics ports, nor any master, volume server or filer on any port", async () => {
        const lake = await kube.runningPod(NAMESPACE, componentName("lake-query"));
        const [agent] = (await nodeAgents()).values();
        assert.ok(agent, "no node agent runs");
        const addressOf = async (pod: string) => (await kube.get<V1Pod>(ref("Pod", pod, NAMESPACE)))?.status?.podIP ?? assert.fail(`${pod} has no address`);
        const gateway = await kube.runningPod(NAMESPACE, componentName("seaweedfs"));
        assert.equal(await reachability(inContainer(NAMESPACE, lake, "query"), JSON.stringify(await addressOf(gateway)), 8333), "open");
        for (const [source, run] of [["the lake", inContainer(NAMESPACE, lake, "query")], ["a node agent", inContainer(NAMESPACE, agent, "node-agent")]] as const) {
          for (const [pod, port] of [[gateway, 18333] as const, [gateway, 9327] as const, ...STORE_PARTS_PORTS.map(([part, port]) => [`${componentName(part)}-0`, port] as const)]) {
            assert.equal(await reachability(run, JSON.stringify(await addressOf(pod)), port), "blocked", `${source}: ${pod}:${port}`);
          }
        }
      });

      test("the object store's parts take gRPC from one another alone, over mutual TLS: none answers a plaintext call or one without a certificate, nor one of a part its port does not take, though the network admits each; the filers answer no request over HTTP that their keys did not sign, the lake's token reading the lake's entries alone; and the masters answer where volumes are to their own pods alone", async () => {
        const probe = await storeProbe();
        try {
          const addressOf = async (pod: string) => (await kube.get<V1Pod>(ref("Pod", pod, NAMESPACE)))?.status?.podIP ?? assert.fail(`${pod} has no address`);
          const [master, volume, filer, gateway] = await Promise.all([`${componentName("seaweedfs-master")}-0`, `${componentName("seaweedfs-volume")}-0`, `${componentName("seaweedfs-filer")}-0`, kube.runningPod(NAMESPACE, componentName("seaweedfs"))].map(async (pod) => addressOf(await pod)));
          const called = async (address: string | undefined, port: number, as: string) => (await kube.execOk(NAMESPACE, probe, ["node", "-e", GRPC_CALL, `${address}:${port}`, as])).trim();
          for (const [address, port] of [[master, 19333], [volume, 18080], [filer, 18888], [gateway, 18333]] as const) {
            // The network admits the probe as the lifecycle pass, which every gRPC port takes.
            assert.equal(await reachability(inContainer(NAMESPACE, probe, "probe"), JSON.stringify(address), port), "open", `${address}:${port}`);
            assert.equal(await called(address, port, "plaintext"), "refused", `plaintext to ${port}`);
            assert.equal(await called(address, port, "anonymous"), "refused", `no certificate to ${port}`);
            assert.equal(await called(address, port, "/etc/seaweedfs/tls"), "answered", `the lifecycle pass's to ${port}`);
          }
          // A volume server's certificate, which the masters take, but neither the filers nor the gateways' gRPC port.
          assert.equal(await called(master, 19333, "/probe/volume"), "answered");
          assert.equal(await called(filer, 18888, "/probe/volume"), "refused");
          assert.equal(await called(gateway, 18333, "/probe/volume"), "refused");
          // The filers' HTTP port: nothing unsigned, and the lake's token reads the lake's entries, and nothing else.
          const token = await kube.secret(NAMESPACE, componentName("lake"), "LAKE_STORE_FILER_TOKEN");
          const { allowed_prefixes: [lake] = [] } = JSON.parse(Buffer.from(token.split(".")[1] ?? "", "base64url").toString()) as { allowed_prefixes?: string[] };
          const asked = async (method: string, path: string, bearer = "") => Number((await kube.execOk(NAMESPACE, probe, ["node", "-e", HTTP_CALL, method, `http://${filer}:8888${path}`, bearer])).trim());
          assert.equal(await asked("GET", `${lake}/?limit=1`), 401);
          assert.equal(await asked("PUT", `${lake}/unsigned`), 401);
          assert.equal(await asked("GET", `${lake}/?limit=1`, token), 200);
          assert.equal(await asked("GET", "/buckets/neon/?limit=1", token), 401);
          assert.equal(await asked("PUT", `${lake}/signed`, token), 401);
          // The masters' HTTP port: where volumes are, and their deletion, its own pod's to ask alone; its probes' answered.
          const ofMaster = async (path: string) => Number((await kube.execOk(NAMESPACE, probe, ["node", "-e", HTTP_CALL, "GET", `http://${master}:9333${path}`, ""])).trim());
          assert.deepEqual([await ofMaster("/dir/status"), await ofMaster("/vol/status"), await ofMaster("/cluster/status")], [401, 401, 200]);
        } finally {
          await kube.remove(ref("Pod", probe, NAMESPACE));
        }
      });

      test("an object written through one gateway is read through another at once, every time, its filers on one store", { skip: AGENTS < 2 && "two gateways and two filers, on three nodes" }, async () => {
        const [one, other] = await gateways();
        if (!one || !other) return assert.fail("two gateways run");
        const otherAddress = (await kube.get<V1Pod>(ref("Pod", other, NAMESPACE)))?.status?.podIP;
        const bucket = `read-after-write-${Date.now()}`;
        await onGateway(one, `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null`);
        try {
          const said = await onGateway(one, [
            "missing=0; echo body > /tmp/body",
            "for n in $(seq 1 100); do",
            `  s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key $n --body /tmp/body >/dev/null`,
            `  s3api ${otherAddress}:8333 head-object --bucket ${bucket} --key $n >/dev/null 2>&1 || missing=$((missing + 1))`,
            "done",
            'echo "missing $missing"',
          ].join("\n"));
          assert.match(said, /^missing 0$/mu);
        } finally {
          await onGateway(one, `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
        }
      });

      test("the object store takes a URL the node agent presigns of an object, by Signature Version 4 in its query, for that object's GET alone, of a range and as of its ETag too, from a little before its date until it expires, however its path is written and whatever its name holds: the scope a restore reading by URLs relies on", async () => {
        const one = (await gateways())[0] ?? assert.fail("no gateway runs");
        const bucket = `presigned-${Date.now()}`;
        const store = await kube.forward(NAMESPACE, componentName("seaweedfs"), 8333);
        const signer = { region: "us-east-1", accessKeyId: E2E_S3.accessKey, secretAccessKey: E2E_S3.secretKey };
        await onGateway(one, `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null`);
        try {
          const objects = makeS3Bucket({ endpoint: store.base, bucket, ...signer });
          const body = Buffer.from(randomUUID().repeat(64));
          await Effect.runPromise(objects.putJson("main/fs-abc/layers/d1/pages.img", { body: body.toString("hex") }));
          const etag = (await Effect.runPromise(objects.head("main/fs-abc/layers/d1/pages.img")))?.etag ?? assert.fail("the object is not there");
          await Effect.runPromise(objects.putJson("main/fs-abc/layers/d2/pages.img", { other: true }));
          const url = (key: string, method: "GET" | "HEAD" = "GET", at = new Date(), seconds = 60) => presignedUrl(store.base, bucket, key, method, signer, at, seconds);
          // The scope a URL grants, checked on every release of the store alasio installs, as each runs this.
          const asked = async (to: string, init: RequestInit = {}) => {
            const response = await fetch(to, init);
            return { status: response.status, body: await response.text() };
          };
          const own = url("main/fs-abc/layers/d1/pages.img");
          const whole = await asked(own);
          assert.equal(whole.status, 200);
          assert.deepEqual(JSON.parse(whole.body), { body: body.toString("hex") });
          assert.deepEqual(await asked(own, { headers: { range: "bytes=0-7" } }), { status: 206, body: whole.body.slice(0, 8) });
          assert.equal((await asked(own, { headers: { "if-match": etag, range: "bytes=0-7" } })).status, 206);
          assert.equal((await asked(own, { headers: { "if-match": '"0123"' } })).status, 412);
          // Its signature on another object, another method, the GET's URL for a HEAD: refused; a HEAD's own taken.
          assert.equal((await asked(own.replace("/d1/", "/d2/"))).status, 403);
          assert.equal((await asked(own, { method: "PUT", body: "written over" })).status, 403);
          assert.equal((await asked(own, { method: "HEAD" })).status, 403);
          assert.equal((await asked(url("main/fs-abc/layers/d1/pages.img", "HEAD"), { method: "HEAD" })).status, 200);
          // Past its expiry: refused; within it, taken.
          assert.equal((await asked(url("main/fs-abc/layers/d1/pages.img", "GET", new Date(Date.now() - 61_000), 60))).status, 403);
          assert.equal((await asked(url("main/fs-abc/layers/d1/pages.img", "GET", new Date(Date.now() - 50_000), 60))).status, 200);
          // Signed by a key the store does not hold: refused.
          assert.equal((await asked(presignedUrl(store.base, bucket, "main/fs-abc/layers/d1/pages.img", "GET", { ...signer, secretAccessKey: "another" }, new Date(), 60))).status, 403);
          // As the agent signs one, dated a little before its clock: taken.
          const agentSigned = await Effect.runPromise(makeStoreUrls({ store: { endpoint: store.base, bucket, ...signer } })("main/fs-abc/layers/d1/pages.img", 60));
          assert.equal(new URL(agentSigned).searchParams.get("X-Amz-Expires"), String(60 + SIGNED_BEFORE_MS / 1000));
          assert.equal((await asked(agentSigned)).status, 200);

          // Its path made another object's, as the store might normalize it, sent as written: refused (403, or 400 as a
          // path the store will not take), or d1's own bytes, never d2's.
          const signed = new URL(own);
          const d1Path = signed.pathname;
          const asWritten = (path: string) =>
            new Promise<{ readonly status: number; readonly body: string }>((resolve, reject) => {
              const sent = httpRequest({ host: signed.hostname, port: signed.port, path: `${path}${signed.search}`, method: "GET" }, (response) => {
                const chunks: Buffer[] = [];
                response.on("data", (chunk: Buffer) => chunks.push(chunk)).on("end", () => resolve({ status: response.statusCode ?? 0, body: Buffer.concat(chunks).toString() })).on("error", reject);
              });
              sent.on("error", reject).end();
            });
          const d2Body = (await asked(url("main/fs-abc/layers/d2/pages.img"))).body;
          for (
            const path of [
              d1Path.replace("/d1/", "/d1/../d2/"),
              d1Path.replace("/d1/", "/d1/%2E%2E/d2/"),
              d1Path.replace("/d1/", "/d1%2F..%2Fd2/"),
              d1Path.replace("/layers/d1/", "/layers/d2%2F..%2Fd1/"),
              d1Path.replace("/d1/", "//d1/"),
              d1Path.replace("/d1/", "/d1//"),
              d1Path.replace("/d1/", "/./d1/"),
              d1Path.replace("/d1/", "/d1/./"),
              d1Path.replace("/d1/pages.img", "/d2/../d1/pages.img"),
            ]
          ) {
            const got = await asWritten(path);
            assert.ok([400, 403].includes(got.status) || (got.status === 200 && got.body === whole.body), `${path}: ${got.status} ${got.body.slice(0, 200)}`);
            assert.notEqual(got.body, d2Body, path);
          }
          // Names that would carry another request in them, signed as the agent signs a name: each is of no object here, so
          // none is answered, d2's least of all.
          for (
            const key of [
              "main/fs-abc/layers/d1/../d2/pages.img",
              "main/fs-abc/layers/d1/%2E%2E/d2/pages.img",
              "main/fs-abc/layers/d1%2F..%2Fd2/pages.img",
              "main/fs-abc/layers/d2/pages.img?versionId=null",
              "main/fs-abc/layers/d2/pages.img#d1",
              "main/fs-abc/layers/d2/pages.img\r\nx-amz-copy-source: d1",
              "main/fs-abc/layers/d2/pages.img&X-Amz-Expires=604800",
            ]
          ) {
            const got = await asked(url(key));
            assert.notEqual(got.status, 200, `${JSON.stringify(key)}: ${got.status} ${got.body.slice(0, 200)}`);
            assert.notEqual(got.body, d2Body, key);
          }
        } finally {
          store.close();
          await onGateway(one, `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
        }
      });

      test("the object store compacts a volume once a tenth of it is deleted", async () => {
        const gateway = await kube.runningPod(NAMESPACE, componentName("seaweedfs"));
        const bucket = `vacuum-${Date.now()}`;
        const s3 = (script: string) => kube.execOk(NAMESPACE, gateway, ["/bin/sh", "-c", `set -e; ${AS_E2E}; s3() { aws s3 --endpoint-url http://127.0.0.1:8333 "$@"; }; ${script}`], { container: "lifecycle" });
        const master = (path: string) => onMaster(path);
        const volumes = async () => {
          const status: VolumeStatus = JSON.parse(await master("/vol/status"));
          return Object.values(status.Volumes.DataCenters).flatMap((racks) => Object.values(racks)).flatMap((nodes) => Object.values(nodes)).flat()
            .filter(({ Collection }) => Collection === bucket);
        };
        // A bucket of its own, so a volume of its own: ten equal objects, two of them deleted.
        await s3(`aws s3api --endpoint-url http://127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null; head -c 1048576 /dev/urandom >/tmp/object; for n in 0 1 2 3 4 5 6 7 8 9; do s3 cp --quiet /tmp/object s3://${bucket}/$n; done; rm /tmp/object; s3 rm --quiet s3://${bucket}/0; s3 rm --quiet s3://${bucket}/1`);
        try {
          const deadline = Date.now() + 600_000;
          let last: readonly Volume[] = [];
          while (Date.now() < deadline) {
            last = await volumes();
            if (last.some(({ CompactRevision }) => CompactRevision > 0) && last.every(({ DeletedByteCount }) => DeletedByteCount === 0)) return;
            // Once the deletions have reached the volume, a pass at the master's own
            // threshold; while another runs, the call returns at once.
            if (last.some(({ DeletedByteCount }) => DeletedByteCount > 0)) await master("/vol/vacuum");
            await sleep(5000);
          }
          assert.fail(`the bucket's volumes were not compacted: ${JSON.stringify(last)}`);
        } finally {
          await s3(`s3 rb --force s3://${bucket} >/dev/null`).catch(() => {});
        }
      });

      test("a second volume server started on alasio-seaweedfs-volume-0's volume, as a pod deleted outright is made anew while its server runs, serves nothing until the first has ended", async () => {
        const volumeServer = componentName("seaweedfs-volume");
        const second = await secondServer(volumeServer, "volume");
        const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
        const bucket = `second-volume-server-${Date.now()}`;
        try {
          // Long past what a volume server that started anyway, loading its volumes, would take to answer.
          await sleep(30_000);
          // No server runs in it, and none answers.
          assert.doesNotMatch(await kube.execOk(NAMESPACE, second, ["sh", "-c", "cat /proc/[0-9]*/comm"]), /weed/u);
          assert.match(await kube.execOk(NAMESPACE, second, ["sh", "-c", "wget -q -T 5 -O /dev/null http://127.0.0.1:8080/status && echo answered || echo unanswered"]), /^unanswered$/mu);
          assert.match(await kube.logs(NAMESPACE, second, "volume"), /waiting for the volume server that holds \/data\/\.alasio-volume\.lock to end/u);
          // The first serves on, ready, and the store takes and serves objects.
          await awaitPodReady(`${volumeServer}-0`, 10_000);
          const said = await onGateway(gateway, `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null; head -c 65536 /dev/urandom > /tmp/kept; s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key kept --body /tmp/kept >/dev/null; s3api 127.0.0.1:8333 get-object --bucket ${bucket} --key kept /tmp/back >/dev/null; cmp -s /tmp/kept /tmp/back && echo same`);
          assert.match(said, /^same$/mu);
        } finally {
          await onGateway(gateway, `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
          await kube.remove(ref("Pod", second, NAMESPACE));
        }
      });

      test("the object store keeps every object it acknowledged through its volume server deleted outright mid-write, three times over", { timeout: 1_800_000 }, async () => {
        const gateway = (await gateways())[0] ?? assert.fail("no gateway runs");
        for (let round = 1; round <= 3; round++) {
          const bucket = `deleted-outright-${round}-${Date.now()}`;
          await onGateway(gateway, `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null`);
          try {
            // Four writers of 40 KB objects, as the lake's files are, for 25 s, each object acknowledged said with its content's hash.
            const writing = onGateway(gateway, [
              "for w in 1 2 3 4; do (",
              "  end=$(($(date +%s) + 25)); n=0",
              "  while [ \"$(date +%s)\" -lt \"$end\" ]; do",
              "    n=$((n + 1)); head -c 40000 /dev/urandom > /tmp/written-$w",
              `    if s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key w$w-$n --body /tmp/written-$w >/dev/null 2>&1; then echo "acknowledged w$w-$n $(sha256sum < /tmp/written-$w | cut -d' ' -f1)"; fi`,
              "  done) & done",
              "wait",
            ].join("\n"));
            // Mid-write, the volume server's pod deleted outright, which its StatefulSet makes anew at once, a moment later each round.
            await sleep(2000 + round * 2000);
            await kube.kill(NAMESPACE, await podOf("seaweedfs-volume"));
            const written = await writing;
            await up();
            const acknowledged = new Map(written.split("\n").flatMap((line) => {
              const [said, key, hash] = line.split(" ");
              return said === "acknowledged" && key && hash ? [[key, hash] as const] : [];
            }));
            assert.ok(acknowledged.size > 0, `round ${round}: no object was acknowledged`);
            // Each read back as it was written.
            const read = await onGateway(gateway, `for key in ${[...acknowledged.keys()].join(" ")}; do echo "$key $(aws s3 --endpoint-url http://127.0.0.1:8333 cp --quiet s3://${bucket}/$key - 2>/dev/null | sha256sum | cut -d' ' -f1)"; done`);
            const back = new Map(read.split("\n").map((line) => line.split(" ") as [string, string]));
            const lost = [...acknowledged].filter(([key, hash]) => back.get(key) !== hash).map(([key]) => key);
            assert.deepEqual(lost, [], `round ${round}: of ${acknowledged.size} objects acknowledged, ${lost.length} lost`);
          } finally {
            await onGateway(gateway, `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
          }
        }
      });

      test("backs alasio's database up to the object store, as a dump any Postgres restores", async () => {
        const name = `backup-${Date.now()}`;
        const backup = await kube.get<V1CronJob>(ref("CronJob", neonName("backup"), NAMESPACE));
        const template = backup?.spec?.jobTemplate;
        assert.ok(template?.spec);
        // A Job of the CronJob's template, as one it starts on its schedule is.
        const job: V1Job = { apiVersion: "batch/v1", kind: "Job", metadata: { name, namespace: NAMESPACE, labels: template.metadata?.labels ?? {} }, spec: template.spec };
        await kube.apply(job);
        try {
          await kube.awaitReady([ref("Job", name, NAMESPACE)], "10 minutes");
        } catch (error) {
          const pods = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "job-name": name }) });
          const logs = (await Promise.all(pods.map(logsOf))).join("");
          const gateway = await kube.runningPod(NAMESPACE, componentName("seaweedfs")).catch(() => "");
          const store = (await kube.logs(NAMESPACE, gateway, "s3").catch(() => "")).trimEnd().split("\n").slice(-30).join("\n");
          throw new Error(`${error instanceof Error ? error.message : String(error)}\n${logs}\nthe object store:\n${store}`);
        } finally {
          await kube.remove(ref("Job", name, NAMESPACE)).catch(() => {});
        }
        const upload = template.spec.template.spec?.containers[0]?.env ?? [];
        const s3 = upload.find((variable) => variable.name === "S3_ENDPOINT")?.value;
        const bucket = upload.find((variable) => variable.name === "BUCKET")?.value;
        const listing = await runPod(`restore-${Date.now()}`, {
          initContainers: [{
            name: "fetch",
            image: image(await kube.get<V1StatefulSet>(ref("StatefulSet", neonName("pageserver"), NAMESPACE))),
            // The newest of the database's dumps, which share the bucket with JuiceFS's.
            command: [
              "/bin/sh",
              "-c",
              `latest=$(aws s3 --endpoint-url ${s3} ls s3://${bucket}/ | awk '{print $4}' | grep '^alasio-.*\\.dump$' | sort | tail -1) && aws s3 --endpoint-url ${s3} cp "s3://${bucket}/$latest" /backup/alasio.dump`,
            ],
            env: [{ name: "HOME", value: "/tmp" }, { name: "AWS_DEFAULT_REGION", value: "us-east-1" }],
            // As the backups' own identity, which wrote it.
            envFrom: [{ secretRef: { name: neonName("s3-backups") } }],
            securityContext: restricted,
            volumeMounts: [{ name: "backup", mountPath: "/backup" }, { name: "tmp", mountPath: "/tmp" }],
          }],
          containers: [{
            name: "list",
            image: image(await kube.get<V1Deployment>(ref("Deployment", neonName("compute"), NAMESPACE))),
            command: ["pg_restore", "--list", "/backup/alasio.dump"],
            securityContext: restricted,
            volumeMounts: [{ name: "backup", mountPath: "/backup" }],
          }],
          volumes: [{ name: "backup", emptyDir: {} }, { name: "tmp", emptyDir: {} }],
        });
        assert.match(listing, /TABLE DATA/u);
      });

      test("reads the database as it was at a past moment", async () => {
        await query("create table history (id int primary key)");
        await query("insert into history select g from generate_series(1, 100) g");
        await sleep(2000);
        const moment = new Date().toISOString();
        await sleep(2000);
        await query("insert into history select g from generate_series(101, 200) g");

        const { timelineId } = await record();
        const zero = await shardZero();
        const found: LsnAtTimestamp = JSON.parse(await inside(
          zero.pod,
          "GET",
          `http://127.0.0.1:9898/v1/tenant/${zero.id}/timeline/${timelineId}/get_lsn_by_timestamp?timestamp=${encodeURIComponent(moment)}`,
          "pageserverapi",
        ));
        assert.equal(found.kind, "present");

        // A read-only compute pinned to that moment's LSN, given as a file the spec
        // neon-control serves the compute.
        const config = await servedSpec(await kube.runningPod(NAMESPACE, neonName("control")));
        delete config.status;
        config.spec.mode = { Static: found.lsn };
        config.spec.safekeeper_connstrings = [];
        delete config.spec.safekeepers_generation;
        const name = `static-${Date.now()}`;
        const configMap: V1ConfigMap = { apiVersion: "v1", kind: "ConfigMap", metadata: { name, namespace: NAMESPACE }, data: { "config.json": JSON.stringify(config) } };
        await kube.apply(configMap);
        try {
          const count = await runPod(name, {
            securityContext: { fsGroup: 1000, seccompProfile: { type: "RuntimeDefault" } },
            containers: [{
              name: "compute",
              image: image(await kube.get<V1Deployment>(ref("Deployment", neonName("compute"), NAMESPACE))),
              command: ["/bin/sh", "-c", [
                `/usr/local/bin/compute_ctl --pgdata /var/db/postgres/compute --connstr postgresql://cloud_admin@localhost:${COMPUTE_PORT}/postgres`,
                "--pgbin /usr/local/bin/postgres --compute-id static --config /config/config.json >/tmp/compute.log 2>&1 &",
                `for i in $(seq 120); do psql -h 127.0.0.1 -p ${COMPUTE_PORT} -U cloud_admin -d alasio -Atc 'select count(*) from history' 2>/dev/null && exit 0; sleep 2; done; tail -40 /tmp/compute.log; exit 1`,
              ].join(" ")],
              env: [{ name: "OTEL_SDK_DISABLED", value: "true" }],
              securityContext: restricted,
              volumeMounts: [{ name: "config", mountPath: "/config" }, { name: "pgdata", mountPath: "/var/db/postgres" }, { name: "tmp", mountPath: "/tmp" }],
            }],
            volumes: [{ name: "config", configMap: { name } }, { name: "pgdata", emptyDir: {} }, { name: "tmp", emptyDir: {} }],
          });
          assert.equal(Number(count.trim().split("\n").at(-1)), 100);
        } finally {
          await kube.remove(ref("ConfigMap", name, NAMESPACE)).catch(() => {});
        }
      });

      // Bounded, as the restore's waits are: a restore that waits on, its command line ended as the run ends (test/e2e/harness.ts tearDown).
      test("alasio restore-filer-store puts the filer store back from its backup: what was there then is, what was written since is not, the log goes on throughout, and the stack runs on it again, the lake's catalog set right with it, its transcripts whole, its intake caught up with the log, and every table of it read", { timeout: 1_500_000 }, async () => {
        const bucket = `restore-${Date.now()}`;
        /** Whether the lake holds each of alasio's transcript entries once, which it reads from its files. */
        const transcriptsWhole = async () => {
          const [held] = await lakeQuery("select count(*) as n, count(distinct seq) as seqs from claude.entries");
          const [source] = await query<{ n: number }>("select count(*)::int as n from claude_sessions.entries");
          return Number(held?.["n"]) === source?.n && Number(held?.["seqs"]) === source?.n;
        };
        const gateway = async () => (await gateways())[0] ?? assert.fail("no gateway runs");
        const held = async (key: string) =>
          (await onGateway(await gateway(), `s3api 127.0.0.1:8333 head-object --bucket ${bucket} --key ${key} >/dev/null 2>&1 && echo held || echo missing`)).trim();
        await onGateway(await gateway(), `s3api 127.0.0.1:8333 create-bucket --bucket ${bucket} >/dev/null; echo before > /tmp/body; s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key before --body /tmp/body >/dev/null`);
        await query("create table if not exists restored (said text)");
        await query("insert into restored values ('before')");
        try {
          // A backup, as the CronJob takes one hourly.
          const name = `filer-store-backup-${Date.now()}`;
          const template = (await kube.get<V1CronJob>(ref("CronJob", componentName("seaweedfs-filer-store-backup"), NAMESPACE)))?.spec?.jobTemplate;
          assert.ok(template?.spec);
          const job: V1Job = { apiVersion: "batch/v1", kind: "Job", metadata: { name, namespace: NAMESPACE, labels: template.metadata?.labels ?? {} }, spec: template.spec };
          await kube.apply(job);
          try {
            await kube.awaitReady([ref("Job", name, NAMESPACE)], "10 minutes");
          } finally {
            await kube.remove(ref("Job", name, NAMESPACE)).catch(() => {});
          }
          // The backup put back is the newest listed now, before anything is written after it:
          // the CronJob's own, as it fires on the hour's minute it is set to, may come after
          // the writes below and hold them.
          const listed = await alasioOk("restore-filer-store");
          const stamp = /^ {2}(\d{8}T\d{6}Z) /mu.exec(listed)?.[1] ?? assert.fail(`no backup is listed:\n${listed}`);
          await onGateway(await gateway(), `echo after > /tmp/body; s3api 127.0.0.1:8333 put-object --bucket ${bucket} --key after --body /tmp/body >/dev/null`);
          assert.deepEqual([await held("before"), await held("after")], ["held", "held"]);
          // Transcript entries loaded since, more than DuckLake inlines in its catalog: a file of the lake's the restore loses.
          const entries = Array.from({ length: 50 }, (_, n) => ({ type: "user", uuid: `restored-${n}`, timestamp: new Date(1790000000000 + n).toISOString(), message: { role: "user", content: `entry ${n}` } }));
          await new NeonSessionStore(pool).append({ projectKey: "-kube-stack-restore", sessionId: "44444444-4444-4444-8444-444444444444" }, entries);
          await wakeLake();
          await untilLoaded(transcriptsWhole, "loaded the entries written since the backup");
          // The lake's daily pass since, as one ran in a restore's window once: what its writers
          // kept inlined in its catalog flushed to files the restore loses, the intake's offsets of
          // the log and the loader's model version among them, which each reads as it starts. Its
          // own are ready again only once its catalog is set right.
          assert.match(await runCronJob(componentName("lake-maintenance")), /"message":"maintained"/u);

          // The log's nodes, by their pods' ids, which run on throughout the restore.
          const logNodes = async () =>
            (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "log" }) })).map(({ metadata }) => metadata?.uid);
          const nodes = await logNodes();
          const restored = await alasioOk("restore-filer-store", stamp, "--yes", "--timeout", "20m");
          assert.match(restored, /^The filer store is as it was at .+, with its \d+ keys, and alasio runs on it again\.$/mu);
          assert.match(restored, /^ {2}main's lake: the lake lost \d+ rows? of claude\.entries, in \d+ files?.*: loaded again from alasio's database$/mu);
          await up();
          assert.deepEqual([await held("before"), await held("after")], ["held", "missing"]);
          assert.deepEqual(await query("select said from restored"), [{ said: "before" }]);
          // The lake's transcripts whole again, and the merge, which read every file of the telemetry's, through.
          await untilLoaded(transcriptsWhole, "held each entry once after the restore");
          // Its intake writing again, as one that met a file the store lost would not: its
          // group behind on no topic by more than the stack's telemetry of a few seconds.
          await untilLoaded(async () => {
            const metrics = await kube.execOk(NAMESPACE, await podOf("lake-intake"), ["node", "--input-type=module", "-e", "process.stdout.write(await (await fetch('http://127.0.0.1:9464/metrics')).text())"]);
            const lags = [...metrics.matchAll(/^lake_telemetry_lag_records\{topic="[^"]+"\} (\d+)$/gmu)].map(([, records]) => Number(records));
            return lags.length > 0 && lags.every((records) => records < 100);
          }, "caught its intake up with the log after the restore");
          // Every file of every table read, as no file it names is lost.
          const tables = await lakeQuery("select schema_name, table_name from duckdb_tables() where database_name = current_database()");
          assert.ok(tables.length > 0, "the lake has no tables");
          for (const { schema_name: schema, table_name: table } of tables) await lakeQuery(`select count(*) as n from "${String(schema)}"."${String(table)}"`);
          assert.match(await runCronJob(componentName("lake-merge")), /"message":"merged the telemetry's files"/u);
          assert.deepEqual(await logNodes(), nodes);
        } finally {
          await onGateway(await gateway(), `aws s3 --endpoint-url http://127.0.0.1:8333 rb --force s3://${bucket} >/dev/null`).catch(() => {});
          await query("drop table if exists restored").catch(() => {});
        }
      });
    });

    // After the database's tests: the whole stack stopping at once would stop the branch's compute too.
    describe("branches", () => {
      const BRANCH = "e2e";
      /** The pod of the branch's compute, which runs as main's does, but on the branch. */
      const COMPUTE = `${computeId(BRANCH)}-compute`;
      /** Its compute's own credentials: its roles' passwords, and its token, which neon-control is given the hashes of. */
      const PASSWORD = `branch-${randomUUID()}`;
      const COMPUTE_TOKEN = `compute-${randomUUID()}`;
      const compute = { verifiers: { alasio: scramVerifier(PASSWORD), lake: scramVerifier(`lake-${randomUUID()}`), harness: scramVerifier(`harness-${randomUUID()}`), codex_login: scramVerifier(`codex-login-${randomUUID()}`) }, tokenSha256: tokenSha256(COMPUTE_TOKEN) };
      let control: Forward | undefined;

      /** neon-control's API, called with `bearer`, a token of the admin scope unless given: its status, and what it answered. */
      async function api<Body = unknown>(method: string, path: string, { body, bearer = token("admin") }: { readonly body?: unknown; readonly bearer?: string } = {}) {
        assert.ok(control);
        const response = await fetch(`${control.base}${path}`, {
          method,
          headers: { authorization: `Bearer ${bearer}`, ...(body === undefined ? {} : { "content-type": "application/json" }) },
          ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        });
        const text = await response.text();
        const answered: Body = text ? JSON.parse(text) : null;
        return { status: response.status, body: answered };
      }

      /** The branches neon-control answers, main first. */
      const listed = async () => (await api<{ branches: Listed[] }>("GET", "/branches")).body.branches;

      /** Runs `sql` on the branch's compute, from its pod: what psql printed. */
      const onBranch = async (sql: string) => (await kube.execOk(NAMESPACE, COMPUTE, ["psql", "-h", "127.0.0.1", "-p", String(COMPUTE_PORT), "-U", "cloud_admin", "-d", "alasio", "-Atc", sql])).trim();

      before(async () => {
        control = await kube.forward(NAMESPACE, neonName("control"), 8080);
      });

      after(async () => {
        control?.close();
        await kube.remove(ref("Pod", COMPUTE, NAMESPACE)).catch(() => {});
      });

      test("are managed with a token of the admin scope alone, not with the tenant's every compute holds", async () => {
        const tenant = signToken(privateKey, "tenant", tenantId);
        for (const [method, path, body] of [["GET", "/branches"], ["POST", "/branches", { name: BRANCH, compute }], ["DELETE", `/branches/${BRANCH}`], ["PUT", "/notify-attach", {}]] as const) {
          assert.equal((await api(method, path, { body, bearer: tenant })).status, 401, `${method} ${path}`);
        }
        assert.deepEqual((await listed()).map(({ name, state, computeId }) => ({ name, state, computeId })), [{ name: MAIN, state: "ready", computeId: "alasio" }]);
      });

      test("a branch's compute reads its parent as of its branch point, and writes on it alone", async () => {
        await query("create table branched (id int primary key)");
        await query("insert into branched select g from generate_series(1, 100) g");
        const [point] = await query<{ lsn: string }>("select pg_current_wal_lsn()::text as lsn");
        assert.ok(point);
        await query("insert into branched select g from generate_series(101, 200) g");

        const created = await api<Listed>("POST", "/branches", { body: { name: BRANCH, lsn: point.lsn, compute } });
        assert.equal(created.status, 201, JSON.stringify(created.body));
        assert.equal(created.body.parent, MAIN);
        assert.equal(created.body.computeId, `branch-${BRANCH}`);
        assert.ok(created.body.state === "ready");
        assert.deepEqual([...created.body.safekeepers.ids].sort(), [1, 2, 3]);
        const again = await api<Listed>("POST", "/branches", { body: { name: BRANCH, compute } });
        assert.equal(again.status, 200);
        assert.equal(again.body.timelineId, created.body.timelineId);

        // Main's compute's pod, under labels of its own, with the branch's compute id and its token.
        const template = (await kube.get<V1Deployment>(ref("Deployment", neonName("compute"), NAMESPACE)))?.spec?.template.spec;
        const [container] = template?.containers ?? [];
        assert.ok(template && container?.args);
        const pod: V1Pod = {
          apiVersion: "v1",
          kind: "Pod",
          metadata: { name: COMPUTE, namespace: NAMESPACE, labels: { "app.kubernetes.io/instance": RELEASE, "alasio.dev/stack": "neon", "app.kubernetes.io/component": "neon-test" } },
          spec: {
            ...template,
            containers: [{
              ...container,
              args: container.args.map((arg, at, args) => (args[at - 1] === "--compute-id" ? computeId(BRANCH) : arg)),
              env: (container.env ?? []).map((variable) => (variable.name === "NEON_CONTROL_PLANE_TOKEN" ? { name: variable.name, value: COMPUTE_TOKEN } : variable)),
            }],
          },
        };
        await kube.apply(pod);
        await awaitPodReady(COMPUTE);
        assert.equal(await onBranch("select count(*) from branched"), "100");
        await onBranch("insert into branched select g from generate_series(1001, 1050) g");
        assert.equal(await onBranch("select count(*) from branched"), "150");
        assert.deepEqual(await query("select count(*)::int as n, max(id) as top from branched"), [{ n: 200, top: 200 }]);
      });

      test("a branch's compute is given its own spec alone, with its own token, and its role takes its own password, not main's", async () => {
        const mainToken = await kube.secret(NAMESPACE, neonName("compute"), "NEON_CONTROL_PLANE_TOKEN");
        const specStatus = async (id: string, bearer: string) => (await inControl([
          "node",
          "-e",
          'fetch("http://127.0.0.1:8080/compute/api/v2/computes/" + process.argv[1] + "/spec", { headers: { authorization: "Bearer " + process.argv[2] } }).then((r) => process.stdout.write(String(r.status)))',
          "--",
          id,
          bearer,
        ])).trim();
        assert.deepEqual(
          [await specStatus(computeId(BRANCH), COMPUTE_TOKEN), await specStatus(computeId(MAIN), COMPUTE_TOKEN), await specStatus(computeId(BRANCH), mainToken), await specStatus(computeId(BRANCH), "none")],
          ["200", "403", "403", "401"],
        );
        const mainPassword = (JSON.parse(await kube.secret(NAMESPACE, neonName("root"), "secrets.json")) as StackSecrets).alasioPassword;
        const loginWith = async (password: string) => (await kube.execOk(NAMESPACE, COMPUTE, [
          "sh",
          "-c",
          // By the pod's address, as alasio connects, not the loopback compute_ctl trusts.
          `PGPASSWORD="$1" psql -h "$(hostname -i | cut -d" " -f1)" -p ${COMPUTE_PORT} -U alasio -d alasio -Atc "select current_user" 2>/dev/null || echo refused`,
          "sh",
          password,
        ])).trim();
        assert.deepEqual([await loginWith(PASSWORD), await loginWith(mainPassword)], ["alasio", "refused"]);
      });

      test("branch from branches, at a point their parent still has, and are deleted before their parent", async () => {
        const child = await api<Listed>("POST", "/branches", { body: { name: `${BRANCH}-child`, parent: BRANCH, compute } });
        assert.equal(child.status, 201, JSON.stringify(child.body));
        assert.equal(child.body.parent, BRANCH);
        assert.equal((await api("DELETE", `/branches/${BRANCH}`)).status, 412);
        assert.equal((await api("DELETE", `/branches/${MAIN}`)).status, 400);
        // Below the start of main's history, which no timeline has.
        const early = await api("POST", "/branches", { body: { name: `${BRANCH}-early`, lsn: "0/8", compute } });
        assert.equal(early.status, 406, JSON.stringify(early.body));
        assert.equal((await api("POST", "/branches", { body: { name: "Early" } })).status, 400);
        assert.equal((await api("DELETE", `/branches/${BRANCH}-child`)).status, 204);
        assert.deepEqual((await listed()).map(({ name }) => name), [MAIN, BRANCH]);
      });

      test("a branch deleted once its compute has stopped is gone from the storage controller and the safekeepers", async () => {
        const branch = (await listed()).find(({ name }) => name === BRANCH);
        assert.ok(branch);
        const compute = await kube.get<V1Pod>(ref("Pod", COMPUTE, NAMESPACE));
        assert.ok(compute);
        await kube.remove(ref("Pod", COMPUTE, NAMESPACE));
        await awaitReplaced([compute]);
        // A 409 says the storage controller is deleting it still, and it is asked again.
        const deadline = Date.now() + 180_000;
        let deleted = await api("DELETE", `/branches/${BRANCH}`);
        while (deleted.status === 409 && Date.now() < deadline) deleted = await api("DELETE", `/branches/${BRANCH}`);
        assert.equal(deleted.status, 204, JSON.stringify(deleted.body));
        assert.deepEqual((await listed()).map(({ name }) => name), [MAIN]);

        const controller = await podOf("neon-storage-controller");
        const timeline = `http://127.0.0.1:1234/v1/tenant/${tenantId}/timeline/${branch.timelineId}`;
        const found = await kube.execOk(NAMESPACE, controller, ["curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}", "-H", `authorization: Bearer ${token("admin")}`, timeline]);
        assert.equal(found, "404");
        const replicas = (await kube.get<V1StatefulSet>(ref("StatefulSet", neonName("safekeeper"), NAMESPACE)))?.spec?.replicas ?? 0;
        for (let index = 0; index < replicas; index++) {
          // Each keeps its timelines in /data/<tenant>/<timeline>.
          const held = () => kube.execOk(NAMESPACE, `${neonName("safekeeper")}-${index}`, ["ls", `/data/${tenantId}`]);
          while ((await held()).split("\n").includes(branch.timelineId)) {
            assert.ok(Date.now() < deadline, `safekeeper ${index + 1} keeps the deleted branch's timeline`);
            await sleep(3000);
          }
        }
      });
    });

    // After the branches': this stops main's clients, and main's compute, as neon-control does when no client has a session on it.
    describe("Neon's proxy", () => {
      const COMPUTE_DEPLOYMENT = ref("Deployment", neonName("compute"), NAMESPACE);
      const CONTROL = ref("Deployment", neonName("control"), NAMESPACE);
      /** Main's clients, which hold sessions on its compute: its lake's readers and intake always, its loader while it is awake. */
      const CLIENTS = [RELEASE, componentName("lake-loader"), componentName("lake-query"), componentName("lake-intake"), componentName("grafana")].map((name) => ref("Deployment", name, NAMESPACE));
      /** Main's lake's passes, each of which holds a session on its compute while it runs. */
      const PASSES = [componentName("lake-maintenance"), componentName("lake-merge")].map((name) => ref("CronJob", name, NAMESPACE));

      /** The CronJob `pass` suspended, or no longer, and, suspended, none of its pods left running. */
      async function suspend(pass: ObjectRef, suspended: boolean) {
        await kube.patch(pass, { spec: { suspend: suspended } });
        const labels = (await kube.get<V1CronJob>(pass))?.spec?.jobTemplate.spec?.template.metadata?.labels ?? {};
        const deadline = Date.now() + 300_000;
        while (suspended && (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(labels) })).some(({ status }) => status?.phase === "Pending" || status?.phase === "Running")) {
          assert.ok(Date.now() < deadline, `${pass.name}'s pass did not end`);
          await sleep(1000);
        }
      }

      /** The ScaledObject that scales `workload`, of its name, if KEDA scales it. */
      const scalerOf = async (workload: ObjectRef) => {
        const scaler = ref("ScaledObject", workload.name, NAMESPACE);
        return (await kube.get(scaler)) ? scaler : null;
      };

      /** The Deployment scaled to none, its ScaledObject, if any, paused at none, and its pods gone, a terminating one too. */
      async function stopped(workload: ObjectRef) {
        const scaler = await scalerOf(workload);
        if (scaler) await kube.patch(scaler, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": "0" } } });
        await kube.patch(workload, { spec: { replicas: 0 } });
        const labels = (await kube.get<V1Deployment>(workload))?.spec?.selector.matchLabels ?? {};
        const deadline = Date.now() + 120_000;
        while ((await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(labels) })).length > 0) {
          assert.ok(Date.now() < deadline, `${workload.name} did not stop`);
          await sleep(1000);
        }
      }

      /** The compute put to sleep, as neon-control puts it, and gone. */
      const asleep = () => stopped(COMPUTE_DEPLOYMENT);

      /** Every pod of main's compute, one stopping among them. */
      const COMPUTE_PODS = selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "neon-compute" });

      /** How long main's compute may be idle before it sleeps, as installed, which the suite's tests shorten and its end gives back. */
      let installedSuspend: string | undefined;

      /** Has main's compute sleep once idle for `seconds`, as its Deployment's annotation tells neon-control. */
      async function suspendingAfter(seconds: number): Promise<void> {
        const annotations = (await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.metadata?.annotations ?? {};
        installedSuspend ??= annotations[SUSPEND_AFTER];
        await kube.patch(COMPUTE_DEPLOYMENT, { metadata: { annotations: { [SUSPEND_AFTER]: String(seconds) } } });
      }

      /** neon-control's running replicas. */
      const controlReplicas = async () =>
        (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "neon-control" }), fieldSelector: "status.phase=Running" }))
          .filter((pod) => pod.metadata?.deletionTimestamp === undefined)
          .map((pod) => pod.metadata?.name ?? "");

      /** What `pod` of neon-control logged, a line each. */
      const logsOf = async (pod: string) => (await kube.logs(NAMESPACE, pod, "neon-control")).split("\n");

      /** Every line every running replica of neon-control logged. */
      const controlLogs = async () => (await Promise.all((await controlReplicas()).map(logsOf))).flat();

      /** Of `pods` of neon-control, those that lead now: that last said they lead, and not since that they no longer do. */
      async function leaders(pods: readonly string[]): Promise<string[]> {
        const said = await Promise.all(pods.map(async (pod) => [pod, (await logsOf(pod)).filter((line) => /"message":"(no longer )?leading"/u.test(line)).at(-1)] as const));
        return said.filter(([, last]) => last?.includes('"message":"leading"')).map(([pod]) => pod);
      }

      /** How long one connection through the proxy takes to its first answer, with alasio's patience. */
      async function connected(): Promise<number> {
        const started = Date.now();
        const client = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 60_000 });
        client.on("error", () => {});
        try {
          await client.connect();
          await client.query("select 1");
          return Date.now() - started;
        } finally {
          await client.end().catch(() => {});
        }
      }

      /** A client of main's compute, through the proxy, connecting, with alasio's patience: whether it connected, or why not. */
      function connecting(): { client: pg.Client; connected: Promise<true | unknown> } {
        const client = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 120_000 });
        client.on("error", () => {});
        return { client, connected: client.connect().then(() => true, (error: unknown) => error) };
      }

      /** Main's compute's pod that runs, once it is ready: its name, and its address. */
      async function runningCompute(): Promise<{ name: string; ip: string }> {
        await kube.awaitReady([COMPUTE_DEPLOYMENT], "5 minutes");
        const name = await kube.runningPod(NAMESPACE, neonName("compute"));
        const ip = (await kube.get<V1Pod>(ref("Pod", name, NAMESPACE)))?.status?.podIP;
        assert.ok(ip, `${name} has no address`);
        return { name, ip };
      }

      /** Whether main's compute's pod `pod` is its Service's (SERVING_LABEL). */
      const serving = async (pod: string) => (await kube.get<V1Pod>(ref("Pod", pod, NAMESPACE)))?.metadata?.labels?.[SERVING_LABEL] === "true";

      /** Whether neon-control's record has main's compute stopping, as a sleep marks it (neon/control/endpoints.ts's suspendCompute). */
      const markedStopping = async () => (await onRecord("select count(*) from neon_control.compute_stops where id = 'alasio'")).trim() === "1";

      /** How many of the computes' locks in neon-control's record are held (`granted`), or waited for. */
      const computeLocks = async (granted: boolean) =>
        Number((await onRecord(`select count(*) from pg_locks where locktype = 'advisory' and classid = ${COMPUTE_LOCKS} and granted = ${granted}`)).trim());

      /** Waits until a wake waits for a compute's lock, which another holds, for as long as `timeoutMs`. */
      async function untilWakeWaits(timeoutMs: number): Promise<void> {
        const deadline = Date.now() + timeoutMs;
        while ((await computeLocks(false)) === 0) {
          assert.ok(Date.now() < deadline, "no wake waited for the compute's lock");
          await sleep(200);
        }
      }

      /**
       * Waits until the EndpointSlices the cluster keeps of main's compute's Service list its
       * pod `pod` no more, and then for as long as kube-proxy, on every node, takes to route by
       * them: a connection to the Service is refused from then on.
       */
      async function untilUnrouted(pod: string): Promise<void> {
        const sliced = async () =>
          (await kube.list<V1EndpointSlice>("EndpointSlice", { namespace: NAMESPACE, labelSelector: selectorOf({ "kubernetes.io/service-name": neonName("compute"), "endpointslice.kubernetes.io/managed-by": "endpointslice-controller.k8s.io" }) }))
            .some(({ endpoints }) => (endpoints ?? []).some(({ targetRef }) => targetRef?.name === pod));
        const deadline = Date.now() + 30_000;
        while (await sliced()) {
          assert.ok(Date.now() < deadline, `the compute's Service routes to ${pod} still`);
          await sleep(200);
        }
        // Its sync, a second at least.
        await sleep(3000);
      }

      /**
       * Leaves a stop of main's compute behind, as a sleep whose neon-control was stopped in
       * it leaves one: the compute marked stopping in neon-control's record, and its pod `pod`
       * taken off its Service. The function that ends it, if a test has not: the pod given
       * back, and the mark cleared.
       */
      async function stopLeft(pod: string): Promise<() => Promise<void>> {
        const labelled = (value: string | null) => kube.patch(ref("Pod", pod, NAMESPACE), { metadata: { labels: { [SERVING_LABEL]: value } } });
        await onRecord("insert into neon_control.compute_stops (id) values ('alasio') on conflict (id) do nothing");
        await labelled(null);
        return async () => {
          await labelled("true");
          await onRecord("delete from neon_control.compute_stops where id = 'alasio'");
        };
      }

      after(async () => {
        if (installedSuspend !== undefined) await kube.patch(COMPUTE_DEPLOYMENT, { metadata: { annotations: { [SUSPEND_AFTER]: installedSuspend } } });
        for (const pass of PASSES) await suspend(pass, false);
        for (const workload of [CONTROL, ...CLIENTS]) {
          const scaler = await scalerOf(workload);
          if (scaler) await kube.patch(scaler, { metadata: { annotations: { "autoscaling.keda.sh/paused-replicas": null } } });
          await kube.patch(workload, { spec: { replicas: 1 } });
        }
        await up();
        await kube.awaitReady(CLIENTS, "5 minutes");
      });

      test("is what every client's session on the compute comes from", async () => {
        const proxies = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "neon-proxy" }) }))
          .map((pod) => pod.status?.podIP);
        const compute = await kube.runningPod(NAMESPACE, neonName("compute"));
        const sessions = await kube.execOk(NAMESPACE, compute, [
          "psql", "-h", "127.0.0.1", "-p", String(COMPUTE_PORT), "-U", "cloud_admin", "-d", "postgres", "-Atc",
          "select distinct usename || ' ' || host(client_addr) from pg_stat_activity where usename in ('alasio', 'lake', 'lake_reader', 'grafana')",
        ], { container: "compute" });
        const seen = sessions.trim().split("\n").filter(Boolean).map((line) => line.split(" "));
        assert.ok(seen.some(([role]) => role === "lake_reader"), `the lake's readers hold a session: ${sessions}`);
        for (const [role, address] of seen) assert.ok(proxies.includes(address), `${role}'s session comes from ${address}, not the proxy (${proxies.join(", ")})`);
      });

      test("wakes a compute that sleeps on the first connection to it, within alasio's patience, warm and with the pageserver just restarted", async () => {
        // Main's clients stopped, which would wake it again at once, a terminating one's last reconnection too.
        for (const workload of CLIENTS) await stopped(workload);
        for (const pass of PASSES) await suspend(pass, true);
        // What Postgres counts of a table, which autovacuum goes by, is kept through a sleep: of
        // fewer rows than have it vacuum the table, which counts from nothing again.
        await query("create table counted as select id from generate_series(1, 321) as id");
        await query("select pg_stat_force_next_flush()");
        const counted = () => query("select n_tup_ins::int as inserted, n_ins_since_vacuum::int as since from pg_stat_user_tables where relname = 'counted'");
        assert.deepEqual(await counted(), [{ inserted: 321, since: 321 }]);
        await asleep();
        await connected();
        assert.deepEqual(await counted(), [{ inserted: 321, since: 321 }]);
        await query("drop table counted");
        const warm: number[] = [];
        for (let wake = 0; wake < 3; wake++) {
          await asleep();
          warm.push(await connected());
        }
        await asleep();
        await kube.kill(NAMESPACE, await podOf("neon-pageserver"));
        await sleep(2000);
        await kube.awaitReady([ref("StatefulSet", neonName("pageserver"), NAMESPACE)], "5 minutes");
        const cold = await connected();
        console.error(`# woken in ${warm.join(", ")} ms; with the pageserver just restarted, ${cold} ms`);
        for (const ms of [...warm, cold]) assert.ok(ms < 60_000, `a wake took ${ms} ms`);
      });

      test("lets twenty first connections at once all through", async () => {
        await asleep();
        const answered = await Promise.allSettled(Array.from({ length: 20 }, connected));
        assert.deepEqual(answered.filter(({ status }) => status === "rejected"), []);
      });

      test("wakes a compute whose wake neon-control was restarted in, once asked again", async () => {
        await asleep();
        const first = connected().catch(() => null);
        // In flight: neon-control has scaled the compute, and waits for it to take connections.
        const deadline = Date.now() + 60_000;
        while ((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas !== 1) {
          assert.ok(Date.now() < deadline, "no wake began");
          await sleep(100);
        }
        const computes = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: COMPUTE_PODS });
        assert.ok(!computes.some((pod) => pod.status?.conditions?.some(({ type, status }) => type === "Ready" && status === "True")), "the compute is not ready yet");
        await kube.kill(NAMESPACE, await podOf("neon-control"));
        await first;
        // The client asks again, as alasio's pool does, until neon-control is back: the compute is scaling already, and the wake waits for it.
        const started = Date.now();
        while (!(await connected().then(() => true, () => false))) {
          assert.ok(Date.now() - started < 120_000, "no connection got through since neon-control was restarted");
          await sleep(1000);
        }
        assert.equal((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas, 1);
      });

      test("is served by neon-control's replicas alike, each waking a compute that sleeps, which record a branch made through two at once, once, and of which one leads", async () => {
        await kube.patch(CONTROL, { spec: { replicas: 2 } });
        await kube.awaitReady([CONTROL], "5 minutes");
        const replicas = await controlReplicas();
        assert.equal(replicas.length, 2);
        const name = `twice-${Date.now()}`;
        const body = { name, compute: { verifiers: { alasio: scramVerifier(randomUUID()), lake: scramVerifier(randomUUID()), harness: scramVerifier(randomUUID()), codex_login: scramVerifier(randomUUID()) }, tokenSha256: tokenSha256(randomUUID()) } };
        const answers = await Promise.all(replicas.map(async (pod) => JSON.parse(await inside(pod, "POST", "http://127.0.0.1:8080/branches", "admin", body)) as Listed));
        assert.equal(new Set(answers.map(({ timelineId }) => timelineId)).size, 1, JSON.stringify(answers));
        assert.equal((await recorded()).filter((branch) => branch.name === name).length, 1);
        const [one] = replicas;
        assert.ok(one);
        assert.equal(await inside(one, "DELETE", `http://127.0.0.1:8080/branches/${name}`, "admin"), "");
        // Each answers the proxy, a role's secret and a wake from sleep, itself.
        for (const pod of replicas) {
          await asleep();
          const access = JSON.parse(await inside(pod, "GET", "http://127.0.0.1:8080/get_endpoint_access_control?endpointish=alasio&role=alasio", "proxy")) as { role_secret?: string };
          assert.match(access.role_secret ?? "", /^SCRAM-SHA-256\$/u, pod);
          const woke = JSON.parse(await inside(pod, "GET", "http://127.0.0.1:8080/wake_compute?endpointish=alasio", "proxy")) as { aux?: { cold_start_info?: string } };
          assert.equal(woke.aux?.cold_start_info, "pool_miss", pod);
          assert.equal((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas, 1, pod);
        }
        // One leads; once it is gone, one other does: the replica left, or the one made in its place.
        const leading = await leaders(replicas);
        assert.equal(leading.length, 1, `leading: ${leading.join(", ")}`);
        const [gone] = leading;
        assert.ok(gone);
        await kube.kill(NAMESPACE, gone);
        const handedOver = Date.now();
        for (;;) {
          const now = await leaders((await controlReplicas()).filter((pod) => pod !== gone));
          assert.ok(now.length <= 1, `leading at once: ${now.join(", ")}`);
          if (now.length === 1) break;
          assert.ok(Date.now() - handedOver < 120_000, "no replica took the lead");
          await sleep(2000);
        }
        await kube.patch(CONTROL, { spec: { replicas: 1 } });
        await kube.awaitReady([CONTROL], "5 minutes");
      });

      test("reaches main's compute awake while the storage controller's Postgres, neon-control's record, is down", async () => {
        await connected();
        const database = ref("StatefulSet", neonName("controller-db"), NAMESPACE);
        await kube.patch(database, { spec: { replicas: 0 } });
        try {
          const deadline = Date.now() + 120_000;
          while ((await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf({ "app.kubernetes.io/instance": RELEASE, "app.kubernetes.io/component": "neon-controller-db" }) })).length > 0) {
            assert.ok(Date.now() < deadline, "the storage controller's Postgres did not stop");
            await sleep(1000);
          }
          // Past the proxy's ten seconds of a role's secret, so neon-control is asked for it again.
          await sleep(11_000);
          assert.ok((await connected()) < 60_000);
          // And a wake, which a running compute answers without the record.
          for (const pod of await controlReplicas()) {
            const woke = JSON.parse(await inside(pod, "GET", "http://127.0.0.1:8080/wake_compute?endpointish=alasio", "proxy")) as { aux?: { cold_start_info?: string } };
            assert.equal(woke.aux?.cold_start_info, "warm", pod);
          }
        } finally {
          await kube.patch(database, { spec: { replicas: 1 } });
          await kube.awaitReady([database], "5 minutes");
        }
      });

      test("ends a stop its neon-control was stopped in at the next wake, which gives the compute's pod back to its Service and lets the client through to it", async () => {
        await connected();
        const pod = await runningCompute();
        // The compute's lock held, as a sleep holds it, until a wake waits for it: the leader's
        // round, which ends a stop it finds too, finds it held meanwhile, and the wake, waiting,
        // takes it as it is let go.
        const held = onRecord(`select pg_advisory_lock(${COMPUTE_LOCKS}, hashtext('alasio')); select pg_sleep(20)`);
        let ended = async () => {};
        try {
          const deadline = Date.now() + 10_000;
          while ((await computeLocks(true)) === 0) {
            assert.ok(Date.now() < deadline, "the compute's lock was not taken");
            await sleep(200);
          }
          ended = await stopLeft(pod.name);
          await untilUnrouted(pod.name);
          const { client, connected: through } = connecting();
          try {
            await untilWakeWaits(10_000);
            await held;
            assert.equal(await through, true);
            const served = await client.query<{ address: string }>("select host(inet_server_addr()) as address");
            assert.equal(served.rows[0]?.address, pod.ip, "served by the compute's pod given back");
            assert.ok(await serving(pod.name), "the compute's pod is its Service's again");
            assert.ok(!(await markedStopping()), "the compute is recorded stopping still");
            assert.ok((await controlLogs()).some((line) => line.includes('"compute\'s stop ended by a wake, its sleep never finished"') && line.includes('"compute":"alasio"')));
          } finally {
            await client.end().catch(() => {});
          }
        } finally {
          await held.catch(() => {});
          await ended();
        }
      });

      test("ends a stop its neon-control was stopped in at the leader's next round, where no wake comes first, which gives the compute's pod back to its Service", async () => {
        await connected();
        const pod = await runningCompute();
        const ended = await stopLeft(pod.name);
        try {
          // Three of the leader's rounds.
          const deadline = Date.now() + 90_000;
          while (!(await serving(pod.name)) || (await markedStopping())) {
            assert.ok(Date.now() < deadline, "the leader's round did not end the compute's stop");
            await sleep(1000);
          }
          assert.ok((await controlLogs()).some((line) => line.includes('"compute\'s stop ended by the leader\'s round, its sleep never finished"') && line.includes('"compute":"alasio"')));
          assert.equal((await runningCompute()).name, pod.name);
          assert.ok((await connected()) < 60_000);
        } finally {
          await ended();
        }
      });

      test("is put to sleep by neon-control once idle as long as its Deployment says, a client connecting as it stops, its pod not yet gone, finding it woken, and never two of it at once", async () => {
        await suspendingAfter(60);
        // The proxy keeps the compute's address from now on, for longer than the compute stays awake.
        await connected();
        // Every compute pod whose containers may run, a stopping one too, counted all the while:
        // one deleted whose containers all ended is in a terminal phase until it is gone.
        let most = 0;
        let seen = "";
        let counting = true;
        const counted = (async () => {
          while (counting) {
            const pods = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: COMPUTE_PODS }))
              .filter(({ status }) => status?.phase !== "Succeeded" && status?.phase !== "Failed");
            if (pods.length > most) seen = pods.map(({ metadata, status }) => `${metadata?.name} ${status?.phase}${metadata?.deletionTimestamp ? " deleted" : ""}`).join(", ");
            most = Math.max(most, pods.length);
            await sleep(200);
          }
        })();
        try {
          const deadline = Date.now() + 240_000;
          while ((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas !== 0) {
            assert.ok(Date.now() < deadline, "neon-control did not put the compute to sleep");
            await sleep(100);
          }
          // As it stops, its pod not yet gone: one connection, through the address the proxy keeps,
          // asked once, is not let through to that pod, which would end it, but gets through to the
          // compute woken once that pod is gone, and keeps its session.
          const stopping = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: COMPUTE_PODS });
          assert.ok(stopping.length > 0, "the compute's pod was gone before a connection was made as it stopped");
          const client = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 120_000 });
          client.on("error", () => {});
          try {
            await client.connect();
            const served = await client.query<{ address: string }>("select host(inet_server_addr()) as address");
            const left = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: COMPUTE_PODS });
            assert.deepEqual(left.filter(({ metadata }) => stopping.some((pod) => pod.metadata?.uid === metadata?.uid)), [], "the pod stopping is gone");
            assert.ok(!stopping.some(({ status }) => status?.podIP === served.rows[0]?.address), `served by the pod stopping, at ${served.rows[0]?.address}`);
            assert.equal((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas, 1);
            assert.deepEqual((await client.query<{ one: number }>("select 1 as one")).rows, [{ one: 1 }]);
          } finally {
            await client.end().catch(() => {});
          }
        } finally {
          counting = false;
          await counted;
        }
        assert.equal(most, 1, `two compute pods ran at once: ${seen}`);
        assert.ok((await controlLogs()).some((line) => line.includes('"compute suspended"') && line.includes('"compute":"alasio"')));
      });

      test("lets a client connecting as a sleep stops the compute, its pod taken off its Service and not yet counted again, not through to that pod, but through a wake, which the sleep counts and keeps the compute awake for", async () => {
        await suspendingAfter(60);
        // The proxy keeps the compute's address from now on, for longer than the compute stays awake.
        await connected();
        const pod = await runningCompute();
        // An EndpointSlice of the compute's Service of the test's own, listing its pod, not
        // ready, at an address no pod has (TEST-NET-1's), so kube-proxy, which takes an endpoint
        // by its address, routes nothing by it, and the sleep, which waits until no slice lists
        // the pod it takes off the Service, waits on it: the sleep held there, between the pod
        // taken off and the compute counted again, while the slice is listed.
        const slice = ref("EndpointSlice", `${neonName("compute")}-e2e-held`, NAMESPACE);
        const holding: V1EndpointSlice = {
          apiVersion: slice.apiVersion,
          kind: slice.kind,
          metadata: { name: slice.name, namespace: NAMESPACE, labels: { "kubernetes.io/service-name": neonName("compute"), "endpointslice.kubernetes.io/managed-by": "e2e.alasio.dev" } },
          addressType: "IPv4",
          endpoints: [{ addresses: ["192.0.2.1"], conditions: { ready: false, serving: false, terminating: false }, targetRef: { kind: "Pod", name: pod.name, namespace: NAMESPACE } }],
          ports: [{ name: "postgres", port: COMPUTE_PORT, protocol: "TCP" }],
        };
        await kube.apply(holding);
        try {
          const deadline = Date.now() + 240_000;
          while (await serving(pod.name)) {
            assert.ok(Date.now() < deadline, "neon-control did not begin to put the compute to sleep");
            await sleep(100);
          }
          assert.ok(await markedStopping(), "the compute taken off its Service is not recorded stopping");
          await untilUnrouted(pod.name);
          const { client, connected: through } = connecting();
          try {
            await untilWakeWaits(8000);
            await kube.remove(slice);
            assert.equal(await through, true);
            const served = await client.query<{ address: string }>("select host(inet_server_addr()) as address");
            assert.equal(served.rows[0]?.address, pod.ip, "served by the compute's pod, kept awake");
            assert.equal((await runningCompute()).name, pod.name);
            assert.equal((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas, 1);
            assert.ok(await serving(pod.name), "the compute's pod is its Service's again");
            assert.ok(!(await markedStopping()), "the compute is recorded stopping still");
            assert.deepEqual((await client.query<{ one: number }>("select 1 as one")).rows, [{ one: 1 }]);
          } finally {
            await client.end().catch(() => {});
          }
          // Given up as it counted the wake, not as it waited on the slice past its patience.
          assert.deepEqual((await controlLogs()).filter((line) => line.includes("its EndpointSlices list its pods taken off it")), []);
        } finally {
          await kube.remove(slice);
        }
      });

      test("keeps a compute awake while a client's idle session holds an advisory lock, and puts it to sleep once that ends", async () => {
        await suspendingAfter(60);
        const holder = new pg.Client({ connectionString: databaseUrl, connectionTimeoutMillis: 60_000 });
        holder.on("error", () => {});
        await holder.connect();
        try {
          await holder.query("select pg_advisory_lock(42)");
          // Idle well past its minute, and two of neon-control's rounds.
          await sleep(150_000);
          assert.equal((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas, 1);
        } finally {
          await holder.end();
        }
        const deadline = Date.now() + 240_000;
        while ((await kube.get<V1Deployment>(COMPUTE_DEPLOYMENT))?.spec?.replicas !== 0) {
          assert.ok(Date.now() < deadline, "neon-control did not put the compute to sleep once the session ended");
          await sleep(1000);
        }
      });
    });

    describe("the analytics lake", () => {
      const KEY = { projectKey: "-kube-stack-test", sessionId: "33333333-3333-4333-8333-333333333333" };
      const entry = (n: number) => ({ type: "user", uuid: `kube-stack-${n}`, timestamp: new Date(1790000000000 + n).toISOString(), message: { role: "user", content: `entry ${n}` } });
      const sourceCount = async () => {
        const [counted] = await query<{ n: number }>("select count(*)::int as n from claude_sessions.entries");
        assert.ok(counted);
        return counted.n;
      };
      const lakeCounts = async () => {
        const [counts] = await lakeQuery("select count(*) as n, count(distinct seq) as seqs from claude.entries");
        assert.ok(counts);
        return counts;
      };

      test("loads what alasio's stores hold once it is told they wrote it", async () => {
        const store = new NeonSessionStore(pool);
        await store.append(KEY, Array.from({ length: 50 }, (_, n) => entry(n)));
        const rollouts = new NeonRolloutStore(pool);
        const line = `${JSON.stringify({ timestamp: new Date().toISOString(), type: "session_meta", payload: { id: "thread-k" } })}\n`;
        await rollouts.save(
          { name: "rollout-kube.jsonl", path: "sessions/rollout-kube.jsonl", threadId: "thread-k", rolloutId: "thread-k", historyBase: null, size: Buffer.byteLength(line), headDigest: "h", modifiedMs: Date.now() },
          { start: 0, bytes: Buffer.from(line) },
        );
        await wakeLake();
        const expected = await sourceCount();
        await untilLoaded(async () => Number((await lakeCounts())["n"]) === expected, `held all ${expected} entries`);
        const lines = await lakeQuery("select type, thread_id from codex.lines where thread_id = 'thread-k'");
        assert.deepEqual(lines, [{ type: "session_meta", thread_id: "thread-k" }]);
      });

      test("keeps every entry exactly once through its loader being killed mid-load", async () => {
        await new NeonSessionStore(pool).append(KEY, Array.from({ length: 20_000 }, (_, n) => entry(1000 + n)));
        // Woken, and loading: killed then, its record untold, it is woken again and loads anew.
        await untilLoading();
        await kube.kill(NAMESPACE, await podOf("lake-loader"));
        await kube.awaitReady([LOADER], "5 minutes");
        const expected = await sourceCount();
        await untilLoaded(async () => {
          const { n, seqs } = await lakeCounts();
          return Number(n) === expected && Number(seqs) === expected;
        }, `held each of ${expected} entries exactly once`);
      });

      /** A client of main's read replica, connected, which wakes it where it sleeps. */
      const replicaClient = async (): Promise<pg.Client> => {
        const url = new URL(databaseUrl);
        url.searchParams.set("options", `endpoint=${replicaId(MAIN)}`);
        const replica = new pg.Client({ connectionString: url.toString(), connectionTimeoutMillis: 60_000 });
        replica.on("error", () => {});
        await replica.connect();
        return replica;
      };

      /** What the replica says of its replay, and main of what it has flushed, as a failure says them. */
      const replayState = async (replica: pg.Client): Promise<string> => {
        const [flushed] = await query<{ lsn: string }>("select pg_current_wal_flush_lsn()::text as lsn");
        const { rows } = await replica.query(
          `select pg_last_wal_receive_lsn()::text as received, pg_last_wal_replay_lsn()::text as replayed,
            (select json_agg(json_build_object('process', backend_type, 'waits on', concat_ws(':', wait_event_type, wait_event)))
              from pg_stat_activity where backend_type in ('startup', 'walreceiver')) as processes`,
        ).catch((error: unknown) => ({ rows: [{ unanswered: String(error) }] }));
        return `main flushed ${flushed?.lsn}; the replica ${JSON.stringify(rows[0])}`;
      };

      test("keeps every entry exactly once through a pageserver killed mid-load", async () => {
        await new NeonSessionStore(pool).append(KEY, Array.from({ length: 20_000 }, (_, n) => entry(30_000 + n)));
        await untilLoading();
        await kube.kill(NAMESPACE, await podOf("neon-pageserver"));
        await kube.awaitReady([ref("StatefulSet", neonName("pageserver"), NAMESPACE)], "5 minutes");
        const expected = await sourceCount();
        await untilLoaded(async () => {
          const { n, seqs } = await lakeCounts();
          return Number(n) === expected && Number(seqs) === expected;
        }, `held each of ${expected} entries exactly once`);
        // And main's read replica replays past what main has flushed, within the 150 s its compute waits for an answer
        // from the pageserver it asked before it connects anew (neon.pageserver_response_disconnect_timeout): a replay
        // that asked the pageserver killed may wait that long, longer than a replica undisturbed is given below.
        const replica = await replicaClient();
        try {
          const [flushed] = await query<{ lsn: string }>("select pg_current_wal_flush_lsn()::text as lsn");
          const deadline = Date.now() + 180_000;
          while (!(await replica.query("select pg_last_wal_replay_lsn() >= $1::pg_lsn as past", [flushed?.lsn]).then(({ rows }) => rows[0]?.past === true, () => false))) {
            if (Date.now() >= deadline) assert.fail(`the replica did not replay past ${flushed?.lsn} once the pageserver was back: ${await replayState(replica)}`);
            await sleep(1000);
          }
        } finally {
          await replica.end().catch(() => {});
        }
      });

      test("loads through main's read replica, which replays main's writes and takes none", async () => {
        const replica = await replicaClient();
        try {
          assert.deepEqual((await replica.query("select pg_is_in_recovery() as recovering")).rows, [{ recovering: true }]);
          await query("create table replayed (id int primary key)");
          await query("insert into replayed values (1)");
          const deadline = Date.now() + 60_000;
          while (!(await replica.query("select count(*)::int as n from replayed").then(({ rows }) => rows[0]?.n === 1, () => false))) {
            if (Date.now() >= deadline) assert.fail(`the replica did not replay main's write: ${await replayState(replica)}`);
            await sleep(1000);
          }
          await assert.rejects(replica.query("insert into replayed values (2)"), /read-only transaction/u);
        } finally {
          await replica.end().catch(() => {});
        }
        // The lake's loader reads it: put to sleep, it is woken by the loader's next load, which loads all.
        const deployment = ref("Deployment", REPLICA_NAME, NAMESPACE);
        await kube.patch(deployment, { spec: { replicas: 0 } });
        const labels = (await kube.get<V1Deployment>(deployment))?.spec?.selector.matchLabels ?? {};
        const stopping = Date.now() + 120_000;
        while ((await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(labels) })).length > 0) {
          assert.ok(Date.now() < stopping, "the replica did not stop");
          await sleep(1000);
        }
        await new NeonSessionStore(pool).append(KEY, [entry(60_000)]);
        await wakeLake();
        const expected = await sourceCount();
        await untilLoaded(async () => Number((await lakeCounts())["n"]) === expected, `held all ${expected} entries, read on the replica woken`);
        assert.equal((await kube.get<V1Deployment>(deployment))?.spec?.replicas, 1);
        // neon-control measures how far behind main it is, while both are awake: as it answers
        // alasio status, and as the replica that leads serves it at its next round.
        const control = await kube.runningPod(NAMESPACE, neonName("control"));
        const measuring = Date.now() + 120_000;
        for (;;) {
          const answered = await inside(control, "GET", "http://127.0.0.1:8080/computes", "admin");
          const lag = (JSON.parse(answered) as { computes: { id: string; lagBytes?: number | null }[] }).computes.find(({ id }) => id === replicaId(MAIN))?.lagBytes;
          const metrics = await inside(control, "GET", "http://127.0.0.1:8080/metrics", "admin");
          const served = metrics.split("\n").find((line) => line.startsWith(`neon_control_replica_lag_bytes{compute="${replicaId(MAIN)}"} `));
          if (typeof lag === "number" && served) {
            // A real distance, in bytes of WAL, far under what the alert fires at.
            for (const bytes of [lag, Number(served.split(" ")[1])]) assert.ok(Number.isInteger(bytes) && bytes >= 0 && bytes < 256 * 1024 * 1024, `${answered}\n${served}`);
            break;
          }
          assert.ok(Date.now() < measuring, `neon-control did not measure the replica's lag: ${answered}\n${served}`);
          await sleep(5000);
        }
      });

      test("answers queries read-only", async () => {
        await assert.rejects(lakeQuery("delete from claude.entries"), /read-only|read only/iu);
      });

      test("its role reads none of alasio's data but what it is granted, and is no superuser's member", async () => {
        assert.deepEqual(await query("select count(*)::int as n from pg_auth_members where member = 'lake'::regrole"), [{ n: 0 }]);
      });
    });
  });
}
