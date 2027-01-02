/**
 * A Kubernetes API server in memory, over HTTPS, for the tests of alasio's command line:
 * the endpoints its KubeApi (../../src/kube/api.ts) calls. It keeps objects by their path,
 * takes server-side applies and merge patches, refusing a RuntimeClass's handler changed
 * as the API server does, lists by label and field selectors, deletes (a namespace with
 * what is in it), serves pods' logs, runs commands in containers over a websocket, as the
 * API server's exec does (channel protocol v4), with what the test answers, and forwards
 * a pod's port, as its port-forward does, to a port of the loopback the test names. It
 * records every change, in order, every command, and every forward.
 *
 * Its controllers are make-believe: what is applied is at once as the cluster would make
 * it once it runs (a CRD established, a Job complete, a workload rolled out with a ready
 * pod, a DaemonSet's of its revision, or none once scaled to none, a deleted claim's volume reclaimed), unless the test says an object is stuck (its
 * pods wait on an image pull the cluster warns about, its data is never deleted, or, a
 * Job's, it runs on) or, for a Job, fails.
 */
import { createHash } from "node:crypto";
import { once } from "node:events";
import { type IncomingMessage, ServerResponse } from "node:http";
import { createServer } from "node:https";
import { type AddressInfo, connect } from "node:net";
import type { Duplex } from "node:stream";
import { buffer } from "node:stream/consumers";

import { KubeConfig } from "@kubernetes/client-node";

import { harnessPoolPodPolicyName, POLICY_PROBE_ANNOTATION, POLICY_PROBE_POD_ANNOTATION, POLICY_REVISION_ANNOTATION, type PolicyProbe, probeRefusal } from "../../src/manifests/admission.ts";

/** The fake's certificate, for 127.0.0.1, and its key: made once for these tests, valid for a century. */
export const CERTIFICATE = `-----BEGIN CERTIFICATE-----
MIIBkDCCATagAwIBAgIUXXWRzs0lXBHSGKq+4GuCxbqU8HowCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJZmFrZS1rdWJlMCAXDTI2MTAwNDIyNDI0OFoYDzIxMjYwOTEw
MjI0MjQ4WjAUMRIwEAYDVQQDDAlmYWtlLWt1YmUwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAARQZY7mJ3e6xwwwhvDIezBAp1HX1MJ3TkSTLQIn6KoYEux2yKdaN5mf
HmoLRMPnci6D99PDS1kWI7FWqIMLSwAfo2QwYjAdBgNVHQ4EFgQURLvsbWTusq5r
M2Mu2Y6y/PN+htswHwYDVR0jBBgwFoAURLvsbWTusq5rM2Mu2Y6y/PN+htswDwYD
VR0TAQH/BAUwAwEB/zAPBgNVHREECDAGhwR/AAABMAoGCCqGSM49BAMCA0gAMEUC
IQCc9dNZK0gCNL0F2e89EdhrN1QJsWuzhl4juoHu3PFupQIgJayufCuSgCVP3iWe
uDYOYuBAM67egFYesQBlI/kATew=
-----END CERTIFICATE-----
`;

const KEY = `-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgk1jTSvrNN+BAmhWZ
MI84d0cDA0ZvFIbPgxBZpnpSM3mhRANCAARQZY7mJ3e6xwwwhvDIezBAp1HX1MJ3
TkSTLQIn6KoYEux2yKdaN5mfHmoLRMPnci6D99PDS1kWI7FWqIMLSwAf
-----END PRIVATE KEY-----
`;

/** The bearer token the fake takes, and refuses requests without. */
export const TOKEN = "fake-kube-token";

/** How long a controller takes to let go of what it finalizes once it is deleted. */
const FINALIZE_MS = 50;

export type KubeObject = Record<string, unknown> & {
  apiVersion: string;
  kind: string;
  metadata: Record<string, unknown> & { name: string; namespace?: string; labels?: Record<string, string>; generation?: number };
  spec?: Record<string, unknown>;
  status?: Record<string, unknown>;
};

/** What a manager owns of an object, as its managedFields say it, under spec alone. */
interface ManagedFields {
  readonly manager: string;
  readonly operation: string;
  readonly fieldsV1: { readonly "f:spec"?: Readonly<Record<string, object>> };
}

/** A change the fake was asked for: its method, its path, and the content type and query of a patch. */
export interface KubeChange {
  readonly method: string;
  readonly path: string;
  readonly contentType?: string;
  readonly query: URLSearchParams;
  /** What a PATCH sent, parsed. */
  readonly body?: unknown;
}

/** What the fake answers a request with as one too busy to serve it: its status, and the Retry-After it says, in seconds, where it says one. */
export interface KubeBusy {
  readonly status: number;
  readonly retryAfter?: number;
  /** Whether it did what was asked first, as an API server that committed a change behind its own timeout does, answering the status after. */
  readonly committed?: boolean;
}

/** A command run in a container, as it was asked for. */
export interface KubeExec {
  readonly namespace: string;
  readonly pod: string;
  readonly container: string;
  readonly command: readonly string[];
  readonly tty: boolean;
}

/** A port of a pod a connection was forwarded to. */
export interface KubeForward {
  readonly namespace: string;
  readonly pod: string;
  readonly port: number;
}

/** A probe of a policy of pods the fake answered: the policy, the revision it answered at (null for none), and how many changes had been made then. */
export interface KubeProbe {
  readonly policy: string;
  readonly revision: string | null;
  readonly after: number;
}

/** What a command run in a container came to. */
export interface KubeExecResult {
  readonly exitCode: number;
  readonly stdout?: string;
  readonly stderr?: string;
}

export interface FakeKube {
  /** Its URL, https://127.0.0.1:PORT. */
  readonly server: string;
  readonly port: number;
  /** A kubeconfig that reaches it, context `fake`. */
  readonly kubeconfig: string;
  /** Its objects, by path. */
  readonly objects: Map<string, KubeObject>;
  readonly changes: KubeChange[];
  /** Told of each change as it is asked for, before it is answered, where a test says. */
  onChange?: ((change: KubeChange) => void) | undefined;
  /** Names of workloads whose pods never run, of volumes whose data cannot be deleted, and of Jobs that run on until the test says they completed. */
  readonly stuck: Set<string>;
  /** What a workload's pod's init container says as it ends, its termination message, by `<workload>/<container>`; one it says nothing of has not ended. */
  readonly said: Map<string, string>;
  readonly failing: Set<string>;
  /** What a pod logs, by its name, or a container of it, by `<pod>/<container>`; its last `tailLines` lines alone where a read asks so. */
  readonly logs: Map<string, string>;
  /** The queries of the reads of pods' logs, in order. */
  readonly logReads: URLSearchParams[];
  /**
   * The controllers that let go of what they finalize, by their finalizer: the path of the
   * workload that does, which lets go of an object it finalizes a moment (FINALIZE_MS)
   * after it is asked to delete it, if the workload is there then. An object with another
   * finalizer, or whose controller is gone by then, stays, being deleted.
   */
  readonly finalizers: Map<string, string>;
  /** The paths it refuses to read, as a kubeconfig's rights may not reach them: 403. */
  readonly forbidden: Set<string>;
  /**
   * What it answers the next requests of `<METHOD> <path>` with before it serves them, as an API
   * server too busy to, or timed out, answers: a status each, with a Retry-After where given, the
   * first first, each once.
   */
  readonly busy: Map<string, KubeBusy[]>;
  /** The requests, by `<METHOD> <path>`, it takes and never answers, as an API server that hangs. */
  readonly unanswered: Set<string>;
  /**
   * The pods, by `<namespace>/<name>`, their node's kubelet does not serve yet, as one started
   * anew has not taken them back: it lists every other pod bound to it, and answers an exec of
   * one of these 404.
   */
  readonly unserved: Set<string>;
  /** What each node's kubelet says of its configuration (/configz), by node; one it says nothing of answers 404. */
  readonly kubeletConfigs: Map<string, object>;
  /** What each node's kubelet measures of it (/stats/summary), by node; one it says nothing of answers 404. */
  readonly nodeStats: Map<string, object>;
  /** The nodes whose kubelet's configuration was read, in order. */
  readonly kubeletConfigReads: string[];
  readonly execs: KubeExec[];
  /** How the test answers a command run in a container; exit 0, saying nothing, unless it says. */
  onExec: (exec: KubeExec) => KubeExecResult;
  /** Whether a workload's pod requests what its template's containers do, as room is weighed of it; none unless the test asks. */
  podsRequest: boolean;
  readonly forwards: KubeForward[];
  /** Where a pod's port leads, by `<pod>:<port>`: a port of the loopback, which a forward of it connects to. */
  readonly forwarded: Map<string, number>;
  /** The object at `path`. */
  readonly get: (path: string) => KubeObject | undefined;
  /** Puts `object` at the path its kind (`plural`) and names make. */
  readonly put: (plural: string, object: KubeObject) => void;
  /**
   * The policies of pods that answer as many probes (POLICY_PROBE_ANNOTATION) as each says at the
   * revision applied before theirs, or as none where there was none, by name, as the API server
   * holds pods to a policy only a moment after it is applied. Every other answers at its own.
   */
  readonly policyLag: Map<string, number>;
  /** The probes of policies of pods it answered, in order. */
  readonly probes: KubeProbe[];
  /** Takes the object at `path` away, as one gone without a request of the test's, a pod a scale-in ended say. */
  readonly drop: (path: string) => void;
  readonly close: () => Promise<void>;
}

/** The path of an object of `plural` in `apiPath`, in `namespace` unless it is cluster-scoped. */
function pathOf(apiPath: string, plural: string, namespace: string | undefined, name: string): string {
  return namespace ? `${apiPath}/namespaces/${namespace}/${plural}/${name}` : `${apiPath}/${plural}/${name}`;
}

/** A request's path, read: its API's path, the resource's plural, namespace and name, and a subresource. */
function parse(path: string): { api: string; plural: string; namespace?: string; name?: string; sub?: string } | null {
  const segments = path.split("/").filter(Boolean);
  const apiLength = segments[0] === "api" ? 2 : segments[0] === "apis" ? 3 : 0;
  if (apiLength === 0) return null;
  const api = `/${segments.slice(0, apiLength).join("/")}`;
  const rest = segments.slice(apiLength);
  if (rest[0] === "namespaces" && rest.length >= 3) {
    return { api, namespace: rest[1] ?? "", plural: rest[2] ?? "", ...(rest[3] ? { name: rest[3] } : {}), ...(rest[4] ? { sub: rest[4] } : {}) };
  }
  return { api, plural: rest[0] ?? "", ...(rest[1] ? { name: rest[1] } : {}) };
}

/** Whether `labels` carry every `key=value` of `selector`, and every bare `key` of it, of any value, and none of its `!key`. */
function selects(selector: string | null, labels: Readonly<Record<string, string>> | undefined): boolean {
  if (!selector) return true;
  return selector.split(",").every((pair) => {
    if (pair.startsWith("!")) return labels?.[pair.slice(1)] === undefined;
    if (!pair.includes("=")) return labels?.[pair] !== undefined;
    const [key = "", value = ""] = pair.split("=");
    return labels?.[key] === value;
  });
}

/** Whether `object` has every `path=value` of the field `selector` (dotted paths). */
function fields(selector: string | null, object: KubeObject): boolean {
  if (!selector) return true;
  return selector.split(",").every((pair) => {
    const [path = "", value = ""] = pair.split("=");
    const found = path.split(".").reduce<unknown>((at, key) => (typeof at === "object" && at !== null ? (at as Record<string, unknown>)[key] : undefined), object);
    return found === value;
  });
}

/** `patch` merged into `target`, as a JSON merge patch (RFC 7386) is. */
function merged(target: unknown, patch: unknown): unknown {
  if (typeof patch !== "object" || patch === null || Array.isArray(patch)) return patch;
  const result: Record<string, unknown> = typeof target === "object" && target !== null && !Array.isArray(target) ? { ...(target as Record<string, unknown>) } : {};
  for (const [key, value] of Object.entries(patch)) {
    if (value === null) delete result[key];
    else result[key] = merged(result[key], value);
  }
  return result;
}

const json = (response: ServerResponse, status: number, body: unknown): void => {
  response.writeHead(status, { "Content-Type": "application/json" });
  response.end(JSON.stringify(body));
};

const refuse = (response: ServerResponse, status: number, message: string): void =>
  json(response, status, { kind: "Status", apiVersion: "v1", status: "Failure", message, code: status });

/** A websocket's binary frame of `payload`, unmasked, as a server sends one. */
function frame(payload: Buffer): Buffer {
  const length = payload.length;
  const header = length < 126
    ? Buffer.from([0x82, length])
    : length < 65536
    ? Buffer.from([0x82, 126, length >> 8, length & 0xff])
    : Buffer.concat([Buffer.from([0x82, 127]), Buffer.from(BigInt(length).toString(16).padStart(16, "0"), "hex")]);
  return Buffer.concat([header, payload]);
}

/**
 * The payloads of the websocket frames at the start of `data`, a client's, which masks
 * them, and what is left of it, a frame not yet whole; null for a closing frame.
 */
function clientFrames(data: Buffer): { payloads: (Buffer | null)[]; rest: Buffer } {
  const payloads: (Buffer | null)[] = [];
  let at = 0;
  while (data.length - at >= 2) {
    const opcode = (data[at] ?? 0) & 0x0f;
    const short = (data[at + 1] ?? 0) & 0x7f;
    const lengthBytes = short === 126 ? 2 : short === 127 ? 8 : 0;
    const start = at + 2 + lengthBytes + 4;
    if (data.length < start) break;
    const length = short === 126 ? data.readUInt16BE(at + 2) : short === 127 ? Number(data.readBigUInt64BE(at + 2)) : short;
    if (data.length < start + length) break;
    const mask = data.subarray(start - 4, start);
    const payload = Buffer.from(data.subarray(start, start + length).map((byte, index) => byte ^ (mask[index % 4] ?? 0)));
    payloads.push(opcode === 0x8 ? null : payload);
    at = start + length;
  }
  return { payloads, rest: data.subarray(at) };
}

/** A frame of `channel` (1 stdout, 2 stderr, 3 the exec's status), as the exec protocol has it. */
const channel = (number: number, content: string): Buffer => frame(Buffer.concat([Buffer.from([number]), Buffer.from(content)]));

/** The exec's status, as the API server reports a command's exit. */
const execStatus = (exitCode: number): string =>
  JSON.stringify(
    exitCode === 0
      ? { status: "Success" }
      : { status: "Failure", reason: "NonZeroExitCode", message: `command terminated with non-zero exit code: ${exitCode}`, details: { causes: [{ reason: "ExitCode", message: String(exitCode) }] } },
  );

/** Serves a fake Kubernetes API on the loopback, until `close`. */
export async function serveFakeKube(): Promise<FakeKube> {
  const objects = new Map<string, KubeObject>();
  const changes: KubeChange[] = [];
  const stuck = new Set<string>();
  const said = new Map<string, string>();
  const failing = new Set<string>();
  const logs = new Map<string, string>();
  const logReads: URLSearchParams[] = [];
  const finalizers = new Map<string, string>();
  const forbidden = new Set<string>();
  const busy = new Map<string, KubeBusy[]>();
  const unanswered = new Set<string>();
  const unserved = new Set<string>();
  const kubeletConfigs = new Map<string, object>();
  const nodeStats = new Map<string, object>();
  const kubeletConfigReads: string[] = [];
  const execs: KubeExec[] = [];
  const forwards: KubeForward[] = [];
  const forwarded = new Map<string, number>();
  const policyLag = new Map<string, number>();
  const probes: KubeProbe[] = [];
  /** The revision of each policy of pods before the one applied last, by name. */
  const revisionsBefore = new Map<string, string>();
  let version = 0;

  const put = (plural: string, object: KubeObject): void => {
    const api = object.apiVersion === "v1" ? "/api/v1" : `/apis/${object.apiVersion}`;
    objects.set(pathOf(api, plural, object.metadata.namespace, object.metadata.name), object);
  };

  /** What the cluster would make of `object` once it runs, or fails to. */
  const settle = (object: KubeObject): void => {
    const { name, namespace, generation = 1 } = object.metadata;
    const condition = (type: string, reason = type) => ({ type, status: "True", reason, message: "" });
    if (object.kind === "CustomResourceDefinition") object.status = { conditions: [condition("Established")] };
    // A pod made of the command line's own runs, on the cluster's one node, its readiness as the pod says.
    if (object.kind === "Pod" && object.status === undefined) {
      const containers = (object.spec?.["containers"] as { name: string; image: string; readinessProbe?: unknown }[] | undefined) ?? [];
      object.spec = { ...object.spec, nodeName: "machine" };
      object.status = {
        phase: "Running",
        conditions: [{ type: "Ready", status: containers.some(({ readinessProbe }) => readinessProbe !== undefined) ? "False" : "True" }],
        containerStatuses: containers.map(({ name: container, image }) => ({ name: container, ready: false, restartCount: 0, image, imageID: "", state: { running: {} } })),
      };
    }
    // A Job stuck runs on, its pod not yet ended, until the test says it completed.
    if (object.kind === "Job" && stuck.has(name)) {
      object.status = { active: 1 };
      return;
    }
    if (object.kind === "Job") {
      const failed = failing.has(name);
      object.status = { conditions: [failed ? { ...condition("Failed", "BackoffLimitExceeded"), message: "Job has reached the specified backoff limit" } : condition("Complete")] };
      // Its pod, which ran, as its Job's: what it logged is the test's to say.
      const template = object.spec?.["template"] as { metadata?: { labels?: Record<string, string> }; spec?: { containers?: { name: string; image: string }[] } } | undefined;
      put("pods", {
        apiVersion: "v1",
        kind: "Pod",
        metadata: { name: `${name}-0`, ...(namespace ? { namespace } : {}), labels: { ...template?.metadata?.labels, "batch.kubernetes.io/job-name": name }, creationTimestamp: new Date().toISOString() },
        status: {
          phase: failed ? "Failed" : "Succeeded",
          containerStatuses: (template?.spec?.containers ?? []).map(({ name: container, image }) => ({
            name: container,
            ready: false,
            restartCount: 0,
            image,
            imageID: "",
            state: { terminated: { exitCode: failed ? 1 : 0, reason: failed ? "Error" : "Completed" } },
          })),
        },
      });
    }
    if (object.kind !== "Deployment" && object.kind !== "StatefulSet" && object.kind !== "DaemonSet") return;
    const replicas = (object.spec?.["replicas"] as number | undefined) ?? 1;
    const blocked = stuck.has(name);
    // A DaemonSet's pod is on the cluster's one node.
    object.status = object.kind === "DaemonSet"
      ? { observedGeneration: generation, desiredNumberScheduled: 1, updatedNumberScheduled: 1, numberReady: blocked ? 0 : 1 }
      : {
        observedGeneration: generation,
        replicas,
        updatedReplicas: replicas,
        availableReplicas: blocked ? 0 : replicas,
        readyReplicas: blocked ? 0 : replicas,
      };
    const template = object.spec?.["template"] as
      | { metadata?: { labels?: Record<string, string> }; spec?: { containers?: { name: string; image: string; resources?: unknown }[]; initContainers?: { name: string; image: string }[] } }
      | undefined;
    const container = template?.spec?.containers?.[0];
    const pod = `${name}-0`;
    // Of no replicas, it has no pod.
    if (replicas === 0 && object.kind !== "DaemonSet") return void objects.delete(pathOf("/api/v1", "pods", namespace, pod));
    // Its init containers ended as the test says they do.
    const initContainerStatuses = (template?.spec?.initContainers ?? []).flatMap(({ name: initName, image }) => {
      const message = said.get(`${name}/${initName}`);
      return message === undefined ? [] : [{ name: initName, ready: false, restartCount: 0, image, imageID: "", state: { terminated: { exitCode: 0, reason: "Completed", message } } }];
    });
    // A DaemonSet's revision, its pods labelled with its hash, as its controller labels them; and the cluster's one node its pod
    // is on, Ready, where the test has not said what it is.
    const revision = object.kind === "DaemonSet" ? { "controller-revision-hash": `${name}-${generation}` } : {};
    if (object.kind === "DaemonSet") {
      if (!objects.has("/api/v1/nodes/machine")) put("nodes", { apiVersion: "v1", kind: "Node", metadata: { name: "machine" }, status: { conditions: [{ type: "Ready", status: "True" }] } });
      put("controllerrevisions", {
        apiVersion: "apps/v1",
        kind: "ControllerRevision",
        metadata: { name: `${name}-${generation}`, ...(namespace ? { namespace } : {}), labels: { ...template?.metadata?.labels, ...revision }, ownerReferences: [{ uid: object.metadata["uid"] }] },
        revision: generation,
      });
    }
    put("pods", {
      apiVersion: "v1",
      kind: "Pod",
      metadata: { name: pod, ...(namespace ? { namespace } : {}), labels: { ...template?.metadata?.labels, ...revision }, creationTimestamp: new Date().toISOString() },
      // On the cluster's one node, a pod stuck pulling its image as one that runs is.
      // Requesting what its template's containers request, where the test asks, as the scheduler counts what it holds of its node.
      spec: { nodeName: "machine", ...(fake.podsRequest ? { containers: (template?.spec?.containers ?? []).map(({ name: container, resources }) => ({ name: container, ...(resources ? { resources } : {}) })) } : {}) },
      status: blocked
        ? {
          phase: "Pending",
          conditions: [{ type: "Ready", status: "False" }],
          containerStatuses: [{ name: container?.name ?? "main", ready: false, restartCount: 0, image: container?.image ?? "", imageID: "", state: { waiting: { reason: "ImagePullBackOff", message: `Back-off pulling image "${container?.image}"` } } }],
        }
        : {
          phase: "Running",
          conditions: [{ type: "Ready", status: "True" }],
          ...(initContainerStatuses.length > 0 ? { initContainerStatuses } : {}),
          containerStatuses: [{ name: container?.name ?? "main", ready: true, restartCount: 0, image: container?.image ?? "", imageID: "", state: { running: {} } }],
        },
    });
    if (blocked) {
      put("events", {
        apiVersion: "v1",
        kind: "Event",
        metadata: { name: `${pod}.warning`, ...(namespace ? { namespace } : {}) },
        type: "Warning",
        reason: "Failed",
        message: `Failed to pull image "${container?.image}": not found`,
        involvedObject: { kind: "Pod", name: pod, namespace },
        lastTimestamp: new Date().toISOString(),
      });
    }
  };

  /**
   * Reclaims the volumes bound to `claim`, which is deleted: a retained one is released,
   * and another deleted, as its CSI driver does while the driver and the volume's class
   * are there; it stays released without them, or when it is stuck, which the cluster
   * warns about.
   */
  const reclaim = (claim: KubeObject): void => {
    for (const [path, volume] of [...objects]) {
      const spec: { claimRef?: { namespace?: string; name?: string }; persistentVolumeReclaimPolicy?: string; storageClassName?: string; csi?: { driver?: string } } = volume.spec ?? {};
      if (volume.kind !== "PersistentVolume" || spec.claimRef?.namespace !== claim.metadata.namespace || spec.claimRef?.name !== claim.metadata.name) continue;
      const { name } = volume.metadata;
      const deletable = objects.has(`/apis/storage.k8s.io/v1/csidrivers/${spec.csi?.driver}`) && objects.has(`/apis/storage.k8s.io/v1/storageclasses/${spec.storageClassName}`);
      if (spec.persistentVolumeReclaimPolicy !== "Retain" && deletable && !stuck.has(name)) {
        objects.delete(path);
        continue;
      }
      volume.status = { phase: "Released" };
      if (stuck.has(name)) {
        put("events", {
          apiVersion: "v1",
          kind: "Event",
          metadata: { name: `${name}.warning`, namespace: "default" },
          type: "Warning",
          reason: "VolumeFailedDelete",
          message: `rpc error: code = Unknown desc = could not delete the data of ${name}`,
          involvedObject: { kind: "PersistentVolume", name },
          lastTimestamp: new Date().toISOString(),
        });
      }
    }
  };

  /** Deletes the object at `path`, and what is in it or of it: a namespace's objects, a workload's pods; the volumes of a claim deleted are reclaimed. */
  const remove = (path: string, object: KubeObject): void => {
    objects.delete(path);
    const { name, namespace } = object.metadata;
    const gone = [object];
    for (const [other, each] of [...objects]) {
      const inside = object.kind === "Namespace" && each.metadata.namespace === name;
      const owned = (each.kind === "Pod" && each.metadata.namespace === namespace && each.metadata.name.startsWith(`${name}-`)) ||
        ((each.metadata["ownerReferences"] as { uid?: unknown }[] | undefined) ?? []).some(({ uid }) => uid === object.metadata["uid"]);
      if (inside || owned) {
        objects.delete(other);
        gone.push(each);
      }
    }
    for (const each of gone) if (each.kind === "PersistentVolumeClaim") reclaim(each);
  };

  /** Deletes what has been deleted for a moment that its controllers, which are there, let go of. */
  const finalize = (): void => {
    for (const [path, object] of [...objects]) {
      const since = object.metadata["deletionTimestamp"] as string | undefined;
      const held = (object.metadata["finalizers"] as string[] | undefined) ?? [];
      if (since && Date.now() - Date.parse(since) >= FINALIZE_MS && held.every((finalizer) => objects.has(finalizers.get(finalizer) ?? ""))) remove(path, object);
    }
  };

  const handle = (request: IncomingMessage, body: Buffer, response: ServerResponse): void => {
    if (request.headers.authorization !== `Bearer ${TOKEN}`) return refuse(response, 401, "Unauthorized");
    const url = new URL(request.url ?? "/", "https://fake");
    const method = request.method ?? "GET";
    const target = parse(url.pathname);
    if (!target) return refuse(response, 404, `the server could not find the requested resource (${url.pathname})`);
    const path = url.pathname;
    // Held open, until its client gives up on it or the fake closes.
    if (unanswered.has(`${method} ${path}`)) return;
    const answered = busy.get(`${method} ${path}`)?.shift();
    // Done first, its own answer to no one, where it was committed behind the timeout.
    if (answered?.committed) handle(request, body, new ServerResponse(request));
    if (answered) {
      if (answered.retryAfter !== undefined) response.setHeader("Retry-After", String(answered.retryAfter));
      return refuse(response, answered.status, "Timeout: request did not complete within requested timeout - context deadline exceeded");
    }
    if (method === "GET" && forbidden.has(path)) return refuse(response, 403, `${target.plural} is forbidden`);
    // A node's kubelet's own pods, through the API server's proxy of it.
    const kubelet = /^\/api\/v1\/nodes\/([^/]+)\/proxy\/pods$/u.exec(path);
    const configz = /^\/api\/v1\/nodes\/([^/]+)\/proxy\/configz$/u.exec(path);
    if (method === "GET" && configz) {
      kubeletConfigReads.push(configz[1] ?? "");
      const config = kubeletConfigs.get(configz[1] ?? "");
      return config === undefined ? refuse(response, 404, "the server could not find the requested resource") : json(response, 200, { kubeletconfig: config });
    }
    const summary = /^\/api\/v1\/nodes\/([^/]+)\/proxy\/stats\/summary$/u.exec(path);
    if (method === "GET" && summary) {
      const stats = nodeStats.get(summary[1] ?? "");
      return stats === undefined ? refuse(response, 404, "the server could not find the requested resource") : json(response, 200, stats);
    }
    if (method === "GET" && kubelet) {
      const items = [...objects.values()].filter((object) =>
        object.kind === "Pod" && (object.spec?.["nodeName"] as string | undefined) === kubelet[1] && !unserved.has(`${object.metadata.namespace}/${object.metadata.name}`)
      );
      return json(response, 200, { kind: "PodList", apiVersion: "v1", metadata: {}, items });
    }
    if (method === "GET" && target.sub === "log") {
      logReads.push(url.searchParams);
      const text = logs.get(`${target.name}/${url.searchParams.get("container")}`) ?? logs.get(target.name ?? "");
      if (text === undefined) return refuse(response, 404, `pods "${target.name}" not found`);
      const tail = url.searchParams.get("tailLines");
      response.writeHead(200, { "Content-Type": "text/plain" });
      return void response.end(tail === null ? text : `${text.trimEnd().split("\n").slice(-Number(tail)).join("\n")}\n`);
    }
    if (method === "GET" && !target.name) {
      const prefix = target.namespace ? `${target.api}/namespaces/${target.namespace}/${target.plural}/` : undefined;
      const items = [...objects]
        .filter(([key, object]) =>
          (prefix ? key.startsWith(prefix) : key.startsWith(`${target.api}/`) && key.split("/").at(-2) === target.plural)
          && selects(url.searchParams.get("labelSelector"), object.metadata.labels)
          && fields(url.searchParams.get("fieldSelector"), object)
        )
        .map(([, { apiVersion: _apiVersion, kind: _kind, ...object }]) => object);
      return json(response, 200, { kind: "List", apiVersion: "v1", metadata: {}, items });
    }
    const existing = objects.get(path);
    if (method === "GET") return existing ? json(response, 200, existing) : refuse(response, 404, `${target.plural} "${target.name}" not found`);
    if (method === "DELETE") {
      changes.push({ method, path, query: url.searchParams });
      if (!existing) return refuse(response, 404, `${target.plural} "${target.name}" not found`);
      if (((existing.metadata["finalizers"] as string[] | undefined) ?? []).length > 0) existing.metadata["deletionTimestamp"] ??= new Date().toISOString();
      else remove(path, existing);
      return json(response, 200, { kind: "Status", apiVersion: "v1", status: "Success" });
    }
    if (method === "PATCH") {
      const contentType = request.headers["content-type"] ?? "";
      // A dry run changes nothing, and is answered as the change would be.
      const dryRun = url.searchParams.get("dryRun") === "All";
      const patch = JSON.parse(body.toString("utf8")) as KubeObject;
      if (!dryRun) {
        const change = { method, path, contentType, query: url.searchParams, body: patch };
        changes.push(change);
        fake.onChange?.(change);
      }
      if (contentType === "application/merge-patch+json" && !existing) return refuse(response, 404, `${target.plural} "${target.name}" not found`);
      // A RuntimeClass's handler cannot change, as the API server's validation has it.
      if (existing?.kind === "RuntimeClass" && patch["handler"] !== undefined && patch["handler"] !== existing["handler"]) {
        return refuse(response, 422, `RuntimeClass.node.k8s.io "${target.name}" is invalid: handler: Invalid value: ${JSON.stringify(patch["handler"])}: field is immutable`);
      }
      // Nor a Job's pod template.
      if (existing?.kind === "Job" && patch.spec?.["template"] !== undefined && JSON.stringify(patch.spec["template"]) !== JSON.stringify(existing.spec?.["template"])) {
        return refuse(response, 422, `Job.batch "${target.name}" is invalid: spec.template: Invalid value: ${JSON.stringify(patch.spec["template"])}: field is immutable`);
      }
      // Nor a StatefulSet's way of managing its pods.
      const policy = (object: KubeObject) => (object.spec?.["podManagementPolicy"] as string | undefined) ?? "OrderedReady";
      if (existing?.kind === "StatefulSet" && patch.spec?.["podManagementPolicy"] !== undefined && policy(patch) !== policy(existing)) {
        return refuse(response, 422, `StatefulSet.apps "${target.name}" is invalid: spec: Forbidden: updates to statefulset spec for fields other than 'replicas', 'ordinals', 'template', 'updateStrategy', 'persistentVolumeClaimRetentionPolicy' and 'minReadySeconds' are forbidden`);
      }
      // A pod that probes a policy of pods refused by the policy that matches it, at its revision, or at the one before while it lags.
      const probed = patch.kind === "Pod" && (patch.metadata["annotations"] as Record<string, string> | undefined)?.[POLICY_PROBE_ANNOTATION] !== undefined
        ? [...objects.values()].find((object) => {
          const probe = (object.metadata["annotations"] as Record<string, string> | undefined)?.[POLICY_PROBE_POD_ANNOTATION];
          if (object.kind !== "ValidatingAdmissionPolicy" || probe === undefined) return false;
          const { namespace, labels } = JSON.parse(probe) as PolicyProbe;
          return namespace === target.namespace && Object.entries(labels).every(([key, value]) => patch.metadata.labels?.[key] === value);
        })
        : undefined;
      if (probed) {
        const name = probed.metadata.name;
        const lag = policyLag.get(name) ?? 0;
        if (lag > 0) policyLag.set(name, lag - 1);
        const revision = lag > 0 ? (revisionsBefore.get(name) ?? null) : ((probed.metadata["annotations"] as Record<string, string>)[POLICY_REVISION_ANNOTATION] ?? null);
        probes.push({ policy: name, revision, after: changes.length });
        if (revision !== null) return refuse(response, 422, `pods "${target.name}" is forbidden: ValidatingAdmissionPolicy '${name}' with binding '${name}' denied request: ${probeRefusal(revision)}`);
      }
      // A harness pool's pod held to its templates by its environment's policy of them, once that is held: the fake makes no pod of a pool's itself, so one it is asked to make is none of them.
      // Each environment's policy holds its own namespace's pods alone, main's or a branch's.
      const branch = target.namespace?.startsWith("alasio-branch-") ? target.namespace.slice("alasio-branch-".length) : null;
      const poolPolicy = patch.kind === "Pod" && (patch.metadata.labels?.["alasio.dev/pool"] ?? "").startsWith("harness-")
        ? [...objects.values()].find((object) => object.kind === "ValidatingAdmissionPolicy" && object.metadata.name === harnessPoolPodPolicyName(branch))
        : undefined;
      if (poolPolicy) {
        return refuse(response, 422, `pods "${target.name}" is forbidden: ValidatingAdmissionPolicy '${poolPolicy.metadata.name}' with binding '${poolPolicy.metadata.name}' denied request: a harness pool's pod is of one of its templates`);
      }
      version += 1;
      const base: KubeObject = existing ?? { ...patch, metadata: { ...patch.metadata, uid: `uid-${version}`, generation: 0, creationTimestamp: new Date().toISOString() } };
      const applied = contentType === "application/apply-patch+yaml";
      const next = (applied ? { ...base, ...patch, spec: { ...base.spec, ...patch.spec }, metadata: { ...base.metadata, ...patch.metadata } } : merged(base, patch)) as KubeObject;
      if (applied) {
        // Server-side apply's ownership, of what is under spec: each applying manager owns
        // the fields it gave last, and one it no longer gives, which no other manager owns,
        // is deleted.
        const manager = url.searchParams.get("fieldManager") ?? "";
        const fields = (object: KubeObject) => Object.keys(object.spec ?? {}).map((key) => `f:${key}`);
        const owners = ((base.metadata["managedFields"] as ManagedFields[] | undefined) ?? []).filter((entry) => entry.manager !== manager);
        const given = fields(patch);
        const before = ((base.metadata["managedFields"] as ManagedFields[] | undefined) ?? []).find((entry) => entry.manager === manager);
        for (const field of Object.keys(before?.fieldsV1["f:spec"] ?? {})) {
          if (!given.includes(field) && !owners.some((entry) => field in (entry.fieldsV1["f:spec"] ?? {}))) delete (next.spec as Record<string, unknown>)[field.slice(2)];
        }
        next.metadata["managedFields"] = [...owners, { manager, operation: "Apply", fieldsV1: { "f:spec": Object.fromEntries(given.map((field) => [field, {}])) } }];
      }
      const specChanged = JSON.stringify(next.spec) !== JSON.stringify(existing?.spec);
      next.metadata = { ...next.metadata, resourceVersion: String(version), generation: (base.metadata.generation ?? 0) + (specChanged || !existing ? 1 : 0) };
      if (dryRun) return json(response, existing ? 200 : 201, next);
      const revisionOf = (object: KubeObject | undefined) => (object?.metadata["annotations"] as Record<string, string> | undefined)?.[POLICY_REVISION_ANNOTATION];
      const before = revisionOf(existing);
      if (next.kind === "ValidatingAdmissionPolicy" && before !== undefined && before !== revisionOf(next)) revisionsBefore.set(next.metadata.name, before);
      settle(next);
      objects.set(path, next);
      return json(response, existing ? 200 : 201, next);
    }
    refuse(response, 405, `${method} is not allowed`);
  };

  const server = createServer({ cert: CERTIFICATE, key: KEY }, (request, response) => {
    buffer(request).then((body) => {
      finalize();
      handle(request, body, response);
    }, (error: unknown) => response.destroy(error as Error));
  });
  /**
   * A port-forward, upgraded to a websocket: what comes on its data channel is sent to the
   * loopback's port the test named, and what that answers back on it, each channel first
   * saying the port, until either end closes.
   */
  const portForward = (namespace: string, pod: string, port: number, socket: Duplex): void => {
    forwards.push({ namespace, pod, port });
    const local = forwarded.get(`${pod}:${port}`);
    const portBytes = Buffer.from([port & 0xff, port >> 8]);
    socket.write(Buffer.concat([frame(Buffer.concat([Buffer.from([0]), portBytes])), frame(Buffer.concat([Buffer.from([1]), portBytes]))]));
    const close = () => socket.end(Buffer.from([0x88, 0]));
    // Of none, ended, what the client sends after read and dropped, so its socket closes once the client's end comes.
    if (local === undefined) return void socket.resume().end(Buffer.concat([channel(1, `no forward of ${pod}:${port}`), Buffer.from([0x88, 0])]));
    const upstream = connect(local, "127.0.0.1");
    upstream.on("data", (chunk: Buffer) => socket.write(frame(Buffer.concat([Buffer.from([0]), chunk]))));
    upstream.on("end", close);
    upstream.on("error", close);
    let pending: Buffer = Buffer.alloc(0);
    socket.on("data", (chunk: Buffer) => {
      const { payloads, rest } = clientFrames(Buffer.concat([pending, chunk]));
      pending = rest;
      for (const payload of payloads) {
        if (payload === null) upstream.end();
        else if (payload[0] === 0 && payload.length > 1) upstream.write(payload.subarray(1));
      }
    });
    socket.on("close", () => upstream.destroy());
  };

  /** An exec or a port-forward, upgraded to a websocket: the command run as the test answers, its output and status sent, and the socket closed. */
  const exec = (request: IncomingMessage, socket: Duplex): void => {
    const url = new URL(request.url ?? "/", "https://fake");
    const target = parse(url.pathname);
    if (request.headers.authorization !== `Bearer ${TOKEN}` || (target?.sub !== "exec" && target?.sub !== "portforward")) {
      return void socket.end("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n");
    }
    // Of a pod its node's kubelet has not taken back, as the kubelet answers.
    if (unserved.has(`${target.namespace}/${target.name}`)) return void socket.end("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n");
    const accept = createHash("sha1").update(`${request.headers["sec-websocket-key"]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`).digest("base64");
    socket.write(
      ["HTTP/1.1 101 Switching Protocols", "Upgrade: websocket", "Connection: Upgrade", `Sec-WebSocket-Accept: ${accept}`, `Sec-WebSocket-Protocol: ${request.headers["sec-websocket-protocol"]}`, "", ""].join("\r\n"),
    );
    socket.on("error", () => socket.destroy());
    if (target.sub === "portforward") return portForward(target.namespace ?? "", target.name ?? "", Number(url.searchParams.get("ports")), socket);
    socket.on("data", () => {});
    const asked: KubeExec = {
      namespace: target.namespace ?? "",
      pod: target.name ?? "",
      container: url.searchParams.get("container") ?? "",
      command: url.searchParams.getAll("command"),
      tty: url.searchParams.get("tty") === "true",
    };
    execs.push(asked);
    const { exitCode, stdout = "", stderr = "" } = fake.onExec(asked);
    socket.end(Buffer.concat([...(stdout ? [channel(1, stdout)] : []), ...(stderr ? [channel(2, stderr)] : []), channel(3, execStatus(exitCode)), Buffer.from([0x88, 0])]));
  };
  server.on("upgrade", exec);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const { port } = server.address() as AddressInfo;
  const url = `https://127.0.0.1:${port}`;
  const kubeConfig = new KubeConfig();
  kubeConfig.loadFromOptions({
    clusters: [{ name: "fake", server: url, caData: Buffer.from(CERTIFICATE).toString("base64") }],
    users: [{ name: "fake", token: TOKEN }],
    contexts: [{ name: "fake", cluster: "fake", user: "fake" }],
    currentContext: "fake",
  });

  const fake: FakeKube = {
    server: url,
    port,
    kubeconfig: kubeConfig.exportConfig(),
    objects,
    changes,
    stuck,
    said,
    failing,
    logs,
    logReads,
    finalizers,
    forbidden,
    busy,
    unanswered,
    unserved,
    kubeletConfigs,
    nodeStats,
    kubeletConfigReads,
    policyLag,
    probes,
    drop: (path) => void objects.delete(path),
    execs,
    onExec: () => ({ exitCode: 0 }),
    podsRequest: false,
    forwards,
    forwarded,
    get: (path) => objects.get(path),
    put,
    close: async () => {
      server.closeAllConnections();
      server.close();
      await once(server, "close");
    },
  };
  return fake;
}
