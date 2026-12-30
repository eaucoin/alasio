/**
 * The node agent (src/node-agent/): one pod on every node sessions run on, which takes
 * whole-sandbox snapshots of their sandboxes and prepares them for restores there, kept
 * in the object store's snapshots bucket, and resumes a restored one once its pod's
 * network policies are in force there; and attaches session workspaces into the sandbox
 * pools' pods on its node, from its node's mount of workspace storage (./sandbox-gateway.ts),
 * makes their directories there, and sets their quotas on workspace storage's metadata
 * engine, with JuiceFS's own command, of its image.
 *
 * It is the one component that runs runsc on a node, beside containerd's shims, as they
 * run it, so it runs as the node does: privileged, as root, in the node's PID namespace
 * (runsc finds a sandbox's processes by their PIDs there, and the agent enters the
 * node's mounts and network from its PID 1, to read its packet filter), with the node's
 * paths at the same paths, as runsc and the shims open them, an image's among them: the
 * runsc root and the systemd bus under /run, the gVisor releases and the runtimes'
 * options files, read-only, and the snapshot cache. Pod Security admits it in alasio's
 * namespace, which enforces no level of its own, as Kubernetes admits a privileged pod
 * in a namespace by default; a cluster whose admission defaults otherwise must exempt it.
 *
 * Its bucket and the identity it is reached as are the Secret Neon's setup makes for it
 * (neon/control/kube-setup.ts), taken whole as its environment, and the token the sandbox
 * gateway presents, the Secret both are given. Of the cluster's API it reads the pods, as its
 * ServiceAccount, of the namespaces it attaches into: main's, its sessions' and, made with each
 * branch environment (./branch.ts), each branch's (nodeAgentPodReaders), as it watches them to
 * keep what is attached on its node to the pods there are (src/node-agent/attachments.ts), and a
 * restore's pod until it runs, to resume it (src/node-agent/agent.ts); and, where idle sessions
 * are frozen (sessions.freeze), it lists the bindings' Leases of each sessions' namespace, whose
 * tiers it labels its sandboxes with and freezes by: no other right, and nothing of any other
 * namespace.
 */
import type { KubernetesObject, V1DaemonSet, V1Role, V1RoleBinding, V1ServiceAccount, V1Volume, V1VolumeMount } from "@kubernetes/client-node";

import {
  BACKGROUND_READ_SECONDS_VARIABLE,
  backgroundReadSeconds,
  CONTAINERD,
  CPU_FEATURES_CONTAINER,
  DELTA_AFTER_COLD_RESTORE_VARIABLE,
  GVISOR_RELEASE_VARIABLE,
  GVISOR_RELEASES,
  HOOKS_OVER_SOCKET_SINCE_VARIABLE,
  SAVES_SYNC_SINCE_VARIABLE,
  COPIES_ON_WRITE_SINCE_VARIABLE,
  SWAPLESS_NAMESPACES_VARIABLE,
  LANGUAGES_KEPT_VARIABLE,
  languagesKeptValue,
  LANGUAGES_UNUSED_SECONDS_VARIABLE,
  LOADING_STALL_SECONDS_VARIABLE,
  META_URL_VARIABLE,
  NODE_AGENT_PORT,
  NODE_AGENT_FREEZES_VARIABLE,
  NODE_AGENT_RECLAIMS_VARIABLE,
  NODE_AGENT_TOKEN_VARIABLE,
  NODE_DIRECTORY,
  nodeAgentStopSeconds,
  ONE_PASS_SAVES_VARIABLE,
  POD_IP_VARIABLE,
  RESTORES_BY_URL_SINCE_VARIABLE,
  RESTORES_FROM_BUCKET_SINCE_VARIABLE,
  SAVES_SUMMARY_SINCE_VARIABLE,
  RESTORES_WITH_ETAGS_SINCE_VARIABLE,
  RESTORES_WITH_PAGES_CACHE_SINCE_VARIABLE,
  SAVES_WITH_LOAD_WAIT_SINCE_VARIABLE,
  SNAPSHOT_CACHE_BYTES_VARIABLE,
  STORE_FROM_NODES_POLICY_VARIABLE,
} from "../../../src/node-agent/names.ts";
import { memoryBytes } from "../capacity.ts";
import { currentGvisorRelease, NODE_PINS } from "../cluster/node.ts";
import { imageReference } from "../images.ts";
import { sessionsNamespace } from "./alasio.ts";
import { componentName, given, imagePullSecrets, labels, MAIN_ENVIRONMENT, NAMESPACE, otelEnv, readyOnce, selectorLabels, TINI_SUBREAPER } from "./common.ts";
import { durationSeconds, type InstallConfig } from "./config.ts";
import { priority } from "./priorities.ts";
import { verticalPodAutoscaler } from "./sizing.ts";
import { WORKSPACE_QUOTAS } from "./workspace-storage.ts";

/** The Secret of the snapshots bucket, its endpoint, region and name and the agents' keys to it. */
const SNAPSHOTS_SECRET = componentName("snapshots");
/** The Secret of the token the sandbox gateway presents to the node agents, under `token`. */
const NODE_AGENT_SECRET = componentName("node-agent");
/** The node agents' ServiceAccount, and the Role of each namespace it reads the pods of, and its binding. */
const NODE_AGENT_ACCOUNT = componentName("node-agent");

/** The node's paths the agent has at the same paths: each one's volume, what must be there, and whether the agent only reads it. */
const HOST_PATHS: readonly { readonly name: string; readonly path: string; readonly type: string; readonly readOnly?: true }[] = [
  // The shims' runsc root (/run/containerd/runsc), the sockets the standbys' shims listen on
  // (/run/gvisor/standby, src/kube/sandbox-shape.ts STANDBY_SOCKETS), which they make as they
  // start, and, where systemd runs the node, its bus.
  { name: "run", path: "/run", type: "Directory" },
  { name: "gvisor", path: GVISOR_RELEASES, type: "DirectoryOrCreate", readOnly: true },
  { name: "containerd", path: CONTAINERD, type: "DirectoryOrCreate", readOnly: true },
  // alasio's directory of the node's: workspace storage, as the node's mount of it holds it,
  // the pool pods' directories, which it attaches workspaces into and writes their tokens
  // beside, and the snapshots' cache. The directory, not the mount point: a bind of the mount
  // point is of the mount it finds there, and the node's mount made there anew, as it is once
  // its juicefs is gone, would never be the agent's.
  { name: "alasio", path: NODE_DIRECTORY, type: "DirectoryOrCreate" },
];

/** What each suffix of a size multiplies it by, as Kubernetes counts a quantity. */
const SIZE_UNITS: Readonly<Record<string, number>> = { Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40, Pi: 2 ** 50, k: 1e3, M: 1e6, G: 1e9, T: 1e12, P: 1e15 };

/** The bytes of a size as the configuration takes one (5Gi, 1.5G, 500000). */
function sizeBytes(size: string): number {
  // A size, as the configuration checks it (config.ts Size).
  const [, amount = "0", unit = ""] = /^([0-9.]+)([A-Za-z]*)$/u.exec(size) ?? [];
  return Math.floor(Number(amount) * (SIZE_UNITS[unit] ?? 1));
}

/** alasio's namespaces of main, whose pods the node agents keep off swap: its own, its sessions' and, under the host profile, its folders'. */
export const swaplessNamespaces = (config: InstallConfig): readonly string[] => [NAMESPACE, config.sessions.namespace, ...(config.host.enabled ? [config.host.namespace] : [])];

/** The node agents' DaemonSet. */
function daemonSet(config: InstallConfig): V1DaemonSet {
  const { sessions } = config;
  // The largest sandbox of the node's: a session's, at its memory limit.
  const sandboxBytes = memoryBytes(sessions.resources.limits["memory"] ?? "0");
  const volumes: V1Volume[] = HOST_PATHS.map(({ name, path, type }) => ({ name, hostPath: { path, type } }));
  const volumeMounts: V1VolumeMount[] = HOST_PATHS.map(({ name, path, readOnly }) => ({
    name,
    mountPath: path,
    ...(readOnly ? { readOnly } : {}),
    // What is mounted under the node's /run, and in alasio's directory, its mount of workspace storage among it, after the agent starts are the agent's too.
    ...(name === "run" || name === "alasio" ? { mountPropagation: "HostToContainer" } : {}),
  }));
  return {
    apiVersion: "apps/v1",
    kind: "DaemonSet",
    metadata: { name: componentName("node-agent"), namespace: NAMESPACE, labels: labels("node-agent") },
    spec: {
      selector: { matchLabels: selectorLabels("node-agent") },
      // A node's agent replaced once the old one is gone, as two would act on one cache, and
      // one node's at a time, each as long as the old one's operations take to end (below).
      updateStrategy: { type: "RollingUpdate", rollingUpdate: { maxUnavailable: 1, maxSurge: 0 } },
      template: {
        metadata: { labels: labels("node-agent") },
        spec: {
          // A restore waits on it, as a turn does.
          ...priority("floor"),
          // Stopped, it lets the restores that read the bucket through it read all they need
          // (src/node-agent/store-proxy.ts), then the checkpoints and prepares it runs end,
          // rather than leave a resumed sandbox without the rest of its pages, end one
          // unsaved, or leave its cache half written (src/node-agent/operations.ts).
          terminationGracePeriodSeconds: nodeAgentStopSeconds(sandboxBytes),
          hostPID: true,
          // Of the cluster's API, it reads the pods, and where sessions are frozen the bindings' Leases, alone (nodeAgentObjects).
          serviceAccountName: NODE_AGENT_ACCOUNT,
          automountServiceAccountToken: true,
          enableServiceLinks: false,
          ...imagePullSecrets(config),
          ...given("nodeSelector", { ...sessions.nodeSelector }),
          ...given("tolerations", [...sessions.tolerations]),
          // What the node's CPU has under the current release, said in the pod's status
          // before the agent starts, for alasio up to hold sessions to (../cpu-baseline.ts).
          initContainers: [{
            name: CPU_FEATURES_CONTAINER,
            image: imageReference(config.images.alasio),
            imagePullPolicy: config.images.pullPolicy,
            args: ["node", "/opt/alasio/src/node-agent/cpu-features.ts", currentGvisorRelease()],
            env: [TINI_SUBREAPER],
            securityContext: { privileged: true, runAsUser: 0 },
            resources: sessions.snapshots.nodeAgent.resources,
            volumeMounts,
          }],
          containers: [{
            name: "node-agent",
            image: imageReference(config.images.alasio),
            imagePullPolicy: config.images.pullPolicy,
            args: ["node", "/opt/alasio/src/node-agent/main.ts"],
            env: [
              TINI_SUBREAPER,
              { name: "NODE_NAME", valueFrom: { fieldRef: { fieldPath: "spec.nodeName" } } },
              // Its pod's address, which it serves the bucket to its node's restores on (src/node-agent/store-proxy.ts).
              { name: POD_IP_VARIABLE, valueFrom: { fieldRef: { fieldPath: "status.podIP" } } },
              { name: NODE_AGENT_TOKEN_VARIABLE, valueFrom: { secretKeyRef: { name: NODE_AGENT_SECRET, key: "token" } } },
              // Its node's sandboxes frozen as their sessions idle, where the installation freezes them (sessions.freeze).
              ...(sessions.freeze ? [{ name: NODE_AGENT_FREEZES_VARIABLE, value: "true" }] : []),
              // Where frozen sessions' memory is moved to the swap alasio up sets up on its machine (cli/src/cluster/swap.ts).
              ...(sessions.reclaim ? [{ name: NODE_AGENT_RECLAIMS_VARIABLE, value: "true" }] : []),
              { name: SNAPSHOT_CACHE_BYTES_VARIABLE, value: String(sizeBytes(sessions.snapshots.nodeCache)) },
              { name: GVISOR_RELEASE_VARIABLE, value: currentGvisorRelease() },
              { name: RESTORES_FROM_BUCKET_SINCE_VARIABLE, value: NODE_PINS.gvisor.restoresFromBucketSince },
              { name: SAVES_WITH_LOAD_WAIT_SINCE_VARIABLE, value: NODE_PINS.gvisor.savesWithLoadWaitSince },
              { name: SAVES_SUMMARY_SINCE_VARIABLE, value: NODE_PINS.gvisor.savesSummarySince },
              { name: RESTORES_WITH_ETAGS_SINCE_VARIABLE, value: NODE_PINS.gvisor.restoresWithETagsSince },
              { name: HOOKS_OVER_SOCKET_SINCE_VARIABLE, value: NODE_PINS.gvisor.hooksOverSocketSince },
              // None unless the operator's config says so (sessions.snapshots.restoreWritesCache).
              { name: RESTORES_WITH_PAGES_CACHE_SINCE_VARIABLE, value: sessions.snapshots.restoreWritesCache ? NODE_PINS.gvisor.restoresWithPagesCacheSince : "" },
              // None where the operator's config says restores read through the agent (sessions.snapshots.restoreReads `proxy`).
              { name: RESTORES_BY_URL_SINCE_VARIABLE, value: sessions.snapshots.restoreReads === "presigned" ? NODE_PINS.gvisor.restoresByUrlSince : "" },
              // The policy that admits its node to the bundled store, its restores reading it from the node's network, which it waits for.
              ...(nodesAdmittedToStore(config) ? [{ name: STORE_FROM_NODES_POLICY_VARIABLE, value: `${NAMESPACE}/${STORE_FROM_NODES_POLICY}` }] : []),
              { name: SAVES_SYNC_SINCE_VARIABLE, value: NODE_PINS.gvisor.savesSyncSince },
              { name: COPIES_ON_WRITE_SINCE_VARIABLE, value: NODE_PINS.gvisor.copiesOnWriteSince },
              // alasio's namespaces, whose pods it keeps off swap, beside its branch environments' (src/node-agent/swap.ts).
              { name: SWAPLESS_NAMESPACES_VARIABLE, value: swaplessNamespaces(config).join(",") },
              // The languages of the sandboxes' image each node keeps, and how long another stays there unused (src/node-agent/languages.ts).
              { name: LANGUAGES_KEPT_VARIABLE, value: languagesKeptValue(sessions.languages.keep) },
              { name: LANGUAGES_UNUSED_SECONDS_VARIABLE, value: String(durationSeconds(sessions.languages.unusedFor) ?? 0) },
              { name: BACKGROUND_READ_SECONDS_VARIABLE, value: String(backgroundReadSeconds(sandboxBytes)) },
              // How long a release's save of a sandbox its restore from the bucket still reads may see no byte of it served (src/node-agent/agent.ts).
              { name: LOADING_STALL_SECONDS_VARIABLE, value: String(durationSeconds(sessions.snapshots.loadingStallWait) ?? 0) },
              { name: ONE_PASS_SAVES_VARIABLE, value: String(sessions.snapshots.onePassSaves) },
              { name: DELTA_AFTER_COLD_RESTORE_VARIABLE, value: String(sessions.snapshots.deltaAfterColdRestore) },
              // glibc's malloc, bounded to what the agent holds live. Each thread that allocates gets an arena of its own
              // (libuv's pool, the agent's thread of hashes, V8's), which keeps what is freed in it; and the size from which
              // an allocation is mapped of its own, and given back as it is freed, rises to that of each large buffer
              // freed, so the next such buffers are kept in the arenas too. The agent's anonymous memory grew so release
              // after release, its V8 heap flat, until a 1 GiB release saw it killed at its limit. Two arenas, and buffers
              // of 128 KiB and more always mapped of their own, keep it within some 280 MiB over 40 such releases, its
              // saves as fast.
              { name: "MALLOC_ARENA_MAX", value: "2" },
              { name: "MALLOC_MMAP_THRESHOLD_", value: String(128 * 1024) },
              // Workspace storage's metadata engine, which it sets workspaces' quotas on alone, as a user of its own there: no key of its object store.
              { name: META_URL_VARIABLE, valueFrom: { secretKeyRef: { name: WORKSPACE_QUOTAS, key: "metaurl" } } },
              ...(otelEnv(config).length > 0 ? [{ name: "OTEL_SERVICE_NAME", value: "alasio-node-agent" }, ...otelEnv(config)] : []),
            ],
            envFrom: [{ secretRef: { name: SNAPSHOTS_SECRET } }],
            ports: [{ name: "api", containerPort: NODE_AGENT_PORT }],
            ...readyOnce({ httpGet: { path: "/healthz", port: "api" } }, 10),
            securityContext: { privileged: true, runAsUser: 0 },
            resources: sessions.snapshots.nodeAgent.resources,
            volumeMounts,
          }],
          volumes,
        },
      },
    },
  };
}

/**
 * The NetworkPolicy that admits the nodes to the bundled store's S3 port, which the sandbox
 * gateway alone writes (src/gateway/store-admission.ts) and each node agent reads, waiting for
 * its node to be admitted (src/node-agent/store-admission.ts).
 */
export const STORE_FROM_NODES_POLICY = componentName("seaweedfs-from-nodes");

/**
 * Whether the nodes are admitted to the bundled store's S3 port, by their addresses
 * (STORE_FROM_NODES_POLICY): where the installation's restores read it straight from the store,
 * from the nodes' own networks (sessions.snapshots.restoreReads "presigned"), and its policies
 * confine the store's pods. An operator's store admits its readers itself.
 */
export const nodesAdmittedToStore = ({ objectStore, networkPolicies, sessions }: InstallConfig): boolean =>
  objectStore.bundled.enabled && networkPolicies.enabled && sessions.snapshots.restoreReads === "presigned";

/**
 * That the node agents may read STORE_FROM_NODES_POLICY, it alone, and nothing more of it, as
 * each waits for its node to be admitted before it prepares a restore by URLs: its writer is the
 * sandbox gateway (./sandbox-gateway.ts storeAdmitter), so that no node's agent can change what it
 * admits. Its Role, and its binding.
 */
function storeAdmissionReaders(): KubernetesObject[] {
  const name = componentName("node-agent-store-admission");
  const metadata = { name, namespace: NAMESPACE, labels: labels("node-agent") };
  const role: V1Role = {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "Role",
    metadata,
    rules: [{ apiGroups: ["networking.k8s.io"], resources: ["networkpolicies"], resourceNames: [STORE_FROM_NODES_POLICY], verbs: ["get"] }],
  };
  const binding: V1RoleBinding = {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "RoleBinding",
    metadata,
    subjects: [{ kind: "ServiceAccount", name: NODE_AGENT_ACCOUNT, namespace: NAMESPACE }],
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name },
  };
  return [role, binding];
}

/**
 * The node agents, and their sizing: recommended, not applied in place, as
 * a resize would restart an agent in the middle of a snapshot's upload.
 */
export function nodeAgentObjects(config: InstallConfig): KubernetesObject[] {
  const agents = daemonSet(config);
  // Who the agents are, and that they may read the pods of main's namespaces they attach into, and, where sessions are frozen, its sessions' Leases.
  const serviceAccount: V1ServiceAccount = { apiVersion: "v1", kind: "ServiceAccount", metadata: { name: NODE_AGENT_ACCOUNT, namespace: NAMESPACE, labels: labels("node-agent") } };
  return [
    serviceAccount,
    ...nodeAgentPodReaders(NAMESPACE, false),
    ...nodeAgentPodReaders(sessionsNamespace(config, MAIN_ENVIRONMENT), config.sessions.freeze),
    ...(nodesAdmittedToStore(config) ? storeAdmissionReaders() : []),
    agents,
    verticalPodAutoscaler(agents, "Recommended"),
  ];
}

/**
 * That the node agents may read the pods of `namespace`, as they watch those of a namespace they attach into; and, of a sessions'
 * namespace where idle sessions are frozen (`leases`), its bindings' Leases, whose tiers they label their sandboxes' memory with
 * (src/node-agent/memory.ts) and freeze by (src/node-agent/freeze.ts): its Role, and its binding.
 */
export function nodeAgentPodReaders(namespace: string, leases: boolean): KubernetesObject[] {
  const metadata = { name: NODE_AGENT_ACCOUNT, namespace, labels: labels("node-agent") };
  const role: V1Role = {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "Role",
    metadata,
    rules: [{ apiGroups: [""], resources: ["pods"], verbs: ["get", "list", "watch"] }, ...(leases ? [{ apiGroups: ["coordination.k8s.io"], resources: ["leases"], verbs: ["list"] }] : [])],
  };
  const binding: V1RoleBinding = {
    apiVersion: "rbac.authorization.k8s.io/v1",
    kind: "RoleBinding",
    metadata,
    subjects: [{ kind: "ServiceAccount", name: NODE_AGENT_ACCOUNT, namespace: NAMESPACE }],
    roleRef: { apiGroup: "rbac.authorization.k8s.io", kind: "Role", name: NODE_AGENT_ACCOUNT },
  };
  return [role, binding];
}
