/**
 * What the benchmark does on alasio's node, the runner itself (the host target), beside alasio's
 * own path: the sandboxes' boot logs, the pods' memory, the bytes the node agent sends the store
 * and receives from it, the disks' reads, the page cache, the store's profile put between the
 * agents and the store, and programs run in a node agent's network as its own clients of the
 * bucket. Its rules are the host's iptables', which must be of the backend, nft or legacy, that
 * k3s's own iptables writes kube-proxy's rules with, for the store's to be sent to toxiproxy first:
 * as the runner's are; where they are not, the counts of what reached the store say so.
 */
import { appendFileSync } from "node:fs";
import { join } from "node:path";

import type { V1DaemonSet, V1Deployment, V1Pod, V1Service } from "@kubernetes/client-node";

import { NODE_PINS, STARGZ_SERVICE } from "../../cli/src/cluster/node.ts";
import { selectorOf } from "../../cli/src/kube/rollout.ts";
import { componentName, NAMESPACE, selectorLabels } from "../../cli/src/manifests/common.ts";
import { GATEWAY as STORE_GATEWAY } from "../../cli/src/manifests/object-store.ts";
import { FREE_LABEL } from "../../src/binder/names.ts";
import { CONTAINERD, gvisorHandler, NODE_AGENT_TOKEN_VARIABLE, RESTORES_BY_URL_SINCE_VARIABLE } from "../../src/node-agent/names.ts";
import { kube, nodeAgents, onNode, ref, SESSIONS } from "../../test/e2e/harness.ts";
import { gone } from "./alasio.ts";
import { canaryBroken, type Counts, readPathOf, rulesDeleted, type Shaping, settledCounts } from "./shaping.ts";
import { BENCH_DIR, COMMON, PROFILE, PROFILES, RELEASE_UNDER_TEST, TOXIPROXY } from "./settings.ts";

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Where each sandbox's boot log is, on the node (bootLogs). */
const RUNSC_LOGS = "/var/log/runsc";
/** The CRI client on the node: k3s's own. */
const CRICTL = "k3s crictl";
/** The chain of rules, in each node agent's network namespace, that counts its traffic with the store (storeBytes); the node's own is counted by NODE_SENT_RULE and NODE_RECEIVED_RULE. */
const STORE_CHAIN = "BENCH-STORE";
/**
 * The user toxiproxy runs as, in an agent's network namespace and in the node's, whose connections are not sent to it
 * again: one of its own, which no user of the node's is, nor anything the node runs (shapeAgents checks), so that the
 * connections the rules let around toxiproxy are its alone.
 */
const PROXY_UID = 64_311;
/** The user the canary connects as (shapeAgents), around toxiproxy on purpose, as no user of the node's is either. */
const CANARY_UID = 64_312;
/**
 * Where the profile's toxiproxy listens in each node agent's network namespace, for the agent's own connections to the
 * store; and in the node's, for those of what runs there, the restores' checkpoint gofers reading the store directly
 * (sessions.snapshots.restoreReads "presigned"): each with its own API.
 */
const SHAPED = {
  agent: { api: "127.0.0.1:8474", listen: "127.0.0.1:28333" },
  node: { api: "127.0.0.1:8475", listen: "127.0.0.1:28334" },
} as const;
/** The comments of the rules that send connections to the store to toxiproxy, and that count those that reach it otherwise (shaping). */
const SHAPED_RULE = "bench-shaped";
const UNSHAPED_RULE = "bench-unshaped";
/** The comments of the rules that count, in the node's own network namespace, what it sends the store and receives from it (countStore). */
const NODE_SENT_RULE = "bench-store-sent";
const NODE_RECEIVED_RULE = "bench-store-received";

/** The id of the pod sandbox of the pod `name`, as containerd names it, which its sandbox's boot log is under. */
export async function sandboxIdOf(node: string, name: string): Promise<string> {
  return (await onNode(node, `${CRICTL} pods --name '^${name}$' --namespace ${SESSIONS} -q | head -n 1`)).trim();
}

/** The boot log of the pod sandbox `sandboxId` on `node`: its lines. */
export async function bootLog(node: string, sandboxId: string): Promise<string[]> {
  if (sandboxId === "") return [];
  return (await onNode(node, `cat ${RUNSC_LOGS}/${sandboxId}/runsc.log.*.boot.txt 2>/dev/null || true`)).split("\n");
}

/**
 * The memory of the pod of uid `uid` on `node`, as its cgroup says: its peak and what it holds now;
 * and of its pod sandbox's scope, the one of its children that holds its sandbox's processes, which
 * the node agent's guard gives memory.oom.group and limits, those as they are read back: its
 * oom.group, and its memory.max, null where it has none.
 */
export async function podMemory(node: string, uid: string): Promise<{
  readonly peak: number | null;
  readonly current: number | null;
  readonly stat: Record<string, number>;
  readonly oomGroup: number | null;
  readonly max: number | null;
}> {
  const printed = await onNode(node, [
    `dir=$(find /sys/fs/cgroup -maxdepth 6 -type d \\( -name '*pod${uid}*' -o -name '*pod${uid.replaceAll("-", "_")}*' \\) | head -n 1)`,
    `[ -n "$dir" ] || exit 0`,
    `echo "peak $(cat "$dir/memory.peak")"`,
    `echo "current $(cat "$dir/memory.current")"`,
    `grep -E '^(anon|file) ' "$dir/memory.stat"`,
    // A cgroup's files say no size: its processes, read.
    `scope=$(for each in "$dir"/*/; do [ -n "$(cat "$each/cgroup.procs" 2>/dev/null)" ] && echo "$each"; done | head -n 1)`,
    `[ -n "$scope" ] || exit 0`,
    `echo "oom_group $(cat "$scope/memory.oom.group")"`,
    `echo "max $(cat "$scope/memory.max")"`,
  ].join("; "));
  const field = (name: string) => {
    const value = printed.split("\n").find((line) => line.startsWith(`${name} `))?.split(" ")[1];
    return value === undefined || !/^[0-9]+$/u.test(value) ? null : Number(value);
  };
  return { peak: field("peak"), current: field("current"), stat: { anon: field("anon") ?? 0, file: field("file") ?? 0 }, oomGroup: field("oom_group"), max: field("max") };
}

/**
 * What the node's page cache holds of the image layers' files that stargz-snapshotter's daemon on
 * `node` keeps, as its service's cgroup, its FUSE manager's with it, is charged for them
 * (memory.stat's file): the chunks it fetched and wrote of every pod's image, and, with FUSE
 * passthrough, the files it merged of them, which the pods then read themselves, shared by all. A
 * page is charged to the cgroup that first touched it, so a chunk a pod read through FUSE first is
 * its own, not this. Null where the service or its cgroup is not there.
 */
export async function layerCacheBytes(node: string): Promise<number | null> {
  const printed = await onNode(node, `group=$(systemctl show --property=ControlGroup --value ${STARGZ_SERVICE} 2>/dev/null); [ -n "$group" ] && awk '$1 == "file" { print $2 }' "/sys/fs/cgroup$group/memory.stat" 2>/dev/null || true`)
    .catch(() => "");
  const file = printed.trim();
  return /^[0-9]+$/u.test(file) ? Number(file) : null;
}

/**
 * The bytes that moved between `node` and the store, as counted by the rules countStore puts in its node agent's network
 * namespace and in the node's own: sent to it and received from it, all the agent's clients of the bucket together (its
 * uploads, its proxy of the restores' reads, its fetches), and the node's (the restores' checkpoint gofers reading the
 * store by URLs), and toxiproxy's on the emulated profiles, which carries them.
 */
export async function storeBytes(node: string): Promise<{ readonly sent: number; readonly received: number }> {
  const [[, inAgent] = ["agent", ""]] = await networksOf(node);
  const bytes = (listed: string, comment: string) => Number(listed.split("\n").find((line) => line.includes(`/* ${comment} */`))?.trim().split(/\s+/u)[1] ?? NaN);
  const agent = await onNode(node, `${inAgent} iptables -L ${STORE_CHAIN} -v -x -n`);
  const [out, into] = [await onNode(node, "iptables -t mangle -L POSTROUTING -v -x -n"), await onNode(node, "iptables -t mangle -L INPUT -v -x -n")];
  return { sent: bytes(agent, "sent") + bytes(out, NODE_SENT_RULE), received: bytes(agent, "received") + bytes(into, NODE_RECEIVED_RULE) };
}

/** `node`'s network namespaces that reach the store, each with what enters it: its node agent's, and the node's own. */
async function networksOf(node: string): Promise<readonly (readonly ["agent" | "node", string])[]> {
  return [["agent", `nsenter --target ${await agentPid(node)} --net`], ["node", ""]];
}

/** The nodes countStore and shapeAgents put rules and toxiproxies on, which unshapeNodes takes off. */
const touched = new Set<string>();

/**
 * Counts what `node`'s agent sends the store's Service and receives from it, in its network namespace, and what the node
 * itself does, in its own (storeBytes), but over the loopback, as a client's to toxiproxy is. In the node's, a connection
 * is matched by the Service's address it was made to, as the node translates it to a pod's, once it has; and only the
 * node's own, sent from its addresses and received in it, not its pods' that it passes on, nor again as its bridge to
 * them passes it on: in the mangle table, which no controller of the node's writes, as k3s's network policy controller
 * writes the filter table's whole, its counters with it.
 */
export async function countStore(node: string): Promise<void> {
  const address = await storeAddress();
  touched.add(node);
  const [[, inAgent] = ["agent", ""]] = await networksOf(node);
  const store = `-p tcp -m conntrack --ctorigdst ${address} --ctorigdstport 8333`;
  await onNode(node, [
    `${inAgent} iptables -N ${STORE_CHAIN}`,
    `${inAgent} iptables -A ${STORE_CHAIN} ! -o lo -d ${address} -p tcp --dport 8333 -m comment --comment sent`,
    `${inAgent} iptables -A ${STORE_CHAIN} ! -i lo -s ${address} -p tcp --sport 8333 -m comment --comment received`,
    `${inAgent} iptables -I OUTPUT -j ${STORE_CHAIN}`,
    `${inAgent} iptables -I INPUT -j ${STORE_CHAIN}`,
    `iptables -t mangle -I POSTROUTING 1 ! -o lo ${store} --ctdir ORIGINAL -m addrtype --src-type LOCAL -m physdev ! --physdev-is-bridged -m comment --comment ${NODE_SENT_RULE}`,
    `iptables -t mangle -I INPUT 1 ! -i lo ${store} --ctdir REPLY -m comment --comment ${NODE_RECEIVED_RULE}`,
  ].join(" && "));
}

/** The bytes the node's disks have read, as /proc/diskstats counts their sectors. */
export async function diskReadBytes(node: string): Promise<number> {
  const listed = await onNode(node, "grep -E ' (sd[a-z]+|nvme[0-9]+n[0-9]+|vd[a-z]+) ' /proc/diskstats");
  return listed.split("\n").filter(Boolean).reduce((sum, line) => sum + Number(line.trim().split(/\s+/u)[5] ?? 0) * 512, 0);
}

/** Waits until the store has sent `node`'s agent nothing for 3 s, within 180 s, as the fetch a cold restore starts runs: what it received meanwhile. */
export async function storeQuiet(node: string): Promise<number> {
  let last = (await storeBytes(node)).received;
  let quietSince = Date.now();
  for (const deadline = Date.now() + 180_000; Date.now() < deadline && Date.now() - quietSince < 3000; await sleep(500)) {
    const now = (await storeBytes(node)).received;
    if (now !== last) quietSince = Date.now();
    last = now;
  }
  return last;
}

/** Drops the page cache of `node`, as every restore starts with it dropped, so what ran before leaves it nothing. */
export const dropPageCache = (node: string): Promise<string> => onNode(node, "sync && echo 1 > /proc/sys/vm/drop_caches");

/**
 * Has the store's masters compact every volume of which a hundredth is deleted, between runs: a
 * run's snapshots, forgotten with its workspace, free their disk only once compacted, and the next
 * runs' saves need it.
 */
export async function vacuum(): Promise<void> {
  const [master] = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("seaweedfs-master")) });
  if (!master?.metadata?.name) throw new Error("no master of the store runs");
  await kube.execOk(NAMESPACE, master.metadata.name, ["wget", "-q", "-O", "-", "http://127.0.0.1:9333/vol/vacuum?garbageThreshold=0.01"], { container: "master" });
}

/** The bytes the workspace's snapshots hold in the bucket. */
export const bucketBytes = async (node: string, workspace: string): Promise<number> =>
  (JSON.parse(await inAgentNetwork(node, [new URL("dist/s3.mjs", COMMON).pathname, "bytes", `${SESSIONS}/${workspace}/`])) as { readonly bytes: number }).bytes;

/**
 * What the runner says of its memory, its kernel's last words and k3s's, as a run fails: in
 * logs/failure-<name>.txt. Said 10 s after the failure, so that a k3s that ended under it is seen
 * started again by systemd, or not (RestartSec 5 s), and how often it was.
 */
export async function sayRunner(name: string): Promise<void> {
  await sleep(10_000);
  const said = await onNode("", "free -m; echo; dmesg | tail -n 60; echo; systemctl show k3s --property=ActiveState,NRestarts; journalctl -u k3s --since '-10 min' --no-pager | tail -n 120")
    .catch((error: unknown) => (error instanceof Error ? error.message : String(error)));
  appendFileSync(join(BENCH_DIR, "logs", `failure-${name}.txt`), said);
}

/**
 * What k3s's journal says of its ends and starts in the last hour, a fatal line among them (kine
 * ends k3s for a commit of its datastore that failed), as systemd started it again since the run
 * before: in logs/k3s-restarted-<name>.txt.
 */
export async function sayK3sRestarted(name: string): Promise<void> {
  const said = await onNode("", "systemctl show k3s --property=ActiveState,NRestarts,ExecMainStartTimestamp; journalctl -u k3s --since '-60 min' --no-pager | grep -E 'level=fatal|Transaction|Slow SQL|Main process exited|Started k3s|Stopped k3s|Scheduled restart' | tail -n 200")
    .catch((error: unknown) => (error instanceof Error ? error.message : String(error)));
  appendFileSync(join(BENCH_DIR, "logs", `k3s-restarted-${name}.txt`), said);
}

/** How long k3s's API server may take to be ready again before a run, as one systemd starts again after it ended takes. */
const K3S_READY_WAIT_MS = 300_000;

/**
 * Waits until k3s's API server answers ready, within K3S_READY_WAIT_MS, before a run: a k3s that
 * ended under the run before (its datastore's commit failed, as kine ends k3s for one) is started
 * again by systemd, and the run waits for it rather than fail at once. How many times systemd has
 * started k3s again since it was installed, which a run's result keeps, so one it ended under is
 * told; throws where it is not ready in time.
 */
export async function k3sReady(): Promise<{ readonly restarts: number; readonly waited_ms: number }> {
  const started = Date.now();
  for (;;) {
    const said = await onNode("", "systemctl show k3s --property=NRestarts --value; k3s kubectl get --raw /readyz 2>&1 || true").catch((error: unknown) => (error instanceof Error ? error.message : String(error)));
    const [restarts = "", ...answer] = said.trim().split("\n");
    if (answer.join("\n").trim() === "ok") return { restarts: Number(restarts), waited_ms: Date.now() - started };
    if (Date.now() - started > K3S_READY_WAIT_MS) throw new Error(`k3s's API server was not ready within ${K3S_READY_WAIT_MS / 1000} s: ${answer.join(" ").slice(0, 400)}`);
    await sleep(2000);
  }
}

/**
 * Adds a boot log to each kept release's runsc options, for the boot command alone, which the
 * sandboxes' pause, pre-copy and restore are read from, and has every pool's free pods made
 * again, so that each runs with it.
 */
export async function bootLogs(node: string): Promise<void> {
  for (const { release } of NODE_PINS.gvisor.releases) {
    const options = `${CONTAINERD}/${gvisorHandler(release)}.toml`;
    // [runsc_config] is the options' last table (cli/src/cluster/k3s.ts).
    await onNode(node, `grep -q '^  debug-log' ${options} || printf '  debug-log = "${RUNSC_LOGS}/%%ID%%/"\\n  debug-command = "boot"\\n' >> ${options}; tail -n 4 ${options}`);
  }
  const free = await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: `${FREE_LABEL}=true` });
  for (const pod of free) await kube.remove(ref("Pod", pod.metadata?.name ?? "", SESSIONS));
  for (const pod of free) await gone(pod.metadata?.name ?? "");
}

/** The process of the node agent on `node`, in the node's PID namespace, as its runtime says. */
export async function agentPid(node: string): Promise<string> {
  const pod = (await nodeAgents()).get(node) ?? "";
  const agentId = (await kube.get<V1Pod>(ref("Pod", pod, NAMESPACE)))?.status?.containerStatuses?.find(({ name }) => name === "node-agent")?.containerID?.replace(/^[a-z]+:\/\//u, "") ?? "";
  return (await onNode(node, `${CRICTL} inspect --output go-template --template '{{.info.pid}}' ${agentId}`)).trim();
}

/** The address of the store's Service, which the node agents reach the bucket at. */
export async function storeAddress(): Promise<string> {
  const address = (await kube.get<V1Service>(ref("Service", STORE_GATEWAY, NAMESPACE)))?.spec?.clusterIP;
  if (!address) throw new Error(`the store's Service ${STORE_GATEWAY} has no address`);
  return address;
}

/** The SeaweedFS release the store's gateways run, as their Deployment's image is tagged. */
export async function storeVersion(): Promise<string> {
  const image = (await kube.get<V1Deployment>(ref("Deployment", STORE_GATEWAY, NAMESPACE)))?.spec?.template?.spec?.containers?.find(({ name }) => name === "s3")?.image ?? "";
  const version = /:([^:@/]+)(?:@|$)/u.exec(image)?.[1];
  if (!version) throw new Error(`the store's gateways ${STORE_GATEWAY} run no image tagged with a release: "${image}"`);
  return version;
}

/**
 * How the store answers through the profile, as the node agent on `node` reaches it: the probe
 * run in the agent's network namespace, as the agent's own client of the bucket, its key and
 * bucket, from the node, as the agent's pod has no room for its 256 MiB.
 */
export async function probeStore(node: string): Promise<Record<string, number>> {
  return JSON.parse(await inAgentNetwork(node, [new URL("dist/probe.mjs", COMMON).pathname, "--prefix", "bench-probe/"])) as Record<string, number>;
}

/**
 * Runs the Node program `argv` from the node, in the network namespace of the node agent on
 * `node`, with the agent's key and bucket, the store by its Service's address, and the agent's
 * token, as the agent's own client of the bucket and the gateway's of the agent: from the node, as
 * a program run in the agent's container is charged to its memory, which the agent's own work
 * fills (one such, 137, ended the agent under a save). Its last line printed.
 */
export async function inAgentNetwork(node: string, argv: readonly string[]): Promise<string> {
  const pid = await agentPid(node);
  const environment = (await onNode(node, `tr '\\0' '\\n' < /proc/${pid}/environ`)).split("\n");
  const of = (name: string) => environment.find((line) => line.startsWith(`${name}=`))?.slice(name.length + 1) ?? "";
  const given = {
    S3_ENDPOINT: `http://${await storeAddress()}:8333`,
    S3_REGION: of("S3_REGION"),
    S3_BUCKET: of("S3_BUCKET"),
    AWS_ACCESS_KEY_ID: of("AWS_ACCESS_KEY_ID"),
    AWS_SECRET_ACCESS_KEY: of("AWS_SECRET_ACCESS_KEY"),
    [NODE_AGENT_TOKEN_VARIABLE]: of(NODE_AGENT_TOKEN_VARIABLE),
  };
  const assignments = Object.entries(given).map(([name, value]) => `${name}='${value}'`).join(" ");
  const printed = await onNode(node, `nsenter --target ${pid} --net env ${assignments} ${process.execPath} ${argv.map((arg) => `'${arg}'`).join(" ")}`);
  return printed.trim().split("\n").at(-1) ?? "";
}

/**
 * Puts the profile's toxics between the store and every client of it on each node: toxiproxy, as a user of its own
 * (PROXY_UID), in each node agent's network namespace for the agent's own connections, and in the node's for what reads
 * the store from there, the restores' checkpoint gofers reading it directly (presigned); each one's connections to the
 * store's Service sent to its toxiproxy, before the Service's own rules (kube-proxy's) send them on, and those that reach
 * the store otherwise counted (shaping). Then the agent started again, so it makes its connections anew; and a canary,
 * one connection from each namespace around toxiproxy, which must be counted as one, so that a count of none means none.
 * The store's Service is of IPv4 alone, which the rules match: one of IPv6 too fails it.
 */
export async function shapeAgents(): Promise<void> {
  if (!PROFILES[PROFILE]?.emulated) return;
  const address = await storeAddress();
  const families = (await kube.get<V1Service>(ref("Service", STORE_GATEWAY, NAMESPACE)))?.spec?.ipFamilies ?? [];
  if (families.join() !== "IPv4") throw new Error(`the store's Service ${STORE_GATEWAY} is of ${families.join(" and ") || "no family"}, where the profile is put on IPv4 alone`);
  const server = join(BENCH_DIR, "toxiproxy-server");
  const shape = new URL("store/shape.ts", COMMON).pathname;
  for (const node of (await nodeAgents()).keys()) {
    touched.add(node);
    // Its users its own: none of the node's, nothing the node runs as them.
    for (const uid of [PROXY_UID, CANARY_UID]) {
      const used = await onNode(node, `{ getent passwd ${uid}; ps -e -o uid= | awk '$1 == ${uid}'; } || true`);
      if (used.trim() !== "") throw new Error(`the user ${uid}, toxiproxy's or its canary's, is one of ${node}'s already: ${used.trim()}`);
    }
    await onNode(node, `[ -x ${server} ] || { curl -fsSL -o ${server} https://github.com/Shopify/toxiproxy/releases/download/v${TOXIPROXY}/toxiproxy-server-linux-amd64 && chmod +x ${server}; }`);
    const pid = await agentPid(node);
    for (const [where, inNetns] of [["agent", `nsenter --target ${pid} --net`], ["node", ""]] as const) {
      const { api, listen } = SHAPED[where];
      const [host, port] = api.split(":");
      const log = toxiproxyLog(node, where);
      // Its own, as one an earlier run left there would answer for it.
      if ((await onNode(node, `${inNetns} curl -fsS http://${api}/version || true`)).trim() !== "") throw new Error(`a toxiproxy answers at ${api} in ${where}'s network on ${node} already`);
      await onNode(node, `${inNetns} setpriv --reuid=${PROXY_UID} --regid=${PROXY_UID} --clear-groups ${server} -host ${host} -port ${port} >${log} 2>&1 &`);
      await onNode(node, `for _ in $(seq 50); do ${inNetns} curl -fsS http://${api}/version && exit 0; sleep 0.2; done; exit 1`);
      await onNode(node, `${inNetns} ${process.execPath} ${shape} --api http://${api} --profile ${PROFILE} --listen ${listen} --upstream ${address}:8333`);
      await onNode(node, [
        // All but toxiproxy's own, and the canary's.
        `${inNetns} iptables -t nat -I OUTPUT 1 -p tcp -d ${address} --dport 8333 -m owner ! --uid-owner ${PROXY_UID} -m owner ! --uid-owner ${CANARY_UID} -m comment --comment ${SHAPED_RULE} -j DNAT --to-destination ${listen}`,
        // What reached the store's Service but not toxiproxy: counted once the rule above and the Service's own have had
        // their turn, in a table no controller of the node's writes, as k3s's network policy controller writes the filter
        // table's whole, its counters with it; of the namespace's own, from its addresses, not its pods' that it passes on,
        // and as it is routed, not again as the node's bridge to its pods passes it on.
        `${inNetns} iptables -t mangle -I POSTROUTING 1 -p tcp --syn -m conntrack --ctorigdst ${address} --ctorigdstport 8333 ! -d ${listen.split(":")[0]} -m owner ! --uid-owner ${PROXY_UID} -m addrtype --src-type LOCAL -m physdev ! --physdev-is-bridged -m comment --comment ${UNSHAPED_RULE}`,
      ].join(" && "));
    }
    // Started again in its pod, whose network namespace, the rules and the proxy in it, stays.
    await onNode(node, `kill ${pid}`);
  }
  for (const deadline = Date.now() + 300_000; ; await sleep(2000)) {
    const agents = await kube.list<V1Pod>("Pod", { namespace: NAMESPACE, labelSelector: selectorOf(selectorLabels("node-agent")) });
    const restarted = agents.every(({ status }) => (status?.containerStatuses?.find(({ name }) => name === "node-agent")?.restartCount ?? 0) > 0);
    if (restarted && (await nodeAgents()).size === agents.length) break;
    if (Date.now() > deadline) throw new Error("the node agents did not come back within 300 s of their restart");
  }
  // The canary: one connection from each namespace around toxiproxy, given up before its SYN would be sent again.
  const before = await shaping();
  for (const node of (await nodeAgents()).keys()) {
    for (const [, inNetns] of await networksOf(node)) {
      await onNode(node, `${inNetns} setpriv --reuid=${CANARY_UID} --regid=${CANARY_UID} --clear-groups curl -s -o /dev/null --connect-timeout 0.9 http://${address}:8333/ || true`);
    }
  }
  const broken = canaryBroken(before, await shaping());
  if (broken !== null) throw new Error(broken);
}

/** The log of the toxiproxy in `where`'s network on `node`, which says each connection it accepted. */
const toxiproxyLog = (node: string, where: "agent" | "node") => `${BENCH_DIR}/logs/toxiproxy-${where === "agent" ? "" : "node-"}${node}.log`;

/**
 * The counts of Shaping on every node, now; nothing where the profile is not emulated. Of each toxiproxy, its connections
 * sent and accepted are read at once, as connections being made settle (settledCounts).
 */
export async function shaping(): Promise<Shaping> {
  if (!PROFILES[PROFILE]?.emulated) return {};
  const counts: Record<string, Counts> = {};
  for (const node of (await nodeAgents()).keys()) {
    for (const [where, inNetns] of await networksOf(node)) {
      const packets = async (table: string, chain: string, comment: string) => {
        const listed = await onNode(node, `${inNetns} iptables -t ${table} -L ${chain} -v -x -n`);
        const line = listed.split("\n").find((each) => each.includes(`/* ${comment} */`));
        if (line === undefined) throw new Error(`no rule ${comment} in the ${table} table's ${chain} of ${where} on ${node}`);
        return Number(line.trim().split(/\s+/u)[0]);
      };
      const { sent, accepted } = await settledCounts({
        accepted: async () => Number((await onNode(node, `grep -c '"message":"Accepted client"' ${toxiproxyLog(node, where)} || true`)).trim()),
        sent: () => packets("nat", "OUTPUT", SHAPED_RULE),
      }, 5000);
      counts[`${node} ${where}`] = { sent, accepted, unshaped: await packets("mangle", "POSTROUTING", UNSHAPED_RULE) };
    }
  }
  return counts;
}

/**
 * Takes off every node what countStore and shapeAgents put on it beside alasio, once alasio is gone: the rules in its own
 * network namespace, by their comments and chain, and the toxiproxies, by their user, none of which is left then, or it
 * fails. The agents' namespaces go with their pods.
 */
export async function unshapeNodes(): Promise<void> {
  for (const node of touched) {
    await onNode(node, [
      ...([["nat", "OUTPUT", SHAPED_RULE], ["mangle", "POSTROUTING", UNSHAPED_RULE], ["mangle", "POSTROUTING", NODE_SENT_RULE], ["mangle", "INPUT", NODE_RECEIVED_RULE]] as const).map(([table, chain, comment]) =>
        rulesDeleted(table, chain, comment)
      ),
      `pkill -u ${PROXY_UID} || true`,
    ].join("; "));
    // None of it left, as a host the benchmark ran on again would find it.
    const left = await onNode(node, `for _ in $(seq 25); do pgrep -u ${PROXY_UID} >/dev/null || break; sleep 0.2; done; { iptables-save | grep -E '${SHAPED_RULE}|${UNSHAPED_RULE}|${NODE_SENT_RULE}|${NODE_RECEIVED_RULE}'; pgrep -a -u ${PROXY_UID}; } || true`);
    if (left.trim() !== "") throw new Error(`what shaped and counted the store on ${node} is left there: ${left.trim()}`);
  }
  touched.clear();
}

/**
 * How the installation's restores of the release under test read the snapshots bucket, as its node agents are told: by URLs
 * straight from the store, where they are told the first release that reads so and the release under test is at or past
 * it (restoresByUrl); through the agent's proxy otherwise.
 */
export async function restoreReadPath(): Promise<"presigned" | "proxy"> {
  const agents = await kube.get<V1DaemonSet>(ref("DaemonSet", componentName("node-agent"), NAMESPACE));
  const since = agents?.spec?.template.spec?.containers.find(({ name }) => name === "node-agent")?.env?.find(({ name }) => name === RESTORES_BY_URL_SINCE_VARIABLE)?.value ?? "";
  return readPathOf(since, RELEASE_UNDER_TEST);
}
