/**
 * A restore as the benchmark measures it: the probe's first request through the gateway binds
 * the released session, which restores it, and the probe's first exec answers once it is
 * serving; beside it, the restore's pod watched until runsc has every page loaded, the node's
 * counters, the sandbox's boot log, and, of the `trace` variant, the pod's own steps as kubelet
 * says them. What alasio's spans say of it is read once the run is over (withSpans).
 */
import { writeFileSync } from "node:fs";
import { join } from "node:path";

import type { V1Lease, V1Pod } from "@kubernetes/client-node";

import { BINDING_LABEL, keyHash, leaseName } from "../../src/binder/names.ts";
import { BAYMA_CONTAINER, STANDBY_ANNOTATION, STANDBY_LABEL } from "../../src/kube/sandbox-shape.ts";
import type { Manifest } from "../../src/node-agent/agent.ts";
import { memoryByTier, type NodeMemory, type SandboxTier } from "../../src/node-agent/memory.ts";
import { gvisorDirectory, RUNSC_ROOT, SNAPSHOT_CACHE_DIR } from "../../src/node-agent/names.ts";
import { sessionKey } from "../../src/sandbox/names.ts";
import { boundPodOf, kube, onNode, ref, SESSIONS } from "../../test/e2e/harness.ts";
import { agentOk, checkpointRequest, driver, errorText, gone, liveCheckpoint, loggedOf, msBetween, preparedLine, release, restores, sleep, sourceOf, watchRestore } from "./alasio.ts";
import { bootLog, diskReadBytes, layerCacheBytes, podMemory, sandboxIdOf, storeBytes, storeQuiet } from "./node.ts";
import type { Metrics } from "./results.ts";
import { restoreLogged, resumeLines, workingSetLogged } from "./runsc-log.ts";
import { compactionAtT0, orchestration, resumeSteps, type Span } from "./spans.ts";
import { BENCH_DIR, PAGE_CACHE, RELEASE_UNDER_TEST, VARIANT, WORKING_SET_CUT } from "./settings.ts";

/** What the driver's probe says of a restore (bench/common/driver/driver.ts probe). */
export interface Probed {
  readonly t0_ns: string;
  readonly t0_wall_ms: number;
  readonly first_request_ns: string | null;
  readonly initialize_answered_ns: string | null;
  readonly initialized_ns: string | null;
  readonly first_exec_end_ns: string;
  readonly first_exec_ms: number;
  readonly verify_ms: number;
  readonly ok: boolean;
  readonly failure: string | null;
  readonly correctness: Record<string, unknown>;
  readonly workload_rss_bytes: number;
  readonly notice: string | null;
  readonly refusals: readonly string[];
}

/** The probe's own part of its first exec: from its MCP session initialized, the gateway serving, to its first exec's answer. */
export const probeExecMs = (probed: Probed): number | null =>
  probed.initialized_ns === null ? null : msBetween(BigInt(probed.initialized_ns), BigInt(probed.first_exec_end_ns));

/** How long a restore may take to its first exec's answer, and to every page resident, from its t0. */
const RESTORE_BOUND_MS = 300_000;

/**
 * A restore of the workspace from its snapshot `manifest` through the gateway, its first request
 * the probe's, on `node`, whose agent restores it: its result's measures, checks and details, its
 * pod, and its window on the wall clock, from its t0 to its first exec's answer. A cold one's bytes
 * from the store are counted until the fetch it starts is through. `during`, where given, runs once
 * every page of it is resident, before that fetch is through: what it answers, as `during`.
 */
export async function restore<D = null>(node: string, workspace: string, sessionId: string, fixture: string, runId: string, manifest: Manifest, kind: "warm" | "cold", during?: () => Promise<D>) {
  const storeBefore = await storeBytes(node);
  const diskBefore = await diskReadBytes(node);
  // What the node's standbys hold idle, one of which the restore may claim, as their pods' cgroups count it: their sandboxes'
  // containers are created and none started, which runsc lists none of, so the node agent's reading has them not.
  const standbysBefore = await kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector: STANDBY_LABEL }).catch(() => [] as V1Pod[]);
  const idleBefore = new Map<string, number | null>();
  for (const each of standbysBefore.filter((pod) => pod.spec?.nodeName === node)) idleBefore.set(each.metadata?.name ?? "", (await podMemory(node, each.metadata?.uid ?? "")).current);
  // Settled whatever comes of the probe, which fails a restore that never answers before its pod is seen.
  const watching = watchRestore(workspace, manifest.release).then((watched) => ({ watched }), (error: unknown) => ({ error }));
  const timeline = VARIANT === "trace" ? podTimeline(workspace) : null;
  const probed = await driver<Probed>(workspace, "probe", "--session", sessionId, "--fixture", fixture, "--run-id", runId);
  restores.lastAt = probed.t0_wall_ms;
  const settled = await watching;
  if ("error" in settled) throw settled.error;
  const { residentNs, pod, error } = settled.watched;
  const duringIt = during === undefined ? null : await during();
  const diskRead = (await diskReadBytes(node)) - diskBefore;
  const storeReceived = (kind === "cold" ? await storeQuiet(node) : (await storeBytes(node)).received) - storeBefore.received;
  const name = pod.metadata?.name ?? "";
  if (pod.spec?.nodeName !== node) throw new Error(`the restore's pod ${name} runs on ${pod.spec?.nodeName}, not on ${node}, whose counters the run reads`);
  const memory = await podMemory(node, pod.metadata?.uid ?? "");
  // What the node agent reads of the node's memory (src/node-agent/memory.ts): this sandbox's, as its pod's cgroup and its Sentry
  // say it, and the node's budget of what is held ahead; none from an agent that does not answer it.
  const nodeMemory = await agentOk(node, "GET", "/memory").then((said) => JSON.parse(said) as NodeMemory, () => null);
  // Its node's sandboxes', by their pods' tier, as the agent's gauges say them (alasio.node_agent.sandboxes{,.memory}).
  const tiers = nodeMemory === null ? null : memoryByTier(nodeMemory.sandboxes);
  const byTier = (tier: SandboxTier) => tiers?.[tier].memory.cgroup ?? null;
  const agentMemory = nodeMemory === null ? null : {
    sandbox: nodeMemory.sandboxes.find((sandbox) => sandbox.pod === name) ?? null,
    available_bytes: nodeMemory.availableBytes,
    agent_bytes: nodeMemory.agentBytes,
    agent_anon_bytes: nodeMemory.agentAnonBytes,
    agent_file_bytes: nodeMemory.agentFileBytes,
    agent_active_file_bytes: nodeMemory.agentActiveFileBytes,
    agent_inactive_file_bytes: nodeMemory.agentInactiveFileBytes,
    agent_dirty_bytes: nodeMemory.agentDirtyBytes,
    agent_events: nodeMemory.agentEvents,
    budget_bytes: nodeMemory.budgetBytes,
    budgeted_bytes: nodeMemory.budgetedBytes,
    // Each tier's sandboxes, their memory by part and the newest version of the Leases their tier was read from.
    tiers,
  };
  // Restored into a standby of its node's (src/gateway/standbys.ts), or into a pod made for it.
  const standby = pod.metadata?.annotations?.[STANDBY_ANNOTATION] !== undefined;
  // What the standby it claimed held, idle, before.
  const standbyIdle = standby ? (idleBefore.get(name) ?? null) : null;
  const layerCache = await layerCacheBytes(node);
  // Its binding's Lease as the restore left it bound.
  const lease = (await kube.get<V1Lease>(ref("Lease", leaseName(sessionKey(workspace)), SESSIONS)))?.metadata?.resourceVersion ?? null;
  const booted = await bootLog(node, await sandboxIdOf(node, name));
  const logged = restoreLogged(booted, standby);
  // What runsc logged of the restore's resume and of bayma's hook in it, with their times, kept beside the results.
  writeFileSync(join(BENCH_DIR, "logs", `boot-${fixture}-${kind}-${runId}.txt`), `${resumeLines(booted).join("\n")}\n`);
  const { line: prepared, snapshot: restoredSnapshot } = await preparedLine(node, workspace, manifest.snapshot);
  const source = await sourceOf(node, pod, `${SNAPSHOT_CACHE_DIR}/${SESSIONS}/${workspace}/${restoredSnapshot}`);
  const logs = await loggedOf(node, workspace);
  const resident = residentNs === null ? null : msBetween(BigInt(probed.t0_ns), residentNs);
  const loaded = logged.loadedBytes;
  const metrics: Metrics = {
    first_exec_ms: probed.first_exec_ms,
    verify_ms: probed.verify_ms,
    resident_ms: resident,
    resident_how: resident === null ? null : "signal",
    memory_peak_bytes: memory.peak,
    memory_bytes: memory.current,
    workload_rss_bytes: probed.workload_rss_bytes,
    memory_file_bytes: agentMemory?.sandbox?.shmemBytes ?? null,
    sandbox_overhead_bytes: agentMemory?.sandbox?.bytes == null || agentMemory.sandbox.shmemBytes === null ? null : agentMemory.sandbox.bytes - agentMemory.sandbox.shmemBytes,
    node_agent_memory_bytes: agentMemory?.agent_bytes ?? null,
    node_agent_anon_bytes: agentMemory?.agent_anon_bytes ?? null,
    node_agent_file_bytes: agentMemory?.agent_file_bytes ?? null,
    gofer_bytes: agentMemory?.sandbox?.goferBytes ?? null,
    // Resident, its MemoryFile's, against what it touched before its pages were read, which runsc says; what it touched after is not said.
    awaited_bytes: logged.awaitedBytes,
    standby_idle_bytes: standbyIdle,
    sandbox_oom_group: memory.oomGroup,
    sandbox_memory_max_bytes: memory.max,
    sandboxes_bound_bytes: byTier("bound"),
    sandboxes_standby_bytes: byTier("standby"),
    sandboxes_free_bytes: byTier("free"),
    layer_cache_bytes: layerCache,
    restore_kernel_load_ms: logged.kernelLoadMs,
    restore_memory_load_ms: logged.memoryLoadMs,
    restore_to_running_ms: logged.toRunningMs,
    probe_exec_ms: probeExecMs(probed),
    loaded_bytes: loaded,
    store_received_bytes: storeReceived,
    disk_read_bytes: diskRead,
    // Of a cold restore, what the store sent the node for it, its fetch included; of a warm one, what the node's disks read.
    read_amplification: loaded === null || loaded === 0 ? null : (kind === "cold" ? storeReceived : diskRead) / loaded,
    page_cache: kind === "cold" ? "dropped" : PAGE_CACHE,
  };
  const window = { fromMs: probed.t0_wall_ms, toMs: probed.t0_wall_ms + probed.first_exec_ms };
  const client: Client = {
    refused: probed.refusals.length > 0,
    first_request_ns: probed.first_request_ns,
    initialize_answered_ns: probed.initialize_answered_ns,
    request_to_answer_ms: probed.first_request_ns === null || probed.initialize_answered_ns === null ? null : msBetween(BigInt(probed.first_request_ns), BigInt(probed.initialize_answered_ns)),
  };
  const details = {
    client,
    pod: name, node, standby, source, prepared, restored_snapshot: restoredSnapshot, chain: manifest.layers.length, runsc_restore_ms: logged.runscRestoreMs, logged: logged.said,
    memory_stat: memory.stat, agent_memory: agentMemory, lease: { bound: lease }, resident_error: error, logs, refusals: probed.refusals, t0_wall_ms: probed.t0_wall_ms, end_wall_ms: Date.now(),
    ...(timeline === null ? {} : { pod_timeline: await timeline.stop(pod) }),
  };
  return { probed, metrics, details, pod: name, window, during: duringIt };
}

/**
 * What alasio's spans of the run say of a restore whose probe began at `t0Ms`: runsc's resume with
 * bayma's hook, the wait for the pod's network policies, whether the release's compaction ran as it
 * began, and what of its first request is the product's orchestration, neither runsc's restore to
 * runnable, its resume, nor the probe's own client (./spans.ts orchestration), with what its
 * `client` said of it, where the spans do not, and the orchestration as it was read before, the
 * client's own start and handshake with it.
 */
export function restoreSpanMetrics(spans: readonly Span[], workspace: string, t0Ms: number, metrics: Metrics, client: Client | null): Metrics {
  const { runscResumeMs, policyWaitMs } = resumeSteps(spans, workspace, t0Ms);
  const number = (value: number | string | null | undefined) => (typeof value === "number" ? value : null);
  const measured = { firstExecMs: number(metrics.first_exec_ms), probeExecMs: number(metrics.probe_exec_ms), toRunningMs: number(metrics.restore_to_running_ms), runscResumeMs };
  const { orchestrationMs, withClientMs, how } = orchestration(spans, workspace, t0Ms, measured, { refused: client?.refused ?? true, requestToAnswerMs: client?.request_to_answer_ms ?? null });
  return {
    runsc_resume_ms: runscResumeMs,
    policy_wait_ms: policyWaitMs,
    orchestration_ms: orchestrationMs,
    orchestration_how: how,
    orchestration_with_client_ms: withClientMs,
    compaction_at_t0: compactionAtT0(spans, workspace, t0Ms),
  };
}

/** What the probe's client said of its first request (bench/common/driver/driver.ts timedFetch), as a restore's details keep it. */
export interface Client {
  readonly refused: boolean;
  readonly first_request_ns: string | null;
  readonly initialize_answered_ns: string | null;
  readonly request_to_answer_ms: number | null;
}

/** Whether a restore passed: its probe's checks, its image read from `source`, within RESTORE_BOUND_MS; or why not. */
export function restoreOutcome(restored: Awaited<ReturnType<typeof restore>>, source: "cache" | "bucket"): { readonly ok: boolean; readonly failure: string | null } {
  const { probed, details, metrics } = restored;
  const resident = typeof metrics.resident_ms === "number" ? metrics.resident_ms : null;
  const failures = [
    ...(probed.failure === null ? [] : [probed.failure]),
    ...(details.source === source ? [] : [`restored from the ${details.source}, not the ${source === "cache" ? "node's cache" : "bucket"}: ${details.prepared}`]),
    ...(probed.first_exec_ms <= RESTORE_BOUND_MS ? [] : [`its first exec answered ${Math.round(probed.first_exec_ms / 1000)} s after its restore was asked, past ${RESTORE_BOUND_MS / 1000} s`]),
    ...(resident === null ? [`its pages were not told resident: ${details.resident_error ?? "runsc did not say"}`] : resident <= RESTORE_BOUND_MS ? [] : [`its pages were all resident ${Math.round(resident / 1000)} s after its restore was asked, past ${RESTORE_BOUND_MS / 1000} s`]),
  ];
  return { ok: probed.ok && failures.length === 0, failure: failures.length === 0 ? null : failures.join("; ") };
}

/** How long a `restored` session runs after its restore before its live save: past runsc's working-set-window (3 s). */
const WORKING_SET_HELD_MS = 6000;

/**
 * `restored`'s release and restore of the session before its saves, the restore asked by the
 * fixture's first exec as alasio's next request asks it, with the node's page cache kept; then, as
 * the job says (BENCH_WORKING_SET, ./settings.ts WORKING_SET_CUT), the session left to run past
 * runsc's working-set-window (`window`), saved live by its node's agent as soon as that exec answers
 * (`saved`), or, as soon as it answers, paused by runsc and checkpointed by runsc itself, with no
 * save hook and its pages left where they are, then resumed (`paused`), each checkpoint ending runsc's
 * recording of the working set: what runsc logged of the working set it recorded, of the one it read
 * first, and of the save; the working set recorded, as its line says it, for the job's `working-set`
 * line, with how its recording ended.
 */
export async function restoreBefore(workspace: string, sessionId: string, fixture: string): Promise<Record<string, unknown> & { readonly w: { readonly cut: typeof WORKING_SET_CUT; readonly firstExecMs: number; readonly logged: ReturnType<typeof workingSetLogged>; readonly checkpoint: Record<string, unknown> | null; readonly askedWallMs: number } }> {
  const bound = await boundPodOf(workspace);
  if (!bound) throw new Error(`no pod is bound to ${workspace}`);
  const released = await release(workspace);
  if (released.status < 200 || released.status >= 300) throw new Error(`the gateway's release before the saves answered ${released.status}: ${released.said}`);
  await gone(bound.name);
  // Its first exec alone, as the probe's, without the verify, which reads every page.
  const asked = Date.now();
  // A restore on the node, after which the gateway makes its standby: the run's own restores wait for that one (standbyFor).
  restores.lastAt = asked;
  await driver(workspace, "first", "--session", sessionId, "--fixture", fixture);
  const firstMs = Date.now() - asked;
  let checkpoint: Record<string, unknown> | null = null;
  if (WORKING_SET_CUT === "saved") {
    const { node, request } = await checkpointRequest(workspace);
    const saved = await liveCheckpoint(node, request);
    if ("failed" in saved) throw new Error(`the live checkpoint that ends the working set's recording failed: ${saved.failed}`);
    checkpoint = { ms: saved.ms, snapshot: saved.manifest.snapshot, asked_after_ms: firstMs, asked_wall_ms: asked };
  } else if (WORKING_SET_CUT === "paused") {
    // Nothing of the application runs from the pause on, so what it touched is what it touched to the answer, and
    // no save hook runs in it; the image goes to a directory of the bench's own, removed after.
    const { node, request } = await checkpointRequest(workspace);
    const runsc = `${gvisorDirectory(RELEASE_UNDER_TEST)}/runsc --root=${RUNSC_ROOT}`;
    const image = join(BENCH_DIR, `working-set-cut-${workspace}`);
    await onNode(node, `${runsc} pause ${request.containerId}`);
    const pausedWallMs = Date.now();
    const pausedAfterMs = pausedWallMs - asked;
    const checkpointed = Date.now();
    const said = await onNode(node, `mkdir -p '${image}' && ${runsc} checkpoint --image-path='${image}' --compression=none --leave-running --load-wait=120s ${request.containerId} 2>&1; done=$?; rm -rf '${image}'; ${runsc} resume ${request.containerId} 2>&1 || done=1; exit $done`)
      .then(() => null, (error: unknown) => errorText(error));
    if (said !== null) throw new Error(`the checkpoint that ends the working set's recording failed: ${said}`);
    checkpoint = { ms: Date.now() - checkpointed, paused_after_ms: pausedAfterMs, asked_after_ms: firstMs, paused_wall_ms: pausedWallMs, resumed_wall_ms: Date.now() };
  } else {
    await sleep(WORKING_SET_HELD_MS);
  }
  const restored = await boundPodOf(workspace);
  if (!restored) throw new Error(`no pod is bound to ${workspace} after its restore before the saves`);
  const lines = await bootLog(restored.node, await sandboxIdOf(restored.node, restored.name));
  // What bayma's server said of the restore that bears on what it touched: a toolbelt install started again, as one the
  // save caught is, and V8's collections where its Node runs with --trace-gc; kept beside the results.
  const said = (await kube.logs(SESSIONS, restored.name, BAYMA_CONTAINER, { timestamps: true }).catch(() => "")).split("\n")
    .filter((line) => /toolbelt|Scavenge|Mark-Compact|Mark-Sweep|Minor Mark/iu.test(line));
  writeFileSync(join(BENCH_DIR, "logs", `bayma-${fixture}-${workspace}.txt`), `${said.join("\n")}\n`);
  return {
    release_ms: released.ms, first_exec_ms: firstMs, toolbelt_again: said.some((line) => line.includes("installing the toolbelt again")),
    working_set: lines.filter((line) => /Working set: |working set holds|recording the working set|working sets|save request|Sandbox save started|Synced the sandbox|save\/restore/u.test(line)),
    w: { cut: WORKING_SET_CUT, firstExecMs: firstMs, logged: workingSetLogged(lines), checkpoint, askedWallMs: asked },
  };
}

/** How often the `trace` variant reads a restore's pod. */
const POD_WATCH_MS = 50;

/**
 * The `trace` variant's watch of the restore of `workspace`, from now until stopped: its pod read
 * every POD_WATCH_MS, each change of its phase, conditions and containers' states said with the
 * wall clock's millisecond it was seen at; and, once stopped with the pod, what kubelet logged of it
 * in k3s's journal meanwhile: the steps between the pod's creation and runsc's start, which no span
 * covers and the pod's own timestamps say to the second alone.
 */
function podTimeline(workspace: string): { readonly stop: (pod: V1Pod) => Promise<Record<string, unknown>> } {
  const started = Date.now();
  const seen: { readonly at_ms: number; readonly pod: string; readonly state: string }[] = [];
  const bound = `${BINDING_LABEL}=${keyHash(sessionKey(workspace))}`;
  const standbys = STANDBY_LABEL;
  let watching = true;
  const watch = (async () => {
    const last = new Map<string, string>();
    while (watching) {
      // Its restore's pod, once bound to it, and the node's standbys, one of which its restore may claim.
      const pods = (await Promise.all([bound, standbys].map((labelSelector) => kube.list<V1Pod>("Pod", { namespace: SESSIONS, labelSelector }).catch(() => [] as V1Pod[])))).flat();
      for (const pod of pods) {
        const state = JSON.stringify({
          phase: pod.status?.phase,
          conditions: pod.status?.conditions?.map(({ type, status }) => `${type}=${status}`),
          containers: pod.status?.containerStatuses?.map(({ name, state: each }) => `${name}=${Object.keys(each ?? {}).join(",")}`),
        });
        const name = pod.metadata?.name ?? "";
        if (last.get(name) !== state) seen.push({ at_ms: Date.now() - started, pod: name, state });
        last.set(name, state);
      }
      await sleep(POD_WATCH_MS);
    }
  })();
  return {
    stop: async (pod) => {
      watching = false;
      await watch;
      const name = pod.metadata?.name ?? "";
      const since = new Date(started - 1000).toISOString().replace("T", " ").slice(0, 19);
      const kubelet = (await onNode("", `journalctl -u k3s --since '${since}' --utc --no-pager -o short-iso-precise | grep -F '${name}' | tail -n 200 || true`).catch(() => "")).trim().split("\n").filter(Boolean);
      return { started_wall_ms: started, seen, kubelet, pod_uid: pod.metadata?.uid ?? null, kept: (await kube.get(ref("Pod", name, SESSIONS))) !== null };
    },
  };
}
