/**
 * The `turn-replay` variant: the latency a user's turn waits on its session, beyond what it waits on
 * a running one: a turn replayed from its message at the webhook to its first exec, against the
 * session in each tier.
 *
 * The operator's conversation is given a session workspace of its own, as /workspace gives one, and
 * the fixture is set up in a session of its bayma. Then, for each tier, the session is put in it
 * (T0: running; T0-control: running again, a control of the measure, whose added latency is its
 * spread alone; T1: frozen, its Lease marked so and its sandbox paused by its node's agent, as the
 * gateway freezes an idle one; T2: frozen so, then its memory reclaimed into zswap by its node's
 * agent, its Lease saying how much, as the gateway reclaims one frozen long; T2.5: released, its
 * image on the node and what of it the node's page cache holds kept; T3: released, its image on the
 * node, the node's page cache dropped; T4: released, every node's cache of it removed, its image in the store alone), and a message is said to the
 * conversation, through the Telegram stand-in and alasio's webhook, as an operator says one. Its
 * turn starts as alasio starts one, binding the session beside it, and its harness, the stand-in for
 * Codex (test/e2e/codex-stand-in.ts), initializes with the session's bayma and asks for its tools, as
 * an agent's process that starts with its turn does before it asks its model anything, waits T_llm
 * from their answer, as the model's thinking takes it, then makes its first tool call, the fixture's
 * first exec, in a span of its own.
 *
 * What a turn waited on its session is the gateway's hold of the session's requests on the turn's
 * path, but its bind and its hint, which alasio asks beside it (./spans.ts sessionWait), from the arrival at its front of the turn's first request for the
 * session to the hand-over to its proxy of the exec's request: each request from its arrival to its
 * hand-over to bayma, a refused one until it is asked again. Its added latency is that less the
 * same of the run's T0 turn, the session running (added_session_wait_ms). The turn's whole wait
 * between the same two moments, and that less the run's T0 turn's (turn_wait_ms, added_latency_ms),
 * are kept beside it: a running session's turn replayed against itself (T0-control) measured them
 * past the bar's T0-T1 row with nothing added, as they hold the harness's own work, its model's
 * T_llm, alasio's turn and bayma's answers, which vary by tens of ms from turn to turn whatever the
 * session's tier. Where the job says (BENCH_PROMOTE), alasio promotes the chat's session as each
 * message comes, as an installation that freezes and promotes sessions does, and a turn's spans are kept from its message said, its
 * promote's among them.
 */
import { execFile } from "node:child_process";

import { FROZEN_BY_ANNOTATION, RECLAIMED_ANNOTATION, TIER_ANNOTATION } from "../../src/binder/bindings.ts";
import { leaseName } from "../../src/binder/names.ts";
import { sessionKey } from "../../src/sandbox/names.ts";
import { bindSession, boundPodOf, gatewayCall, kube, mainToken, recordSession, ref, SESSIONS } from "../../test/e2e/harness.ts";
import { forward, operator } from "../../test/e2e/operator.ts";
import { TELEGRAM } from "../../test/e2e/stand-ins.ts";
import type { RecordedCall } from "../../test/e2e/telegram-stub.ts";
import { agentOk, coldCaches, driver, errorText, forgetWorkspace, gone, release, sleep } from "./alasio.ts";
import { dropPageCache, shaping } from "./node.ts";
import { emit, emitSpans, type Result, shapingExpected, type Tier } from "./results.ts";
import { shapingBroken } from "./shaping.ts";
import { awaitSpans, rpcTrips, sessionWait, type Span, turnWait } from "./spans.ts";
import { COMMON, HOST, PROFILE } from "./settings.ts";

/** The tiers a run replays a turn against, in order: T0 first, which the others' added latency is of (BENCH_TIERS, as T0,T1 or T0,T0-control, where the job says others). */
const TIERS: readonly Tier[] = tiersOf(process.env["BENCH_TIERS"] ?? "T0,T3,T4");

function tiersOf(said: string): readonly Tier[] {
  const tiers = said.split(/[\s,]+/u).filter(Boolean);
  const known: readonly string[] = ["T0", "T0-control", "T1", "T2", "T2.5", "T3", "T4"];
  const unknown = tiers.filter((tier) => !known.includes(tier));
  if (unknown.length > 0 || tiers[0] !== "T0") throw new Error(`BENCH_TIERS says ${said}: T0 first, then any of ${known.slice(1).join(", ")}`);
  return tiers as Tier[];
}
/** How long the harness's model takes to its first tool call, from when it is asked, the session's tools known, T_llm: 3 s, the quickest twentieth of the box's turns' (BENCH_T_LLM_MS where the job says another). */
const T_LLM_MS = Number(process.env["BENCH_T_LLM_MS"] ?? 3000);
/** Whether alasio is installed promoting the chat's session as each of its messages comes (BENCH_PROMOTE, ../../test/e2e/harness.ts). */
const PROMOTING = process.env["BENCH_PROMOTE"] === "true";
/** How long a replayed turn may take to its answer. */
const TURN_BOUND_MS = 600_000;

/** The operator, through the Telegram stand-in, once the job's first turn replay asks for it. */
let tg: ReturnType<typeof operator> | null = null;

async function theOperator(): Promise<ReturnType<typeof operator>> {
  if (tg === null) {
    tg = operator((await forward(TELEGRAM)).base);
    // The conversation's harness is Codex's, whose stand-in replays the turn.
    await tg.calls();
    await tg.say("/service codex");
    await tg.waitFor((call) => /^Active: Codex$/mu.test(call.payload.text ?? ""));
  }
  return tg;
}

/** The text of a call alasio sent, its rich message's markdown for one. */
const textOf = (call: RecordedCall): string => String(call.payload.rich_message?.markdown ?? call.payload.text ?? "");

/** A new session workspace for the operator's conversation, made through /workspace as the operator makes one, and bound: its volume id. */
async function conversationWorkspace(): Promise<string> {
  const operating = await theOperator();
  await operating.calls();
  await operating.say("/workspace");
  await operating.choose(/New empty workspace/u);
  await operating.choose(/No internet/u);
  const created = await operating.waitFor((call) => /Created and mounted session workspace/u.test(textOf(call)));
  const volumeId = /fs-[0-9a-f]+/u.exec(textOf(created))?.[0];
  if (!volumeId) throw new Error(`alasio named no workspace: ${textOf(created)}`);
  recordSession(volumeId, "none");
  await bindSession(volumeId);
  return volumeId;
}

/**
 * Freezes the session of `workspace`, bound to `pod`, as the gateway freezes an idle one: its Lease marked frozen, then, once the
 * gateway's watch has heard so, as a request that binds nothing is answered as of no binding serving, its sandbox paused by its
 * node's agent. How long it took.
 */
async function frozen(workspace: string, pod: { readonly name: string; readonly node: string }): Promise<number> {
  const began = Date.now();
  await kube.patch(ref("Lease", leaseName(sessionKey(workspace)), SESSIONS), { metadata: { annotations: { [TIER_ANNOTATION]: "T1", [FROZEN_BY_ANNOTATION]: `bench:${Date.now()}` } } });
  const token = await mainToken(workspace);
  for (const deadline = Date.now() + 60_000; (await gatewayCall(token, "GET", "/status", undefined, { bind: false })).status !== 409; await sleep(200)) {
    if (Date.now() > deadline) throw new Error(`the gateway's watch never heard ${workspace} is frozen`);
  }
  await agentOk(pod.node, "POST", "/freeze", { namespace: SESSIONS, pod: pod.name });
  return Date.now() - began;
}

/** What a node's agent answers of a reclaim (../../src/node-agent/reclaim.ts). */
interface Reclaimed {
  readonly outcome: string;
  readonly movedBytes: number;
  readonly zswapBytes: number;
}

/**
 * Reclaims the frozen session of `workspace`, in `pod`, into zswap as the gateway does one frozen long: by its node's agent, then
 * its Lease marked with what moved. What the agent said, and how long it took.
 */
async function reclaimed(workspace: string, pod: { readonly name: string; readonly node: string }): Promise<Record<string, unknown>> {
  const began = Date.now();
  const said = JSON.parse(await agentOk(pod.node, "POST", "/reclaim", { namespace: SESSIONS, pod: pod.name })) as Reclaimed;
  await kube.patch(ref("Lease", leaseName(sessionKey(workspace)), SESSIONS), { metadata: { annotations: { [RECLAIMED_ANNOTATION]: `${said.movedBytes}/${said.zswapBytes}` } } });
  return { reclaimed: said, reclaim_ms: Date.now() - began };
}

/** Puts the session of `workspace` in `tier`: running, bound; or released, and its caches then dropped or removed as the tier keeps them. */
async function intoTier(workspace: string, tier: Tier): Promise<Record<string, unknown>> {
  const bound = await boundPodOf(workspace);
  if (tier === "T0" || tier === "T0-control") {
    if (!bound) await bindSession(workspace);
    return { bound: (await boundPodOf(workspace))?.name ?? null };
  }
  if (tier === "T1" || tier === "T2") {
    const running = bound ?? (await bindSession(workspace));
    const freeze = { frozen: running.name, frozen_ms: await frozen(workspace, running) };
    return tier === "T1" ? freeze : { ...freeze, ...(await reclaimed(workspace, running)) };
  }
  if (!bound) throw new Error(`the session ${workspace} is not running, to be released into ${tier}`);
  const released = await release(workspace);
  if (released.status < 200 || released.status >= 300) throw new Error(`the gateway's release into ${tier} answered ${released.status}: ${released.said}`);
  await gone(bound.name);
  if (tier === "T2.5") return { released_ms: released.ms, page_cache: "kept" };
  if (tier === "T3") {
    await dropPageCache(bound.node);
    return { released_ms: released.ms, page_cache: "dropped" };
  }
  return { released_ms: released.ms, cache_removed: await coldCaches(workspace) };
}

/**
 * One turn replayed against the session of `workspace`, its fixture's first exec its first tool
 * call: the exec's span, by its trace and its id, and the exec's own time as the harness saw it.
 */
async function replay(sessionId: string, code: string): Promise<{ readonly traceId: string; readonly spanId: string; readonly execMs: number; readonly saidAt: number }> {
  const operating = await theOperator();
  await operating.calls();
  const saidAt = Date.now();
  await operating.say(`bayma exec ${T_LLM_MS} ${sessionId}\n${code}`);
  const answered = await operating.waitFor((call) => /bayma exec: /u.test(textOf(call)), TURN_BOUND_MS);
  const said = /bayma exec: (.*)$/mu.exec(textOf(answered))?.[1] ?? "";
  const ok = /^ok ([0-9a-f]{32}) ([0-9a-f]{16}) ([0-9.]+)$/u.exec(said);
  if (!ok) throw new Error(`the turn's first exec did not answer: ${said}`);
  return { traceId: ok[1] ?? "", spanId: ok[2] ?? "", execMs: Number(ok[3]), saidAt };
}

/**
 * A run of the turn replay for a case: the conversation's workspace, the fixture set up in it, then
 * a turn against each tier, each a line of results.jsonl (phase `turn-replay`, its tier); what
 * fails is written as failed, and the run goes on to its cleanup.
 */
export async function replayTurns(fixture: string, sizeMib: number, run: number, runId: string): Promise<void> {
  // How the store was reached, counted before the run, so that a run whose reads the profile did not shape fails.
  const shapedBefore = await shaping();
  const results: Result[] = [];
  const windows: { readonly result: Result; readonly fromMs: number; readonly toMs: number }[] = [];
  const started = Date.now();
  let workspace = "";
  let failure: string | null = null;
  try {
    workspace = await conversationWorkspace();
    const setup = await driver<{ readonly session_id: string }>(workspace, "setup", "--fixture", fixture, "--size-mib", String(sizeMib), "--run-id", runId, "--rate-mib-s", String(HOST.copy_mib_s), "--workspace", "/workspace");
    const code = await codeOf(fixture);
    const key = sessionKey(workspace);
    const waits = new Map<Tier, { readonly turn: number; readonly session: number }>();
    for (const tier of TIERS) {
      const readied = await intoTier(workspace, tier);
      const { traceId, spanId, execMs, saidAt } = await replay(setup.session_id, code);
      const exec = { traceId, spanId };
      const { spans, complete } = await awaitSpans([workspace], saidAt - 1000, Date.now() + 60_000, [(found: readonly Span[]) => turnWait(found, key, exec, saidAt) !== null]);
      const waited = turnWait(spans, key, exec, saidAt);
      const held = sessionWait(spans, key, exec, saidAt);
      const measured = waited !== null && held !== null;
      const trips = held === null ? [] : rpcTrips(spans, key, held.firstNs, held.forwardedNs).toSorted((a, b) => a - b);
      if (measured) waits.set(tier, { turn: waited.waitMs, session: held.waitMs });
      const running = waits.get("T0");
      const result: Result = {
        fixture, sizeMib, run, phase: "turn-replay", tier,
        ok: measured,
        failure: measured ? null : `the gateway's spans of the turn did not say its wait (complete: ${complete})`,
        metrics: {
          session_wait_ms: held?.waitMs ?? null,
          added_session_wait_ms: !measured || running === undefined ? null : held.waitMs - running.session,
          session_path_ms: held?.pathMs ?? null,
          session_requests: held?.requests.length ?? null,
          session_unforwarded: held?.requests.filter(({ unforwarded }) => unforwarded).length ?? null,
          // The median of the turn's round trips from the gateway to its bayma, less bayma's own spans.
          session_rpc_ms: trips.length === 0 ? null : (trips[Math.ceil(trips.length / 2) - 1] ?? null),
          turn_wait_ms: waited?.waitMs ?? null,
          added_latency_ms: !measured || running === undefined ? null : waited.waitMs - running.turn,
          t_llm_ms: T_LLM_MS, probe_exec_ms: execMs,
        },
        details: {
          workspace, readied, trace_id: traceId, span_id: spanId, said_wall_ms: saidAt,
          ...(measured ? { first_ns: String(waited.firstNs), forwarded_ns: String(waited.forwardedNs), session_requests: held.requests } : {}),
        },
      };
      results.push(result);
      // From the message said, where its chat's sessions are promoted, so the spans kept hold the promote its message asked, before
      // the turn's first request; else from that request; to the exec's last forward, a re-route's among them.
      if (measured) windows.push({ result, fromMs: PROMOTING ? saidAt : Number(held.firstNs) / 1e6, toMs: Number(held.forwardedNs) / 1e6 });
    }
    const { spans } = await awaitSpans([workspace], started, Date.now() + 60_000, []);
    for (const { result, fromMs, toMs } of windows) emitSpans(result, fromMs, toMs, spans);
  } catch (error) {
    failure = errorText(error);
    console.error(`# ${fixture} ${sizeMib} MiB turn replay ${run} failed: ${failure}`);
  } finally {
    const shapedAfter = await shaping();
    console.error(`# ${fixture} ${sizeMib} MiB turn replay ${run}, the store's connections, before and after: ${JSON.stringify({ before: shapedBefore, after: shapedAfter })}`);
    const unshaped = shapingBroken(PROFILE, shapedBefore, shapedAfter, shapingExpected());
    for (const result of results) emit(unshaped === null ? result : { ...result, ok: false, failure: unshaped });
    for (const tier of TIERS.slice(results.length)) emit({ fixture, sizeMib, run, phase: "turn-replay", tier, ok: false, failure: `not run: ${failure ?? "the run ended"}`, metrics: {} });
    if (workspace !== "") await forgetWorkspace(workspace);
  }
}

/** The fixture's first exec, as the driver's probe runs it (bench/common/driver/driver.ts call). */
async function codeOf(fixture: string): Promise<string> {
  const printed = await new Promise<string>((resolve, reject) => execFile(process.execPath, [new URL("dist/driver.mjs", COMMON).pathname, "code", "--fixture", fixture, "--method", "first"], (error, stdout) => (error ? reject(error) : resolve(stdout))));
  return (JSON.parse(printed.trim()) as { readonly code: string }).code;
}
