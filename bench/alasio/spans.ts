/**
 * alasio's spans of a run, as its lake has them (otel.traces, neon/lake/src/otel.ts): every span of
 * every trace that holds one of the run's workspaces' spans, the node agents' (which continue the
 * gateway's traces, and link the work they start for later) and bayma's among them; and what the
 * benchmark reads of them: when a save was durable in the store, the resume's own steps, whether a
 * compaction ran as a restore began, a turn's wait, and what of it the gateway held its session's
 * requests for. The reading is pure, for
 * ./test/spans.test.ts.
 */
import { MCP_PATH } from "../../src/binder/early.ts";
import { answeredByFront } from "../../src/binder/server.ts";
import { lakeQuery } from "../../test/e2e/harness.ts";

/** A span, as the benchmark reads it: its times in nanoseconds of the wall clock, as every process on the runner shares it. */
export interface Span {
  readonly name: string;
  readonly service: string;
  readonly traceId: string;
  readonly spanId: string;
  readonly parentSpanId: string;
  readonly startNs: bigint;
  readonly endNs: bigint;
  readonly attributes: Readonly<Record<string, string>>;
  readonly events: readonly { readonly name: string; readonly atNs: bigint }[];
  readonly links: readonly { readonly traceId: string; readonly spanId: string }[];
}

/** A span as spans.jsonl keeps it, its times as decimal text, which JSON holds exactly. */
export type SpanLine = Omit<Span, "startNs" | "endNs" | "events"> & { readonly startNs: string; readonly endNs: string; readonly events: readonly { readonly name: string; readonly atNs: string }[] };

export const spanLine = (span: Span): SpanLine => ({ ...span, startNs: String(span.startNs), endNs: String(span.endNs), events: span.events.map(({ name, atNs }) => ({ name, atNs: String(atNs) })) });

/** A quoted SQL text literal. */
const literal = (text: string): string => `'${text.replaceAll("'", "''")}'`;

/**
 * The spans of every trace that holds a span of one of `workspaces` (its `alasio.sandbox.name`, or
 * the `alasio.volume.id` alasio stamps on its bayma's telemetry), from `fromMs` to `toMs` on the wall
 * clock, ordered by their start.
 */
export async function spansOf(workspaces: readonly string[], fromMs: number, toMs: number): Promise<Span[]> {
  if (workspaces.length === 0) return [];
  const names = workspaces.map(literal).join(", ");
  const within = `Timestamp BETWEEN make_timestamp(${Math.floor(fromMs) * 1000}) AND make_timestamp(${Math.ceil(toMs) * 1000})`;
  // The reader answers a map, a list or a struct as its JSON text (neon/lake/src/reader.ts).
  const rows = await lakeQuery(`
    WITH theirs AS (
      SELECT DISTINCT TraceId FROM otel.traces
      WHERE ${within} AND (SpanAttributes['alasio.sandbox.name'] IN (${names}) OR ResourceAttributes['alasio.volume.id'] IN (${names}))
    )
    SELECT SpanName AS name, ServiceName AS service, TraceId AS trace_id, SpanId AS span_id, ParentSpanId AS parent_span_id,
      CAST(epoch_ns(Timestamp) AS VARCHAR) AS start_ns, CAST(Duration AS VARCHAR) AS duration_ns,
      SpanAttributes AS attributes,
      list_transform(Events, event -> {'name': event.Name, 'at_ns': CAST(epoch_ns(event.Timestamp) AS VARCHAR)}) AS events,
      list_transform(Links, link -> {'trace_id': link.TraceId, 'span_id': link.SpanId}) AS links
    FROM otel.traces WHERE TraceId IN (SELECT TraceId FROM theirs)
    ORDER BY Timestamp`);
  return rows.map((row) => {
    const text = (key: string) => String(row[key] ?? "");
    const startNs = BigInt(text("start_ns"));
    return {
      name: text("name"),
      service: text("service"),
      traceId: text("trace_id"),
      spanId: text("span_id"),
      parentSpanId: text("parent_span_id"),
      startNs,
      endNs: startNs + BigInt(text("duration_ns") || "0"),
      attributes: JSON.parse(text("attributes") || "{}") as Record<string, string>,
      events: (JSON.parse(text("events") || "[]") as { readonly name: string; readonly at_ns: string }[]).map(({ name, at_ns }) => ({ name, atNs: BigInt(at_ns) })),
      links: (JSON.parse(text("links") || "[]") as { readonly trace_id: string; readonly span_id: string }[]).map(({ trace_id, span_id }) => ({ traceId: trace_id, spanId: span_id })),
    };
  });
}

/**
 * The spans of `workspaces` from `fromMs` to `toMs`, once the lake has each span `expected` asks
 * for (its name and, where given, an attribute it holds), within `waitMs`: what the telemetry's
 * path, the collector, the log and the lake's intake, had brought by then, which may lack some.
 */
export async function awaitSpans(workspaces: readonly string[], fromMs: number, toMs: number, expected: readonly ((spans: readonly Span[]) => boolean)[], waitMs = 180_000): Promise<{ readonly spans: Span[]; readonly complete: boolean; readonly waited_ms: number }> {
  const started = Date.now();
  for (;;) {
    const spans = await spansOf(workspaces, fromMs, toMs);
    const complete = expected.every((holds) => holds(spans));
    if (complete || Date.now() - started > waitMs) return { spans, complete, waited_ms: Date.now() - started };
    await new Promise((resolve) => setTimeout(resolve, 5000));
  }
}

/** Whether `spans` hold one named `name` of `workspace` that started at or after `fromNs`. */
export const hasSpan = (name: string, workspace: string, fromNs: bigint) => (spans: readonly Span[]): boolean =>
  spans.some((span) => span.name === name && span.attributes["alasio.sandbox.name"] === workspace && span.startNs >= fromNs);

const ms = (ns: bigint): number => Number(ns) / 1e6;
const msToNs = (wallMs: number): bigint => BigInt(Math.round(wallMs * 1e6));

/** The children of `parent` among `spans`, named `name`. */
const childNamed = (spans: readonly Span[], parent: Span, name: string): Span | undefined =>
  spans.find((span) => span.parentSpanId === parent.spanId && span.traceId === parent.traceId && span.name === name);

/**
 * The first checkpoint of `workspace` started at or after `fromMs` (a live one, or a release's), its
 * start and when its manifest was committed in the store, its `.commit` step's end; null where the
 * spans hold none.
 */
export function checkpointAfter(spans: readonly Span[], workspace: string, fromMs: number, live: boolean): { readonly startNs: bigint; readonly committedNs: bigint | null } | null {
  const taken = spans.find((span) => span.name === "alasio.node_agent.checkpoint" && span.attributes["alasio.sandbox.name"] === workspace && span.startNs >= msToNs(fromMs) && (span.attributes["alasio.snapshot.live"] === "true") === live);
  if (!taken) return null;
  return { startNs: taken.startNs, committedNs: childNamed(spans, taken, "alasio.node_agent.checkpoint.commit")?.endNs ?? null };
}

/** From a live checkpoint's ask, as the gateway's keepLive asks it, to its manifest committed in the store; null where not traced. */
export function liveDurableMs(spans: readonly Span[], workspace: string, fromMs: number): number | null {
  const taken = checkpointAfter(spans, workspace, fromMs, true);
  return taken?.committedNs ? ms(taken.committedNs - taken.startNs) : null;
}

/**
 * From a release's arrival at the gateway's front (its POST /release) to its checkpoint's manifest
 * committed in the store; null where not traced.
 */
export function releaseDurableMs(spans: readonly Span[], workspace: string, key: string, fromMs: number): number | null {
  const arrived = spans.find((span) => span.name === "alasio.front.request" && span.attributes["alasio.sandbox.key"] === key && span.attributes["url.path"] === "/release" && span.startNs >= msToNs(fromMs));
  const taken = checkpointAfter(spans, workspace, fromMs, false);
  return arrived && taken?.committedNs ? ms(taken.committedNs - arrived.startNs) : null;
}

/** What a restore's spans say of its resume on the node: runsc's resume with bayma's hook, and the wait for the pod's network policies; null where not traced. */
export function resumeSteps(spans: readonly Span[], workspace: string, fromMs: number): { readonly runscResumeMs: number | null; readonly policyWaitMs: number | null } {
  const resumed = spans.find((span) => span.name === "alasio.node_agent.resume" && span.attributes["alasio.sandbox.name"] === workspace && span.startNs >= msToNs(fromMs));
  if (!resumed) return { runscResumeMs: null, policyWaitMs: null };
  const runsc = childNamed(spans, resumed, "alasio.node_agent.resume.runsc");
  const waited = resumed.attributes["alasio.resume.policy_wait_ms"];
  return { runscResumeMs: runsc ? ms(runsc.endNs - runsc.startNs) : null, policyWaitMs: waited === undefined ? null : Number(waited) };
}

/**
 * A restore's first request at the gateway's front, the probe's MCP initialize: from its receipt,
 * the start of the first alasio.front.request of `workspace` from `t0Ms` to `endMs`, its first
 * exec's answer, to bayma's answer of it through the front, the end of the front's request whose
 * trace holds bayma's `initialize` span within it; where bayma's span is not there, the first
 * request's own end, unless the client was `refused` and asked again, whose answer then is not
 * told. None of the run's later requests, another restore's among them. Null where it is not
 * traced.
 */
export function frontWindow(spans: readonly Span[], workspace: string, t0Ms: number, endMs: number, refused: boolean): { readonly receivedNs: bigint; readonly answeredNs: bigint } | null {
  const fronts = spans.filter((span) => span.name === "alasio.front.request" && span.attributes["alasio.sandbox.name"] === workspace && span.startNs >= msToNs(t0Ms) && span.startNs <= msToNs(endMs))
    .toSorted((a, b) => (a.startNs < b.startNs ? -1 : 1));
  const [first] = fronts;
  if (first === undefined) return null;
  const traces = new Set(fronts.map(({ traceId }) => traceId));
  const initialize = spans.filter((span) => span.name === "initialize" && traces.has(span.traceId) && span.startNs >= first.startNs).reduce<Span | null>((earliest, span) => (earliest === null || span.startNs < earliest.startNs ? span : earliest), null);
  const carrying = initialize === null ? undefined : fronts.find((span) => span.traceId === initialize.traceId && span.startNs <= initialize.startNs && span.endNs >= initialize.endNs);
  const answered = carrying ?? (initialize === null && !refused ? first : undefined);
  return answered === undefined ? null : { receivedNs: first.startNs, answeredNs: answered.endNs };
}

/** A restore's measures, as its probe and runsc's boot log said them, that its orchestration is read from. */
export interface Measured {
  readonly firstExecMs: number | null;
  readonly probeExecMs: number | null;
  readonly toRunningMs: number | null;
  readonly runscResumeMs: number | null;
}

/**
 * What of a restore is the product's orchestration, neither runsc's restore to runnable nor its
 * resume with bayma's hook: of the gateway's part of its first request (frontWindow), from its
 * receipt to bayma's answer of the MCP initialize, or, where the spans do not say it, of the client's
 * own view of it, from its first ask to that answer's headers, `requestToAnswerMs` (said `client`);
 * and, as it was read before, of the probe's first exec from its t0 to its MCP session initialized,
 * which holds the client's own start, connect and handshake besides (`withClientMs`).
 */
export function orchestration(spans: readonly Span[], workspace: string, t0Ms: number, measured: Measured, client: { readonly refused: boolean; readonly requestToAnswerMs: number | null }): {
  readonly orchestrationMs: number | null;
  readonly withClientMs: number | null;
  readonly how: "front" | "client" | null;
} {
  const { firstExecMs, probeExecMs, toRunningMs, runscResumeMs } = measured;
  const excluded = toRunningMs !== null && runscResumeMs !== null ? toRunningMs + runscResumeMs : null;
  const withClientMs = firstExecMs !== null && probeExecMs !== null && excluded !== null ? firstExecMs - probeExecMs - excluded : null;
  if (excluded === null) return { orchestrationMs: null, withClientMs, how: null };
  const front = firstExecMs === null ? null : frontWindow(spans, workspace, t0Ms, t0Ms + firstExecMs, client.refused);
  if (front !== null) return { orchestrationMs: ms(front.answeredNs - front.receivedNs) - excluded, withClientMs, how: "front" };
  return client.requestToAnswerMs === null ? { orchestrationMs: null, withClientMs, how: null } : { orchestrationMs: client.requestToAnswerMs - excluded, withClientMs, how: "client" };
}

/**
 * Whether the release's compaction of `workspace`'s chain ran as a phase began at `t0Ms`: started
 * before it, its upload not through by then.
 */
export function compactionAtT0(spans: readonly Span[], workspace: string, t0Ms: number): "running" | "none" {
  const t0 = msToNs(t0Ms);
  const running = spans.some((span) => {
    if (span.name !== "alasio.node_agent.compaction" || span.attributes["alasio.sandbox.name"] !== workspace || span.startNs >= t0) return false;
    const uploaded = childNamed(spans, span, "alasio.node_agent.compaction.upload")?.endNs ?? span.endNs;
    return uploaded > t0;
  });
  return running ? "running" : "none";
}

/** Whether `span` is `ancestor` or under it, among `spans`, by their parents. */
function under(spans: readonly Span[], span: Span, ancestor: { readonly traceId: string; readonly spanId: string }): boolean {
  if (span.traceId !== ancestor.traceId) return false;
  const byId = new Map(spans.filter(({ traceId }) => traceId === span.traceId).map((each) => [each.spanId, each]));
  for (let at: Span | undefined = span, steps = 0; at !== undefined && steps < 64; at = byId.get(at.parentSpanId), steps++) {
    if (at.spanId === ancestor.spanId || at.parentSpanId === ancestor.spanId) return true;
  }
  return false;
}

/**
 * A turn's wait in the gateway, on its own clock: from the arrival of the turn's first request for
 * the session's key `key` at the front, at or after `fromMs` (today the bind that starts the turn),
 * to the moment the front handed the request of the turn's first exec to its proxy, the
 * `alasio.front.forwarded` event of the front's span under the harness's span of the exec `exec`,
 * which the request carried, of the turn's trace; with both moments, or null where either is not
 * traced.
 */
export function turnWait(spans: readonly Span[], key: string, exec: { readonly traceId: string; readonly spanId: string }, fromMs: number): { readonly firstNs: bigint; readonly forwardedNs: bigint; readonly waitMs: number } | null {
  const first = spans.filter((span) => span.name === "alasio.front.request" && span.attributes["alasio.sandbox.key"] === key && span.startNs >= msToNs(fromMs))
    .reduce<Span | null>((earliest, span) => (earliest === null || span.startNs < earliest.startNs ? span : earliest), null);
  const forwarded = spans.filter((span) => span.name === "alasio.front.request" && under(spans, span, exec))
    .flatMap((span) => span.events.filter(({ name }) => name === "alasio.front.forwarded").map(({ atNs }) => atNs))
    .reduce<bigint | null>((earliest, at) => (earliest === null || at < earliest ? at : earliest), null);
  return first && forwarded !== null ? { firstNs: first.startNs, forwardedNs: forwarded, waitMs: ms(forwarded - first.startNs) } : null;
}

/** What alasio asks of a session beside its turn: its bind, and its chat's hint. */
const BESIDE = /^\/(bind|hints)(\/|$)/u;

/** A request of a session's at the gateway's front on a turn's path, as sessionWait reads it. */
export interface SessionRequest {
  readonly method: string;
  readonly path: string;
  /** From the window's start, in ms. */
  readonly atMs: number;
  /** How long the gateway held it for the session, clipped to the window. */
  readonly heldMs: number;
  /** Its answer's status, as the gateway's HTTP server span says it; null where that span is not traced. */
  readonly status: number | null;
  /** One alasio asks beside the turn, which does not wait for it: not of its wait. */
  readonly beside: boolean;
  /** Answered 400 or over, so its caller asks again: held until it does, or to the window's end. */
  readonly refused: boolean;
  /** One the front passes on whose passing is not traced: held whole, and said, as its run is then read with care. */
  readonly unforwarded: boolean;
}

/**
 * What a turn waited on its session inside the gateway, the bar's added latency's own reading: of
 * the session's requests at the front (alasio.front.request of its key `key`), from the turn's first
 * at or after `fromMs` to the last forward of its first exec's request (the front's under the
 * harness's span `exec`, of the turn's trace), the time the gateway held each before handing it to
 * the session's bayma: to its last alasio.front.forwarded event, a re-route's pass after a pod not
 * reached among them; whole, for one the front answers itself (a file written), or one it passes on
 * with no forward traced (`unforwarded`); and, for one refused, 400 or over as the gateway's server
 * span of it says, until its caller asks the same again, or the window's end where it does not. The
 * holds' union, so that two at once count once. What the harness does between requests, its model's
 * T_llm among it, and what bayma takes to answer, the same whatever the session's tier, are not of it.
 * Nor is a bind or a hint alasio asks beside the turn (`beside`), which goes on without waiting for either
 * (../../src/harness/pooled-host.ts): they are said, and what they hold up shows in what the turn asks after. The turn's
 * whole wait (turnWait) would show a turn that waited for one. Nor is what the front asks of the session itself, as to open
 * an MCP session it answered for (../../src/binder/early.ts), or the stream an MCP client listens on, which nothing of the
 * turn waits for.
 *
 * Besides, `pathMs`: the union of the requests' whole spans, bayma's answers in them, which says
 * what a session's tier changes after the front has handed a request on. Null where the turn's first
 * request or its exec's forward is not traced.
 */
export function sessionWait(spans: readonly Span[], key: string, exec: { readonly traceId: string; readonly spanId: string }, fromMs: number): {
  readonly firstNs: bigint;
  readonly forwardedNs: bigint;
  readonly waitMs: number;
  readonly pathMs: number;
  readonly requests: readonly SessionRequest[];
} | null {
  const forwardedNs = spans.filter((span) => span.name === "alasio.front.request" && under(spans, span, exec))
    .flatMap((span) => span.events.filter(({ name }) => name === "alasio.front.forwarded").map(({ atNs }) => atNs))
    .reduce<bigint | null>((latest, at) => (latest === null || at > latest ? at : latest), null);
  const fromNs = msToNs(fromMs);
  const fronts = spans.filter((span) => span.name === "alasio.front.request" && span.attributes["alasio.sandbox.key"] === key && span.startNs >= fromNs)
    .toSorted((a, b) => (a.startNs < b.startNs ? -1 : a.startNs > b.startNs ? 1 : 0));
  const firstNs = fronts[0]?.startNs;
  if (forwardedNs === null || firstNs === undefined) return null;
  const onPath = fronts.filter(({ startNs }) => startNs < forwardedNs);
  const clip = (ns: bigint): bigint => (ns > forwardedNs ? forwardedNs : ns);
  const statusOf = (span: Span): number | null => {
    const said = spans.find((each) => each.traceId === span.traceId && each.spanId === span.parentSpanId)?.attributes["http.response.status_code"];
    return said === undefined ? null : Number(said);
  };
  const held: (readonly [bigint, bigint])[] = [];
  const whole: (readonly [bigint, bigint])[] = [];
  const requests = onPath.map((span): SessionRequest => {
    const method = span.attributes["http.request.method"] ?? "";
    const path = span.attributes["url.path"] ?? "";
    const status = statusOf(span);
    const refused = status !== null && status >= 400;
    const forwards = span.events.filter(({ name }) => name === "alasio.front.forwarded").map(({ atNs }) => atNs);
    const unforwarded = forwards.length === 0 && !answeredByFront(path) && span.attributes["alasio.front.early"] !== "true";
    // Asked again: the same request of the session's, after this one's answer.
    const again = refused ? onPath.find((each) => each.startNs >= span.endNs && each.attributes["url.path"] === path && each.attributes["http.request.method"] === method) : undefined;
    const until = refused ? (again?.startNs ?? forwardedNs) : forwards.length === 0 ? span.endNs : forwards.reduce((latest, at) => (at > latest ? at : latest));
    const beside = BESIDE.test(path) || span.attributes["alasio.front.own"] === "true" || (method === "GET" && path === MCP_PATH);
    if (!beside) held.push([span.startNs, clip(until)]);
    whole.push([span.startNs, clip(span.endNs)]);
    return { method, path, atMs: ms(span.startNs - firstNs), heldMs: ms(clip(until) - span.startNs), status, beside, refused, unforwarded };
  });
  return { firstNs, forwardedNs, waitMs: ms(unionNs(held)), pathMs: ms(unionNs(whole)), requests };
}

/**
 * The round trips from the gateway to the session's bayma on a turn's path, the bounds' rpc term: of each of the session's
 * requests the front passed on and saw answered before `forwardedNs` (the exec's own forward, as sessionWait says it), whose
 * trace holds bayma's span of it (its MCP method's, of the service bayma) within its answer, from its last forward to its end
 * less bayma's span; in ms, in the order of the requests. A request bayma answers with no span of its own, a notification's,
 * says none.
 */
export function rpcTrips(spans: readonly Span[], key: string, firstNs: bigint, forwardedNs: bigint): number[] {
  return spans
    .filter((span) => span.name === "alasio.front.request" && span.attributes["alasio.sandbox.key"] === key && span.startNs >= firstNs && span.endNs <= forwardedNs)
    .toSorted((a, b) => (a.startNs < b.startNs ? -1 : a.startNs > b.startNs ? 1 : 0))
    .flatMap((front) => {
      const forwards = front.events.filter(({ name }) => name === "alasio.front.forwarded").map(({ atNs }) => atNs);
      if (forwards.length === 0) return [];
      const passed = forwards.reduce((latest, at) => (at > latest ? at : latest));
      const served = spans.filter((span) => span.service === "bayma" && span.traceId === front.traceId && span.startNs >= passed && span.endNs <= front.endNs)
        .reduce<bigint | null>((longest, span) => (longest === null || span.endNs - span.startNs > longest ? span.endNs - span.startNs : longest), null);
      return served === null ? [] : [ms(front.endNs - passed - served)];
    });
}

/** The length of the union of `intervals`, each from its start to its end. */
function unionNs(intervals: readonly (readonly [bigint, bigint])[]): bigint {
  let total = 0n;
  let reached: bigint | null = null;
  for (const [start, end] of intervals.toSorted(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
    const from = reached === null || start > reached ? start : reached;
    if (end > from) total += end - from;
    if (reached === null || end > reached) reached = end;
  }
  return total;
}
