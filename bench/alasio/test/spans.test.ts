import assert from "node:assert/strict";
import { test } from "node:test";

import { checkpointAfter, compactionAtT0, frontWindow, liveDurableMs, orchestration, releaseDurableMs, resumeSteps, rpcTrips, sessionWait, type Span, turnWait } from "../spans.ts";

/** A span of `name`, from `startMs` to `endMs` on the wall clock. */
function span(name: string, startMs: number, endMs: number, more: Partial<Omit<Span, "name" | "startNs" | "endNs">> = {}): Span {
  return {
    name,
    service: "alasio",
    traceId: "t1",
    spanId: `${name}@${startMs}`,
    parentSpanId: "",
    attributes: { "alasio.sandbox.name": "fs-1" },
    events: [],
    links: [],
    ...more,
    startNs: BigInt(startMs) * 1_000_000n,
    endNs: BigInt(endMs) * 1_000_000n,
  };
}

/** `child`, a child of `parent`, in its trace. */
const under = (parent: Span, child: Span): Span => ({ ...child, traceId: parent.traceId, parentSpanId: parent.spanId });

test("a live save is durable as its checkpoint's manifest is committed, from its ask", () => {
  const live = span("alasio.node_agent.checkpoint", 1000, 5000, { attributes: { "alasio.sandbox.name": "fs-1", "alasio.snapshot.live": "true" } });
  const spans = [live, under(live, span("alasio.node_agent.checkpoint.commit", 4000, 4600))];
  assert.equal(liveDurableMs(spans, "fs-1", 900), 3600);
  // Not another workspace's, nor one asked before the phase, nor a release's.
  assert.equal(liveDurableMs(spans, "fs-2", 900), null);
  assert.equal(liveDurableMs(spans, "fs-1", 1100), null);
  assert.equal(checkpointAfter(spans, "fs-1", 900, false), null);
});

test("a release is durable from its arrival at the front to its checkpoint's commit, a checkpoint whose commit is not traced saying nothing", () => {
  const arrived = span("alasio.front.request", 2000, 9000, { traceId: "t2", attributes: { "alasio.sandbox.key": "key-1", "url.path": "/release", "alasio.sandbox.name": "fs-1" } });
  const taken = span("alasio.node_agent.checkpoint", 2100, 8000, { traceId: "t2", attributes: { "alasio.sandbox.name": "fs-1", "alasio.snapshot.live": "false" } });
  const committed = under(taken, span("alasio.node_agent.checkpoint.commit", 7000, 7500));
  assert.equal(releaseDurableMs([arrived, taken, committed], "fs-1", "key-1", 1500), 5500);
  assert.equal(releaseDurableMs([arrived, taken], "fs-1", "key-1", 1500), null);
});

test("a resume says runsc's resume with the hook as its step's length, and the policy wait as its attribute", () => {
  const resumed = span("alasio.node_agent.resume", 3000, 4500, { attributes: { "alasio.sandbox.name": "fs-1", "alasio.resume.policy_wait_ms": "212" } });
  const spans = [resumed, under(resumed, span("alasio.node_agent.resume.runsc", 3300, 4100))];
  assert.deepEqual(resumeSteps(spans, "fs-1", 2900), { runscResumeMs: 800, policyWaitMs: 212 });
  assert.deepEqual(resumeSteps(spans, "fs-1", 3100), { runscResumeMs: null, policyWaitMs: null });
});

test("a restore's orchestration is of the gateway's part of its first request, from its receipt at the front to bayma's answer of initialize, less runsc's restore and resume; the client's start and handshake are not of it", () => {
  // The probe's t0 at 1000; its first request at the front 55 ms on; the bind, then bayma's initialize; its answer at 1700.
  const front = span("alasio.front.request", 1055, 1700, { traceId: "bind", spanId: "front" });
  const initialize = span("initialize", 1650, 1690, { traceId: "bind", service: "bayma", attributes: {} });
  const next = span("alasio.front.request", 1740, 1750, { traceId: "next" });
  // Another workspace's initialize, in its own trace, earlier, which is not this one's.
  const other = span("initialize", 1100, 1110, { traceId: "other", service: "bayma", attributes: {} });
  // The run's next restore of the workspace, a minute on: its first request and bayma's initialize, of no use to this one's.
  const later = span("alasio.front.request", 61_000, 63_000, { traceId: "later" });
  const laterInitialize = span("initialize", 62_000, 62_100, { traceId: "later", service: "bayma", attributes: {} });
  const measured = { firstExecMs: 900, probeExecMs: 100, toRunningMs: 300, runscResumeMs: 150 };
  const client = { refused: false, requestToAnswerMs: 650 };
  assert.deepEqual(orchestration([other, front, initialize, next, later, laterInitialize], "fs-1", 1000, measured, client), { orchestrationMs: 645 - 450, withClientMs: 800 - 450, how: "front" });
  // Without bayma's span, the first request is the one that carried it, though a later restore's bayma said its own, unless the
  // client was refused and asked again.
  assert.deepEqual(frontWindow([front, next, later, laterInitialize], "fs-1", 1000, 1900, false), { receivedNs: 1_055_000_000n, answeredNs: 1_700_000_000n });
  assert.equal(frontWindow([front, next], "fs-1", 1000, 1900, true), null);
  // Without the front's spans, the client's own view of it, said so.
  assert.deepEqual(orchestration([], "fs-1", 1000, measured, client), { orchestrationMs: 650 - 450, withClientMs: 350, how: "client" });
  assert.deepEqual(orchestration([], "fs-1", 1000, measured, { refused: false, requestToAnswerMs: null }), { orchestrationMs: null, withClientMs: 350, how: null });
  // Without runsc's resume, none.
  assert.deepEqual(orchestration([front, initialize], "fs-1", 1000, { ...measured, runscResumeMs: null }, client), { orchestrationMs: null, withClientMs: null, how: null });
});

test("a compaction runs at a phase's start where it began before it and its upload ended after", () => {
  const compaction = span("alasio.node_agent.compaction", 1000, 9000);
  const uploaded = under(compaction, span("alasio.node_agent.compaction.upload", 4000, 6000));
  assert.equal(compactionAtT0([compaction, uploaded], "fs-1", 5000), "running");
  assert.equal(compactionAtT0([compaction, uploaded], "fs-1", 7000), "none");
  assert.equal(compactionAtT0([compaction, uploaded], "fs-1", 500), "none");
  // Without its upload's step, the compaction's own end.
  assert.equal(compactionAtT0([compaction], "fs-1", 7000), "running");
});

test("a turn waits from its first request for the session's key at the front to the forward of its exec's request, the one under the harness's span of it in the turn's trace", () => {
  const bind = span("alasio.front.request", 10_000, 12_000, { traceId: "turn", attributes: { "alasio.sandbox.key": "key-1", "url.path": "/bind" } });
  // The turn's other requests, of its trace too, forwarded before the exec's.
  const initialize = span("alasio.front.request", 15_000, 15_050, { traceId: "turn", attributes: { "alasio.sandbox.key": "key-1" }, events: [{ name: "alasio.front.forwarded", atNs: 15_010_000_000n }] });
  const exec = span("bayma.exec", 15_090, 15_400, { traceId: "turn", spanId: "exec" });
  const served = span("POST", 15_100, 15_300, { traceId: "turn", spanId: "served", parentSpanId: "exec" });
  const front = span("alasio.front.request", 15_100, 15_300, { traceId: "turn", parentSpanId: "served", attributes: { "alasio.sandbox.key": "key-1" }, events: [{ name: "alasio.front.forwarded", atNs: 15_120_000_000n }] });
  const earlier = span("alasio.front.request", 1000, 1100, { traceId: "before", attributes: { "alasio.sandbox.key": "key-1" } });
  const spans = [earlier, bind, initialize, exec, served, front];
  assert.deepEqual(turnWait(spans, "key-1", { traceId: "turn", spanId: "exec" }, 9000), { firstNs: 10_000_000_000n, forwardedNs: 15_120_000_000n, waitMs: 5120 });
  assert.equal(turnWait([bind, initialize, exec], "key-1", { traceId: "turn", spanId: "exec" }, 9000), null);
  assert.equal(turnWait(spans, "key-2", { traceId: "turn", spanId: "exec" }, 9000), null);
});

/**
 * A request of the session `key-1` at the front, from `startMs` to `endMs`, of `method` and `path`, passed on at `forwardedMs`,
 * under the gateway's HTTP server span of it, which says its answer's `status` where one is given: the two spans.
 */
function request(startMs: number, endMs: number, method: string, path: string, forwardedMs: readonly number[], status?: number, more: Partial<Span> = {}): Span[] {
  const traceId = more.traceId ?? `trace@${startMs}`;
  const served = span(method, startMs, endMs, { service: "alasio-sandbox-gateway", traceId, spanId: `served@${startMs}`, parentSpanId: more.parentSpanId ?? "", attributes: status === undefined ? {} : { "http.response.status_code": String(status) } });
  const front = span("alasio.front.request", startMs, endMs, {
    traceId, spanId: `front@${startMs}`, parentSpanId: served.spanId,
    attributes: { "alasio.sandbox.key": "key-1", "http.request.method": method, "url.path": path },
    events: forwardedMs.map((at) => ({ name: "alasio.front.forwarded", atNs: BigInt(at) * 1_000_000n })),
  });
  return [served, front];
}

/** The harness's span of the turn's first exec, and its request at the front, under it, from `startMs` to `endMs`, passed on at `forwardedMs`. */
function execRequest(startMs: number, endMs: number, forwardedMs: readonly number[], status = 200): Span[] {
  const exec = span("bayma.exec", startMs - 10, endMs + 10, { traceId: "turn", spanId: "exec" });
  return [exec, ...request(startMs, endMs, "POST", "/mcp", forwardedMs, status, { traceId: "turn", parentSpanId: "exec" })];
}

const EXEC = { traceId: "turn", spanId: "exec" };

test("a turn's session wait is the gateway's hold of each of the session's requests on its path: those it answers whole, those it passes on until they are; bayma's answers, the harness's time between them, and what is asked beside the turn, the bind, the hint, the front's own requests and an MCP client's stream, not of it", () => {
  const spans = [
    // Before the turn's message: not of it.
    ...request(1000, 1100, "POST", "/bind", [], 200),
    ...request(10_000, 10_030, "POST", "/bind", [], 200),
    ...request(10_100, 10_102, "PUT", "/hints/main/1001", [], 204),
    // A file its prompt names, written.
    ...request(10_200, 10_230, "PUT", "/workspace/files", [], 204),
    // The MCP initialize, passed on 1 ms in, bayma answering for 20 ms more.
    ...request(10_400, 10_421, "POST", "/mcp", [10_401], 200),
    // The tools it asks for next, answered by the front itself; and what the front asks of bayma to open the session it answered for.
    ...request(10_430, 10_431, "POST", "/mcp", [], 200).map((each) => ({ ...each, attributes: { ...each.attributes, "alasio.front.early": "true" } })),
    ...request(10_440, 10_449, "POST", "/mcp", [10_448], 200).map((each) => ({ ...each, attributes: { ...each.attributes, "alasio.front.own": "true" } })),
    // The stream an MCP client listens on, passed on as it opens: nothing waits for it.
    ...request(10_450, 10_455, "GET", "/mcp", [10_451], 200),
    ...execRequest(13_500, 13_700, [13_502]),
    // After the exec's forward: not of it.
    ...request(14_000, 14_010, "POST", "/mcp", [14_001], 200),
  ];
  const waited = sessionWait(spans, "key-1", EXEC, 9000);
  assert.ok(waited);
  assert.equal(waited.firstNs, 10_000_000_000n);
  assert.equal(waited.forwardedNs, 13_502_000_000n);
  // 30 + 1 + 1 + 2.
  assert.equal(waited.waitMs, 34);
  // The requests whole: 30 + 2 + 30 + 21 + 1 + 9 + 5 + the exec's 2 to the window's end.
  assert.equal(waited.pathMs, 100);
  assert.deepEqual(waited.requests.map(({ path, heldMs, beside, refused, unforwarded }) => [path, heldMs, beside, refused, unforwarded]), [
    ["/bind", 30, true, false, false], ["/hints/main/1001", 2, true, false, false], ["/workspace/files", 30, false, false, false], ["/mcp", 1, false, false, false], ["/mcp", 1, false, false, false], ["/mcp", 8, true, false, false], ["/mcp", 1, true, false, false], ["/mcp", 2, false, false, false],
  ]);
  // Its first request or its exec's forward not traced: not told.
  assert.equal(sessionWait(spans.filter(({ traceId }) => traceId !== "turn"), "key-1", EXEC, 9000), null);
  assert.equal(sessionWait(spans, "key-2", EXEC, 9000), null);
});

test("holds at once count once", () => {
  // Two files written at once.
  const spans = [...request(10_000, 10_040, "PUT", "/workspace/files", [], 200), ...request(10_010, 10_050, "PUT", "/workspace/files", [], 200), ...execRequest(10_100, 10_200, [10_105])];
  assert.equal(sessionWait(spans, "key-1", EXEC, 9000)?.waitMs, 55);
});

test("a refused request is held until its caller asks the same again, or to the window's end where it does not", () => {
  // A file's write refused 503 for 30 ms, asked again 500 ms later, after another request of the session's.
  const askedAgain = [...request(10_000, 10_030, "PUT", "/workspace/files", [], 503), ...request(10_100, 10_101, "PUT", "/hints/main/1001", [], 204), ...request(10_530, 10_540, "PUT", "/workspace/files", [], 200), ...execRequest(11_000, 11_100, [11_001])];
  const again = sessionWait(askedAgain, "key-1", EXEC, 9000);
  // 530 to the write asked again, its 10, the exec's 1.
  assert.equal(again?.waitMs, 541);
  assert.deepEqual(again?.requests.map(({ refused, status }) => [refused, status]), [[true, 503], [false, 204], [false, 200], [false, 200]]);
  // Asked no more: held to the exec's forward.
  const notAgain = [...request(10_000, 10_030, "PUT", "/workspace/files", [], 503), ...execRequest(11_000, 11_100, [11_001])];
  assert.equal(sessionWait(notAgain, "key-1", EXEC, 9000)?.waitMs, 1001);
  // Its answer's status not traced: held as answered.
  const untold = [...request(10_000, 10_030, "PUT", "/workspace/files", [], undefined), ...execRequest(11_000, 11_100, [11_001])];
  assert.deepEqual(sessionWait(untold, "key-1", EXEC, 9000)?.requests.map(({ heldMs, status, refused }) => [heldMs, status, refused]), [[30, null, false], [1, 200, false]]);
});

test("a request routed anew, its first pod not reached, is held until its last forward, the exec's own among them", () => {
  // Passed on at 10_402, its pod gone, routed anew and passed on again at 10_480.
  const spans = [...request(10_000, 10_010, "PUT", "/workspace/files", [], 200), ...request(10_400, 10_500, "POST", "/mcp", [10_402, 10_480], 200), ...execRequest(11_000, 11_300, [11_001, 11_090])];
  const waited = sessionWait(spans, "key-1", EXEC, 9000);
  assert.equal(waited?.forwardedNs, 11_090_000_000n);
  assert.equal(waited?.waitMs, 10 + 80 + 90);
});

test("a round trip from the gateway to bayma is a passed request's time from its last forward to its answer, less bayma's own span of it; one bayma answers with none, or answered past the window, says none", () => {
  const initialize = request(10_400, 10_421, "POST", "/mcp", [10_401], 200);
  const notified = request(10_430, 10_436, "POST", "/mcp", [10_431], 202);
  // Routed anew: from its second forward.
  const called = request(10_450, 10_480, "POST", "/mcp", [10_452, 10_460], 200);
  const spans = [
    ...request(10_000, 10_030, "POST", "/bind", [], 200),
    ...initialize, span("initialize", 10_410, 10_412, { service: "bayma", traceId: initialize[1]?.traceId ?? "" }),
    ...notified,
    // Its handler's span and one under it: the outer one is bayma's.
    ...called, span("tools/call", 10_465, 10_475, { service: "bayma", traceId: called[1]?.traceId ?? "" }), span("inner", 10_466, 10_470, { service: "bayma", traceId: called[1]?.traceId ?? "" }),
    // Answered after the window's end.
    ...execRequest(11_000, 11_300, [11_001]), span("tools/call", 11_010, 11_200, { service: "bayma", traceId: "turn" }),
  ];
  assert.deepEqual(rpcTrips(spans, "key-1", 10_000_000_000n, 11_001_000_000n), [20 - 2, 20 - 10]);
});

test("a request the front passes on with no forward traced is held whole and said so; one it answers itself is not said", () => {
  const spans = [...request(10_000, 10_010, "POST", "/bind", [], 200), ...request(10_400, 10_460, "POST", "/mcp", [], 200), ...execRequest(11_000, 11_300, [11_001])];
  const waited = sessionWait(spans, "key-1", EXEC, 9000);
  assert.equal(waited?.waitMs, 60 + 1);
  assert.deepEqual(waited?.requests.map(({ path, unforwarded }) => [path, unforwarded]), [["/bind", false], ["/mcp", true], ["/mcp", false]]);
});
