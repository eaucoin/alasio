/**
 * The fixture driver: one program (its bundle, dist/driver.mjs), run in alasio's pod, which
 * reaches a bayma over MCP streamable HTTP and nothing else.
 *
 *   node driver.mjs setup  --url U [--header 'Name: value']... [--header-stdin] --fixture F --size-mib N --run-id R [--rate-mib-s X] [--workspace /workspace]
 *   node driver.mjs mark   --url U [--header ...] --session S --fixture F
 *   node driver.mjs gaps   --url U [--header ...] --session S --fixture F
 *   node driver.mjs probe  --url U [--header ...] --session S --fixture F --run-id R [--t0-ns T]
 *   node driver.mjs first  --url U [--header ...] --session S --fixture F
 *   node driver.mjs step   --url U [--header ...] --session S
 *   node driver.mjs close  --url U [--header ...] --session S
 *   node driver.mjs code   --fixture F --method M
 *   node driver.mjs now
 *
 * --header-stdin reads one more header, 'Name: value', from the first line of the program's
 * input, for one that is to be in no command's arguments. Each prints one JSON object. Every
 * time it reports is CLOCK_MONOTONIC in nanoseconds (process.hrtime.bigint()), which the
 * runner's processes and containers share.
 */
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { parseArgs } from "node:util";

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import type { CallToolResult } from "@modelcontextprotocol/sdk/types.js";

import { codeOf, kindsOf, RUNTIMES } from "./runtimes.ts";
import { failuresOf, firstOfTask, isTaskOrGroup, markerOfVerify, type Run, runOf, setupTask, stepTask, verifyTask, watchTask } from "./task-run.ts";

export const FIXTURES = ["idle", "poller", "fan-out", "saturating", "saturating-4", "repl-bun", "repl-bun-checkpointed", "repl-python", "repl-python-checkpointed", "runtimes"] as const;
export type Fixture = (typeof FIXTURES)[number];

/** The fixtures' sources, as the bundle embeds them, or read beside this file when it runs unbundled. */
declare const FIXTURE_SOURCES: Readonly<Record<string, string>> | undefined;
const source = (name: string): string =>
  typeof FIXTURE_SOURCES === "undefined" ? readFileSync(new URL(`./fixtures/${name}`, import.meta.url), "utf8") : (FIXTURE_SOURCES[name] ?? "");

/** How long any one call may take: a restore through alasio's gateway answers the first only once its pod has started. */
const CALL_TIMEOUT_MS = 900_000;
/** How long a probe retries a bayma that is not there yet, as one being restored is not: a restore's bound (the design's section 5). */
const CONNECT_TIMEOUT_MS = 300_000;
/** How long setup lets the fixture run before it measures its steady rate. */
const STEADY_MS = 10_000;
/** The execs of work setup runs in a realistic fixture after installing it, as an agent's session runs a few. */
const WORK_EXECS = 3;

export const now = (): bigint => process.hrtime.bigint();
const ms = (from: bigint, to: bigint): number => Number(to - from) / 1e6;
const sleep = (wait: number) => new Promise<void>((resolve) => setTimeout(resolve, wait));

/** The runtime a fixture runs in. */
export const runtimeOf = (fixture: Fixture): "bun" | "python" => (fixture === "fan-out" || fixture.startsWith("repl-python") ? "python" : "bun");

/** Whether a fixture is a realistic REPL session (fixtures/repl.bun.js, fixtures/repl.py), which setup works with a few execs. */
const realistic = (fixture: Fixture): boolean => fixture.startsWith("repl-");

/** The marker a fixture holds live: what the driver compares what it reads back with. */
export const markerOf = (runId: string, fixture: Fixture): string => createHash("sha256").update(`${runId}/${fixture}`).digest("hex");

/** What bayma's exec and wait answer, as far as the driver reads them. */
interface ExecAnswer {
  readonly exec_id?: string;
  readonly done?: boolean;
  readonly next_seq?: number;
  readonly stdout_text?: string;
  readonly stderr_text?: string;
  readonly error_text?: string;
  readonly result_text?: string;
  readonly notice?: string;
}

/** A bayma's MCP endpoint: its URL and the headers every request carries. */
export interface Endpoint {
  readonly url: string;
  readonly headers: Readonly<Record<string, string>>;
}

/** When a client first asked anything, and when its MCP initialize was last answered, as timedFetch notes them. */
export interface Asked {
  first_request_ns: string | null;
  initialize_answered_ns: string | null;
}

/**
 * How the probe's connection went: each attempt refused, when and why, when it first asked, when
 * its initialize was answered, and when its MCP session was initialized.
 */
const connecting: Asked & { refusals: string[]; initialized_ns: string | null } = { refusals: [], first_request_ns: null, initialize_answered_ns: null, initialized_ns: null };

/**
 * `fetchImpl`, noting on `asked` when it is first asked anything, and when it answers an MCP
 * initialize, its answer's headers come: what of a first request is the client's own, its start
 * before it asks and its handshake after the answer, told from the server's.
 */
export function timedFetch(asked: Asked, fetchImpl: typeof fetch = fetch): (url: string | URL, init?: RequestInit) => Promise<Response> {
  return async (url, init) => {
    asked.first_request_ns ??= String(now());
    const response = await fetchImpl(url, init);
    if (response.ok && typeof init?.body === "string" && /"method"\s*:\s*"initialize"/u.test(init.body)) asked.initialize_answered_ns = String(now());
    return response;
  };
}

/** A connected client of a bayma. */
export class Bayma {
  private readonly client: Client;

  private constructor(client: Client) {
    this.client = client;
  }

  static async connect({ url, headers }: Endpoint, timed?: Asked): Promise<Bayma> {
    const client = new Client({ name: "alasio-bench-driver", version: "1.0.0" });
    await client.connect(new StreamableHTTPClientTransport(new URL(url), { requestInit: { headers: { ...headers } }, ...(timed === undefined ? {} : { fetch: timedFetch(timed) }) }), { timeout: CALL_TIMEOUT_MS });
    return new Bayma(client);
  }

  /** Connects, retrying every 10 ms while nothing answers, as a bayma being restored does not yet. */
  static async connectWhenUp(endpoint: Endpoint): Promise<Bayma> {
    const deadline = Date.now() + CONNECT_TIMEOUT_MS;
    for (;;) {
      try {
        const connected = await Bayma.connect(endpoint, connecting);
        connecting.initialized_ns = String(now());
        return connected;
      } catch (error) {
        connecting.refusals.push(`${Date.now()} ${statusOf(error) ?? ""} ${String(error instanceof Error ? error.message : error).slice(0, 200)}`);
        if (Date.now() > deadline || !refused(error)) throw error;
        // A server that answered to be asked again (502, 503, 504), as a bayma whose restore's hook has not come yet does, is asked a second on, as its Retry-After says.
        await sleep(statusOf(error) === undefined ? 10 : 1000);
      }
    }
  }

  async call<T>(name: string, args: Record<string, unknown>): Promise<T> {
    const result = (await this.client.callTool({ name, arguments: args }, undefined, { timeout: CALL_TIMEOUT_MS })) as CallToolResult;
    const text = result.content.find((part) => part.type === "text")?.text ?? "";
    if (result.isError) throw new Error(`bayma's ${name} failed: ${text}`);
    return (result.structuredContent as T | undefined) ?? (JSON.parse(text) as T);
  }

  /** Runs `code` to its end: its stdout and stderr whole, and bayma's notice, if it gave one. */
  async exec(sessionId: string, code: string): Promise<{ readonly stdout: string; readonly stderr: string; readonly notice: string | null }> {
    let answer = await this.call<ExecAnswer>("exec", { session_id: sessionId, code, yield_time_ms: 300_000 });
    let stdout = answer.stdout_text ?? "";
    let stderr = answer.stderr_text ?? "";
    // What a Lean session's commands say comes as the exec's result.
    let result = answer.result_text ?? "";
    const notice = answer.notice ?? null;
    while (answer.done === false) {
      answer = await this.call<ExecAnswer>("wait", { session_id: sessionId, exec_id: answer.exec_id, from_seq: answer.next_seq, yield_time_ms: 300_000 });
      stdout += answer.stdout_text ?? "";
      stderr += answer.stderr_text ?? "";
      result += answer.result_text ?? "";
    }
    if (answer.error_text) throw new Error(`the exec failed: ${answer.error_text}${notice === null ? "" : `; bayma's notice: ${notice}`}`);
    return { stdout: stdout + (stdout === "" ? result : ""), stderr, notice };
  }

  /** Runs `code`, which prints `BENCH:<json>`, and parses that line; with the exec's stderr. */
  async bench<T>(sessionId: string, code: string): Promise<{ readonly value: T; readonly stderr: string; readonly notice: string | null }> {
    const { stdout, stderr, notice } = await this.exec(sessionId, code);
    const line = stdout.split("\n").findLast((each) => each.startsWith("BENCH:"));
    if (line === undefined) throw new Error(`the exec printed no result: ${stdout.slice(-2000)}`);
    return { value: JSON.parse(line.slice("BENCH:".length)) as T, stderr, notice };
  }

  private readonly taken = new Set<string>();

  /** Takes control of the sessions it has not taken yet. */
  async take(...ids: readonly string[]): Promise<void> {
    for (const id of ids) {
      if (this.taken.has(id)) continue;
      await this.call("session.acquire_controller", { session_id: id });
      this.taken.add(id);
    }
  }

  /** Lets go of every session taken, those `more` names among them. */
  async release(...more: readonly string[]): Promise<void> {
    for (const id of [...this.taken, ...more]) await this.call("session.release_controller", { session_id: id }).catch(() => undefined);
    this.taken.clear();
  }

  close(): Promise<void> {
    return this.client.close();
  }
}

/** The HTTP status an MCP request was answered with, where it was: the SDK's StreamableHTTPError's `code`, whose message holds none. */
function statusOf(error: unknown): number | undefined {
  const code = (error as { readonly code?: unknown }).code;
  return typeof code === "number" && code >= 100 ? code : undefined;
}

/** Whether `error` is of a server that is not there, or not yet answering, or asking to be asked again. */
function refused(error: unknown): boolean {
  const status = statusOf(error);
  if (status === 502 || status === 503 || status === 504) return true;
  const said = `${error instanceof Error ? `${error.message} ${String((error as { cause?: unknown }).cause)}` : String(error)}`;
  return /ECONNREFUSED|ECONNRESET|EHOSTUNREACH|ENETUNREACH|fetch failed|socket hang up|UND_ERR|other side closed|502|503|504/u.test(said);
}

/** The code that calls the fixture's `method` and prints what it answers. */
export function call(fixture: Fixture, method: string): string {
  return runtimeOf(fixture) === "python"
    ? `import json\nprint("BENCH:" + json.dumps(bench.${method}()))`
    : `console.log("BENCH:" + JSON.stringify(await globalThis.bench.${method}()))`;
}

/** The setup exec: the fixture's source, given its parameters. */
function installer(fixture: Fixture, params: Record<string, unknown>): string {
  const json = JSON.stringify(params);
  return runtimeOf(fixture) === "python"
    ? `import json\nPARAMS = json.loads(${JSON.stringify(json)})\n${source(realistic(fixture) ? "repl.py" : "fan-out.py")}`
    : `const PARAMS = ${json};\n${source(realistic(fixture) ? "repl.bun.js" : "bench.bun.js")}`;
}

/** Runs `use` with a client of `endpoint` holding control of `sessionId`, which it lets go of after. */
async function controlling<T>(endpoint: Endpoint, sessionId: string, use: (bayma: Bayma) => Promise<T>, connect = Bayma.connect): Promise<T> {
  const bayma = await connect(endpoint);
  try {
    await bayma.call("session.acquire_controller", { session_id: sessionId });
    try {
      return await use(bayma);
    } finally {
      await bayma.call("session.release_controller", { session_id: sessionId });
    }
  } finally {
    await bayma.close();
  }
}

export interface SetupOptions {
  readonly fixture: Fixture;
  readonly sizeMib: number;
  readonly runId: string;
  readonly rateMibS: number;
  readonly workspace: string;
  /** The runtimes' sessions, where they are set up already. */
  readonly sides?: Record<string, string>;
}

export async function setup(endpoint: Endpoint, { fixture, sizeMib, runId, rateMibS, workspace, sides }: SetupOptions): Promise<Record<string, unknown>> {
  const bayma = await Bayma.connect(endpoint);
  try {
    if (isTaskOrGroup(fixture)) return await setupTask(bayma, { fixture, sizeMib, runId, workspace }, source);
    const { session } = await bayma.call<{ session: { session_id: string } }>("session.create", { runtime: runtimeOf(fixture), title: `bench ${fixture} ${runId}`, cwd: workspace });
    const started = now();
    const { value: installed } = await bayma.bench<Record<string, unknown>>(session.session_id, installer(fixture, { fixture, sizeMib, runId, rateMibS, workspace }));
    const installedAt = now();
    const worked: Record<string, unknown>[] = [];
    if (realistic(fixture)) for (let exec = 0; exec < WORK_EXECS; exec++) worked.push((await bayma.bench<Record<string, unknown>>(session.session_id, call(fixture, "work"))).value);
    if (fixture === "runtimes") await (sides ? keepSides(bayma, session.session_id, sides) : setupRuntimes(bayma, session.session_id, workspace));
    await sleep(STEADY_MS);
    const { value: steady } = await bayma.bench<Record<string, unknown>>(session.session_id, call(fixture, "baseline"));
    await bayma.call("session.release_controller", { session_id: session.session_id });
    return { session_id: session.session_id, fixture, size_mib: sizeMib, install_ms: ms(started, installedAt), ...installed, ...(worked.length === 0 ? {} : { worked }), ...steady };
  } finally {
    await bayma.close();
  }
}

/** A runtime's session; one whose files the runner's disk is still reading for the first time may pass bayma's 20 s to start, and is asked again. */
async function started(bayma: Bayma, runtime: string, workspace: string): Promise<{ session: { session_id: string } }> {
  for (let tries = 1; ; tries++) {
    try {
      return await bayma.call("session.create", { runtime, title: `kinds ${runtime}`, cwd: workspace });
    } catch (error) {
      if (tries === 4) throw new Error(`${runtime} did not start in ${tries} tries: ${String(error instanceof Error ? error.message : error)}`);
    }
  }
}

/**
 * One start of a C# session, closed again, which fetches the packages its next start then has, and how long the package
 * server took to answer the session's own Bun before it: a try of its own, for an endpoint whose token is good for minutes.
 */
export async function warmDotnet(endpoint: Endpoint, workspace: string): Promise<Record<string, unknown>> {
  const bayma = await Bayma.connect(endpoint);
  try {
    const { session } = await bayma.call<{ session: { session_id: string } }>("session.create", { runtime: "bun", title: "reach", cwd: workspace });
    const { value: reach } = await bayma.bench<Record<string, unknown>>(
      session.session_id,
      `const reachAt = performance.now(); const reachStatus = await fetch("https://api.nuget.org/v3/index.json", { signal: AbortSignal.timeout(15000) }).then((answer) => answer.status, (error) => String(error)); console.log("BENCH:" + JSON.stringify({ status: reachStatus, ms: performance.now() - reachAt }));`,
    );
    await bayma.call("session.close", { session_id: session.session_id });
    const at = now();
    try {
      const { session: dotnet } = await bayma.call<{ session: { session_id: string } }>("session.create", { runtime: "dotnet-script", title: "warm", cwd: workspace });
      const took = ms(at, now());
      await bayma.call("session.close", { session_id: dotnet.session_id });
      return { started: true, ms: took, reach };
    } catch (error) {
      return { started: false, ms: ms(at, now()), reach, failure: String(error instanceof Error ? error.message : error) };
    }
  } finally {
    await bayma.close();
  }
}

/** A session per runtime beside the fixture's own, each holding every kind of live state it can (./runtimes.ts), their ids kept in the fixture's session. */
async function setupRuntimes(bayma: Bayma, sessionId: string, workspace: string): Promise<Record<string, string>> {
  const sides: Record<string, string> = {};
  for (const { runtime } of RUNTIMES) sides[runtime] = await setupRuntime(bayma, runtime, workspace);
  await keepSides(bayma, sessionId, sides);
  return sides;
}

const keepSides = (bayma: Bayma, sessionId: string, sides: Record<string, string>) => bayma.exec(sessionId, `globalThis.benchSides = ${JSON.stringify(sides)}; void 0`);

/** A session of `name`, holding its live state: its id. */
async function setupRuntime(bayma: Bayma, name: string, workspace: string): Promise<string> {
  const found = RUNTIMES.find(({ runtime }) => runtime === name);
  if (!found || found.check === "") throw new Error(`no check of ${name}`);
  const { session } = await started(bayma, name, workspace);
  for (const code of found.define) await bayma.exec(session.session_id, codeOf(code, name, workspace));
  await bayma.call("session.release_controller", { session_id: session.session_id });
  return session.session_id;
}

/** How long a runtime's check may take: one that waits on something gone fails alone. */
const RUNTIME_CHECK_MS = 30_000;

/** What each runtime's session still holds, by kind, or why its check failed; and bayma's notice to it. */
async function checkRuntimes(bayma: Bayma, sessionId: string): Promise<Record<string, unknown>> {
  const { value: sides } = await bayma.bench<Record<string, string>>(sessionId, 'console.log("BENCH:" + JSON.stringify(globalThis.benchSides))');
  const said: Record<string, unknown> = {};
  for (const { runtime, check } of RUNTIMES) {
    const side = sides[runtime] ?? "";
    try {
      await bayma.call("session.acquire_controller", { session_id: side });
      const { stdout, notice } = await Promise.race([bayma.exec(side, codeOf(check, runtime, "")), sleep(RUNTIME_CHECK_MS).then((): never => { throw new Error(`no answer in ${RUNTIME_CHECK_MS / 1000} s`); })]);
      said[runtime] = { kinds: kindsOf(stdout), notice };
      await bayma.call("session.release_controller", { session_id: side });
    } catch (error) {
      said[runtime] = { kinds: {}, failure: String(error instanceof Error ? error.message : error).slice(0, 500) };
    }
  }
  return said;
}

export const mark = (endpoint: Endpoint, sessionId: string, fixture: Fixture) => watched(endpoint, sessionId, "mark") ??
  controlling(endpoint, sessionId, async (bayma) => ({ ...(await bayma.bench<Record<string, unknown>>(sessionId, call(fixture, "mark"))).value, at_ns: String(now()) }));

export const gaps = (endpoint: Endpoint, sessionId: string, fixture: Fixture) => watched(endpoint, sessionId, "gaps") ??
  controlling(endpoint, sessionId, async (bayma) => ({ ...(await bayma.bench<Record<string, unknown>>(sessionId, call(fixture, "gaps"))).value, at_ns: String(now()) }));

/**
 * A restore's first exec alone, connected as the probe connects while the session is being restored, without the
 * verify after it, which reads every page: a restore that is the load beside another's, not one measured.
 */
export const first = (endpoint: Endpoint, sessionId: string, fixture: Fixture) =>
  taking(endpoint, sessionId, async (bayma, run) => ({ ...(await firstOfTask(bayma, run, source)).value, at_ns: String(now()) }), Bayma.connectWhenUp) ??
  controlling(endpoint, sessionId, async (bayma) => ({ ...(await bayma.bench<Record<string, unknown>>(sessionId, call(fixture, "first"))).value, at_ns: String(now()) }), Bayma.connectWhenUp);

/** As controlling, for a run of a task (./task-run.ts), whose sessions it takes and leaves to the next command's client; null where `session` is a session's id. */
function taking<T>(endpoint: Endpoint, session: string, use: (bayma: Bayma, run: Run) => Promise<T>, connect = Bayma.connect): Promise<T> | null {
  const run = runOf(session);
  if (run === null) return null;
  return (async () => {
    const bayma = await connect(endpoint);
    try {
      return await use(bayma, run);
    } finally {
      await bayma.release();
      await bayma.close();
    }
  })();
}

const watched = (endpoint: Endpoint, session: string, call: "mark" | "gaps") => taking(endpoint, session, async (bayma, run) => ({ ...(await watchTask(bayma, run, source, call)), at_ns: String(now()) }));

/** What a run does between two saves of it: a long session's next calls. */
export const step = (endpoint: Endpoint, session: string) => taking(endpoint, session, (bayma, run) => stepTask(bayma, run)) ?? Promise.resolve({});

/** What a fixture's verify answers. */
interface Verified {
  readonly marker: string;
  readonly memory: boolean | null;
  readonly children: boolean | null;
  readonly file: boolean | null;
  readonly socket: "open" | "closed" | "hung" | null;
  readonly running: boolean | null;
  readonly rss_bytes: number;
  readonly [more: string]: unknown;
}

/** Whether bayma's notice says the session came back with its network connections closed, those over loopback among them. */
const saysClosed = (notice: string | null): boolean => notice !== null && /connections were closed, those over loopback too/iu.test(notice);
/** Whether bayma's notice says the session came back with its connections over loopback as they were. */
const saysLoopbackKept = (notice: string | null): boolean => notice !== null && /connections over loopback, within the sandbox, are as they were/iu.test(notice);

/**
 * The restore probe: from `t0` (the restore asked; now, where not given), connects, takes the
 * session over, runs the first exec, then the verify exec, and says what they found.
 */
export async function probe(endpoint: Endpoint, sessionId: string, fixture: Fixture, runId: string, t0 = now(), unchecked = false) {
  const t0Wall = Date.now();
  const task = taking(endpoint, sessionId, (bayma, run) => probeTask(bayma, run, t0, t0Wall, unchecked), Bayma.connectWhenUp);
  if (task !== null) return task;
  return controlling(endpoint, sessionId, async (bayma) => {
    const connected = now();
    const { value: first, stderr: firstStderr, notice } = await bayma.bench<Record<string, unknown>>(sessionId, call(fixture, "first"));
    const firstEnd = now();
    const { value: verified } = await bayma.bench<Verified>(sessionId, call(fixture, "verify"));
    const verifyEnd = now();
    // A check moves what it reads, a file's offset and a counter, so it holds once: of a session to be saved after, none.
    const runtimes = fixture === "runtimes" && !unchecked ? await checkRuntimes(bayma, sessionId) : undefined;
    const marker = verified.marker === markerOf(runId, fixture) && first["marker"] === verified.marker;
    const socket = verified.socket;
    // The connection is to a server in the instance, over its loopback, which a whole-instance restore brings back
    // with the rest, and bayma's notice must say which: open, as it was, or closed with the rest; a notice that says
    // neither does not agree. A session that never stopped has no notice to say it.
    const noticeAgrees = socket === null || socket === "hung" || notice === null ? null : socket === "open" ? saysLoopbackKept(notice) : saysClosed(notice);
    const failures = [
      ...(marker ? [] : ["the marker is not the run's"]),
      ...(verified.memory === false ? [`memory not as written: chunks ${JSON.stringify(verified["bad_chunks"] ?? [])}`] : []),
      ...(verified.children === false ? ["a child is gone or does not answer"] : []),
      ...(verified.file === false ? [`the appended file is not what the process wrote (${String(verified["file_lines"])} lines, ${String(verified["appended"])} appended)`] : []),
      ...(socket === "hung" ? ["the socket is neither closed nor answering"] : []),
      ...(verified.running === false ? ["the background loop does not run"] : []),
      ...(noticeAgrees === false ? [`the socket is ${socket}, which bayma's notice does not say: ${notice}`] : []),
    ];
    return {
      t0_ns: String(t0),
      t0_wall_ms: t0Wall,
      first_request_ns: connecting.first_request_ns,
      initialize_answered_ns: connecting.initialize_answered_ns,
      initialized_ns: connecting.initialized_ns,
      refusals: connecting.refusals,
      connected_ns: String(connected),
      first_exec_end_ns: String(firstEnd),
      verify_end_ns: String(verifyEnd),
      first_exec_ms: ms(t0, firstEnd),
      verify_ms: ms(firstEnd, verifyEnd),
      notice,
      ok: failures.length === 0,
      failure: failures.length === 0 ? null : failures.join("; "),
      correctness: { marker, memory: verified.memory, children: verified.children, file: verified.file, socket, running: verified.running, notice, notice_agrees: noticeAgrees, ...(runtimes === undefined ? {} : { runtimes }) },
      workload_rss_bytes: verified.rss_bytes,
      first,
      // What the runtime wrote to stderr in the first exec, as a runtime's own collector logs there.
      first_stderr: firstStderr.slice(-8192),
      verified,
    };
  }, Bayma.connectWhenUp);
}

/** The probe of a task: its first answer, then everything it holds read back, which ends it; `unchecked`, its first answer alone. */
async function probeTask(bayma: Bayma, run: Run, t0: bigint, t0Wall: number, unchecked: boolean) {
  const connected = now();
  const { value: first, notice } = await firstOfTask(bayma, run, source);
  const firstEnd = now();
  const verified: Record<string, unknown> = unchecked ? { failures: [] } : await verifyTask(bayma, run, source).catch((error: unknown) => ({ failures: [`verify failed: ${String(error instanceof Error ? error.message : error).slice(0, 3000)}`] }) as Record<string, unknown>);
  const verifyEnd = now();
  const failures = failuresOf(verified, first, "marker" in verified ? markerOfVerify(run) : null);
  const kind = (name: string) => (verified[name] ?? null) as boolean | null;
  return {
    t0_ns: String(t0),
    t0_wall_ms: t0Wall,
    first_request_ns: connecting.first_request_ns,
    initialize_answered_ns: connecting.initialize_answered_ns,
    initialized_ns: connecting.initialized_ns,
    refusals: connecting.refusals,
    connected_ns: String(connected),
    first_exec_end_ns: String(firstEnd),
    verify_end_ns: String(verifyEnd),
    first_exec_ms: ms(t0, firstEnd),
    verify_ms: ms(firstEnd, verifyEnd),
    notice,
    ok: failures.length === 0,
    failure: failures.length === 0 ? null : failures.join("; "),
    correctness: { marker: !failures.includes("the marker is not the run's"), memory: kind("memory"), children: kind("children"), file: kind("file"), socket: (verified["socket"] ?? null) as Verified["socket"], running: kind("running"), notice, notice_agrees: null },
    workload_rss_bytes: Number(verified["rss_bytes"] ?? 0),
    first,
    first_stderr: "",
    verified,
  };
}

export async function close(endpoint: Endpoint, sessionId: string): Promise<Record<string, unknown>> {
  const bayma = await Bayma.connect(endpoint);
  try {
    for (const { id } of runOf(sessionId)?.held ?? [{ id: sessionId }]) {
      await bayma.take(id);
      await bayma.call("session.close", { session_id: id });
    }
    return { closed: sessionId };
  } finally {
    await bayma.close();
  }
}

/**
 * The endpoint the arguments name: `--url`, and each `--header 'Name: value'`; with
 * `--header-stdin`, one more, the first line of `input`, the program's, so that one holding a
 * secret, as a bearer token, is in no command's arguments.
 */
export function endpointOf(values: { readonly url?: string | undefined; readonly header?: readonly string[] | undefined; readonly "header-stdin"?: boolean | undefined }, input = ""): Endpoint {
  if (!values.url) throw new Error("--url is required");
  const headers: Record<string, string> = {};
  for (const header of [...(values.header ?? []), ...(values["header-stdin"] ? [input.split("\n", 1)[0] ?? ""] : [])]) {
    const colon = header.indexOf(":");
    if (colon <= 0) throw new Error(`--header ${header} is not 'Name: value'`);
    headers[header.slice(0, colon).trim()] = header.slice(colon + 1).trim();
  }
  return { url: values.url, headers };
}

function fixtureOf(value: string | undefined): Fixture {
  // A task goes by its run's word once it is set up (./task-run.ts).
  if (value !== undefined && isTaskOrGroup(value)) return value as Fixture;
  const found = FIXTURES.find((fixture) => fixture === value);
  if (!found) throw new Error(`--fixture is one of ${FIXTURES.join(", ")}`);
  return found;
}

function required(value: string | undefined, name: string): string {
  if (!value) throw new Error(`--${name} is required`);
  return value;
}

async function main(argv: readonly string[]): Promise<unknown> {
  const [command, ...rest] = argv;
  const { values } = parseArgs({
    args: [...rest],
    options: {
      url: { type: "string" },
      header: { type: "string", multiple: true },
      "header-stdin": { type: "boolean" },
      fixture: { type: "string" },
      "size-mib": { type: "string" },
      "run-id": { type: "string" },
      "rate-mib-s": { type: "string", default: "0" },
      workspace: { type: "string", default: "/workspace" },
      session: { type: "string" },
      "t0-ns": { type: "string" },
      method: { type: "string" },
      runtime: { type: "string" },
      unchecked: { type: "boolean" },
      sides: { type: "string" },
    },
  });
  if (command === "now") return { now_ns: String(now()) };
  if (command === "code") return { code: call(fixtureOf(values.fixture), required(values.method, "method")) };
  const endpoint = endpointOf(values, values["header-stdin"] ? readFileSync(0, "utf8") : "");
  if (command === "setup") {
    return setup(endpoint, {
      fixture: fixtureOf(values.fixture),
      sizeMib: Number(required(values["size-mib"], "size-mib")),
      runId: required(values["run-id"], "run-id"),
      rateMibS: Number(values["rate-mib-s"]),
      workspace: values.workspace ?? "/workspace",
      ...(values.sides === undefined ? {} : { sides: JSON.parse(values.sides) as Record<string, string> }),
    });
  }
  if (command === "setup-runtime") {
    const bayma = await Bayma.connect(endpoint);
    try {
      return { session_id: await setupRuntime(bayma, required(values.runtime, "runtime"), values.workspace ?? "/workspace") };
    } finally {
      await bayma.close();
    }
  }
  if (command === "warm-dotnet") return warmDotnet(endpoint, values.workspace ?? "/workspace");
  const sessionId = required(values.session, "session");
  if (command === "mark") return mark(endpoint, sessionId, fixtureOf(values.fixture));
  if (command === "gaps") return gaps(endpoint, sessionId, fixtureOf(values.fixture));
  if (command === "first") return first(endpoint, sessionId, fixtureOf(values.fixture));
  if (command === "probe") {
    return probe(endpoint, sessionId, fixtureOf(values.fixture), required(values["run-id"], "run-id"), values["t0-ns"] ? BigInt(values["t0-ns"]) : now(), values.unchecked);
  }
  if (command === "step") return step(endpoint, sessionId);
  if (command === "close") return close(endpoint, sessionId);
  throw new Error(`no command ${command}: setup, setup-runtime, warm-dotnet, mark, gaps, first, step, probe, close, code or now`);
}

// Run as a program, not imported, nor bundled into another's (../driver/build.ts).
if (/(^|\/)driver\.(ts|mjs)$/u.test(process.argv[1] ?? "")) {
  main(process.argv.slice(2)).then(
    (said) => console.log(JSON.stringify(said)),
    (error: unknown) => {
      console.error(error instanceof Error ? (error.stack ?? error.message) : String(error));
      process.exit(1);
    },
  );
}
