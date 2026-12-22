#!/usr/bin/env node
/**
 * A stand-in for Codex's app-server, for the end-to-end run, which has no Codex login:
 * the run's install has alasio run it as Codex (ALASIO_CODEX_BIN), from the image
 * ./codex-stand-in.Dockerfile builds. It speaks the app-server's JSON-RPC over stdio as
 * Codex does, as far as alasio's turns go: threads start, resume and are listed, and each
 * turn is answered with ANSWER as its final answer: at once, or, for a prompt `wait N`, N
 * seconds after it starts, as a turn whose tools run that long; for a prompt `hog N`, never,
 * N MiB held once it starts, each page written, as a runaway turn holds them, the process
 * killed by the kernel past its pod's limit; for a prompt `show <path>`,
 * beside the file at `path` of its workspace, shown as an image is; for a prompt `login`, after a
 * request of its model provider's Responses API, as Codex calls it, with the bearer its
 * provider's env_key names, beside what the provider answered (`login <status>`); for a prompt
 * `bayma exec MS SESSION`, its next lines code, after its first tool call, MS milliseconds after it has
 * initialized with the thread's bayma and listed its tools, which an agent's process that starts with its turn does before
 * it asks its model anything, as the model's thinking takes them: an exec of the code in the session SESSION of the thread's bayma, its request in a span of its own
 * whose trace the sandbox gateway continues, beside how it went (`bayma exec: ok <its span's trace id> <its span's id> <its
 * milliseconds>`); for a prompt
 * `bayma later N`, at once, a command left running in the background, its terminal listed,
 * which N seconds on asks the thread's bayma, as its config names it, to initialize, as Codex's
 * MCP client does, and says what bayma answered on its standard error (`bayma later: <status>`),
 * then ends; for a prompt `bayma bound`, after asking the thread's bayma to initialize at once, as a
 * turn's first tool call would, binding nothing (x-alasio-bind: never), so the sandbox gateway
 * answers 409 where the workspace is bound to no pod yet, beside what it answered
 * (`bayma bound: <status>`); for a prompt `bayma bound soon`, the same, asked again every half second, for BOUND_WITHIN_MS at
 * most, while it is bound to no pod, as a session's bind runs beside its turn; for a prompt
 * `tools`, beside its home's environments.toml (`tools: <its environments>`), whose local
 * environment is the one its shell, apply_patch and view_image run in, or `tools: local` where it
 * has none, its local environment on. A turn steered (turn/steer) answers beside each prompt it was
 * steered with (`steered: <prompt>`), and, steered with `finish now`, ends at once, its wait cut
 * short. Every request is a server
 * span named by its method, of the trace alasio sends it in when it does, with the name
 * the client initialized with, exported where alasio's `-c otel.trace_exporter=` says,
 * from the service codex-app-server, as Codex's own are. Each thread's rollout is written
 * as Codex writes it, under `$CODEX_HOME/sessions/`: its meta, and each turn's context,
 * start, messages and completion, all written before the turn is said to be done, so
 * alasio mirrors and the lake loads them as Codex's. It keeps its threads in memory
 * only, so a thread it is asked to resume that it has not seen, one an earlier process
 * ran, is resumed empty, in a rollout of its own.
 *
 *   codex-stand-in.ts app-server [-c key=value]... --listen stdio://
 */
import { randomUUID } from "node:crypto";
import { appendFileSync, mkdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import type { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import type { CallToolResult } from "@modelcontextprotocol/sdk/types.js";
import { context, propagation, type Span, SpanKind, SpanStatusCode, trace } from "@opentelemetry/api";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { NodeSDK } from "@opentelemetry/sdk-node";

import type { ClientRequest, RequestId, ServerNotification, v2 } from "../../.types/codex/index.js";
import { ALASIO_CODEX_MODEL } from "../../src/codex/model.ts";
import {
  agentMessage,
  codexModel,
  codexThread,
  codexTurn,
  initializeResponse,
  itemCompleted,
  threadResumeResponse,
  threadStartResponse,
  turnCompleted,
  turnStarted,
  userMessage,
} from "../support/codex-protocol.ts";

/**
 * The header of a request that binds nothing (src/binder/names.ts NO_BIND_HEADER), held here by
 * its name rather than imported: the upgrade's run starts this stand-in on the source of the
 * release before, which may have no such export.
 */
const NO_BIND_HEADER = "x-alasio-bind";

/** What every turn answers. */
export const ANSWER = "Answered by the end-to-end run's stand-in for Codex.";
/** How long `bayma bound soon` asks for: past a session's restore. */
const BOUND_WITHIN_MS = 120_000;

/** A line of a rollout, as Codex writes one: its time, its type, and what it says. */
function rolloutLine(type: string, payload: object): string {
  return `${JSON.stringify({ timestamp: new Date().toISOString(), type, payload })}\n`;
}

/**
 * Where a thread's rollout is under the Codex home `home`, as Codex names it: by the day
 * and the second it was made, and the thread's id.
 */
export function rolloutPath(home: string, threadId: string, made: Date): string {
  const [day = "", time = ""] = made.toISOString().split("T");
  return join(home, "sessions", ...day.split("-"), `rollout-${day}T${time.slice(0, 8).replaceAll(":", "-")}-${threadId}.jsonl`);
}

/** A request as alasio writes it: with the trace it is part of, when it is part of one. */
type Request = ClientRequest & { readonly trace?: { readonly traceparent?: string; readonly tracestate?: string } };

/** What answers each request of a method the stand-in answers: its result, given its params. */
type Answers = { readonly [M in ClientRequest["method"]]?: (params: Extract<ClientRequest, { method: M }>["params"], span: Span) => unknown };

/** A TOML inline table of quoted keys and strings, as alasio writes a `-c` value (src/codex/app-server/telemetry.ts), read as JSON. */
export function inlineTable(value: string): unknown {
  let json = "";
  for (let index = 0; index < value.length; index++) {
    if (value[index] === '"') {
      let end = index + 1;
      while (value[end] !== '"') end += value[end] === "\\" ? 2 : 1;
      json += value.slice(index, end + 1);
      index = end;
    } else {
      json += value[index] === "=" ? ":" : value[index];
    }
  }
  return JSON.parse(json);
}

/** The exporter a `-c otel.trace_exporter=` value names, as Codex reads it. */
interface TraceExporter {
  readonly "otlp-http"?: { readonly endpoint: string; readonly headers: Record<string, string>; readonly protocol: "binary" | "json" };
  readonly "otlp-grpc"?: { readonly endpoint: string; readonly headers: Record<string, string> };
}

/** The OpenTelemetry SDK's environment for exporting spans as `exporter` says, and nothing else. */
export function traceExportEnv(exporter: TraceExporter): Record<string, string> {
  const http = exporter["otlp-http"];
  const { endpoint, headers } = http ?? exporter["otlp-grpc"] ?? { endpoint: "", headers: {} };
  return {
    OTEL_TRACES_EXPORTER: "otlp",
    OTEL_METRICS_EXPORTER: "none",
    OTEL_LOGS_EXPORTER: "none",
    OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: endpoint,
    OTEL_EXPORTER_OTLP_TRACES_PROTOCOL: http ? (http.protocol === "json" ? "http/json" : "http/protobuf") : "grpc",
    OTEL_EXPORTER_OTLP_TRACES_HEADERS: Object.entries(headers).map(([key, value]) => `${key}=${value}`).join(","),
  };
}

/**
 * What the model provider Codex would call answers a request of the Responses API, as its
 * configuration names it: by `-c` (`settings`), or its home's config.toml; its base URL, and the
 * bearer in the variable its env_key names. The status, or why none.
 */
async function providerStatus(settings: ReadonlyMap<string, string>): Promise<string> {
  const unquote = (value: string | undefined) => (value === undefined ? undefined : (JSON.parse(value) as string));
  const toml = (() => {
    try {
      return readFileSync(join(process.env["CODEX_HOME"] ?? "", "config.toml"), "utf8");
    } catch {
      return "";
    }
  })();
  const name = unquote(settings.get("model_provider")) ?? /^model_provider = (".*")$/mu.exec(toml)?.[1]?.replace(/^"|"$/gu, "");
  if (!name) return "no provider";
  // Its table, as `-c` gives it inline, or as its home's config.toml has it, each field a string.
  const table = settings.get(`model_providers.${name}`) ?? toml.split(`[model_providers.${name}]`)[1] ?? "";
  const field = (key: string) => new RegExp(`\\b${key} = "([^"]*)"`, "u").exec(table)?.[1];
  const baseUrl = field("base_url");
  const envKey = field("env_key");
  if (!baseUrl || !envKey) return "no base URL";
  try {
    const response = await fetch(`${baseUrl}/responses`, { method: "POST", headers: { authorization: `Bearer ${process.env[envKey] ?? ""}`, "content-type": "application/json" }, body: "{}" });
    return String(response.status);
  } catch (error) {
    return `unreached: ${error instanceof Error ? error.message : String(error)}`;
  }
}

/** The environments its home's environments.toml names, its lines but comments and blanks, joined; `local` where it has none, its local environment on. */
function environments(): string {
  try {
    const toml = readFileSync(join(process.env["CODEX_HOME"] ?? "", "environments.toml"), "utf8");
    return toml.split("\n").map((line) => line.trim()).filter((line) => line && !line.startsWith("#")).join("; ");
  } catch {
    return "local";
  }
}

/** Runs the app-server stand-in, given Codex's arguments after `app-server`, until alasio closes its input or stops it. */
async function serve(args: readonly string[]): Promise<void> {
  const settings = new Map(args.flatMap((arg, index) => {
    const setting = args[index - 1] === "-c" ? /^([^=]+)=(.*)$/su.exec(arg) : null;
    return setting?.[1] && setting[2] !== undefined ? [[setting[1], setting[2]] as const] : [];
  }));
  const exporter = settings.get("otel.trace_exporter");
  // Read by the SDK as it starts; set as alasio sets Codex's.
  if (exporter) Object.assign(process.env, traceExportEnv(inlineTable(exporter) as TraceExporter));
  const sdk = exporter ? new NodeSDK({ resource: resourceFromAttributes({ "service.name": "codex-app-server" }) }) : null;
  sdk?.start();
  const tracer = trace.getTracer("codex-app-server");

  const threads = new Map<string, v2.Thread>();
  /** Each thread's bayma, as its config named it as it was started or resumed. */
  const baymaOf = new Map<string, { readonly url: string; readonly http_headers?: Record<string, string> }>();
  /** Each thread's commands left running in the background, by their item's id. */
  const background = new Map<string, Set<string>>();
  /** What each running turn was steered with, by its id. */
  const steered = new Map<string, string[]>();
  /** What ends each running turn at once, its wait cut short, by its id. */
  const finishers = new Map<string, () => void>();
  /** Remembers the bayma `params`' config names for the thread `threadId`, where it names one. */
  const keepBayma = (threadId: string, params: { readonly config?: { readonly [key: string]: unknown } | null }) => {
    const bayma = (params.config?.["mcp_servers"] as { readonly bayma?: { readonly url: string; readonly http_headers?: Record<string, string> } } | undefined)?.bayma;
    if (bayma) baymaOf.set(threadId, bayma);
  };
  /** What the thread's bayma answers an initialize, as Codex's MCP client sends it, binding nothing where `bindsNothing`: its status, or why none. */
  const initializeBayma = async (threadId: string, { bindsNothing = false } = {}): Promise<string> => {
    const bayma = baymaOf.get(threadId);
    if (!bayma) return "no bayma";
    try {
      const response = await fetch(bayma.url, {
        method: "POST",
        headers: { ...bayma.http_headers, "content-type": "application/json", accept: "application/json, text/event-stream", ...(bindsNothing ? { [NO_BIND_HEADER]: "never" } : {}) },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "codex-stand-in", version: "1.0.0" } } }),
      });
      await response.body?.cancel();
      return String(response.status);
    } catch (error) {
      return `unreached: ${error instanceof Error ? error.message : String(error)}`;
    }
  };
  /** What the thread's bayma answers an initialize that binds nothing, asked again for `withinMs` while it is bound to no pod. */
  const boundBayma = async (threadId: string, withinMs: number): Promise<string> => {
    for (const deadline = Date.now() + withinMs; ; await new Promise((resolve) => setTimeout(resolve, 500))) {
      const status = await initializeBayma(threadId, { bindsNothing: true });
      if (status !== "409" || Date.now() > deadline) return status;
    }
  };
  /**
   * The turn's first tool call, `thinkMs` after the thread's bayma has told its tools, as the thinking of a model asked once they are known takes it: an exec of `code` in the session
   * `sessionId` of the thread's bayma, its control taken and given back around it, as Codex's MCP client calls bayma. The
   * exec's request alone is sent in a span of its own, `bayma.exec`, a child of the turn's `parent`, its traceparent with
   * it, which the sandbox gateway's front continues, so the front's span of that request, under it, is told from the
   * others' of the turn's trace: `ok <the span's trace id> <its id> <the exec's milliseconds>`, or why it failed.
   */
  const execInBayma = async (threadId: string, sessionId: string, code: string, thinkMs: number, parent: Span): Promise<string> => {
    const bayma = baymaOf.get(threadId);
    if (!bayma) return "no bayma";
    /** The trace context the transport's next requests carry: the exec's alone. */
    const carrier: Record<string, string> = {};
    const transport = new StreamableHTTPClientTransport(new URL(bayma.url), {
      requestInit: { headers: { ...bayma.http_headers } },
      fetch: (url, init) => fetch(url, { ...init, headers: { ...Object.fromEntries(new Headers(init?.headers)), ...carrier } }),
    });
    const client = new Client({ name: "codex-stand-in", version: "1.0.0" });
    const call = async (name: string, args: Record<string, unknown>) => {
      const result = (await client.callTool({ name, arguments: args }, undefined, { timeout: 900_000 })) as CallToolResult;
      const text = result.content.find((part) => part.type === "text")?.text ?? "";
      if (result.isError) throw new Error(`bayma's ${name} failed: ${text}`);
      return (result.structuredContent ?? JSON.parse(text)) as { readonly exec_id?: string; readonly done?: boolean; readonly next_seq?: number; readonly error_text?: string };
    };
    /** The exec's span, once begun; whether the session's control was taken. */
    let span: Span | undefined;
    let controlling = false;
    try {
      // The SDK declares its sessionId `string | undefined` where Transport has it optional.
      await client.connect(transport as Transport);
      await client.listTools();
      await new Promise((resolve) => setTimeout(resolve, thinkMs));
      await call("session.acquire_controller", { session_id: sessionId });
      controlling = true;
      span = tracer.startSpan("bayma.exec", { kind: SpanKind.CLIENT }, trace.setSpan(context.active(), parent));
      propagation.inject(trace.setSpan(context.active(), span), carrier);
      const started = performance.now();
      let answer = await call("exec", { session_id: sessionId, code, yield_time_ms: 300_000 });
      for (const key of Object.keys(carrier)) delete carrier[key];
      while (answer.done === false) answer = await call("wait", { session_id: sessionId, exec_id: answer.exec_id, from_seq: answer.next_seq, yield_time_ms: 300_000 });
      const ms = performance.now() - started;
      return answer.error_text ? `failed: ${answer.error_text}` : `ok ${span.spanContext().traceId} ${span.spanContext().spanId} ${ms.toFixed(1)}`;
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      span?.setStatus({ code: SpanStatusCode.ERROR, message });
      return `failed: ${message}`;
    } finally {
      // The exec's span ended, and the session's control given back, however the exec went, as Codex's MCP client does:
      // the session's next turn takes it.
      span?.end();
      if (controlling) await call("session.release_controller", { session_id: sessionId }).catch(() => undefined);
      await client.close();
    }
  };

  /** The client's name, once it has initialized. */
  let client: string | undefined;
  const write = (message: object) => process.stdout.write(`${JSON.stringify(message)}\n`);
  const notify = (notification: ServerNotification) => write(notification);
  const now = () => Math.floor(Date.now() / 1000);

  /** Each thread's rollout, by its id. */
  const rollouts = new Map<string, string>();
  const record = (threadId: string, type: string, payload: object) => {
    const path = rollouts.get(threadId);
    if (path) appendFileSync(path, rolloutLine(type, payload));
  };

  const newThread = (id: string, cwd: string) => {
    const thread = codexThread(id, { cwd, model: ALASIO_CODEX_MODEL, createdAt: now(), updatedAt: now() });
    threads.set(id, thread);
    const path = rolloutPath(process.env["CODEX_HOME"] ?? "", id, new Date());
    mkdirSync(join(path, ".."), { recursive: true });
    rollouts.set(id, path);
    record(id, "session_meta", { id, timestamp: new Date().toISOString(), cwd, originator: client ?? "", cli_version: "stand-in" });
    return thread;
  };

  const answers: Answers = {
    initialize: ({ clientInfo }) => {
      client = clientInfo.name;
      return { ...initializeResponse(), codexHome: process.env["CODEX_HOME"] ?? "" };
    },
    "thread/start": (params) => {
      const thread = newThread(randomUUID(), params.cwd ?? process.cwd());
      keepBayma(thread.id, params);
      notify({ method: "thread/started", params: { thread } });
      return threadStartResponse(thread);
    },
    "thread/resume": (params) => {
      keepBayma(params.threadId, params);
      return threadResumeResponse(threads.get(params.threadId) ?? newThread(params.threadId, params.cwd ?? process.cwd()));
    },
    "thread/loaded/list": () => ({ data: [...threads.keys()], nextCursor: null }),
    "thread/list": ({ cwd }) => ({
      data: [...threads.values()].filter((thread) => cwd == null || thread.cwd === cwd).map((thread) => ({ ...thread, turns: [] })),
      nextCursor: null,
      backwardsCursor: null,
    }),
    "thread/turns/list": ({ threadId }) => ({ data: [...(threads.get(threadId)?.turns ?? [])].reverse(), nextCursor: null, backwardsCursor: null }),
    "model/list": () => ({ data: [codexModel(ALASIO_CODEX_MODEL, { isDefault: true })], nextCursor: null }),
    "thread/goal/get": () => ({ goal: null }),
    // A thread's commands left running in the background, which a `bayma later` turn leaves; none of the others'.
    "thread/backgroundTerminals/list": ({ threadId }) => ({
      data: [...(background.get(threadId) ?? [])].map((itemId) => ({ itemId, processId: itemId, command: "bayma later", cwd: threads.get(threadId)?.cwd ?? "", osPid: null, cpuPercent: null, rssKb: null })),
      nextCursor: null,
    }),
    "turn/interrupt": () => ({}),
    // Taken into the turn still running, answered beside its answer as it ends.
    "turn/steer": ({ expectedTurnId, input }) => {
      const prompts = steered.get(expectedTurnId);
      if (!prompts) throw new Error(`no turn ${expectedTurnId} is running`);
      const text = input.map((item) => (item.type === "text" ? item.text : "")).join("");
      prompts.push(text);
      if (text === "finish now") setImmediate(() => finishers.get(expectedTurnId)?.());
      return { turnId: expectedTurnId };
    },
    "turn/start": ({ threadId, input }, span) => {
      const thread = threads.get(threadId);
      if (!thread) throw new Error(`thread not found: ${threadId}`);
      const startedAt = now();
      const turn = codexTurn(randomUUID(), { startedAt });
      span.setAttribute("turn.id", turn.id);
      const text = input.map((item) => (item.type === "text" ? item.text : "")).join("");
      const shown = /^show (\S+)$/u.exec(text)?.[1];
      const exec = /^bayma exec (\d+) (\S+)\n([\s\S]+)$/u.exec(text);
      const said = shown ? `${ANSWER}\n\n![shown](${shown})` : ANSWER;
      const answer = agentMessage(randomUUID(), said, "final_answer");
      // What the turn finds out besides its answer, said after it: its model provider asked, as Codex asks it; its bayma asked at once, as its
      // first tool call would; or its environments, as its home names them.
      const found: Promise<string | null> = text === "login"
        ? providerStatus(settings).then((status) => `login ${status}`)
        : text === "bayma bound" || text === "bayma bound soon"
        ? boundBayma(threadId, text.endsWith("soon") ? BOUND_WITHIN_MS : 0).then((status) => `bayma bound: ${status}`)
        : exec
        ? execInBayma(threadId, exec[2] ?? "", exec[3] ?? "", Number(exec[1]), span).then((how) => `bayma exec: ${how}`)
        : text === "tools"
        ? Promise.resolve(`tools: ${environments()}`)
        : Promise.resolve(null);
      steered.set(turn.id, []);
      /** The turn's answer as it ends: what it found, and each prompt it was steered with, after its answer. */
      const final = () =>
        found.then((extra) => {
          const after = [...(extra === null ? [] : [extra]), ...(steered.get(turn.id) ?? []).map((prompt) => `steered: ${prompt}`)];
          steered.delete(turn.id);
          return after.length === 0 ? answer : agentMessage(randomUUID(), [said, ...after].join("\n\n"), "final_answer");
        });
      const done = codexTurn(turn.id, { items: [userMessage(randomUUID(), input), answer], itemsView: "full", status: "completed", startedAt, completedAt: now(), durationMs: 0 });
      record(threadId, "turn_context", { turn_id: turn.id, cwd: thread.cwd, model: ALASIO_CODEX_MODEL });
      record(threadId, "event_msg", { type: "task_started", turn_id: turn.id });
      record(threadId, "response_item", { type: "message", role: "user", content: [{ type: "input_text", text }] });
      record(threadId, "response_item", { type: "message", role: "assistant", content: [{ type: "output_text", text: said }] });
      record(threadId, "event_msg", { type: "task_complete", turn_id: turn.id, last_agent_message: said, duration_ms: 0 });
      threads.set(threadId, { ...thread, preview: thread.preview || text, updatedAt: now(), turns: [...thread.turns, done] });
      // Its command left running in the background, which asks bayma once its time is over, and ends.
      const later = /^bayma later (\d+)$/u.exec(text)?.[1];
      if (later !== undefined) {
        const itemId = randomUUID();
        background.set(threadId, (background.get(threadId) ?? new Set()).add(itemId));
        setTimeout(() => {
          void initializeBayma(threadId).then((status) => {
            console.error(`bayma later: ${status}`);
            background.get(threadId)?.delete(itemId);
          });
        }, Number(later) * 1000);
      }
      // After the answer to turn/start, as Codex reports a turn once it has accepted it.
      const seconds = Number(/^wait (\d+)$/u.exec(text)?.[1] ?? 0);
      const hog = Number(/^hog (\d+)$/u.exec(text)?.[1] ?? 0);
      setImmediate(() => {
        notify(turnStarted(threadId, turn));
        // What a runaway turn holds, written as it is taken, never let go of.
        const held: Buffer[] = [];
        for (let mib = 0; mib < hog; mib += 64) held.push(Buffer.alloc(64 * 2 ** 20, 1));
        const finish = () => {
          clearTimeout(waiting);
          finishers.delete(turn.id);
          void final().then((ended) => {
            notify(itemCompleted(threadId, turn.id, ended));
            notify(turnCompleted(threadId, { ...done, items: [ended], itemsView: "summary" }));
          });
        };
        const waiting = setTimeout(finish, seconds * 1000);
        finishers.set(turn.id, finish);
      });
      return { turn };
    },
  };

  const answer = (request: Request) => {
    const parent = request.trace ? propagation.extract(context.active(), request.trace) : context.active();
    tracer.startActiveSpan(request.method, {
      kind: SpanKind.SERVER,
      attributes: {
        "rpc.system": "jsonrpc",
        "rpc.method": request.method,
        "rpc.transport": "stdio",
        "rpc.request_id": String(request.id),
        ...(client === undefined ? {} : { "app_server.client_name": client }),
      },
    }, parent, (span) => {
      const respond = answers[request.method] as ((params: unknown, span: Span) => unknown) | undefined;
      try {
        if (!respond) throw new Error(`the stand-in for Codex does not answer ${request.method}`);
        write({ id: request.id, result: respond(request.params, span) });
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        span.recordException(message);
        write({ id: request.id, error: { code: respond ? -32603 : -32601, message } });
      } finally {
        span.end();
      }
    });
  };

  const stop = async () => {
    await sdk?.shutdown();
    process.exit(0);
  };
  process.on("SIGTERM", stop);
  const lines = createInterface({ input: process.stdin, crlfDelay: Infinity });
  lines.on("line", (line) => {
    // alasio writes JSON-RPC, a message a line: requests carry an id, its notifications none.
    const message = JSON.parse(line) as Request | { readonly id?: RequestId; readonly method?: string };
    if ("id" in message && message.id != null && "method" in message) answer(message as Request);
  });
  lines.on("close", stop);
}

if (import.meta.main) {
  const [command, ...args] = process.argv.slice(2);
  if (command !== "app-server") {
    console.error(`the stand-in for Codex runs as its app-server alone, not ${command ?? "with no command"}`);
    process.exit(2);
  }
  await serve(args);
}
