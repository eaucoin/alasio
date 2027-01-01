/**
 * alasio, running for a test. alasio runs as a process of its own (./alasio-main.ts, the
 * one place that knows how alasio is assembled), so stopping and restarting it are what
 * they are in production, and it talks to stand-ins at its boundaries: Telegram
 * (./telegram.ts), and its conversations' harness pools (./pools.ts standInPools), run in the
 * test's process, which outlast alasio as a deployment's do, their pods' hosts spawning the
 * Codex app-server (./codex.ts) and asking Claude Code's queries (./claude.ts) the test stands
 * in. Tests talk to those stand-ins, and to alasio's state through its store, in a database of
 * the test's, where a scenario is about durability; to nothing inside alasio.
 *
 * ALASIO_TEST_LOG=1 shows alasio's own log as it runs.
 */
import { type ChildProcess, fork } from "node:child_process";
import { mkdirSync, mkdtempSync, realpathSync, rmSync } from "node:fs";
import { createServer, type IncomingMessage, request as forward } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";

import { Effect, Exit, Scope } from "effect";
import type pg from "pg";

import { HARNESS_ROLE } from "../../neon/control/secrets.ts";
import type { StoreError } from "../../src/persistence/sql.ts";
import { Store } from "../../src/persistence/store.ts";
import { bridgedQueryFactory, FakeClaude } from "./claude.ts";
import { FakeCodexAppServer } from "./codex.ts";
import { type AlasioProcessConfig, READY } from "./alasio-main.ts";
import { CODEX_LOGIN_URL, ENVIRONMENT, POOLED_SCHEMA, pooledDatabase, type StandInPools, standInPools } from "./pools.ts";
import { run } from "./store.ts";
import { OPERATOR_ID, TelegramStandIn } from "./telegram.ts";
import { serveTopic } from "./topics.ts";
import { eventually } from "./wait.ts";

const ALASIO_MAIN = fileURLToPath(new URL("./alasio-main.ts", import.meta.url));
const TELEMETRY_STARTED = new URL("./telemetry-started.ts", import.meta.url).href;

/** The environment of the test's own that alasio would read, and so does not inherit. */
const WITHHELD_ENV = [
  "NODE_TEST_CONTEXT",
  "WORKING_DIRECTORY",
  "ALASIO_DEFAULT_HARNESS",
  "ALASIO_NAMESPACE",
  "ALASIO_CLAUDE_MODEL",
  "ALASIO_CLAUDE_EFFORT",
  "ALASIO_CLAUDE_BIN",
];

export interface AlasioOptions {
  /** Folders made under the workspace root before alasio starts. */
  readonly folders?: readonly string[];
  /**
   * Holds the sandbox gateway's answer to alasio listing its environment's workspaces (GET
   * /workspace/all), as a gateway slow to answer does, until it resolves: alasio reaches the
   * gateway through a proxy of the test's then.
   */
  readonly workspacesListed?: Promise<void> | undefined;
  /** The OTLP endpoint alasio exports its telemetry to, as JSON; it exports none unless given. */
  readonly telemetry?: string | undefined;
}

/** How an alasio process ended. */
export interface AlasioExit {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
}

export interface RunningAlasio {
  readonly telegram: TelegramStandIn;
  readonly codex: FakeCodexAppServer;
  readonly claude: FakeClaude;
  /** The harness pools alasio's conversations' harnesses run in, which outlast it. */
  readonly pools: StandInPools["pools"];
  /** Every event told on the environment's topic, in order, as its record's value. */
  told(): readonly string[];
  /** The directory every folder workspace is under. */
  readonly workspaceRoot: string;
  /** The path of the folder `name` under the workspace root, as alasio names it. */
  folder(name: string): string;
  /** Stops alasio as SIGTERM does in production; the stand-ins, and the pools' pods, stay up. How its process ended. */
  stop(): Promise<AlasioExit>;
  /** Stops alasio if it runs: once it has, it does no more. */
  stopped(): Promise<void>;
  /** Starts alasio again, on the same state. */
  start(): Promise<void>;
  /** Resolves once alasio has logged `text` since it last started. */
  logged(text: string): Promise<void>;
  /** Reads alasio's state through its store, for scenarios about durability. */
  readStore<T>(read: (store: Store["Service"]) => Effect.Effect<T, StoreError>): Promise<T>;
  /** The schema of the test's database alasio keeps its state in, and a pool of the database as alasio owns it, for what the store has no reader of. */
  readonly stateSchema: string;
  readonly pool: pg.Pool;
  /** Stops alasio if it runs, and takes everything down. */
  close(): Promise<void>;
}

/** alasio, started with stand-ins at its boundaries, answering the operator in chat OPERATOR_ID. */
export async function startAlasio({ folders = [], workspacesListed, telemetry }: AlasioOptions = {}): Promise<RunningAlasio> {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "alasio-app-")));
  const workspaceRoot = join(root, "workspaces");
  const stateDir = join(root, "state");
  // As the operator's home is, alasio's path and its harnesses' pods'.
  const receivedDir = join(root, "home", ".alasio", "received");
  for (const directory of [workspaceRoot, stateDir, join(root, "codex-home"), join(root, "claude-config")]) {
    mkdirSync(directory, { recursive: true });
  }
  for (const name of folders) mkdirSync(join(workspaceRoot, name));
  const telegram = await TelegramStandIn.start();
  const codex = await FakeCodexAppServer.start(root);
  const claude = await FakeClaude.start(join(root, "claude.sock"));
  // The pools' pods' hosts, in the test's process, spawn the stand-in as Codex, as alasio does as it lists Codex's models.
  process.env["ALASIO_CODEX_BIN"] = codex.bin;
  const database = await pooledDatabase();
  const poolsScope = await Effect.runPromise(Scope.make());
  const standIn = await Effect.runPromise(Scope.provide(standInPools({ database, receivedDir, standIns: { claudeQueryFactory: bridgedQueryFactory(claude.socketPath) } }), poolsScope));
  const gateway = workspacesListed ? await holdingProxy(standIn.url, (request) => (request.method === "GET" && request.url?.startsWith("/workspace/all") ? workspacesListed : null)) : null;
  const events = await serveTopic(standIn.events);

  const env: NodeJS.ProcessEnv = { ...process.env };
  for (const key of WITHHELD_ENV) delete env[key];
  Object.assign(env, {
    TELEGRAM_API_ROOT: telegram.apiRoot,
    ALASIO_CODEX_BIN: codex.bin,
    CODEX_HOME: join(root, "codex-home"),
    CLAUDE_CONFIG_DIR: join(root, "claude-config"),
    ...(telemetry === undefined ? {} : { OTEL_EXPORTER_OTLP_ENDPOINT: telemetry, OTEL_EXPORTER_OTLP_PROTOCOL: "http/json", OTEL_METRIC_EXPORT_INTERVAL: "500", OTEL_METRIC_EXPORT_TIMEOUT: "500" }),
  });
  const stateSchema = POOLED_SCHEMA;
  const config: AlasioProcessConfig = {
    databaseUrl: database.url,
    stateSchema,
    stateDir,
    receivedDir,
    workspaceRoot,
    allowedUserIds: String(OPERATOR_ID),
    gatewayUrl: gateway?.url ?? standIn.url,
    callerKey: standIn.callerKey.toString("base64"),
    environment: ENVIRONMENT,
    codexLoginUrl: CODEX_LOGIN_URL,
    eventsUrl: events.url,
    pod: `alasio-${basename(root)}`,
  };
  /** alasio's store, as a test reads alasio's state through it. */
  const store = await Effect.runPromise(Effect.provide(Store, Store.layer({ pool: database.pool, harnessRole: HARNESS_ROLE })));
  const verbose = process.env["ALASIO_TEST_LOG"] === "1";
  let output = "";
  /** Where in its output alasio last started. */
  let startedAt = 0;
  let child: ChildProcess | null = null;
  let exited: Promise<AlasioExit> = Promise.resolve({ code: 0, signal: null });
  /** How alasio ended when it ended without being stopped. */
  let crashed: AlasioExit | null = null;

  async function start(): Promise<void> {
    if (child) throw new Error("alasio is already running");
    startedAt = output.length;
    const started = fork(ALASIO_MAIN, [JSON.stringify(config)], { env, execArgv: telemetry === undefined ? [] : ["--import", TELEMETRY_STARTED], stdio: ["ignore", "pipe", "pipe", "ipc"] });
    child = started;
    for (const stream of [started.stdout, started.stderr]) {
      stream?.on("data", (chunk: Buffer) => {
        output += chunk.toString();
        if (verbose) process.stdout.write(chunk);
      });
    }
    exited = new Promise((resolve) => started.on("exit", (code, signal) => {
      if (child === started) crashed = { code, signal };
      resolve({ code, signal });
    }));
    await new Promise<void>((resolve, reject) => {
      started.on("message", (message) => {
        if (message === READY) resolve();
      });
      void exited.then(({ code, signal }) => reject(new Error(`alasio exited (code ${code}, signal ${signal}) before it started:\n${output.slice(-4000)}`)));
    });
  }

  async function stop(): Promise<AlasioExit> {
    const running = child;
    if (!running) throw new Error("alasio is not running");
    child = null;
    running.kill("SIGTERM");
    return await exited;
  }

  async function stopped(): Promise<void> {
    if (crashed) throw new Error(`alasio exited on its own (code ${crashed.code}, signal ${crashed.signal}):\n${output.slice(-4000)}`);
    if (!child) return;
    const exit = await stop();
    if (exit.code !== 0) throw new Error(`alasio exited with code ${exit.code} as it stopped:\n${output.slice(-4000)}`);
  }

  await start();
  return {
    telegram,
    codex,
    claude,
    pools: standIn.pools,
    told: () => standIn.events.written(),
    workspaceRoot,
    folder: (name) => join(workspaceRoot, name),
    stop,
    stopped,
    start,
    logged: async (text) => void await eventually(`alasio to log "${text}"`, () => (output.includes(text, startedAt) || undefined), { timeoutMs: 30_000 }),
    readStore: (read) => run(read(store)),
    stateSchema,
    pool: database.pool,
    async close() {
      try {
        await stopped();
      } finally {
        // Codex's stand-in first, so a turn still running in a pod, as its pod ends, finds its app-server gone, and waits on no answer it will not get.
        await codex.close();
        await claude.close();
        await Effect.runPromise(Scope.close(poolsScope, Exit.void));
        await events.close();
        await gateway?.close();
        await telegram.close();
        rmSync(root, { recursive: true, force: true });
      }
    },
  };
}

/**
 * A proxy of the HTTP server at `target`, at the loopback, passing every request on as it is but
 * those `held` gives a promise of, which it holds until the promise resolves.
 */
async function holdingProxy(target: string, held: (request: IncomingMessage) => Promise<void> | null): Promise<{ readonly url: string; readonly close: () => Promise<void> }> {
  const to = new URL(target);
  const server = createServer((request, response) => {
    void (held(request) ?? Promise.resolve()).then(() => {
      const passed = forward({ host: to.hostname, port: to.port, path: request.url, method: request.method, headers: request.headers }, (answer) => {
        response.writeHead(answer.statusCode ?? 502, answer.headers);
        answer.pipe(response);
      });
      passed.on("error", () => response.destroy());
      request.pipe(passed);
    });
  });
  await new Promise<void>((listening) => server.listen(0, "127.0.0.1", listening));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}${to.pathname === "/" ? "" : to.pathname}`,
    close: () => new Promise<void>((closed) => {
      server.closeAllConnections();
      server.close(() => closed());
    }),
  };
}
