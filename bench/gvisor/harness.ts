/**
 * The gvisor system's runs: upstream gVisor's runsc, from an OCI bundle of the instance image,
 * saved with `runsc checkpoint` (live: `--leave-running`) to the runner's disk and uploaded to
 * the bucket, restored with `runsc restore --background`: warm from the image directory the
 * save staged, cold from the bucket, either downloaded whole first (`fetch`) or read through
 * an rclone FUSE mount of the bucket as the sandbox runs, the pages file preloaded behind it
 * (`lazy`). README.md says why each setting is what it is.
 *
 *   node harness.ts <profile>
 *
 * Run as root, by run.sh, in the job ci.yml's bench job sets up: its directory BENCH_DIR,
 * holding host.json and store.json, which every line carries, and the store's variables in the
 * environment (common/store/up.sh); BENCH_CASES (fixture/MiB, all of common/cases.json if
 * empty) and BENCH_RUNS. Writes one line per run and phase to BENCH_DIR/results.jsonl, and
 * each run's runsc and rclone logs under BENCH_DIR/logs.
 */
import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { appendFileSync, closeSync, existsSync, mkdirSync, openSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { connect } from "node:net";
import { join } from "node:path";

import { config, HOOK } from "../common/oci/config.ts";
import { type Case, casesOf, coldsOf, cyclesOf, hasControl, liveSavesOf, returnsOf, roundsOf, SETUP_TRIES } from "../common/plan.ts";

const here = new URL(".", import.meta.url).pathname;
const DRIVER = join(here, "../common/dist/driver.mjs");
const S3 = join(here, "../common/dist/s3.mjs");
/**
 * A cold `fetch` restore's download, on its critical path: 16 MiB ranges, 16 at once. AWS's S3
 * performance whitepaper asks one connection for each 85-90 MB/s wanted, in 8-16 MB ranges;
 * gVisor's own remote reader reads 16 MiB ranges, up to 160 at once (runsc/checkpointgofer/gcs).
 */
const DOWNLOAD = ["--at-once", "16", "--range-bytes", String(16 << 20)];

const RUNSC = "/usr/local/bin/runsc";
const RCLONE = "/usr/local/bin/rclone";
/** The release this job runs, as its runsc says it, or where none is installed, as in a test, none. */
const GVISOR_RELEASE = /version (\S+)/u.exec(existsSync(RUNSC) ? spawnSync(RUNSC, ["--version"], { encoding: "utf8" }).stdout : "")?.[1] ?? "not installed";
export const RCLONE_VERSION = "v1.76.1";
const IMAGE = "ghcr.io/eaucoin/alasio-agent:10.0.37@sha256:82c90bf72b5d2dfa656afada5392d376696dfed64f764a578bea08443f1937af";

/** runsc's state for the job's sandboxes. */
const ROOT = "/run/gvbench";
const BENCH_DIR = process.env["BENCH_DIR"] ?? "";
/** Where images are staged, runs' files kept and the rootfs unpacked: the disk host.sh measured. */
const WORK = join(BENCH_DIR, "staging", "gvisor");
const ROOTFS = join(WORK, "rootfs");

/** The instance's network: a namespace of its own with one veth, the same addresses on every restore. */
const NETNS = "gvb";
const HOST_IP = "10.88.0.1";
const SANDBOX_IP = "10.88.0.2";
const PORT = 8765;
const URL_ = `http://${SANDBOX_IP}:${PORT}/mcp`;



const now = (): bigint => process.hrtime.bigint();
const msBetween = (from: bigint, to: bigint): number => Number(to - from) / 1e6;
const sleep = (wait: number) => new Promise<void>((resolve) => setTimeout(resolve, wait));

// ---------------------------------------------------------------- processes

/** How long any one command may take: a run whose command hangs fails, and the job goes on. */
const COMMAND_TIMEOUT_MS = 600_000;
/** How long the driver has to set a case up: one that installs packages and a model, or runs hundreds of cells, takes minutes. */
const SETUP_TIMEOUT_MS = 1_800_000;

interface Ran {
  readonly code: number | null;
  readonly stdout: string;
  readonly stderr: string;
  readonly timedOut: boolean;
}

/** A child that runs in the background, whose end can be awaited; killed if it outlasts `timeoutMs`. */
interface Background {
  readonly child: ChildProcess;
  readonly done: Promise<Ran>;
  readonly timeoutMs: number;
}

interface Spawned {
  readonly env?: NodeJS.ProcessEnv;
  readonly stdoutFd?: number;
  readonly timeoutMs?: number;
}

function background(file: string, args: readonly string[], { env = process.env, stdoutFd, timeoutMs = COMMAND_TIMEOUT_MS }: Spawned = {}): Background {
  const child = spawn(file, args, { env, stdio: ["ignore", stdoutFd ?? "pipe", stdoutFd ?? "pipe"] });
  let stdout = "";
  let stderr = "";
  let timedOut = false;
  child.stdout?.on("data", (chunk: Buffer) => { stdout += chunk.toString(); });
  child.stderr?.on("data", (chunk: Buffer) => { stderr += chunk.toString(); });
  const timer = setTimeout(() => {
    timedOut = true;
    child.kill("SIGKILL");
  }, timeoutMs);
  const done = new Promise<Ran>((resolve, reject) => {
    child.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("close", (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr, timedOut });
    });
  });
  return { child, done, timeoutMs };
}

/** What `bg` ran, once it has ended well; `what` names it in the error if it did not. */
async function ok(bg: Background, what: string): Promise<Ran> {
  const ran = await bg.done;
  if (ran.timedOut) throw new Error(`${what} did not end in ${bg.timeoutMs / 1000} s: ${(ran.stderr || ran.stdout).trim().slice(-2000)}`);
  if (ran.code !== 0) throw new Error(`${what} exited ${ran.code}: ${(ran.stderr || ran.stdout).trim().slice(-4000)}`);
  return ran;
}

/** Runs `file` to its end; throws if it fails, unless `allowFail`. */
function run(file: string, args: readonly string[], options: Spawned & { readonly allowFail?: boolean; readonly what?: string } = {}): Promise<Ran> {
  const bg = background(file, args, options);
  return options.allowFail ? bg.done : ok(bg, options.what ?? `${file} ${args.join(" ")}`);
}

const json = async <T>(ran: Promise<Ran>): Promise<T> => JSON.parse((await ran).stdout.trim().split("\n").at(-1) ?? "") as T;

/** The largest VmHWM each of `pids` reaches while sampled, every 50 ms, until stopped. */
function peakSampler(pids: () => readonly number[]) {
  let peak = 0;
  const sample = () => {
    let sum = 0;
    for (const pid of pids()) {
      try {
        const kib = /VmHWM:\s+(\d+) kB/u.exec(readFileSync(`/proc/${pid}/status`, "utf8"))?.[1];
        sum += Number(kib ?? 0) * 1024;
      } catch {
        // Gone already: its last sample stands.
      }
    }
    peak = Math.max(peak, sum);
  };
  const timer = setInterval(sample, 50);
  return { stop: () => { sample(); clearInterval(timer); return peak; } };
}

// ---------------------------------------------------------------- the driver and the store

const token = randomBytes(32).toString("hex");
const endpointArgs = ["--url", URL_, "--header", `Authorization: Bearer ${token}`];
const driver = <T>(command: string, args: readonly string[]): Promise<T> => json<T>(run(process.execPath, [DRIVER, command, ...endpointArgs, ...args], { what: `the driver's ${command}`, ...(command === "setup" ? { timeoutMs: SETUP_TIMEOUT_MS } : {}) }));
const s3 = <T>(args: readonly string[]): Promise<T> => json<T>(run(process.execPath, [S3, ...args]));

/** The bytes of the objects under `prefix`. */
const bucketBytes = async (prefix: string): Promise<number> => (await s3<{ bytes: number }>(["bytes", prefix])).bytes;

// ---------------------------------------------------------------- runsc

/**
 * How a run's sandbox is saved and restored. `TUNED` is gvisor's configuration, every
 * optimization gvisor.dev documents for this workload (README.md); `DEFAULTS` is runsc and the
 * runner as they come, beside it.
 */
interface Setup {
  /** What the run's files and logs are named by. */
  readonly name: string;
  /** The system its results are of. */
  readonly system: "gvisor" | "gvisor-base" | "gvisor-fork";
  /** The flags every one of its runsc commands takes, besides its root and its logs. */
  readonly flags: readonly string[];
  /** Whether it is the fork, whose saves are deltas of the last and which reads the bucket itself (saveLayered, coldStore). */
  readonly layered: boolean;
  /** The variant its saves, its warm restore and its fetched cold restore carry. */
  readonly variant: string;
  /** runsc's `--host-settings`: `adjust` sets the host's memory settings as gVisor recommends. */
  readonly hostSettings: "adjust" | "check";
  /** `runsc checkpoint`'s flags, but its image path and `--leave-running`. */
  readonly checkpoint: readonly string[];
  /** Whether `runsc restore` runs the sandbox before its memory is loaded (`--background`). */
  readonly background: boolean;
  /** Whether the warm restore reads the staged pages file past the page cache (`--direct-io=on`). */
  readonly warmDirect: boolean;
  /** A cold restore through rclone's mount of the bucket as well, of this variant, with these `rclone mount` flags. */
  readonly lazy: { readonly variant: string; readonly mount: readonly string[] } | null;
}

const TUNED: Setup = {
  name: "tuned",
  system: "gvisor",
  flags: [],
  layered: false,
  variant: "fetch",
  hostSettings: "adjust",
  // Written through the page cache, which the upload then reads: README.md, "Tuning".
  checkpoint: ["--compression=none", "--exclude-committed-zero-pages"],
  background: true,
  warmDirect: true,
  lazy: {
    variant: "lazy",
    // rclone's own chunked reading, which beat its suggested 16 streams of 4 MiB: README.md, "Tuning".
    mount: ["--read-only", "--vfs-cache-mode", "full"],
  },
};

/** Upstream's release the fork is built on, as TUNED. */
const BASE: Setup = { ...TUNED, name: "base", system: "gvisor-base" };

/** The fork, by its own command line alone, with the flags alasio ships it with (cluster/node). */
const FORK: Setup = {
  name: "fork",
  system: "gvisor-fork",
  variant: "fork",
  layered: true,
  flags: [
    "--dirty-tracking=wp", "--app-huge-pages=false", "--restore-validate-files=all", "--working-set-window=3s", "--working-set-after-save=off",
    "--save-dentry-eviction=running", "--restore-file-parallelism=8", "--allow-live-tcp-migration=false", "--cow=on",
  ],
  hostSettings: "adjust",
  checkpoint: ["--compression=none"],
  background: true,
  warmDirect: false,
  lazy: null,
};

const DEFAULTS: Setup = { system: "gvisor", flags: [], layered: false, name: "defaults", variant: "defaults", hostSettings: "check", checkpoint: [], background: true, warmDirect: false, lazy: null };

/** The host's settings `--host-settings=adjust` changes (runsc/hostsettings), as they are now. */
const HOST_SETTINGS = ["/sys/kernel/mm/transparent_hugepage/shmem_enabled", "/sys/kernel/mm/transparent_hugepage/defrag", "/proc/sys/vm/max_map_count"];

function hostSettings(): Record<string, string> {
  // A THP file names its choices and brackets the one made: "always [never] advise".
  return Object.fromEntries(HOST_SETTINGS.map((path) => {
    const said = readFileSync(path, "utf8").trim();
    return [path, /\[(\S+)\]/u.exec(said)?.[1] ?? said];
  }));
}

function putHostSettings(values: Record<string, string>): void {
  for (const [path, value] of Object.entries(values)) writeFileSync(path, value);
}

/** runsc's flags for every command of a sandbox: its root, its logs in `logDir`, its host settings. */
const runscFlags = (setup: Setup, logDir: string) => [`--root=${ROOT}`, `--debug-log=${logDir}/`, `--host-settings=${setup.hostSettings}`, ...setup.flags];

const runsc = (setup: Setup, logDir: string, args: readonly string[], allowFail = false) => run(RUNSC, [...runscFlags(setup, logDir), ...args], { allowFail });

/**
 * A runsc command that starts a sandbox, `run` or `restore`: the sandbox's own output, which
 * it holds open as long as it runs, goes to the file `out`, so the command's end is its exit.
 */
async function sandboxCommand(setup: Setup, logDir: string, out: string, args: readonly string[]): Promise<void> {
  const fd = openSync(out, "a");
  try {
    await run(RUNSC, [...runscFlags(setup, logDir), ...args], { stdoutFd: fd });
  } catch (error) {
    throw new Error(`${error instanceof Error ? error.message : String(error)}: ${readFileSync(out, "utf8").trim().slice(-2000)}`);
  } finally {
    closeSync(fd);
  }
}

async function netUp(): Promise<void> {
  await run("ip", ["netns", "add", NETNS]);
  await run("ip", ["link", "add", "gvb-host", "type", "veth", "peer", "name", "eth0", "netns", NETNS]);
  await run("ip", ["addr", "add", `${HOST_IP}/30`, "dev", "gvb-host"]);
  await run("ip", ["link", "set", "gvb-host", "up"]);
  await run("ip", ["-n", NETNS, "addr", "add", `${SANDBOX_IP}/30`, "dev", "eth0"]);
  await run("ip", ["-n", NETNS, "link", "set", "eth0", "up"]);
  await run("ip", ["-n", NETNS, "link", "set", "lo", "up"]);
  await run("ip", ["-n", NETNS, "route", "add", "default", "via", HOST_IP]);
}

async function netDown(): Promise<void> {
  await run("ip", ["netns", "del", NETNS], { allowFail: true });
  await run("ip", ["link", "del", "gvb-host"], { allowFail: true });
}

/** Unpacks the instance image into ROOTFS, once per job. */
async function prepareRootfs(): Promise<void> {
  await run("docker", ["pull", "-q", IMAGE]);
  const container = (await run("docker", ["create", IMAGE])).stdout.trim();
  mkdirSync(ROOTFS, { recursive: true });
  await run("bash", ["-c", `docker export ${container} | tar -x -C ${ROOTFS}`]);
  await run("docker", ["rm", container]);
  await run(join(here, "../common/internet.sh"), ["10.88.0.0/30", ROOTFS]);
}

/** The bundle of an instance whose /attach is `attach`, in `dir`: the runner systems' spec, its cgroup named. */
function writeBundle(dir: string, id: string, attach: string): void {
  mkdirSync(dir, { recursive: true });
  writeFileSync(join(dir, "config.json"), JSON.stringify(config({ rootfs: ROOTFS, attach, netns: `/var/run/netns/${NETNS}`, port: PORT, cgroupsPath: `/gvbench/${id}` }), null, 2));
}

const cgroupDir = (id: string) => `/sys/fs/cgroup/gvbench/${id}`;
const cgroupRead = (id: string, file: string): number => Number(readFileSync(join(cgroupDir(id), file), "utf8").trim());

/** Waits until something accepts connections on the sandbox's port. */
async function portUp(timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const up = await new Promise<boolean>((resolve) => {
      const socket = connect({ host: SANDBOX_IP, port: PORT });
      socket.once("connect", () => { socket.destroy(); resolve(true); });
      socket.once("error", () => { socket.destroy(); resolve(false); });
    });
    if (up) return;
    if (Date.now() > deadline) throw new Error(`nothing listens on ${SANDBOX_IP}:${PORT} after ${timeoutMs} ms`);
    await sleep(50);
  }
}

/** Ends an instance without saving it. */
async function endInstance(setup: Setup, logDir: string, id: string): Promise<void> {
  await runsc(setup, logDir, ["kill", id, "KILL"], true);
  await runsc(setup, logDir, ["delete", "--force", id], true);
}

/** The Sentry's log of the sandbox whose commands logged into `logDir`. */
function bootLog(logDir: string): string {
  const name = readdirSync(logDir).filter((each) => each.endsWith(".boot.txt")).sort().at(-1);
  if (name === undefined) throw new Error(`no boot log in ${logDir}`);
  return readFileSync(join(logDir, name), "utf8");
}

/** The time of a glog line ("I1026 19:45:01.123456 ..."), in microseconds of its day. */
function lineMicros(line: string): number {
  const found = /^[IWEF]\d{4} (\d{2}):(\d{2}):(\d{2})\.(\d{6})/u.exec(line);
  if (!found) throw new Error(`not a log line: ${line}`);
  const [, h, m, s, us] = found.map(Number) as [number, number, number, number, number];
  return ((h * 60 + m) * 60 + s) * 1e6 + us;
}

/**
 * The `nth` save's pause in the Sentry's log: from "Sandbox save started, pausing all tasks."
 * to "Tasks resumed after save." (a save that leaves the sandbox running) or "Save succeeded"
 * (one that ends it).
 */
function savePause(log: string, nth: number, live: boolean): { readonly ms: number; readonly lines: readonly string[] } {
  const lines = log.split("\n");
  const starts = lines.flatMap((line, index) => (line.includes("Sandbox save started, pausing all tasks.") ? [index] : []));
  const start = starts[nth];
  if (start === undefined) throw new Error(`the Sentry's log has no save ${nth + 1}`);
  const endText = live ? "Tasks resumed after save." : "Save succeeded";
  const end = lines.findIndex((line, index) => index > start && line.includes(endText));
  if (end === -1) throw new Error(`the Sentry's log has no "${endText}" after save ${nth + 1}`);
  const between = lines.slice(start, end + 1).filter((line) => /save|saved|Save/u.test(line));
  let us = lineMicros(lines[end] ?? "") - lineMicros(lines[start] ?? "");
  if (us < 0) us += 86_400e6;
  return { ms: us / 1e3, lines: between };
}

/** The Sentry's last warnings and errors, for a failure's message. */
function sentryWarnings(logDir: string): string {
  try {
    return bootLog(logDir).split("\n").filter((line) => /^[WEF]\d{4} /u.test(line)).slice(-5).join(" | ");
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

/**
 * How long a restore has, from t0, for its first exec to answer and its pages to be resident
 *; and how much longer its probe may take for the verify exec.
 */
const RESTORE_DEADLINE_MS = 300_000;
const VERIFY_ALLOWANCE_MS = 900_000;

/** How long a probe runs before the harness records what the sandbox is doing. */
const SLOW_PROBE_MS = 120_000;

/** Records in `out` the sandbox's processes, their states, and its TCP sockets, as the sandbox sees them. */
async function describeSandbox(setup: Setup, logDir: string, id: string, out: string): Promise<void> {
  const script = 'for d in /proc/[0-9]*; do echo "${d#/proc/} $(cat $d/comm) $(grep -E "^(State|Threads)" $d/status | tr "\\n" " ")"; done; cat /proc/net/tcp';
  const ran = await runsc(setup, logDir, ["exec", id, "/bin/sh", "-c", script], true);
  writeFileSync(out, `${ran.stdout}${ran.stderr}`);
}

/** What the restored Sentry logged of loading its memory. */
const loadLines = (log: string): string[] => log.split("\n").filter((line) => /MemoryFile.*loaded|Async page loading completed|All MemoryFile/u.test(line));

// ---------------------------------------------------------------- results

interface Common {
  readonly host: Record<string, unknown>;
  readonly store: Record<string, unknown>;
  readonly profile: string;
  readonly emulated: boolean;
}

type Row = Record<string, unknown>;

const NULL_SAVE = { save_total_ms: null, unavailable_ms: null, pause_reported_ms: null, slowdown: null, precopy_passes: null, precopy_bytes: null, image_bytes: null, uploaded_bytes: null };
const NULL_RESTORE = { first_exec_ms: null, verify_ms: null, resident_ms: null, resident_how: null, memory_peak_bytes: null, memory_bytes: null, workload_rss_bytes: null };
const NULL_CORRECTNESS = { marker: null, memory: null, children: null, file: null, socket: null, running: null, notice: null };

function rowOf(common: Common, at: { system: string; fixture: string; size: number; run: number }, variant: string, phase: string, result: { ok: boolean; failure: string | null; metrics: Row; correctness?: Row; details?: Row }, mounted = false): Row {
  const restore = phase.startsWith("restore");
  return {
    schema: 3,
    system: at.system,
    variant,
    target: "host",
    fixture: at.fixture,
    size_mib: at.size,
    profile: common.profile,
    emulated: common.emulated,
    run: at.run,
    phase,
    tier: null,
    ok: result.ok,
    failure: result.failure,
    metrics: { ...(restore ? NULL_RESTORE : NULL_SAVE), ...result.metrics },
    correctness: { ...NULL_CORRECTNESS, ...result.correctness },
    host: common.host,
    store: common.store,
    versions: { system: `gVisor ${GVISOR_RELEASE}${mounted ? `, rclone ${RCLONE_VERSION}` : ""}`, bayma: "0.15.19", seaweedfs: "4.54", toxiproxy: "2.13.0" },
    ci: { run_id: Number(process.env["GITHUB_RUN_ID"] ?? 0), job: process.env["GITHUB_JOB"] ?? "", sha: process.env["GITHUB_SHA"] ?? "" },
    at: new Date().toISOString(),
    details: result.details ?? {},
  };
}

type At = Parameters<typeof rowOf>[1];

/** What the driver's probe says. */
interface Probed {
  readonly ok: boolean;
  readonly failure: string | null;
  readonly first_exec_ms: number;
  readonly verify_ms: number;
  readonly workload_rss_bytes: number;
  readonly correctness: Row;
  readonly verify_end_ns: string;
  readonly first: Row;
  readonly verified: Row;
}

const failed = (error: unknown) => ({ ok: false, failure: error instanceof Error ? error.message : String(error), metrics: {} });

// ---------------------------------------------------------------- a run

interface Paths {
  readonly id: string;
  readonly dir: string;
  /** Where its runsc and rclone logs go, which the job uploads. */
  readonly logs: string;
  readonly attach: string;
  readonly attachSaved: string;
  readonly bundle: string;
  /** Its `n`th save's image: the live ones' first, the one that ends it after. */
  readonly image: (n: number) => string;
  readonly prefix: string;
}

function pathsOf(profile: string, setup: Setup, fixture: string, size: number, runNo: number): Paths {
  const id = `gvb-${setup.name}-${fixture}-${size}-r${runNo}`;
  const dir = join(WORK, "runs", id);
  return {
    id,
    dir,
    logs: join(BENCH_DIR, "logs", id),
    attach: join(dir, "attach"),
    attachSaved: join(dir, "attach.saved"),
    bundle: join(dir, "bundle"),
    image: (n) => join(dir, `image-${n}`),
    prefix: `gvisor/${profile}/${id}/`,
  };
}

/** The run's /attach, as alasio's node agent attaches a workspace: its token, an empty env, the workspace and home. */
async function makeAttach(attach: string): Promise<void> {
  mkdirSync(join(attach, "ws", "workspace"), { recursive: true });
  mkdirSync(join(attach, "ws", "home"), { recursive: true });
  writeFileSync(join(attach, "env"), "");
  writeFileSync(join(attach, "token"), token);
  await run("chown", ["-R", "1000:1000", attach]);
}

const dirBytes = (dir: string): number => readdirSync(dir).reduce((sum, name) => sum + statSync(join(dir, name)).size, 0);
const dirFiles = (dir: string) => readdirSync(dir).map((name) => ({ name, size: statSync(join(dir, name)).size }));

/** Drops the page cache, as every restore starts with none of the image in it. */
async function dropCaches(): Promise<void> {
  await run("sync", []);
  writeFileSync("/proc/sys/vm/drop_caches", "1");
}

/** Puts back /attach as the save that ended the instance left it, each file in place: with its own inode, as the storage of a
 * workspace keeps it. Copied anew, each would have another, and a library the session loads after the restore may have that of
 * one it holds loaded, which the dynamic linker then takes it for. Hard links are not made again, as rsync would make a file anew
 * for one; a second pass says whether all is as it was. */
async function rewindAttach(p: Paths): Promise<void> {
  const args = ["-aAX", "--checksum", "--inplace", "--delete-before", "--modify-window=-1"];
  await run("rsync", [...args, `${p.attachSaved}/`, `${p.attach}/`]);
  const left = (await run("rsync", [...args, "--dry-run", "--itemize-changes", `${p.attachSaved}/`, `${p.attach}/`])).stdout.trim();
  if (left !== "") throw new Error(`/attach could not be put back: ${left.slice(0, 500)}`);
}

/**
 * One restore of the save-stop image: `prepare` (inside t0) readies the image directory and
 * says what to restore from; the restore, the probe and `runsc wait --restore` then run.
 */
async function restore(
  setup: Setup,
  p: Paths,
  fixture: string,
  runId: string,
  sessionId: string,
  name: string,
  prepare: () => Promise<{ readonly imagePath: string; readonly direct: boolean; readonly helpers: () => readonly number[]; readonly details: Row; readonly helperPeakBytes?: number; readonly layers?: readonly string[] }>,
  keep = false,
  unchecked = false,
): Promise<{ ok: boolean; failure: string | null; metrics: Row; correctness?: Row; details: Row }> {
  const logDir = join(p.logs, name);
  mkdirSync(logDir, { recursive: true });
  let kept = false;
  await netUp();
  try {
    let helperPeak = 0;
    let sampler: ReturnType<typeof peakSampler> | undefined;
    const t0 = now();
    const probe = background(process.execPath, [DRIVER, "probe", ...endpointArgs, "--session", sessionId, "--fixture", fixture, "--run-id", runId, "--t0-ns", String(t0), ...(unchecked ? ["--unchecked"] : [])], { timeoutMs: RESTORE_DEADLINE_MS + VERIFY_ALLOWANCE_MS });
    try {
      const prepared = await prepare();
      helperPeak += prepared.helperPeakBytes ?? 0;
      sampler = peakSampler(prepared.helpers);
      const restoreStart = now();
      await sandboxCommand(setup, logDir, join(p.logs, `${name}.out`), [
        "restore", "--detach", `--bundle=${p.bundle}`, `--image-path=${prepared.imagePath}`, ...(setup.background ? ["--background"] : []), ...(prepared.direct ? ["--direct-io=on"] : ["--direct-io=off"]), ...(prepared.layers ?? []).map((layer) => `--layer-path=${layer}`), p.id,
      ]);
      const restored = now();
      const waited = runsc(setup, logDir, ["wait", "--restore", p.id]).then(() => now());
      // A restore that fails once it has returned, as when bayma's hook refuses it, ends the
      // sandbox; the probe would wait on it for nothing.
      const never = new Promise<never>(() => {});
      const failed = waited.then(() => never);
      const ended = runsc(setup, logDir, ["wait", p.id], true).then((ran): never => {
        throw new Error(`the sandbox ended (${ran.stdout.trim()}) before the probe did: ${sentryWarnings(logDir)}`);
      });
      failed.catch(() => {});
      ended.catch(() => {});
      // What the sandbox runs, for the logs, where the probe takes long past any restore's time.
      const slow = setTimeout(() => void describeSandbox(setup, logDir, p.id, join(p.logs, `${name}.slow`)), SLOW_PROBE_MS);
      const probed = await Promise.race([ok(probe, "the probe"), failed, ended]).finally(() => clearTimeout(slow));
      const said = JSON.parse(probed.stdout.trim().split("\n").at(-1) ?? "") as Probed;
      if (said.first_exec_ms > RESTORE_DEADLINE_MS) throw new Error(`the first exec answered ${Math.round(said.first_exec_ms)} ms after the restore was asked, past the ${RESTORE_DEADLINE_MS / 1000} s a restore has`);
      const left = RESTORE_DEADLINE_MS - msBetween(t0, now());
      const residentAt = await Promise.race([waited, sleep(Math.max(0, left)).then((): never => {
        throw new Error(`the sandbox's pages were not all resident ${RESTORE_DEADLINE_MS / 1000} s after the restore was asked`);
      })]);
      const memoryBytes = cgroupRead(p.id, "memory.current");
      const memoryPeak = cgroupRead(p.id, "memory.peak");
      helperPeak += sampler.stop();
      sampler = undefined;
      const log = bootLog(logDir);
      kept = keep && said.ok;
      return {
        ok: said.ok,
        failure: said.failure,
        metrics: {
          first_exec_ms: said.first_exec_ms,
          verify_ms: said.verify_ms,
          resident_ms: msBetween(t0, residentAt),
          resident_how: "signal",
          memory_peak_bytes: memoryPeak + helperPeak,
          memory_bytes: memoryBytes,
          workload_rss_bytes: said.workload_rss_bytes,
        },
        correctness: said.correctness,
        details: {
          ...prepared.details,
          verified: said.verified,
          first: said.first,
          prepare_ms: msBetween(t0, restoreStart),
          runsc_restore_ms: msBetween(restoreStart, restored),
          resident_after_verify_ms: msBetween(BigInt(said.verify_end_ns), residentAt),
          helper_peak_bytes: helperPeak,
          cgroup_memory_peak_bytes: memoryPeak,
          sentry: loadLines(log),
        },
      };
    } finally {
      sampler?.stop();
      probe.child.kill("SIGKILL");
      writeFileSync(join(p.logs, `${name}.probe.err`), (await probe.done).stderr);
    }
  } finally {
    if (!kept) {
      await endInstance(setup, logDir, p.id);
      await netDown();
    }
  }
}

interface Job {
  readonly common: Common;
  /** The host's settings as the runner came, which `DEFAULTS` runs on. */
  readonly runnerSettings: Record<string, string>;
  readonly copyMibS: number;
  readonly results: string;
  readonly rclone: NodeJS.ProcessEnv;
}

function emit(job: Job, row: Row): void {
  appendFileSync(job.results, `${JSON.stringify(row)}\n`);
  console.log(`  ${String(row["variant"])} ${String(row["phase"])}: ${row["ok"] ? "ok" : `failed: ${String(row["failure"])}`}`);
}

/** What the fixture's ticker says of a window. */
interface Gaps {
  readonly max_gap_ms: number;
  readonly slowdown: number | null;
}

/** The images a sandbox was saved to so far, the last one's layers last: what the fork's next save is a delta of. */
interface Chain {
  readonly images: { readonly path: string; readonly digest: string; readonly bytes: number }[];
}

/**
 * Whether the fork's next save is whole rather than a delta: where the images it would read from are more than 16, the
 * deltas as large as their base together, or one of them more than half its size, as alasio decides it.
 */
function wholeDue({ images }: Chain): boolean {
  if (images.length === 0 || images.length + 1 > 16) return true;
  const sizes = images.map(({ bytes }) => bytes);
  const base = Math.max(...sizes);
  const deltas = sizes.toSpliced(sizes.indexOf(base), 1);
  return deltas.reduce((sum, each) => sum + each, 0) >= base || deltas.some((each) => each * 2 > base);
}

/**
 * The run's `n`th save: `runsc checkpoint` into the run's staging directory (live: `--leave-running`, the
 * fixture's window around it), then the image uploaded; done when its last object is in. `nth` is which of the
 * sandbox's own saves it is, whose log is in `logDir`.
 */
async function save(setup: Setup, logDir: string, p: Paths, chain: Chain, n: number, nth: number, live: boolean, mark?: () => Promise<unknown>, gaps?: () => Promise<Gaps>) {
  const image = p.image(n);
  // BENCH_DELTAS=off: every save whole, to tell what a delta saves.
  const parent = setup.layered && process.env["BENCH_DELTAS"] !== "off" && !wholeDue(chain) ? chain.images.at(-1) : undefined;
  if (parent === undefined) chain.images.length = 0;
  const summaryFile = join(p.logs, `save-${n}.json`);
  await mark?.();
  const t0 = now();
  await runsc(setup, logDir, [
    "checkpoint", `--image-path=${image}`, ...(live ? ["--leave-running"] : []), ...setup.checkpoint, `--save-restore-exec-argv=${HOOK.join(" ")}${setup.layered && live ? " --leave-running" : ""}`,
    ...(setup.layered ? [`--summary-file=${summaryFile}`, ...(live ? [`--precopy=${process.env["BENCH_PRECOPY"] ?? "auto"}`, `--precopy-throttle=${process.env["BENCH_THROTTLE"] ?? "on"}`, "--direct"] : []), ...(parent === undefined ? [] : [`--parent-image-path=${parent.path}`])] : []),
    p.id,
  ]);
  const saved = now();
  const summary = setup.layered ? (JSON.parse(readFileSync(summaryFile, "utf8")) as { image: { digest: string }; save?: { pause_ms?: number }; precopy?: { rounds?: number; bytes?: number } | null }) : null;
  // The fork's images are kept once each, by their digest, where each restore finds those it reads from.
  const prefix = `${p.prefix}${summary === null ? `image-${n}` : `layers/${summary.image.digest}`}/`;
  const upload = await s3<{ files: number; bytes: number }>(["upload", image, prefix]);
  const t1 = now();
  const window = await gaps?.();
  if (summary !== null) chain.images.push({ path: image, digest: summary.image.digest, bytes: dirBytes(image) });
  const pause = summary === null ? savePause(bootLog(logDir), nth, live) : { ms: summary.save?.pause_ms ?? null, lines: [] };
  return {
    ok: true,
    failure: null as string | null,
    metrics: {
      save_total_ms: msBetween(t0, t1),
      ...(window ? { unavailable_ms: window.max_gap_ms, slowdown: window.slowdown } : {}),
      pause_reported_ms: pause.ms,
      precopy_passes: summary?.precopy?.rounds ?? 0,
      precopy_bytes: summary?.precopy?.bytes ?? 0,
      image_bytes: dirBytes(image),
      uploaded_bytes: await bucketBytes(prefix),
    },
    details: { save: n, delta: parent !== undefined, checkpoint_ms: msBetween(t0, saved), upload_ms: msBetween(saved, t1), upload, files: dirFiles(image), ...(window ? { gaps: window } : {}), sentry: pause.lines, ...(summary === null ? {} : { summary }) } as Row,
  };
}

interface Ready {
  readonly sessionId: string;
  readonly said: Row;
}

/** An instance booted and its case set up in it. */
async function bootAndSetUp(job: Job, setup: Setup, p: Paths, logDir: string, { fixture, size_mib }: Case, runId: string): Promise<Ready> {
  await makeAttach(p.attach);
  writeBundle(p.bundle, p.id, p.attach);
  mkdirSync(logDir, { recursive: true });
  if (setup.hostSettings === "check") putHostSettings(job.runnerSettings);
  await netUp();
  await sandboxCommand(setup, logDir, join(logDir, "instance.out"), ["run", "--detach", `--bundle=${p.bundle}`, p.id]);
  await portUp(120_000);
  const said = await driver<Row>("setup", ["--fixture", fixture, "--size-mib", String(size_mib), "--run-id", runId, "--rate-mib-s", String(job.copyMibS)]);
  return { sessionId: String(said["session_id"]), said };
}

/** As bootAndSetUp, a new instance up to SETUP_TRIES times; a row of how it went, and null where none was set up. */
async function setUp(job: Job, setup: Setup, p: Paths, logDir: string, at: At, asked: Case, runId: string): Promise<Ready | null> {
  const failures: string[] = [];
  const from = now();
  for (let tries = 1; tries <= SETUP_TRIES; tries++) {
    try {
      const ready = await bootAndSetUp(job, setup, p, logDir, asked, runId);
      const { session_id: _, ...said } = ready.said;
      emit(job, rowOf(job.common, at, setup.variant, "setup", { ok: true, failure: null, metrics: {}, details: { failures, setup_ms: msBetween(from, now()), said } }));
      return ready;
    } catch (error) {
      failures.push(`${error instanceof Error ? error.message : String(error)}; ${sentryWarnings(logDir)}`);
      await endInstance(setup, logDir, p.id);
      await netDown();
      rmSync(p.attach, { recursive: true, force: true });
    }
  }
  emit(job, rowOf(job.common, at, setup.variant, "setup", { ok: false, failure: `not set up in ${SETUP_TRIES} tries: ${failures.at(-1)}`, metrics: {}, details: { failures } }));
  return null;
}

/** The case in an instance that is never saved, asked what a restored one is: what it does wrong, or slower, is no restore's. */
async function unsaved(job: Job, setup: Setup, asked: Case, runNo: number): Promise<void> {
  const at = { system: setup.system, fixture: asked.fixture, size: asked.size_mib, run: runNo };
  const p = pathsOf(job.common.profile, { ...setup, name: `${setup.name}-unsaved` }, asked.fixture, asked.size_mib, runNo);
  const logDir = join(p.logs, "instance");
  const runId = `unsaved-${p.id}-${process.env["GITHUB_RUN_ID"] ?? "local"}`;
  rmSync(p.dir, { recursive: true, force: true });
  rmSync(p.logs, { recursive: true, force: true });
  const ready = await setUp(job, setup, p, logDir, at, asked, runId);
  if (ready === null) return;
  const { sessionId } = ready;
  const session = ["--session", sessionId, "--fixture", asked.fixture];
  try {
    await driver("mark", session);
    await sleep(5_000);
    const window = await driver<Gaps>("gaps", session);
    const failures: string[] = [];
    for (let round = 1; round <= liveSavesOf(asked); round++) failures.push(...((await driver<{ failures?: string[] }>("step", session)).failures ?? []));
    const said = JSON.parse((await run(process.execPath, [DRIVER, "probe", ...endpointArgs, ...session, "--run-id", runId], { timeoutMs: RESTORE_DEADLINE_MS + VERIFY_ALLOWANCE_MS })).stdout.trim().split("\n").at(-1) ?? "") as Probed;
    const failure = [...failures, ...(said.failure === null ? [] : [said.failure])].join("; ");
    emit(job, rowOf(job.common, at, setup.variant, "unsaved", {
      ok: failure === "", failure: failure === "" ? null : failure,
      metrics: { unavailable_ms: window.max_gap_ms, slowdown: window.slowdown, first_exec_ms: said.first_exec_ms, verify_ms: said.verify_ms, workload_rss_bytes: said.workload_rss_bytes },
      correctness: said.correctness, details: { gaps: window, verified: said.verified, first: said.first },
    }));
  } catch (error) {
    emit(job, rowOf(job.common, at, setup.variant, "unsaved", failed(error)));
  } finally {
    await endInstance(setup, logDir, p.id);
    await netDown();
    rmSync(p.dir, { recursive: true, force: true });
  }
}

/**
 * One run of `setup`: setup, its live saves, save-stop, restore-warm, and the cold restores (both variants' for the
 * tuned setup, odd runs fetched first, even runs through the mount first).
 */
async function oneRun(job: Job, setup: Setup, asked: Case, runNo: number, pauseCheck: boolean): Promise<void> {
  const { fixture, size_mib: size } = asked;
  const at = { system: setup.system, fixture, size, run: runNo };
  const p = pathsOf(job.common.profile, setup, fixture, size, runNo);
  const runId = `gvisor-${job.common.profile}-${p.id}-${process.env["GITHUB_RUN_ID"] ?? "local"}`;
  const variant = setup.variant;
  const returns = returnsOf(process.env, asked, runNo);
  const colds = coldsOf(process.env);
  rmSync(p.dir, { recursive: true, force: true });
  rmSync(p.logs, { recursive: true, force: true });
  const logDir = join(p.logs, "instance");
  const ready = await setUp(job, setup, p, logDir, at, asked, runId);
  if (ready === null) return cleanRun(p);
  const { sessionId } = ready;
  const session = ["--session", sessionId, "--fixture", fixture];
  const settings = hostSettings();
  const saved = (result: Awaited<ReturnType<typeof save>>) => ({ ...result, details: { ...result.details, host_settings: settings } });
  const chain: Chain = { images: [] };
  let stopped: string | null = null;
  let taken = 0;
  try {
    if (pauseCheck) await checkPause(setup, logDir, p.id, sessionId, fixture);
    if (cyclesOf(asked) > 0) return await cycles(job, setup, p, logDir, at, asked, runId, sessionId, chain);

    const mark = () => driver("mark", session);
    const gaps = () => driver<Gaps>("gaps", session);
    for (let round = 1; round <= liveSavesOf(asked); round++) {
      try {
        const result = saved(await save(setup, logDir, p, chain, taken, taken, true, mark, gaps));
        const { failures = [] } = await driver<{ failures?: string[] }>("step", session);
        emit(job, rowOf(job.common, at, variant, "save-live", failures.length === 0 ? result : { ...result, ok: false, failure: `after the save: ${failures.join("; ")}` }));
      } catch (error) {
        emit(job, rowOf(job.common, at, variant, "save-live", failed(error)));
      } finally {
        if (!setup.layered) rmSync(p.image(taken), { recursive: true, force: true });
        taken += 1;
      }
    }
    try {
      emit(job, rowOf(job.common, at, variant, "save-stop", saved(await save(setup, logDir, p, chain, taken, taken, false))));
    } catch (error) {
      stopped = error instanceof Error ? error.message : String(error);
      emit(job, rowOf(job.common, at, variant, "save-stop", failed(error)));
    }
  } finally {
    await endInstance(setup, logDir, p.id);
    await netDown();
  }

  const restores: { variant: string; phase: string; lazy: boolean; go: () => ReturnType<typeof restore> }[] = [
    // The image directory the save staged, from the runner's disk: no restore starts with any of it in the page cache.
    ...(returns.warm ? [{ variant, phase: "restore-warm", lazy: false, go: () => restore(setup, p, fixture, runId, sessionId, "warm", async () => staged(setup, p, chain, taken)) }] : []),
    ...(!returns.cold ? [] : setup.layered ? [{ variant, phase: "restore-cold", lazy: false, go: () => coldStore(setup, p, chain, fixture, runId, sessionId) }] : [
      ...(colds.fetch || setup.lazy === null ? [{ variant, phase: "restore-cold", lazy: false, go: () => coldFetch(setup, p, taken, fixture, runId, sessionId) }] : []),
      ...(colds.lazy && setup.lazy !== null ? [{ variant: setup.lazy.variant, phase: "restore-cold", lazy: true, go: () => coldLazy(job, setup, setup.lazy?.mount ?? [], p, taken, fixture, runId, sessionId) }] : []),
    ].sort((a, b) => (runNo % 2 === 1 ? 1 : -1) * (Number(a.lazy) - Number(b.lazy)))),
  ];
  if (stopped !== null) {
    for (const each of restores) emit(job, rowOf(job.common, at, each.variant, each.phase, { ok: false, failure: `not reached: save-stop failed: ${stopped}`, metrics: {} }, each.lazy));
    await cleanRun(p);
    return;
  }
  // BENCH_RETURNED=on: the restores are of a sandbox that was restored and answered once before, whose image holds what it touched then (--working-set-window).
  if (process.env["BENCH_RETURNED"] === "on") {
    try {
      await dropCaches();
      const back = await restore(setup, p, fixture, runId, sessionId, "returned", async () => staged(setup, p, chain, taken), true, true);
      emit(job, rowOf(job.common, at, variant, "restore-warm", { ...back, details: { ...back.details, returned: true } }));
      if (!back.ok) throw new Error(back.failure ?? "the first return failed");
      await sleep(RETURNED_MS);
      taken += 1;
      const again = saved(await save(setup, join(p.logs, "returned"), p, chain, taken, 0, false));
      emit(job, rowOf(job.common, at, variant, "save-stop", { ...again, details: { ...again.details, returned: true } }));
    } catch (error) {
      emit(job, rowOf(job.common, at, variant, "save-stop", { ...failed(error), details: { returned: true } }));
      await cleanRun(p);
      return;
    } finally {
      await endInstance(setup, join(p.logs, "returned"), p.id);
      await netDown();
    }
  }
  await run("cp", ["-a", "--reflink=auto", p.attach, p.attachSaved]);
  for (const [index, each] of restores.entries()) {
    try {
      if (index > 0) await rewindAttach(p);
      await dropCaches();
      emit(job, rowOf(job.common, at, each.variant, each.phase, await each.go(), each.lazy));
    } catch (error) {
      emit(job, rowOf(job.common, at, each.variant, each.phase, failed(error), each.lazy));
    }
  }
  await cleanRun(p);
}

/** How long a sandbox restored under BENCH_RETURNED is left before it is saved again: past the window its working set is recorded in. */
const RETURNED_MS = 4_000;

/** The image the save staged, and those it reads from, on the runner's disk. */
const staged = (setup: Setup, p: Paths, chain: Chain, n: number) => ({
  imagePath: p.image(n), direct: setup.warmDirect, helpers: () => [], details: { source: "staged image directory", images: Math.max(1, chain.images.length) }, layers: chain.images.slice(0, -1).map(({ path }) => path),
});

/** Saves the sandbox and restores it from the save, over and over, each time the one the last restore left; the first that goes wrong ends the run. */
async function cycles(job: Job, setup: Setup, p: Paths, first: string, at: At, asked: Case, runId: string, sessionId: string, chain: Chain): Promise<void> {
  let logDir = first;
  for (let cycle = 0; cycle < cyclesOf(asked); cycle++) {
    try {
      const saved = await save(setup, logDir, p, chain, cycle, 0, false);
      emit(job, rowOf(job.common, at, setup.variant, "save-stop", { ...saved, details: { ...saved.details, cycle: cycle + 1 } }));
    } catch (error) {
      emit(job, rowOf(job.common, at, setup.variant, "save-stop", { ...failed(error), details: { cycle: cycle + 1 } }));
      break;
    } finally {
      await endInstance(setup, logDir, p.id);
      await netDown();
    }
    try {
      await dropCaches();
      const back = await restore(setup, p, asked.fixture, runId, sessionId, `cycle-${cycle + 1}`, async () => staged(setup, p, chain, cycle), cycle + 1 < cyclesOf(asked));
      emit(job, rowOf(job.common, at, setup.variant, "restore-warm", { ...back, details: { ...back.details, cycle: cycle + 1 } }));
      if (!back.ok) break;
    } catch (error) {
      emit(job, rowOf(job.common, at, setup.variant, "restore-warm", { ...failed(error), details: { cycle: cycle + 1 } }));
      break;
    }
    logDir = join(p.logs, `cycle-${cycle + 1}`);
    // Every image but those the next restore reads from.
    for (const name of readdirSync(p.dir)) if (name.startsWith("image-") && !chain.images.some(({ path }) => path === join(p.dir, name)) && name !== `image-${cycle}`) rmSync(join(p.dir, name), { recursive: true, force: true });
    if (!setup.layered) rmSync(p.image(cycle), { recursive: true, force: true });
  }
  await cleanRun(p);
}

/** Cold, the fork's own way: its checkpoint gofer reads the image and those it refers to from the bucket, as the sandbox runs. */
function coldStore(setup: Setup, p: Paths, chain: Chain, fixture: string, runId: string, sessionId: string) {
  return restore(setup, p, fixture, runId, sessionId, "cold-store", async () => {
    const image = join(p.dir, "store-options");
    mkdirSync(image, { recursive: true });
    const layers = `${p.prefix}layers/`;
    writeFileSync(join(image, "s3_opts.json"), JSON.stringify({
      endpoint: process.env["S3_ENDPOINT"], region: process.env["S3_REGION"] ?? "us-east-1", bucket: process.env["S3_BUCKET"] ?? "snapshots", addressing: "path",
      object_prefix: `${layers}${chain.images.at(-1)?.digest ?? ""}/`, layers_prefix: layers, read_parallel: 16, pages_retry: "while-running",
      credentials: { access_key_id: process.env["AWS_ACCESS_KEY_ID"], secret_access_key: process.env["AWS_SECRET_ACCESS_KEY"] },
    }), { mode: 0o600 });
    return { imagePath: image, direct: false, helpers: () => [], details: { source: "bucket, read by the checkpoint gofer", images: chain.images.length } };
  });
}

/** Cold, fetched: the image downloaded whole from the bucket, then restored from the runner's disk. */
function coldFetch(setup: Setup, p: Paths, n: number, fixture: string, runId: string, sessionId: string) {
  const image = join(p.dir, "image-fetched");
  return restore(setup, p, fixture, runId, sessionId, "cold-fetch", async () => {
    const started = now();
    const download = background(process.execPath, [S3, ...DOWNLOAD, "download", `${p.prefix}image-${n}/`, image]);
    const sampler = peakSampler(() => (download.child.pid === undefined ? [] : [download.child.pid]));
    const got = JSON.parse((await ok(download, "the download")).stdout.trim()) as { files: number; bytes: number };
    // Just written, the image is in the page cache: read through it, not past it.
    return { imagePath: image, direct: false, helpers: () => [], helperPeakBytes: sampler.stop(), details: { source: "bucket, downloaded whole", download: { ...got, ms: msBetween(started, now()) } } };
  }).finally(() => rmSync(image, { recursive: true, force: true }));
}

/**
 * Cold, `lazy`: the bucket mounted with rclone, the sandbox restored from the mount, its pages
 * read as it touches them and in the background, the pages file preloaded behind them.
 */
async function coldLazy(job: Job, setup: Setup, flags: readonly string[], p: Paths, n: number, fixture: string, runId: string, sessionId: string) {
  const mount = join(p.dir, "mount");
  const cache = join(p.dir, "rclone-cache");
  mkdirSync(mount, { recursive: true });
  let rclone: Background | undefined;
  let preload: Background | undefined;
  try {
    return await restore(setup, p, fixture, runId, sessionId, "cold-lazy", async () => {
      const started = now();
      rclone = background(RCLONE, [
        "mount", `bench:${process.env["S3_BUCKET"] ?? "snapshots"}/${p.prefix}image-${n}`, mount,
        ...flags,
        "--cache-dir", cache,
        "--log-file", join(p.logs, "rclone.log"),
        "--log-level", "INFO",
      ], { env: job.rclone });
      while (!existsSync(join(mount, "checkpoint.img"))) {
        if (rclone.child.exitCode !== null) throw new Error(`rclone mount exited ${rclone.child.exitCode}: ${readFileSync(join(p.logs, "rclone.log"), "utf8").slice(-2000)}`);
        if (msBetween(started, now()) > 60_000) throw new Error("rclone's mount did not come up in 60 s");
        await sleep(5);
      }
      const mounted = now();
      // Modal's practice: the pages file read whole into the cache as early as it can be.
      preload = background("dd", [`if=${join(mount, "pages.img")}`, "of=/dev/null", "bs=16M"]);
      const pids = () => [rclone?.child.pid, preload?.child.pid].filter((pid): pid is number => pid !== undefined);
      return { imagePath: mount, direct: false, helpers: pids, details: { source: "bucket, through rclone's mount", mount_ms: msBetween(started, mounted) } };
    });
  } finally {
    preload?.child.kill("SIGKILL");
    await preload?.done;
    await run("fusermount3", ["-u", "-z", mount], { allowFail: true });
    rclone?.child.kill("SIGTERM");
    await rclone?.done;
    rmSync(cache, { recursive: true, force: true });
  }
}

/** Clears a run's files and its images, the store's space freed with them, before the next run. */
async function cleanRun(p: Paths): Promise<void> {
  rmSync(p.dir, { recursive: true, force: true });
  await s3(["delete", p.prefix]);
  const vacuumed = await fetch("http://127.0.0.1:9333/vol/vacuum?garbageThreshold=0.01");
  // 409: the store's own vacuum is running, which frees the same space.
  if (!vacuumed.ok && vacuumed.status !== 409) throw new Error(`the store's vacuum answered ${vacuumed.status}: ${await vacuumed.text()}`);
}

/**
 * The job's check of the ticker: the sandbox paused with runsc's own pause for 1000 ms; the
 * ticker must see a gap of as long as it was held, at most as long as the calls took with it, +/- 20 ms.
 */
async function checkPause(setup: Setup, logDir: string, id: string, sessionId: string, fixture: string): Promise<void> {
  await driver("mark", ["--session", sessionId, "--fixture", fixture]);
  const a = now();
  await runsc(setup, logDir, ["pause", id]);
  const b = now();
  await sleep(1000);
  const c = now();
  await runsc(setup, logDir, ["resume", id]);
  const d = now();
  const gaps = await driver<Gaps>("gaps", ["--session", sessionId, "--fixture", fixture]);
  const check = { max_gap_ms: gaps.max_gap_ms, pause_call_ms: msBetween(a, b), held_ms: msBetween(b, c), resume_call_ms: msBetween(c, d) };
  console.log(`pause check: ${JSON.stringify(check)}`);
  if (gaps.max_gap_ms < check.held_ms - 20 || gaps.max_gap_ms > check.pause_call_ms + check.held_ms + check.resume_call_ms + 20) throw new PauseCheckFailed(`the ticker saw ${gaps.max_gap_ms} ms of a 1000 ms pause: ${JSON.stringify(check)}`);
}

class PauseCheckFailed extends Error {
  override readonly name = "PauseCheckFailed";
}

// ---------------------------------------------------------------- the job

async function main([profile]: readonly string[]): Promise<void> {
  if (!profile || !BENCH_DIR) throw new Error("usage: BENCH_DIR=<dir> node harness.ts <profile>");
  const runs = Number(process.env["BENCH_RUNS"] || 5);
  const cases = casesOf(process.env);
  const host = JSON.parse(readFileSync(join(BENCH_DIR, "host.json"), "utf8")) as Row;
  const job: Job = {
    common: { host, store: JSON.parse(readFileSync(join(BENCH_DIR, "store.json"), "utf8")) as Row, profile, emulated: profile !== "local" },
    runnerSettings: hostSettings(),
    copyMibS: Number(host["copy_mib_s"]),
    results: join(BENCH_DIR, "results.jsonl"),
    // rclone's remote `bench`: the job's store, as the environment names it for common/store/s3.ts.
    rclone: {
      ...process.env,
      RCLONE_CONFIG_BENCH_TYPE: "s3",
      RCLONE_CONFIG_BENCH_PROVIDER: "SeaweedFS",
      RCLONE_CONFIG_BENCH_ENDPOINT: process.env["S3_ENDPOINT"] ?? "",
      RCLONE_CONFIG_BENCH_ACCESS_KEY_ID: process.env["AWS_ACCESS_KEY_ID"] ?? "",
      RCLONE_CONFIG_BENCH_SECRET_ACCESS_KEY: process.env["AWS_SECRET_ACCESS_KEY"] ?? "",
      RCLONE_CONFIG_BENCH_REGION: process.env["S3_REGION"] ?? "us-east-1",
    },
  };
  mkdirSync(WORK, { recursive: true });
  await netDown();
  await prepareRootfs();
  // The job's variant: `all` and `tuned` are the tuned setup; `defaults`, runsc and the runner as they come; `base`,
  // upstream's release the fork is built on; `fork`, the fork alone.
  const asShipped = { defaults: DEFAULTS, base: BASE, fork: FORK }[process.env["BENCH_VARIANT"] ?? ""] ?? TUNED;
  // BENCH_BACKGROUND=off: every restore loads its memory whole before the sandbox runs, to tell what loading behind it does.
  const loading = process.env["BENCH_BACKGROUND"] === "off" ? { ...asShipped, background: false } : asShipped;
  // BENCH_FLAGS: runsc flags given after the setup's own, commas between them, of which the last to set one holds.
  const setup = { ...loading, flags: [...loading.flags, ...(process.env["BENCH_FLAGS"] ?? "").split(",").filter(Boolean)] };
  let checked = false;
  for (const { run: runNo, asked } of roundsOf(process.env, runs, cases)) {
    console.log(`run ${runNo}: ${asked.fixture} ${asked.size_mib}, ${setup.name}`);
    if (hasControl(process.env, runNo)) await unsaved(job, setup, asked, runNo);
    await oneRun(job, setup, asked, runNo, !checked);
    checked = true;
  }
}

main(process.argv.slice(2)).catch((error: unknown) => {
  console.error(error instanceof Error ? (error.stack ?? error.message) : String(error));
  process.exit(1);
});
