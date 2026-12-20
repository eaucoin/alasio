/**
 * The gVisor releases on the node, and runsc run as their shims run it. Each release is a
 * directory of its own under the releases' root (`<root>/<release>/runsc`), which
 * containerd runs as the runtime `runsc-<label>`, its label the release with "." as "-";
 * that runtime's options file (`<containerd>/runsc-<label>.toml`) gives runsc, in its
 * `[runsc_config]` table, the flags its shim passes it. The agent runs a release's runsc
 * exactly so, beside the shim: with the shim's root (`--root`) and those flags, so it
 * finds the sandboxes the shim made and tears them down as the shim would.
 *
 * It also finds, among the node's processes, those runsc runs for a container (makeRunsc
 * says how), and kills them, as the agent does of a restore whose shim left them running.
 */
import { execFile } from "node:child_process";
import { readdir, readFile, readlink, stat } from "node:fs/promises";
import { basename, join, relative, sep } from "node:path";

import { Effect, Schema } from "effect";

import { gvisorHandler, SAVE_HOOK_SECONDS } from "./names.ts";

/** Where the node's releases, their runtimes' options and their sandboxes' state are. */
export interface RunscOptions {
  /** The directory of the node's releases, one directory each. */
  readonly releasesDir: string;
  /** containerd's configuration directory, holding each runtime's options file. */
  readonly containerdDir: string;
  /** The root the shims run runsc with, holding their sandboxes' state. */
  readonly root: string;
  /** The node's processes, as the agent sees them in its PID namespace: /proc unless told. */
  readonly procRoot?: string;
  /**
   * The release the node's runtime starts sandboxes with, whose runsc reads the state every shim keeps under the root: any
   * release's reads it, and the one the node's sandboxes run is in memory already, where another's is read from the disk.
   */
  readonly current: string;
  /** How long a kill may take, KILL_TIMEOUT_MS unless told. */
  readonly killTimeoutMs?: number;
  /** How long a fail-load may take, FAIL_LOAD_TIMEOUT_MS unless told. */
  readonly failLoadTimeoutMs?: number;
}

/**
 * How long `runsc kill` may take: it ends a sandbox well within a second, and one that cannot kill its processes itself, as
 * one whose restore is not done, by destroying it, which the fork's tests give 10 s
 * (TestMultiContainerCheckpointRestorePausedAbandonedKill). An abandon's kills run under its workspace's lock, which a kill
 * that hangs, as on a sandbox stuck in the host's kernel, would hold for ever; and two of them, of a sandbox's root container
 * and of one of another sandbox, end within the 30 s alasio gives an abandon.
 */
export const KILL_TIMEOUT_MS = 10_000;

/**
 * How long a fail-load may take: longer than the 10 s the Sentry waits for each of the loads it
 * ends to end (pgalloc's failAsyncPageLoadsWait), and than runsc's start, so that one that ends
 * slowly is told as it ends, not taken for one that does not.
 */
export const FAIL_LOAD_TIMEOUT_MS = 20_000;

/** What runsc was asked to do and could not, and what it said. */
export class RunscError extends Schema.TaggedError<RunscError>()("RunscError", {
  release: Schema.String,
  command: Schema.String,
  reason: Schema.String,
  /** The status runsc exited with, where it ran and exited. */
  exitCode: Schema.optional(Schema.Number),
}) {
  override get message(): string {
    return `runsc ${this.command} of ${this.release} failed: ${this.reason}`;
  }
}

/**
 * A container's sandbox is gone, as one that died is: runsc's state says the container stopped, or names no process of its
 * sandbox, or one the node runs no more.
 */
export class SandboxGone extends Schema.TaggedError<SandboxGone>()("SandboxGone", {
  containerId: Schema.String,
  reason: Schema.String,
}) {
  override get message(): string {
    return `the sandbox of ${this.containerId} is gone: ${this.reason}`;
  }
}

/** A release is not on this node. */
export class ReleaseNotInstalled extends Schema.TaggedError<ReleaseNotInstalled>()("ReleaseNotInstalled", {
  release: Schema.String,
}) {
  override get message(): string {
    return `gVisor ${this.release} is not installed on this node`;
  }
}

/** What `runsc image inspect --json` says of an image, as far as the agent reads it. */
const ImageInspection = Schema.Struct({
  digest: Schema.NonEmptyString,
  state: Schema.Struct({ metadata: Schema.Record(Schema.String, Schema.String) }),
  // Each MemoryFile's bytes of pages, by the layer that holds them, as a restore loads them.
  memory_files: Schema.optional(Schema.Array(Schema.Struct({ layer_bytes: Schema.Array(Schema.Number) }))),
});

/** What `runsc fail-load` says: how many loads it ended. */
const FailedLoads = Schema.Struct({ ended: Schema.Number.check(Schema.isInt(), Schema.isGreaterThanOrEqualTo(0)) });

/**
 * What `runsc state` says of a container, as far as the agent reads it: its status, its sandbox's process, -1 or none for a
 * container not running (runsc/container/container.go SandboxPid), its bundle, and its spec's annotations.
 */
const ContainerState = Schema.Struct({
  status: Schema.NonEmptyString,
  pid: Schema.optional(Schema.Number.check(Schema.isInt())),
  bundle: Schema.String,
  annotations: Schema.optional(Schema.Record(Schema.String, Schema.String)),
});

/** What `runsc list --format=json` says of the containers under the root, as far as the agent reads it: null for none, as runsc writes an empty list. */
const ContainerList = Schema.NullOr(Schema.Array(Schema.Struct({
  id: Schema.NonEmptyString,
  status: Schema.NonEmptyString,
  bundle: Schema.NonEmptyString,
  annotations: Schema.optional(Schema.Record(Schema.String, Schema.String)),
})));

/**
 * A container runsc keeps under the root: its id, containerd's, its status as runsc's state
 * says it (created, running, paused or stopped), its bundle, and its spec's annotations.
 */
export interface ListedContainer {
  readonly id: string;
  readonly status: string;
  readonly bundle: string;
  readonly annotations: Readonly<Record<string, string>>;
}

/**
 * A process runsc runs for a container: the container's id, the process's pid, and its
 * start time, in clock ticks after the node booted, as its stat says (its 22nd field),
 * which tells it from a process the node gives its pid later.
 */
export interface ContainerProcess {
  readonly containerId: string;
  readonly pid: number;
  readonly startTime: string;
}

/**
 * A container as the node runs it: the release whose runsc runs its sandbox, its spec's
 * annotations, whether its sandbox tracks the pages it writes (`--dirty-tracking`), as a
 * checkpoint that saves only what changed since its last needs it to, and its bundle, the
 * directory of its OCI spec on the node.
 */
export interface RunningContainer {
  readonly release: string;
  readonly annotations: Readonly<Record<string, string>>;
  readonly tracksWrites: boolean;
  readonly bundle: string;
}

/** An image, as runsc describes it: its identity, the version of the runsc that saved it, and the CPU features it was saved with. */
export interface InspectedImage {
  readonly digest: string;
  readonly version: string;
  readonly cpuFeatures: readonly string[];
  /** The bytes of pages a restore of it loads, of every MemoryFile and layer, where runsc says them; null where it does not. */
  readonly pageBytes: number | null;
}

/**
 * How a checkpoint is taken: of which container, into which directory, running what first,
 * saving what changed since which image, and whether the sandbox runs on.
 */
export interface CheckpointOptions {
  /** The container, by its runtime's id, whose sandbox is saved whole, and in which the hook runs. */
  readonly containerId: string;
  readonly imagePath: string;
  /** The program runsc runs in the container before it saves, which it splits at spaces. */
  readonly hook: readonly string[];
  /** How long the hook may take, as it saves the sandbox and as runsc keeps it to restore it with. */
  readonly hookTimeout: string;
  /**
   * The directory of the image the sandbox was last saved to or restored from, its pages
   * metadata in it, of which the new image is a delta: it holds only the pages written since,
   * and the others as that image's layers. A full image without.
   */
  readonly parentImagePath?: string;
  /**
   * Whether the sandbox runs on once saved, as it does while an exec runs: its memory is
   * then written while it runs, slowed as it writes faster than the disk takes them, before
   * a pause that writes what it changed meanwhile.
   */
  readonly live?: boolean;
  /**
   * How long the save waits at the most for the pages that the sandbox's restore has not loaded
   * yet, in seconds, those it saves and those its hook touches, where its release bounds that
   * wait (./names.ts savesWithLoadWait): past it, runsc fails the save, what it wrote incomplete,
   * as LOAD_WAIT_EXPIRED says, and the sandbox runs on as it was. Unbounded where not given.
   */
  readonly loadWaitSeconds?: number;
  /**
   * Where runsc writes the checkpoint's summary once its image is complete, of a release that
   * writes one (./names.ts savesSummary), outside the image's directory: what summaryOf reads.
   */
  readonly summaryFile?: string;
  /**
   * The socket bayma's server serves its hook on in the container, of a release that asks the
   * hook over it (./names.ts hooksOverSocket), which runsc asks in place of running `hook`: what
   * the save asks is kept with the sandbox for its restore. A save, and a resume after one taken
   * live, are given SAVE_HOOK_SECONDS, as the hook run in the container gives itself (its
   * start.sh), its restore `hookTimeout`.
   */
  readonly hookSocket?: string;
  /**
   * With `hookSocket`, of a release that syncs the sandbox itself after its hook's save
   * (./names.ts savesSync): runsc syncs the sandbox's filesystems once the hook has answered the
   * save, and tells the hook so, which then leaves its own sync; a sync that fails fails the save.
   */
  readonly syncsSandbox?: boolean;
}

/**
 * What runsc says of a checkpoint in its summary (runsc checkpoint --summary-file, schema 1), as
 * far as the agent reads it: its image, as `runsc image inspect` and `runsc image layers` describe
 * it. Keys the agent does not read are left be, as later releases may add keys.
 */
const CheckpointSummary = Schema.Struct({
  schema: Schema.Literal(1),
  image: Schema.Struct({
    digest: Schema.NonEmptyString,
    version: Schema.String,
    // Comma-separated, as `runsc image inspect --json`'s .state.metadata.cpu_features.
    cpu_features: Schema.String,
    layers: Schema.Array(Schema.NonEmptyString),
    memory_files: Schema.Array(Schema.Struct({ layer_bytes: Schema.Array(Schema.Number) })),
  }),
  // How long its sandbox was paused, of a release that says: under copy-on-write, a part of runsc's whole run alone.
  save: Schema.optionalKey(Schema.NullOr(Schema.Struct({ pause_ms: Schema.optionalKey(Schema.NullOr(Schema.Number)) }))),
});

/** The image a checkpoint wrote and the images it holds pages of besides its own, its layers, as its summary says them; and what it says of the save, as span attributes (summaryAttributes). */
export interface SummarizedImage {
  readonly image: InspectedImage;
  readonly layers: readonly string[];
  /** How long its sandbox was paused, in ms, where the summary says. */
  readonly pauseMs?: number;
  readonly said: Readonly<Record<string, number | string | boolean>>;
}

/** The parts of a checkpoint's summary that say how its save went, each said on its span. */
export const SUMMARY_PARTS = ["save", "cow", "precopy", "pages"] as const;

/**
 * What the checkpoint summary `summary` (as runsc writes it, parsed) says of its save, its copy-on-write, its pre-copy and its
 * pages, as span attributes, `alasio.snapshot.summary.<part>.<key>`, a nested map's keys one level down
 * (`...save.prepare_save_ms.tmpfs`, `...cow.release.aborted`): each number, boolean and string it says; none of what it
 * says null, nor of its lists. Of every key, as runsc's summary may say more than alasio knows of, every key of which it
 * keeps the meaning, so a pause's split is on the span whatever phases the release reports. Pure, for tests.
 */
export function summaryAttributes(summary: unknown): Readonly<Record<string, number | string | boolean>> {
  const said: Record<string, number | string | boolean> = {};
  const put = (name: string, value: unknown, depth: number) => {
    if (typeof value === "number" || typeof value === "boolean" || (typeof value === "string" && value !== "")) said[name] = value;
    else if (depth < 2 && value !== null && typeof value === "object" && !Array.isArray(value)) {
      for (const [key, each] of Object.entries(value)) put(`${name}.${key}`, each, depth + 1);
    }
  };
  const parts = summary !== null && typeof summary === "object" ? (summary as Record<string, unknown>) : {};
  for (const part of SUMMARY_PARTS) {
    const value = parts[part];
    if (value !== null && typeof value === "object" && !Array.isArray(value)) put(`alasio.snapshot.summary.${part}`, value, 0);
  }
  return said;
}

/**
 * The image the checkpoint under `release` whose summary runsc wrote at `path` (CheckpointOptions
 * summaryFile) wrote, and its layers, as `runsc image inspect` and `runsc image layers` would say
 * them; failing as runsc does where the summary is not there, or not one.
 */
export const summaryOf = (release: string, path: string): Effect.Effect<SummarizedImage, RunscError> =>
  Effect.tryPromise({
    try: async () => {
      const parsed: unknown = JSON.parse(await readFile(path, "utf8"));
      return { ...Schema.decodeUnknownSync(CheckpointSummary)(parsed), said: summaryAttributes(parsed) };
    },
    catch: (cause) => new RunscError({ release, command: "checkpoint --summary-file", reason: `its summary is not one: ${cause instanceof Error ? cause.message : String(cause)}` }),
  }).pipe(Effect.map(({ image: { digest, version, cpu_features, layers, memory_files }, save, said }) => ({
    image: {
      digest,
      version,
      cpuFeatures: cpu_features.split(",").filter(Boolean),
      pageBytes: memory_files.reduce((sum, { layer_bytes }) => sum + layer_bytes.reduce((each, bytes) => each + bytes, 0), 0),
    },
    layers,
    ...(typeof save?.pause_ms === "number" ? { pauseMs: save.pause_ms } : {}),
    said,
  })));

/**
 * How an image is compacted: which image, where runsc finds its layers, and into which
 * directory, which runsc makes, the new image is written.
 */
export interface CompactOptions {
  readonly imagePath: string;
  /** A directory of images, each in one named by its digest, among which runsc finds the image's layers. */
  readonly layerPath: string;
  /** The directory of the new image, which must not exist. */
  readonly output: string;
  /**
   * What pauses runsc as it compacts, and resumes it: given what to call as it should be
   * paused or resumed, it answers what to call once runsc has ended (./loading.ts pausing).
   */
  readonly pausing?: (pause: (paused: boolean) => void) => () => void;
}

/**
 * Why `runsc image verify --host` finds an image unrestorable, by the status it exits with
 * (runsc/cmd/image/image.go): malformed or corrupt (3), a layer of it missing (4), or not
 * restorable by this runsc on this host (5): another version's, saved with a CPU feature
 * this one lacks, or on a platform it has not.
 */
export const VERIFY_STATUSES = { invalid: 3, layerNotFound: 4, notRestorable: 5 } as const;

/**
 * What `runsc checkpoint` exits with, as the fork's runsc does (runsc/cmd/checkpoint.go), of a
 * copy-on-write release (one that does not leave the sandbox running) that was aborted
 * (abortRelease): its image written, the sandbox running on as after a live checkpoint; its image
 * failed, the sandbox running on all the same; or its image written, but the sandbox stopped, as
 * runsc could not return it to its CPU limit. Any other failure exits otherwise.
 */
export const ABORTED_RELEASE_STATUSES = { imageWritten: 3, imageFailed: 4, stopped: 5 } as const;

/**
 * What `runsc checkpoint --abort-release` exits with, as the fork's runsc does (runsc/cmd/checkpoint.go
 * ExitAbortReleaseCoWOff), where the sandbox takes no copy-on-write checkpoints, as one started before they were asked for:
 * none of its releases can be aborted. Any other failure is of a release not under way now.
 */
export const ABORT_RELEASE_COW_OFF = 6;

/** What `runsc image verify --host` found of an image: restorable, or why not, by its exit status, and what it said. */
export type Verified = { readonly restorable: true } | { readonly restorable: false; readonly status: number; readonly said: string };

/** The node's releases and their runsc; see makeRunsc. */
export interface Runsc {
  /** The releases installed on this node, in order. */
  readonly releases: Effect.Effect<readonly string[]>;
  /** The release the node's runtime starts sandboxes with (RunscOptions.current). */
  readonly current: string;
  /**
   * Saves the sandbox of a container whole into `imagePath`, uncompressed, as a restore
   * reading it directly needs, which ends the sandbox unless it is saved live.
   */
  readonly checkpoint: (release: string, options: CheckpointOptions) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;
  /**
   * Aborts the release under way of a container, by its runtime's id, under `release`, a copy-on-write checkpoint that
   * does not leave its sandbox running (`runsc checkpoint --abort-release`): its sandbox resumes once its save point is
   * taken, and runs on, and that checkpoint exits as ABORTED_RELEASE_STATUSES says. Asked of the sandbox whatever its
   * release's options say now, as nothing but the sandbox knows whether it was started taking copy-on-write checkpoints:
   * true once asked; it fails where runsc refuses, as where no release of the container is under way, or the sandbox takes
   * none (ABORT_RELEASE_COW_OFF), which its caller takes as a wait for the release, as a bind waited before.
   */
  readonly abortRelease: (release: string, containerId: string) => Effect.Effect<boolean, RunscError | ReleaseNotInstalled>;
  /** Whether `release`'s runsc options take copy-on-write checkpoints (--cow=on), as its shim's flags say. */
  readonly copiesOnWrite: (release: string) => Effect.Effect<boolean, RunscError | ReleaseNotInstalled>;
  /** Runs `argv` in a container, by its runtime's id, under `release`, as a process of its own, for `timeoutMs` at most, failing where it fails. */
  readonly exec: (release: string, containerId: string, argv: readonly string[], timeoutMs: number) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;
  /**
   * Resumes a container, by its runtime's id, of a sandbox restored paused; one that runs already is left so. Given
   * `stopReason`, of a release that asks bayma's hook over its socket (./names.ts hooksOverSocket), the restore runsc
   * asks of the hook as the sandbox first resumes tells it why the sandbox stopped. Not done within `timeoutMs`, it fails,
   * its runsc killed.
   */
  readonly resume: (release: string, containerId: string, timeoutMs: number, stopReason?: string) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;
  /**
   * Kills a container, by its runtime's id, as its shim would, `runsc kill <id> KILL`: one runsc holds paused, as each of a
   * sandbox restored whole is until its resume, as the fork's runsc kills one (runsc/container/container.go killPaused),
   * every process of its sandbox with it where it is the sandbox's root container, or of a sandbox restored paused and never
   * resumed since, each container of the sandbox ending, as runsc's state then says. One whose sandbox died, which runsc
   * holds stopped, is killed with nothing left to kill, as the fork's runsc lets it be from 20261102.0-eaucoin.7 on. A kill
   * not done within KILL_TIMEOUT_MS (RunscOptions.killTimeoutMs) fails, its runsc killed.
   */
  readonly kill: (release: string, containerId: string) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;
  readonly inspect: (release: string, imagePath: string) => Effect.Effect<InspectedImage, RunscError | ReleaseNotInstalled>;
  /** The digests of the images an image holds pages of besides its own, its layers, which a restore of it reads too. */
  readonly layers: (release: string, imagePath: string) => Effect.Effect<readonly string[], RunscError | ReleaseNotInstalled>;
  /**
   * Writes an image of the memory the image `imagePath` holds, its layers' pages copied into
   * its own, but none written over since, and the working set the image recorded first, as
   * a restore loads it: an image of no layers. It runs at the node's lowest CPU and disk
   * priorities, as nothing waits on it, stopped (SIGSTOP) while `pausing` says so.
   */
  readonly compact: (release: string, options: CompactOptions) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;
  /** Waits until the restore of a container, by its runtime's id, has read every page of its image, as `runsc wait --restore` does. */
  readonly restored: (release: string, containerId: string) => Effect.Effect<void, RunscError | ReleaseNotInstalled>;
  /**
   * Ends the loading in the background of the pages of the restore of a container's sandbox, by
   * the container's runtime's id, as a failed read of them ends it, `runsc fail-load`, for
   * `reason`, which the sandbox logs, whatever the store answers: the pages not loaded yet are
   * never loaded, and a save of the sandbox that waits for them fails at once ("previous async
   * page loading failed"). How many loads it ended: none where the sandbox loads none. One not
   * done within FAIL_LOAD_TIMEOUT_MS (RunscOptions.failLoadTimeoutMs) fails, its runsc killed.
   */
  readonly failLoad: (release: string, containerId: string, reason: string) => Effect.Effect<number, RunscError | ReleaseNotInstalled>;
  /**
   * Whether this node's `release` restores the image at `imagePath`, its layers where a
   * restore finds them, as `runsc image verify --host` says: whole (the checksums and
   * consistency of its pages metadata, and the identity and size of each of its layers, read
   * from its `layers/`, none of its pages), and of this runsc, this node's CPU and platform
   * (VERIFY_STATUSES); fails where runsc could not tell.
   */
  readonly verify: (release: string, imagePath: string) => Effect.Effect<Verified, RunscError | ReleaseNotInstalled>;
  /** The CPU features of this node, by the names `release` gives them. */
  readonly cpuFeatures: (release: string) => Effect.Effect<readonly string[], RunscError | ReleaseNotInstalled>;
  /**
   * The container, by its runtime's id, as the node runs it: which release runs its
   * sandbox, from the program its sandbox's process runs (whatever a pod's RuntimeClass
   * names now, it ran what it named as it started), its annotations, and whether its
   * sandbox tracks its writes, as the flags its process was started with say (its
   * runtime's options file when it started, which may have changed since). One whose sandbox is gone fails SandboxGone:
   * runsc's state says it stopped, as runsc says one whose sandbox died (of one it held paused too, from
   * 20261102.0-eaucoin.7 on), or names no process of its sandbox, or one the node's /proc holds no more. One runsc is
   * still creating fails RunscError: its sandbox is not gone, but not yet one to read.
   */
  readonly container: (containerId: string) => Effect.Effect<RunningContainer, RunscError | SandboxGone>;
  /** The containers runsc keeps under the root, whichever release runs each, as `runsc list` says. */
  readonly containers: Effect.Effect<readonly ListedContainer[], RunscError>;
  /** The processes runsc runs for each of `containers` on the node, as makeRunsc finds them. */
  readonly processes: (containers: readonly ListedContainer[]) => Effect.Effect<readonly ContainerProcess[], RunscError>;
  /** Kills `process` (SIGKILL) if its pid is still its own, of the start time it was found with: whether it did. */
  readonly killProcess: (process: ContainerProcess) => Effect.Effect<boolean, RunscError>;
}

/** An entry of a TOML table whose value is a basic string, its key bare or quoted. */
const TOML_ENTRY = /^\s*(?:([A-Za-z0-9_-]+)|"((?:[^"\\]|\\.)*)")\s*=\s*"((?:[^"\\]|\\.)*)"\s*(?:#.*)?$/u;
/** A TOML table's header. */
const TOML_TABLE = /^\s*\[([^\]]*)\]\s*(?:#.*)?$/u;

/** A TOML basic string's text, its escapes undone. */
function unescapeToml(text: string): string {
  return text.replace(/\\(u[0-9A-Fa-f]{4}|U[0-9A-Fa-f]{8}|.)/gu, (_escape, code: string) => {
    if (code.length > 1) return String.fromCodePoint(Number.parseInt(code.slice(1), 16));
    return ({ b: "\b", t: "\t", n: "\n", f: "\f", r: "\r", '"': '"', "\\": "\\" } as Readonly<Record<string, string>>)[code] ?? code;
  });
}

/**
 * The `[runsc_config]` table of a runtime's options file, as the flags its shim passes
 * runsc, in the order they are written: `--key=value`. Its entries are strings, as the
 * shim reads them; anything else in the table is refused.
 */
export function runscFlags(toml: string): string[] {
  const flags: string[] = [];
  let inTable = false;
  for (const line of toml.split("\n")) {
    const table = TOML_TABLE.exec(line);
    if (table) {
      inTable = table[1]?.trim() === "runsc_config";
      continue;
    }
    if (!inTable || /^\s*(#.*)?$/u.test(line)) continue;
    const entry = TOML_ENTRY.exec(line);
    if (!entry) throw new Error(`[runsc_config] holds what is not a string flag: ${line.trim()}`);
    flags.push(`--${entry[1] ?? unescapeToml(entry[2] ?? "")}=${unescapeToml(entry[3] ?? "")}`);
  }
  return flags;
}

/** What a run of runsc printed. */
interface Ran {
  readonly stdout: string;
}

/** The most a run of runsc may print. */
const MAX_OUTPUT_BYTES = 16 * 1024 * 1024;

/** What runs a command at the node's lowest CPU priority, then at its lowest disk priority of those served in turn. */
const LOWEST_PRIORITY = ["nice", "-n", "19", "ionice", "-c", "2", "-n", "7"] as const;

/**
 * A process's start time, from its stat: its 22nd field, counted after its name, which is
 * the second, in parentheses, and may hold anything, so the fields after it begin past the
 * stat's last ")". Null for a stat that has none.
 */
function startTimeOf(stat: string): string | null {
  // The state, the third field, is the first past the name.
  const startTime = stat.slice(stat.lastIndexOf(")") + 1).trim().split(" ")[22 - 3];
  return startTime !== undefined && /^[0-9]+$/u.test(startTime) ? startTime : null;
}

/**
 * Whether `args`, a process's arguments, are those of a process runsc runs for `container`
 * under `root`: they give runsc the root (`--root=<root>`), give `--bundle` the
 * container's bundle (`--bundle=<bundle>`, as the sandbox's do, or `--bundle <bundle>`, as
 * a gofer's), and name its id, as an argument of its own, as the sandbox's last does, or
 * as its bundle's name, which containerd names for the container, as a gofer's do.
 */
function runsFor(args: readonly string[], root: string, { id, bundle }: ListedContainer): boolean {
  const bundled = args.some((arg, index) => arg === `--bundle=${bundle}` || (arg === "--bundle" && args[index + 1] === bundle));
  return args.includes(`--root=${root}`) && bundled && (args.includes(id) || basename(bundle) === id);
}

/**
 * The node's releases and their runsc, at `options`' paths.
 *
 * The processes runsc runs for a container are those of the node's, as the agent sees
 * them in `procRoot`, whose arguments are its (runsFor): its sandbox, its gofer, and any
 * command of runsc's run on it, as a restore. Each is known by its pid and its start time,
 * read before its arguments, so that a process given the pid after them has a start time
 * other than the one it was found with; a kill reads it again just before, so it kills no
 * process but the one found.
 */
export function makeRunsc({ releasesDir, containerdDir, root, procRoot = "/proc", current, killTimeoutMs = KILL_TIMEOUT_MS, failLoadTimeoutMs = FAIL_LOAD_TIMEOUT_MS }: RunscOptions): Runsc {
  const releases = Effect.promise(async () => {
    const entries = await readdir(releasesDir, { withFileTypes: true }).catch(() => []);
    const found = await Promise.all(
      entries.filter((entry) => entry.isDirectory()).map(async ({ name }) =>
        (await readdir(join(releasesDir, name)).catch(() => [] as string[])).includes("runsc") ? [name] : []
      ),
    );
    return found.flat().sort();
  });

  const installed = (release: string): Effect.Effect<void, ReleaseNotInstalled> =>
    releases.pipe(Effect.filterOrFail((names) => names.includes(release), () => new ReleaseNotInstalled({ release })), Effect.asVoid);

  /** The flags of `release`'s shim, from its runtime's options file, failing where it is not readable. */
  const shimFlags = async (release: string): Promise<readonly string[]> => {
    const options = join(containerdDir, `${gvisorHandler(release)}.toml`);
    return runscFlags(await readFile(options, "utf8").catch((cause: unknown) => {
      throw new Error(`its runtime's options file ${options} is not readable: ${cause instanceof Error ? cause.message : String(cause)}`);
    }));
  };
  /** Whether `release`'s runsc options take copy-on-write checkpoints, as its shim's flags say (--cow=on). */
  const copiesOnWrite = (release: string): Effect.Effect<boolean, RunscError | ReleaseNotInstalled> =>
    installed(release).pipe(
      Effect.andThen(Effect.tryPromise({
        try: () => shimFlags(release),
        catch: (cause) => new RunscError({ release, command: "checkpoint", reason: `its options could not be read: ${cause instanceof Error ? cause.message : String(cause)}` }),
      })),
      Effect.map((flags) => flags.includes("--cow=on")),
    );

  /**
   * Runs `release`'s runsc's `command` with its shim's flags and `args`, at the lowest priority if `lowest`, stopped and
   * continued as `pausing` says if given; continued as it is killed, so that the signal ends it.
   */
  const run = (release: string, command: readonly string[], args: readonly string[], lowest = false, pausing?: CompactOptions["pausing"]): Effect.Effect<Ran, RunscError | ReleaseNotInstalled> =>
    installed(release).pipe(
      Effect.andThen(Effect.tryPromise({
        try: async (signal) => {
          const flags = await shimFlags(release);
          const argv = [join(releasesDir, release, "runsc"), `--root=${root}`, ...flags, ...command, ...args];
          const [file = "", ...rest] = lowest ? [...LOWEST_PRIORITY, ...argv] : argv;
          return new Promise<Ran>((resolve, reject) => {
            let unpaused: (() => void) | undefined;
            const child = execFile(file, rest, { signal, maxBuffer: MAX_OUTPUT_BYTES }, (error, stdout, stderr) => {
              unpaused?.();
              if (error) reject(Object.assign(new Error(stderr.trim() || stdout.trim() || error.message), { exitCode: typeof error.code === "number" ? error.code : undefined }));
              else resolve({ stdout });
            });
            unpaused = pausing?.((paused) => child.kill(paused ? "SIGSTOP" : "SIGCONT"));
            if (unpaused !== undefined) signal.addEventListener("abort", () => child.kill("SIGCONT"), { once: true });
          });
        },
        catch: (cause) => {
          const exitCode = (cause as { readonly exitCode?: number }).exitCode;
          return new RunscError({ release, command: command.join(" "), reason: cause instanceof Error ? cause.message : String(cause), ...(exitCode === undefined ? {} : { exitCode }) });
        },
      })),
    );

  /** Runs the current release's runsc's `command` with `args`, of the state every shim keeps under the one root. */
  const runCurrent = (command: readonly string[], args: readonly string[]): Effect.Effect<Ran, RunscError> =>
    run(current, command, args).pipe(
      Effect.mapError((error) => (error._tag === "RunscError" ? error : new RunscError({ release: current, command: [...command, ...args].join(" "), reason: error.message }))),
    );

  /** The start time of the node's process `pid`, as its stat says now, or null for one that is gone. */
  const startTimeAt = (pid: string): Promise<string | null> =>
    readFile(join(procRoot, pid, "stat"), "utf8").then(startTimeOf, () => null);

  // A node's CPU does not change while it runs.
  const features = new Map<string, readonly string[]>();

  return {
    releases,
    current,

    checkpoint: (release, { containerId, imagePath, hook, hookTimeout, parentImagePath, live = false, loadWaitSeconds, summaryFile, hookSocket, syncsSandbox = false }) =>
      run(release, ["checkpoint"], [
        `--image-path=${imagePath}`,
        "--compression=none",
        ...(parentImagePath === undefined ? [] : [`--parent-image-path=${parentImagePath}`]),
        ...(loadWaitSeconds === undefined ? [] : [`--load-wait=${loadWaitSeconds}s`]),
        ...(summaryFile === undefined ? [] : [`--summary-file=${summaryFile}`]),
        // Its pages written as the sandbox runs, past the page cache, which the pause then waits on.
        ...(live ? ["--leave-running", "--precopy=auto", "--precopy-throttle=on", "--direct"] : []),
        // The hook told a live save from one that ends the sandbox, as gVisor tells a socket alone,
        // and bayma collects its garbage only as its sandbox ends.
        ...(hookSocket === undefined
          ? [`--save-restore-exec-argv=${[...hook, ...(live ? ["--leave-running"] : [])].join(" ")}`]
          : [`--save-restore-exec-socket=${hookSocket}`, `--save-restore-exec-save-timeout=${SAVE_HOOK_SECONDS}s`, ...(syncsSandbox ? ["--save-restore-exec-sync"] : [])]),
        `--save-restore-exec-timeout=${hookTimeout}`,
        containerId,
      ]).pipe(Effect.asVoid),

    resume: (release, containerId, timeoutMs, stopReason) =>
      run(release, ["resume"], [...(stopReason === undefined ? [] : [`--save-restore-reason=${stopReason}`]), containerId]).pipe(
        Effect.timeoutOrElse({ duration: timeoutMs, orElse: () => Effect.fail(new RunscError({ release, command: `resume ${containerId}`, reason: `it did not end within ${timeoutMs / 1000} s` })) }),
        Effect.asVoid,
      ),

    kill: (release, containerId) =>
      run(release, ["kill"], [containerId, "KILL"]).pipe(
        Effect.timeoutOrElse({ duration: killTimeoutMs, orElse: () => Effect.fail(new RunscError({ release, command: `kill ${containerId} KILL`, reason: `it did not end within ${killTimeoutMs / 1000} s` })) }),
        Effect.asVoid,
      ),

    // Asked of the sandbox itself, whatever the release's options say now, as only it knows whether it was started taking
    // copy-on-write checkpoints: one that was not refuses, as runsc does where no release of it is under way.
    abortRelease: (release, containerId) => run(release, ["checkpoint"], ["--abort-release", containerId]).pipe(Effect.as(true)),
    copiesOnWrite: (release) => copiesOnWrite(release),

    exec: (release, containerId, argv, timeoutMs) =>
      run(release, ["exec"], [containerId, ...argv]).pipe(
        Effect.timeoutOrElse({ duration: timeoutMs, orElse: () => Effect.fail(new RunscError({ release, command: `exec ${argv.join(" ")}`, reason: `it did not end within ${timeoutMs / 1000} s` })) }),
        Effect.asVoid,
      ),

    inspect: (release, imagePath) =>
      run(release, ["image", "inspect"], ["--json", imagePath]).pipe(
        Effect.flatMap(({ stdout }) =>
          Effect.try({
            try: () => Schema.decodeUnknownSync(ImageInspection)(JSON.parse(stdout)),
            catch: (cause) => new RunscError({ release, command: "image inspect", reason: `its description is not one: ${cause instanceof Error ? cause.message : String(cause)}` }),
          })
        ),
        Effect.map(({ digest, state: { metadata }, memory_files }) => ({
          digest,
          // The metadata keys runsc saves an image with (runsc/boot/restore.go).
          version: metadata["runsc_version"] ?? "",
          cpuFeatures: (metadata["cpu_features"] ?? "").split(",").filter(Boolean),
          pageBytes: memory_files === undefined ? null : memory_files.reduce((sum, { layer_bytes }) => sum + layer_bytes.reduce((each, bytes) => each + bytes, 0), 0),
        })),
      ),

    layers: (release, imagePath) => run(release, ["image", "layers"], [imagePath]).pipe(Effect.map(({ stdout }) => stdout.split("\n").filter(Boolean))),

    verify: (release, imagePath) =>
      run(release, ["image", "verify"], ["--host", imagePath]).pipe(
        Effect.as({ restorable: true } as Verified),
        Effect.catchIf(
          (error): error is RunscError => error._tag === "RunscError" && Object.values(VERIFY_STATUSES).includes(error.exitCode as never),
          (error) => Effect.succeed({ restorable: false, status: error.exitCode ?? 0, said: error.reason } as Verified),
        ),
      ),

    compact: (release, { imagePath, layerPath, output, pausing }) =>
      run(release, ["image", "compact"], [`--output=${output}`, `--layer-path=${layerPath}`, "--working-set-first", imagePath], true, pausing).pipe(Effect.asVoid),

    restored: (release, containerId) => run(release, ["wait"], ["--restore", containerId]).pipe(Effect.asVoid),

    failLoad: (release, containerId, reason) =>
      run(release, ["fail-load"], [`--reason=${reason}`, containerId]).pipe(
        Effect.timeoutOrElse({ duration: failLoadTimeoutMs, orElse: () => Effect.fail(new RunscError({ release, command: `fail-load ${containerId}`, reason: `it did not end within ${failLoadTimeoutMs / 1000} s` })) }),
        Effect.flatMap(({ stdout }) =>
          Effect.try({
            try: () => Schema.decodeUnknownSync(FailedLoads)(JSON.parse(stdout)).ended,
            catch: (cause) => new RunscError({ release, command: `fail-load ${containerId}`, reason: `it said no number of loads ended: ${String(cause)}` }),
          })
        ),
      ),

    container: (containerId) =>
      Effect.gen(function*() {
        const failed = (reason: string) => new RunscError({ release: "the node's", command: `state ${containerId}`, reason });
        const { stdout } = yield* runCurrent(["state"], [containerId]);
        const state = yield* Effect.try({ try: () => Schema.decodeUnknownSync(ContainerState)(JSON.parse(stdout)), catch: (cause) => failed(`its state is not one: ${String(cause)}`) });
        if (state.status === "stopped") return yield* new SandboxGone({ containerId, reason: "runsc's state says it stopped" });
        // Of one it is still creating, runsc names no process (container.go SandboxPid), as of one whose sandbox is gone.
        if (state.status === "creating") return yield* failed("runsc's state says it is still being created");
        const { pid } = state;
        if (pid === undefined || pid <= 0) return yield* new SandboxGone({ containerId, reason: "runsc's state names no process of its sandbox" });
        const proc = join(procRoot, String(pid));
        // A file of its process: gone where the node's /proc holds the process no more, as of one that ended; not readable otherwise.
        const read = <A>(file: (proc: string) => Promise<A>): Effect.Effect<A, RunscError | SandboxGone> =>
          Effect.tryPromise({ try: () => file(proc), catch: (cause) => cause }).pipe(
            Effect.catch((cause) =>
              Effect.flatMap(
                Effect.promise(() => stat(proc).then(() => false, (error: NodeJS.ErrnoException) => error.code === "ENOENT")),
                (gone) => Effect.fail(gone ? new SandboxGone({ containerId, reason: `its sandbox's process ${pid} is gone` }) : failed(`its sandbox's process ${pid} is not readable: ${String(cause)}`)),
              )
            ),
          );
        const program = yield* read((at) => readlink(join(at, "exe")));
        const [release = "", ...under] = relative(releasesDir, program).split(sep);
        if (under.length === 0 || release === ".." || !(yield* releases).includes(release)) return yield* failed(`its sandbox runs ${program}, of no release installed here`);
        const argv = yield* read((at) => readFile(join(at, "cmdline"), "utf8"));
        const tracking = argv.split("\0").findLast((arg) => arg.startsWith("--dirty-tracking="))?.slice("--dirty-tracking=".length);
        return { release, annotations: state.annotations ?? {}, tracksWrites: tracking !== undefined && tracking !== "off", bundle: state.bundle };
      }),

    containers: runCurrent(["list"], ["--format=json"]).pipe(
      Effect.flatMap(({ stdout }) =>
        Effect.try({
          try: () => Schema.decodeUnknownSync(ContainerList)(JSON.parse(stdout)) ?? [],
          catch: (cause) => new RunscError({ release: "the node's", command: "list --format=json", reason: `its list is not one: ${String(cause)}` }),
        })
      ),
      Effect.map((listed) => listed.map(({ id, status, bundle, annotations }) => ({ id, status, bundle, annotations: annotations ?? {} }))),
    ),

    processes: (containers) =>
      Effect.tryPromise({
        try: async () => {
          const found: ContainerProcess[] = [];
          for (const pid of (await readdir(procRoot)).filter((name) => /^[0-9]+$/u.test(name))) {
            const startTime = await startTimeAt(pid);
            // Gone meanwhile, or no process's.
            if (startTime === null) continue;
            const args = (await readFile(join(procRoot, pid, "cmdline"), "utf8").catch(() => "")).split("\0");
            const container = containers.find((each) => runsFor(args, root, each));
            if (container !== undefined) found.push({ containerId: container.id, pid: Number(pid), startTime });
          }
          return found;
        },
        catch: (cause) => new RunscError({ release: "the node's", command: "list", reason: `the node's processes in ${procRoot} are not readable: ${String(cause)}` }),
      }),

    killProcess: ({ pid, startTime }) =>
      Effect.tryPromise({
        try: async () => {
          if ((await startTimeAt(String(pid))) !== startTime) return false;
          try {
            process.kill(pid, "SIGKILL");
            return true;
          } catch (error) {
            // Ended since its start time was read.
            if ((error as NodeJS.ErrnoException).code === "ESRCH") return false;
            throw error;
          }
        },
        catch: (cause) => new RunscError({ release: "the node's", command: `kill ${pid}`, reason: cause instanceof Error ? cause.message : String(cause) }),
      }),

    cpuFeatures: (release) => {
      const known = features.get(release);
      if (known) return Effect.succeed(known);
      return run(release, ["cpu-features"], []).pipe(
        Effect.map(({ stdout }) => stdout.trim().split(",").filter(Boolean)),
        Effect.tap((names) => Effect.sync(() => features.set(release, names))),
      );
    },
  };
}
