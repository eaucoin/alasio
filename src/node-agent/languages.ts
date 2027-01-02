/**
 * The languages of the sandboxes' image kept on a node's disk only while they are used: most of the
 * image is Lean's library, C#'s, Rust's, C's and Go's toolchains, which few sessions run, and the nodes
 * alasio makes pull it lazily (../../cli/src/cluster/stargz.ts), a file fetched from the registry as it
 * is first read, and kept. The snapshotter fetches nothing beside what is read, so which of its layers
 * a node has whole is this module's:
 *
 * - The layers of every session, the system's, bayma's own, Python's, Bun's and their tools', and those
 *   of the languages the installation keeps (`keep`), are read whole as the node first has them, by a
 *   process of their own (./layer-reader.ts), so no session of those waits on a registry, nor needs one.
 * - A language it does not keep has on the disk what its sessions read of it. Once no session has read
 *   anything of it for `unusedForMs`, its files are deleted; and where the disk is short (SHORT_SHARE),
 *   those longest unread first, each unread for SPARED_MS at least, until it is not. The next session
 *   to use it fetches again what it reads.
 *
 * A file deleted from the snapshotter's cache is one it has not fetched: it fetches it at its next
 * read, and one a sandbox holds open stays whole until it is closed, so a running session, a frozen
 * one and one restored alike read what they would have. The compressed chunks the snapshotter keeps
 * beside the files made of them, which nothing reads once those are, are deleted with every sweep.
 *
 * Each layer of the image is a mount, of what its directory in it names: one of
 * `opt/bayma/payload/<directory>` or of `var/cache/bayma/<directory>` alone is that language's
 * (LANGUAGES). Its cache is a directory the snapshotter names at random, which it has a file of open for
 * as long as one of the layer's is, to pass its reads through to: so it is found by opening a few of the
 * layer's files, and by no search of the cache, whose files another layer may have alike. When it was
 * last used is not in its files' times, which a read through FUSE's passthrough does not set: it is when
 * a file was last fetched of it, as the times of its directories say, or when the snapshotter's process
 * was last seen to have opened another of it. One it only holds open says nothing: gVisor holds what a
 * sandbox read once open for as long as it runs.
 *
 * And what a process of the snapshotter's before the one that runs left: one in whose place another was
 * started, as an upgrade's settings have it, serves the containers on its mounts until they end, then
 * nothing, and is ended; and the caches of one that is gone, which it alone deletes and the next knows
 * nothing of, are deleted, once for each process, when none but the last serves: those made before that
 * one's socket was.
 *
 * On a node without the snapshotter, which pulls the image whole, it does nothing.
 */
import { spawn } from "node:child_process";
import { mkdir, open, readdir, readFile, readlink, rename, rm, rmdir, stat, statfs, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";

import { Effect, Schedule, type Scope } from "effect";

import { meter } from "../telemetry/index.ts";
import { ownProgram } from "../shared/own-program.ts";
import { filesUnder } from "./layer-reader.ts";
import { type Language, LANGUAGES } from "./names.ts";

/** Where the snapshotter keeps its layers' mounts and its caches, on the node (cli/src/cluster/stargz.ts STARGZ_ROOT). */
const SNAPSHOTTER_ROOT = "/var/lib/containerd-stargz-grpc";
const SNAPSHOTS = `${SNAPSHOTTER_ROOT}/snapshotter/snapshots`;
const FILES = `${SNAPSHOTTER_ROOT}/stargz/fscache`;
const CHUNKS = `${SNAPSHOTTER_ROOT}/stargz/httpcache`;
/** The socket the snapshotter's process that serves its mounts makes as it starts, before it mounts any (cli/src/cluster/stargz.ts FUSE_MANAGER_SOCKET). */
const MANAGER_SOCKET = "/run/containerd-stargz-grpc/fuse-manager.sock";
/** The snapshotter's process that serves its mounts, by the name the kernel keeps of it, of 15 bytes. */
const MANAGER = "stargz-fuse-manager".slice(0, 15);

const LANGUAGE_NAMES = Object.keys(LANGUAGES) as readonly Language[];

/** What of a layer: every session's; a language's; or what no session reads, bayma's own copy of the tools it installed in another. */
export type LayerKind = "every" | "none" | Language;

/** How often a node's layers are looked at. */
export const LANGUAGES_SWEEP_MS = 60_000;
/** How long a language is left though the disk is short, from when it was last used. */
export const SPARED_MS = 60 * 60_000;
/** The share of its disk below which a node is short of it: twice what kubelet evicts pods at. */
export const SHORT_SHARE = 0.1;
/** How old a compressed chunk is as it is deleted: past it, what was being made of it is made. */
export const CHUNK_KEPT_MS = 10 * 60_000;
/** How many files of a layer its cache is found by, of what size at most; and how often a sweep looks for it until it does once an hour. */
const FOUND_BY = 4;
const FOUND_BY_BYTES = 1024 * 1024;
const SOUGHT_EACH_SWEEP = 5;

const PAYLOAD = "opt/bayma/payload";
const CACHE = "var/cache/bayma";

/** The names in the directory at `path`, none where it is not one. */
const names = (path: string): Promise<readonly string[]> => readdir(path).catch(() => []);

/** What of the layer mounted at `path`, as the module says. */
export async function layerKind(path: string): Promise<LayerKind> {
  const payload = await names(join(path, PAYLOAD));
  const cached = await names(join(path, CACHE));
  if (payload.length === 1 && payload[0] === "toolbelt" && cached.length === 0) return "none";
  const languageOf = (directory: string) => LANGUAGE_NAMES.find((language) => (LANGUAGES[language] as readonly string[]).includes(directory));
  // What bayma unpacks of its own into its cache (assets) may be touched beside a language's there: read as it is.
  const [language, ...others] = new Set([...payload, ...cached.filter((directory) => directory !== "assets")].map((directory) => languageOf(directory) ?? "every"));
  return language === undefined || others.length > 0 ? "every" : language;
}

/** The snapshotter's layers' mounts, as /proc's mountinfo `said` them: each its path on the node, and what tells it from another there before or after. Pure, for tests. */
export function layerMounts(said: string): readonly { readonly id: string; readonly path: string }[] {
  return said.split("\n").flatMap((line) => {
    const [mount = "", , device = "", , path = ""] = line.split(" ");
    return path.startsWith(`${SNAPSHOTS}/`) && path.endsWith("/fs") && line.includes(" - fuse") ? [{ id: `${mount} ${device} ${path}`, path }] : [];
  });
}

/** What is known of a layer mounted. */
interface Layer {
  readonly kind: LayerKind;
  /** Whether every file of it was read since it was mounted. */
  whole: boolean;
  /** Its directory of the snapshotter's cache, once found. */
  cache: string | null;
  /** How often it was looked for. */
  sought: number;
  /** When it was found, or its files were deleted, in ms: what changed in it by then was of that. */
  foundAt: number;
  /** When a file of it was last seen read, in ms; null where it was not yet. */
  usedAt: number | null;
}

/** What outlives the agent, of the mounts of the snapshotter's process `manager`: its layers, by their mounts' ids. */
interface Known {
  readonly manager: string;
  /** Whether what those before it left was deleted. */
  readonly cleared?: boolean;
  readonly layers: Record<string, Layer>;
}

/** The files of a cache's directory, each its path, size and when it was made; those still being written left out. */
async function* cachedFiles(directory: string): AsyncGenerator<{ readonly path: string; readonly size: number; readonly madeAt: number }> {
  for (const shard of await names(directory)) {
    if (shard === "wip") continue;
    for (const name of await names(join(directory, shard))) {
      const path = join(directory, shard, name);
      const found = await stat(path).catch(() => null);
      if (found?.isFile()) yield { path, size: found.size, madeAt: found.mtimeMs };
    }
  }
}

const evictions = meter.createCounter("alasio.node_agent.languages.evictions", {
  description: "The languages of the sandboxes' image whose files the node agent deleted from its node, by language and why: unused, for as long as the installation says; or short, the node short of disk",
  unit: "{language}",
});
const freed = meter.createCounter("alasio.node_agent.languages.freed", {
  description: "What the node agent deleted from its node of the languages of the sandboxes' image, by language",
  unit: "By",
});

/** What keepLanguages is given. */
export interface LanguagesOptions {
  /** The node's root, as the agent sees it. */
  readonly nodeRoot: string;
  /** Where what is known of its layers is kept while the node runs. */
  readonly file: string;
  /** The languages kept whole; "all", every one. */
  readonly keep: "all" | readonly string[];
  readonly unusedForMs: number;
}

/** What a test puts in place of the node's clock, disk, mounts and reader's process. */
export interface LanguagesTools {
  readonly now: () => number;
  /** The share of the node's disk that is free. */
  readonly free: () => Promise<number>;
  /** Opens the file at `path`, of a layer's mount. */
  readonly open: (path: string) => Promise<{ readonly readFile: () => Promise<Buffer>; readonly close: () => Promise<void> }>;
  /** Reads the files of the directory at `path` whole: why it could not, or null. */
  readonly read: (path: string) => Effect.Effect<string | null>;
  /** Ends the process `pid` of the node's at once. */
  readonly end: (pid: number) => void;
}

/** Runs the reader (./layer-reader.ts) on `path`, of a low priority, with threads enough for its reads. */
const readApart = (path: string): Effect.Effect<string | null> =>
  Effect.callback<string | null>((resume) => {
    const reader = spawn("nice", ["-n", "10", ...ownProgram("node-agent-layer-reader", path)], {
      stdio: ["ignore", "ignore", "pipe"],
      env: { PATH: process.env["PATH"] ?? "/usr/bin:/bin", UV_THREADPOOL_SIZE: "16" },
    });
    let said = "";
    reader.stderr.setEncoding("utf8").on("data", (chunk: string) => (said = (said + chunk).slice(-2000)));
    reader.once("error", (error) => resume(Effect.succeed(error.message)));
    reader.once("close", (code) => resume(Effect.succeed(code === 0 ? null : (said.trim() || `the reader exited ${code}`))));
    return Effect.sync(() => reader.kill("SIGKILL"));
  });

/** A node's layers, looked at; see the module. */
export interface Languages {
  /** Looks at each once: finds those mounted since, deletes what is no longer used. */
  readonly sweep: Effect.Effect<void>;
  /** Reads whole each layer that is to be and was not yet, one at a time. */
  readonly readKept: Effect.Effect<void>;
}

/** The languages of the node at `nodeRoot`, as the module says. */
export function makeLanguages({ nodeRoot, file, keep, unusedForMs }: LanguagesOptions, tools: Partial<LanguagesTools> = {}): Languages {
  const now = tools.now ?? Date.now;
  const free = tools.free ?? (async () => {
    const { bavail, blocks } = await statfs(join(nodeRoot, SNAPSHOTTER_ROOT));
    return bavail / blocks;
  });
  const openFile = tools.open ?? ((path: string) => open(path));
  const read = tools.read ?? readApart;
  // At once, as one asked to end removes the record of the one in its place. It may be gone by now.
  const end = tools.end ?? ((pid: number) => {
    try {
      process.kill(pid, "SIGKILL");
    } catch {}
  });
  const on = (path: string) => join(nodeRoot, path);
  const kept = (kind: LayerKind) => kind === "every" || (kind !== "none" && (keep === "all" || keep.includes(kind)));
  let known: Known | null = null;
  /** What the snapshotter held open at the last sweep, each file with its descriptor. */
  let held: ReadonlySet<string> | null = null;
  /** The layers a read of failed, each warned of once. */
  const unread = new Set<string>();

  const save = async () => {
    await mkdir(dirname(file), { recursive: true });
    await writeFile(`${file}.new`, JSON.stringify(known), { mode: 0o600 });
    await rename(`${file}.new`, file);
  };

  /** The snapshotter's processes that serve its mounts, the last started first, as one before it may serve on what was unmounted: each its pid, and when it started, which tell it from another. */
  const managers = async (): Promise<readonly { readonly pid: string; readonly id: string; readonly startedAt: number }[]> => {
    const found: { readonly pid: string; readonly id: string; readonly startedAt: number }[] = [];
    for (const pid of (await names(on("/proc"))).filter((name) => /^\d+$/u.test(name))) {
      const said = await readFile(join(on("/proc"), pid, "stat"), "utf8").catch(() => "");
      if (!said.includes(`(${MANAGER})`)) continue;
      // Its 22nd field, the 20th past its name.
      const startedAt = Number(said.slice(said.lastIndexOf(")") + 2).split(" ")[19] ?? 0);
      found.push({ pid, id: `${pid} ${startedAt}`, startedAt });
    }
    return found.sort((a, b) => b.startedAt - a.startedAt);
  };

  /** The files of its cache the snapshotter's process `pid` holds open, each by its descriptor. */
  const heldOpen = async (pid: string): Promise<ReadonlyMap<string, string>> => {
    const found = new Map<string, string>();
    const descriptors = join(on("/proc"), pid, "fd");
    for (const name of await names(descriptors)) {
      const path = await readlink(join(descriptors, name)).catch(() => "");
      if (path.startsWith(`${FILES}/`)) found.set(name, path);
    }
    return found;
  };
  const directoryOf = (path: string) => path.slice(FILES.length + 1).split("/", 1)[0] ?? "";

  /** The directory of the cache of the layer at `path`: the one of the files the snapshotter's process `pid` opens as the layer's are opened, and alike; null where it opens none, or of several. */
  const cacheOf = async (path: string, pid: string): Promise<string | null> => {
    const found = new Set<string>();
    let opened = 0;
    for await (const each of filesUnder(on(path))) {
      const { size } = await stat(each);
      if (size === 0 || size > FOUND_BY_BYTES) continue;
      const before = await heldOpen(pid);
      const file = await openFile(each);
      try {
        const bytes = await file.readFile();
        for (const [descriptor, held] of await heldOpen(pid)) {
          if (before.get(descriptor) === held) continue;
          if ((await readFile(on(held)).catch(() => null))?.equals(bytes)) found.add(directoryOf(held));
        }
      } finally {
        await file.close();
      }
      opened += 1;
      if (opened === FOUND_BY) break;
    }
    const [directory, ...others] = found;
    return directory === undefined || others.length > 0 ? null : directory;
  };

  /** When a file was last made in the cache's directory `directory`, in ms, as its directories' times say; 0 where none was. */
  const changedAt = async (directory: string): Promise<number> => {
    const shards = (await names(join(on(FILES), directory))).filter((shard) => shard !== "wip");
    const times = await Promise.all(shards.map((shard) => stat(join(on(FILES), directory, shard)).then(({ mtimeMs }) => mtimeMs, () => 0)));
    return Math.max(0, ...times);
  };

  /** What is known, its layers those mounted now, by the snapshotter's process that runs; null where none does. */
  const look = async (): Promise<{ readonly known: Known; readonly pid: string } | null> => {
    const [running] = await managers();
    if (running === undefined) return null;
    if (known === null) {
      known = await readFile(file, "utf8").then((said) => JSON.parse(said) as Known, () => null);
    }
    const mounts = layerMounts(await readFile(on("/proc/1/mountinfo"), "utf8"));
    const kinds = new Map<string, LayerKind>();
    for (const { id, path } of mounts) if (known?.manager !== running.id || known.layers[id] === undefined) kinds.set(id, await layerKind(on(path)));
    // Those known by now, as the other of the module's loops may have looked meanwhile.
    const before: Record<string, Layer> = known?.manager === running.id ? known.layers : {};
    const looked: Known = {
      manager: running.id,
      ...(known?.manager === running.id && known.cleared === true ? { cleared: true } : {}),
      layers: Object.fromEntries(mounts.map(({ id }) => [id, before[id] ?? { kind: kinds.get(id) ?? "every", whole: false, cache: null, sought: 0, foundAt: 0, usedAt: null }])),
    };
    known = looked;
    return { known: looked, pid: running.pid };
  };
  const pathOf = (id: string) => id.split(" ").slice(2).join(" ");

  /** Deletes the files of the cache's directory `directory`: their bytes. */
  const deleteFiles = async (directory: string): Promise<number> => {
    let bytes = 0;
    for await (const { path, size } of cachedFiles(join(on(FILES), directory))) {
      await rm(path, { force: true });
      bytes += size;
    }
    return bytes;
  };

  /** Ends the processes before the last that serve nothing more, and once none before it serves, deletes the files of the caches made before its socket: their bytes; null where one serves still, or no socket says when. */
  const clear = async (): Promise<number | null> => {
    const [, ...before] = await managers();
    for (const { pid } of before) {
      const descriptors = join(on("/proc"), pid, "fd");
      const opened = await Promise.all((await names(descriptors)).map((name) => readlink(join(descriptors, name)).catch(() => "")));
      if (opened.includes("/dev/fuse")) return null;
      end(Number(pid));
    }
    const since = await stat(on(MANAGER_SOCKET)).then(({ mtimeMs }) => mtimeMs, () => null);
    if (since === null) return null;
    let bytes = 0;
    for (const root of [FILES, CHUNKS]) {
      for (const name of await names(on(root))) {
        const directory = join(on(root), name);
        // 0 where the file system does not say when. The directory itself stays, empty, with the one files are written in: were it
        // the running process's, its birth told by a clock set back since, the process fetches again what it reads, and no more.
        const bornAt = await stat(directory).then(({ birthtimeMs }) => birthtimeMs, () => 0);
        if (bornAt === 0 || bornAt >= since) continue;
        for await (const { path, size } of cachedFiles(directory)) {
          await rm(path, { force: true });
          bytes += size;
        }
        for (const shard of await names(directory)) if (shard !== "wip") await rmdir(join(directory, shard)).catch(() => {});
        for (const written of await names(join(directory, "wip"))) {
          const path = join(directory, "wip", written);
          const found = await stat(path).catch(() => null);
          if (found === null || found.mtimeMs >= since) continue;
          await rm(path, { force: true });
          bytes += found.size;
        }
      }
    }
    return bytes;
  };

  const sweep = Effect.gen(function*() {
    const looked = yield* Effect.promise(look);
    if (looked === null) return;
    if (looked.known.cleared !== true) {
      const bytes = yield* Effect.promise(clear);
      // Of what is known by now, as the other of the module's loops may have looked meanwhile.
      if (bytes !== null && known !== null && known.manager === looked.known.manager) known = { ...known, cleared: true };
      if (bytes) yield* Effect.logInfo(`deleted what the snapshotter's processes before the one that runs left in its caches on the node, ${Math.round(bytes / 1e6)} MB`);
    }
    const { layers } = looked.known;
    // The directories of the cache the snapshotter opened a file of since the last sweep: one held open since is of a sandbox
    // that read it once, which gVisor holds open for as long as it may, and one deleted since has another name, not another opening.
    const holds = yield* Effect.promise(() => heldOpen(looked.pid));
    const before = held;
    const opened = new Set(before === null ? [] : [...holds].filter(([descriptor, path]) => !path.endsWith(" (deleted)") && !before.has(`${descriptor} ${path}`)).map(([, path]) => directoryOf(path)));
    held = new Set([...holds].map(([descriptor, path]) => `${descriptor} ${path}`));
    /** When each directory of the cache was last changed, before any layer's was looked for. */
    let changed: ReadonlyMap<string, number> | null = null;
    /** The languages that may be deleted, each its layers and when it was last used. */
    const loose = new Map<Exclude<LayerKind, "every">, { readonly layers: Layer[]; usedAt: number }>();
    for (const [id, layer] of Object.entries(layers)) {
      if (kept(layer.kind) || layer.kind === "every") continue;
      if (layer.cache === null) {
        layer.sought += 1;
        if (layer.sought > SOUGHT_EACH_SWEEP && layer.sought % 60 !== 0) continue;
        changed ??= yield* Effect.promise(async () => new Map(await Promise.all((await names(on(FILES))).map(async (directory) => [directory, await changedAt(directory)] as const))));
        layer.cache = yield* Effect.promise(() => cacheOf(pathOf(id), looked.pid));
        if (layer.cache === null) continue;
        layer.usedAt = Math.max(layer.usedAt ?? 0, changed.get(layer.cache) ?? 0);
        layer.foundAt = now();
      } else {
        const directory = layer.cache;
        const last = yield* Effect.promise(() => changedAt(directory));
        layer.usedAt = Math.max(layer.usedAt ?? 0, last > layer.foundAt ? last : 0, opened.has(directory) ? now() : 0);
      }
      const language = loose.get(layer.kind) ?? { layers: [], usedAt: 0 };
      language.layers.push(layer);
      language.usedAt = Math.max(language.usedAt, layer.usedAt);
      loose.set(layer.kind, language);
    }
    for (const [name, language] of [...loose].sort(([, a], [, b]) => a.usedAt - b.usedAt)) {
      const unused = now() - language.usedAt;
      const why = unused >= unusedForMs ? "unused" : unused >= SPARED_MS && (yield* Effect.promise(free)) < SHORT_SHARE ? "short" : null;
      if (why === null) continue;
      let bytes = 0;
      for (const layer of language.layers) {
        const directory = layer.cache;
        if (directory !== null) bytes += yield* Effect.promise(() => deleteFiles(directory));
        layer.foundAt = now();
      }
      if (bytes === 0) continue;
      const what = name === "none" ? "tools" : name;
      evictions.add(1, { "alasio.node_agent.language": what, "alasio.node_agent.eviction.reason": why });
      freed.add(bytes, { "alasio.node_agent.language": what });
      yield* Effect.logInfo(`deleted the sandboxes' files of ${what} from the node, ${Math.round(bytes / 1e6)} MB, ${why === "short" ? "as its disk is short" : "as no session used them"} (${language.usedAt === 0 ? "never yet" : `last ${Math.round(unused / 3_600_000)} h ago`}): fetched again as one does`);
    }
    yield* Effect.promise(async () => {
      for (const directory of await names(on(CHUNKS))) {
        for await (const { path, madeAt } of cachedFiles(join(on(CHUNKS), directory))) if (now() - madeAt >= CHUNK_KEPT_MS) await rm(path, { force: true });
      }
      await save();
    });
  }).pipe(Effect.catchDefect((cause) => Effect.logWarning(`could not look at the languages of the sandboxes' image on the node: ${cause instanceof Error ? cause.message : String(cause)}`)));

  const readKept = Effect.gen(function*() {
    const looked = yield* Effect.promise(look);
    if (looked === null) return;
    for (const [id, layer] of Object.entries(looked.known.layers)) {
      if (layer.whole || !kept(layer.kind)) continue;
      const failure = yield* read(on(pathOf(id)));
      if (failure === null) {
        layer.whole = true;
        unread.delete(id);
        yield* Effect.promise(save);
      } else if (!unread.has(id)) {
        unread.add(id);
        yield* Effect.logWarning(`could not read a layer of the sandboxes' image whole, so what is missing of it is fetched as a session reads it, and it is tried again: ${failure}`);
      }
    }
  }).pipe(Effect.catchDefect((cause) => Effect.logWarning(`could not read the layers of the sandboxes' image: ${cause instanceof Error ? cause.message : String(cause)}`)));

  return { sweep, readKept };
}

/** Keeps the node's languages as the module says, for as long as the scope is open. */
export const keepLanguages = (options: LanguagesOptions): Effect.Effect<void, never, Scope.Scope> => {
  const { sweep, readKept } = makeLanguages(options);
  return Effect.forEach([sweep, readKept], (each) => Effect.forkScoped(Effect.repeat(each, Schedule.spaced(LANGUAGES_SWEEP_MS))), { discard: true });
};
