/**
 * The node agent's keeping of the languages of the sandboxes' image on its node
 * (src/node-agent/languages.ts), on a stand-in of the node: its snapshotter's layers directories,
 * mounted as its mountinfo says, its cache's files copies of theirs, and its process that serves them,
 * which has a cache's file open while one of its layer's is, a directory of /proc's.
 */
import assert from "node:assert/strict";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";

import { Config, ConfigProvider, Effect } from "effect";

import { layerKind, layerMounts, makeLanguages, SPARED_MS } from "../src/node-agent/languages.ts";
import { CHUNK_BYTES, readWhole } from "../src/node-agent/layer-reader.ts";
import { languagesKeptOf, languagesKeptValue } from "../src/node-agent/names.ts";

const ROOT = "var/lib/containerd-stargz-grpc";
const HOUR = 3_600_000;
const WEEK = 7 * 24 * HOUR;

/** A node with the layers `layers`, each its files by their paths in it, all of them in its cache, of the time `cachedAt`. */
function rig(t: TestContext, layers: Record<string, readonly string[]>, cachedAt: number) {
  const nodeRoot = mkdtempSync(join(tmpdir(), "alasio-languages-"));
  t.after(() => rmSync(nodeRoot, { recursive: true, force: true }));
  const write = (path: string, text: string) => {
    mkdirSync(dirname(join(nodeRoot, path)), { recursive: true });
    writeFileSync(join(nodeRoot, path), text);
  };
  const fsOf = (number: number) => `/${ROOT}/snapshotter/snapshots/${number}/fs`;
  const cacheOf = (name: string) => `${ROOT}/stargz/fscache/${name}0`;
  const text = (_name: string, file: string) => `${file.split("/").at(-1)} `.repeat(100);
  // Alike in every layer, as a layer's files may be another's too.
  /** When a file was last made in each layer's cache, as its directory's time says. */
  const changed = new Map<string, number>();
  /** Puts the file `file` of the layer `name` in its cache, as its being read does. */
  const cache = (name: string, file: string, at: number) => {
    const path = join(cacheOf(name), "ab", `ab${Buffer.from(file).toString("hex")}`);
    write(path, text(name, file));
    utimesSync(join(nodeRoot, path), at / 1000, at / 1000);
    changed.set(name, Math.max(changed.get(name) ?? 0, at));
    utimesSync(dirname(join(nodeRoot, path)), changed.get(name)! / 1000, changed.get(name)! / 1000);
  };
  const mounts = ["1 0 8:1 / / rw - ext4 /dev/sda1 rw"];
  for (const [at, [name, files]] of Object.entries(layers).entries()) {
    mounts.push(`${100 + at} 1 0:${50 + at} / ${fsOf(at + 1)} rw,nodev,relatime shared:9 - fuse.rawBridge stargz ro,user_id=0`);
    mkdirSync(join(nodeRoot, fsOf(at + 1)), { recursive: true });
    mkdirSync(join(nodeRoot, cacheOf(name), "wip"), { recursive: true });
    for (const file of files) {
      write(join(fsOf(at + 1), file), text(name, file));
      cache(name, file, cachedAt);
    }
  }
  write("proc/1/mountinfo", mounts.join("\n"));
  write("proc/1/stat", "1 (systemd) S 0 1");
  // One started before it, whose mounts were unmounted, which serves those still on them.
  mkdirSync(join(nodeRoot, "proc/12/fd"), { recursive: true });
  symlinkSync("/dev/fuse", join(nodeRoot, "proc/12/fd/9"));
  write("proc/12/stat", `12 (stargz-fuse-man) S ${Array.from({ length: 30 }, () => 3).join(" ")}`);
  write("proc/77/stat", `77 (stargz-fuse-man) S ${Array.from({ length: 30 }, (_, field) => field).join(" ")}`);
  mkdirSync(join(nodeRoot, "proc/77/fd"));
  /** Has the snapshotter hold open the files `names` of the layer `layer`'s cache, and no other. */
  const holds = (layer: string, names: readonly string[]) => {
    for (const name of readdirSync(join(nodeRoot, "proc/77/fd"))) rmSync(join(nodeRoot, "proc/77/fd", name));
    names.forEach((name, at) => symlinkSync(`/${cacheOf(layer)}/ab/${name}`, join(nodeRoot, "proc/77/fd", String(at))));
  };
  /** Opens a file of a layer's mount, the snapshotter's process its cache's with it, fetched where it is not there. */
  const open = async (path: string) => {
    const [, number = "", file = ""] = /snapshots\/(\d+)\/fs\/(.*)$/u.exec(path) ?? [];
    const name = Object.keys(layers)[Number(number) - 1] ?? "";
    const cachedFile = `${cacheOf(name)}/ab/ab${Buffer.from(file).toString("hex")}`;
    if (!existsSync(join(nodeRoot, cachedFile))) cache(name, file, changed.get(name) ?? 0);
    const descriptor = join(nodeRoot, "proc/77/fd", `o${opened += 1}`);
    symlinkSync(`/${cachedFile}`, descriptor);
    return { readFile: async () => readFileSync(path), close: async () => rmSync(descriptor) };
  };
  let opened = 0;
  const cached = (name: string) => (existsSync(join(nodeRoot, cacheOf(name), "ab")) ? readdirSync(join(nodeRoot, cacheOf(name), "ab")).length : 0);
  return { nodeRoot, write, cache, cached, holds, open, fsOf, file: join(nodeRoot, "run/alasio/languages.json") };
}

const files = (directory: string, count = 9) => Array.from({ length: count }, (_, at) => `${directory}/file-${at}`);
const LAYERS = {
  base: files("usr/lib"),
  python: files("opt/bayma/payload/python"),
  lean: files("opt/bayma/payload/lean"),
  go: files("opt/bayma/payload/go"),
  warmedgo: [...files("var/cache/bayma/go"), "var/cache/bayma/assets/x"],
  tools: files("opt/bayma/payload/toolbelt"),
};

test("the languages an installation keeps reach the agent by its variable as they were given, none of them too", async () => {
  for (const keep of ["all", [], ["lean"], ["lean", "go"]] as const) {
    const provider = ConfigProvider.fromEnv({ env: { KEPT: languagesKeptValue(keep) } });
    assert.deepEqual(languagesKeptOf(await Effect.runPromise(Config.String("KEPT").pipe(Config.withDefault("all")).parse(provider))), keep);
  }
});

test("a layer is of the one language its directories of bayma's payload and cache are of, of none where it is bayma's copy of its tools, else of every session's", async (t) => {
  const { nodeRoot, fsOf } = rig(t, { ...LAYERS, all: [...files("var/cache/bayma/go", 1), ...files("var/cache/bayma/rust", 1)], assets: files("var/cache/bayma/assets", 1), csharp: files("opt/bayma/payload/dotnet-script", 1), c: files("opt/bayma/payload/clang", 1) }, 0);
  const mounts = layerMounts(readFileSync(join(nodeRoot, "proc/1/mountinfo"), "utf8"));
  assert.deepEqual(mounts.map(({ path }) => path), Array.from({ length: 10 }, (_, at) => fsOf(at + 1)));
  assert.equal(new Set(mounts.map(({ id }) => id)).size, 10);
  assert.deepEqual(await Promise.all(mounts.map(({ path }) => layerKind(join(nodeRoot, path)))), ["every", "every", "lean", "go", "go", "none", "every", "every", "csharp", "c"]);
});

test("a language none of whose files a session read for as long as it is kept unused is deleted from the node, with the compressed chunks long fetched; what every session reads, one the installation keeps and one still read stay", async (t) => {
  const node = rig(t, LAYERS, 0);
  let now = WEEK - HOUR;
  const languages = makeLanguages({ nodeRoot: node.nodeRoot, file: node.file, keep: [], unusedForMs: WEEK }, { open: node.open, now: () => now, free: async () => 0.5 });
  node.write(`${ROOT}/stargz/httpcache/c0/cd/cd1`, "chunk");
  utimesSync(join(node.nodeRoot, ROOT, "stargz/httpcache/c0/cd/cd1"), 1, 1);
  node.write(`${ROOT}/stargz/httpcache/c0/cd/cd2`, "chunk");
  utimesSync(join(node.nodeRoot, ROOT, "stargz/httpcache/c0/cd/cd2"), now / 1000, now / 1000);
  await Effect.runPromise(languages.sweep);
  assert.deepEqual(readdirSync(join(node.nodeRoot, ROOT, "stargz/httpcache/c0/cd")), ["cd2"]);
  assert.deepEqual(["base", "python", "lean", "go", "warmedgo", "tools"].map(node.cached), [9, 9, 9, 9, 10, 9], "none unused for a week yet");
  // A session of Go opens other files of its toolchain, which its sandbox then holds open; Lean's stay as they were.
  node.holds("go", Array.from({ length: 100 }, (_, at) => `file-${at}`));
  await Effect.runPromise(languages.sweep);
  now += 2 * HOUR;
  await Effect.runPromise(languages.sweep);
  assert.deepEqual(["base", "python", "lean", "go", "warmedgo", "tools"].map(node.cached), [9, 9, 0, 9, 10, 0]);
  // Another agent, on the node as this one left it, knows when Go was last used; a week on, both of its layers go.
  const after = makeLanguages({ nodeRoot: node.nodeRoot, file: node.file, keep: [], unusedForMs: WEEK }, { open: node.open, now: () => now, free: async () => 0.5 });
  now += WEEK - 3 * HOUR;
  await Effect.runPromise(after.sweep);
  assert.deepEqual(["go", "warmedgo"].map(node.cached), [9, 10]);
  now += 3 * HOUR;
  await Effect.runPromise(after.sweep);
  assert.deepEqual(["base", "python", "go", "warmedgo"].map(node.cached), [9, 9, 0, 0]);
  // Fetched again by a session, it is kept as before.
  node.cache("lean", "opt/bayma/payload/lean/file-1", now);
  await Effect.runPromise(after.sweep);
  assert.equal(node.cached("lean"), 1);
});

test("where the disk is short, the languages longest unread go first, none read within the hour, until it is not", async (t) => {
  const node = rig(t, LAYERS, 0);
  let now = 10 * HOUR;
  let free = 0.05;
  const languages = makeLanguages({ nodeRoot: node.nodeRoot, file: node.file, keep: ["rust"], unusedForMs: WEEK }, { open: node.open, now: () => now, free: async () => (node.cached("lean") === 0 ? free : 0.05) });
  for (const file of LAYERS.go) node.cache("go", file, now - SPARED_MS / 2);
  for (const file of LAYERS.tools) node.cache("tools", file, now - 2 * SPARED_MS);
  free = 0.2;
  await Effect.runPromise(languages.sweep);
  assert.deepEqual(["lean", "tools", "go"].map(node.cached), [0, 9, 9], "Lean's alone made room enough");
  free = 0.05;
  await Effect.runPromise(languages.sweep);
  assert.deepEqual(["tools", "go"].map(node.cached), [0, 9], "Go was read half an hour ago");
  now += SPARED_MS;
  await Effect.runPromise(languages.sweep);
  assert.deepEqual(["base", "python", "go"].map(node.cached), [9, 9, 0]);
});

test("each layer of every session's, and of the languages kept, is read whole once, again where a read of it failed or the snapshotter began anew; with every language kept none is deleted", async (t) => {
  const node = rig(t, LAYERS, 0);
  const read: string[] = [];
  let failing = true;
  const tools = {
    open: node.open,
    now: () => 10 * WEEK,
    free: async () => 0.01,
    read: (path: string) => Effect.sync(() => {
      read.push(path.slice(node.nodeRoot.length));
      return failing && path.endsWith(`${node.fsOf(2)}`) ? "no route to the registry" : null;
    }),
  };
  const one = makeLanguages({ nodeRoot: node.nodeRoot, file: node.file, keep: ["go"], unusedForMs: WEEK }, tools);
  await Effect.runPromise(one.readKept);
  assert.deepEqual(read.splice(0), [1, 2, 4, 5].map(node.fsOf));
  failing = false;
  await Effect.runPromise(one.readKept);
  assert.deepEqual(read.splice(0), [node.fsOf(2)]);
  const all = makeLanguages({ nodeRoot: node.nodeRoot, file: node.file, keep: "all", unusedForMs: WEEK }, tools);
  await Effect.runPromise(Effect.andThen(all.readKept, all.sweep));
  assert.deepEqual(read.splice(0), [node.fsOf(3)]);
  assert.deepEqual(["base", "python", "lean", "go", "warmedgo", "tools"].map(node.cached), [9, 9, 9, 9, 10, 0]);
  node.write("proc/77/stat", `77 (stargz-fuse-man) S ${Array.from({ length: 30 }, (_, field) => field + 1).join(" ")}`);
  await Effect.runPromise(all.readKept);
  assert.equal(read.length, 5);
});

test("a process of the snapshotter's before the one that runs is ended once it serves nothing, and what those before it left in the caches is deleted, once, whatever the installation keeps", async (t) => {
  const node = rig(t, LAYERS, 0);
  const caches = join(node.nodeRoot, ROOT, "stargz");
  const past = () => new Promise((resolve) => setTimeout(resolve, 50));
  node.write(`${ROOT}/stargz/httpcache/left/cd/cd1`, "chunk");
  node.write(`${ROOT}/stargz/fscache/left/wip/half`, "half a file");
  await past();
  node.write("run/containerd-stargz-grpc/fuse-manager.sock", "");
  await past();
  node.write(`${ROOT}/stargz/fscache/made/ab/ab1`, "file");
  node.write(`${ROOT}/stargz/httpcache/made/cd/cd1`, "chunk");
  const ended: number[] = [];
  const languages = () => makeLanguages({ nodeRoot: node.nodeRoot, file: node.file, keep: "all", unusedForMs: WEEK }, { open: node.open, now: () => 0, free: async () => 0.5, end: (pid) => ended.push(pid) });
  await Effect.runPromise(languages().sweep);
  assert.deepEqual([ended, node.cached("base")], [[], 9], "one before it serves still");
  rmSync(join(node.nodeRoot, "proc/12/fd/9"));
  await Effect.runPromise(languages().sweep);
  assert.deepEqual(ended, [12]);
  assert.deepEqual(["base", "lean", "go"].map(node.cached), [0, 0, 0]);
  assert.deepEqual(["fscache/left", "fscache/left/wip", "httpcache/left", "fscache/base0"].map((path) => readdirSync(join(caches, path))), [["wip"], [], [], ["wip"]]);
  assert.ok(existsSync(join(caches, "fscache/made/ab/ab1")) && existsSync(join(caches, "httpcache/made/cd/cd1")), "what the one that runs fetched stays");
  // Done for that process, by an agent after this one too.
  node.cache("base", LAYERS.base[0] ?? "", 0);
  await Effect.runPromise(languages().sweep);
  assert.equal(node.cached("base"), 1);
});

test("on a node with no snapshotter of alasio's, nothing is looked at", async (t) => {
  const nodeRoot = mkdtempSync(join(tmpdir(), "alasio-languages-"));
  t.after(() => rmSync(nodeRoot, { recursive: true, force: true }));
  mkdirSync(join(nodeRoot, "proc"));
  const languages = makeLanguages({ nodeRoot, file: join(nodeRoot, "known.json"), keep: [], unusedForMs: WEEK });
  await Effect.runPromise(Effect.andThen(languages.sweep, languages.readKept));
  assert.equal(existsSync(join(nodeRoot, "known.json")), false);
});

test("the reader reads every file of its directories, those past one of a chunk's size too, and says those it could not", async (t) => {
  const directory = mkdtempSync(join(tmpdir(), "alasio-reader-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  mkdirSync(join(directory, "a/b"), { recursive: true });
  writeFileSync(join(directory, "a/b/large"), Buffer.alloc(CHUNK_BYTES + 1));
  writeFileSync(join(directory, "a/empty"), "");
  symlinkSync("/nowhere", join(directory, "a/link"));
  assert.deepEqual(await readWhole([directory]), { files: 2, failures: [] });
  const { files: count, failures } = await readWhole([join(directory, "gone"), directory]);
  assert.equal(count, 2);
  assert.match(failures[0] ?? "", /gone: ENOENT/u);
});
