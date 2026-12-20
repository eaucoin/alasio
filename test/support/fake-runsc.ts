/**
 * A stand-in for a node's gVisor releases: a directory of releases, each a runsc that is
 * a script, and containerd's directory of their runtimes' options files. The script
 * records each run's arguments, one JSON line each, in `calls.jsonl` beside it, and
 * answers what the node agent asks runsc as the fork's runsc does
 * (runsc/cmd/checkpoint.go, resume.go, image/inspect.go, cpu_features.go):
 *
 * - `checkpoint --image-path=DIR [--parent-image-path=PARENT] ... ID`: writes an image of
 *   ID into DIR, of runsc's three files: its state file, its pages, and its pages metadata,
 *   which here names the images it holds pages of besides its own, its layers: none, or
 *   PARENT's digest and PARENT's layers, failing as runsc does without PARENT's pages
 *   metadata, and as the Sentry does where PARENT's digest is not the image's the sandbox was
 *   restored from or last saved (here, the digest PARENT is named by, where it is named by one),
 *   its pages 4096 bytes, or a delta's 512 unless a file `delta-pages-bytes`
 *   beside it says how many; and, of `--summary-file=PATH`, its summary at PATH, describing
 *   the image as `image inspect` and `image layers` do, the CPU features those of
 *   `summary-cpu-features` where there is one, none while a file `no-summary` is beside it.
 *   Or it fails, saying so, or what the file says where it says anything, while
 *   a file `fail-checkpoint` is beside it, or takes a
 *   minute while one `hang-checkpoint` is, or waits while one `hold-checkpoint` is. One that
 *   takes copy-on-write checkpoints (its shim's flags say --cow=on) and does not leave the
 *   sandbox running is a release, which, while it waits, marks itself `releasing` beside it,
 *   and is aborted once a file `abort-release` is beside it: it then writes its image and
 *   exits with 3, or as a file `aborted-status` says, 5, or 4 without writing it, its error
 *   saying its staging filled, as the fork's runsc does (runsc/cmd/checkpoint.go); any other,
 *   once written, exits as a file `checkpoint-status` beside it says, where there is one;
 * - `checkpoint --abort-release ID`: aborts the release under way, as `abort-release`
 *   beside it says, or fails, saying no release of ID is under way, while none is `releasing`;
 *   or, while a file `abort-status` is beside it, exits as it says, saying of 6 that the
 *   sandbox takes no copy-on-write checkpoints, as the fork's runsc does of one started so;
 * - `image inspect --json DIR`: describes the image, as saved by the release's runsc, whose
 *   version is `release-RELEASE` (or what a file `saved-by` beside it says), with the CPU
 *   features of `image-cpu-features`, its digest that of its pages metadata but for the page
 *   hashes after it, as runsc's; or,
 *   of an image in the bucket (DIR holding s3_opts.json), while a file `remote-inspect` is
 *   beside it, what the fork's runsc says of its test image (./runsc-image-inspect.json, a
 *   copy of runsc/cmd/image/testdata/inspect.json: two layers, 45056 bytes of pages), as
 *   saved by the release's runsc, failing while there is none, and taking a minute while a
 *   file `hang-inspect` is; either read once no file `hold-inspect` is beside it;
 * - `image layers DIR`: its layers' digests, a line each;
 * - `image verify --host DIR`: says nothing of an image DIR holds whose layers are each in
 *   DIR/layers, of the digest it is named by, as runsc checks each layer's identity; fails
 *   with 4 where one is not there, 3 where one is not the image of its digest, or with the
 *   status and the words a file `verify-status` beside it holds (as "5 Not restorable here: ..."),
 *   as runsc's verify exits;
 * - `image compact --output=OUT --layer-path=LAYERS [--working-set-first] DIR`: writes into
 *   OUT, which must not exist, an image of DIR's state whose pages are its own and each of
 *   its layers', which it finds in DIR/layers or LAYERS, failing as runsc does where one is
 *   in neither, and which refers to no layer, noting beside it, in `compact-priority`, the
 *   nice value it ran at; or it fails, saying so, while a file
 *   `fail-compact` is beside it, or waits while one `hold-compact` is;
 * - `resume ID`: says nothing, once no file `hold-resume` is beside it; or fails, saying so, while a file
 *   `fail-resume` is;
 * - `kill ID KILL`: ends the container, as runsc's state then says it (stopped), and, of one
 *   held paused, every container of its pod held paused, as the fork's runsc ends each of a
 *   sandbox restored paused; or fails, saying so, while a file `fail-kill` is beside it, or
 *   changes nothing while one `ignore-kill` is, or takes a minute while one `hang-kill` is,
 *   writing its pid into `hung-kill` beside it;
 * - `wait --restore ID`: says nothing, once no file `hold-wait` is beside it, as runsc once
 *   the restore has read every page; or fails, saying so, while a file `fail-wait` is;
 * - `exec ID ARGV...`: says nothing; or fails, saying so, while a file `fail-exec` is beside it;
 * - `fail-load --reason=WHY ID`: says it ended one load (`{"ended": 1}`), or as many as a file
 *   `loads-ended` beside it says, after as many milliseconds as a file `fail-load-ms` says, at
 *   once unless; or fails, saying so, while a file `fail-fail-load` is;
 * - `cpu-features`: the node's, from `cpu-features`, comma-separated;
 * - `state ID`: the container's sandbox's process and its status, running, unless
 *   FakeReleases.held says others, and its pod's annotations, as
 *   `containers.json` beside the releases says (FakeReleases.runs), or fails for one it
 *   does not hold, or while a file `fail-state` is beside it; that process's program, in
 *   the stand-in's /proc, is the runsc of the release that runs it, and its arguments
 *   runsc's flags, which track its writes or not; of one whose sandbox died
 *   (FakeReleases.died), stopped, of the process -1;
 * - `list --format=json`: each container `containers.json` holds, as `state` says it, or
 *   null for none, as runsc writes an empty list; of one FakeReleases.unchecked names,
 *   the next list says it as it was before its sandbox died.
 *
 * The stand-in's /proc holds besides, while they run, the processes the test starts as
 * runsc would (FakeReleases.starts), which are real, and idle until killed: their
 * arguments and their stat, as /proc says them, which the test may make say another start
 * time (FakeReleases.restarted), as a process the node gave the pid since would have.
 */
import { type ChildProcess, spawn } from "node:child_process";
import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";

import { gvisorHandler } from "../../src/node-agent/names.ts";

/** What the fork's runsc says of its test image, which an image in the bucket is described as. */
const INSPECTED = readFileSync(new URL("./runsc-image-inspect.json", import.meta.url), "utf8");

const SCRIPT = `#!/usr/bin/env node
const { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } = require("node:fs");
const { createHash } = require("node:crypto");
const { basename, join } = require("node:path");
const here = __dirname;
const args = process.argv.slice(2);
appendFileSync(join(here, "calls.jsonl"), JSON.stringify(args) + "\\n");
const read = (name, otherwise) => (existsSync(join(here, name)) ? readFileSync(join(here, name), "utf8").trim() : otherwise);
// The shim's flags (its options file's, --root=, --systemd-cgroup=, --cow=) come before the command, and rest from it on.
const commandAt = args.findIndex((arg) => !arg.startsWith("--"));
const globals = commandAt < 0 ? args : args.slice(0, commandAt);
const rest = commandAt < 0 ? [] : args.slice(commandAt);
const flag = (name) => rest.find((arg) => arg.startsWith("--" + name + "="))?.slice(name.length + 3);
const sha256 = (data) => createHash("sha256").update(data).digest("hex");
// An image's pages metadata, as runsc writes it: its metadata, the image's digest the SHA-256 of it alone, then its page
// hashes, which the digest leaves out.
const metadataOf = (meta) => String(meta).split("\\n")[0];
const metaOf = (meta) => JSON.parse(metadataOf(meta));
const digestOf = (meta) => sha256(metadataOf(meta));
const pagesMeta = (metadata, state) => JSON.stringify(metadata) + "\\n" + "page hashes of " + sha256(state);
const containers = () => (existsSync(join(here, "..", "containers.json")) ? JSON.parse(readFileSync(join(here, "..", "containers.json"), "utf8")) : {});
const stateOf = (id, { pid, bundle, annotations, status = "running" }) => ({ ociVersion: "1.0.2", id, status, pid, bundle, annotations });
const checkpoint = () => {
  const image = flag("image-path");
  const id = rest[rest.length - 1];
  const parent = flag("parent-image-path");
  let layers = [];
  if (parent !== undefined) {
    if (!existsSync(join(parent, "pages_meta.img"))) { process.stderr.write("checkpoint failed: the parent image " + parent + " has no pages metadata\\n"); process.exit(128); }
    const parentMeta = readFileSync(join(parent, "pages_meta.img"));
    // The Sentry saves a delta only of the image it was restored from or last saved, refusing another's digest; here, the
    // image the directory is named by, as the agent names each.
    const named = basename(parent);
    if (/^[0-9a-f]{64}$/.test(named) && digestOf(parentMeta) !== named) { process.stderr.write("checkpoint failed: the parent image's digest " + digestOf(parentMeta) + " is not that of the image the sandbox was restored from or last saved, " + named + "\\n"); process.exit(128); }
    layers = [digestOf(parentMeta), ...metaOf(parentMeta).layers];
  }
  mkdirSync(image, { recursive: true });
  // Each save its own state, as each sandbox's moment is.
  const state = "state of " + id + " at " + process.hrtime.bigint();
  writeFileSync(join(image, "checkpoint.img"), state);
  writeFileSync(join(image, "pages_meta.img"), pagesMeta({ state: sha256(state), layers }, state));
  // A delta holds what the sandbox wrote since its parent: an eighth of its memory, or what a file delta-pages-bytes says.
  writeFileSync(join(image, "pages.img"), Buffer.alloc(parent === undefined ? 4096 : Number(read("delta-pages-bytes", "512")), id));
  // Its summary, where asked, as image inspect and image layers describe the image, unless a file no-summary is beside it.
  const summary = flag("summary-file");
  if (summary !== undefined && !existsSync(join(here, "no-summary"))) {
    const meta = readFileSync(join(image, "pages_meta.img"));
    writeFileSync(summary, JSON.stringify({
      schema: 1,
      image: { digest: digestOf(meta), version: read("saved-by", "release-" + basename(here)), cpu_features: read("summary-cpu-features", read("image-cpu-features", "sse,avx")), layers, memory_files: [{ layer_bytes: [4096] }], files: [] },
      // As the fork's release says a save's phases (pkg/sentry/state/summary): its pause and what it took, by part.
      save: { pause_ms: 1.5, prepare_save_ms: { unsavable_mappings: 0.1, tmpfs: 0.2 }, cpuid_ms: 0.01, network_pause_ms: 0.3, kernel_ms: 0.7, split_fs_ms: null, memory_files_ms: 0.4, overall_ms: 1.4, gc_ms: null, gc_world_stopped_ms: null, kernel_objects: 1200, kernel_bytes: 65536 },
      precopy: null,
      pages: { written_bytes: 4096, precopied_bytes: 0, base_bytes: 0, unchanged_by_hash_bytes: 0, zero_bytes: 0, extents: 1 },
      cow: null,
    }));
  }
};
if (rest[0] === "checkpoint" && rest.includes("--abort-release")) {
  if (existsSync(join(here, "abort-status"))) { process.stderr.write("aborting the release: the sandbox of " + rest[rest.length - 1] + " takes no copy-on-write checkpoints\\n"); process.exit(Number(read("abort-status", "6"))); }
  if (!existsSync(join(here, "releasing"))) { process.stderr.write("aborting the release: no copy-on-write release of " + rest[rest.length - 1] + " is under way\\n"); process.exit(1); }
  writeFileSync(join(here, "abort-release"), "");
} else if (rest[0] === "checkpoint") {
  if (existsSync(join(here, "fail-checkpoint"))) { process.stderr.write((readFileSync(join(here, "fail-checkpoint"), "utf8") || "checkpoint failed: the sandbox is gone") + "\\n"); process.exit(128); }
  if (existsSync(join(here, "hang-checkpoint"))) { setTimeout(() => {}, 60000); return; }
  // A copy-on-write release, which an abort ends while it waits, as runsc's does.
  const release = globals.includes("--cow=on") && !rest.includes("--leave-running");
  if (existsSync(join(here, "hold-checkpoint"))) {
    if (release) writeFileSync(join(here, "releasing"), "");
    const held = setInterval(() => {
      if (release && existsSync(join(here, "abort-release"))) {
        clearInterval(held);
        rmSync(join(here, "abort-release"), { force: true });
        rmSync(join(here, "releasing"), { force: true });
        const status = Number(read("aborted-status", "3"));
        if (status === 4) { process.stderr.write("checkpoint failed, but its release was aborted: the container runs on: a write waited 10ms for captured pages to be written: copy-on-write staging and its reserve are full\\n"); process.exit(4); }
        checkpoint();
        process.stdout.write("checkpoint written; its release was aborted: the container runs on\\n");
        process.exit(status);
      }
      if (!existsSync(join(here, "hold-checkpoint"))) { clearInterval(held); rmSync(join(here, "releasing"), { force: true }); checkpoint(); }
    }, 20);
    return;
  }
  checkpoint();
  // Written, then exiting as a file checkpoint-status says, as a runsc of another contract might.
  if (existsSync(join(here, "checkpoint-status"))) process.exit(Number(read("checkpoint-status", "0")));
} else if (rest[0] === "image" && rest[1] === "inspect") {
  const image = rest[rest.length - 1];
  const inspect = () => {
    if (existsSync(join(image, "s3_opts.json"))) {
      if (existsSync(join(here, "hang-inspect"))) { setTimeout(() => {}, 60000); return; }
      if (!existsSync(join(here, "remote-inspect"))) { process.stderr.write("no image in the bucket to inspect\\n"); process.exit(1); }
      const inspected = JSON.parse(${JSON.stringify(INSPECTED)});
      inspected.state.metadata.runsc_version = read("saved-by", "release-" + basename(here));
      process.stdout.write(JSON.stringify(inspected, null, 2) + "\\n");
      return;
    }
    const meta = readFileSync(join(image, "pages_meta.img"));
    process.stdout.write(JSON.stringify({
      digest: digestOf(meta),
      format: { major: 2, minor: 0 },
      state: { size: 10, metadata: { runsc_version: read("saved-by", "release-" + basename(here)), cpu_features: read("image-cpu-features", "sse,avx"), platform: "systrap" } },
      layers: [{ pages_size: 4096, path: join(image, "pages.img") }, ...metaOf(meta).layers.map((digest) => ({ digest, pages_size: 4096, path: join(image, "layers", digest, "pages.img") }))],
      memory_files: [],
    }, null, 2) + "\\n");
  };
  // Its image read once it is let go, as runsc reads it once it has started.
  if (existsSync(join(here, "hold-inspect"))) {
    const held = setInterval(() => { if (!existsSync(join(here, "hold-inspect"))) { clearInterval(held); inspect(); } }, 20);
    return;
  }
  inspect();
} else if (rest[0] === "image" && rest[1] === "layers") {
  const image = rest[rest.length - 1];
  for (const digest of metaOf(readFileSync(join(image, "pages_meta.img"))).layers) process.stdout.write(digest + "\\n");
} else if (rest[0] === "image" && rest[1] === "verify") {
  const image = rest[rest.length - 1];
  const failing = read("verify-status", "");
  if (failing !== "") { const [status, ...said] = failing.split(" "); process.stdout.write(said.join(" ") + "\\n"); process.exit(Number(status)); }
  const meta = readFileSync(join(image, "pages_meta.img"));
  const { layers } = metaOf(meta);
  for (const digest of layers) {
    const layer = join(image, "layers", digest, "pages_meta.img");
    if (!existsSync(layer)) { process.stderr.write("layer " + digest + " not found\\n"); process.exit(4); }
    if (digestOf(readFileSync(layer)) !== digest) { process.stderr.write("verify failed: layer " + digest + " is not the image of its digest\\n"); process.exit(3); }
  }
  process.stdout.write("Image " + digestOf(meta) + ": metadata and " + layers.length + " layers OK\\n");
} else if (rest[0] === "image" && rest[1] === "compact") {
  const image = rest[rest.length - 1];
  const output = flag("output");
  const compact = () => {
    // How nice it runs, as the agent runs it.
    writeFileSync(join(here, "compact-priority"), String(require("node:os").getPriority()));
    if (existsSync(join(here, "fail-compact"))) { process.stderr.write("compact failed: no space left on device\\n"); process.exit(128); }
    if (existsSync(output)) { process.stderr.write("compact failed: " + output + " exists\\n"); process.exit(1); }
    const pages = [readFileSync(join(image, "pages.img"))];
    for (const digest of metaOf(readFileSync(join(image, "pages_meta.img"))).layers) {
      const found = [join(image, "layers", digest), join(flag("layer-path"), digest)].find((each) => existsSync(join(each, "pages_meta.img")));
      if (found === undefined) { process.stderr.write("compact failed: layer " + digest + " not found\\n"); process.exit(1); }
      pages.push(readFileSync(join(found, "pages.img")));
    }
    mkdirSync(output);
    const state = readFileSync(join(image, "checkpoint.img"));
    writeFileSync(join(output, "checkpoint.img"), state);
    writeFileSync(join(output, "pages_meta.img"), pagesMeta({ state: sha256(state), layers: [], compacted: true }, state));
    writeFileSync(join(output, "pages.img"), Buffer.concat(pages));
  };
  if (existsSync(join(here, "hold-compact"))) {
    const held = setInterval(() => { if (!existsSync(join(here, "hold-compact"))) { clearInterval(held); compact(); } }, 20);
    return;
  }
  compact();
} else if (rest[0] === "wait" && rest[1] === "--restore") {
  if (existsSync(join(here, "fail-wait"))) { process.stderr.write("waiting for restore to complete: the container is gone\\n"); process.exit(128); }
  const held = setInterval(() => { if (!existsSync(join(here, "hold-wait"))) clearInterval(held); }, 20);
} else if (rest[0] === "fail-load") {
  if (existsSync(join(here, "fail-fail-load"))) { process.stderr.write("failing the loading of the pages: the sandbox is not running\\n"); process.exit(128); }
  setTimeout(() => process.stdout.write(JSON.stringify({ ended: Number(read("loads-ended", "1")) }) + "\\n"), Number(read("fail-load-ms", "0")));
} else if (rest[0] === "resume") {
  if (existsSync(join(here, "fail-resume"))) { process.stderr.write("resume failed: the container is gone\\n"); process.exit(128); }
  const held = setInterval(() => { if (!existsSync(join(here, "hold-resume"))) clearInterval(held); }, 20);
} else if (rest[0] === "kill") {
  if (existsSync(join(here, "fail-kill"))) { process.stderr.write("kill failed: the sandbox is not running\\n"); process.exit(128); }
  if (existsSync(join(here, "hang-kill"))) { writeFileSync(join(here, "hung-kill"), String(process.pid)); setTimeout(() => {}, 60000); return; }
  const all = containers();
  const killed = all[rest[1]];
  if (!killed) { process.stderr.write("container does not exist\\n"); process.exit(1); }
  if (!existsSync(join(here, "ignore-kill"))) {
    const ofPod = ({ annotations }) => ["namespace", "name", "uid"].every((key) => annotations["io.kubernetes.cri.sandbox-" + key] === killed.annotations["io.kubernetes.cri.sandbox-" + key]);
    for (const [id, each] of Object.entries(all)) {
      if (id === rest[1] || (killed.status === "paused" && each.status === "paused" && ofPod(each))) all[id] = { ...each, status: "stopped" };
    }
    writeFileSync(join(here, "..", "containers.json"), JSON.stringify(all));
  }
} else if (rest[0] === "exec") {
  if (existsSync(join(here, "fail-exec"))) { process.stderr.write("exec failed: the hook exited 1\\n"); process.exit(1); }
} else if (rest[0] === "state") {
  if (existsSync(join(here, "fail-state"))) { process.stderr.write("loading container: reading container metadata file: permission denied\\n"); process.exit(128); }
  const running = containers()[rest[rest.length - 1]];
  if (!running) { process.stderr.write("container does not exist\\n"); process.exit(1); }
  process.stdout.write(JSON.stringify(stateOf(rest[rest.length - 1], running)) + "\\n");
} else if (rest[0] === "list" && flag("format") === "json") {
  const all = containers();
  const listed = Object.entries(all).map(([id, running]) => stateOf(id, running.unchecked ? { ...running, ...running.before } : running));
  // Unchecked for this list only.
  const unchecked = Object.entries(all).filter(([, each]) => each.unchecked);
  for (const [id, each] of unchecked) all[id] = { ...each, unchecked: false };
  if (unchecked.length > 0) writeFileSync(join(here, "..", "containers.json"), JSON.stringify(all));
  process.stdout.write(JSON.stringify(listed.length === 0 ? null : listed) + "\\n");
} else if (rest[0] === "cpu-features") {
  process.stdout.write(read("cpu-features", "sse,avx,avx2") + "\\n");
} else {
  process.stderr.write("unknown command " + rest.join(" ") + "\\n");
  process.exit(2);
}
`;

/** A mount of an OCI spec: where it is in the container, and what it mounts there, on the node. */
export interface OciMount {
  readonly destination: string;
  readonly source: string;
}

/** A node's releases and options files, at `root`. */
export interface FakeReleases {
  readonly releasesDir: string;
  readonly containerdDir: string;
  /** The directory of a release's runsc, where its files of the stand-in go. */
  readonly dirOf: (release: string) => string;
  /** The arguments of each run of a release's runsc, in order, but its reads of containers' state and its lists of them. */
  readonly calls: (release: string) => string[][];
  /** The node's processes, as the agent reads them: each container's sandbox's, of its release's runsc, and those the test starts. */
  readonly procRoot: string;
  /** The bundle of a container that runs. */
  readonly bundleOf: (containerId: string) => string;
  /** Starts a process that idles, named `argv0`, of the arguments `args`, which the node's /proc shows while it runs. The test kills it. */
  readonly starts: (argv0: string, args: readonly string[]) => ChildProcess;
  /** Makes the node's /proc show the process `pid` the test started with a start time a tick later. */
  readonly restarted: (pid: number) => void;
  /**
   * Makes the container run under `release`, in the pod `namespace`/`pod`, as runsc's state
   * says, its sandbox tracking its writes (`--dirty-tracking=wp`) unless `tracksWrites` is
   * false, its spec, in its bundle, mounting `mounts`, and its pod's uid `uid`, POD_UID unless given.
   */
  readonly runs: (containerId: string, release: string, namespace: string, pod: string, tracksWrites?: boolean, mounts?: readonly OciMount[], uid?: string) => void;
  /**
   * Makes runsc's state say the container, which runs, is `status`: `paused`, as one restored and not yet resumed is; and,
   * given `pid`, name that process of its sandbox, -1 as runsc names none.
   */
  readonly held: (containerId: string, status: string, pid?: number) => void;
  /** The status runsc's state says of the container, read with no process of runsc's; undefined where it holds none. */
  readonly statusOf: (containerId: string) => string | undefined;
  /** Makes containerd's annotations say the container is its pod's own, its sandbox's root container, as a pod's pause container is. */
  readonly rooted: (containerId: string) => void;
  /**
   * Makes the container's sandbox die: its process gone from the node's /proc or, given `program`, a process of that
   * program, as one the node gave its pid since is; and runsc's state say the container stopped, of the process -1, as
   * runsc says one whose sandbox is not running from 20261102.0-eaucoin.7 on, of one it held paused too
   * (runsc/container/state_file.go Load, container.go SandboxPid).
   */
  readonly died: (containerId: string, program?: string) => void;
  /**
   * Makes runsc's next list say the container, whose sandbox died, as it was before, as a list read before its sandbox
   * died does, or one whose check of whether it stopped timed out, which says its saved status (runsc/cmd/list.go).
   */
  readonly unchecked: (containerId: string) => void;
  /** Installs `release` beside the others, as a node is given one it keeps. */
  readonly installs: (release: string) => void;
  /** Adds `annotations` to those containerd gives the container, as its pod's are passed to its runtime. */
  readonly annotate: (containerId: string, annotations: Readonly<Record<string, string>>) => void;
}

/** The uid of the pod a container runs in, as containerd's annotations say it, unless FakeReleases.runs is given another. */
export const POD_UID = "6f1c2b9e-3d4a-4e5f-8a7b-0c1d2e3f4a5b";

/** Installs `releases` under `root`, each with an options file giving runsc systemd's cgroups. */
export function fakeReleases(root: string, releases: readonly string[]): FakeReleases {
  const releasesDir = join(root, "gvisor");
  const containerdDir = join(root, "containerd");
  mkdirSync(containerdDir, { recursive: true });
  const dirOf = (release: string) => join(releasesDir, release);
  const installs = (release: string) => {
    mkdirSync(dirOf(release), { recursive: true });
    writeFileSync(join(dirOf(release), "runsc"), SCRIPT);
    chmodSync(join(dirOf(release), "runsc"), 0o755);
    writeFileSync(join(containerdDir, `${gvisorHandler(release)}.toml`), 'restore_direct = true\n\n[runsc_config]\n  systemd-cgroup = "true"\n');
  };
  for (const release of releases) installs(release);
  const procRoot = join(root, "proc");
  const containers = join(releasesDir, "containers.json");
  const bundleOf = (containerId: string) => join(root, "bundles", containerId);
  let pid = 4000;
  const runs = (containerId: string, release: string, namespace: string, pod: string, tracksWrites = true, mounts: readonly OciMount[] = [], uid = POD_UID) => {
    const held = existsSync(containers) ? JSON.parse(readFileSync(containers, "utf8")) as Record<string, unknown> : {};
    pid += 1;
    mkdirSync(join(procRoot, String(pid)), { recursive: true });
    symlinkSync(join(dirOf(release), "runsc"), join(procRoot, String(pid), "exe"));
    // As runsc starts a sandbox: its flags, then its command.
    const argv = ["runsc-sandbox", "--root=/run/containerd/runsc/k8s.io", `--dirty-tracking=${tracksWrites ? "wp" : "off"}`, "boot", containerId];
    writeFileSync(join(procRoot, String(pid), "cmdline"), `${argv.join("\0")}\0`);
    const bundle = bundleOf(containerId);
    mkdirSync(bundle, { recursive: true });
    writeFileSync(join(bundle, "config.json"), JSON.stringify({ ociVersion: "1.2.0", mounts: mounts.map((mount) => ({ ...mount, type: "bind", options: ["rbind"] })) }));
    held[containerId] = {
      pid,
      bundle,
      annotations: { "io.kubernetes.cri.container-type": "container", "io.kubernetes.cri.sandbox-namespace": namespace, "io.kubernetes.cri.sandbox-name": pod, "io.kubernetes.cri.sandbox-uid": uid },
    };
    writeFileSync(containers, JSON.stringify(held));
  };
  const held = (containerId: string, status: string, pid?: number) => {
    const kept = JSON.parse(readFileSync(containers, "utf8")) as Record<string, Record<string, unknown>>;
    kept[containerId] = { ...kept[containerId], status, ...(pid === undefined ? {} : { pid }) };
    writeFileSync(containers, JSON.stringify(kept));
  };
  const statusOf = (containerId: string) => (JSON.parse(readFileSync(containers, "utf8")) as Record<string, { readonly status?: string }>)[containerId]?.status;
  const rooted = (containerId: string) => {
    const kept = JSON.parse(readFileSync(containers, "utf8")) as Record<string, { annotations: Record<string, string> }>;
    const of = kept[containerId];
    if (of === undefined) throw new Error(`no container ${containerId} runs`);
    kept[containerId] = { ...of, annotations: { ...of.annotations, "io.kubernetes.cri.container-type": "sandbox" } };
    writeFileSync(containers, JSON.stringify(kept));
  };
  const annotate = (containerId: string, annotations: Readonly<Record<string, string>>) => {
    const kept = JSON.parse(readFileSync(containers, "utf8")) as Record<string, { annotations: Record<string, string> }>;
    const of = kept[containerId];
    if (of === undefined) throw new Error(`no container ${containerId} runs`);
    kept[containerId] = { ...of, annotations: { ...of.annotations, ...annotations } };
    writeFileSync(containers, JSON.stringify(kept));
  };
  const died = (containerId: string, program?: string) => {
    const kept = JSON.parse(readFileSync(containers, "utf8")) as Record<string, Record<string, unknown>>;
    const of = kept[containerId];
    if (of === undefined) throw new Error(`no container ${containerId} runs`);
    kept[containerId] = { ...of, status: "stopped", pid: -1, before: { status: of["status"] ?? "running", pid: of["pid"] } };
    writeFileSync(containers, JSON.stringify(kept));
    const proc = join(procRoot, String(of["pid"]));
    rmSync(proc, { recursive: true, force: true });
    if (program === undefined) return;
    mkdirSync(proc, { recursive: true });
    symlinkSync(program, join(proc, "exe"));
    writeFileSync(join(proc, "cmdline"), `${program}\0`);
  };
  const unchecked = (containerId: string) => {
    const kept = JSON.parse(readFileSync(containers, "utf8")) as Record<string, Record<string, unknown>>;
    const of = kept[containerId];
    if (of?.["before"] === undefined) throw new Error(`no container ${containerId} died`);
    kept[containerId] = { ...of, unchecked: true };
    writeFileSync(containers, JSON.stringify(kept));
  };
  const starts = (argv0: string, args: readonly string[]) => {
    // Its arguments after node's own, which end at "--".
    const started = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)", "--", ...args], { argv0, stdio: "ignore" });
    const { pid: id } = started;
    if (id === undefined) throw new Error(`${argv0} did not start`);
    // spawn returns as the exec closes the pipe it waits on (begin_new_exec), before the kernel
    // sets the process's arguments as it loads the program (create_elf_tables): until then its
    // command line reads as none, which copied so would never say runsc's. It is copied once it
    // says one, 2 s at most.
    const cmdline = join("/proc", String(id), "cmdline");
    const waited = new Int32Array(new SharedArrayBuffer(4));
    for (const deadline = Date.now() + 2000; readFileSync(cmdline).length === 0 && Date.now() < deadline;) Atomics.wait(waited, 0, 0, 5);
    mkdirSync(join(procRoot, String(id)), { recursive: true });
    for (const file of ["cmdline", "stat"]) writeFileSync(join(procRoot, String(id), file), readFileSync(join("/proc", String(id), file)));
    // Gone from the node's /proc as it ends, as its pid may be given another's.
    started.once("exit", () => rmSync(join(procRoot, String(id)), { recursive: true, force: true }));
    return started;
  };
  const restarted = (id: number) => {
    const file = join(procRoot, String(id), "stat");
    const stat = readFileSync(file, "utf8");
    // Its fields past its name, the third first: its start time is the 22nd.
    const named = stat.lastIndexOf(")") + 1;
    const fields = stat.slice(named + 1).split(" ");
    fields[22 - 3] = String(BigInt(fields[22 - 3] ?? "0") + 1n);
    writeFileSync(file, `${stat.slice(0, named)} ${fields.join(" ")}`);
  };
  return {
    releasesDir,
    containerdDir,
    procRoot,
    runs,
    held,
    statusOf,
    rooted,
    annotate,
    died,
    unchecked,
    installs,
    dirOf,
    bundleOf,
    starts,
    restarted,
    calls: (release) => {
      const log = join(dirOf(release), "calls.jsonl");
      const runs = existsSync(log) ? readFileSync(log, "utf8").split("\n").filter(Boolean).map((line) => JSON.parse(line) as string[]) : [];
      return runs.filter((args) => !args.includes("state") && !args.includes("list"));
    },
  };
}
