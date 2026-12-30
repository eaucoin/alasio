/**
 * Lazy pulling on the nodes alasio makes: stargz-snapshotter's own daemon,
 * containerd-stargz-grpc, beside k3s's containerd, as its snapshotter, under a name of
 * its own (SNAPSHOTTER), as k3s always registers its builtin `stargz`. An eStargz layer
 * is mounted from the registry as it is read, each file kept once it was; any other layer
 * is pulled whole, as overlayfs would. The daemon fetches nothing else of it: which layers a
 * node has whole, and which only while sessions use them, is the node agent's
 * (../../../src/node-agent/languages.ts).
 *
 * The daemon, not k3s's builtin plugin: k3s's containerd dies with k3s, and the builtin
 * plugin's mounts with it, so every lazily pulled pod would stop at each restart of k3s,
 * which alasio makes whenever the node's files change. The daemon's FUSE manager keeps the
 * mounts through a restart of k3s and of the daemon alike, as proven in CI.
 *
 * The daemon reads layers from the registries itself: from each image's own registry, and
 * through the node's mirrors (`registries`) that it can reach as they are, a host and a
 * port, plain HTTP where the mirror is, no path rewritten. It takes no registry's login,
 * as alasio's registries ask for none; an image it cannot read lazily is pulled whole.
 */
import type { Registries } from "./k3s.ts";

/** The snapshotter's name, which containerd's CRI pulls with. */
export const SNAPSHOTTER = "alasio-stargz";
/** Where the daemon keeps its snapshots and caches. */
export const STARGZ_ROOT = "/var/lib/containerd-stargz-grpc";
/** The daemon's socket, which containerd reaches it at. */
export const STARGZ_SOCKET = "/run/containerd-stargz-grpc/containerd-stargz-grpc.sock";
/** The daemon's configuration. */
export const STARGZ_CONFIG = "/etc/containerd-stargz-grpc/config.toml";
/**
 * How much garbage Go lets the heap of the daemon and of its FUSE manager, which inherits its
 * environment, gather between collections, as a percentage of what lives on it (GOGC): half,
 * not Go's default of as much again. No limit in bytes (GOMEMLIMIT): what lives on the
 * manager's heap grows with the files the node's pods have opened, about 45 MB of its own and
 * more for each image and each language in use, and past a limit Go collects without pause. At
 * 128 MiB, a Go session, whose toolchain opens thousands of files, had the manager spend more
 * than half of the machine's busy time collecting, and each `go list` took seconds.
 */
export const STARGZ_GOGC = "50";
/**
 * The socket of the daemon's FUSE manager, which serves the layers it mounts. The daemon
 * starts a manager only where no socket is there, and mounts its snapshots' layers again
 * only through one it started; one kept is taken to keep its mounts.
 */
export const FUSE_MANAGER_SOCKET = "/run/containerd-stargz-grpc/fuse-manager.sock";
/**
 * The FUSE manager's record of the layers it mounted, which a manager stopped removes, and
 * one killed leaves. A manager started anew mounts what it records again as the daemon
 * starts it; the daemon then unmounts each of its snapshots' layers and mounts it again
 * through the manager, which skips each it mounted itself, so each is left with nothing
 * mounted (stargz-snapshotter's restoreFuseInfo and restoreRemoteSnapshot).
 */
export const FUSE_MANAGER_STORE = `${STARGZ_ROOT}/fusestore.db`;
/** The daemon's executables, as its release has them: the daemon and its FUSE manager. */
export const STARGZ_EXECUTABLES = ["containerd-stargz-grpc", "stargz-fuse-manager"] as const;

/** `value` as a TOML string, quoted. */
const tomlString = (value: string): string => JSON.stringify(value);

/**
 * How much of a layer the daemon asks a registry for at once, as a file is read: 1 MiB. At the daemon's default, 50 kB, the sessions' 2.1 GiB agent
 * image, pulled lazily, was fetched whole in the background in 17 min on a runner's host,
 * and had not been in 30 min in Docker, its sessions reading from the registry all that
 * while, and its files read whole 5 min on took 611 to 1168 s; at 1 MiB, fetched whole in 8
 * and 5 min, its files read in 186 to 413 s, its pull as quick (2 to 3 s) and a pull beside
 * it no slower. 4 MiB read slower than 1 MiB.
 */
const CHUNK_BYTES = 1024 * 1024;

/**
 * How much of a file the daemon holds in memory at once as it merges the file's chunks into one
 * backing file for FUSE passthrough: 32 MiB, not the daemon's default of 400 MB.
 */
const MERGE_BUFFER_BYTES = 32 * 1024 * 1024;

/**
 * The daemon's configuration on a node pulling through `registries`: no background fetch, which
 * would fetch every layer whole, the languages no session of the node uses among them, most of
 * the image; what it reads in chunks of CHUNK_BYTES; one range at a time in each request it makes of a
 * registry; its FUSE manager on, which keeps its mounts; and each mirror it can reach as it
 * is, ahead of the registry itself, which it reads last. Pure, for tests.
 *
 * One range at a time, as ghcr.io's blobs answer a request of more than one range with 501
 * Not Implemented (pkg-containers.githubusercontent.com, which its blobs redirect to), which
 * the daemon neither retries nor falls back from (it falls back on 400 alone, as gcr.io
 * answers). A file read with some of its chunks fetched already and others not asks for those others at once, in ranges apart: refused so, the read
 * failed with EIO in the pod, as a 9.0.0 workspace-mount's of its juicefs did in CI. Asked for
 * as one range covering them, it reads again what was fetched between them, no more.
 *
 * With `passthrough`, a file opened through a mount is merged once into a backing file of the
 * daemon's, which the kernel then reads itself (FUSE passthrough, Linux 6.9 on): no round trip
 * through the daemon for each read, and one copy of the file in the page cache, not two; its first
 * open on the node pays the merge, which a bind pays only for bayma's own executable, as bayma
 * looks at a runtime's files only as a session of it first needs them. The setting is the
 * daemon's as it mounts a layer: a layer mounted before keeps how it was mounted.
 */
export function stargzConfig(registries: Registries | undefined, passthrough: boolean): string {
  const mirrors = Object.entries(registries?.mirrors ?? {})
    // `*` stands for every registry, which the daemon has no way to say.
    .filter(([host, { rewrite }]) => host !== "*" && rewrite === undefined)
    .flatMap(([host, { endpoint }]) => {
      const reached = endpoint.map((url) => new URL(url)).filter(({ pathname }) => pathname === "/" || pathname === "");
      return reached.length === 0 ? [] : [[host, reached] as const];
    });
  return [
    "# stargz-snapshotter's daemon on a node alasio makes: alasio writes this file.",
    "no_background_fetch = true",
    "",
    "[blob]",
    "force_single_range_mode = true",
    `chunk_size = ${CHUNK_BYTES}`,
    "",
    "[fuse_manager]",
    "enable = true",
    `address = ${tomlString(FUSE_MANAGER_SOCKET)}`,
    `path = ${tomlString("/usr/local/bin/stargz-fuse-manager")}`,
    ...(passthrough ? ["", "[fuse]", "passthrough = true", `merge_buffer_size = ${MERGE_BUFFER_BYTES}`] : []),
    ...mirrors.flatMap(([host, reached]) =>
      reached.flatMap((url) => [
        "",
        `[[resolver.host.${tomlString(host)}.mirrors]]`,
        `host = ${tomlString(url.host)}`,
        ...(url.protocol === "http:" ? ["insecure = true"] : []),
      ])
    ),
    "",
  ].join("\n");
}
