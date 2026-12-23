/**
 * What a reclaim of a frozen sandbox (./freeze.ts reclaim) reads of its node before it opens
 * anything: that zswap is on, that alasio's swap (cli/src/cluster/zswap.ts) is the only swap
 * on, over a loop device by direct I/O, that no crash kernel is loaded, and that the effective zswap writeback of each cgroup
 * it opens is off, as a cgroup's is where it or any cgroup above it says 0 (the kernel's
 * hierarchical writeback, 6.11 on, which alasio's swap refuses a kernel without). Any of it
 * not so, nothing is opened, and the reclaim is refused, saying why.
 */
import { execFile } from "node:child_process";
import { readdir, readFile, stat } from "node:fs/promises";
import { join } from "node:path";

/** alasio's swap's device-mapper name. */
export const SWAP_NAME = "alasio-swap";
/** Its mapping's uuid, as the swap's script makes it (cli/src/cluster/zswap-script.ts): a plain crypt mapping's. */
export const SWAP_UUID = `CRYPT-PLAIN-${SWAP_NAME}`;

/** How much a reclaim asks the kernel to take of a sandbox at a time, its pod's lock let go between, so a thaw waits for one at most. */
export const RECLAIM_CHUNK_BYTES = 64 * 1024 ** 2;

/** How many chunks in a row the kernel may take next to none of (EAGAIN) before a reclaim stops, partial. */
export const RECLAIM_SHORT_CHUNKS = 3;
/** The part of a chunk it took less of than asked, at least, which the kernel moved into zswap for it not to count among those. */
export const RECLAIM_SHORT_PART = 1 / 4;

/**
 * How long the kernel may take over one chunk before it is stopped, and the reclaim with it: many times what a chunk of pages
 * zswap can hold takes. Of pages it cannot, as random ones, the kernel compresses the same ones over and over, for minutes a
 * chunk, a processor busy the while, and moves next to none.
 */
export const RECLAIM_CHUNK_MS = 5_000;

/**
 * Asks the kernel to take `bytes` of the cgroup whose memory.reclaim is at `path`, until `signal` stops it: written by a process
 * of its own, as the kernel gives a write up only as its writer is killed. Fails with the code EAGAIN where it took less.
 */
export const askReclaim = (path: string, bytes: number, signal: AbortSignal): Promise<void> =>
  new Promise((resolve, reject) => {
    const asking = execFile("dd", [`of=${path}`, "status=none"], { env: { ...process.env, LC_ALL: "C" }, signal, killSignal: "SIGKILL" }, (error, _stdout, stderr) => {
      if (error === null) return resolve();
      reject(/Resource temporarily unavailable/u.test(stderr) ? Object.assign(new Error(stderr.trim()), { code: "EAGAIN" }) : new Error(stderr.trim() || error.message));
    });
    asking.stdin?.on("error", () => undefined);
    asking.stdin?.end(String(bytes));
  });

/** A file's text, trimmed, or null. */
const text = (path: string): Promise<string | null> => readFile(path, "utf8").then((read) => read.trim(), () => null);

/** A device's major:minor, as Linux packs them in a stat's rdev. */
export const majorMinor = (rdev: number): string => {
  const value = BigInt(rdev);
  const major = ((value >> 8n) & 0xfffn) | ((value >> 32n) & ~0xfffn);
  const minor = (value & 0xffn) | ((value >> 12n) & ~0xffn);
  return `${major}:${minor}`;
};

/** alasio's swap's mapping on the node at `nodeRoot`: its major:minor and the loop devices under it; null where it is not mapped. */
export async function swapMapping(nodeRoot: string): Promise<{ readonly device: string; readonly uuid: string | null; readonly loops: readonly string[] } | null> {
  const blocks = join(nodeRoot, "sys", "block");
  for (const name of (await readdir(blocks).catch(() => [] as string[])).filter((each) => each.startsWith("dm-"))) {
    if ((await text(join(blocks, name, "dm", "name"))) !== SWAP_NAME) continue;
    const device = await text(join(blocks, name, "dev"));
    if (device === null) return null;
    return { device, uuid: await text(join(blocks, name, "dm", "uuid")), loops: await readdir(join(blocks, name, "slaves")).catch(() => []) };
  }
  return null;
}

/** The major:minor of the block device at `path`, null where it is none. */
export const blockDevice = (path: string): Promise<string | null> => stat(path).then((read) => (read.isBlockDevice() ? majorMinor(read.rdev) : null), () => null);

/**
 * Why the node at `nodeRoot` is not one to reclaim to, as the module says; null where it is: zswap on, alasio's swap the
 * only swap on, by its major:minor (as `deviceOf` reads a device's), and each loop under it by direct I/O.
 */
export async function swapRefusal(nodeRoot: string, deviceOf: (path: string) => Promise<string | null> = blockDevice): Promise<string | null> {
  if ((await text(join(nodeRoot, "sys", "module", "zswap", "parameters", "enabled"))) !== "Y") return "zswap is not on";
  // A crash kernel loaded since the swap's start, whose dump would hold zswap's pool, in the clear.
  if ((await text(join(nodeRoot, "sys", "kernel", "kexec_crash_loaded"))) === "1") return "a crash kernel is loaded, whose dump would hold what zswap holds";
  const mapping = await swapMapping(nodeRoot);
  if (mapping === null) return `alasio's swap (${SWAP_NAME}) is not mapped`;
  if (mapping.uuid !== SWAP_UUID) return `the mapping named ${SWAP_NAME} is not alasio's encrypted one: its uuid is ${mapping.uuid ?? "none"}, not ${SWAP_UUID}`;
  const swaps = ((await text(join(nodeRoot, "proc", "swaps"))) ?? "").split("\n").slice(1).map((line) => line.split(/\s+/u)[0] ?? "").filter(Boolean);
  if (swaps.length === 0) return "no swap is on";
  for (const swap of swaps) {
    const device = await deviceOf(join(nodeRoot, swap));
    if (device !== mapping.device) return `another swap is on, ${swap}, whose pages may be written in the clear`;
  }
  if (mapping.loops.length === 0) return "alasio's swap is over no loop device";
  for (const loop of mapping.loops) {
    if ((await text(join(nodeRoot, "sys", "block", loop, "loop", "dio"))) !== "1") return `${loop}, under alasio's swap, does not do direct I/O`;
  }
  return null;
}

/**
 * Whether the cgroup `path`, under the cgroup root `cgroups`, writes nothing back from zswap to a swap device: it, or a
 * cgroup above it, says memory.zswap.writeback 0, as the kernel's hierarchical writeback holds of it.
 */
export async function writebackOff(cgroups: string, path: string): Promise<boolean> {
  const parts = path.split("/").filter(Boolean);
  for (let depth = 1; depth <= parts.length; depth += 1) {
    if ((await text(join(cgroups, ...parts.slice(0, depth), "memory.zswap.writeback"))) === "0") return true;
  }
  return false;
}

/** The value of `key` in a cgroup's memory.stat `stat`, or 0. */
export const statValue = (stat: string | null, key: string): number => Number(new RegExp(`^${key} ([0-9]+)$`, "mu").exec(stat ?? "")?.[1] ?? 0);
