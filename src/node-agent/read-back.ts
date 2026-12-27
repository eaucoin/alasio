/**
 * What a thawed sandbox's reclaim moved to the swap (./reclaim.ts), read back into memory from the
 * moment it is thawed, while its session's model thinks, ahead of what the session does next.
 *
 * Left to come back as it is touched, each page a program finds on the disk is a read it waits
 * for, one after another, which has a disk give a fraction of what it can: a session that went over
 * all of its 1.2 GiB waited 10 s, where the disk gives as much in 2.5 s to READERS that ask at once.
 *
 * All of a sandbox's application memory is one file in memory, its Sentry's MemoryFile, a memfd its
 * process holds open. Reading it through the process's own descriptor (/proc/<pid>/fd) has the
 * kernel bring in what of it is on the swap, counted to the sandbox's cgroup as it was, and leaves
 * its holes holes: nothing is written, and nothing the sandbox does waits on it. Read a PIECE at a
 * time by a process each, as the agent's own reads of files share few threads.
 */
import { execFile } from "node:child_process";
import { readdir, readFile, readlink, stat } from "node:fs/promises";
import { join } from "node:path";

import { numberIn } from "./memory.ts";

/** How many read at once: as many as a disk of a virtual machine's gives all it can to. */
const READERS = 4;
/** How much one reads before it looks whether anything is left to. */
const PIECE = 32 * 1024 ** 2;
/** What of a sandbox may stay on the swap, as its Sentry's own memory, which is no part of its MemoryFile. */
const LEFT = 1024 ** 2;

/** The name runsc gives a sandbox's MemoryFile, as a link to a descriptor of it reads. */
const MEMORY_FILE = "/memfd:runsc-memory (deleted)";

/** The sandbox's MemoryFile, through a descriptor of a process in the cgroup at `cgroup` or one under it, as `proc` says them; null where there is none. */
export async function memoryFileOf(cgroup: string, proc: string): Promise<string | null> {
  const children = (await readdir(cgroup, { withFileTypes: true }).catch(() => [])).filter((entry) => entry.isDirectory()).map(({ name }) => join(cgroup, name));
  for (const dir of [cgroup, ...children]) {
    const pids = (await readFile(join(dir, "cgroup.procs"), "utf8").catch(() => "")).split("\n").filter(Boolean);
    for (const pid of pids) {
      const descriptors = join(proc, pid, "fd");
      for (const fd of await readdir(descriptors).catch(() => [] as string[])) {
        if ((await readlink(join(descriptors, fd)).catch(() => null)) === MEMORY_FILE) return join(descriptors, fd);
      }
    }
  }
  return null;
}

/** Reads `bytes` of the file at `path` from `at`, keeping none of it. */
export const readPiece = (path: string, at: number, bytes: number, signal: AbortSignal): Promise<void> =>
  new Promise((resolve, reject) => {
    execFile("dd", [`if=${path}`, "of=/dev/null", "bs=1M", "iflag=skip_bytes,count_bytes", `skip=${at}`, `count=${bytes}`, "status=none"], { signal }, (error) => (error === null ? resolve() : reject(error)));
  });

/** What readBack is given: the cgroup roots of its pod and of its sandbox, the node's processes, what stops it, and, for a test, how a piece is read. */
export interface ReadBackOptions {
  readonly slice: string;
  readonly scope: string;
  readonly proc: string;
  readonly signal: AbortSignal;
  readonly read?: typeof readPiece;
}

/** Reads what the swap holds of a sandbox back, as the module says, until none is left, all of its MemoryFile was read, or it is stopped: how much came back, in bytes. */
export async function readBack({ slice, scope, proc, signal, read = readPiece }: ReadBackOptions): Promise<number> {
  const swapped = async () => (await numberIn(join(slice, "memory.swap.current"))) ?? 0;
  const before = await swapped();
  if (before <= LEFT) return 0;
  const file = await memoryFileOf(scope, proc);
  if (file === null) return 0;
  const { size } = await stat(file);
  let next = 0;
  const reader = async () => {
    while (next < size && !signal.aborted) {
      const at = next;
      next += PIECE;
      await read(file, at, Math.min(PIECE, size - at), signal);
      if ((await swapped()) <= LEFT) return;
    }
  };
  await Promise.all(Array.from({ length: READERS }, reader)).catch((error: unknown) => {
    if (!signal.aborted) throw error;
  });
  return Math.max(0, before - (await swapped()));
}
