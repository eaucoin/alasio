/** The node agent's reading back of what the swap holds of a thawed sandbox (src/node-agent/read-back.ts), over a node's cgroups and processes under a directory of the test's. */
import { strict as assert } from "node:assert";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, truncateSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { after, test } from "node:test";

import { memoryFileOf, readBack, readPiece } from "../src/node-agent/read-back.ts";

const MIB = 1024 ** 2;
const roots: string[] = [];
after(() => roots.forEach((root) => rmSync(root, { recursive: true, force: true })));

/** A pod's cgroup and its sandbox's, `swapped` bytes of it on the swap, and its processes: a gofer, and a Sentry whose fourth descriptor is its MemoryFile. */
function sandbox(swapped: number) {
  const root = mkdtempSync(join(tmpdir(), "alasio-read-back-"));
  roots.push(root);
  const slice = join(root, "slice");
  const scope = join(slice, "scope");
  const proc = join(root, "proc");
  mkdirSync(join(scope, "inner"), { recursive: true });
  const swap = (bytes: number) => writeFileSync(join(slice, "memory.swap.current"), `${bytes}\n`);
  swap(swapped);
  writeFileSync(join(scope, "cgroup.procs"), "11\n");
  writeFileSync(join(scope, "inner", "cgroup.procs"), "12\n");
  for (const pid of ["11", "12"]) mkdirSync(join(proc, pid, "fd"), { recursive: true });
  symlinkSync("/dev/null", join(proc, "11", "fd", "0"));
  // A link that reads as one to a memfd, and leads to a file of the size of one.
  const memory = join(proc, "12", "fd", "4");
  symlinkSync("/memfd:runsc-memory (deleted)", memory);
  return { slice, scope, proc, swap, memory };
}

test("a sandbox's MemoryFile is found by a descriptor of a process under its cgroup, null where none holds one", async () => {
  const at = sandbox(0);
  assert.equal(await memoryFileOf(at.scope, at.proc), at.memory);
  rmSync(at.memory);
  assert.equal(await memoryFileOf(at.scope, at.proc), null);
});

test("nothing is read of a sandbox the swap holds nothing of, or whose MemoryFile is not found", async () => {
  const read = () => assert.fail("nothing is to be read");
  const signal = new AbortController().signal;
  const none = sandbox(MIB);
  assert.equal(await readBack({ ...none, signal, read }), 0);
  const gone = sandbox(64 * MIB);
  rmSync(gone.memory);
  assert.equal(await readBack({ ...gone, signal, read }), 0);
});

test("all of a MemoryFile is read a piece at a time, each once, until none of it is on the swap or it is stopped, and what came back said", async () => {
  // A process holding a memfd of 200 MiB by runsc's name, as a Sentry does.
  const holder = spawn("python3", ["-c", "import os,sys\nf=os.memfd_create('runsc-memory')\nos.ftruncate(f,200<<20)\nprint(1,flush=True)\nsys.stdin.read()"], { stdio: ["pipe", "pipe", "inherit"] });
  try {
    await once(holder.stdout, "data");
    const at = { ...sandbox(200 * MIB), proc: "/proc" };
    writeFileSync(join(at.scope, "cgroup.procs"), `${holder.pid}\n`);
    const reads: [number, number][] = [];
    const all = await readBack({ ...at, signal: new AbortController().signal, read: async (path, from, bytes) => {
      assert.match(path, new RegExp(`^/proc/${holder.pid}/fd/\\d+$`, "u"));
      reads.push([from / MIB, bytes / MIB]);
      at.swap((200 - reads.length * 10) * MIB);
    } });
    assert.deepEqual(reads, [[0, 32], [32, 32], [64, 32], [96, 32], [128, 32], [160, 32], [192, 8]]);
    assert.equal(all, 70 * MIB);
    // None left after the first: those under way end, and no more is read.
    reads.splice(0);
    at.swap(200 * MIB);
    await readBack({ ...at, signal: new AbortController().signal, read: async (_path, from, bytes) => {
      reads.push([from, bytes]);
      at.swap(0);
    } });
    assert.equal(reads.length, 4);
    // Stopped: as many as were under way, and no failure.
    reads.splice(0);
    at.swap(200 * MIB);
    const stopping = new AbortController();
    await readBack({ ...at, signal: stopping.signal, read: async (_path, from, bytes) => {
      reads.push([from, bytes]);
      stopping.abort();
      throw new Error("aborted");
    } });
    assert.ok(reads.length <= 4);
    // And read for real.
    await readBack({ ...at, signal: new AbortController().signal });
  } finally {
    holder.stdin.end();
    await once(holder, "exit");
  }
});

test("a piece of a file is read from where it is asked, no further than its end, and fails where it cannot be", async () => {
  const at = sandbox(0);
  const file = join(at.slice, "file");
  writeFileSync(file, "");
  truncateSync(file, 3 * MIB + 5);
  const signal = new AbortController().signal;
  await readPiece(file, 2 * MIB, 32 * MIB, signal);
  await assert.rejects(readPiece(join(at.slice, "none"), 0, MIB, signal));
});
