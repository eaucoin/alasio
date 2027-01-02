/**
 * Reads the files of the directories it is given whole, as a process of its own that the node agent
 * starts (./languages.ts), so that a node which pulls the sandboxes' image lazily has them on its
 * disk: a byte of each CHUNK_BYTES of each file, as the snapshotter fetches a layer's files by chunks
 * no larger. A process of its own, as each read waits on a registry, in one of libuv's threads, which
 * the agent's own files wait for too. Exits with 1 where a file could not be read, having read the rest.
 */
import { open, readdir } from "node:fs/promises";
import { join } from "node:path";

/** The most of a file an eStargz layer keeps in a chunk, as buildkit makes one. */
export const CHUNK_BYTES = 4 * 1024 * 1024;

/** How many files are read at once. */
export const READS_AT_ONCE = 16;

/** The regular files under `directory`, one after another, no link followed. */
export async function* filesUnder(directory: string): AsyncGenerator<string> {
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) yield* filesUnder(path);
    else if (entry.isFile()) yield path;
  }
}

/** Reads the files under each of `directories` as the module says: how many it read, and why each it could not failed. */
export async function readWhole(directories: readonly string[], atOnce = READS_AT_ONCE): Promise<{ readonly files: number; readonly failures: readonly string[] }> {
  let files = 0;
  const failures: string[] = [];
  const failed = (path: string, cause: unknown) => failures.push(`${path}: ${cause instanceof Error ? cause.message : String(cause)}`);
  for (const directory of directories) {
    const paths = filesUnder(directory);
    const reader = async () => {
      const byte = Buffer.alloc(1);
      for (;;) {
        const next = await paths.next().catch((cause: unknown) => {
          failed(directory, cause);
          return { done: true, value: undefined } as const;
        });
        if (next.done === true) return;
        try {
          const file = await open(next.value);
          try {
            const { size } = await file.stat();
            for (let at = 0; at < size; at += CHUNK_BYTES) await file.read(byte, 0, 1, at);
          } finally {
            await file.close();
          }
          files += 1;
        } catch (cause) {
          failed(next.value, cause);
        }
      }
    };
    await Promise.all(Array.from({ length: atOnce }, reader));
  }
  return { files, failures };
}

/** Reads each of `directories` whole, says how many files it read, and why any could not be. */
export async function readLayers(directories: readonly string[]): Promise<void> {
  const { files, failures } = await readWhole(directories);
  console.log(`${files}`);
  if (failures.length > 0) console.error(`${failures.length} could not be read, the first ${failures[0]}`);
  process.exitCode = failures.length > 0 ? 1 : 0;
}
