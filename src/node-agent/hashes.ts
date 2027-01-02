/**
 * What hashAhead (./agent.ts) runs in a process of its own, one for the agent at a time (hasher): each file it is asked of,
 * `{ id, path }`, read once from its start into a buffer of CHUNK_BYTES of its own, used again for each read, so a hash holds
 * that buffer and no more however large its file; its SHA-256 updated as it is; how far it has read sent every
 * PROGRESS_BYTES, and at its end the SHA-256, in hex; or why it failed. The files it is asked of at once are read at once,
 * each in turn of reads. It ends as the agent lets go of it.
 */
import { createHash } from "node:crypto";
import { open } from "node:fs/promises";

/** How often a hash ahead of an upload says how far it has read: 8 MiB, a quarter of a part (./names.ts SNAPSHOT_PART_BYTES). */
const PROGRESS_BYTES = 8 * 1024 ** 2;
/** What a hash ahead reads at a time, into one buffer it keeps: 1 MiB. */
const CHUNK_BYTES = 1024 ** 2;

/** A file's hash as its process says it: how far it has read, and at its end the SHA-256, or why there is none. */
export interface HashSaid {
  readonly id: number;
  readonly read: number;
  readonly sha256?: string;
  readonly error?: string;
}

const say = (said: HashSaid) => process.send?.(said);

async function hashFile(id: number, path: string): Promise<void> {
  let read = 0;
  try {
    await using file = await open(path, "r");
    const buffer = Buffer.allocUnsafeSlow(CHUNK_BYTES);
    const hash = createHash("sha256");
    for (let told = 0;;) {
      const { bytesRead } = await file.read(buffer, 0, buffer.length, read);
      if (bytesRead === 0) break;
      hash.update(buffer.subarray(0, bytesRead));
      read += bytesRead;
      if (read - told >= PROGRESS_BYTES) {
        told = read;
        say({ id, read });
      }
    }
    say({ id, read, sha256: hash.digest("hex") });
  } catch (cause) {
    say({ id, read, error: cause instanceof Error ? cause.message : String(cause) });
  }
}

process.on("disconnect", () => process.exit(0));
process.on("message", ({ id, path }: { readonly id: number; readonly path: string }) => void hashFile(id, path));
