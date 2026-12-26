/**
 * The small files of the images a restore reads from the store, read ahead of it: its kernel's
 * state and the metadata of its pages, which runsc reads a file after another, each some round
 * trips to the store, 150 ms each on S3 Standard, before the sandbox runs. The agent reads them
 * all at once as it prepares the restore (./agent.ts), beside the sandbox being found or made for
 * it, and serves each to the restore's checkpoint gofer from the node, at a URL of its own among
 * those the gofer reads by (./gofer-reads.ts). And the last byte of each file of pages, which runsc
 * reads before it loads any, to see that the file is there whole, as it was put: one round trip
 * more for each container restored. Any other read of a file of pages is sent on to the store, by
 * a presigned URL (307), so that the pages go straight to the gofer; and once the restore is
 * resumed its URLs are the store's own (./gofer-reads.ts), which its gofer takes within a second or
 * two, as the ones served here say they expire then (URL_SECONDS), so that a load that goes on
 * for long asks nothing of an agent that may stop meanwhile.
 *
 * Each file is checked against the size and the SHA-256 its manifest records of it before a byte
 * of it is served. A request for one waits for it. One that could not be read ahead, or is not
 * what its manifest says, or is held no more, is read from the store as it is asked for, by a
 * presigned URL, with the request's range and the ETag it asks for, and answered as the store
 * answers: a restore is refused what it would be refused of the store. Files are read ahead only
 * within FILE_BYTES each and HELD_BYTES in all, as they are held on the node's tmpfs, until the
 * restore is resumed or done with.
 *
 * It listens on the agent's pod's address, at any port. A URL's query holds a secret of its
 * restore's own, as a presigned one's holds its signature, which the gofer reads from a file only root reads, and grants the reading of that
 * restore's small files alone, for as long as it is followed. An agent that starts again serves
 * none of the one before's: it signs the restores it follows URLs of the store for every file.
 */
import { randomBytes } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdir, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo, isIPv6 } from "node:net";
import { join } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

import { Effect, Schema, type Scope } from "effect";

import type { S3Bucket, S3Error } from "./s3.ts";

/** The most bytes of a file read ahead. */
export const FILE_BYTES = 32 * 1024 ** 2;

/** The most bytes of files held at once, of every restore. */
export const HELD_BYTES = 128 * 1024 ** 2;

/** How long a URL served here says it lasts, as a presigned one's query does: past two thirds of it, a gofer looks at each read, once a second at most, for the URLs that replace it. */
const URL_SECONDS = 3;

/** How long a URL of the store that a read of pages is sent on to lasts. */
const SENT_ON_SECONDS = 20 * 60;

/** How long the store has to answer what is read from it as it is asked for. */
const PASSED_ON_TIMEOUT_MS = 60_000;

/** A small file of an image a restore reads: its object, and what its manifest says of it. */
export interface EarlyFile {
  readonly key: string;
  readonly bytes: number;
  readonly sha256: string;
}

/** A file of pages of an image a restore reads: its object, its bytes, and the ETag it was put with. */
export interface PagesFile {
  readonly key: string;
  readonly bytes: number;
  readonly etag: string;
}

/** What is read ahead of a restore, each by the path its gofer serves it at: its small files, and the last byte of each file of pages. */
export interface ReadAhead {
  readonly small: Readonly<Record<string, EarlyFile>>;
  readonly pages: Readonly<Record<string, PagesFile>>;
}

/** The small files restores read, read ahead of them, as the module says. */
export interface EarlyReads {
  /** Reads `files` ahead for the restore of the reads `reader`: the URL of each of them it serves, by its path. */
  readonly begin: (reader: string, files: ReadAhead) => Effect.Effect<Readonly<Record<string, string>>>;
  /** The files of the reads `reader` are held on the node no more, as its restore is resumed: what still asks for one is answered from the store. */
  readonly release: (reader: string) => void;
  /** The URLs of the reads `reader` are served no more, as it is followed no more. */
  readonly end: (reader: string) => void;
}

/** The agent could not listen for the reads of its node's restores. */
export class EarlyReadsError extends Schema.TaggedError<EarlyReadsError>()("EarlyReadsError", {
  reason: Schema.String,
}) {
  override get message(): string {
    return `the node agent cannot serve its node's restores the files it reads ahead of them: ${this.reason}`;
  }
}

/** What makeEarlyReads is given: the bucket, what signs a URL of an object for so many seconds (./store-urls.ts), the address it listens on, and its directory on the node's tmpfs. */
export interface EarlyReadsOptions {
  readonly bucket: Pick<S3Bucket, "getFile">;
  readonly presign: (key: string, expiresSeconds: number) => Effect.Effect<string, S3Error>;
  readonly host: string;
  readonly directory: string;
  readonly fileBytes?: number;
  readonly heldBytes?: number;
}

/** A file read ahead: where it is once it is whole, or null where it could not be. */
interface Ahead extends EarlyFile {
  readonly held: Promise<string | null>;
}

/** The restore of one reader, by its URLs' secret. */
interface Reading {
  readonly secret: string;
  readonly directory: string;
  readonly files: ReadonlyMap<string, Ahead>;
  /** Its files of pages, and the last byte of each once it is read: null where the store did not answer with it. */
  readonly pages: ReadonlyMap<string, PagesFile & { readonly last: Promise<Buffer | null> }>;
  /** The bytes it holds of HELD_BYTES. */
  holds: number;
  released: boolean;
}

/** The first and last byte of `size` that `header`, a Range of one range, asks for: null where it asks for none there are. */
export function rangeOf(header: string | undefined, size: number): { readonly start: number; readonly end: number } | null {
  if (header === undefined) return { start: 0, end: size - 1 };
  const [, first = "", last = ""] = /^bytes=(\d+)-(\d*)$/u.exec(header) ?? [];
  if (first === "" || Number(first) >= size) return null;
  const end = last === "" ? size - 1 : Math.min(Number(last), size - 1);
  return end < Number(first) ? null : { start: Number(first), end };
}

/** Serves the small files of restores from the node, read ahead of them, for as long as the scope is open; see the module. */
export const makeEarlyReads = Effect.fnUntraced(function*({ bucket, presign, host, directory, fileBytes = FILE_BYTES, heldBytes = HELD_BYTES }: EarlyReadsOptions): Effect.fn.Return<EarlyReads, EarlyReadsError, Scope.Scope> {
  const scope = yield* Effect.scope;
  const run = Effect.runForkWith(yield* Effect.context<never>());
  const byReader = new Map<string, Reading>();
  const bySecret = new Map<string, Reading>();
  let held = 0;

  /** Answers `request` for `file` as the store does, asked for the same range and version of it. */
  const passOn = async (file: EarlyFile, request: IncomingMessage, response: ServerResponse): Promise<void> => {
    const url = await Effect.runPromise(presign(file.key, PASSED_ON_TIMEOUT_MS / 1000));
    const asked = Object.fromEntries(["range", "if-match"].flatMap((name) => (typeof request.headers[name] === "string" ? [[name, request.headers[name]]] : [])));
    const ended = new AbortController();
    response.on("close", () => ended.abort());
    const answer = await fetch(url, { headers: asked, signal: AbortSignal.any([ended.signal, AbortSignal.timeout(PASSED_ON_TIMEOUT_MS)]) });
    response.writeHead(answer.status, Object.fromEntries(["content-length", "content-range", "content-type", "etag"].flatMap((name) => (answer.headers.has(name) ? [[name, answer.headers.get(name) ?? ""]] : []))));
    if (answer.body === null) return void response.end();
    await pipeline(Readable.fromWeb(answer.body), response);
  };

  /** Answers `request` for the file of pages `pages`: its last byte, of the version read ahead, or where the store has what it asks for. */
  const answerPages = async (pages: PagesFile & { readonly last: Promise<Buffer | null> }, request: IncomingMessage, response: ServerResponse): Promise<void> => {
    const last = pages.bytes - 1;
    const version = request.headers["if-match"];
    if (request.headers.range === `bytes=${last}-${last}` && (version === undefined || version === pages.etag)) {
      const byte = await pages.last;
      if (byte !== null) return void response.writeHead(206, { "content-type": "application/octet-stream", "content-length": 1, "content-range": `bytes ${last}-${last}/${pages.bytes}`, etag: pages.etag }).end(byte);
    }
    response.writeHead(307, { location: await Effect.runPromise(presign(pages.key, SENT_ON_SECONDS)), "content-length": 0 }).end();
  };

  const answer = async (request: IncomingMessage, response: ServerResponse): Promise<void> => {
    const asked = new URL(request.url ?? "/", base);
    const secret = asked.searchParams.get("token") ?? "";
    const named = decodeURIComponent(asked.pathname.slice(1));
    const pages = request.method === "GET" ? bySecret.get(secret)?.pages.get(named) : undefined;
    if (pages !== undefined) return answerPages(pages, request, response);
    const file = bySecret.get(secret)?.files.get(named);
    if (file === undefined || request.method !== "GET") return void response.writeHead(403).end();
    const path = await file.held;
    // Held no more meanwhile, or never whole: the store's.
    if (path === null || bySecret.get(secret)?.released !== false) return passOn(file, request, response);
    const range = rangeOf(request.headers.range, file.bytes);
    if (range === null) return void response.writeHead(416, { "content-range": `bytes */${file.bytes}` }).end();
    const { start, end } = range;
    response.writeHead(request.headers.range === undefined ? 200 : 206, {
      "content-type": "application/octet-stream",
      "content-length": end - start + 1,
      ...(request.headers.range === undefined ? {} : { "content-range": `bytes ${start}-${end}/${file.bytes}` }),
      ...(typeof request.headers["if-match"] === "string" ? { etag: request.headers["if-match"] } : {}),
    });
    await pipeline(createReadStream(path, { start, end }), response);
  };

  const server = createServer((request, response) => {
    answer(request, response).catch((error: unknown) => {
      // Its gofer asks again for what an answer cut short lacks, or one that failed.
      if (response.headersSent) response.destroy();
      else response.writeHead(503).end();
      if (!request.destroyed) run(Effect.logWarning(`the node agent could not answer a restore's read: ${error instanceof Error ? error.message : String(error)}`));
    });
  });
  yield* Effect.acquireRelease(
    Effect.callback<void, EarlyReadsError>((resume) => {
      server.once("error", (error) => resume(Effect.fail(new EarlyReadsError({ reason: error.message }))));
      server.listen(0, host, () => resume(Effect.void));
    }),
    () => Effect.callback<void>((resume) => {
      server.close(() => resume(Effect.void));
      server.closeAllConnections();
    }),
  );
  const { address, port } = server.address() as AddressInfo;
  const base = `http://${isIPv6(address) ? `[${address}]` : address}:${port}`;
  // What an agent that stopped left.
  yield* Effect.promise(() => rm(directory, { recursive: true, force: true }));

  /** Lets go of the files of `reading`. */
  const drop = (reading: Reading): void => {
    if (reading.released) return;
    reading.released = true;
    held -= reading.holds;
    // Once none of them is being written: one written after would be left.
    void Promise.allSettled([...reading.files.values()].map(({ held: whole }) => whole)).then(() => rm(reading.directory, { recursive: true, force: true })).catch(() => {});
  };

  /** The last byte of `pages`, of the version it was put as: null where the store answers with anything else, or not at all. */
  const lastByte = async ({ key, bytes, etag }: PagesFile): Promise<Buffer | null> => {
    const url = await Effect.runPromise(presign(key, PASSED_ON_TIMEOUT_MS / 1000));
    const got = await fetch(url, { headers: { range: `bytes=${bytes - 1}-${bytes - 1}`, "if-match": etag }, signal: AbortSignal.timeout(PASSED_ON_TIMEOUT_MS) });
    const body = Buffer.from(await got.arrayBuffer());
    return got.status === 206 && body.length === 1 && got.headers.get("content-range") === `bytes ${bytes - 1}-${bytes - 1}/${bytes}` ? body : null;
  };

  const begin: EarlyReads["begin"] = (reader, { small, pages }) =>
    Effect.gen(function*() {
      const secret = randomBytes(32).toString("hex");
      const own = join(directory, reader);
      yield* Effect.promise(() => mkdir(own, { recursive: true, mode: 0o700 }));
      let holds = 0;
      const ahead = new Map<string, Ahead>();
      for (const [index, [path, file]] of Object.entries(small).entries()) {
        if (file.bytes === 0 || file.bytes > fileBytes || held + file.bytes > heldBytes) continue;
        held += file.bytes;
        holds += file.bytes;
        const at = join(own, String(index));
        const read = bucket.getFile(file.key, at, file.bytes).pipe(
          Effect.flatMap((got) =>
            got.bytes === file.bytes && got.sha256 === file.sha256
              ? Effect.succeed(at)
              : Effect.as(Effect.logWarning(`the object ${file.key}, read ahead of a restore, is not what its manifest says: the restore is left to the store's own`), null)
          ),
          Effect.catch((error) => Effect.as(Effect.logWarning(`a restore's file could not be read ahead of it, which reads it from the store: ${error.message}`), null)),
        );
        const whole = Promise.withResolvers<string | null>();
        yield* read.pipe(Effect.onExit((exit) => Effect.sync(() => whole.resolve(exit._tag === "Success" ? exit.value : null))), Effect.forkIn(scope));
        ahead.set(path, { ...file, held: whole.promise });
      }
      const ends = new Map(Object.entries(pages).filter(([, { bytes }]) => bytes > 0).map(([path, file]) => [path, { ...file, last: lastByte(file).catch(() => null) }] as const));
      const reading: Reading = { secret, directory: own, files: ahead, pages: ends, holds, released: false };
      byReader.set(reader, reading);
      bySecret.set(secret, reading);
      const expires = `X-Amz-Date=${new Date().toISOString().replace(/[-:]|\.\d{3}/gu, "")}&X-Amz-Expires=${URL_SECONDS}`;
      return Object.fromEntries([...ahead.keys(), ...ends.keys()].map((path) => [path, `${base}/${path.split("/").map(encodeURIComponent).join("/")}?token=${secret}&${expires}`]));
    });

  return {
    begin,
    release: (reader) => {
      const reading = byReader.get(reader);
      if (reading !== undefined) drop(reading);
    },
    end: (reader) => {
      const reading = byReader.get(reader);
      if (reading === undefined) return;
      byReader.delete(reader);
      bySecret.delete(reading.secret);
      drop(reading);
    },
  };
});
