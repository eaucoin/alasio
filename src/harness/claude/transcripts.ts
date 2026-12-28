/**
 * Claude Code's local transcripts, kept whole against the Neon store.
 *
 * Claude Code works from JSONL files under its home
 * (`<CLAUDE_CONFIG_DIR>/projects/<projectKey>/<sessionId>.jsonl`, subagents
 * under `<sessionId>/subagents/`); the SDK mirrors every write to the store,
 * which is the durable copy. Two things keep the two in step:
 *
 * - `ensureLocalTranscript` writes a transcript back from the store before a
 *   resume, if the local file is gone.
 * - `adoptTranscripts` runs as a harness pool's pod's host is let go of, its
 *   transcripts going with its pod (Harness.mirror): a session the store has
 *   never seen is imported whole; one it has is reconciled, adding any entry the
 *   best-effort mirror dropped or never saw, matched so nothing is duplicated.
 *
 * Claude Code only ever adds to a transcript, so how far each was known to be stored is kept
 * beside it in the store (NeonSessionStore.reconciledOf), and a reconcile reads and matches
 * what was written since alone: a long session's takes as long as its last turns, not as its
 * whole history.
 */
import { importSessionToStore, type SessionKey, type SessionStoreEntry } from "@anthropic-ai/claude-agent-sdk";
import { createHash } from "node:crypto";
import { createReadStream, existsSync, mkdirSync, readdirSync, renameSync, writeFileSync } from "node:fs";
import { open, stat } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { Effect, Schema } from "effect";

import { withLogScope } from "../../shared/log.ts";
import { entryDigest, type NeonSessionStore, type Reconciled } from "./session-store.ts";

const LOG_SCOPE = "claude-transcripts";

/** A transcript could not be written back from the store. */
export class TranscriptRestoreError extends Schema.TaggedError<TranscriptRestoreError>()("TranscriptRestoreError", {
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return this.cause instanceof Error ? this.cause.message : String(this.cause);
  }
}

/** Claude Code's transcripts could not be brought into the store. */
export class TranscriptAdoptionError extends Schema.TaggedError<TranscriptAdoptionError>()("TranscriptAdoptionError", {
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return this.cause instanceof Error ? this.cause.message : String(this.cause);
  }
}

/** A Claude session alasio points at, and the directory it runs in. */
export interface AdoptedSession {
  readonly sessionId: string;
  readonly workingDirectory: string;
}

/** The sessions adoptTranscripts brings into the store. */
export interface AdoptTranscriptsOptions {
  readonly store: NeonSessionStore;
  readonly sessions: readonly AdoptedSession[];
}

/** One of a session's local transcripts: the main one (no subpath) or a subagent's, and its file. */
interface LocalTranscript {
  readonly subpath: string | undefined;
  readonly path: string;
}

/**
 * The most entries, and about the most characters of their JSON, a reconcile appends at once:
 * those the SDK's importSessionToStore appends at once, by default.
 */
const APPEND_ENTRIES = 500;
const APPEND_LENGTH = 1 << 20;

/** The bytes of a transcript, the last known to be stored, that tell it from another written in its place. */
const TAIL_BYTES = 4096;

const NEWLINE = 0x0a;

/**
 * Claude Code's home, as the SDK resolves it: from this process's
 * environment, which the SDK's own session helpers read too.
 */
function claudeHome(): string {
  return process.env["CLAUDE_CONFIG_DIR"]?.trim() || join(process.env["HOME"] || homedir(), ".claude");
}

function transcriptPath(home: string, projectKey: string, sessionId: string, subpath?: string): string {
  return subpath
    ? join(home, "projects", projectKey, sessionId, `${subpath}.jsonl`)
    : join(home, "projects", projectKey, `${sessionId}.jsonl`);
}

function writeAtomically(path: string, content: string): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(`${path}.alasio-tmp`, content, { mode: 0o600 });
  renameSync(`${path}.alasio-tmp`, path);
}

const jsonl = (entries: readonly SessionStoreEntry[]): string => entries.map((entry) => JSON.stringify(entry)).join("\n") + "\n";

/** The digest of the last bytes of a transcript's first `bytes`, or none where it is shorter. */
async function tailOf(path: string, bytes: number): Promise<string | null> {
  const file = await open(path);
  try {
    const length = Math.min(bytes, TAIL_BYTES);
    const { bytesRead, buffer } = await file.read(Buffer.alloc(length), 0, length, bytes - length);
    return bytesRead < length ? null : createHash("sha256").update(buffer).digest("hex");
  } finally {
    await file.close();
  }
}

/** Records that a transcript's first `bytes` bytes are stored, in its entries up to `seq`. */
async function recordStored(store: Pick<NeonSessionStore, "recordReconciled">, key: SessionKey, path: string, bytes: number, seq: number): Promise<void> {
  const tail = await tailOf(path, bytes);
  if (tail !== null) await store.recordReconciled(key, { bytes, tail, seq });
}

/** What ensureLocalTranscript asks of the store. */
export type StoredTranscripts = Pick<NeonSessionStore, "projectKeyOf" | "listSubkeys" | "load" | "lastSeqOf" | "recordReconciled">;

/** A session's subagent transcripts and then its main one, as the store holds them, written here. */
async function writeBack(store: StoredTranscripts, home: string, projectKey: string, sessionId: string): Promise<void> {
  /** Writes one, which is stored whole then: up to the entries there were before it was read. */
  const write = async (key: SessionKey, path: string, entries: readonly SessionStoreEntry[], seq: number) => {
    const content = jsonl(entries);
    writeAtomically(path, content);
    await recordStored(store, key, path, Buffer.byteLength(content), seq);
  };
  const session = { projectKey, sessionId };
  for (const subpath of await store.listSubkeys(session)) {
    const key = { ...session, subpath };
    const seq = await store.lastSeqOf(key);
    const entries = (await store.load(key)) ?? [];
    const metadata = entries.filter((entry) => entry.type === "agent_metadata");
    const transcript = entries.filter((entry) => entry.type !== "agent_metadata");
    const path = transcriptPath(home, projectKey, sessionId, subpath);
    if (transcript.length > 0) await write(key, path, transcript, seq);
    const latest = metadata.at(-1);
    if (latest !== undefined) {
      const { type: _type, ...rest } = latest;
      writeAtomically(path.replace(/\.jsonl$/u, ".meta.json"), JSON.stringify(rest));
    }
  }
  // The main transcript last: its presence is what marks the copy complete.
  const seq = await store.lastSeqOf(session);
  await write(session, transcriptPath(home, projectKey, sessionId), (await store.load(session)) ?? [], seq);
}

/** What the store answers, or the work of writing a transcript back, failing as it failed. */
const restoring = <A>(work: () => Promise<A>): Effect.Effect<A, TranscriptRestoreError> =>
  Effect.tryPromise({ try: work, catch: (cause) => new TranscriptRestoreError({ cause }) });

/**
 * Writes a session's transcript back from the store if its local copy is
 * missing, as the SDK itself lays out a transcript it restores: the main
 * JSONL, each subagent's JSONL, and a subagent's metadata beside it.
 * Succeeds with whether the transcript is present locally afterwards.
 */
export const ensureLocalTranscript = Effect.fnUntraced(function*(
  store: StoredTranscripts,
  sessionId: string,
): Effect.fn.Return<boolean, TranscriptRestoreError> {
  const projectKey = yield* restoring(() => store.projectKeyOf(sessionId));
  if (!projectKey) return false;
  const home = claudeHome();
  if (existsSync(transcriptPath(home, projectKey, sessionId))) return true;
  yield* restoring(() => writeBack(store, home, projectKey, sessionId));
  yield* Effect.logInfo(`wrote transcript ${sessionId} back from the store`);
  return true;
}, withLogScope(LOG_SCOPE));

/** A transcript's line: its entry, none where it is blank or torn, its length, and where it ends in the file, its newline with it. */
interface TranscriptLine {
  readonly entry: SessionStoreEntry | null;
  readonly length: number;
  readonly end: number;
}

/**
 * A local transcript's lines from its byte `start` on, each as Claude Code wrote it: read a
 * line at a time, as a long session's transcript runs to hundreds of MB, and a chunk of the
 * file read only once the lines of the one before have been taken. Not through readline,
 * whose lines read ahead of a consumer that waits, as one appending to the store does, until
 * a thousand of them are held: of a tool's output, tens of MB.
 */
async function* readJsonl(path: string, start: number): AsyncGenerator<TranscriptLine> {
  const parsed = (line: Buffer): SessionStoreEntry | null => {
    const text = line.toString("utf8");
    if (!text.trim()) return null;
    try {
      return JSON.parse(text);
    } catch {
      // A torn last line from a crash: Claude Code ignores it too.
      return null;
    }
  };
  // The line read so far, of the chunks it spans, and where the last whole one ended.
  let pieces: Buffer[] = [];
  let ended = start;
  for await (const chunk of createReadStream(path, { start }) as AsyncIterable<Buffer>) {
    let from = 0;
    for (let newline = chunk.indexOf(NEWLINE); newline !== -1; newline = chunk.indexOf(NEWLINE, from)) {
      pieces.push(chunk.subarray(from, newline));
      const line = Buffer.concat(pieces);
      pieces = [];
      from = newline + 1;
      ended += line.length + 1;
      yield { entry: parsed(line), length: line.length, end: ended };
    }
    if (from < chunk.length) pieces.push(chunk.subarray(from));
  }
  const last = Buffer.concat(pieces);
  const entry = parsed(last);
  // Not one a crash tore, which may yet be written past.
  if (entry) yield { entry, length: last.length, end: ended + last.length };
}

/** Where a session's local transcript lives: its project directory, if any. */
function findProject(home: string, sessionId: string): string | null {
  const projects = join(home, "projects");
  if (!existsSync(projects)) return null;
  for (const projectKey of readdirSync(projects)) {
    if (existsSync(join(projects, projectKey, `${sessionId}.jsonl`))) return projectKey;
  }
  return null;
}

/** The local transcripts of a session, main and subagents, by subpath. */
function localTranscripts(home: string, projectKey: string, sessionId: string): LocalTranscript[] {
  const transcripts: LocalTranscript[] = [{ subpath: undefined, path: transcriptPath(home, projectKey, sessionId) }];
  const subagents = join(home, "projects", projectKey, sessionId, "subagents");
  if (existsSync(subagents)) {
    for (const name of readdirSync(subagents, { recursive: true, encoding: "utf8" })) {
      if (!name.endsWith(".jsonl")) continue;
      const subpath = `subagents/${name.slice(0, -".jsonl".length)}`;
      transcripts.push({ subpath, path: join(subagents, name) });
    }
  }
  return transcripts;
}

/** How far a transcript is stored, as recorded, where it is still the one recorded and only added to; from its start otherwise. */
async function storedUpTo(path: string, size: number, recorded: Reconciled | undefined): Promise<Pick<Reconciled, "bytes" | "seq">> {
  if (recorded === undefined || size < recorded.bytes || (await tailOf(path, recorded.bytes)) !== recorded.tail) return { bytes: 0, seq: 0 };
  return recorded;
}

/**
 * Adds whatever local entries the store lacks. Returns how many. Of each transcript only what
 * was written since it was last known to be stored is read. Entries with
 * a uuid are matched by it; those without, such as the metadata Claude Code
 * writes as it exits, outside the mirror, by their JSON's digest, counted, so
 * an entry written twice is kept twice and one already stored is not added
 * again. One transcript at a time, read a line at a time, matched and what is missing
 * appended in batches as the SDK's own import makes them: what it holds is a batch and
 * the digests it matches by, however long the transcripts. How far each is stored is
 * recorded as it is through, so a reconcile cut short leaves the next one the rest alone.
 */
async function reconcile(store: NeonSessionStore, home: string, projectKey: string, sessionId: string): Promise<number> {
  let added = 0;
  const recorded = await store.reconciledOf({ projectKey, sessionId });
  for (const { subpath, path } of localTranscripts(home, projectKey, sessionId)) {
    const key: SessionKey = { projectKey, sessionId, ...(subpath ? { subpath } : {}) };
    const { size } = await stat(path);
    const from = await storedUpTo(path, size, recorded.get(subpath ?? ""));
    if (from.bytes === size) continue;
    const storedUuidless = new Map<string, number>();
    for (const digest of await store.uuidlessDigestsOf(key, from.seq)) storedUuidless.set(digest, (storedUuidless.get(digest) ?? 0) + 1);
    let batch: SessionStoreEntry[] = [];
    let batchLength = 0;
    let end = from.bytes;
    const isStored = (entry: SessionStoreEntry, uuids: ReadonlySet<string>): boolean => {
      if (typeof entry.uuid === "string") return uuids.has(entry.uuid);
      const digest = entryDigest(entry);
      const stored = storedUuidless.get(digest) ?? 0;
      if (stored > 0) storedUuidless.set(digest, stored - 1);
      return stored > 0;
    };
    const appendMissing = async () => {
      const uuids = await store.storedOf(key, batch.flatMap(({ uuid }) => (typeof uuid === "string" ? [uuid] : [])));
      const missing = batch.filter((entry) => !isStored(entry, uuids));
      batch = [];
      batchLength = 0;
      if (missing.length > 0) await store.append(key, missing);
      added += missing.length;
    };
    for await (const line of readJsonl(path, from.bytes)) {
      end = line.end;
      if (line.entry === null) continue;
      batch.push(line.entry);
      batchLength += line.length;
      if (batch.length >= APPEND_ENTRIES || batchLength >= APPEND_LENGTH) await appendMissing();
    }
    if (batch.length > 0) await appendMissing();
    await recordStored(store, key, path, end, await store.lastSeqOf(key));
  }
  return added;
}

/** What adopting a transcript asks of the store, failing as it failed. */
const adopting = <A>(work: () => Promise<A>): Effect.Effect<A, TranscriptAdoptionError> =>
  Effect.tryPromise({ try: work, catch: (cause) => new TranscriptAdoptionError({ cause }) });

/**
 * Brings the sessions `sessions` into the store: `[{ sessionId, workingDirectory }]`.
 * Idempotent. A session
 * that cannot be adopted is logged and left; failing to look for sessions here fails.
 */
export const adoptTranscripts = Effect.fnUntraced(function*({ store, sessions }: AdoptTranscriptsOptions): Effect.fn.Return<void, TranscriptAdoptionError> {
  const home = claudeHome();
  for (const { sessionId, workingDirectory } of sessions) {
    const projectKey = yield* Effect.try({ try: () => findProject(home, sessionId), catch: (cause) => new TranscriptAdoptionError({ cause }) });
    if (!projectKey) continue;
    yield* Effect.gen(function*() {
      if (!(yield* adopting(() => store.projectKeyOf(sessionId)))) {
        yield* adopting(() => importSessionToStore(sessionId, store, { dir: workingDirectory, includeSubagents: true }));
        yield* Effect.logInfo(`adopted transcript ${sessionId} into the store`);
        return;
      }
      const added = yield* adopting(() => reconcile(store, home, projectKey, sessionId));
      if (added > 0) yield* Effect.logInfo(`reconciled transcript ${sessionId}: ${added} missing entries added`);
    }).pipe(
      Effect.catch((error) => Effect.logError(`could not adopt transcript ${sessionId}: ${error.message}`)),
    );
  }
}, withLogScope(LOG_SCOPE));
