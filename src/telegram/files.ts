/**
 * The files the operator sends alasio: kept whole in alasio's store as they come, and written
 * for the agent to read where its workspace is, each at a path of its own (its id, then its
 * name), which the prompt it came with names, by the host of the turn the prompt runs in, as
 * the turn starts (materialize, ../harness/host.ts), and as a steer naming them reaches it. It
 * is the same place in either kind of workspace, `~/.alasio/received` of the home the agent's
 * own tools and its bayma's code both have, so that whatever the agent opens a file with finds it:
 *
 * - a folder workspace's, in the operator's home on the machine (`receivedDir`), which the
 *   conversation's harness's pod and its folder instance both mount: a file written anywhere
 *   else, as in the harness's pod's own directories, its bayma could not open. They are the
 *   operator's to read alone, and outlast the pods; one no prompt has named for RECEIVED_KEPT is
 *   removed as a turn writes others, unless the agent has put something beside it.
 * - a session filesystem's, in its session (RECEIVED_IN_SESSION), written through the sandbox
 *   gateway, confined to the session's files, and gone with the session.
 *
 * Each turn writes its prompt's files again where they may be missing, from the store: in the
 * operator's home where they are not there, into a session each time, as its host cannot see what
 * a session holds but by reading it whole.
 */
import { chmod, mkdir, mkdtemp, readdir, rename, rm, stat, utimes, writeFile } from "node:fs/promises";
import { join } from "node:path";

import { Clock, Context, Duration, Effect, Layer, Option, Schema } from "effect";

import type { AlasioConfig } from "../config.ts";
import type { StoreError } from "../persistence/sql.ts";
import { Store } from "../persistence/store.ts";
import type { FileContent, NewFile, StoredFile } from "../persistence/telegram-content-repository.ts";
import { SANDBOX_HOME, SessionSandboxes } from "../sandbox/index.ts";
import type { Workspace } from "../workspace/kind.ts";

/** Where a session's agent reads the files it is sent: under its home, beside nothing of its workspace's. */
export const RECEIVED_IN_SESSION = `${SANDBOX_HOME}/.alasio/received`;

/** How long a file is kept in the operator's home once a prompt last named it: the store keeps it after. */
export const RECEIVED_KEPT = Duration.days(30);

/** A received file could not be written where the agent reads it. */
export class ReceivedFileError extends Schema.TaggedError<ReceivedFileError>()("ReceivedFileError", {
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return this.cause instanceof Error ? this.cause.message : String(this.cause);
  }
}

/** A file kept, and where the agent reads it. */
export interface ReceivedFile {
  readonly id: string;
  readonly path: string;
}

export class ReceivedFiles extends Context.Service<ReceivedFiles, {
  /** Keeps a file a message carried: it, and where the agent of `workspace`, the conversation's, reads it once its turn's host has written it there (materialize). */
  readonly keep: (file: NewFile, workspace: Workspace | null) => Effect.Effect<ReceivedFile, StoreError>;
  /** Where the agent of `workspace` reads a kept file. */
  readonly pathOf: (file: Pick<StoredFile, "id" | "name">, workspace: Workspace | null) => string;
  /** Writes the files `ids` name where the agent of `workspace` reads them, where they may be missing. */
  readonly materialize: (ids: readonly string[], workspace: Workspace | null) => Effect.Effect<void, StoreError | ReceivedFileError>;
}>()("alasio/telegram/ReceivedFiles") {
  /** The files kept in the store, written in `receivedDir`, or into a session through the session filesystems there are. */
  static readonly layer = ({ receivedDir }: Pick<AlasioConfig, "receivedDir">): Layer.Layer<ReceivedFiles, never, Store> =>
    Layer.effect(ReceivedFiles, Effect.gen(function*() {
      const store = yield* Store;
      const sessions = Option.getOrNull(yield* Effect.serviceOption(SessionSandboxes));
      const pathOf = (file: Pick<StoredFile, "id" | "name">, workspace: Workspace | null): string =>
        workspace?.kind === "sessionfs" ? `${RECEIVED_IN_SESSION}/${file.id}/${file.name}` : join(receivedDir, file.id, file.name);
      /**
       * Which of `ids` are not in the operator's home; those that are, marked named now, so none is
       * removed as unused before a turn that names it reads it.
       */
      const missingLocally = (ids: readonly string[]): Effect.Effect<string[], ReceivedFileError> =>
        Effect.flatMap(Clock.currentTimeMillis, (now) =>
          Effect.tryPromise({
            try: async () => {
              const missing: string[] = [];
              for (const id of ids) {
                const at = new Date(now);
                await utimes(join(receivedDir, id), at, at).catch((error: NodeJS.ErrnoException) => {
                  if (error.code !== "ENOENT") throw error;
                  missing.push(id);
                });
              }
              return missing;
            },
            catch: (cause) => new ReceivedFileError({ cause }),
          }));
      // Written beside its place and moved there whole, so a file's directory is there only once the file is, on the disk too.
      const writeLocal = ({ id, name, content }: FileContent): Effect.Effect<void, ReceivedFileError> =>
        Effect.tryPromise({
          try: async () => {
            await mkdir(receivedDir, { recursive: true });
            // The operator's alone: what they are sent is no other user's of the machine to read.
            await chmod(receivedDir, 0o700);
            const partial = await mkdtemp(join(receivedDir, ".partial-"));
            try {
              await writeFile(join(partial, name), content, { mode: 0o600, flush: true });
              await rename(partial, join(receivedDir, id));
            } catch (error) {
              await rm(partial, { recursive: true, force: true });
              // There already: another turn naming it wrote it meanwhile, as whole.
              if (["ENOTEMPTY", "EEXIST"].includes((error as NodeJS.ErrnoException).code ?? "")) return;
              throw error;
            }
          },
          catch: (cause) => new ReceivedFileError({ cause }),
        });
      /**
       * Removes the files no prompt has named for RECEIVED_KEPT, and what a write cut short left, but
       * none an agent has put something of its own beside. A failure is told of, and fails no turn.
       */
      const removeUnused: Effect.Effect<void> = Effect.flatMap(Clock.currentTimeMillis, (now) =>
        Effect.tryPromise(async () => {
          for (const name of await readdir(receivedDir)) {
            const path = join(receivedDir, name);
            const entry = await stat(path).catch(() => null);
            if (!entry?.isDirectory() || now - entry.mtimeMs <= Duration.toMillis(RECEIVED_KEPT)) continue;
            if ((await readdir(path)).length <= 1) await rm(path, { recursive: true, force: true });
          }
        })).pipe(Effect.catch((error) => Effect.logWarning(`the received files no prompt has named for ${Duration.toDays(RECEIVED_KEPT)} days could not be removed from ${receivedDir}: ${String(error.cause)}`)));
      /** Writes `file` where the agent of `workspace` reads it: into its session, or in the operator's home. */
      const write = (file: FileContent, workspace: Workspace | null): Effect.Effect<void, ReceivedFileError> => {
        if (workspace?.kind !== "sessionfs") return writeLocal(file);
        if (!sessions) return Effect.fail(new ReceivedFileError({ cause: new Error("this deployment offers no session filesystems to write the file into") }));
        return sessions.writeFile(workspace.volumeId, pathOf(file, workspace), file.content).pipe(Effect.mapError((cause) => new ReceivedFileError({ cause })));
      };

      return ReceivedFiles.of({
        keep: (file, workspace) => Effect.map(store.insertFile(file), (id) => ({ id, path: pathOf({ id, name: file.name }, workspace) })),
        pathOf,
        materialize: (ids, workspace) =>
          Effect.gen(function*() {
            if (ids.length === 0) return;
            const inSession = workspace?.kind === "sessionfs";
            const missing = inSession ? ids : yield* missingLocally(ids);
            if (missing.length === 0) return;
            yield* Effect.forEach(yield* store.getFileContents(missing), (file) => write(file, workspace), { discard: true });
            if (!inSession) yield* removeUnused;
          }),
      });
    }));
}
