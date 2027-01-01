/** What this process has running on its machine, as Linux says it. */
import { Effect, FileSystem, Option, Result } from "effect";

/** The state of a TCP socket that listens, and the flag of a Unix one, in /proc/net's tables. */
const LISTENS = "0A";
const ACCEPTS = "00010000";

/** A look at the machine is many small reads. */
const AT_ONCE = { concurrency: 16 } as const;

/** What of `path` is there to read: a process or a socket may end as it is looked at. */
const readIfThere = (path: string) =>
  Effect.flatMap(FileSystem.FileSystem, (fs) =>
    Effect.orElseSucceed(fs.readFileString(path), () => ""),
  );

const rows = (table: string): ReadonlyArray<ReadonlyArray<string>> =>
  table
    .split("\n")
    .slice(1)
    .map((line) => line.trim().split(/\s+/u));

/** The sockets that listen in `tables`, each by its inode, and where it does. */
export const listeningIn = (tables: {
  readonly tcp: string;
  readonly unix: string;
}): ReadonlyMap<string, string> =>
  new Map([
    ...rows(tables.tcp).flatMap((row): ReadonlyArray<[string, string]> => {
      const [, address = "", , state, , , , , , inode = ""] = row;
      const port = Number.parseInt(address.split(":")[1] ?? "", 16);
      return state === LISTENS ? [[inode, `a server on port ${port}`]] : [];
    }),
    ...rows(tables.unix).flatMap((row): ReadonlyArray<[string, string]> => {
      const [, , , flags, , , inode = "", path = "a socket of no name"] = row;
      return flags === ACCEPTS ? [[inode, `a server on ${path}`]] : [];
    }),
  ]);

/** The processes this one has started and the sockets it listens on, a name each. */
export const started = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const threads = yield* Effect.orElseSucceed(
    fs.readDirectory("/proc/self/task"),
    (): Array<string> => [],
  );
  const children = yield* Effect.forEach(
    threads,
    (thread) => readIfThere(`/proc/self/task/${thread}/children`),
    AT_ONCE,
  );
  const processes = yield* Effect.forEach(
    children.flatMap((each) => each.split(" ")).filter((each) => each !== ""),
    (pid) =>
      Effect.map(
        readIfThere(`/proc/${pid}/comm`),
        (name) => `${name.trim()} (process ${pid})`,
      ),
    AT_ONCE,
  );
  const descriptors = yield* Effect.orElseSucceed(
    fs.readDirectory("/proc/self/fd"),
    (): Array<string> => [],
  );
  const held = yield* Effect.forEach(
    descriptors,
    (descriptor) => Effect.result(fs.readLink(`/proc/self/fd/${descriptor}`)),
    AT_ONCE,
  );
  const listening = listeningIn({
    tcp: [
      yield* readIfThere("/proc/self/net/tcp"),
      (yield* readIfThere("/proc/self/net/tcp6"))
        .split("\n")
        .slice(1)
        .join("\n"),
    ].join("\n"),
    unix: yield* readIfThere("/proc/self/net/unix"),
  });
  const servers = held.flatMap((link) =>
    Option.match(Result.getSuccess(link), {
      onNone: () => [],
      onSome: (target) => {
        const inode = /^socket:\[(\d+)\]$/u.exec(target)?.[1] ?? "";
        const server = listening.get(inode);
        return server === undefined ? [] : [server];
      },
    }),
  );
  return [...processes, ...servers];
});
