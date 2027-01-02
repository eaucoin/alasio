import { join } from "node:path";

/** Where a program compiled ahead of time finds its own modules. */
const COMPILED_ROOT = "/$bunfs/";

/** Whether this process is a program compiled ahead of time, its modules in it, rather than source a runtime runs. */
export const compiled = import.meta.dirname.startsWith(COMPILED_ROOT);

/**
 * The command of alasio's server as its program `name` (../program.ts), which a part of it runs as a process of its own: the
 * compiled program this process is, or, where its source is run, as by its tests, that source run as this process is.
 */
export const ownProgram = (name: string, ...args: readonly string[]): readonly [string, ...string[]] =>
  compiled ? [process.execPath, name, ...args] : [process.execPath, join(import.meta.dirname, "../program.ts"), name, ...args];
