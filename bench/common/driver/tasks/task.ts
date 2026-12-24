/**
 * A task as a session's runtime takes it: the cells that set it up, run in order, and the cell of each call every
 * task answers, which prints a `BENCH:<json>` line. `@SIZE@`, `@MARKER@` and `@WORKSPACE@` are the run's.
 */
export type Runtime = "bun" | "python" | "dotnet-script" | "rust" | "c" | "cpp" | "lean" | "go";
export type Call = "baseline" | "mark" | "gaps" | "first" | "verify";
export interface Task {
  readonly runtime: Runtime;
  readonly define: readonly string[];
  readonly calls: Readonly<Record<Call, string>>;
  /** Whether a small Python session beside it answers `baseline`, `mark` and `gaps`, as the task's runtime runs nothing between execs. */
  readonly beside?: boolean;
  /** An exec left running once the task is set up, through its saves and restores, until the file `@STOP@` is there; it then prints its rounds, and how many were wrong. */
  readonly running?: string;
}
