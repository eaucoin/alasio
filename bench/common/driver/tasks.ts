/**
 * Every task by name: the runtime whose session holds it, the cells that set it up, and the cell of each call
 * every task answers: `baseline`, its steady rate; `mark` and `gaps`, around a save; `first`, what the next
 * message asks; `verify`, everything read back and checked. Each call prints a `BENCH:<json>` line.
 */
import { C_TASKS } from "./tasks/c.ts";
import { CPP_TASKS } from "./tasks/cpp.ts";
import { CSHARP_TASKS } from "./tasks/csharp.ts";
import { GO_TASKS } from "./tasks/go.ts";
import { LADDERS } from "./tasks/ladders.ts";
import { LEAN_TASKS, withDefinitions } from "./tasks/lean.ts";
import { RUST_TASKS } from "./tasks/rust.ts";
import type { Call, Task } from "./tasks/task.ts";

const CELLS: Readonly<Record<string, Task>> = { ...CSHARP_TASKS, ...RUST_TASKS, ...C_TASKS, ...CPP_TASKS, ...LEAN_TASKS, ...GO_TASKS, ...LADDERS };
/** Where the task `running` left stops, in `workspace`. */
export const stopFile = (workspace: string): string => `${workspace}/stop`;
export interface TaskParams {
  readonly fixture: string;
  readonly sizeMib: number;
  readonly runId: string;
  readonly workspace: string;
  readonly marker: string;
}

export const PYTHON_TASKS = ["fresh-python", "beside", "csv-analysis", "big-table", "language-model", "ladder-memory", "ladder-processes", "ladder-files", "ladder-cycles"];
export const BUN_TASKS = ["sqlite-transaction", "typescript-build", "web-server"];
export const isTask = (name: string): boolean => PYTHON_TASKS.includes(name) || BUN_TASKS.includes(name) || name in CELLS;

const CALLS: readonly Call[] = ["baseline", "mark", "gaps", "first", "verify"];
const callsOf = (one: (call: Call) => string) => Object.fromEntries(CALLS.map((call) => [call, one(call)])) as Record<Call, string>;

/** The cells of the task `params` names, `source` giving a file of ./fixtures. */
export function taskCells(params: TaskParams, source: (name: string) => string): Task {
  const json = JSON.stringify(params);
  if (PYTHON_TASKS.includes(params.fixture)) {
    return { runtime: "python", define: [`import json\nPARAMS = json.loads(${JSON.stringify(json)})\n${source("tasks.py")}`], calls: callsOf((call) => `import json\nprint("BENCH:" + json.dumps(bench.${call}()))`) };
  }
  if (BUN_TASKS.includes(params.fixture)) {
    return { runtime: "bun", define: [`const PARAMS = ${json};\n${source("tasks.bun.js")}`], calls: callsOf((call) => `console.log("BENCH:" + JSON.stringify(await globalThis.bench.${call}()))`) };
  }
  const named = CELLS[params.fixture];
  if (named === undefined) throw new Error(`no task ${params.fixture}`);
  const found = params.fixture === "lean-definitions" ? withDefinitions(named, params.sizeMib) : named;
  const filled = (cell: string) => cell.replaceAll("@SIZE@", String(params.sizeMib)).replaceAll("@MARKER@", params.marker).replaceAll("@WORKSPACE@", params.workspace).replaceAll("@STOP@", stopFile(params.workspace));
  return { ...found, define: found.define.map(filled), calls: callsOf((call) => filled(found.calls[call])), ...(found.running === undefined ? {} : { running: filled(found.running) }) };
}
