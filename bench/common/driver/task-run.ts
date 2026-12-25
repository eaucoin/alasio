/**
 * The tasks (./tasks.ts), the groups of sessions beside them, and the random programs (./cells.ts, ./fuzz.ts), as the
 * driver's commands run them against a bayma. A run goes by one word, which holds its task and its sessions: the first
 * the task's own, or a group's small Python one; the second, where there is one, the small Python one beside a task
 * that cannot answer `mark` and `gaps` itself.
 */
import { createHash } from "node:crypto";

import { type Cell, cellProgram, type CellProgram, RUNTIMES_OF_CELLS } from "./cells.ts";
import type { Bayma } from "./driver.ts";
import { saveAtMs } from "./fuzz.ts";
import { systemPrograms } from "./system-programs.ts";
import { isTask, stopFile, taskCells } from "./tasks.ts";
import type { Call, Runtime, Task } from "./tasks/task.ts";

/** Groups: several sessions in one sandbox, a small Python one beside them. */
const GROUPS = ["long-session", "cells", "sessions", "cell-programs", "system-programs"] as const;
type Group = (typeof GROUPS)[number];
const isGroup = (name: string): name is Group => (GROUPS as readonly string[]).includes(name);
export const isTaskOrGroup = (name: string): boolean => isTask(name) || isGroup(name);

export interface TaskParams {
  readonly fixture: string;
  readonly sizeMib: number;
  readonly runId: string;
  readonly workspace: string;
}

/** How long one cell may take, and one that sets a task up. */
const CELL_MS = 240_000;
const SETUP_CELL_MS = 1_200_000;
/** How long a task that works in the background runs before its steady rate is measured. */
const STEADY_MS = 3_000;
const CALLS_BETWEEN_SAVES = 10;

export const markerOfRun = (runId: string, fixture: string): string => createHash("sha256").update(`${runId}/${fixture}`).digest("hex");
const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
type Said = Record<string, unknown>;
type Source = (name: string) => string;

/** A session of a run, and the exec that runs in it through the save. */
interface Held {
  readonly id: string;
  readonly exec?: string;
  readonly seq?: number;
}
/** A run: its task, and the sessions that hold it. */
export interface Run {
  readonly params: TaskParams;
  readonly held: readonly Held[];
}
const PREFIX = "task_";
const wordOf = (run: Run): string => PREFIX + Buffer.from(JSON.stringify(run)).toString("base64url");
/** The run `word` names; null where it is a session's id. */
export const runOf = (word: string): Run | null => (word.startsWith(PREFIX) ? (JSON.parse(Buffer.from(word.slice(PREFIX.length), "base64url").toString()) as Run) : null);

/** How an exec ended: what bayma's exec and wait say of it, put together. */
interface Ended {
  readonly status: string;
  readonly out: string;
  readonly error: string;
  readonly notice: string | null;
}
interface Snapshot {
  readonly exec_id: string;
  readonly done: boolean;
  readonly next_seq: number;
  readonly status: string;
  readonly stdout_text?: string;
  readonly stderr_text?: string;
  readonly result_text?: string;
  readonly error_text?: string;
  readonly notice?: string;
}

/** Waits an exec to its end; one that does not end within `limit` is interrupted, and said to have timed out. */
async function settle(bayma: Bayma, id: string, first: Snapshot, limit: number): Promise<Ended> {
  let at = first;
  let out = first.stdout_text ?? "";
  let result = first.result_text ?? "";
  let error = first.error_text ?? "";
  let stderr = first.stderr_text ?? "";
  let notice = first.notice ?? null;
  for (const deadline = Date.now() + limit; !at.done; ) {
    const left = deadline - Date.now();
    if (left <= 0) {
      await bayma.call("session.interrupt", { session_id: id }).catch(() => undefined);
      return { status: "timed out", out, error: `no end within ${limit / 1000} s`, notice };
    }
    at = await bayma.call<Snapshot>("wait", { session_id: id, exec_id: at.exec_id, from_seq: at.next_seq, yield_time_ms: Math.min(left, 60_000) });
    out += at.stdout_text ?? "";
    result += at.result_text ?? "";
    error += at.error_text ?? "";
    stderr += at.stderr_text ?? "";
    notice ??= at.notice ?? null;
  }
  // What the failed cell's process said of it beside its error, as one that exits says why.
  if (at.status !== "ok" && stderr !== "") error += `\nits stderr: ${stderr.slice(-1500)}`;
  return { status: at.status, out: out === "" ? result : out, error, notice };
}

const start = (bayma: Bayma, id: string, code: string, yieldMs: number) => bayma.call<Snapshot>("exec", { session_id: id, code, yield_time_ms: yieldMs, max_output_tokens: 100_000 });
const run = async (bayma: Bayma, id: string, code: string, limit = CELL_MS): Promise<Ended> => settle(bayma, id, await start(bayma, id, code, 60_000), limit);

/** Runs a cell that prints `BENCH:<json>`. */
async function bench(bayma: Bayma, id: string, code: string, limit = CELL_MS): Promise<{ readonly value: Said; readonly notice: string | null }> {
  const { status, out, error, notice } = await run(bayma, id, code, limit);
  const line = out.split("\n").findLast((each) => each.startsWith("BENCH:"));
  if (status !== "ok" || line === undefined) throw new Error(`the exec ended ${status}: ${error.slice(-2500) || out.slice(-1000)}${notice === null ? "" : `; bayma's notice: ${notice}`}`);
  return { value: JSON.parse(line.slice("BENCH:".length)) as Said, notice };
}

/** A new session of `runtime`, asked again where it did not start, each failure to start kept. */
export async function created(bayma: Bayma, runtime: Runtime, workspace: string, failures: string[]): Promise<string> {
  for (let tries = 1; ; tries++) {
    try {
      return (await bayma.call<{ session: { session_id: string } }>("session.create", { runtime, title: `bench ${runtime}`, cwd: workspace })).session.session_id;
    } catch (error) {
      failures.push(`${runtime}: ${String(error instanceof Error ? error.message : error).slice(0, 500)}`);
      if (tries === 5) throw new Error(`${runtime} did not start in ${tries} tries: ${failures.at(-1)}`);
    }
  }
}

/** Why `ended` is not what `cell` must come to, or null; and whether the next cell must be told that state was lost. */
function wrongOf(cell: Cell, ended: Ended, told: boolean): string | null {
  const said = `${ended.status}: ${(ended.error || ended.out).slice(-300)}`;
  const code = JSON.stringify(cell.code.slice(0, 200));
  if (told && !/started again/u.test(ended.notice ?? "")) return `the cell after an interrupt that lost the session's state was not told so (${code}, ${said})`;
  if (cell.how === "ok" && ended.status !== "ok") return `${code} ended ${said}`;
  if ((cell.how === "error" || cell.how === "lost") && ended.status !== "error") return `${code}, which must fail, ended ${said}`;
  if (cell.how === "lost" && !/state was lost/u.test(ended.error)) return `${code} ended its session's process, and does not say that its state was lost: ${said}`;
  if (cell.how === "interrupted" && ended.status !== "interrupted") return `${code}, interrupted, ended ${said}`;
  if (cell.out !== undefined && ended.out.trim() !== cell.out) return `${code} printed ${JSON.stringify(ended.out.trim().slice(0, 300))}, not ${JSON.stringify(cell.out.slice(0, 300))}`;
  return null;
}

/** Runs `cell` in the session, interrupting one that must be; what it came to. */
async function step(bayma: Bayma, id: string, cell: Cell): Promise<Ended> {
  if (cell.how !== "interrupted") return run(bayma, id, cell.code);
  // Once it runs: a compiled language takes seconds to get there.
  const running = await start(bayma, id, cell.code, 3_000);
  if (running.done) return settle(bayma, id, running, 0);
  await bayma.call("session.interrupt", { session_id: id });
  return settle(bayma, id, running, CELL_MS);
}

/** Runs `cells` in turn; the first that did not come to what it must, and no more after it. */
export async function steps(bayma: Bayma, id: string, cells: readonly Cell[], from = 0, toldFirst = false): Promise<string | null> {
  let told = toldFirst;
  for (const [index, cell] of cells.entries()) {
    const wrong = wrongOf(cell, await step(bayma, id, cell), told);
    if (wrong !== null) return `cell ${from + index}: ${wrong}`;
    told = cell.tells === true;
  }
  return null;
}

// ---------------------------------------------------------------- groups

const ALL_CALLS = 200;
const LONG_SEED = 20_261_224;

/** The programs a group's sessions run, in the order of its sessions after the first. */
function programsOf({ fixture, sizeMib, workspace }: TaskParams): CellProgram[] {
  if (fixture === "long-session") return RUNTIMES_OF_CELLS.map((runtime) => cellProgram(runtime, LONG_SEED, { count: ALL_CALLS / RUNTIMES_OF_CELLS.length, rough: false }));
  if (fixture === "cells") return RUNTIMES_OF_CELLS.map((runtime) => cellProgram(runtime, LONG_SEED + sizeMib, { count: sizeMib + 10, rough: false, before: sizeMib }));
  if (fixture === "cell-programs") {
    // A program in four has a cell that runs through the saves.
    return RUNTIMES_OF_CELLS.map((runtime, index) => cellProgram(runtime, sizeMib, { count: 24, rough: true, ...((sizeMib + index) % 4 === 0 ? { stop: `${workspace}/stop-${runtime}` } : {}) }));
  }
  const runtimes: readonly Runtime[] = ["python", "bun", "c", "cpp"];
  return Array.from({ length: sizeMib }, (_, index) => cellProgram(runtimes[index % runtimes.length] ?? "python", LONG_SEED + index, { count: 6, rough: false, before: 5 }));
}

/** The long session's calls in their order: the runtimes in turn, each its program's next cell. */
const longCalls = (programs: readonly CellProgram[]) => Array.from({ length: ALL_CALLS }, (_, call) => ({ at: call % programs.length, cell: programs[call % programs.length]?.cells[Math.floor(call / programs.length)] as Cell }));

const keep = (said: Said) => `import json\nprint("BENCH:" + json.dumps(bench.keep(json.loads(${JSON.stringify(JSON.stringify(said))}))))`;
const KEPT = 'import json\nprint("BENCH:" + json.dumps(bench.kept))';

/** Writes a file of the workspace, from the small Python session. */
const writeFile = (bayma: Bayma, companion: string, path: string, text: string) => bench(bayma, companion, `with open(${JSON.stringify(path)}, "w") as out:\n    out.write(${JSON.stringify(text)})\nprint("BENCH:{}")`);

async function setupSystemPrograms(bayma: Bayma, { sizeMib, workspace }: TaskParams, companion: string, source: Source, failures: string[]): Promise<Held[]> {
  const held: Held[] = [{ id: companion }];
  for (const program of systemPrograms(sizeMib, workspace, source)) {
    await writeFile(bayma, companion, `${workspace}/${program.language}.steps`, program.text);
    const id = await created(bayma, program.runtime, workspace, failures);
    held.push({ id });
    for (const [index, cell] of program.start.entries()) {
      const ended = await run(bayma, id, cell);
      if (ended.status !== "ok") throw new Error(`the ${program.language} interpreter's cell ${index} ended ${ended.status}: ${ended.error.slice(-2500)}`);
    }
  }
  return held;
}

/** Ends each program, and has it read back all it holds: how that differs from what its steps make it. */
async function verifySystemPrograms(bayma: Bayma, { sizeMib, workspace }: TaskParams, held: readonly Held[], source: Source): Promise<{ readonly failures: string[]; readonly programs: Said }> {
  const failures: string[] = [];
  const said: Said = {};
  for (const [index, program] of systemPrograms(sizeMib, workspace, source).entries()) {
    const id = held[index + 1]?.id ?? "";
    const wrong: string[] = [];
    let count = 0;
    try {
      const halted = (await bench(bayma, id, program.halt)).value as { count: number; ended: boolean; failure: string };
      count = halted.count;
      if (!halted.ended) wrong.push("its steps do not go on");
      else {
        const { code, differ } = program.stop(count);
        const read = (await bench(bayma, id, code)).value as { said: Record<string, string>; failure: string };
        if (read.failure !== "") wrong.push(read.failure);
        wrong.push(...differ(read.said));
      }
    } catch (error) {
      wrong.push(String(error instanceof Error ? error.message : error).slice(0, 1500));
    }
    said[program.language] = { count, wrong };
    if (wrong.length > 0) failures.push(`${program.language}, program ${sizeMib}, after ${count} steps: ${wrong.slice(0, 8).join("; ")}${wrong.length > 8 ? `; and ${wrong.length - 8} more` : ""}`);
  }
  return { failures, programs: said };
}

async function setupGroup(bayma: Bayma, params: TaskParams, companion: string, failures: string[]): Promise<Held[]> {
  const programs = programsOf(params);
  const held: Held[] = [{ id: companion }];
  for (const [index, program] of programs.entries()) {
    const id = await created(bayma, program.runtime, params.workspace, failures);
    held.push({ id });
    if (params.fixture === "long-session") continue;
    const wrong = await steps(bayma, id, program.cells.slice(0, program.before));
    // What goes wrong before any save is the runtime's own, or bayma's.
    if (wrong !== null) throw new Error(`before any save, ${program.runtime}, program ${program.seed}: ${wrong}`);
    if (program.during !== undefined) {
      const running = await start(bayma, id, program.during.code, 3_000);
      if (running.done) throw new Error(`before any save, ${program.runtime}, program ${program.seed}: the cell that waits for a file ended: ${running.error_text}`);
      held[index + 1] = { id, exec: running.exec_id, seq: running.next_seq };
    }
  }
  await bench(bayma, companion, keep({ calls: 0 }));
  return held;
}

/** The long session's next calls, as many as come between two saves. */
export async function stepTask(bayma: Bayma, { params, held }: Run): Promise<Said> {
  if (params.fixture !== "long-session") return {};
  await bayma.take(...held.map(({ id }) => id));
  const companion = held[0]?.id ?? "";
  const calls = longCalls(programsOf(params));
  const from = Number((await bench(bayma, companion, KEPT)).value["calls"]);
  const failures: string[] = [];
  for (const { at, cell } of calls.slice(from, from + CALLS_BETWEEN_SAVES)) {
    const wrong = wrongOf(cell, await step(bayma, held[at + 1]?.id ?? "", cell), false);
    if (wrong !== null) failures.push(`${RUNTIMES_OF_CELLS[at]}: ${wrong}`);
  }
  await bench(bayma, companion, keep({ calls: from + CALLS_BETWEEN_SAVES }));
  return { calls: from + CALLS_BETWEEN_SAVES, failures };
}

/** The rest of each session's program, one after another: which went wrong. */
async function verifyGroup(bayma: Bayma, params: TaskParams, held: readonly Held[]): Promise<{ readonly failures: string[]; readonly programs: Said }> {
  const programs = programsOf(params);
  const companion = held[0]?.id ?? "";
  const { calls } = (await bench(bayma, companion, KEPT)).value as { calls: number };
  const failures: string[] = [];
  const said: Said = {};
  for (const [index, program] of programs.entries()) {
    const each = held[index + 1] as Held;
    let wrong: string | null;
    try {
      const done = params.fixture === "long-session" ? longCalls(programs).slice(0, calls).filter(({ at }) => at === index).length : program.before;
      if (program.during !== undefined && each.exec !== undefined) {
        await bench(bayma, companion, `open(${JSON.stringify(`${params.workspace}/stop-${program.runtime}`)}, "w").close()\nprint("BENCH:{}")`);
        const at = { exec_id: each.exec, done: false, next_seq: each.seq ?? 1, status: "running" };
        const through = wrongOf(program.during, await settle(bayma, each.id, at, CELL_MS), false);
        wrong = through === null ? await steps(bayma, each.id, program.cells.slice(done), done) : `the cell that ran through the save: ${through}`;
      } else wrong = await steps(bayma, each.id, program.cells.slice(done), done);
    } catch (error) {
      wrong = String(error instanceof Error ? error.message : error).slice(0, 1500);
    }
    said[`${program.runtime} ${program.seed}`] = wrong;
    if (wrong !== null) failures.push(`${program.runtime}, program ${program.seed}, saved after ${params.fixture === "long-session" ? calls : program.before} cells: ${wrong}`);
  }
  return { failures, programs: said };
}

// ---------------------------------------------------------------- the driver's commands

const cellsOf = (params: TaskParams, source: Source): Task => taskCells({ ...params, marker: markerOfRun(params.runId, params.fixture) }, source);

/** Which session answers `mark` and `gaps`, and with which cell. */
const watching = (fixture: string, held: readonly Held[]): string => (isGroup(fixture) ? held[0]?.id : (held[1] ?? held[0])?.id) ?? "";
async function watch(bayma: Bayma, params: TaskParams, source: Source, held: readonly Held[], call: Call): Promise<Said> {
  const beside = isGroup(params.fixture) || held.length > 1;
  await bayma.take(watching(params.fixture, held));
  return (await bench(bayma, watching(params.fixture, held), cellsOf(beside ? { ...params, fixture: "beside" } : params, source).calls[call])).value;
}

/** Sets the task or group up: its sessions in a word, and what it says of itself. */
export async function setupTask(bayma: Bayma, params: TaskParams, source: Source): Promise<Said> {
  const failures: string[] = [];
  const from = performance.now();
  let held: Held[];
  let installed: Said = {};
  const beside = async () => {
    const id = await created(bayma, "python", params.workspace, failures);
    for (const cell of cellsOf({ ...params, fixture: "beside" }, source).define) await bench(bayma, id, cell);
    return id;
  };
  if (params.fixture === "system-programs") held = await setupSystemPrograms(bayma, params, await beside(), source, failures);
  else if (isGroup(params.fixture)) held = await setupGroup(bayma, params, await beside(), failures);
  else {
    const task = cellsOf(params, source);
    const id = await created(bayma, task.runtime, params.workspace, failures);
    for (const [index, cell] of task.define.entries()) {
      const ended = await run(bayma, id, cell, SETUP_CELL_MS);
      if (ended.status !== "ok") throw new Error(`cell ${index} of the setup ended ${ended.status}: ${ended.error.slice(-2500)}`);
      const line = ended.out.split("\n").findLast((each) => each.startsWith("BENCH:"));
      if (line !== undefined) installed = JSON.parse(line.slice("BENCH:".length)) as Said;
    }
    held = [{ id }, ...(task.beside ? [{ id: await beside() }] : [])];
    if (task.running !== undefined) {
      const running = await start(bayma, id, task.running, 5_000);
      if (running.done) throw new Error(`the exec that runs through the save ended ${running.status}: ${running.error_text ?? running.stdout_text}`);
      held[0] = { id, exec: running.exec_id, seq: running.next_seq };
    }
  }
  const took = performance.now() - from;
  await sleep(STEADY_MS);
  const steady = await watch(bayma, params, source, held, "baseline");
  await bayma.release(...held.map(({ id }) => id));
  return { session_id: wordOf({ params, held }), fixture: params.fixture, size_mib: params.sizeMib, install_ms: took, start_failures: failures, ...installed, ...steady };
}

export async function watchTask(bayma: Bayma, { params, held }: Run, source: Source, call: "mark" | "gaps"): Promise<Said> {
  // The system programs go as the first save nears, which comes at the moment of theirs their seed gives.
  if (params.fixture === "system-programs" && call === "mark") {
    await bayma.take(held[0]?.id ?? "");
    await writeFile(bayma, held[0]?.id ?? "", `${params.workspace}/go`, "");
    await sleep(saveAtMs(params.sizeMib));
  }
  return watch(bayma, params, source, held, call);
}

/** What a task's next message asks: its first answer after a restore. */
export async function firstOfTask(bayma: Bayma, { params, held }: Run, source: Source): Promise<{ readonly value: Said; readonly notice: string | null }> {
  const main = held[0] as Held;
  await bayma.take(main.id);
  // The session the exec runs in is asked how it stands, as one that comes back to it asks; a group's, its small one.
  if (main.exec !== undefined) {
    const at = await bayma.call<Snapshot>("wait", { session_id: main.id, exec_id: main.exec, from_seq: main.seq ?? 1, yield_time_ms: 0 });
    return { value: { right: !at.done }, notice: at.notice ?? null };
  }
  const task = isGroup(params.fixture) ? cellsOf({ ...params, fixture: "beside" }, source) : cellsOf(params, source);
  return bench(bayma, main.id, task.calls.first);
}

/** Everything a task or group holds read back and checked: what failed, by its kinds. */
export async function verifyTask(bayma: Bayma, { params, held }: Run, source: Source): Promise<Said> {
  await bayma.take(...held.map(({ id }) => id));
  if (isGroup(params.fixture)) {
    const { failures, programs } = await (params.fixture === "system-programs" ? verifySystemPrograms(bayma, params, held, source) : verifyGroup(bayma, params, held));
    const kept = (await watchVerify(bayma, params, source, held[0]?.id ?? ""));
    return { ...kept, memory: failures.length === 0 && kept["memory"] === true, failures: [...failures, ...(kept["failures"] as string[])], programs };
  }
  const main = held[0] as Held;
  if (main.exec !== undefined) {
    const kept = await watchVerify(bayma, params, source, held[1]?.id ?? "");
    await bench(bayma, held[1]?.id ?? "", `open(${JSON.stringify(stopFile(params.workspace))}, "w").close()\nprint("BENCH:{}")`);
    const ended = await settle(bayma, main.id, { exec_id: main.exec, done: false, next_seq: main.seq ?? 1, status: "running" }, CELL_MS);
    const line = ended.out.split("\n").findLast((each) => each.startsWith("BENCH:"));
    const said = line === undefined ? {} : (JSON.parse(line.slice("BENCH:".length)) as { rounds?: number; bad?: number });
    const right = ended.status === "ok" && (said.rounds ?? 0) > 0 && said.bad === 0;
    return { ...kept, running: right, exec: said, failures: [...(kept["failures"] as string[]), ...(right ? [] : [`the exec that ran through the save ended ${ended.status}, ${JSON.stringify(said)}: ${ended.error.slice(-1000)}`])] };
  }
  const { value } = await bench(bayma, main.id, cellsOf(params, source).calls.verify, SETUP_CELL_MS);
  return { failures: [], ...value };
}
const watchVerify = async (bayma: Bayma, params: TaskParams, source: Source, id: string): Promise<Said> => (await bench(bayma, id, cellsOf({ ...params, fixture: "beside" }, source).calls.verify)).value;

/** The marker a run's verify must give back: the small Python session's where that one answers it. */
export const markerOfVerify = ({ params, held }: Run): string => markerOfRun(params.runId, isGroup(params.fixture) || held[0]?.exec !== undefined ? "beside" : params.fixture);

/** What of `verified` is not as it must be, a line each. */
export function failuresOf(verified: Said, first: Said, marker: string | null): string[] {
  return [
    ...(marker !== null && verified["marker"] !== marker ? ["the marker is not the run's"] : []),
    ...(first["right"] === false ? ["the first answer is wrong"] : []),
    ...(verified["failures"] as string[]),
    ...(verified["socket"] === "closed" || verified["socket"] === "hung" ? [`the connections within the sandbox are ${String(verified["socket"])}`] : []),
    ...(["memory", "children", "file", "running"].filter((kind) => verified[kind] === false && (verified["failures"] as string[]).length === 0).map((kind) => `${kind} is not as it was`)),
  ];
}
