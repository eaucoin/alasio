/**
 * What alasio did in a test, held to what it did when it was recorded (../recorded, a file a
 * test): every call it made to Telegram, everything it wrote to Codex, every query it asked of
 * Claude Code with what it pushed into it, every event told of its harnesses, and every row it
 * left in its database, in order where alasio keeps one. A test asserts on what it is about; this, on the rest.
 *
 * What differs from run to run is written as what it is: an id by the place it first comes in, a
 * time, a port and a directory as just that. RECORD=1 records anew, for a change that is meant.
 */
import assert from "node:assert/strict";
import { existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import type { TestContext } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import type pg from "pg";

import { VERSION } from "../../cli/src/release.ts";
import { differences, type Json, written } from "../../cli/test/support/rendered.ts";
import type { RunningAlasio } from "./alasio.ts";
import type { BotCall } from "./telegram.ts";
import { eventually } from "./wait.ts";

const RECORDED = new URL("../recorded/", import.meta.url);

/** How long alasio is to have done nothing more for it to have settled. */
const SETTLED_MS = 200;

/** What is not the same twice, and what is written for it, but ids, which are told apart (numbered). */
const VARYING: readonly (readonly [RegExp, string])[] = [
  [/(?:\/[\w.-]+)+\/alasio-app-[A-Za-z0-9]{6}/gu, "<root>"],
  [/alasio-app-[A-Za-z0-9]{6}/gu, "<root>"],
  [/(?:\/[\w.-]+)+\/alasio-pools-[A-Za-z0-9]{6}/gu, "<pods>"],
  [/127\.0\.0\.1:\d+/gu, "127.0.0.1:<port>"],
  [/\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d(?::\d\d)?)?/gu, "<time>"],
  [/Bearer [\w.~+/=-]+/gu, "Bearer <token>"],
  [/\\x[0-9a-f]{64}\b/gu, "<hash>"],
  [/\b(?:less than 1 second|\d+ seconds?)\b/gu, "<while>"],
  [/\b1[6-9]\d{11}\b/gu, "<time>"],
  [/\b1[6-9]\d{8}\b/gu, "<time>"],
];

/** An id: a UUID, or the 24 hexadecimal digits a button's action is known by. */
const ID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|\b[0-9a-f]{24}\b/gu;

const steady = (text: string): string => VARYING.reduce((said, [varying, as]) => said.replace(varying, as), text.replaceAll(VERSION, "<version>"));

/** What names a message of Telegram's, which are numbered as they are sent. */
const MESSAGE = /^(?:telegram_|transport_)?message_id$/u;

/** `value` as JSON has it, its strings and numbers steady; its ids are as they were. */
const steadied = (value: unknown): Json => JSON.parse(JSON.stringify(value ?? null), (key, part: unknown) => {
  if (MESSAGE.test(key) && part !== null) return "<message>";
  if (typeof part === "string") return steady(part);
  if (typeof part === "number" && steady(String(part)) !== String(part)) return steady(String(part));
  return part;
}) as Json;

/** `value` with each id as the place it first comes in. */
const numbered = (value: Json): Json => {
  const ids = new Map<string, string>();
  return JSON.parse(JSON.stringify(value).replaceAll(ID, (id) => {
    const known = ids.get(id) ?? `<id ${ids.size + 1}>`;
    ids.set(id, known);
    return known;
  })) as Json;
};

/**
 * Writes over what of a `table`'s `row` is a race's: how many times alasio took up a
 * conversation, what Codex had said of a turn by the time it was stopped, whether a session was
 * known yet as a message came, and how many events there were of a kind.
 */
function lose(table: string, row: Json): void {
  if (row === null || typeof row !== "object" || Array.isArray(row)) return;
  const kept = row as Record<string, Json>;
  if (table === "events_handled") kept["id"] = "<id>";
  if (table === "conversation_workers") kept["generation"] = "<generation>";
  if (table === "messages" && kept["direction"] === "in") kept["session_id"] = "<if known>";
  if (table === "prompt_jobs" && kept["state"] === "cancelled") for (const column of ["upstream_turn_id", "upstream_session_id", "upstream_started_at"]) kept[column] = "<if said>";
}

/**
 * Writes the place of each of `rows`, the outbox's, as its place among the replies, or among the
 * statuses and what edits them: alasio leaves open which comes first of a reply and the status of
 * the turn after it.
 */
function placed(rows: readonly Json[]): void {
  const placeable = rows as readonly Record<string, Json>[];
  for (const [group, kinds] of [["text", ["text"]], ["status", ["status", "edit"]]] as const) {
    const ofGroup = placeable.filter(({ kind }) => kinds.some((each) => each === kind)).toSorted((a, b) => Number(a["seq"]) - Number(b["seq"]));
    for (const [place, row] of ofGroup.entries()) row["seq"] = `${group} ${place + 1}`;
  }
}

/** Every row of every table of `schema`, those of a table in an order that is the same each run. */
async function rowsOf(pool: pg.Pool, schema: string): Promise<Json> {
  const { rows: tables } = await pool.query<{ name: string }>("select table_name as name from information_schema.tables where table_schema = $1 and table_type = 'BASE TABLE' order by 1", [schema]);
  const kept: Record<string, Json> = {};
  for (const { name } of tables) {
    const { rows } = await pool.query<{ row: unknown }>(`select to_jsonb(t) as row from "${schema}"."${name}" t`);
    const each = rows.map(({ row }) => steadied(row));
    for (const row of each) lose(name, row);
    if (name === "telegram_outbox") placed(each);
    if (each.length > 0) kept[name] = name === "events_handled" ? once(each) : inOneOrder(each);
  }
  return kept;
}

/** `each` in an order that is the same each run, whatever its ids are. */
const inOneOrder = (each: readonly Json[]): Json[] => {
  const order = new Map(each.map((one) => [one, JSON.stringify(one).replaceAll(ID, "<id>")]));
  return each.toSorted((a, b) => ((order.get(a) ?? "") < (order.get(b) ?? "") ? -1 : 1));
};

/**
 * The calls alasio made to Telegram: its replies, in the order it sent them; each message's own,
 * as it was sent and then edited; and every other, by its method. Which of two messages comes
 * first, where neither is a reply or one alone is, is a race alasio leaves open, as is how often
 * it says that it is typing.
 */
function callsOf(calls: readonly BotCall[]): { readonly replies: readonly Json[]; readonly messages: readonly Json[]; readonly others: Json } {
  const messages = new Map<number, unknown[]>();
  const others = new Map<string, unknown[]>();
  const typing = new Set<string>();
  for (const { method, params, status, messageId } of calls) {
    if (method === "sendChatAction") {
      const said = JSON.stringify(params);
      if (typing.has(said)) continue;
      typing.add(said);
    }
    const call = [method, params, status];
    if (messageId === null) others.set(method, [...(others.get(method) ?? []), call]);
    else messages.set(messageId, [...(messages.get(messageId) ?? []), call]);
  }
  return {
    replies: calls.flatMap((call) => (call.method === "sendRichMessage" ? [steadied(call.params.rich_message)] : [])),
    messages: inOneOrder([...messages.values()].map(steadied)),
    others: steadied(Object.fromEntries([...others].toSorted(([a], [b]) => (a < b ? -1 : 1)))),
  };
}

/** `events`, each that is as another is once: that a harness is idle is told as often as it is seen to be. */
const once = (events: readonly Json[]): Json[] => [...new Set(events.map((event) => JSON.stringify(steadied(event))))].toSorted().map((event) => JSON.parse(event) as Json);

/** What `alasio` has done since it started. */
async function done({ telegram, codex, claude, told, pool, stateSchema }: RunningAlasio): Promise<Json> {
  return numbered(steadied({
    telegram: callsOf(telegram.calls()),
    codex: { started: codex.processes.map(({ argv, cwd }) => ({ argv, cwd })), written: codex.written },
    claude: claude.queries.map(({ options, prompted, interrupts }) => ({ options, prompted, interrupts })),
    told: once(told().map((event) => ({ ...(JSON.parse(event) as Record<string, Json>), id: "<id>" }))),
    rows: await rowsOf(pool, stateSchema),
  }));
}

/** Resolves once `alasio` does no more than it had: a test ends as it has seen what it is about, which alasio may yet be recording. */
async function settled(alasio: RunningAlasio): Promise<void> {
  let before = "";
  await eventually("alasio to do no more", async () => {
    const now = JSON.stringify(await done(alasio));
    if (now === before) return true;
    before = now;
    await sleep(SETTLED_MS);
    return undefined;
  });
}

/** Holds what `alasio` did in `t`, which it is stopped for, to its recording. A test that failed already is left to say why. */
export async function held(t: TestContext, alasio: RunningAlasio): Promise<void> {
  // Node gives a test's context it, as a suite's, whose types alone say so.
  if (!(t as TestContext & { readonly passed: boolean }).passed) return;
  await settled(alasio);
  await alasio.stopped();
  heldTo(t.name.toLowerCase().replaceAll(/[^a-z0-9]+/gu, "-").replaceAll(/^-|-$/gu, "").slice(0, 120), await done(alasio));
}

/** Holds `now` to the recording `name`, or records it. */
export function heldTo(name: string, now: Json): void {
  const file = new URL(`${name}.json`, RECORDED);
  if (process.env["RECORD"] === "1") {
    mkdirSync(RECORDED, { recursive: true });
    writeFileSync(file, `${written(now)}\n`);
  }
  assert.ok(existsSync(file), `${file.pathname} is not recorded: run the test with RECORD=1`);
  const different = differences(JSON.parse(readFileSync(file, "utf8")) as Json, now);
  if (different.length === 0) return;
  const said = `not as recorded, in ${file.pathname}:\n${different.slice(0, 40).map(([path, was, is]) => `${path}\n    was ${JSON.stringify(was)}\n    is  ${JSON.stringify(is)}`).join("\n")}`;
  // Said here too, as the runner, made to exit as its last test ends, may end before it has said why one failed.
  console.error(said);
  assert.fail(said);
}
