/**
 * Queries the lake, read-only, from inside the stack:
 *
 *   lake query [--format table|csv|json] "<SQL>"
 *
 * `alasio lake [--format table|csv|json] "<SQL>"` runs it in a reader's query container,
 * where it asks the query endpoint beside it (./endpoint.ts), as Grafana does: the lake
 * is its reader's, so a query can change nothing, and its tables are named as from
 * inside it, as `claude.entries`, `codex.turns`, `otel.traces`, and so on (model.ts,
 * otel.ts).
 */
import { loadEndpointConfig } from "./config.ts";
import { ANSWER_WITHIN_MS } from "./endpoint.ts";
import type { AnsweredRow } from "./reader.ts";

const FORMATS = ["table", "csv", "json"] as const;

/** How long a query waits for the endpoint's answer: past that, it is not answering at all. */
export const QUERY_WITHIN_MS = ANSWER_WITHIN_MS + 15_000;

/** How query results are printed. */
export type Format = (typeof FORMATS)[number];

function isFormat(value: string | undefined): value is Format {
  return FORMATS.some((format) => format === value);
}

/** A value as text: as it is, nothing for null. */
function text(value: AnsweredRow[string]): string {
  return value === null ? "" : typeof value === "object" ? JSON.stringify(value) : String(value);
}

/** `results`, rows as the endpoint answers them, in `format`. */
export function format(results: readonly AnsweredRow[], format: Format): string {
  const [first] = results;
  const columns = first ? Object.keys(first) : [];
  if (format === "json") return results.map((row) => JSON.stringify(row)).join("\n");
  if (format === "csv") {
    const field = (value: string) => (/[",\n\r]/.test(value) ? `"${value.replaceAll("\"", "\"\"")}"` : value);
    return [columns.map(field).join(","), ...results.map((row) => columns.map((column) => field(text(row[column] ?? null))).join(","))].join("\n");
  }
  const cells = results.map((row) => columns.map((column) => text(row[column] ?? null).replaceAll("\n", "\\n")));
  const widths = columns.map((column, index) => Math.max(column.length, ...cells.map((row) => (row[index] ?? "").length)));
  const line = (values: string[]) => values.map((value, index) => value.padEnd(widths[index] ?? 0)).join(" | ").trimEnd();
  return [line(columns), widths.map((width) => "-".repeat(width)).join("-+-"), ...cells.map(line), `(${results.length} rows)`].join("\n");
}

function parseArguments(argv: readonly string[]): { output: Format; sql: string } {
  let output: string | undefined = "table";
  const rest: (string | undefined)[] = [];
  for (let index = 0; index < argv.length; index += 1) {
    if (argv[index] === "--format") output = argv[++index];
    else rest.push(argv[index]);
  }
  const [sql] = rest;
  if (!isFormat(output) || rest.length !== 1 || sql === undefined) {
    throw new Error(`usage: lake query [--format ${FORMATS.join("|")}] "<SQL>"`);
  }
  return { output, sql };
}

/** Asks the reader it runs beside the query its arguments give, and prints what it answers, as the module says. */
export async function runQuery(args: readonly string[]): Promise<void> {
  try {
    const { output, sql } = parseArguments(args);
    const { port, token } = loadEndpointConfig();
    // The endpoint answers within ANSWER_WITHIN_MS, whatever holds the lake.
    const response = await fetch(`http://127.0.0.1:${port}/query`, { method: "POST", headers: { authorization: `Bearer ${token}` }, body: sql, signal: AbortSignal.timeout(QUERY_WITHIN_MS) })
      .catch((error: unknown) => Promise.reject(new Error(`the lake's query endpoint did not answer: ${error instanceof Error ? error.message : String(error)}`)));
    if (!response.ok) throw new Error((await response.text()).trim());
    // The endpoint answers rows.
    console.log(format((await response.json()) as AnsweredRow[], output));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
