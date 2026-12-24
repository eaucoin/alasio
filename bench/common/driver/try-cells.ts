/**
 * Runs random programs of cells against a bayma, without any save, and says which went wrong.
 *
 *   node try-cells.ts <url> <token file> <workspace> <runtime,...> <first seed> <last seed> [<cells>] [plain]
 */
import { readFileSync } from "node:fs";

import { cellProgram } from "./cells.ts";
import { Bayma } from "./driver.ts";
import { created, steps } from "./task-run.ts";
import type { Runtime } from "./tasks/task.ts";

const [url = "", tokenFile = "", workspace = "", runtimes = "", first = "0", last = "0", count = "24", plain] = process.argv.slice(2);
const bayma = await Bayma.connect({ url, headers: { Authorization: `Bearer ${readFileSync(tokenFile, "utf8").trim()}` } });
for (let seed = Number(first); seed <= Number(last); seed++) {
  for (const runtime of runtimes.split(",") as Runtime[]) {
    const { cells } = cellProgram(runtime, seed, { count: Number(count), rough: plain === undefined });
    const at = Date.now();
    const id = await created(bayma, runtime, workspace, []);
    const wrong = await steps(bayma, id, cells).catch((error: unknown) => String(error));
    console.log(`${runtime} ${seed} ${Date.now() - at} ms: ${wrong ?? "right"}`);
    await bayma.call("session.close", { session_id: id });
  }
}
await bayma.close();
