/**
 * Tries tasks against a bayma, without any save: each set up, marked, looked at, asked its first call and
 * verified, its cells' times said; and closed.
 *
 *   node try.ts <url> <token file> <workspace> <task>/<size>...
 */
import { createHash } from "node:crypto";
import { chmodSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { join } from "node:path";

import { Bayma } from "./driver.ts";
import { taskCells } from "./tasks.ts";
import type { Call } from "./tasks/task.ts";

const [url = "", tokenFile = "", root = "", ...asked] = process.argv.slice(2);
const source = (name: string) => readFileSync(new URL(`./fixtures/${name}`, import.meta.url), "utf8");
for (const each of asked) {
  const [fixture = "", size = "1"] = each.split("/");
  const workspace = mkdtempSync(join(root, "try-"));
  chmodSync(workspace, 0o755);
  const bayma = await Bayma.connect({ url, headers: { Authorization: `Bearer ${readFileSync(tokenFile, "utf8").trim()}` } });
  const marker = createHash("sha256").update(`try/${fixture}`).digest("hex");
  const cells = taskCells({ fixture, sizeMib: Number(size), runId: "try", workspace, marker }, source);
  const at = Date.now();
  const said: Record<string, unknown> = {};
  let session = "";
  try {
    session = (await bayma.call<{ session: { session_id: string } }>("session.create", { runtime: cells.runtime, title: each, cwd: workspace })).session.session_id;
    said["created_ms"] = Date.now() - at;
    const times: number[] = [];
    for (const [index, cell] of cells.define.entries()) {
      const from = Date.now();
      const { stdout, stderr } = await bayma.exec(session, cell).catch((error: unknown) => { throw new Error(`cell ${index}: ${String(error).slice(0, 3000)}`); });
      times.push(Date.now() - from);
      if (stderr.includes("SETUP:")) throw new Error(stderr.slice(0, 500));
      if (index === cells.define.length - 1) said["installed"] = stdout.trim().slice(0, 300);
    }
    said["cells_ms"] = times;
    for (const call of ["baseline", "mark", "gaps", "first", "verify"] as readonly Call[]) {
      if (cells.calls[call] === "") continue;
      const from = Date.now();
      const { value } = await bayma.bench(session, cells.calls[call]);
      said[call] = { ...(value as object), took_ms: Date.now() - from };
    }
  } catch (error) {
    said["failed"] = String(error instanceof Error ? error.message : error).slice(0, 3500);
  } finally {
    if (session) await bayma.call("session.close", { session_id: session }).catch(() => {});
    await bayma.close();
    rmSync(workspace, { recursive: true, force: true });
  }
  console.log(each, JSON.stringify(said).replaceAll(/"marker":"\w+",?/gu, ""));
}
