/** Watching for changes (src/shared/watch.ts): the last of several writes of a file is told of, however soon it comes after another. */
import assert from "node:assert/strict";
import { appendFileSync, mkdtempSync, rmSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { watchTwice } from "../src/shared/watch.ts";

test("a file is told of once it holds all that was written to it, its writes each within a moment of the last; and closed, nothing more is", async (t) => {
  const directory = mkdtempSync(join(tmpdir(), "alasio-watch-"));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  const file = join(directory, "rollout");
  const sizes: number[] = [];
  const watcher = watchTwice(directory, { recursive: true }, (_event, filename) => void (filename === "rollout" && sizes.push(statSync(file).size)));
  t.after(() => watcher.close());
  for (let write = 0; write < 20; write += 1) {
    appendFileSync(file, "x".repeat(100));
    await sleep(1);
  }
  for (const deadline = Date.now() + 2_000; sizes.at(-1) !== 2_000 && Date.now() < deadline; ) await sleep(5);
  assert.equal(sizes.at(-1), 2_000);
  appendFileSync(file, "x");
  await sleep(10);
  watcher.close();
  const told = sizes.length;
  await sleep(100);
  assert.equal(sizes.length, told);
});
