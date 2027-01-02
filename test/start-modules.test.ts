/** What alasio loads as it starts: src/main.ts, and all it imports. */
import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "node:test";

import { loadedBy } from "./support/loaded.ts";

test("alasio's start loads no Redis client, as nothing of alasio's uses one: @effect/platform-node is imported by its modules, not its index, which exports its Redis layer", () => {
  const loaded = loadedBy(join(import.meta.dirname, "../src/main.ts"));
  // What it loads at all, so that the test fails were main's modules not followed.
  assert.ok(loaded.includes("src/alasio.ts"), `alasio's start loads ${loaded.length} modules, none of them src/alasio.ts`);
  assert.deepEqual(loaded.filter((path) => /node_modules\/(?:@redis\/|redis\/)/u.test(path)).slice(0, 5), []);
});
