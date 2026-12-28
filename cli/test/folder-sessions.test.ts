/**
 * What an upgrade says becomes of folder conversations' open REPL sessions (cli/src/folder-sessions.ts).
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { describeSessions, foldersOf, RUNTIMES_LABEL, runtimesIn } from "../src/folder-sessions.ts";

test("says which open REPL sessions come back whole, and which from their checkpoints alone, by whether their runtime changes", () => {
  const before = { bun: "1", python: "1", rust: "1" };
  assert.deepEqual(describeSessions({}, before, before), []);
  assert.deepEqual(describeSessions({ bun: 2, python: 1 }, before, { ...before, rust: "2" }), ["bayma changes, and the folder conversations' 3 open REPL sessions come back whole"]);
  const [some = "", ...none] = describeSessions({ bun: 2, rust: 1 }, before, { ...before, rust: "2" });
  assert.deepEqual(none, []);
  assert.match(some, /^bayma changes: of the folder conversations' 3 open REPL sessions, 1 \(1 rust\) lose their live state, .*; the others come back whole$/u);
  // One the image before does not say is of a runtime not known to be the same.
  assert.match(describeSessions({ go: 1 }, before, before)[0] ?? "", /1 open REPL session, 1 \(1 go\) lose their live state, .* when it next runs$/u);
});

test("says so where an image does not say its runtimes", () => {
  for (const [before, after] of [[null, {}], [{}, null]] as const) assert.match(describeSessions({ python: 1, bun: 1 }, before, after)[0] ?? "", /2 open REPL sessions \(1 bun, 1 python\) the new one brings back whole could not be told/u);
});

test("reads an image's runtimes of its label, and knows those of bayma 0.15.19, which has none", () => {
  const digests = { bun: "1" };
  assert.deepEqual(runtimesIn("ghcr.io/example/agent:1", { [RUNTIMES_LABEL]: JSON.stringify(digests) }), digests);
  for (const image of ["ghcr.io/eaucoin/bayma:0.15.19@sha256:1", "ghcr.io/eaucoin/alasio-agent:10.0.43@sha256:1"]) {
    assert.deepEqual(Object.keys(runtimesIn(image, {}) ?? {}).sort(), ["bun", "c", "cpp", "dotnet-script", "go", "lean", "python", "rust"]);
    assert.deepEqual(runtimesIn(image, { [RUNTIMES_LABEL]: JSON.stringify(digests) }), digests);
  }
  for (const image of ["ghcr.io/eaucoin/bayma:0.15.7@sha256:1", "ghcr.io/eaucoin/alasio-agent:10.0.42@sha256:1"]) assert.equal(runtimesIn(image, {}), null);
});

test("finds the image folder instances run bayma from, and where they keep its state, in the gateway's configuration", () => {
  const config = (folders: unknown) => JSON.stringify({ more: 1, folders });
  const template = (name: string) => ({ metadata: {}, spec: { containers: [{ name, image: "ghcr.io/example/agent@sha256:1", command: [] }] } });
  assert.deepEqual(foldersOf(config({ stateRoot: "/state", template: template("bayma") })), { image: "ghcr.io/example/agent@sha256:1", stateRoot: "/state" });
  for (const none of [undefined, "", "{", config(null), config({ stateRoot: "/state", template: template("other") })]) assert.equal(foldersOf(none), null);
});
