import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";

import { TESTS_ENDED } from "./support/tests-ended.ts";

// The test files that held their process open past their tests, which ended only as the run's --test-force-exit ended it,
// each run as package.json's test script runs it, without that flag: its tests pass, and its process ends on its own soon
// after them. The script keeps the flag (./runner.test.ts), which ends the run past a test that never ends, and so would
// hide a file that never does.

const root = join(import.meta.dirname, "..");
const script = (JSON.parse(readFileSync(join(root, "package.json"), "utf8")) as { readonly scripts: Readonly<Record<string, string>> }).scripts["test"] ?? "";

/**
 * How long a file's process may take to end once its tests have: the stop of its API server, given ten seconds before it is
 * killed (./support/kube-apiserver.ts), and ten more.
 */
const ENDS_WITHIN_MS = 20_000;

/**
 * `file` run as the test script runs a file, in a process of its own, without --test-force-exit: how it exited, what it said,
 * and whether it ended within `withinMs` of its tests' end; one that did not, killed.
 */
async function ran(file: string, withinMs: number, signal: AbortSignal): Promise<{ readonly code: number | null; readonly said: string; readonly ended: boolean }> {
  const words = script.split(" ").filter((word) => (!word.endsWith(".ts") || word.includes("tooling/")) && word !== "--test-force-exit");
  assert.equal(words[0], "node", script);
  // As a run of its own, not one within this test's, which the runner says by its environment.
  const { NODE_TEST_CONTEXT: _within, ...env } = process.env;
  const child = spawn(process.execPath, ["--import", "./test/support/tests-ended.ts", ...words.slice(1), "--test-isolation=none", file], { cwd: root, env, signal, stdio: ["ignore", "pipe", "pipe"] });
  let said = "";
  let bound: NodeJS.Timeout | undefined;
  let ended = true;
  const exited = new Promise<number | null>((resolve) => child.once("close", (code) => resolve(code)));
  child.on("error", () => {});
  child.stdout.on("data", (chunk: Buffer) => void (said += chunk.toString()));
  child.stderr.on("data", (chunk: Buffer) => {
    said += chunk.toString();
    if (bound === undefined && said.includes(TESTS_ENDED)) {
      bound = setTimeout(() => {
        ended = false;
        child.kill("SIGKILL");
      }, withinMs);
    }
  });
  const code = await exited;
  clearTimeout(bound);
  return { code, said: said.slice(-8192), ended };
}

test("a file whose test leaves a timer running is held open past its tests, and killed, failing the check", async (t) => {
  const { said, ended } = await ran("test/fixtures/suites/holds-open.fixture.ts", 2_000, t.signal);
  assert.match(said, /✔ passes, its timer left running/u);
  assert.equal(ended, false, said);
});

test("a file whose tests leave nothing running ends on its own once they have", async (t) => {
  const { code, said, ended } = await ran("test/fixtures/suites/builds.fixture.ts", 2_000, t.signal);
  assert.equal(code, 0, said);
  assert.ok(ended, said);
});

for (const file of ["test/agent-calls.test.ts", "test/gateway-freezes.test.ts", "test/gateway-promotes.test.ts", "test/gateway-sessions.test.ts", "test/gateway-tiers.test.ts", "test/http-serve.test.ts", "test/lake-drain.test.ts", "test/node-agent-freeze.test.ts", "test/node-agent.test.ts", "test/upgrades.test.ts"]) {
  test(`${file} passes, and its process ends on its own within ${ENDS_WITHIN_MS / 1000} s of its tests' end`, { timeout: 1_200_000 }, async (t) => {
    const { code, said, ended } = await ran(file, ENDS_WITHIN_MS, t.signal);
    assert.ok(ended, `${file} was held open past ${ENDS_WITHIN_MS / 1000} s after its tests ended, having said:\n${said}`);
    assert.equal(code, 0, said);
  });
}
