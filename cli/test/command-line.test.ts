/**
 * alasio's command line as it is from outside, held to what it was when it was recorded
 * (./rendered/command-line.json): what each command says of itself, how it refuses what it is
 * told wrongly, and what it says where alasio was never set up, or its config is not one; each
 * with what it exits with. Recorded again with RECORD=1, as ./rendered.test.ts is.
 */
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

import { VERSION } from "../src/release.ts";
import { differences, type Json, written } from "./support/rendered.ts";

const MAIN = fileURLToPath(new URL("../src/main.ts", import.meta.url));
const FILE = new URL("./rendered/command-line.json", import.meta.url);

/** What `alasio` with `args` says and exits with, in a home that holds nothing, told of no cluster. */
const alasio = (home: string, args: readonly string[]): Promise<{ readonly code: Json; readonly out: string; readonly err: string }> =>
  new Promise((resolve) => {
    const env = { HOME: home, PATH: process.env["PATH"], KUBECONFIG: join(home, "none"), NO_COLOR: "1" };
    const child = execFile(process.execPath, [MAIN, ...args], { env, timeout: 60_000 }, (error, out, err) => {
      const said = (text: string) => text.replaceAll(home, "<home>").replaceAll(VERSION, "<version>");
      resolve({ code: error === null ? 0 : (error.code ?? error.signal ?? "ended") as Json, out: said(out), err: said(err) });
    });
    child.stdin?.end();
  });

/** The subcommands `help` lists. */
const subcommandsOf = (help: string): readonly string[] =>
  (help.split("SUBCOMMANDS\n")[1] ?? "").split("\n").flatMap((line) => /^ {2}([a-z-]+) /u.exec(line)?.[1] ?? []);

/** How many run at once: each is most of a processor's second. */
const AT_ONCE = 4;

/** The help `command` gave. */
const helpOf = (said: ReadonlyMap<string, Said>, command: readonly string[]): string => said.get(["alasio", ...command, "--help"].join(" "))?.out.join("\n") ?? "";

/** What a command said, its lines each. */
type Said = { readonly code: Json; readonly out: readonly string[]; readonly err: readonly string[] };

const lines = (text: string): readonly string[] => (text === "" ? [] : text.split("\n"));

test("alasio's command line is as recorded", { timeout: 300_000 }, async (t) => {
  const home = mkdtempSync(join(tmpdir(), "alasio-line-"));
  t.after(() => rmSync(home, { recursive: true, force: true }));
  writeFileSync(join(home, "not-json"), "{");
  writeFileSync(join(home, "no-target"), JSON.stringify({ install: {} }));
  writeFileSync(join(home, "unknown-key"), JSON.stringify({ target: { kubeconfig: {} }, install: { sessions: { frozen: true } } }));
  const said = new Map<string, Said>();
  const ask = async (...args: readonly string[]) => {
    const { code, out, err } = await alasio(home, args);
    said.set(["alasio", ...args].join(" ").replaceAll(home, "<home>"), { code, out: lines(out), err: lines(err) });
    return out;
  };
  /** Asks each of `questions`, a few at once. */
  const askEach = async (questions: readonly (readonly string[])[]) => {
    const left = questions.values();
    await Promise.all(Array.from({ length: AT_ONCE }, async () => {
      for (const question of left) await ask(...question);
    }));
  };
  const top = subcommandsOf(await ask("--help")).map((name) => [name]);
  await askEach(top.map((command) => [...command, "--help"]));
  const under = top.flatMap((command) => subcommandsOf(helpOf(said, command)).map((name) => [...command, name]));
  await askEach(under.map((command) => [...command, "--help"]));
  await askEach([
    ["--version"],
    ["nothing"],
    ["up", "--nothing"],
    ...["bash", "zsh", "fish"].map((shell) => ["--completions", shell]),
    // Where nothing is set up, none does anything. But init, which sets it up, would.
    ...[...top, ...under].filter(([name]) => name !== "init"),
    ...["not-json", "no-target", "unknown-key"].map((config) => ["up", "--config", join(home, config)]),
  ]);

  const now: Json = Object.fromEntries([...said].toSorted(([a], [b]) => (a < b ? -1 : 1)));
  if (process.env["RECORD"] === "1") writeFileSync(FILE, `${written(now)}\n`);
  const different = differences(JSON.parse(readFileSync(FILE, "utf8")) as Json, now);
  assert.equal(different.length, 0, different.slice(0, 40).map(([path, was, is]) => `${path}\n    was ${JSON.stringify(was)}\n    is  ${JSON.stringify(is)}`).join("\n"));
});
