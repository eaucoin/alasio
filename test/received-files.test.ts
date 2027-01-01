/**
 * The files the operator sends, where their agent reads them (src/telegram/files.ts): a folder
 * conversation's, in the operator's home on the machine, theirs alone to read, kept while
 * prompts name them and removed once none has for RECEIVED_KEPT.
 */
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { test, type TestContext } from "node:test";

import { Duration, Effect, Layer } from "effect";

import { Store } from "../src/persistence/store.ts";
import { RECEIVED_KEPT, ReceivedFiles } from "../src/telegram/files.ts";
import { parseWorkspace } from "../src/workspace/kind.ts";
import { run, testStore } from "./support/store.ts";

const FOLDER = parseWorkspace("/work");

/** The received files of a store of the test's, written in a directory of an operator's home not made yet, and what keeps a document of `content` there. */
async function receivedFiles(t: TestContext) {
  const store = await testStore();
  const home = mkdtempSync(join(tmpdir(), "alasio-received-"));
  t.after(() => rmSync(home, { recursive: true, force: true }));
  const receivedDir = join(home, ".alasio", "received");
  const conversationId = await run(store.upsertConversation({ chatId: "41", user: { id: 41 } }));
  const files = await Effect.runPromise(Effect.provide(ReceivedFiles, ReceivedFiles.layer({ receivedDir }).pipe(Layer.provide(Layer.succeed(Store, store)))));
  const keep = async (name: string, content: Buffer) => {
    const messageId = await run(store.insertMessage({ conversationId, direction: "in", kind: "file", text: name }));
    return await run(files.keep({ conversationId, messageId, file: { kind: "document", file_id: name, file_unique_id: name, file_name: name }, name, content, sha256: createHash("sha256").update(content).digest("hex") }, FOLDER));
  };
  return { receivedDir, files, keep, materialize: (...ids: string[]) => Effect.runPromise(files.materialize(ids, FOLDER)) };
}

/** Marks `path` last named longer ago than a file is kept. */
function age(path: string): void {
  const at = new Date(Date.now() - Duration.toMillis(RECEIVED_KEPT) - 60_000);
  utimesSync(path, at, at);
}

test("a folder conversation's file is written whole in the operator's home, theirs alone to read, and left as it is while it is there", async (t) => {
  const { receivedDir, keep, materialize } = await receivedFiles(t);
  // Not text, as an archive is not.
  const content = Buffer.from([0x50, 0x4b, 0x03, 0x04, 0x00, 0xff, 0xfe, 0x80]);
  const { id, path } = await keep("fonts.zip", content);
  assert.equal(path, join(receivedDir, id, "fonts.zip"));
  assert.equal(existsSync(receivedDir), false, "kept in the store alone until a turn names it");
  await materialize(id);
  assert.deepEqual(readFileSync(path), content);
  assert.deepEqual([receivedDir, dirname(path), path].map((each) => statSync(each).mode & 0o077), [0, 0, 0]);
  // What the agent made of it since is not written over.
  writeFileSync(path, "changed");
  await materialize(id);
  assert.equal(readFileSync(path, "utf8"), "changed");
  // Gone, it is written again from the store.
  rmSync(dirname(path), { recursive: true });
  await materialize(id);
  assert.deepEqual(readFileSync(path), content);
  assert.deepEqual(readdirSync(receivedDir), [id]);
});

test("a folder conversation's files no prompt has named for as long as they are kept are removed as another is written; one named again is not, nor one the agent put something beside", async (t) => {
  const { receivedDir, keep, materialize } = await receivedFiles(t);
  const [unused, named, unpacked, next] = [await keep("unused.txt", Buffer.from("a")), await keep("named.txt", Buffer.from("b")), await keep("unpacked.zip", Buffer.from("c")), await keep("next.txt", Buffer.from("d"))];
  await materialize(unused.id, named.id, unpacked.id);
  writeFileSync(join(dirname(unpacked.path), "notes.txt"), "the agent's own");
  const cutShort = join(receivedDir, ".partial-cut");
  mkdirSync(cutShort);
  for (const path of [dirname(unused.path), dirname(named.path), dirname(unpacked.path), cutShort]) age(path);
  await materialize(named.id, next.id);
  assert.deepEqual(readdirSync(receivedDir).sort(), [named.id, unpacked.id, next.id].sort());
  // The store keeps it, so a prompt that names it again finds it again.
  await materialize(unused.id);
  assert.equal(readFileSync(unused.path, "utf8"), "a");
});

test("a folder conversation's file that cannot be written fails the write, saying why", async (t) => {
  const { receivedDir, files, keep } = await receivedFiles(t);
  const { id } = await keep("report.txt", Buffer.from("a report"));
  mkdirSync(dirname(receivedDir), { recursive: true });
  writeFileSync(receivedDir, "in its way");
  const failed = await Effect.runPromise(Effect.flip(files.materialize([id], FOLDER)));
  assert.equal(failed._tag, "ReceivedFileError");
  assert.match(failed.message, /ENOTDIR|EEXIST/u);
});
