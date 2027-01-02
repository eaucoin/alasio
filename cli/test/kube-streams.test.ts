/** What the command line gives a command it runs in a container, and a connection it forwards to a pod. */
import assert from "node:assert/strict";
import { Readable } from "node:stream";
import { test } from "node:test";

import { Effect, Stream } from "effect";

import { bytesFrom } from "../src/kube/api.ts";

const given = (readable: Readable): Promise<string> => Effect.runPromise(bytesFrom(readable).pipe(Stream.decodeText(), Stream.mkString));

test("text and bytes a stream of Node's gives reach the container as the bytes they are", async () => {
  assert.equal(await given(Readable.from(["authorization: Bearer é\n"])), "authorization: Bearer é\n");
  assert.equal(await given(Readable.from([Buffer.from("raw\n"), "text\n"])), "raw\ntext\n");
});

test("a stream that can be read no more ends what the container reads", async () => {
  const broken = Readable.from((async function*() {
    yield "read\n";
    throw new Error("the terminal is gone");
  })());
  assert.equal(await given(broken), "read\n");
});
