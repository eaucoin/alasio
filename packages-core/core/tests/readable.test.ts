/** What is read of a stream of Node's. */
import { bytesFrom } from "@alasio/core/readable";
import { expect, live } from "@alasio/testing";
import { Effect, Stream } from "effect";
// eslint-disable-next-line no-restricted-imports -- what is read here is Node's own
import { Readable } from "node:stream";

const given = (chunks: Iterable<unknown> | AsyncIterable<unknown>) =>
  Stream.runCollect(
    Stream.map(bytesFrom(Readable.from(chunks)), (bytes) => bytes.toHex()),
  );

live(
  "text and bytes are read as the bytes they are",
  Effect.gen(function* () {
    expect(yield* given(["Bearer é", new TextEncoder().encode("raw")])).toEqual(
      ["42656172657220c3a9", "726177"],
    );
  }),
);

live(
  "one that can be read no more ends there",
  Effect.gen(function* () {
    const broken = Stream.toAsyncIterable(
      Stream.concat(Stream.make("read"), Stream.fail("the terminal is gone")),
    );
    expect(yield* given(broken)).toEqual(["72656164"]);
  }),
);
