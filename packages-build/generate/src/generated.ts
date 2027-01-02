/**
 * A package that is written rather than kept: from a description of its own, in its directory,
 * which is what is used of a source elsewhere. Writing it asks nothing of the network; only taking
 * the description again does.
 */
import { Effect, FileSystem, Path, Schema } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";

/** Why a package could not be written. */
interface Refusal {
  readonly message: string;
}

/** A package to write, and what from. */
export interface Generated {
  readonly directory: string;
  /** What its description is of: fixed by its hash, so that it is what it was. */
  readonly source: { readonly url: string; readonly sha256: string };
  /** The description, of what is used of `source`. */
  readonly describe: (source: string) => Effect.Effect<Schema.Json, Refusal>;
  /** The package's index, from its description. */
  readonly write: (description: string) => Effect.Effect<string, Refusal>;
}

/** What is at a source is not what it was. */
export class SourceChanged extends Schema.TaggedError<SourceChanged>()(
  "SourceChanged",
  { url: Schema.String, expected: Schema.String, actual: Schema.String },
) {
  override get message(): string {
    return `${this.url} has the sha256 ${this.actual}, where ${this.expected} is expected`;
  }
}

const placesOf = Effect.fnUntraced(function* (root: string, of: Generated) {
  const path = yield* Path.Path;
  return {
    description: path.join(root, of.directory, "description.json"),
    index: path.join(root, of.directory, "src", "index.ts"),
  };
});

/** Takes the description of `of` from its source again. */
export const describeAgain = Effect.fn("describeAgain")(function* (
  root: string,
  of: Generated,
) {
  const fs = yield* FileSystem.FileSystem;
  const { description } = yield* placesOf(root, of);
  const source = yield* Effect.flatMap(
    HttpClient.get(of.source.url),
    (response) =>
      Effect.flatMap(
        HttpClientResponse.filterStatusOk(response),
        ({ text }) => text,
      ),
  );
  const actual = new Bun.CryptoHasher("sha256").update(source).digest("hex");
  yield* actual === of.source.sha256
    ? Effect.void
    : new SourceChanged({
        url: of.source.url,
        expected: of.source.sha256,
        actual,
      });
  const described = yield* of.describe(source);
  yield* fs.writeFileString(
    description,
    `${JSON.stringify(described, null, 2)}\n`,
  );
});

/** What the index of `of` is, and what its description says it should be. */
const both = Effect.fnUntraced(function* (root: string, of: Generated) {
  const fs = yield* FileSystem.FileSystem;
  const places = yield* placesOf(root, of);
  const written = yield* Effect.flatMap(
    fs.readFileString(places.description),
    of.write,
  );
  const kept = yield* Effect.orElseSucceed(
    fs.readFileString(places.index),
    () => "",
  );
  return { index: places.index, written, kept };
});

/** Writes `of` from its description. */
export const write = Effect.fn("write")(function* (
  root: string,
  of: Generated,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const { index, written } = yield* both(root, of);
  yield* fs.makeDirectory(path.dirname(index), { recursive: true });
  yield* fs.writeFileString(index, written);
});

/** What is wrong with `of`: that it is not what its description says. */
export const problems = Effect.fn("problems")(function* (
  root: string,
  of: Generated,
) {
  const { written, kept } = yield* both(root, of);
  return written === kept
    ? []
    : [
        `${of.directory}: src/index.ts is not what description.json says: run bun run generate`,
      ];
});
