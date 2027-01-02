/**
 * Tokens read from files, so that they stay out of the process's arguments and environment, which
 * other processes can read.
 */
import { Effect, FileSystem, type PlatformError, Schema } from "effect";

/** A file that holds no token, or one with whitespace about it. */
export class NoToken extends Schema.TaggedError<NoToken>()("NoToken", {
  /** What the token is of. */
  name: Schema.String,
}) {
  override get message(): string {
    return `${this.name} must be non-empty, with no surrounding whitespace`;
  }
}

/** The token `file` holds, `name`d in what is wrong with it. The file may end its line. */
export const readTokenFile = (
  file: string,
  name: string,
): Effect.Effect<
  string,
  NoToken | PlatformError.PlatformError,
  FileSystem.FileSystem
> =>
  Effect.gen(function* () {
    const files = yield* FileSystem.FileSystem;
    const token = (yield* files.readFileString(file)).trimEnd();
    return token === "" || token !== token.trim()
      ? yield* new NoToken({ name })
      : token;
  });
