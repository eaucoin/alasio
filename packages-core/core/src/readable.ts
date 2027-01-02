/** What a stream of Node's gives. */
import * as NodeStream from "@effect/platform-node/NodeStream";
import * as Stream from "effect/Stream";

const UTF8 = new TextEncoder();

/**
 * The bytes `readable` gives, until it ends or can be read no more. One of Node's may give text in
 * their place, whatever its type says, whose UTF-8 is what is meant.
 */
export const bytesFrom = (
  readable: NodeJS.ReadableStream,
): Stream.Stream<Uint8Array> =>
  NodeStream.fromReadable<Uint8Array | string>({
    evaluate: () => readable,
    closeOnDone: false,
  }).pipe(
    Stream.catch(() => Stream.empty),
    Stream.map((chunk) =>
      typeof chunk === "string" ? UTF8.encode(chunk) : chunk,
    ),
  );
