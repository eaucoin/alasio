/**
 * A file or a directory watched for changes, each told of twice: as it is reported, and a moment after the last report of its
 * file. Bun drops a change within about 2 ms of one of the same file it reported, so a file written in several writes, as Codex
 * writes a rollout, would be left as it was before the last of them.
 */
import { type FSWatcher, watch, type WatchListener, type WatchOptionsWithStringEncoding } from "node:fs";

/** How long after a report of a file it is told of again: well past what Bun drops changes within. */
const AGAIN_AFTER_MS = 50;

/** Watches `path` as node:fs does, `onChange` told of each change twice, as the module says. */
export function watchTwice(path: string, options: WatchOptionsWithStringEncoding, onChange: WatchListener<string>): FSWatcher {
  const again = new Map<string | null, NodeJS.Timeout>();
  const watcher = watch(path, options, (event, filename) => {
    clearTimeout(again.get(filename));
    again.set(filename, setTimeout(() => {
      again.delete(filename);
      onChange(event, filename);
    }, AGAIN_AFTER_MS));
    onChange(event, filename);
  });
  watcher.once("close", () => again.forEach((timer) => clearTimeout(timer)));
  return watcher;
}
