/**
 * The clears of the workspaces' caches the node agent makes (./agent.ts clearCache), counted for
 * what watches a workspace's: a fetch of its images, or a keeping of an image's pages metadata,
 * which keeps nothing it began before a clear. A workspace is counted only while something
 * watches it, so that what the agent keeps of them is of the workspaces watched now.
 */

/** A watch of the clears of a workspace's cache, as watch begins it. */
export interface ClearsWatch {
  /** Whether the workspace's cache was cleared since the watch began. */
  readonly cleared: () => boolean;
  /** Ends the watch, as its watcher must once done, however it ended: once, whatever calls it again. */
  readonly done: () => void;
}

/** The clears of the workspaces' caches, as the module says. */
export interface Clears {
  /** Counts a clear of the cache of the workspace `name`, where something watches it. */
  readonly cleared: (name: string) => void;
  /** Watches the clears of the cache of the workspace `name` from now. */
  readonly watch: (name: string) => ClearsWatch;
  /** How many workspaces are counted now: those watched. */
  readonly counted: () => number;
}

/** No clear counted of any workspace yet, none watched. */
export function makeClears(): Clears {
  const counts = new Map<string, { cleared: number; watching: number }>();
  return {
    cleared: (name) => {
      const count = counts.get(name);
      if (count !== undefined) count.cleared += 1;
    },
    watch: (name) => {
      const count = counts.get(name) ?? { cleared: 0, watching: 0 };
      counts.set(name, count);
      count.watching += 1;
      const at = count.cleared;
      let watching = true;
      return {
        cleared: () => count.cleared !== at,
        done: () => {
          if (!watching) return;
          watching = false;
          count.watching -= 1;
          if (count.watching === 0) counts.delete(name);
        },
      };
    },
    counted: () => counts.size,
  };
}
