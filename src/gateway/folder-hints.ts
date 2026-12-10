/**
 * Which folder instance each Telegram chat's last turn ran in (./promotes.ts), kept where the
 * gateway's restarts do not forget it: a folder instance's own binding Lease goes as it is
 * released, and the gateway starts again at every upgrade, which lets the instances of a changed
 * template go too, so the first message after one would find nothing to promote. A Lease of its
 * own of each folder instance a chat's turn ran in, in the folder namespace (`folder-hint-<hash
 * of its key>`, labelled FOLDER_HINT_LABEL), records its key, which names its harness and its
 * chat's conversation, and when a turn of it was last told: nothing of any message.
 *
 * - Told: as alasio tells the gateway a chat's turn ran in a folder instance, its Lease is
 *   written where the chat's key is not the one this replica wrote last for it, so a chat's turns
 *   write nothing more while its key stays: its first turn after the gateway started, and each
 *   that switches its harness.
 * - Recalled: as a chat's message comes with no hint in memory, the chat's folder instances'
 *   Leases are read, one of each harness, and the one told last is the chat's.
 * - Forgotten: as a chat's turn runs in a session, its Leases deleted, so a promote never makes a
 *   folder instance of a chat that has none now; and as alasio is uninstalled, every one
 *   (cli/src/commands/uninstall.ts). Not as a folder instance is let go, by its caller
 *   (`alasio folder restart`, its chat's restart button) or an upgrade, or as it idles: its chat
 *   works in its folder still, and its next message promotes it.
 */
import type { V1Lease } from "@kubernetes/client-node";
import { Clock, Effect } from "effect";

import { KEY_ANNOTATION } from "../binder/names.ts";
import { hasStatus, type KubeApiError, KubeClient } from "../kube/client.ts";
import { FOLDER_HINT_LABEL, folderHintLease, folderKeysOfChat } from "./names.ts";

/** The annotation of a folder instance's hint's Lease that says when a turn of it was last told, in milliseconds. */
export const TOLD_ANNOTATION = "alasio.dev/told-at";

/** The folder instances' hints, as the module says. */
export interface FolderHints {
  /** Records that the chat `chat`'s turn ran in the folder instance `key`, where this replica did not record that last. */
  readonly told: (chat: string, key: string) => Effect.Effect<void, KubeApiError>;
  /** The folder instance the chat `chat`'s last turn ran in, as recorded; null where none is. */
  readonly recalled: (chat: string) => Effect.Effect<string | null, KubeApiError>;
  /** Forgets the chat `chat`'s folder instances, each harness's, as its turn ran in a session. */
  readonly forgetChat: (chat: string) => Effect.Effect<void, KubeApiError>;
}

/** The folder instances' hints of the folder namespace `namespace`, as the module says. */
export const makeFolderHints = Effect.fnUntraced(function*(namespace: string): Effect.fn.Return<FolderHints, never, KubeClient> {
  const kube = yield* KubeClient;
  /** The key this replica recorded last of each chat, by its chat. */
  const recorded = new Map<string, string>();
  const LEASE = ["coordination.k8s.io/v1", "Lease"] as const;

  const removed = (key: string) => kube.remove(...LEASE, namespace, folderHintLease(key)).pipe(Effect.catchIf(hasStatus(404), () => Effect.void));

  const told = (chat: string, key: string): Effect.Effect<void, KubeApiError> =>
    Effect.gen(function*() {
      if (recorded.get(chat) === key) return;
      const now = String(yield* Clock.currentTimeMillis);
      const annotations = { [KEY_ANNOTATION]: key, [TOLD_ANNOTATION]: now };
      yield* kube.create<V1Lease>({ apiVersion: "coordination.k8s.io/v1", kind: "Lease", metadata: { name: folderHintLease(key), namespace, labels: { [FOLDER_HINT_LABEL]: "true" }, annotations } }).pipe(
        Effect.catchIf(hasStatus(409), () => kube.patch(...LEASE, namespace, folderHintLease(key), { metadata: { annotations } })),
      );
      recorded.set(chat, key);
    });

  const recalled = (chat: string): Effect.Effect<string | null, KubeApiError> =>
    Effect.gen(function*() {
      const leases = yield* Effect.forEach(folderKeysOfChat(chat), (key) => Effect.map(kube.read(...LEASE, namespace, folderHintLease(key)), (lease) => ({ key, lease: lease as V1Lease | null })));
      const told = leases.flatMap(({ key, lease }) => {
        // Its own key alone, as recorded, so no Lease of a hash's other key is taken for it.
        const at = Number(lease?.metadata?.annotations?.[TOLD_ANNOTATION]);
        return lease?.metadata?.annotations?.[KEY_ANNOTATION] === key && Number.isFinite(at) ? [{ key, at }] : [];
      });
      return told.toSorted((a, b) => b.at - a.at)[0]?.key ?? null;
    });

  const forgetChat = (chat: string): Effect.Effect<void, KubeApiError> =>
    Effect.andThen(Effect.sync(() => recorded.delete(chat)), Effect.forEach(folderKeysOfChat(chat), removed, { discard: true }));

  return { told, recalled, forgetChat };
});
