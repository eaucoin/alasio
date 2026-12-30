/**
 * The images earlier releases of alasio ran, which an upgrade leaves on the machine's disk: k3s's
 * kubelet collects unused images only once the disk is nearly full (./k3s.ts KUBELET_ARGS), so
 * each upgrade would leave its predecessors' there, gigabytes a release, until one had no room for
 * its own. An upgrade to another release deletes them first, before it pulls any, keeping those of
 * the release it replaces, which runs on meanwhile, and which going back to then pulls none of.
 *
 * Only what is alasio's: an image of a repository this release's or the last one's images are of,
 * or those of releases before were (FORMER_REPOSITORIES), held by its digest alone, as alasio
 * pins every image, and by no tag; that no container of the
 * node is of, ended or not, no workload or pod of the cluster names, whoever's, and containerd
 * does not pin. Each is deleted by its id, one at a time, never by a prune, which counts no pod's
 * sandbox. One that could not be is left, with the rest, to the next upgrade.
 */
import { Effect, Schema } from "effect";

import { normalizedReference } from "./k3s.ts";
import { type RootCommandFailed, RootSystem } from "./machine.ts";

/**
 * The repositories releases of alasio ran images of that this one names no more, each by its name as containerd's CRI has it:
 * one a release stops running is added here, as the upgrades after the next would leave its images for good.
 */
export const FORMER_REPOSITORIES = [
  // The folder instances', until 10.0.43 ran them on the sandboxes' own image.
  "ghcr.io/eaucoin/bayma",
  "docker.io/juicedata/juicefs-csi-driver",
  "docker.io/otel/opentelemetry-collector-contrib",
  "registry.k8s.io/sig-storage/csi-node-driver-registrar",
  "registry.k8s.io/sig-storage/csi-resizer",
  "registry.k8s.io/sig-storage/livenessprobe",
] as const;

/** The step that has k3s, which runs, delete the images of `repositories` it holds by a digest none of `keep` is, as the module says. */
export const RemoveImages = Schema.TaggedStruct("RemoveImages", { repositories: Schema.Array(Schema.String), keep: Schema.Array(Schema.String) });
export type RemoveImages = typeof RemoveImages.Type;

/** What the step does, as alasio says it will. */
export const describeRemoveImages = (): string =>
  "have k3s delete the images only releases of alasio before the one installed ran, none that anything on the cluster runs or names";

/** An image the node holds, as crictl says it. */
const NodeImage = Schema.Struct({
  id: Schema.String,
  repoTags: Schema.optionalKey(Schema.NullOr(Schema.Array(Schema.String))),
  repoDigests: Schema.optionalKey(Schema.NullOr(Schema.Array(Schema.String))),
  pinned: Schema.optionalKey(Schema.Boolean),
});
export type NodeImage = typeof NodeImage.Type;
const NodeImages = Schema.fromJsonString(Schema.Struct({ images: Schema.Array(NodeImage) }));

/** The containers the node has, ended ones too, each with the id of the image it is of. */
const NodeContainers = Schema.fromJsonString(Schema.Struct({ containers: Schema.NullOr(Schema.Array(Schema.Struct({ imageId: Schema.String, imageRef: Schema.String }))) }));

/** The digests `value` names anywhere in it. */
export const digestsIn = (value: unknown): string[] => [...new Set(JSON.stringify(value).match(/sha256:[0-9a-f]{64}/gu) ?? [])];

/** The repository of the image `reference` names, as containerd's CRI names it. */
export const repositoryOf = (reference: string): string => normalizedReference(reference.replace(/@.*$/u, "").replace(/:[^:/]*$/u, ""));

/** Those of `images` that `step` deletes, the node's containers being of the images `used`, by id. Pure, for tests. */
export function oldImages(images: readonly NodeImage[], used: ReadonlySet<string>, { repositories, keep }: Omit<RemoveImages, "_tag">): NodeImage[] {
  return images.filter(({ id, repoTags, repoDigests, pinned }) =>
    pinned !== true && !used.has(id) && (repoTags ?? []).length === 0 && (repoDigests ?? []).length > 0 &&
    (repoDigests ?? []).every((held) => {
      const [repository = "", digest = ""] = held.split("@");
      return repositories.includes(repository) && !keep.includes(digest);
    })
  );
}

/** How long crictl is given for each call, in seconds: deleting an image waits on containerd's collection of what it held. */
const CALL_SECONDS = 120;

/** Does `step`, by the k3s at `k3s`: what it could not, it says, and leaves. */
export const removeImages = (step: RemoveImages, k3s: string): Effect.Effect<void, RootCommandFailed, RootSystem> =>
  Effect.gen(function*() {
    const system = yield* RootSystem;
    const crictl = (...args: readonly string[]) => system.ask("timeout", [String(CALL_SECONDS + 5), k3s, "crictl", "--timeout", `${CALL_SECONDS}s`, ...args]);
    const left = (why: string) => Effect.logWarning(`${why}: the images of earlier releases are left to the next upgrade`);
    const read = Effect.all([
      Effect.flatMap(crictl("images", "--output", "json"), ({ stdout }) => Schema.decodeUnknownEffect(NodeImages)(stdout)),
      Effect.flatMap(crictl("ps", "--all", "--output", "json"), ({ stdout }) => Schema.decodeUnknownEffect(NodeContainers)(stdout)),
    ]);
    const held = yield* read.pipe(Effect.catchTag("SchemaError", () => Effect.succeed(null)));
    if (held === null) return yield* left("crictl did not say what images k3s holds and which its containers are of");
    const [{ images }, { containers }] = held;
    const used = new Set((containers ?? []).flatMap(({ imageId, imageRef }) => [imageId, imageRef]));
    for (const image of oldImages(images, used, step)) {
      const named = image.repoDigests?.[0] ?? image.id;
      const { exitCode } = yield* crictl("rmi", image.id);
      if (exitCode !== 0) return yield* left(`${named} was not deleted (crictl exited with ${exitCode})`);
      yield* Effect.logInfo(`deleted ${named}`);
    }
  });
