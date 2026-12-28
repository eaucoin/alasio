/**
 * What images' registries say of them: their layers and their labels, read of their manifests and
 * configurations alone, with the token anyone is given for a public image. An upgrade weighs the
 * disk its images take by them (./disk.ts), and what becomes of folders' REPL sessions as the
 * image they run on changes (./folder-sessions.ts).
 */
import { Context, Effect, Schema } from "effect";

import { repositoryOf } from "./cluster/old-images.ts";

/** A layer of an image, as its manifest says it. */
const Layer = Schema.Struct({ digest: Schema.String, size: Schema.Number, annotations: Schema.optionalKey(Schema.NullOr(Schema.Record(Schema.String, Schema.String))) });
export type Layer = typeof Layer.Type;

/** An image's manifest, or the index of its platforms' manifests. */
const Manifest = Schema.Struct({
  config: Schema.optionalKey(Schema.Struct({ digest: Schema.String })),
  layers: Schema.optionalKey(Schema.Array(Layer)),
  manifests: Schema.optionalKey(Schema.Array(Schema.Struct({
    digest: Schema.String,
    platform: Schema.optionalKey(Schema.Struct({ os: Schema.String, architecture: Schema.String })),
  }))),
});

const MANIFESTS = [
  "application/vnd.oci.image.index.v1+json",
  "application/vnd.oci.image.manifest.v1+json",
  "application/vnd.docker.distribution.manifest.list.v2+json",
  "application/vnd.docker.distribution.manifest.v2+json",
].join(", ");

/** How registries are asked: Node's fetch, or a test's answers in its place. */
export const RegistryFetch = Context.Reference<typeof fetch>("alasio/RegistryFetch", { defaultValue: () => (input, init) => fetch(input, init) });

/** A registry's answer to `path` of `repository`'s, asked with a token anyone is given where it asks for one. */
async function ask(fetch: typeof globalThis.fetch, registry: string, repository: string, path: string, signal: AbortSignal): Promise<unknown> {
  // Docker Hub's API is at a host of its own.
  const url = `https://${registry === "docker.io" ? "registry-1.docker.io" : registry}/v2/${repository}/${path}`;
  let answered = await fetch(url, { headers: { accept: MANIFESTS }, signal });
  const challenge = answered.status === 401 ? answered.headers.get("www-authenticate") : null;
  if (challenge) {
    const given = Object.fromEntries([...challenge.matchAll(/([a-z]+)="([^"]*)"/gu)].map(([, name = "", value = ""]) => [name, value]));
    const realm = new URL(given["realm"] ?? "");
    if (realm.protocol !== "https:") throw new Error(`${registry} asks for a token of ${realm.origin}`);
    if (given["service"]) realm.searchParams.set("service", given["service"]);
    realm.searchParams.set("scope", given["scope"] ?? `repository:${repository}:pull`);
    const { token, access_token } = await (await fetch(realm, { signal })).json() as { token?: string; access_token?: string };
    answered = await fetch(url, { headers: { accept: MANIFESTS, authorization: `Bearer ${token ?? access_token ?? ""}` }, signal });
  }
  if (!answered.ok) throw new Error(`${registry} answered ${answered.status}`);
  return answered.json();
}

/** A registry did not say what an image is. */
export class ImageUnread extends Schema.TaggedError<ImageUnread>()("ImageUnread", { image: Schema.String, reason: Schema.String }) {
  override get message(): string {
    return `${this.image} could not be read at its registry: ${this.reason}`;
  }
}

/** How long a registry has for each answer. */
const REGISTRY_WAIT_MS = 15_000;

/** What `path` of the repository of `image` answers, as `schema` says it. */
const answered = <A>(image: string, path: string, schema: Schema.Codec<A, unknown>): Effect.Effect<A, ImageUnread> => {
  const unread = (cause: unknown) => new ImageUnread({ image, reason: cause instanceof Error ? cause.message : String(cause) });
  const named = repositoryOf(image);
  const slash = named.indexOf("/");
  return RegistryFetch.pipe(
    Effect.flatMap((fetch) => Effect.tryPromise({ try: (signal) => ask(fetch, named.slice(0, slash), named.slice(slash + 1), path, AbortSignal.any([signal, AbortSignal.timeout(REGISTRY_WAIT_MS)])), catch: unread })),
    Effect.flatMap((body) => Schema.decodeUnknownEffect(schema)(body).pipe(Effect.mapError(unread))),
  );
};

/** The manifest of `image`, named by its digest or its tag, for the nodes' platform. */
const manifestOf = (image: string) =>
  Effect.gen(function*() {
    const reference = /@(.+)$/u.exec(image)?.[1] ?? /:([^:/@]+)$/u.exec(image)?.[1] ?? "latest";
    const first = yield* answered(image, `manifests/${reference}`, Manifest);
    if (first.layers) return first;
    const ours = first.manifests?.find(({ platform }) => platform?.os === "linux" && platform.architecture === "amd64");
    if (!ours) return yield* new ImageUnread({ image, reason: "it has none for linux/amd64" });
    return yield* answered(image, `manifests/${ours.digest}`, Manifest);
  });

/** The layers of `image`. */
export const layersOf = (image: string): Effect.Effect<readonly Layer[], ImageUnread> => Effect.map(manifestOf(image), ({ layers }) => layers ?? []);

/** An image's configuration: its labels. */
const ImageConfig = Schema.Struct({ config: Schema.optionalKey(Schema.Struct({ Labels: Schema.optionalKey(Schema.NullOr(Schema.Record(Schema.String, Schema.String))) })) });

/** The labels of `image`. */
export const labelsOf = (image: string): Effect.Effect<Readonly<Record<string, string>>, ImageUnread> =>
  Effect.gen(function*() {
    const { config } = yield* manifestOf(image);
    if (!config) return yield* new ImageUnread({ image, reason: "its manifest names no configuration" });
    return (yield* answered(image, `blobs/${config.digest}`, ImageConfig)).config?.Labels ?? {};
  });
