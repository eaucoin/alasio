/**
 * What an image's registry is asked (cli/src/registry.ts), of a registry that asks for a token.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect } from "effect";

import { labelsOf, layersOf, RegistryFetch } from "../src/registry.ts";

const digest = (of: string) => `sha256:${of.repeat(64)}`;
const layers = [{ digest: digest("1"), size: 5, mediaType: "x", annotations: { a: "b" } }];
const asked: string[] = [];
/** What `effect` comes to, of the registry these tests serve. */
const run = <A, E>(effect: Effect.Effect<A, E>): Promise<A> => Effect.runPromise(Effect.provideService(effect, RegistryFetch, served));

const served = (async (input: string | URL | Request, init?: RequestInit) => {
  const url = String(input instanceof Request ? input.url : input);
  asked.push(url);
  if (url.startsWith("https://auth.example/")) return Response.json({ token: "anyone" });
  if (new Headers(init?.headers).get("authorization") !== "Bearer anyone") {
    return new Response("", { status: 401, headers: { "www-authenticate": 'Bearer realm="https://auth.example/token",service="registry",scope="repository:example/alasio:pull"' } });
  }
  const path = url.split("/v2/")[1] ?? "";
  if (path === `example/alasio/manifests/${digest("a")}` || path === "library/debian/manifests/12") {
    return Response.json({ manifests: [{ digest: digest("f"), platform: { os: "linux", architecture: "arm64" } }, { digest: digest("b"), platform: { os: "linux", architecture: "amd64" } }] });
  }
  if (path.endsWith(`/manifests/${digest("b")}`)) return Response.json({ config: { digest: digest("c") }, layers });
  if (path === `example/alasio/blobs/${digest("c")}`) return Response.json({ config: { Labels: { mine: "yes" } } });
  return new Response("", { status: 404 });
}) as typeof fetch;

test("reads an image's layers and labels for the nodes' platform, with the token anyone is given", async () => {
  const image = `ghcr.io/example/alasio:1@${digest("a")}`;
  assert.deepEqual((await run(layersOf(image))).map(({ digest: of, size, annotations }) => ({ of, size, annotations })), [{ of: digest("1"), size: 5, annotations: { a: "b" } }]);
  assert.ok(asked.includes("https://auth.example/token?service=registry&scope=repository%3Aexample%2Falasio%3Apull"), asked.join("\n"));
  assert.deepEqual(await run(labelsOf(image)), { mine: "yes" });
  // Docker Hub's names are short, and its API's host another.
  assert.equal((await run(layersOf("debian:12"))).length, 1);
  assert.ok(asked.includes("https://registry-1.docker.io/v2/library/debian/manifests/12"));
});

test("says which image its registry does not answer for", async () => {
  const error = await run(Effect.flip(layersOf(`ghcr.io/example/alasio@${digest("9")}`)));
  assert.match(error.message, /^ghcr\.io\/example\/alasio@sha256:9+ could not be read at its registry: ghcr\.io answered 404$/u);
});
