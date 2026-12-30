/**
 * Which images an upgrade deletes from the machine's disk (cli/src/cluster/old-images.ts):
 * those only earlier releases of alasio ran, and nothing else.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { digestsIn, FORMER_REPOSITORIES, type NodeImage, oldImages, repositoryOf } from "../src/cluster/old-images.ts";

const digest = (of: string) => `sha256:${of.repeat(64)}`;
const ALASIO = "ghcr.io/example/alasio";
const image = (id: string, repository: string, of: string, more: Partial<NodeImage> = {}): NodeImage => ({ id, repoTags: [], repoDigests: [`${repository}@${digest(of)}`], pinned: false, ...more });

test("deletes an image of a repository of alasio's held by a digest alone that is not kept, and none in use, pinned, tagged, of another repository, or held by a digest that is kept too", () => {
  const images = [
    image("old", ALASIO, "a"),
    image("kept", ALASIO, "b"),
    image("in-use", ALASIO, "c"),
    image("pinned", ALASIO, "d", { pinned: true }),
    image("tagged", ALASIO, "e", { repoTags: [`${ALASIO}:mine`] }),
    image("another's", "docker.io/library/debian", "f"),
    image("both", ALASIO, "1", { repoDigests: [`${ALASIO}@${digest("1")}`, `${ALASIO}@${digest("b")}`] }),
    image("shared", ALASIO, "2", { repoDigests: [`${ALASIO}@${digest("2")}`, `docker.io/library/debian@${digest("2")}`] }),
    image("unnamed", ALASIO, "3", { repoDigests: [] }),
    { id: "bare" },
  ];
  assert.deepEqual(oldImages(images, new Set(["in-use"]), { repositories: [ALASIO], keep: [digest("b")] }).map(({ id }) => id), ["old"]);
  assert.deepEqual(oldImages(images, new Set(), { repositories: [], keep: [] }), []);
});

test("names a repository as containerd's CRI does, and finds the digests a workload names wherever it names them", () => {
  assert.equal(repositoryOf(`neondatabase/neon:8464@${digest("a")}`), "docker.io/neondatabase/neon");
  assert.equal(repositoryOf("postgres:17"), "docker.io/library/postgres");
  assert.equal(repositoryOf(`localhost:5000/alasio@${digest("a")}`), "localhost:5000/alasio");
  assert.equal(repositoryOf("ghcr.io/example/alasio:10.0.1"), ALASIO);
  assert.deepEqual(digestsIn([{ image: `a@${digest("a")}` }, { env: [{ value: JSON.stringify({ image: `b@${digest("b")}` }) }] }, { image: `c@${digest("a")}` }]), [digest("a"), digest("b")]);
});

test("deletes what a release before left of a repository no release runs images of now, kept like any other where something still names it", () => {
  // As containerd's CRI names them, by which a node's images are told.
  for (const repository of FORMER_REPOSITORIES) assert.equal(repositoryOf(`${repository}@${digest("a")}`), repository);
  const left = [image("left", "ghcr.io/eaucoin/bayma", "a"), image("named", "ghcr.io/eaucoin/bayma", "b")];
  assert.deepEqual(oldImages(left, new Set(), { repositories: FORMER_REPOSITORIES, keep: [digest("b")] }).map(({ id }) => id), ["left"]);
});
