/**
 * The nodes' disks as an upgrade and `alasio status` weigh them (cli/src/disk.ts): what images take
 * once pulled, what a node is short of for them, and what fills a disk.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { Effect } from "effect";

import { counted, describeDisk, describeStorage, diskThresholdBytes, layerBytes, type NodeDisk, NoDiskForUpgrade, oldImageBytes, pullNeed, shortBytes, volumeHolds } from "../src/disk.ts";
import { ImageUnread, type Layer } from "../src/registry.ts";

const GIB = 2 ** 30;
const digest = (of: string) => `sha256:${of.repeat(64)}`;
const layer = (of: string, size: number, uncompressed?: number): Layer => ({ digest: digest(of), size, ...(uncompressed === undefined ? {} : { annotations: { "io.containers.estargz.uncompressed-size": String(uncompressed) } }) });
const node = (disk: Partial<NodeDisk> = {}): NodeDisk => ({ node: "one", capacityBytes: 100 * GIB, availableBytes: 20 * GIB, evictsBelowBytes: 5 * GIB, ...disk });

test("reads what a kubelet evicts below of its configuration, in percent or bytes, a hard threshold before a soft one, and is alasio's own where it is not told", () => {
  assert.equal(diskThresholdBytes({ evictionHard: { "imagefs.available": "15%" } }, "imagefs.available", 200), 30);
  assert.equal(diskThresholdBytes({ evictionHard: { "imagefs.available": "2Gi" }, evictionSoft: { "imagefs.available": "10%" } }, "imagefs.available", 100 * GIB), 2 * GIB);
  assert.equal(diskThresholdBytes({ evictionSoft: { "imagefs.available": "10%" } }, "imagefs.available", 200), 20);
  assert.equal(diskThresholdBytes({ evictionHard: { "nodefs.available": "15%" } }, "imagefs.available", 200), 10);
  assert.equal(diskThresholdBytes(null, "imagefs.available", 200), 10);
});

test("counts a layer read as it is used by what it says it holds, and any other by what is pulled and what that unpacks to", () => {
  assert.equal(layerBytes(layer("a", 100, 250)), 250);
  assert.equal(layerBytes(layer("a", 100)), 400);
  assert.equal(layerBytes({ digest: digest("a"), size: 100, annotations: null }), 400);
});

test("counts of the images to pull each layer once, and none the node's images hold already, naming those whose registry does not say", async () => {
  const images: Record<string, readonly Layer[]> = { new: [layer("a", 1), layer("b", 10), layer("c", 100)], other: [layer("c", 100), layer("d", 1000)], held: [layer("a", 1)] };
  const read = (image: string) => images[image] ? Effect.succeed(images[image]) : Effect.fail(new ImageUnread({ image, reason: "it is away" }));
  assert.deepEqual(await Effect.runPromise(pullNeed(["new", "other", "gone"], ["held", "gone too"], read)), { bytes: 4440, unread: ["gone"] });
  assert.deepEqual(await Effect.runPromise(pullNeed([], ["held"], read)), { bytes: 0, unread: [] });
});

test("finds a node short where the images would leave it less than a GiB above what its kubelet evicts below, what is deleted first counted as free", () => {
  assert.equal(shortBytes(node(), 14 * GIB), 0);
  assert.equal(shortBytes(node(), 15 * GIB), GIB);
  assert.equal(shortBytes(node(), 15 * GIB, 2 * GIB), 0);
  const { message } = new NoDiskForUpgrade({ node: "one", need: 15 * GIB, available: 20 * GIB, evictsBelow: 5 * GIB, short: GIB });
  assert.match(message, /take about 15\.0 GiB, and one's disk has 20\.0 GiB free, .* 5\.0 GiB, .* free about 1\.0 GiB more, .*--ignore-disk$/u);
});

test("says what an upgrade's images take and what each node has free", () => {
  assert.deepEqual(describeDisk([node()], { bytes: 0, unread: [] }, 0), []);
  assert.deepEqual(describeDisk([node()], { bytes: 3 * GIB, unread: ["a"] }, 2 * GIB), [
    "the images it pulls take about 3.0 GiB of each node's disk, once it has deleted those earlier releases left, 2.0 GiB or more",
    "  one: 20.0 GiB free of 100.0 GiB, its pods stopped below 5.0 GiB",
    "  not counted, as its registry did not say its size: a",
  ]);
});

test("counts of a node's images those an upgrade deletes, by the names the node says them by", () => {
  const image = (sizeBytes: number, ...names: string[]) => ({ names, sizeBytes });
  const repository = "ghcr.io/example/alasio";
  assert.equal(
    oldImageBytes({
      status: {
        images: [
          image(1, `${repository}@${digest("a")}`),
          image(10, `${repository}@${digest("b")}`),
          image(100, `${repository}@${digest("c")}`, `${repository}:mine`),
          image(1000, `docker.io/library/debian@${digest("d")}`),
          image(10_000),
        ],
      },
    }, { repositories: [repository], keep: [digest("b")] }),
    1,
  );
});

test("reads what a node counted: each path's bytes, and each bucket's volumes' together", () => {
  const { paths, buckets } = counted("0 4096\n2 10\nbucket neon_3.dat 8\nbucket neon_12.dat 2\nbucket my_own_4.dat 1\nnoise\n");
  assert.deepEqual([...paths], [[0, 4096], [2, 10]]);
  assert.deepEqual([...buckets], [["neon", 5120], ["my_own", 512]]);
});

test("says what fills a disk, the most first, what the object store holds under it, and warns once kubelet is near stopping its pods", () => {
  const storage = {
    disk: node(),
    held: [{ what: "images", bytes: 10 * GIB }, { what: volumeHolds("data-alasio-seaweedfs-volume-0"), bytes: 30 * GIB }, { what: "logs", bytes: 1 }, { what: "backups", bytes: null }],
    buckets: [{ what: "the lake", bytes: 5 * GIB }, { what: "the database and its history", bytes: 24 * GIB }],
  };
  const said = [
    "  30.0 GiB the object store",
    "    24.0 GiB the database and its history",
    "    5.0 GiB the lake",
    "  10.0 GiB images",
    "  40.0 GiB everything else on it, not the cluster's",
  ];
  assert.deepEqual(describeStorage(storage), ["one's disk: 20.0 GiB free of 100.0 GiB, its pods stopped below 5.0 GiB", ...said]);
  const near = describeStorage({ ...storage, disk: node({ availableBytes: 8 * GIB }) });
  assert.match(near[1] ?? "", /^ {2}Warning: 3\.0 GiB more and kubelet stops the node's pods, /u);
  assert.match(describeStorage({ disk: node({ availableBytes: 4 * GIB }), held: [], buckets: [] })[1] ?? "", /^ {2}Warning: kubelet stops the node's pods, /u);
});

test("tells what each volume of alasio's holds by its claim", () => {
  assert.equal(volumeHolds("data-alasio-neon-pageserver-0"), "the database, as its servers keep it");
  assert.equal(volumeHolds("data-alasio-log-0"), "logs");
  assert.equal(volumeHolds("data-alasio-valkey-0"), "metadata, and its backups");
  assert.equal(volumeHolds("mine"), "other volumes");
});
