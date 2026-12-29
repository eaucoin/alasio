/**
 * What alasio's snapshots ask of the object store, of SeaweedFS as alasio runs it, two of its S3 gateways on one filer: that of
 * writes and deletes as of one ETag asked at once, through either gateway, one alone is done, and what the store holds after is
 * what that one says; and that what was written is what is read next through the other. The node agents commit, compact and
 * spend a workspace's snapshots by these (src/node-agent/agent.ts commitOver, compactNow, spendNow), and models/Store.lean
 * takes each for one step. An ETag is of what the object holds, so it names one write alone only as no two of a workspace's
 * snapshots are the same.
 *
 * Runs SeaweedFS's own program, `ALASIO_WEED`, on the loopback, where it is set (CI's gateway-memory job, from its image).
 */
import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { Effect } from "effect";

import { makeS3Bucket, type S3Bucket } from "../src/node-agent/s3.ts";

const WEED = process.env["ALASIO_WEED"];
/** How many times each race is run: few, as the gateways ask the filer for an object's lock again only each second. */
const ROUNDS = 12;

/** A port of the loopback none listens on, nor on the one 10000 above it, which SeaweedFS takes for its gRPC. */
const freePort = async (): Promise<number> => {
  for (;;) {
    const port = 10_000 + Math.floor(Math.random() * 20_000);
    const free = await Promise.all([port, port + 10_000].map((each) => new Promise<boolean>((resolve) => {
      const server = createServer().once("error", () => resolve(false)).once("listening", () => server.close(() => resolve(true))).listen(each, "127.0.0.1");
    })));
    if (free.every(Boolean)) return port;
  }
};

/** Runs `use` with the snapshots bucket as each of two gateways of a store of its own serves it. */
async function withGateways(use: (one: S3Bucket, other: S3Bucket) => Promise<void>): Promise<void> {
  const directory = mkdtempSync(join(tmpdir(), "alasio-weed-"));
  const parts: ChildProcess[] = [];
  const run = (...args: string[]) => parts.push(spawn(WEED ?? "", args, { cwd: directory, stdio: "ignore" }));
  try {
    for (const each of ["master", "volume", "filer"]) mkdirSync(join(directory, each));
    const [master, volume, filer, one, other] = [await freePort(), await freePort(), await freePort(), await freePort(), await freePort()] as const;
    run("master", "-ip=127.0.0.1", `-port=${master}`, `-mdir=${join(directory, "master")}`, "-volumeSizeLimitMB=64", "-peers=none");
    run("volume", "-ip=127.0.0.1", `-port=${volume}`, `-master=127.0.0.1:${master}`, `-dir=${join(directory, "volume")}`, "-max=20");
    run("filer", "-ip=127.0.0.1", `-port=${filer}`, `-master=127.0.0.1:${master}`, `-defaultStoreDir=${join(directory, "filer")}`);
    for (const port of [one, other]) run("s3", `-filer=127.0.0.1:${filer}`, "-ip.bind=127.0.0.1", `-port=${port}`);
    const bucketOf = (port: number) => makeS3Bucket({ endpoint: `http://127.0.0.1:${port}`, region: "us-east-1", bucket: "snapshots", accessKeyId: "any", secretAccessKey: "any" });
    for (const [port, path] of [[one, ""], [one, "/ready"], [other, "/ready"]] as const) {
      for (let tries = 0; ; tries += 1) {
        const status = await fetch(`http://127.0.0.1:${port}/snapshots${path}`, { method: "PUT", ...(path ? { body: "ready" } : {}) }).then(async (answer) => (await answer.arrayBuffer(), answer.status), () => 0);
        if (status === 200) break;
        assert.ok(tries < 120, `the store did not take /snapshots${path}: ${status}`);
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    await use(bucketOf(one), bucketOf(other));
  } finally {
    for (const part of parts) part.kill("SIGKILL");
    rmSync(directory, { recursive: true, force: true });
  }
}

test("of writes and deletes of an object as of one ETag asked at once of two gateways, one alone is done, and what it says is what either reads next", { skip: WEED === undefined, timeout: 300_000 }, () =>
  withGateways((one, other) =>
    Effect.runPromise(Effect.gen(function*() {
      yield* one.checkConditions;
      const wrong: string[] = [];
      for (let round = 0; round < ROUNDS; round += 1) {
        const key = `main/fs-${round}/current.json`;
        // Of none: six commits at once.
        const first = yield* Effect.forEach([0, 1, 2, 3, 4, 5], (n) => (n % 2 ? one : other).putJsonIf(key, { n }, null), { concurrency: "unbounded" });
        const held = yield* one.getTaggedJson(key);
        if (first.filter(Boolean).length !== 1 || (held?.value as { n: number } | undefined)?.n !== first.indexOf(true)) wrong.push(`round ${round}, of none: ${first.join(" ")}, then ${JSON.stringify(held?.value)}`);
        if (held === null) continue;
        // Of the one held: a release's commit, a compaction's, and a spend.
        const [released, compacted, spent] = yield* Effect.all([
          one.putJsonIf(key, { by: "release" }, held.etag),
          other.putJsonIf(key, { by: "compaction" }, held.etag),
          (round % 2 ? one : other).removeIf(key, held.etag),
        ], { concurrency: "unbounded" });
        const says = released ? "release" : compacted ? "compaction" : "none";
        const after = yield* Effect.all([one.getJson(key), other.getJson(key)]);
        if ([released, compacted, spent].filter(Boolean).length !== 1 || after.some((read) => ((read as { by: string } | null)?.by ?? "none") !== says)) {
          wrong.push(`round ${round}, as of one ETag: released ${released}, compacted ${compacted}, spent ${spent}, then ${JSON.stringify(after)}`);
        }
      }
      assert.deepEqual(wrong, []);
    }))
  ));
