/**
 * The small files of the images a restore reads, read ahead of it by the node agent and served
 * to its checkpoint gofer from the node (src/node-agent/early-reads.ts), and where they cannot
 * be, read from the store as they are asked for.
 */
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { Effect, Schedule, type Scope } from "effect";

import { type EarlyFile, type PagesFile, type EarlyReadsOptions, makeEarlyReads, rangeOf } from "../src/node-agent/early-reads.ts";
import { makeGoferReads } from "../src/node-agent/gofer-reads.ts";
import { makeS3Bucket } from "../src/node-agent/s3.ts";
import { makeStoreUrls } from "../src/node-agent/store-urls.ts";
import { type FakeS3, startFakeS3 } from "./support/fake-s3.ts";

const CREDENTIALS = { accessKeyId: "agent", secretAccessKey: "agent-secret" };
const STATE = Buffer.from("a kernel's state ".repeat(4000));
const METADATA = Buffer.from("pages' metadata");
const PAGES = Buffer.from("pages, and the last of them.");
const PAGES_KEY = "main/fs/layers/d1/pages.img";

/** `body` with a store that holds two small files, what reads them ahead, and its directory, all ended after. */
async function withReads(
  options: Partial<EarlyReadsOptions>,
  body: (given: { readonly s3: FakeS3; readonly early: Effect.Success<ReturnType<typeof makeEarlyReads>>; readonly directory: string; readonly presign: EarlyReadsOptions["presign"]; readonly files: Record<string, EarlyFile>; readonly pages: Record<string, PagesFile> }) => Effect.Effect<void, unknown, Scope.Scope>,
): Promise<void> {
  const root = mkdtempSync(join(tmpdir(), "alasio-early-"));
  const s3 = await startFakeS3({ ...CREDENTIALS, region: "us-east-1", bucket: "snapshots" });
  try {
    s3.objects.set("main/fs/layers/d1/checkpoint.img", STATE);
    s3.objects.set("main/fs/layers/d0/pages_meta.img", METADATA);
    s3.objects.set(PAGES_KEY, PAGES);
    const store = { endpoint: s3.endpoint, region: "us-east-1", bucket: "snapshots", ...CREDENTIALS };
    const file = (key: string, bytes: Buffer): EarlyFile => ({ key, bytes: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex") });
    const files = { "checkpoint.img": file("main/fs/layers/d1/checkpoint.img", STATE), "layers/d0/pages_meta.img": file("main/fs/layers/d0/pages_meta.img", METADATA) };
    const presign = makeStoreUrls({ store });
    const directory = join(root, "early");
    await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      const early = yield* makeEarlyReads({ bucket: makeS3Bucket(store), presign, host: "127.0.0.1", directory, ...options });
      const { etag } = (yield* makeS3Bucket(store).head(PAGES_KEY)) ?? { etag: "" };
      s3.requests.length = 0;
      yield* body({ s3, early, directory, presign, files, pages: { "pages.img": { key: PAGES_KEY, bytes: PAGES.length, etag } } });
    })));
  } finally {
    await s3.close();
    rmSync(root, { recursive: true, force: true });
  }
}

const get = (url: string | undefined, headers: Record<string, string> = {}) =>
  Effect.promise(async () => {
    const response = await fetch(url ?? "", { headers });
    return { status: response.status, range: response.headers.get("content-range"), body: Buffer.from(await response.arrayBuffer()) };
  });

test("each small file is read ahead once, and served whole or by its ranges, a range past its end refused as S3 refuses it; none by another token, nor by another method; none held once released, what asks still answered from the store; none served once ended", () =>
  withReads({}, ({ s3, early, directory, files }) =>
    Effect.gen(function*() {
      const urls = yield* early.begin("gofer-1", { small: files, pages: {} });
      assert.deepEqual(Object.keys(urls).sort(), ["checkpoint.img", "layers/d0/pages_meta.img"]);
      const state = urls["checkpoint.img"];
      assert.deepEqual(yield* get(state), { status: 200, range: null, body: STATE });
      assert.deepEqual(yield* get(state, { range: "bytes=10-19", "if-match": "\"any\"" }), { status: 206, range: `bytes 10-19/${STATE.length}`, body: STATE.subarray(10, 20) });
      assert.deepEqual(yield* get(state, { range: `bytes=${STATE.length - 5}-${STATE.length + 100}` }), { status: 206, range: `bytes ${STATE.length - 5}-${STATE.length - 1}/${STATE.length}`, body: STATE.subarray(-5) });
      assert.deepEqual(yield* get(state, { range: `bytes=${STATE.length}-${STATE.length + 9}` }), { status: 416, range: `bytes */${STATE.length}`, body: Buffer.alloc(0) });
      assert.deepEqual((yield* get(urls["layers/d0/pages_meta.img"])).body, METADATA);
      assert.equal(s3.requests.filter((asked) => asked.startsWith("GET ")).length, 2);
      assert.equal((yield* get(state?.replace(/token=./u, "token=x"))).status, 403);
      assert.equal((yield* Effect.promise(() => fetch(state ?? "", { method: "PUT", body: "x" }))).status, 403);
      early.release("gofer-1");
      yield* Effect.sync(() => readdirSync(directory).length).pipe(Effect.repeat({ schedule: Schedule.spaced("5 millis"), until: (count) => count === 0 }), Effect.timeout("5 seconds"));
      assert.deepEqual(yield* get(state, { range: "bytes=10-19" }), { status: 206, range: `bytes 10-19/${STATE.length}`, body: STATE.subarray(10, 20) });
      assert.equal(s3.requests.filter((asked) => asked.startsWith("GET ")).length, 3);
      early.end("gofer-1");
      assert.equal((yield* get(state)).status, 403);
    })
  ));

test("a file that is not what its manifest says, or is not there, is answered as the store answers for it, by the version asked for; one too large, or past what is held in all, is left to the store", () =>
  withReads({ fileBytes: STATE.length, heldBytes: STATE.length + 1 }, ({ s3, early, files }) =>
    Effect.gen(function*() {
      const [state, metadata] = [files["checkpoint.img"], files["layers/d0/pages_meta.img"]];
      assert.ok(state && metadata);
      // The second past what is held in all.
      assert.deepEqual(Object.keys(yield* early.begin("gofer-1", { small: files, pages: {} })), ["checkpoint.img"]);
      early.end("gofer-1");
      assert.deepEqual(yield* early.begin("gofer-2", { small: { "checkpoint.img": { ...state, bytes: STATE.length + 1 } }, pages: {} }), {});
      s3.objects.set(metadata.key, Buffer.from("something other"));
      const urls = yield* early.begin("gofer-3", { small: { "pages_meta.img": metadata, "gone.img": { ...metadata, key: "main/fs/gone", bytes: 1 } }, pages: {} });
      assert.equal((yield* get(urls["pages_meta.img"], { "if-match": "\"as-it-was-put\"" })).status, 412);
      assert.equal((yield* get(urls["gone.img"])).status, 404);
    })
  ));

test("the last byte of a file of pages is read ahead, of the version it was put as, and served; any other read of it, or of another version, or of one the store has no more, is sent on to the store", () =>
  withReads({}, ({ s3, early, pages }) =>
    Effect.gen(function*() {
      const [file] = Object.values(pages);
      assert.ok(file);
      const last = PAGES.length - 1;
      const { "pages.img": url } = yield* early.begin("gofer-1", { small: {}, pages });
      assert.deepEqual(yield* get(url, { range: `bytes=${last}-${last}`, "if-match": file.etag }), { status: 206, range: `bytes ${last}-${last}/${PAGES.length}`, body: PAGES.subarray(-1) });
      assert.deepEqual(yield* get(url, { range: `bytes=${last}-${last}`, "if-match": file.etag }), { status: 206, range: `bytes ${last}-${last}/${PAGES.length}`, body: PAGES.subarray(-1) });
      assert.equal(s3.requests.length, 1);
      const sent = yield* Effect.promise(() => fetch(url ?? "", { headers: { range: "bytes=0-4" }, redirect: "manual" }));
      assert.equal(sent.status, 307);
      assert.equal(new URL(sent.headers.get("location") ?? "").origin, new URL(s3.endpoint).origin);
      assert.deepEqual(yield* get(url, { range: "bytes=0-4", "if-match": file.etag }), { status: 206, range: `bytes 0-4/${PAGES.length}`, body: PAGES.subarray(0, 5) });
      assert.equal((yield* get(url, { range: `bytes=${last}-${last}`, "if-match": "\"another\"" })).status, 412);
      // As its gofer reads it: past two thirds of the seconds it says it lasts, the file of URLs is looked at again.
      const says = new URL(url ?? "").searchParams;
      assert.match(says.get("X-Amz-Date") ?? "", /^\d{8}T\d{6}Z$/u);
      assert.equal(says.get("X-Amz-Expires"), "3");
      s3.objects.delete(PAGES_KEY);
      const { "pages.img": gone } = yield* early.begin("gofer-2", { small: {}, pages });
      assert.equal((yield* get(gone, { range: `bytes=${last}-${last}`, "if-match": file.etag })).status, 404);
    })
  ));

test("a restore's file of URLs names the agent's own for what is read ahead of it, and the store's for the rest, and for all of it once the restore is resumed; it is removed with what is held as the restore is done with", () =>
  withReads({}, ({ s3, early, directory, presign, files }) =>
    Effect.gen(function*() {
      const reads = yield* makeGoferReads({ urlsDir: join(directory, "..", "urls"), presign, early });
      const objects = { "pages.img": "main/fs/layers/d1/pages.img", ...Object.fromEntries(Object.entries(files).map(([path, { key }]) => [path, key])) };
      const { urlsFile } = yield* reads.follow("main/fs", join(directory, "..", "served"), objects, { small: files, pages: {} });
      const urls = JSON.parse(readFileSync(urlsFile, "utf8")) as Record<string, string>;
      assert.deepEqual(Object.keys(urls).sort(), Object.keys(objects).sort());
      assert.equal(new URL(urls["pages.img"] ?? "").origin, new URL(s3.endpoint).origin);
      assert.notEqual(new URL(urls["checkpoint.img"] ?? "").origin, new URL(s3.endpoint).origin);
      assert.deepEqual((yield* get(urls["checkpoint.img"])).body, STATE);
      reads.resumed("main/fs", 60_000);
      const signed = yield* Effect.sync(() => JSON.parse(readFileSync(urlsFile, "utf8")) as Record<string, string>).pipe(
        Effect.repeat({ schedule: Schedule.spaced("5 millis"), until: (now) => new URL(now["checkpoint.img"] ?? "").origin === new URL(s3.endpoint).origin }),
        Effect.timeout("5 seconds"),
      );
      assert.deepEqual((yield* get(signed["checkpoint.img"])).body, STATE);
      reads.revoke("main/fs");
      assert.ok(!existsSync(urlsFile));
      assert.equal((yield* get(urls["checkpoint.img"])).status, 403);
    })
  ));

test("a range is read as S3 reads it", () => {
  assert.deepEqual(rangeOf(undefined, 10), { start: 0, end: 9 });
  assert.deepEqual(rangeOf("bytes=3-", 10), { start: 3, end: 9 });
  assert.deepEqual(rangeOf("bytes=3-99", 10), { start: 3, end: 9 });
  assert.equal(rangeOf("bytes=10-12", 10), null);
  assert.equal(rangeOf("bytes=5-3", 10), null);
  assert.equal(rangeOf("bytes=-3", 10), null);
});
