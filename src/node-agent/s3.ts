/**
 * The node agent's bucket: one bucket of an S3 API, reached by path-style URLs
 * (`<endpoint>/<bucket>/<key>`, as SeaweedFS serves them), every request signed with AWS
 * Signature Version 4 (sigV4Authorization). No SDK: the agent puts objects from files and
 * gets them into files, puts and reads small JSON objects, where asked only while each is
 * the one its ETag names, or while there is none, copies objects within the bucket, says an
 * object's size and ETag, deletes objects, where asked only while each is the one its ETag
 * names, and lists those under a prefix; and, of a versioned bucket, as Neon's bucket's
 * expiry asks (neon/control/expiry.ts), lists every version and delete marker under a prefix,
 * and deletes versions for good; and nothing else.
 *
 * What it asks only while an object is so, the commits of the snapshots, holds only on a
 * store that honours the conditions (If-Match, If-None-Match) of a PUT and a DELETE, checking
 * each with the write it conditions, at once: AWS's S3 does, and the SeaweedFS alasio installs
 * (4.54: a PUT's, a multipart upload's completion's and a DELETE's in the transaction that
 * writes it, on the key's owner filer, under its per-path lock, where the gateway routes the
 * request there, and under the gateway's own write lock of the object otherwise, as while the
 * owner does not answer, which a write routed to the owner does not take, so that a routed write
 * and one that was not can still interleave; upstream's, not patched here). A store that
 * ignores them is refused as the agent starts (checkConditions).
 *
 * A file larger than a part (`partBytes`) is put as a multipart upload, its parts sent
 * `parallel` at a time, and got in ranges of a part, as many at a time: one stream of
 * either way is slower than the store, and S3 puts no object larger than 5 GiB in one
 * request. An upload that fails is aborted; what one left that was not, as the agent
 * stopped, the bucket's lifecycle aborts after a day (cli/src/manifests/object-store.ts).
 * An object larger than 5 GiB, which S3 copies in no one request either, is copied in
 * parts too.
 *
 * A request the store fails, or that fails unanswered, as a store does while its parts restart
 * or as it asks a client to slow down, is sent again, signed anew, waiting longer each time, for
 * as long as RESEND_WITHIN_MS says. What it does may be done as often as it is sent: a part, or
 * an object of the same bytes, put again, a deletion done again, and a multipart upload begun
 * again, one begun unanswered left to the bucket's lifecycle. Where one is asked only as the
 * object it names is so, or of an upload that is there still, and is refused once sent again, it
 * fails, as one sent before may have done it unanswered, for its caller to tell from the bucket
 * whether it did.
 *
 * What the bucket gets is written to its file within a budget of the agent's memory, which
 * counts what is written and not yet on the disk, and cannot reclaim it before it is: at
 * most `parallel` gets at a time, every get of the bucket's together, each synced to the
 * disk whenever it has `syncBytes` written since (UNSYNCED_DOWNLOAD_BYTES, ./names.ts).
 */
import { createHash, createHmac, randomBytes } from "node:crypto";
import { type FileHandle, open, stat } from "node:fs/promises";
import { type ClientRequest, type IncomingMessage, request as httpRequest, type RequestOptions } from "node:http";
import { request as httpsRequest } from "node:https";
import { setTimeout as sleep } from "node:timers/promises";

import { Effect, Schema } from "effect";

import { SNAPSHOT_PART_BYTES, SNAPSHOT_PARTS_AT_ONCE, SNAPSHOT_SYNC_BYTES } from "./names.ts";

/** The keys a request is signed with. */
export interface S3Credentials {
  readonly accessKeyId: string;
  readonly secretAccessKey: string;
}

/**
 * Where the bucket is, and as whom it is reached; and, unless told, how large a part is,
 * how many go at a time, how much a get writes between syncs, the most copied whole, how long
 * a request that failed is sent again for, and first waits to be, and how long after its last
 * failure the store is taken as failing no more.
 */
export interface S3Options extends S3Credentials {
  /** The S3 API's URL, `http(s)://host[:port]`. */
  readonly endpoint: string;
  readonly region: string;
  readonly bucket: string;
  readonly partBytes?: number;
  readonly parallel?: number;
  readonly syncBytes?: number;
  readonly copyBytes?: number;
  readonly resendWithinMs?: number;
  readonly resendFirstMs?: number;
  readonly failureForgottenMs?: number;
}

/** A part, unless told (./names.ts). */
const PART_BYTES = SNAPSHOT_PART_BYTES;
/** How many parts go at a time, and gets, unless told (./names.ts). */
const PARALLEL = SNAPSHOT_PARTS_AT_ONCE;
/** What a get writes between syncs, unless told (./names.ts). */
const SYNC_BYTES = SNAPSHOT_SYNC_BYTES;
/** The most S3 copies in one request: 5 GiB. */
const COPY_BYTES = 5 * 1024 ** 3;

/**
 * How long a request is sent again for, from as it first failed, where the store failed it (RESENT_STATUSES) or it failed
 * unanswered (Unanswered), unless told: 2 minutes, as a store whose parts restart one after another, refusing one another
 * until all have, fails what it is asked for tens of seconds or a minute or two, after which it fails as the store last failed
 * it. Nor for longer than every request of the bucket's has failed so, which one the store answers otherwise ends, or a while
 * with no failure (FAILURE_FORGOTTEN_MS), so that a store away for longer fails each next request at once, as it did before,
 * rather than hold every one of them as long: what follows a save that failed so, forgetting its snapshot (./names.ts
 * LOADING_SAVE_LATEST_SECONDS), waits no more for it.
 */
export const RESEND_WITHIN_MS = 2 * 60_000;
/** How long a request that failed waits to be sent again the first time, unless told, twice as long each time after: 1 s. */
const RESEND_FIRST_MS = 1000;
/** The longest a request that failed waits to be sent again: 16 s, so a store back is found within it. */
const RESEND_MOST_MS = 16_000;
/**
 * What the store answers a request it failed with, which it may do if sent again: its failure or its gateway's (500, 502, 504),
 * or its asking a client to slow down (503, SlowDown), as SeaweedFS's gateway answers an upload that waited a minute for room
 * among those under way (from 4.54), its body unread. Not 501, which says it implements no such request.
 */
const RESENT_STATUSES: readonly number[] = [500, 502, 503, 504];

/** A request as Signature Version 4 signs it. */
export interface SigningRequest {
  readonly method: string;
  /** Its path, encoded as it is sent. */
  readonly path: string;
  readonly query: Readonly<Record<string, string>>;
  /** Every header it is signed with, by lower-case name: `host` and `x-amz-date` among them. */
  readonly headers: Readonly<Record<string, string>>;
  /** Its payload's SHA-256, in hex, or UNSIGNED_PAYLOAD. */
  readonly payloadHash: string;
}

/** The scope a signature is made for: the region and service it is for. */
export interface SigningScope {
  readonly region: string;
  readonly service: string;
}

/** A request to the bucket failed: which, and why. */
export class S3Error extends Schema.TaggedError<S3Error>()("S3Error", {
  operation: Schema.String,
  key: Schema.String,
  reason: Schema.String,
}) {
  override get message(): string {
    return `the bucket's ${this.operation} of ${this.key} failed: ${this.reason}`;
  }
}

/**
 * An object as the bucket holds it: its size, and its ETag, which the request that wrote it
 * was answered with, and which names what it wrote: a later write answers another.
 */
export interface StoredObject {
  readonly bytes: number;
  readonly etag: string;
}

/** An object under a prefix: its key, and when it was last written, in milliseconds since the epoch. */
export interface ListedObject {
  readonly key: string;
  readonly writtenAt: number;
}

/** A version of an object of a versioned bucket, as such a bucket lists them: its key and id. */
export interface ObjectVersion {
  readonly key: string;
  readonly versionId: string;
}

/**
 * A version as a versioned bucket lists it: when it was written, in milliseconds since the
 * epoch, its size, whether it is its key's latest, and whether it is a delete marker, which
 * holds nothing (0 bytes).
 */
export interface ListedVersion extends ObjectVersion {
  readonly writtenAt: number;
  readonly bytes: number;
  readonly latest: boolean;
  readonly deleteMarker: boolean;
}

/** A version the bucket did not delete, as it answered: its code and message. */
export interface RefusedVersion extends ObjectVersion {
  readonly code: string;
  readonly message: string;
}

/** The store does not honour the conditions of a request: which. */
export class StoreUnconditional extends Schema.TaggedError<StoreUnconditional>()("StoreUnconditional", { condition: Schema.String }) {
  override get message(): string {
    return `the snapshots bucket's store does not honour ${this.condition}: the node agents commit and spend a workspace's snapshots only as the bucket holds them as read, which on a store that ignores it one node's agent would undo another's (sessions.objectStore.external, cli/src/manifests/config.ts)`;
  }
}

/** An object of JSON as getTaggedJson reads it: what it holds, and its ETag. */
export interface TaggedJson {
  readonly value: unknown;
  readonly etag: string;
}

/** What getFile wrote: how many bytes, and their SHA-256 in hex. */
export interface Received {
  readonly bytes: number;
  readonly sha256: string;
}

/** The bucket, as makeS3Bucket reaches it. */
export interface S3Bucket {
  /**
   * Puts the file at `path` as the object `key`, streamed: the ETag the bucket answered. Each part of it, or the whole
   * of one put in one, is sent once `ready` has resolved, where given, told the byte its part ends before: as work that
   * yields to another waits, or as an upload waits for what reads the file before it.
   */
  readonly putFile: (key: string, path: string, ready?: (end: number) => Promise<void>) => Effect.Effect<string, S3Error>;
  /**
   * Puts the file at `path` as the object `key` as it is written, streamed: the ETag the bucket answered. `reached(end)`
   * resolves once the file holds `end` bytes and may hold more (null), or once it is written whole, to its size, where it
   * holds fewer; it rejects as its writing fails, and the upload with it. A file whole within a part is put in one; a
   * larger one as a multipart upload, each part sent once the file holds it, the last once the file is whole.
   */
  readonly putWritten: (key: string, path: string, reached: (end: number) => Promise<number | null>) => Effect.Effect<string, S3Error>;
  /** Writes the object `key`, of `bytes`, to the file at `path`, streamed: its size and SHA-256. */
  readonly getFile: (key: string, path: string, bytes: number) => Effect.Effect<Received, S3Error>;
  /** Puts `value` as the object `key`, as JSON. */
  readonly putJson: (key: string, value: unknown) => Effect.Effect<void, S3Error>;
  /**
   * Puts `value` as the object `key`, as JSON, where the bucket holds it still as the ETag `etag` names it (`If-Match`), or,
   * of a null `etag`, holds none (`If-None-Match: *`): whether it did; one written since, or written meanwhile, or gone, is
   * left as it is.
   */
  readonly putJsonIf: (key: string, value: unknown, etag: string | null) => Effect.Effect<boolean, S3Error>;
  /** The object `key`, parsed as JSON, or null when there is none. */
  readonly getJson: (key: string) => Effect.Effect<unknown, S3Error>;
  /** The object `key`, parsed as JSON, and the ETag the bucket holds it by, or null when there is none. */
  readonly getTaggedJson: (key: string) => Effect.Effect<TaggedJson | null, S3Error>;
  /** Copies the object `from`, of `bytes`, as the object `to`, in the bucket, none of its bytes through this client. */
  readonly copy: (from: string, to: string, bytes: number) => Effect.Effect<void, S3Error>;
  /** The object `key`'s size and ETag, or null when there is none. */
  readonly head: (key: string) => Effect.Effect<StoredObject | null, S3Error>;
  /** Deletes the object `key`; one there is not is gone already. */
  readonly remove: (key: string) => Effect.Effect<void, S3Error>;
  /**
   * Deletes the object `key` where the bucket holds it still as the ETag `etag` names it (`If-Match`), as one written since
   * answers another: whether it did; one written since, or gone, is left as it is.
   */
  readonly removeIf: (key: string, etag: string) => Effect.Effect<boolean, S3Error>;
  /** Every object under `prefix`, in the order of their keys. */
  readonly list: (prefix: string) => Effect.Effect<readonly ListedObject[], S3Error>;
  /** Aborts every multipart upload begun under `prefix` and neither completed nor aborted, as an uploader that stopped left it: how many. */
  readonly abortUploads: (prefix: string) => Effect.Effect<number, S3Error>;
  /**
   * Every version and delete marker under `prefix`, of a versioned bucket, as it lists them: by key, each key's newest first.
   * Fails where a page is no listing, or one cut short names no key and version to go on from.
   */
  readonly listVersions: (prefix: string) => Effect.Effect<readonly ListedVersion[], S3Error>;
  /**
   * Deletes each of `versions` for good, of a versioned bucket, in the order given, in requests of a thousand at most, as S3
   * takes them: those the bucket did not delete, and why, as it answers each of a request's versions on its own and goes on
   * past one it does not delete; one gone already is gone. A delete marker deleted so, its key's latest, lets the version
   * before it be its key's latest again, if there is one. Fails where a request does, or is answered with no result of
   * a deletion, or an error of no version.
   */
  readonly removeVersions: (versions: readonly ObjectVersion[]) => Effect.Effect<readonly RefusedVersion[], S3Error>;
  /**
   * Proves the store honours the conditions putJsonIf and removeIf ask on, with an object of its own under PROBES, which it
   * removes: a PUT as of an ETag it does not hold, and one of an object it holds, refused, and one as of the ETag it holds
   * done; a DELETE as of an ETag it does not hold refused, and as of the one it holds done. Fails with StoreUnconditional
   * where it does not, or says it implements none of them (501). What probes written more than PROBES_GRACE_MS before left
   * under PROBES, as an agent stopped as it probed leaves one, it removes first.
   */
  readonly checkConditions: Effect.Effect<void, S3Error | StoreUnconditional>;
}

/** Where checkConditions writes its objects: under no environment's name, which is a DNS label. */
export const PROBES = ".alasio/probes";
/** How long a probe's object may be left under PROBES before the next probe, of any agent, removes it: an hour, as one takes a few requests. */
export const PROBES_GRACE_MS = 60 * 60_000;
/** What a store's refusal of a request it does not implement says: its status (501), or S3's code for it. */
const UNIMPLEMENTED = /^501\b|\bNotImplemented\b/u;

/** The payload hash of a request whose payload is not signed, as a streamed upload's is. */
export const UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD";

/** How long a request may wait for its next bytes, either way. */
const IDLE_TIMEOUT_MS = 60_000;
/**
 * How long after the store last failed a request, sent again or not, it is taken as failing no more (RESEND_WITHIN_MS), unless
 * told: longer than a request sent again goes between two of its failures, RESEND_MOST_MS and IDLE_TIMEOUT_MS at the most, so
 * that a store failing still is taken as failing still; and one that came back with no request to tell it, as over a quiet
 * hour, does not have the next request that fails, as one it asks to slow down does, fail at once.
 */
const FAILURE_FORGOTTEN_MS = RESEND_MOST_MS + IDLE_TIMEOUT_MS;
/** The most of a failed response's body read for its reason. */
const ERROR_BODY_BYTES = 64 * 1024;
/** The most a JSON object of the bucket's may hold: a manifest, which names a snapshot's few files, is a few KiB. */
const JSON_BYTES = 1024 * 1024;
/** The most versions S3 deletes in one request. */
const DELETE_BATCH = 1000;
/** What S3 says of a version it could not delete as it is not there: gone already. */
const GONE: readonly string[] = ["NoSuchKey", "NoSuchVersion"];
/** What a request made only as the object it names is so answers, where it is not: none (404), another (412), or one being written (409). */
const REFUSED_CONDITIONS: readonly number[] = [404, 409, 412];

const sha256Hex = (data: string | Buffer): string => createHash("sha256").update(data).digest("hex");
const hmac = (key: string | Buffer, data: string): Buffer => createHmac("sha256", key).update(data).digest();

/** `value` encoded as Signature Version 4 encodes a URI's parts: every byte but RFC 3986's unreserved ones. */
function uriEncode(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/gu, (char) => `%${char.charCodeAt(0).toString(16).toUpperCase()}`);
}

/** A query, as its canonical form and as it is sent: its parameters encoded and in order. */
function canonicalQuery(query: Readonly<Record<string, string>>): string {
  return Object.entries(query)
    .map(([name, value]) => [uriEncode(name), uriEncode(value)] as const)
    .sort(([a, x], [b, y]) => (a < b ? -1 : a > b ? 1 : x < y ? -1 : x > y ? 1 : 0))
    .map(([name, value]) => `${name}=${value}`)
    .join("&");
}

/**
 * The `Authorization` header of `request`, signed with AWS Signature Version 4 for
 * `scope` with `credentials`, at the time its `x-amz-date` header says.
 */
export function sigV4Authorization(request: SigningRequest, scope: SigningScope, credentials: S3Credentials): string {
  const names = Object.keys(request.headers).sort();
  const signedHeaders = names.join(";");
  const canonicalRequest = [
    request.method,
    request.path,
    canonicalQuery(request.query),
    ...names.map((name) => `${name}:${(request.headers[name] ?? "").trim().replace(/\s+/gu, " ")}`),
    "",
    signedHeaders,
    request.payloadHash,
  ].join("\n");
  const time = request.headers["x-amz-date"] ?? "";
  const day = time.slice(0, 8);
  const credentialScope = `${day}/${scope.region}/${scope.service}/aws4_request`;
  const stringToSign = ["AWS4-HMAC-SHA256", time, credentialScope, sha256Hex(canonicalRequest)].join("\n");
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${credentials.secretAccessKey}`, day), scope.region), scope.service), "aws4_request");
  const signature = createHmac("sha256", signingKey).update(stringToSign).digest("hex");
  return `AWS4-HMAC-SHA256 Credential=${credentials.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
}

/** The most S3 lets a presigned URL last: 7 days. */
export const PRESIGNED_MAX_SECONDS = 7 * 24 * 60 * 60;

/**
 * The signature of a request signed in its query, as Signature Version 4's query authentication
 * signs one (a presigned URL's `X-Amz-Signature`): of its method, its path, encoded as it is
 * sent, its query but the signature, every parameter of it `X-Amz-Date` and `X-Amz-Credential`
 * among them, and its host, the one header it signs, its payload unsigned.
 */
export function queryAuthSignature(request: { readonly method: string; readonly path: string; readonly query: Readonly<Record<string, string>>; readonly host: string }, scope: SigningScope, credentials: S3Credentials): string {
  const time = request.query["X-Amz-Date"] ?? "";
  const credentialScope = `${time.slice(0, 8)}/${scope.region}/${scope.service}/aws4_request`;
  const canonicalRequest = [request.method, request.path, canonicalQuery(request.query), `host:${request.host}`, "", "host", UNSIGNED_PAYLOAD].join("\n");
  const stringToSign = ["AWS4-HMAC-SHA256", time, credentialScope, sha256Hex(canonicalRequest)].join("\n");
  const signingKey = hmac(hmac(hmac(hmac(`AWS4${credentials.secretAccessKey}`, time.slice(0, 8)), scope.region), scope.service), "aws4_request");
  return createHmac("sha256", signingKey).update(stringToSign).digest("hex");
}

/**
 * The URL of the object `key` of `bucket`, path-style at `endpoint` (`http(s)://host[:port]`, as
 * whoever is given it reaches the store), presigned for `method` with `credentials` by Signature
 * Version 4's query authentication, as S3's presigned URLs are, at `at`, for `expiresSeconds`
 * (at most PRESIGNED_MAX_SECONDS): it grants that request of that object alone, until then,
 * signing its host alone, so that a request of it may add a range and an If-Match, which the
 * store does not check against the signature, and sends no `x-amz-*` header, which it would.
 */
export function presignedUrl(endpoint: string, bucket: string, key: string, method: "GET" | "HEAD", { region, ...credentials }: S3Credentials & { readonly region: string }, at: Date, expiresSeconds: number): string {
  if (!Number.isInteger(expiresSeconds) || expiresSeconds < 1 || expiresSeconds > PRESIGNED_MAX_SECONDS) throw new RangeError(`a presigned URL lasts 1 s to ${PRESIGNED_MAX_SECONDS} s, not ${expiresSeconds}`);
  const base = new URL(endpoint);
  const path = `${base.pathname.replace(/\/+$/u, "")}/${uriEncode(bucket)}/${key.split("/").map(uriEncode).join("/")}`;
  const time = amzDate(at);
  const query: Record<string, string> = {
    "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
    "X-Amz-Credential": `${credentials.accessKeyId}/${time.slice(0, 8)}/${region}/s3/aws4_request`,
    "X-Amz-Date": time,
    "X-Amz-Expires": String(expiresSeconds),
    "X-Amz-SignedHeaders": "host",
  };
  const signature = queryAuthSignature({ method, path, query, host: base.host }, { region, service: "s3" }, credentials);
  return `${base.protocol}//${base.host}${path}?${canonicalQuery({ ...query, "X-Amz-Signature": signature })}`;
}

/** A time as Signature Version 4 writes it: `YYYYMMDDTHHMMSSZ`. */
function amzDate(at: Date): string {
  return at.toISOString().replace(/[-:]|\.\d{3}/gu, "");
}

/** The characters XML escapes, by the entity of each. */
const XML_ENTITIES: Readonly<Record<string, string>> = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'" };

/** `text` as XML's text. */
const escapeXml = (text: string): string => text.replace(/[&<>"']/gu, (char) => `&#${char.charCodeAt(0)};`);

/** XML's text as the text it is. */
function xmlText(text: string): string {
  return text.replace(/&(#x[0-9a-f]+|#[0-9]+|[a-z]+);/giu, (entity, name: string) =>
    name.startsWith("#x") || name.startsWith("#X")
      ? String.fromCodePoint(Number.parseInt(name.slice(2), 16))
      : name.startsWith("#")
      ? String.fromCodePoint(Number(name.slice(1)))
      : XML_ENTITIES[name] ?? entity);
}

/** The text of every element `name` of `xml`, which holds no other element. */
function elements(xml: string, name: string): string[] {
  return [...xml.matchAll(new RegExp(`<${name}>([^<]*)</${name}>`, "gu"))].map((match) => xmlText(match[1] ?? ""));
}

/** The XML within every element `name` of `xml`, which holds no element of its name. */
function elementsXml(xml: string, name: string): string[] {
  return [...xml.matchAll(new RegExp(`<${name}>(.*?)</${name}>`, "gsu"))].map((match) => match[1] ?? "");
}

/** A response's body, read whole up to `limit` bytes. */
async function bodyText(response: IncomingMessage, limit: number): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of response) {
    const bytes = chunk as Buffer;
    if (size < limit) chunks.push(bytes.subarray(0, limit - size));
    size += bytes.length;
  }
  return Buffer.concat(chunks).toString("utf8");
}

/** A response's body, which must hold at most `limit` bytes, read whole. */
async function boundedText(response: IncomingMessage, limit: number): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of response) {
    size += (chunk as Buffer).length;
    if (size > limit) {
      response.destroy();
      throw new Error(`it holds more than ${limit} bytes`);
    }
    chunks.push(chunk as Buffer);
  }
  return Buffer.concat(chunks).toString("utf8");
}

/** Why a response is a failure: its status, and S3's code and message for it, if it gave them. */
async function failureOf(response: IncomingMessage): Promise<string> {
  const body = await bodyText(response, ERROR_BODY_BYTES);
  const [code] = elements(body, "Code");
  const [message] = elements(body, "Message");
  return [`${response.statusCode}`, code, message].filter(Boolean).join(" ");
}

/**
 * A request failed before its answer began, as the store or the way to it failed it: refused, dropped, or unanswered for
 * IDLE_TIMEOUT_MS. Sent again, it may be answered.
 */
class Unanswered extends Error {}

/** What a request sends: its query, its headers, signed or not, and its body. */
interface Sending {
  readonly query?: Readonly<Record<string, string>>;
  readonly headers?: Readonly<Record<string, string>>;
  /** Headers it is signed with beyond `host` and its date and payload hash, by lower-case name: every `x-amz-*` one, as S3 requires. */
  readonly signedHeaders?: Readonly<Record<string, string>>;
  /** A body in memory, signed; or a file, or `size` bytes of it from `start`, streamed and not signed. */
  readonly body?: { readonly bytes: Buffer } | { readonly file: string; readonly size: number; readonly start?: number };
}

/** Runs each work given it once fewer than `count` run: at most `count` at a time, in the order given. */
function limiter(count: number): <A>(work: () => Promise<A>) => Promise<A> {
  let free = count;
  const waiting: (() => void)[] = [];
  return async (work) => {
    if (free > 0) free -= 1;
    else await new Promise<void>((resolve) => waiting.push(resolve));
    try {
      return await work();
    } finally {
      const next = waiting.shift();
      if (next) next();
      else free += 1;
    }
  };
}

/**
 * Runs `work` for each of `count` items, by its index, `parallel` at a time, in order; of
 * an unbounded count, until one says there is no item of its index (false), none starting
 * after it. The first that fails stops the rest: none starts after it, and each running is
 * aborted through the signal it is given, as `signal` aborts them all; so what they hold, the
 * budget of gets among it, is let go of. Fails with that first failure, once each has ended.
 */
async function eachInParallel(count: number, parallel: number, signal: AbortSignal, work: (index: number, signal: AbortSignal) => Promise<void | false>): Promise<void> {
  const controller = new AbortController();
  const aborted = () => controller.abort(signal.reason);
  signal.addEventListener("abort", aborted, { once: true });
  let next = 0;
  let past = false;
  const failed: { first: { readonly cause: unknown } | null } = { first: null };
  try {
    await Promise.all(Array.from({ length: Math.min(parallel, count) }, async () => {
      while (next < count && !past && failed.first === null) {
        const index = next++;
        try {
          if ((await work(index, controller.signal)) === false) past = true;
        } catch (cause) {
          if (failed.first === null) {
            failed.first = { cause };
            controller.abort(cause);
          }
        }
      }
    }));
  } finally {
    signal.removeEventListener("abort", aborted);
  }
  if (failed.first !== null) throw failed.first.cause;
}

/**
 * Writes what `source` gives into `file` from `start`, `length` bytes and no more, syncing
 * the file to the disk before it would have more than `syncBytes` written since it last did,
 * and once it is all written; each chunk is given to `seen` first. The bytes it wrote: a
 * source that gives more than `length` fails before any of the rest is written.
 */
async function writeSynced(file: FileHandle, source: AsyncIterable<Buffer>, start: number, length: number, syncBytes: number, seen: (chunk: Buffer) => void = () => {}): Promise<number> {
  let position = start;
  let unsynced = 0;
  for await (const chunk of source) {
    if (position - start + chunk.length > length) throw new Error(`it holds more than the ${length} bytes it is said to`);
    seen(chunk);
    for (let offset = 0; offset < chunk.length;) {
      if (unsynced === syncBytes) {
        await file.datasync();
        unsynced = 0;
      }
      const { bytesWritten } = await file.write(chunk, offset, Math.min(syncBytes - unsynced, chunk.length - offset), position);
      offset += bytesWritten;
      position += bytesWritten;
      unsynced += bytesWritten;
    }
  }
  await file.datasync();
  return position - start;
}

/** What a request's body is sent from a file in, and a file hashed in, at a time, into one buffer it keeps: 1 MiB. */
const FILE_CHUNK_BYTES = 1024 ** 2;

/**
 * The buffers of FILE_CHUNK_BYTES the agent's bodies and hashes of files read into, each lent to one at a time and kept for
 * the next once it is given back, so a save's parts, one after another, read into the same few rather than each into its own
 * for a collection to free: as many kept as SPARE_CHUNKS at most, the most read into at once (a save's parts at a time, and
 * the downloads', each file's at once).
 */
const spareChunks: Buffer[] = [];
const SPARE_CHUNKS = 4 * SNAPSHOT_PARTS_AT_ONCE;

/** A buffer of FILE_CHUNK_BYTES to read into until `use` ends, then kept for the next (spareChunks). */
async function withChunk<A>(use: (buffer: Buffer) => Promise<A>): Promise<A> {
  const buffer = spareChunks.pop() ?? Buffer.allocUnsafeSlow(FILE_CHUNK_BYTES);
  try {
    return await use(buffer);
  } finally {
    if (spareChunks.length < SPARE_CHUNKS) spareChunks.push(buffer);
  }
}

/**
 * Sends `size` bytes of the file at `path` from the byte `start` as `request`'s body, and ends it: read into one buffer
 * of FILE_CHUNK_BYTES (withChunk), used again for each read once the request has written out what it was given, so a body
 * holds that buffer and no more, however large it is, and none of what it sent waits for a collection to be freed. Fails
 * Unanswered where the request could not be written, as the way to the store failed it.
 */
async function sendFile(request: ClientRequest, path: string, start: number, size: number): Promise<void> {
  const handle = await open(path, "r");
  try {
    await withChunk(async (buffer) => {
      for (let sent = 0; sent < size;) {
        const { bytesRead } = await handle.read(buffer, 0, Math.min(buffer.length, size - sent), start + sent);
        if (bytesRead === 0) throw new Error(`${path} ends ${sent} bytes into the ${size} sent from its byte ${start}`);
        await new Promise<void>((resolve, reject) =>
          request.write(buffer.subarray(0, bytesRead), (error) => (error ? reject(new Unanswered(error.message, { cause: error })) : resolve()))
        );
        sent += bytesRead;
      }
    });
    request.end();
  } finally {
    await handle.close();
  }
}

/** The SHA-256 of the file at `path`, in hex, read once into one buffer of FILE_CHUNK_BYTES (withChunk). */
async function sha256Of(path: string): Promise<string> {
  const handle = await open(path, "r");
  try {
    return await withChunk(async (buffer) => {
      const hash = createHash("sha256");
      for (let read = 0; ;) {
        const { bytesRead } = await handle.read(buffer, 0, buffer.length, read);
        if (bytesRead === 0) return hash.digest("hex");
        hash.update(buffer.subarray(0, bytesRead));
        read += bytesRead;
      }
    });
  } finally {
    await handle.close();
  }
}

/** The bucket of `options`, reached over HTTP(S) as the module says. */
export function makeS3Bucket(options: S3Options): S3Bucket {
  const { partBytes = PART_BYTES, parallel = PARALLEL, syncBytes = SYNC_BYTES, copyBytes = COPY_BYTES, resendWithinMs = RESEND_WITHIN_MS, resendFirstMs = RESEND_FIRST_MS, failureForgottenMs = FAILURE_FORGOTTEN_MS } = options;
  // Every get of the bucket's, so what they hold not yet on the disk, together, is within the budget.
  const getting = limiter(parallel);
  /**
   * Since when every request of the bucket's has failed as one that is sent again does (RESEND_WITHIN_MS), and when one last
   * did; or null as the last was answered otherwise, or none has failed for failureForgottenMs.
   */
  let failing: { readonly since: number; last: number } | null = null;
  const endpoint = new URL(options.endpoint);
  const send = endpoint.protocol === "https:" ? httpsRequest : httpRequest;
  const base = endpoint.pathname.replace(/\/+$/u, "");

  /** The object `key` as `/<bucket>/<key>`, encoded, or the bucket for null: a request's path, after the endpoint's, and a copy's source. */
  const inBucket = (key: string | null): string => `/${uriEncode(options.bucket)}${key === null ? "" : `/${key.split("/").map(uriEncode).join("/")}`}`;

  /** Sends a signed request, and answers its response once it begins; fails Unanswered where it fails before, as the way to the store does. */
  const sendOnce = async (method: string, key: string | null, { query = {}, headers = {}, signedHeaders = {}, body }: Sending, signal: AbortSignal): Promise<IncomingMessage> => {
    const payloadHash = body === undefined ? sha256Hex("") : "bytes" in body ? sha256Hex(body.bytes) : UNSIGNED_PAYLOAD;
    const signed = { ...signedHeaders, host: endpoint.host, "x-amz-content-sha256": payloadHash, "x-amz-date": amzDate(new Date()) };
    const path = `${base}${inBucket(key)}`;
    const authorization = sigV4Authorization({ method, path, query, headers: signed, payloadHash }, { region: options.region, service: "s3" }, options);
    const search = canonicalQuery(query);
    const length = body === undefined ? 0 : "bytes" in body ? body.bytes.length : body.size;
    const requestOptions: RequestOptions = {
      method,
      host: endpoint.hostname,
      port: endpoint.port,
      path: search ? `${path}?${search}` : path,
      headers: { ...headers, ...signed, authorization, "content-length": String(length) },
      signal,
    };
    return new Promise<IncomingMessage>((resolve, reject) => {
      const request: ClientRequest = send(requestOptions, resolve);
      request.setTimeout(IDLE_TIMEOUT_MS, () => request.destroy(new Error(`no answer within ${IDLE_TIMEOUT_MS / 1000}s`)));
      request.once("error", (error) => reject(signal.aborted ? error : new Unanswered(error.message, { cause: error })));
      if (body === undefined) request.end();
      else if ("bytes" in body) request.end(body.bytes);
      else sendFile(request, body.file, body.start ?? 0, body.size).catch((error: unknown) => {
        // Failed with its own error, first: the request's, as it is destroyed with it, is no failure of the store's.
        reject(error);
        request.destroy(error instanceof Error ? error : new Error(String(error)));
      });
    });
  };

  /**
   * Sends a signed request as sendOnce does, and again, signed anew, where it fails Unanswered or is answered as RESENT_STATUSES
   * says, for as long as RESEND_WITHIN_MS says: its last response, once it begins, or how it last failed. Where what it asks is
   * done only as the bucket is so, as of an object's ETag or of an upload there still, and it is sent again, an answer that is
   * one of `refusals` fails it, as a send before may have done it.
   */
  const call = async (method: string, key: string | null, sending: Sending, signal: AbortSignal, refusals: readonly number[] = []): Promise<IncomingMessage> => {
    let failedAt: number | null = null;
    for (let sent = 1, waitMs = resendFirstMs; ; sent += 1, waitMs = Math.min(2 * waitMs, RESEND_MOST_MS)) {
      const answered = await sendOnce(method, key, sending, signal).catch((error: unknown) => {
        if (error instanceof Unanswered && !signal.aborted) return error;
        throw error;
      });
      if (!(answered instanceof Unanswered) && !RESENT_STATUSES.includes(answered.statusCode ?? 0)) {
        failing = null;
        if (sent === 1 || !refusals.includes(answered.statusCode ?? 0)) return answered;
        await bodyText(answered, 0);
        throw new Error(`it was refused (${answered.statusCode}) once sent again, ${sent} sends in all, as one before, which failed, may have done it`);
      }
      const now = Date.now();
      failedAt ??= now;
      if (failing === null || now - failing.last > failureForgottenMs) failing = { since: now, last: now };
      else failing.last = now;
      if (now + waitMs - Math.min(failedAt, failing.since) > resendWithinMs) {
        if (answered instanceof Unanswered) throw sent === 1 ? answered : new Error(`${answered.message}, as it did each of the ${sent} times it was sent, over ${Math.round((now - failedAt) / 1000)} s`);
        return answered;
      }
      if (!(answered instanceof Unanswered)) await bodyText(answered, 0);
      await sleep(waitMs, undefined, { signal });
    }
  };

  /** `run`'s answer, or why it failed, as the bucket's `operation` of `key`. */
  const attempt = <A>(operation: string, key: string, run: (signal: AbortSignal) => Promise<A>): Effect.Effect<A, S3Error> =>
    Effect.tryPromise({
      try: run,
      catch: (cause) => new S3Error({ operation, key, reason: cause instanceof Error ? cause.message : String(cause) }),
    });

  /** The response, read to its end, when it is a success; else why it is not. */
  const succeeded = async (response: IncomingMessage, also: readonly number[] = []): Promise<IncomingMessage> => {
    const status = response.statusCode ?? 0;
    if ((status >= 200 && status < 300) || also.includes(status)) return response;
    throw new Error(await failureOf(response));
  };

  /**
   * Puts the object `key` in `count` parts, each sent by `part(number, query, signal)`
   * (its number from 1, the query that names it, and what aborts it) and answering its
   * ETag, `parallel` at a time; aborted if any fails, the parts still being sent with it.
   * Of an unbounded count, the parts are those up to the first that `part` says there is
   * none of (null). The ETag of the object the parts make.
   */
  const multipart = async (
    key: string,
    count: number,
    part: (number: number, query: Readonly<Record<string, string>>, signal: AbortSignal) => Promise<string | null>,
    signal: AbortSignal,
  ): Promise<string> => {
    const created = await bodyText(await succeeded(await call("POST", key, { query: { uploads: "" } }, signal)), Number.POSITIVE_INFINITY);
    const [uploadId] = elements(created, "UploadId");
    if (!uploadId) throw new Error("it began no multipart upload");
    try {
      const etags: string[] = [];
      await eachInParallel(count, parallel, signal, async (index, partSignal) => {
        const etag = await part(index + 1, { partNumber: String(index + 1), uploadId }, partSignal);
        if (etag === null) return false;
        etags[index] = etag;
        return undefined;
      });
      const parts = etags.map((etag, index) => `<Part><PartNumber>${index + 1}</PartNumber><ETag>${escapeXml(etag)}</ETag></Part>`).join("");
      const bytes = Buffer.from(`<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUpload>${parts}</CompleteMultipartUpload>`);
      // S3 may answer 200 with an error, the parts not put together.
      const completed = await bodyText(await succeeded(await call("POST", key, { query: { uploadId }, headers: { "content-type": "application/xml" }, body: { bytes } }, signal, [404])), ERROR_BODY_BYTES);
      if (elements(completed, "Code").length > 0) throw new Error(`its parts were not put together: ${elements(completed, "Code").join(" ")} ${elements(completed, "Message").join(" ")}`);
      const [etag] = elements(completed, "ETag");
      if (!etag) throw new Error("its parts were put together with no ETag");
      return etag;
    } catch (cause) {
      await call("DELETE", key, { query: { uploadId } }, AbortSignal.timeout(IDLE_TIMEOUT_MS)).then((response) => bodyText(response, 0), () => undefined);
      throw cause;
    }
  };

  /** The object `key`, parsed as JSON, and the ETag it was answered with, if any, or null when there is none. */
  const readJson = async (key: string, signal: AbortSignal): Promise<{ readonly value: unknown; readonly etag: string | undefined } | null> => {
    const response = await succeeded(await call("GET", key, {}, signal), [404]);
    if (response.statusCode === 404) {
      await bodyText(response, 0);
      return null;
    }
    const text = await boundedText(response, JSON_BYTES);
    try {
      return { value: JSON.parse(text) as unknown, etag: response.headers.etag };
    } catch {
      throw new Error("it is not JSON");
    }
  };

  const putJsonIf = (key: string, value: unknown, etag: string | null): Effect.Effect<boolean, S3Error> =>
    attempt("upload", key, async (signal) => {
      const bytes = Buffer.from(JSON.stringify(value));
      const condition = etag === null ? { "if-none-match": "*" } : { "if-match": etag };
      const response = await succeeded(await call("PUT", key, { headers: { "content-type": "application/json", ...condition }, body: { bytes } }, signal, REFUSED_CONDITIONS), REFUSED_CONDITIONS);
      await bodyText(response, 0);
      return !REFUSED_CONDITIONS.includes(response.statusCode ?? 0);
    });

  const removeIf = (key: string, etag: string): Effect.Effect<boolean, S3Error> =>
    attempt("deletion", key, async (signal) => {
      // Refused where it is another (412), or none: SeaweedFS answers 412 for one not there too, S3 404; and where a write
      // of it runs at once (409, S3's ConditionalRequestConflict), which is another once it is through.
      const response = await succeeded(await call("DELETE", key, { headers: { "if-match": etag } }, signal, REFUSED_CONDITIONS), REFUSED_CONDITIONS);
      await bodyText(response, 0);
      return !REFUSED_CONDITIONS.includes(response.statusCode ?? 0);
    });

  /** The ranges of an object of `size` bytes, a part each: their first byte and their length. */
  const ranges = (size: number): { readonly start: number; readonly length: number }[] =>
    Array.from({ length: Math.ceil(size / partBytes) }, (_, index) => ({ start: index * partBytes, length: Math.min(partBytes, size - index * partBytes) }));

  const bucket: Omit<S3Bucket, "checkConditions"> = {
    putFile: (key, path, ready) =>
      attempt("upload", key, async (signal) => {
        const { size } = await stat(path);
        if (size <= partBytes) {
          await ready?.(size);
          const response = await succeeded(await call("PUT", key, { body: { file: path, size } }, signal));
          await bodyText(response, 0);
          const etag = response.headers.etag;
          if (!etag) throw new Error("it was answered with no ETag");
          return etag;
        }
        const parts = ranges(size);
        return multipart(key, parts.length, async (number, query, partSignal) => {
          const { start, length } = parts[number - 1] ?? { start: 0, length: 0 };
          await ready?.(start + length);
          const response = await succeeded(await call("PUT", key, { query, body: { file: path, size: length, start } }, partSignal));
          await bodyText(response, 0);
          const etag = response.headers.etag;
          if (!etag) throw new Error(`its part ${number} was answered with no ETag`);
          return etag;
        }, signal);
      }),

    putWritten: (key, path, reached) =>
      attempt("upload", key, async (signal) => {
        const whole = await reached(partBytes + 1);
        if (whole !== null) {
          const response = await succeeded(await call("PUT", key, { body: { file: path, size: whole } }, signal));
          await bodyText(response, 0);
          const etag = response.headers.etag;
          if (!etag) throw new Error("it was answered with no ETag");
          return etag;
        }
        return multipart(key, Number.POSITIVE_INFINITY, async (number, query, partSignal) => {
          const start = (number - 1) * partBytes;
          // Whether the file holds a byte past this part says whether it is the last.
          const size = await reached(start + partBytes + 1);
          const length = size === null ? partBytes : Math.min(partBytes, size - start);
          if (length <= 0) return null;
          const response = await succeeded(await call("PUT", key, { query, body: { file: path, size: length, start } }, partSignal));
          await bodyText(response, 0);
          const etag = response.headers.etag;
          if (!etag) throw new Error(`its part ${number} was answered with no ETag`);
          return etag;
        }, signal);
      }),

    getFile: (key, path, size) =>
      attempt("download", key, async (signal) => {
        const file = await open(path, "w");
        try {
          if (size <= partBytes) {
            const hash = createHash("sha256");
            const bytes = await getting(async () => writeSynced(file, await succeeded(await call("GET", key, {}, signal)), 0, size, syncBytes, (chunk) => hash.update(chunk)));
            return { bytes, sha256: hash.digest("hex") };
          }
          // In ranges, each written where it goes, then read again for its hash.
          await file.truncate(size);
          const parts = ranges(size);
          await eachInParallel(parts.length, parallel, signal, async (index, rangeSignal) => {
            const { start, length } = parts[index] ?? { start: 0, length: 0 };
            await getting(async () => {
              const response = await succeeded(await call("GET", key, { headers: { range: `bytes=${start}-${start + length - 1}` } }, rangeSignal));
              if (response.statusCode !== 206 || Number(response.headers["content-length"]) !== length) {
                await bodyText(response, 0);
                throw new Error(`its range from byte ${start} was answered ${response.statusCode} with ${response.headers["content-length"]} bytes, not ${length}`);
              }
              await writeSynced(file, response, start, length, syncBytes);
            });
          });
        } finally {
          await file.close();
        }
        return { bytes: (await stat(path)).size, sha256: await sha256Of(path) };
      }),

    putJson: (key, value) =>
      attempt("upload", key, async (signal) => {
        const bytes = Buffer.from(JSON.stringify(value));
        await bodyText(await succeeded(await call("PUT", key, { headers: { "content-type": "application/json" }, body: { bytes } }, signal)), 0);
      }),

    putJsonIf,

    getJson: (key) => attempt("read", key, (signal) => readJson(key, signal)).pipe(Effect.map((found) => found?.value ?? null)),

    getTaggedJson: (key) =>
      attempt("read", key, async (signal) => {
        const found = await readJson(key, signal);
        if (found === null) return null;
        if (!found.etag) throw new Error("it was answered with no ETag");
        return { value: found.value, etag: found.etag };
      }),

    copy: (from, to, size) =>
      attempt("copy", `${from} to ${to}`, async (signal) => {
        const source = { "x-amz-copy-source": inBucket(from) };
        if (size <= copyBytes) return void (await bodyText(await succeeded(await call("PUT", to, { signedHeaders: source }, signal)), 0));
        // In parts of the most S3 copies at once.
        const parts = Array.from({ length: Math.ceil(size / copyBytes) }, (_, index) => ({ start: index * copyBytes, length: Math.min(copyBytes, size - index * copyBytes) }));
        await multipart(to, parts.length, async (number, query, partSignal) => {
          const { start, length } = parts[number - 1] ?? { start: 0, length: 0 };
          const range = { ...source, "x-amz-copy-source-range": `bytes=${start}-${start + length - 1}` };
          const answered = await bodyText(await succeeded(await call("PUT", to, { query, signedHeaders: range }, partSignal)), ERROR_BODY_BYTES);
          const [etag] = elements(answered, "ETag");
          if (!etag) throw new Error(`its part ${number} was answered with no ETag`);
          return etag;
        }, signal);
      }),

    head: (key) =>
      attempt("look", key, async (signal) => {
        const response = await succeeded(await call("HEAD", key, {}, signal), [404]);
        await bodyText(response, 0);
        if (response.statusCode === 404) return null;
        const etag = response.headers.etag;
        if (!etag) throw new Error("it was answered with no ETag");
        return { bytes: Number(response.headers["content-length"]), etag };
      }),

    remove: (key) =>
      attempt("deletion", key, async (signal) => {
        await bodyText(await succeeded(await call("DELETE", key, {}, signal), [404]), 0);
      }),

    removeIf,

    list: (prefix) =>
      attempt("listing", `${prefix}*`, async (signal) => {
        const listed: ListedObject[] = [];
        let token: string | undefined;
        do {
          const query = { "list-type": "2", prefix, ...(token === undefined ? {} : { "continuation-token": token }) };
          const page = await bodyText(await succeeded(await call("GET", null, { query }, signal)), Number.POSITIVE_INFINITY);
          for (const contents of elementsXml(page, "Contents")) {
            const [key] = elements(contents, "Key");
            const writtenAt = Date.parse(elements(contents, "LastModified")[0] ?? "");
            if (key === undefined || Number.isNaN(writtenAt)) throw new Error(`it listed an object with no key or no time it was written: ${contents}`);
            listed.push({ key, writtenAt });
          }
          token = elements(page, "IsTruncated")[0] === "true" ? elements(page, "NextContinuationToken")[0] : undefined;
        } while (token !== undefined);
        return listed;
      }),

    abortUploads: (prefix) =>
      attempt("abort", `${prefix}*`, async (signal) => {
        const begun: { readonly key: string; readonly uploadId: string }[] = [];
        let after: { readonly key: string; readonly uploadId: string } | undefined;
        do {
          const query = { uploads: "", prefix, ...(after === undefined ? {} : { "key-marker": after.key, "upload-id-marker": after.uploadId }) };
          const page = await bodyText(await succeeded(await call("GET", null, { query }, signal)), Number.POSITIVE_INFINITY);
          for (const upload of elementsXml(page, "Upload")) {
            const [key] = elements(upload, "Key");
            const [uploadId] = elements(upload, "UploadId");
            if (key === undefined || uploadId === undefined) throw new Error(`it listed an upload with no key or no id: ${upload}`);
            begun.push({ key, uploadId });
          }
          const [key] = elements(page, "NextKeyMarker");
          const [uploadId] = elements(page, "NextUploadIdMarker");
          after = elements(page, "IsTruncated")[0] === "true" && key !== undefined && uploadId !== undefined ? { key, uploadId } : undefined;
        } while (after !== undefined);
        for (const { key, uploadId } of begun) await bodyText(await succeeded(await call("DELETE", key, { query: { uploadId } }, signal), [404]), 0);
        return begun.length;
      }),

    listVersions: (prefix) =>
      attempt("listing of versions", `${prefix}*`, async (signal) => {
        const listed: ListedVersion[] = [];
        let after: ObjectVersion | undefined;
        do {
          const query = { versions: "", prefix, ...(after === undefined ? {} : { "key-marker": after.key, "version-id-marker": after.versionId }) };
          const page = await bodyText(await succeeded(await call("GET", null, { query }, signal)), Number.POSITIVE_INFINITY);
          if (!page.includes("<ListVersionsResult")) throw new Error(`it answered no listing of versions: ${page.slice(0, 200)}`);
          // Versions and delete markers as they come, which is in order.
          for (const [, kind, entry = ""] of page.matchAll(/<(Version|DeleteMarker)>(.*?)<\/\1>/gsu)) {
            const [key] = elements(entry, "Key");
            const [versionId] = elements(entry, "VersionId");
            const writtenAt = Date.parse(elements(entry, "LastModified")[0] ?? "");
            const bytes = kind === "DeleteMarker" ? 0 : Number(elements(entry, "Size")[0]);
            if (key === undefined || versionId === undefined || Number.isNaN(writtenAt) || !Number.isInteger(bytes)) {
              throw new Error(`it listed a version with no key, id, time it was written or size: ${entry}`);
            }
            listed.push({ key, versionId, writtenAt, bytes, latest: elements(entry, "IsLatest")[0] === "true", deleteMarker: kind === "DeleteMarker" });
          }
          if (elements(page, "IsTruncated")[0] !== "true") break;
          // A listing cut short that does not say where it goes on is not listed whole: nothing of it is taken.
          const [key] = elements(page, "NextKeyMarker");
          const [versionId] = elements(page, "NextVersionIdMarker");
          if (!key || !versionId) throw new Error(`its listing went on past a page that names no key and version to go on from (NextKeyMarker "${key ?? ""}", NextVersionIdMarker "${versionId ?? ""}")`);
          after = { key, versionId };
        } while (after !== undefined);
        return listed;
      }),

    removeVersions: (versions) =>
      attempt("deletion of versions", versions.length === 1 ? `${versions[0]?.key}` : `${versions.length} versions`, async (signal) => {
        const refused: RefusedVersion[] = [];
        for (let start = 0; start < versions.length; start += DELETE_BATCH) {
          const objects = versions.slice(start, start + DELETE_BATCH).map(({ key, versionId }) => `<Object><Key>${escapeXml(key)}</Key><VersionId>${escapeXml(versionId)}</VersionId></Object>`);
          const bytes = Buffer.from(`<?xml version="1.0" encoding="UTF-8"?><Delete><Quiet>true</Quiet>${objects.join("")}</Delete>`);
          // S3 takes a DeleteObjects only with its body's MD5.
          const headers = { "content-type": "application/xml", "content-md5": createHash("md5").update(bytes).digest("base64") };
          const answered = await bodyText(await succeeded(await call("POST", null, { query: { delete: "" }, headers, body: { bytes } }, signal)), Number.POSITIVE_INFINITY);
          // Quiet, it answers the versions it did not delete alone: of those, one gone already is gone. An answer that is no
          // DeleteResult, or an error of no version, is the request's failure, as what it deleted cannot be told.
          if (!answered.includes("<DeleteResult")) throw new Error(`it answered no result of a deletion: ${answered.slice(0, 200)}`);
          for (const error of elementsXml(answered, "Error")) {
            const [key] = elements(error, "Key");
            const code = elements(error, "Code")[0] ?? "";
            const message = elements(error, "Message")[0] ?? "";
            if (!key) throw new Error(`it answered an error of no version: ${code} ${message}`);
            if (GONE.includes(code)) continue;
            refused.push({ key, versionId: elements(error, "VersionId")[0] ?? "", code, message });
          }
        }
        return refused;
      }),
  };
  return { ...bucket, checkConditions: conditionsOf(bucket) };
}

/** checkConditions of `bucket`, as S3Bucket says. */
const conditionsOf = (bucket: Omit<S3Bucket, "checkConditions">): Effect.Effect<void, S3Error | StoreUnconditional> =>
  Effect.suspend(() => {
    const key = `${PROBES}/${randomBytes(8).toString("hex")}.json`;
    const unheld = `"${"0".repeat(32)}"`;
    const refused = (condition: string) => Effect.fail(new StoreUnconditional({ condition }));
    /** `asked`, a request on `condition`, as the store answers it: one it says it does not implement (501) refuses the store. */
    const conditioned = <A>(condition: string, asked: Effect.Effect<A, S3Error>): Effect.Effect<A, S3Error | StoreUnconditional> =>
      asked.pipe(Effect.catchIf((error) => UNIMPLEMENTED.test(error.reason), () => refused(`${condition}, which it says it does not implement`)));
    return Effect.gen(function*() {
      // What the probes of agents stopped as they probed left, gone.
      const now = Date.now();
      const left = (yield* bucket.list(`${PROBES}/`)).filter(({ writtenAt }) => now - writtenAt > PROBES_GRACE_MS);
      yield* Effect.forEach(left, ({ key: stale }) => bucket.remove(stale), { discard: true });
      yield* bucket.putJson(key, { probe: 1 });
      const held = yield* bucket.getTaggedJson(key);
      if (held === null) return yield* new S3Error({ operation: "read", key, reason: "it holds nothing of what was put" });
      const ifMatch = "a PUT as of an ETag (If-Match)";
      if (yield* conditioned(ifMatch, bucket.putJsonIf(key, { probe: 2 }, unheld))) return yield* refused("a PUT as of an ETag it does not hold (If-Match)");
      if (yield* conditioned("a PUT of none (If-None-Match: *)", bucket.putJsonIf(key, { probe: 3 }, null))) return yield* refused("a PUT of an object it holds already (If-None-Match: *)");
      if (!(yield* conditioned(ifMatch, bucket.putJsonIf(key, { probe: 4 }, held.etag)))) return yield* refused("a PUT as of the ETag it holds (If-Match), which it refuses");
      const reheld = yield* bucket.getTaggedJson(key);
      if (reheld === null) return yield* new S3Error({ operation: "read", key, reason: "it holds nothing of what was put" });
      const ifMatchDelete = "a DELETE as of an ETag (If-Match)";
      if (yield* conditioned(ifMatchDelete, bucket.removeIf(key, unheld))) return yield* refused("a DELETE as of an ETag it does not hold (If-Match)");
      if (!(yield* conditioned(ifMatchDelete, bucket.removeIf(key, reheld.etag)))) return yield* refused("a DELETE as of the ETag it holds (If-Match), which it refuses");
    }).pipe(Effect.ensuring(bucket.remove(key).pipe(Effect.ignore)));
  });
