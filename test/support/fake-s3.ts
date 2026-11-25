/**
 * A stand-in for an S3 API, in process, serving one bucket by path-style URLs as
 * SeaweedFS does: PutObject (as of an ETag, or of none, too), CopyObject, GetObject (of a range too), HeadObject, DeleteObject (as of an ETag too),
 * ListObjectsV2, multipart uploads (CreateMultipartUpload, UploadPart, UploadPartCopy,
 * CompleteMultipartUpload, AbortMultipartUpload, ListMultipartUploads), and, of the versions a
 * test gives it, ListObjectVersions and DeleteObjects, every
 * request's Signature Version 4 checked against the credentials it is given, in its
 * Authorization header or in its query, as a presigned URL's is, from its date to its expiry, by
 * a clock a test may set behind (clockBehindMs), with every
 * `x-amz-*` header signed, and a signed payload's hash against the payload. What it was
 * asked is recorded in order, a request can be made to fail, and its gets and heads to wait,
 * as they would on a network, and the whole of it to go away and come back.
 */
import { createHash } from "node:crypto";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

import { type ListedVersion, queryAuthSignature, type S3Credentials, sigV4Authorization, UNSIGNED_PAYLOAD } from "../../src/node-agent/s3.ts";

/** A running stand-in. */
export interface FakeS3 {
  readonly endpoint: string;
  /** The bucket's objects, by key. */
  readonly objects: Map<string, Buffer>;
  /**
   * When each object was last written, in milliseconds since the epoch, by key: now as it
   * is written, as the store would, but for one a test sets here.
   */
  readonly writtenAt: Map<string, number>;
  /**
   * What was asked, in order: `<METHOD> <key>`, a copy's as `PUT <key> from <source>`, the
   * bucket's own requests as `<METHOD> ?<query>`; of a multipart upload, `<METHOD> <key>?uploads`
   * as it begins, `... part <n>` for a part, `... complete` and `... abort`; of a range,
   * `GET <key> bytes=<first>-<last>`.
   */
  readonly requests: string[];
  /** The multipart uploads begun and neither completed nor aborted, by their ids. */
  readonly uploads: Map<string, { readonly key: string; readonly parts: Map<number, Buffer> }>;
  /**
   * The versions and delete markers it lists as a versioned bucket does (ListObjectVersions), as a test sets them: by key,
   * each key's newest first. DeleteObjects takes those it deletes out.
   */
  readonly versions: ListedVersion[];
  /** The code DeleteObjects answers a version of the key `key` it does not delete with, as S3 would, where it gives one; null deletes it. */
  refuseVersion: (key: string, versionId: string) => string | null;
  /** The body it answers a ListObjectVersions or a DeleteObjects with (`asked` as `requests` records it), given the one it would: a test's to rewrite, as of a store that answers amiss. */
  answers: (asked: string, body: string) => string;
  /** Answers a request (`asked` as `requests` records it) with the status it gives, as S3 would with an error, at once, rather than doing it; null does it. */
  refuse: (method: string, key: string, asked: string) => number | null;
  /** How long it waits before it answers a request `refuse` refuses, its body unread: as SeaweedFS's gateway answers an upload SlowDown once it waited a minute for room (from 4.54). */
  refusedAfterMs: number;
  /** How long it waits before it answers a get of an object, so gets overlap as they would on a network. */
  getDelayMs: number;
  /** Whether a get of a whole object is answered with its ETag, as S3 does; a test's to unset, as of a store that does not. */
  getsTagged: boolean;
  /** Whether a get, a put or a delete honours its conditions (If-Match, If-None-Match), as S3 does; a test's to unset, as of a store that ignores them. */
  honoursConditions: boolean;
  /**
   * Whether a put of the object `key` is answered: "written" writes it and drops the connection unanswered, as a store whose
   * answer is lost does; "unwritten" drops it before writing; "later" drops it unwritten, and writes it, as of its conditions
   * then, once the object's next get is answered, as a store does a write it took and had not done yet; null answers it.
   */
  dropsPut: (key: string) => "written" | "unwritten" | "later" | null;
  /** What a get of the object `key` waits on before it is answered, where it gives one, as one of a large image waits on the network: a test's to settle. */
  holdGet: (key: string) => Promise<void> | null;
  /**
   * What a put of the object `key`, or of a part of it, waits on before it is written, where it gives one, as one of a large
   * image waits on the network: a test's to settle. One whose client has gone meanwhile is not written, as S3 writes no upload
   * it was not sent whole.
   */
  holdPut: (key: string) => Promise<void> | null;
  /** The most gets of objects it has answered at once. */
  readonly mostGetting: () => number;
  /** How long it waits before it answers a head of an object, as a store's first byte takes. */
  headDelayMs: number;
  /** How far its clock runs behind the test's, in milliseconds, as a store's may: what it takes a presigned URL's date and expiry by. */
  clockBehindMs: number;
  /** The most heads of objects it has answered at once, since it was last forgotten. */
  readonly mostHeading: () => number;
  /** Forgets the most heads it has answered at once, counting anew from those it answers now. */
  readonly forgetMostHeading: () => void;
  /** Stops listening, every connection it has dropped, so that each is refused, as a store away refuses it, until it comes back. */
  readonly goAway: () => Promise<void>;
  /** Listens again where it did, as a store back does. */
  readonly comeBack: () => Promise<void>;
  readonly close: () => Promise<void>;
}

/** What startFakeS3 is given: its bucket, region and credentials, and how many keys a listing's page holds. */
export interface FakeS3Options extends S3Credentials {
  readonly bucket: string;
  readonly region: string;
  readonly pageSize?: number;
}

const AUTHORIZATION = /^AWS4-HMAC-SHA256 Credential=[^/]+\/\d{8}\/[^/]+\/s3\/aws4_request, SignedHeaders=([a-z0-9;-]+), Signature=[0-9a-f]{64}$/u;

const escapeXml = (text: string): string => text.replace(/[&<>"']/gu, (char) => `&#${char.charCodeAt(0)};`);

/** A time as Signature Version 4 writes it, `YYYYMMDDTHHMMSSZ`, as milliseconds since the epoch, or NaN. */
const amzTime = (value: string): number => {
  const parts = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z$/u.exec(value);
  return parts ? Date.UTC(Number(parts[1]), Number(parts[2]) - 1, Number(parts[3]), Number(parts[4]), Number(parts[5]), Number(parts[6])) : Number.NaN;
};

/**
 * Why a request signed in its query (a presigned URL), of `method` at `url`, sent to `host`, is
 * refused, as S3 refuses one: not signed by the keys it is given, for its method, path, query and
 * host, its host the one header it signs; or, by the store's clock, `now`, before its date or past
 * its expiry; null where it is not.
 */
function queryRefusal(method: string, url: URL, host: string, { region, ...credentials }: S3Credentials & { readonly region: string }, now: number): string | null {
  const query = Object.fromEntries(url.searchParams);
  const { "X-Amz-Signature": signature = "", ...signedQuery } = query;
  if (query["X-Amz-Algorithm"] !== "AWS4-HMAC-SHA256") return "the request is not signed with Signature Version 4";
  const [keyId, day, scopeRegion, service, terminal] = (query["X-Amz-Credential"] ?? "").split("/");
  if (keyId !== credentials.accessKeyId || scopeRegion !== region || service !== "s3" || terminal !== "aws4_request" || day !== query["X-Amz-Date"]?.slice(0, 8)) return "the request is signed by no key of the store's";
  if (query["X-Amz-SignedHeaders"] !== "host") return "the request signs other headers than its host";
  const expires = Number(query["X-Amz-Expires"]);
  const at = amzTime(query["X-Amz-Date"] ?? "");
  if (!Number.isInteger(expires) || expires < 1 || expires > 7 * 24 * 60 * 60 || Number.isNaN(at)) return "the request's date or expiry is not one";
  if (now < at) return "the request is not valid yet";
  if (now > at + expires * 1000) return "the request has expired";
  const expected = queryAuthSignature({ method, path: url.pathname, query: signedQuery, host }, { region, service: "s3" }, credentials);
  return signature === expected ? null : "the signature is not the request's";
}

function error(response: ServerResponse, status: number, code: string, message: string): void {
  response.writeHead(status, { "content-type": "application/xml" }).end(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code><Message>${escapeXml(message)}</Message></Error>`);
}

async function bodyOf(request: IncomingMessage): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  return Buffer.concat(chunks);
}

/** Starts the stand-in on a port of its own. */
export async function startFakeS3({ bucket, region, accessKeyId, secretAccessKey, pageSize = 2 }: FakeS3Options): Promise<FakeS3> {
  const objects = new Map<string, Buffer>();
  const writtenAt = new Map<string, number>();
  // What each object was answered with as it was written, as S3 does: a multipart one's
  // is not its bytes' MD5. One a test sets in `objects` is its bytes'.
  const etags = new Map<string, { readonly bytes: Buffer; readonly etag: string }>();
  const write = (key: string, bytes: Buffer, etag: string): void => {
    objects.set(key, bytes);
    etags.set(key, { bytes, etag });
    writtenAt.set(key, Date.now());
  };
  const etagHeld = (key: string, object: Buffer): string => {
    const written = etags.get(key);
    return written?.bytes === object ? written.etag : etagOf(object);
  };
  const requests: string[] = [];
  /** The puts taken and not yet written, by key, each written once its object's next get is answered (dropsPut). */
  const writtenLater = new Map<string, () => void>();
  const uploads = new Map<string, { readonly key: string; readonly parts: Map<number, Buffer> }>();
  const versions: ListedVersion[] = [];
  let getting = 0;
  let mostGetting = 0;
  let heading = 0;
  let mostHeading = 0;
  const etagOf = (bytes: Buffer): string => `"${createHash("md5").update(bytes).digest("hex")}"`;

  const handle = async (request: IncomingMessage, response: ServerResponse): Promise<void> => {
    const method = request.method ?? "";
    const url = new URL(request.url ?? "/", "http://s3");
    const body = await bodyOf(request);
    const authorization = request.headers.authorization ?? "";
    // Signed in its query, as a presigned URL is, or in its Authorization header.
    const inQuery = url.searchParams.has("X-Amz-Signature");
    const signed = inQuery ? null : AUTHORIZATION.exec(authorization);
    const payloadHash = inQuery ? UNSIGNED_PAYLOAD : String(request.headers["x-amz-content-sha256"] ?? "");
    let headers: Record<string, string> = {};
    if (inQuery) {
      const refused = queryRefusal(method, url, String(request.headers.host ?? ""), { region, accessKeyId, secretAccessKey }, Date.now() - fake.clockBehindMs);
      if (refused !== null) return error(response, 403, "AccessDenied", refused);
      headers = { host: String(request.headers.host ?? "") };
    } else {
      if (!signed) return error(response, 403, "AccessDenied", "the request is not signed");
      headers = Object.fromEntries((signed[1] ?? "").split(";").map((name) => [name, String(request.headers[name] ?? "")]));
      const expected = sigV4Authorization(
        { method, path: url.pathname, query: Object.fromEntries(url.searchParams), headers, payloadHash },
        { region, service: "s3" },
        { accessKeyId, secretAccessKey },
      );
      if (authorization !== expected) return error(response, 403, "SignatureDoesNotMatch", "the signature is not the request's");
    }
    const unsigned = Object.keys(request.headers).find((name) => name.startsWith("x-amz-") && !(name in headers));
    if (unsigned !== undefined) return error(response, 403, "AccessDenied", `the header ${unsigned} is not signed`);
    // What a presigned URL is given: the query its signature signs, the X-Amz parameters of it not the object's.
    for (const name of [...url.searchParams.keys()]) if (inQuery && name.startsWith("X-Amz-")) url.searchParams.delete(name);
    if (payloadHash !== UNSIGNED_PAYLOAD && payloadHash !== createHash("sha256").update(body).digest("hex")) {
      return error(response, 400, "XAmzContentSHA256Mismatch", "the payload is not the one signed");
    }
    if (Number(request.headers["content-length"] ?? 0) !== body.length) return error(response, 400, "IncompleteBody", "the body is not as long as said");
    const [, named, ...path] = url.pathname.split("/");
    if (named !== bucket) return error(response, 404, "NoSuchBucket", `there is no bucket ${named}`);
    const key = path.map(decodeURIComponent).join("/");
    const copySource = request.headers["x-amz-copy-source"];
    const [, sourceBucket, ...sourcePath] = typeof copySource === "string" ? copySource.split("/") : [];
    if (sourceBucket !== undefined && sourceBucket !== bucket) return error(response, 404, "NoSuchBucket", `there is no bucket ${sourceBucket}`);
    const source = sourceBucket === undefined ? null : sourcePath.map(decodeURIComponent).join("/");
    const uploadId = url.searchParams.get("uploadId");
    const partNumber = url.searchParams.get("partNumber");
    const range = request.headers.range ?? request.headers["x-amz-copy-source-range"];
    const multipartOf = url.searchParams.has("uploads") ? "?uploads" : uploadId === null ? "" : partNumber !== null ? ` part ${partNumber}` : method === "POST" ? " complete" : " abort";
    const asked = !key ? `${method} ?${url.searchParams}` : `${method} ${key}${multipartOf}${source === null ? "" : ` from ${source}`}${typeof range === "string" && method === "GET" ? ` ${range}` : ""}`;
    requests.push(asked);
    const refused = fake.refuse(method, key, asked);
    if (refused !== null) {
      if (fake.refusedAfterMs > 0) await new Promise((resolve) => setTimeout(resolve, fake.refusedAfterMs));
      return error(response, refused, "InternalError", "refused, as the test asks");
    }
    if (key && method === "GET") {
      getting += 1;
      mostGetting = Math.max(mostGetting, getting);
      response.on("close", () => void (getting -= 1));
      if (fake.getDelayMs > 0) await new Promise((resolve) => setTimeout(resolve, fake.getDelayMs));
      await fake.holdGet(key);
    }
    if (key && method === "HEAD") {
      heading += 1;
      mostHeading = Math.max(mostHeading, heading);
      response.on("close", () => void (heading -= 1));
      if (fake.headDelayMs > 0) await new Promise((resolve) => setTimeout(resolve, fake.headDelayMs));
    }
    if (key && method === "PUT") {
      await fake.holdPut(key);
      if (request.socket.destroyed) return;
    }
    if (key && url.searchParams.has("uploads") && method === "POST") {
      const id = `upload-${uploads.size + requests.length}`;
      uploads.set(id, { key, parts: new Map() });
      response.writeHead(200, { "content-type": "application/xml" }).end(
        `<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>${bucket}</Bucket><Key>${escapeXml(key)}</Key><UploadId>${id}</UploadId></InitiateMultipartUploadResult>`,
      );
      return;
    }
    if (key && uploadId !== null) {
      const upload = uploads.get(uploadId);
      if (!upload || upload.key !== key) return error(response, 404, "NoSuchUpload", "The specified multipart upload does not exist.");
      if (method === "PUT" && partNumber !== null) {
        let part = body;
        if (source !== null) {
          const object = objects.get(source);
          if (!object) return error(response, 404, "NoSuchKey", "The specified key does not exist.");
          const [, first = "0", last = String(object.length - 1)] = /^bytes=(\d+)-(\d+)$/u.exec(String(request.headers["x-amz-copy-source-range"] ?? "")) ?? [];
          part = object.subarray(Number(first), Number(last) + 1);
          upload.parts.set(Number(partNumber), Buffer.from(part));
          response.writeHead(200, { "content-type": "application/xml" }).end(`<?xml version="1.0" encoding="UTF-8"?><CopyPartResult><ETag>${escapeXml(etagOf(part))}</ETag></CopyPartResult>`);
          return;
        }
        upload.parts.set(Number(partNumber), part);
        response.writeHead(200, { etag: etagOf(part) }).end();
        return;
      }
      if (method === "POST") {
        const listed = [...body.toString("utf8").matchAll(/<Part><PartNumber>(\d+)<\/PartNumber><ETag>([^<]*)<\/ETag><\/Part>/gu)];
        const parts = listed.map(([, number = "", etag = ""]) => ({ number: Number(number), etag: etag.replaceAll("&#34;", '"') }));
        const whole = parts.every(({ number, etag }, index) => number === index + 1 && upload.parts.has(number) && etagOf(upload.parts.get(number) ?? Buffer.alloc(0)) === etag);
        if (!whole || parts.length !== upload.parts.size) return error(response, 400, "InvalidPart", "One or more of the specified parts could not be found.");
        const etag = `"${createHash("md5").update(Buffer.concat(parts.map(({ etag }) => Buffer.from(etag.slice(1, -1), "hex")))).digest("hex")}-${parts.length}"`;
        write(key, Buffer.concat(parts.map(({ number }) => upload.parts.get(number) ?? Buffer.alloc(0))), etag);
        uploads.delete(uploadId);
        response.writeHead(200, { "content-type": "application/xml" }).end(
          `<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Key>${escapeXml(key)}</Key><ETag>${escapeXml(etag)}</ETag></CompleteMultipartUploadResult>`,
        );
        return;
      }
      if (method === "DELETE") {
        uploads.delete(uploadId);
        response.writeHead(204).end();
        return;
      }
    }
    if (!key && method === "GET" && url.searchParams.has("uploads")) {
      const prefix = url.searchParams.get("prefix") ?? "";
      const begun = [...uploads.entries()].map(([id, { key: named }]) => ({ id, key: named })).filter(({ key: named }) => named.startsWith(prefix))
        .sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : a.id < b.id ? -1 : 1));
      const keyMarker = url.searchParams.get("key-marker");
      const idMarker = url.searchParams.get("upload-id-marker") ?? "";
      const after = keyMarker === null ? begun : begun.filter(({ key: named, id }) => named > keyMarker || (named === keyMarker && id > idMarker));
      const page = after.slice(0, pageSize);
      const last = page.at(-1);
      const truncated = after.length > pageSize && last !== undefined;
      response.writeHead(200, { "content-type": "application/xml" }).end([
        `<?xml version="1.0" encoding="UTF-8"?><ListMultipartUploadsResult><Bucket>${bucket}</Bucket><Prefix>${escapeXml(prefix)}</Prefix>`,
        ...page.map(({ key: named, id }) => `<Upload><Key>${escapeXml(named)}</Key><UploadId>${id}</UploadId></Upload>`),
        `<IsTruncated>${truncated}</IsTruncated>${truncated ? `<NextKeyMarker>${escapeXml(last.key)}</NextKeyMarker><NextUploadIdMarker>${last.id}</NextUploadIdMarker>` : ""}</ListMultipartUploadsResult>`,
      ].join(""));
      return;
    }
    if (!key && method === "GET" && url.searchParams.has("versions")) {
      const prefix = url.searchParams.get("prefix") ?? "";
      const listed = versions.filter(({ key: named }) => named.startsWith(prefix));
      const keyMarker = url.searchParams.get("key-marker");
      const marker = listed.findIndex(({ key: named, versionId }) => named === keyMarker && versionId === url.searchParams.get("version-id-marker"));
      const after = keyMarker === null ? listed : listed.slice(marker + 1);
      const page = after.slice(0, pageSize);
      const last = page.at(-1);
      const truncated = after.length > pageSize && last !== undefined;
      response.writeHead(200, { "content-type": "application/xml" }).end(fake.answers(asked, [
        `<?xml version="1.0" encoding="UTF-8"?><ListVersionsResult><Name>${bucket}</Name><Prefix>${escapeXml(prefix)}</Prefix>`,
        ...page.map(({ key: named, versionId, writtenAt: at, bytes, latest, deleteMarker }) => {
          const common = `<Key>${escapeXml(named)}</Key><VersionId>${escapeXml(versionId)}</VersionId><IsLatest>${latest}</IsLatest><LastModified>${new Date(at).toISOString()}</LastModified>`;
          return deleteMarker
            ? `<DeleteMarker>${common}<Owner><ID>0</ID></Owner></DeleteMarker>`
            : `<Version>${common}<ETag>"0"</ETag><Size>${bytes}</Size><Owner><ID>0</ID></Owner></Version>`;
        }),
        `<IsTruncated>${truncated}</IsTruncated>${truncated ? `<NextKeyMarker>${escapeXml(last.key)}</NextKeyMarker><NextVersionIdMarker>${escapeXml(last.versionId)}</NextVersionIdMarker>` : ""}</ListVersionsResult>`,
      ].join("")));
      return;
    }
    if (!key && method === "POST" && url.searchParams.has("delete")) {
      if (request.headers["content-md5"] !== createHash("md5").update(body).digest("base64")) return error(response, 400, "InvalidDigest", "The Content-MD5 you specified was invalid.");
      const named = [...body.toString("utf8").matchAll(/<Object><Key>([^<]*)<\/Key><VersionId>([^<]*)<\/VersionId><\/Object>/gu)];
      if (named.length > 1000) return error(response, 400, "MalformedXML", "more than 1000 objects");
      const text = (xml: string) => xml.replace(/&#(\d+);/gu, (_, code: string) => String.fromCharCode(Number(code)));
      const errors: string[] = [];
      for (const [, deleted = "", versionId = ""] of named) {
        const refusedWith = fake.refuseVersion(text(deleted), text(versionId));
        if (refusedWith !== null) {
          errors.push(`<Error><Key>${deleted}</Key><VersionId>${versionId}</VersionId><Code>${refusedWith}</Code><Message>refused, as the test asks</Message></Error>`);
          continue;
        }
        const index = versions.findIndex((version) => version.key === text(deleted) && version.versionId === text(versionId));
        if (index >= 0) versions.splice(index, 1);
      }
      response.writeHead(200, { "content-type": "application/xml" }).end(fake.answers(asked, `<?xml version="1.0" encoding="UTF-8"?><DeleteResult>${errors.join("")}</DeleteResult>`));
      return;
    }
    if (!key && method === "GET" && url.searchParams.get("list-type") === "2") {
      const prefix = url.searchParams.get("prefix") ?? "";
      const keys = [...objects.keys()].filter((name) => name.startsWith(prefix)).sort();
      const start = Number(url.searchParams.get("continuation-token") ?? 0);
      const page = keys.slice(start, start + pageSize);
      const truncated = start + pageSize < keys.length;
      response.writeHead(200, { "content-type": "application/xml" }).end([
        `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>${bucket}</Name><Prefix>${escapeXml(prefix)}</Prefix>`,
        ...page.map((name) =>
          `<Contents><Key>${escapeXml(name)}</Key><LastModified>${new Date(writtenAt.get(name) ?? 0).toISOString()}</LastModified><Size>${objects.get(name)?.length}</Size></Contents>`
        ),
        `<IsTruncated>${truncated}</IsTruncated>${truncated ? `<NextContinuationToken>${start + pageSize}</NextContinuationToken>` : ""}</ListBucketResult>`,
      ].join(""));
      return;
    }
    if (method === "PUT" && source !== null) {
      const object = objects.get(source);
      if (!object) return error(response, 404, "NoSuchKey", "The specified key does not exist.");
      write(key, Buffer.from(object), etagOf(object));
      response.writeHead(200, { "content-type": "application/xml" }).end(
        `<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>${escapeXml(etagOf(object))}</ETag></CopyObjectResult>`,
      );
      return;
    }
    // As of the ETag it was read with, or of none, where asked: refused where it is another, or none, or one, as SeaweedFS refuses it.
    const unmet = (): boolean => {
      if (!fake.honoursConditions) return false;
      const object = objects.get(key);
      const ifMatch = request.headers["if-match"];
      const ifNoneMatch = request.headers["if-none-match"];
      if (ifMatch !== undefined && (object === undefined || etagHeld(key, object).replaceAll('"', "") !== ifMatch.replaceAll('"', ""))) return true;
      return ifNoneMatch === "*" && object !== undefined;
    };
    if (method === "PUT") {
      const dropped = fake.dropsPut(key);
      if (dropped === "unwritten") return void request.socket.destroy();
      if (dropped === "later") {
        writtenLater.set(key, () => void (unmet() ? undefined : write(key, body, etagOf(body))));
        return void request.socket.destroy();
      }
      if (unmet()) return error(response, 412, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold");
      write(key, body, etagOf(body));
      if (dropped === "written") return void request.socket.destroy();
      response.writeHead(200, { etag: etagOf(body) }).end();
      return;
    }
    if (method === "GET") {
      const object = objects.get(key);
      if (!object) return error(response, 404, "NoSuchKey", "The specified key does not exist.");
      if (unmet()) return error(response, 412, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold");
      const asRange = /^bytes=(\d+)-(\d+)$/u.exec(String(request.headers.range ?? ""));
      if (asRange) {
        const [first, last] = [Number(asRange[1]), Math.min(Number(asRange[2]), object.length - 1)];
        if (first >= object.length) return error(response, 416, "InvalidRange", "The requested range is not satisfiable");
        const part = object.subarray(first, last + 1);
        response.writeHead(206, { "content-length": part.length, "content-range": `bytes ${first}-${last}/${object.length}` }).end(part);
        return;
      }
      response.writeHead(200, { "content-length": object.length, ...(fake.getsTagged ? { etag: etagHeld(key, object) } : {}) }).end(object);
      writtenLater.get(key)?.();
      writtenLater.delete(key);
      return;
    }
    if (key && method === "HEAD") {
      const object = objects.get(key);
      if (!object) return error(response, 404, "NoSuchKey", "The specified key does not exist.");
      response.writeHead(200, { "content-length": object.length, etag: etagHeld(key, object), "last-modified": new Date(0).toUTCString() }).end();
      return;
    }
    if (method === "DELETE") {
      if (unmet()) return error(response, 412, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold");
      objects.delete(key);
      etags.delete(key);
      writtenAt.delete(key);
      response.writeHead(204).end();
      return;
    }
    error(response, 405, "MethodNotAllowed", `${method} is not served`);
  };

  const server = createServer((request, response) => {
    handle(request, response).catch((cause: unknown) => error(response, 500, "InternalError", String(cause)));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  const fake: FakeS3 = {
    endpoint: `http://127.0.0.1:${port}`,
    objects,
    writtenAt,
    requests,
    uploads,
    versions,
    refuseVersion: () => null,
    answers: (_asked, body) => body,
    refuse: () => null,
    refusedAfterMs: 0,
    getDelayMs: 0,
    getsTagged: true,
    honoursConditions: true,
    dropsPut: () => null,
    holdGet: () => null,
    holdPut: () => null,
    mostGetting: () => mostGetting,
    headDelayMs: 0,
    clockBehindMs: 0,
    mostHeading: () => mostHeading,
    forgetMostHeading: () => void (mostHeading = heading),
    goAway: () =>
      new Promise((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      }),
    comeBack: () => new Promise((resolve) => server.listen(port, "127.0.0.1", resolve)),
    close: () => new Promise((resolve) => server.close(() => resolve())),
  };
  return fake;
}
