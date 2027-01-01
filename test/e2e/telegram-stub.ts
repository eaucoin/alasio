/**
 * A stand-in for Telegram's Bot API: alasio talks to it through TELEGRAM_API_ROOT as it
 * talks to Telegram, and a test drives it as the operator would, by sending messages and
 * pressing buttons, and reads what alasio sent.
 *
 *   POST|GET /bot<token>/<method>    the Bot API: every method succeeds and is recorded,
 *                                    unless the test made it fail; setWebhook registers
 *                                    where the stand-in delivers, with the secret token and
 *                                    the certificate it was given, deleteWebhook forgets
 *                                    it, and getWebhookInfo says it, as Telegram does; and
 *                                    getUpdates long-polls what the test queued, unrecorded,
 *                                    while no webhook is registered, as a release before
 *                                    the webhook's takes its updates, and is refused while
 *                                    one is
 *   GET  /file/bot<token>/<path>     a file the test gave, as getFile names it
 *   POST /control/message            { text, chatId?, userId? } queues a message
 *   POST /control/callback           { data, chatId?, userId?, messageId? } queues a press
 *   POST /control/file               { fileId, content }: a file, its content base64, which a
 *                                    photo then names and the file route serves
 *   GET  /control/calls?since=<n>    what alasio has called since the nth call
 *   GET  /control/updates?after=<id> the queued updates after update <id>, waiting a while
 *                                    for one: alasio's tests' alasio takes them so, as it
 *                                    takes its topic's (test/support/stub-updates.ts)
 *   POST /control/commit             { updateId }: those updates are handled
 *   GET  /control/committed          { updateId }: up to where they are
 *
 * Once a webhook is registered, it delivers every update queued, in order, as Telegram
 * does: each POSTed to the webhook's URL with its secret token, over HTTPS trusting the
 * uploaded certificate alone, sent again after a failure or an answer other than 200.
 *
 * What it holds, the updates queued and handled, the webhook registered and what alasio
 * called, it keeps in the file STATE names where it is given, read again as it starts, so
 * a restart of its container forgets nothing, as Telegram forgets nothing of a bot's as it
 * restarts its own.
 *
 * The end-to-end tests run it on its own in the cluster, `node telegram-stub.ts [port]
 * [tls-port]`, and so it is dependency-free, for any Node: with a TLS port, it serves the
 * Bot API there too, with the certificate tls.pem and key tls.key beside it, as
 * api.telegram.org for Grafana, which calls Telegram there alone (test/e2e/
 * telegram-tls.ts). alasio's own tests run one in their process through
 * createTelegramStub (test/support/telegram.ts).
 */
import { existsSync, readFileSync, renameSync, writeFileSync } from "node:fs";
import { createServer, type IncomingMessage, type Server } from "node:http";
import { createServer as createTlsServer, request as httpsRequest } from "node:https";
import type { CallbackQuery, Chat, Message, Opts, PhotoSize, Update, User, WebhookInfo } from "@grammyjs/types";

/** The parameters of a Bot API method; files go up as multipart, hence `never`. */
type BotParams<M extends keyof Opts<never>> = Opts<never>[M];

/**
 * A Bot API call's parameters, as far as the stand-in and the tests read them; the
 * others are recorded as they were sent, a multipart upload's fields as text, and its
 * files by their size alone.
 */
export interface BotApiPayload
  extends Partial<
    Pick<BotParams<"getUpdates">, "offset" | "timeout">
      & Pick<BotParams<"setWebhook">, "url" | "secret_token" | "ip_address" | "max_connections">
      & Pick<BotParams<"sendMessage">, "chat_id" | "text" | "reply_markup">
      & Pick<BotParams<"editMessageText">, "message_id">
      & Pick<BotParams<"sendRichMessage">, "rich_message">
      & Pick<BotParams<"getFile">, "file_id">
  > {
  readonly multipartBytes?: number;
  /** setWebhook's certificate, as the PEM uploaded. */
  readonly certificate?: string;
  /** setWebhook's allowed updates, as the JSON array sent. */
  readonly allowed_updates?: string;
}

/** A Bot API call alasio made, as /control/calls lists it, with Telegram's answer: its HTTP status and result. */
export interface RecordedCall {
  readonly method: string;
  readonly payload: BotApiPayload;
  readonly at: number;
  readonly status: number;
  readonly result?: unknown;
}

/** What /control/calls answers: the calls since the asked-for one, and how many there were in all. */
export interface CallsListing {
  readonly calls: readonly RecordedCall[];
  readonly total: number;
}

/**
 * What /control/message is posted: a message the operator sends. A photo is the id of a
 * file given to the stand-in; photos of one album share a media group. A document is one too,
 * under the name it was sent with.
 */
export interface ControlMessage {
  readonly text?: string;
  readonly chatId?: number;
  readonly userId?: number;
  readonly photo?: string;
  readonly document?: { readonly fileId: string; readonly name: string };
  readonly mediaGroupId?: string;
}

/** What /control/callback is posted: a button the operator presses. */
export interface ControlCallback {
  readonly data?: string | undefined;
  readonly chatId?: number;
  readonly userId?: number;
  readonly messageId?: number;
}

/** How Telegram refuses a call: its HTTP status and description, and the wait it asks for when it rate-limits. */
export interface StubFailure {
  readonly status: number;
  readonly description: string;
  readonly retryAfter?: number;
}

/** A message as the stand-in echoes it: Telegram's, without the chat's names, which it does not know. */
interface Echo extends Pick<Message.TextMessage, "message_id" | "date" | "text"> {
  readonly chat: Pick<Chat.PrivateChat, "id" | "type">;
}

/** A button press as the stand-in delivers it: on an echoed message, with what the test pressed. */
export interface Press extends Omit<CallbackQuery, "message" | "data"> {
  readonly message: Echo;
  readonly data: string | undefined;
}

/** A message the operator sends: text, or a photo or a document with an optional caption. */
export type OperatorMessage = Message.TextMessage | Message.PhotoMessage | Message.DocumentMessage;

/** An update the test queued: a message the operator sent, or a button they pressed. */
type QueuedUpdate = { readonly message: OperatorMessage } | { readonly callback_query: Press };

/** A Bot API stand-in: its server, which the caller listens with, and the operator's side of it. */
export interface TelegramStub {
  readonly server: Server;
  /** Queues a message the operator sends, and returns it as alasio will receive it. */
  message(sent: ControlMessage): OperatorMessage;
  /** Queues a press of a button, and returns it as alasio will receive it. */
  callback(pressed: ControlCallback): Press;
  /** What alasio has called since the nth call. */
  calls(since?: number): CallsListing;
  /** Gives the stand-in a file, which getFile then describes and the file route serves. */
  file(fileId: string, content: Buffer): void;
  /** Has the next call to `method` fail as `failure` says. */
  fail(method: string, failure: StubFailure): void;
}

const CHAT = 1001;
const USER = 1001;

/** A multipart/form-data body's fields, each as text, and the bytes of its files, together. */
export function multipartFields(body: Buffer, boundary: string): Record<string, string | number> {
  const fields: Record<string, string | number> = {};
  let files = 0;
  const delimiter = Buffer.from(`--${boundary}`);
  for (let at = body.indexOf(delimiter); at >= 0;) {
    const next = body.indexOf(delimiter, at + delimiter.length);
    if (next < 0) break;
    // A part: its headers, a blank line, and its content, up to the line break before the next delimiter.
    const part = body.subarray(at + delimiter.length + 2, next - 2);
    const split = part.indexOf("\r\n\r\n");
    const headers = part.subarray(0, split).toString("utf8");
    const content = part.subarray(split + 4);
    const name = /name="([^"]*)"/u.exec(headers)?.[1];
    if (/filename=/u.test(headers)) {
      files += content.length;
      // setWebhook's certificate, which the stand-in trusts as Telegram does.
      if (name === "certificate") fields[name] = content.toString("utf8");
    } else if (name !== undefined) fields[name] = content.toString("utf8");
    at = next;
  }
  return files > 0 ? { ...fields, multipartBytes: files } : fields;
}

// Bodies are as their senders speak them: the Bot API's parameters from alasio and
// Grafana, and the control endpoints' from the tests; each caller names the shape it reads.
async function readJson(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  // With no encoding set, a request reads as Buffers.
  for await (const chunk of request as AsyncIterable<Buffer>) chunks.push(chunk);
  const body = Buffer.concat(chunks);
  const type = request.headers["content-type"] ?? "";
  if (type.startsWith("application/json")) return JSON.parse(body.toString("utf8") || "{}");
  const boundary = /^multipart\/form-data;.*boundary="?([^";]+)"?/u.exec(type)?.[1];
  if (boundary) return multipartFields(body, boundary);
  return { multipartBytes: body.length };
}

/** What a stand-in holds, as it keeps it in its STATE file. */
interface Held {
  readonly updates: (QueuedUpdate & Pick<Update, "update_id">)[];
  readonly recorded: RecordedCall[];
  readonly files: [string, string][];
  readonly updateId: number;
  readonly messageId: number;
  readonly callbackId: number;
  readonly committed: number;
  readonly webhook: { readonly url: string; readonly secret: string; readonly ca: string } | null;
  readonly lastError: { readonly at: number; readonly message: string } | null;
}

/** A Bot API stand-in, keeping what it holds in `state` where given (see above). */
export function createTelegramStub({ state }: { readonly state?: string } = {}): TelegramStub {
  const held: Held | null = state && existsSync(state) ? JSON.parse(readFileSync(state, "utf8")) : null;
  const updates: (QueuedUpdate & Pick<Update, "update_id">)[] = held?.updates ?? [];
  const recorded: RecordedCall[] = held?.recorded ?? [];
  const waiters = new Set<() => void>();
  const files = new Map<string, Buffer>((held?.files ?? []).map(([id, content]) => [id, Buffer.from(content, "base64")]));
  const failures = new Map<string, StubFailure[]>();
  let updateId = held?.updateId ?? 0;
  let messageId = held?.messageId ?? 100;
  let callbackId = held?.callbackId ?? 0;
  /** Up to where the updates are handled, by alasio's group or the webhook's answers. */
  let committed = held?.committed ?? 0;
  /** Where updates are delivered, once a webhook is registered. */
  let webhook: Held["webhook"] = held?.webhook ?? null;
  let lastError: Held["lastError"] = held?.lastError ?? null;
  let delivering = false;
  /** Whether its server is closed, after which it delivers nothing and keeps nothing more. */
  let closed = false;

  /** Writes what it holds to `state`, whole, where it is given. */
  function save() {
    if (!state || closed) return;
    const kept: Held = { updates, recorded, files: [...files].map(([id, content]) => [id, content.toString("base64")]), updateId, messageId, callbackId, committed, webhook, lastError };
    writeFileSync(`${state}.part`, JSON.stringify(kept));
    renameSync(`${state}.part`, state);
  }

  /** Forgets the updates up to `id`, handled. */
  function commit(id: number) {
    committed = Math.max(committed, id);
    while (updates.length > 0 && updates[0]!.update_id <= committed) updates.shift(); // length > 0: there is a first
  }

  /** POSTs `update` to the webhook: its answer's status, or 0 where it was not reached. */
  function post(target: NonNullable<typeof webhook>, update: object): Promise<number> {
    return new Promise((resolve) => {
      const body = JSON.stringify(update);
      const sent = httpsRequest(target.url, {
        method: "POST",
        ca: target.ca,
        timeout: 15_000,
        headers: { "content-type": "application/json", "content-length": Buffer.byteLength(body), "x-telegram-bot-api-secret-token": target.secret },
      }, (answer) => {
        answer.resume();
        answer.on("end", () => resolve(answer.statusCode ?? 0));
      });
      sent.on("timeout", () => sent.destroy(new Error("timed out")));
      sent.on("error", (error) => {
        lastError = { at: Math.floor(Date.now() / 1000), message: error.message };
        resolve(0);
      });
      sent.end(body);
    });
  }

  /** Delivers what is queued to the webhook, in order, each until it is answered 200. */
  async function deliver() {
    if (delivering) return;
    delivering = true;
    try {
      for (let next = updates[0]; webhook && next && !closed; next = updates[0]) {
        const status = await post(webhook, next);
        if (status === 200) {
          commit(next.update_id);
          save();
          continue;
        }
        if (status !== 0) lastError = { at: Math.floor(Date.now() / 1000), message: `Wrong response from the webhook: ${status}` };
        save();
        await new Promise((resolve) => setTimeout(resolve, 1_000));
      }
    } finally {
      delivering = false;
    }
  }

  function queue(update: QueuedUpdate) {
    updates.push({ update_id: ++updateId, ...update });
    for (const wake of waiters) wake();
    void deliver();
  }

  function message({ text, chatId = CHAT, userId = USER, photo, document, mediaGroupId }: ControlMessage): OperatorMessage {
    const from: User = { id: userId, is_bot: false, first_name: "Operator", username: "operator" };
    const base = {
      message_id: ++messageId,
      from,
      chat: { id: chatId, type: "private", first_name: "Operator" },
      date: Math.floor(Date.now() / 1000),
      ...(mediaGroupId === undefined ? {} : { media_group_id: mediaGroupId }),
    } as const;
    if (photo !== undefined) {
      const size: PhotoSize = { file_id: photo, file_unique_id: `unique-${photo}`, width: 1, height: 1, file_size: files.get(photo)?.length ?? 0 };
      return { ...base, photo: [size], ...(text === undefined ? {} : { caption: text }) };
    }
    if (document !== undefined) {
      const { fileId, name } = document;
      return { ...base, document: { file_id: fileId, file_unique_id: `unique-${fileId}`, file_name: name, file_size: files.get(fileId)?.length ?? 0 }, ...(text === undefined ? {} : { caption: text }) };
    }
    const body = text ?? "";
    return {
      ...base,
      text: body,
      // split always returns at least one part.
      ...(body.startsWith("/") ? { entities: [{ type: "bot_command", offset: 0, length: body.split(" ")[0]!.length }] } : {}),
    };
  }

  /** A sent message's echo, as Telegram returns it. */
  function sent(payload: BotApiPayload): Echo {
    return {
      message_id: ++messageId,
      chat: { id: Number(payload.chat_id ?? CHAT), type: "private" },
      date: Math.floor(Date.now() / 1000),
      text: payload.text ?? "",
    };
  }

  async function botApi(method: string, payload: BotApiPayload) {
    switch (method) {
      case "getMe":
        return { id: 42, is_bot: true, first_name: "alasio", username: "alasio_test_bot" };
      case "getUpdates": {
        // Updates before the offset are confirmed, and forgotten.
        commit(Number(payload.offset ?? 0) - 1);
        if (updates.length === 0) {
          const timeout = Math.min(Number(payload.timeout ?? 0), 25) * 1000;
          await new Promise<void>((resolve) => {
            const wake = () => { waiters.delete(wake); clearTimeout(timer); resolve(); };
            const timer = setTimeout(wake, timeout);
            waiters.add(wake);
          });
        }
        return updates.slice();
      }
      case "setWebhook":
        webhook = { url: String(payload.url ?? ""), secret: String(payload.secret_token ?? ""), ca: String(payload.certificate ?? "") };
        lastError = null;
        void deliver();
        return true;
      case "deleteWebhook":
        webhook = null;
        return true;
      case "getWebhookInfo":
        return {
          url: webhook?.url ?? "",
          has_custom_certificate: Boolean(webhook?.ca),
          pending_update_count: updates.length,
          ...(lastError ? { last_error_date: lastError.at, last_error_message: lastError.message } : {}),
        } satisfies WebhookInfo;
      case "sendMessage":
      case "sendRichMessage":
      case "sendDocument":
      case "sendPhoto":
      case "sendVideo":
        return sent(payload);
      case "editMessageText":
        return { ...sent(payload), message_id: Number(payload.message_id) };
      case "getFile": {
        const fileId = String(payload.file_id);
        return { file_id: fileId, file_unique_id: `unique-${fileId}`, file_size: files.get(fileId)?.length ?? 0, file_path: files.has(fileId) ? `files/${fileId}` : "files/none" };
      }
      default:
        return true;
    }
  }

  const server = createServer(async (request, response) => {
    // A server's requests always carry their URL.
    const url = new URL(request.url!, "http://stub");
    const reply = (status: number, body: unknown) => response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
    try {
      const bot = /^\/bot[^/]+\/([A-Za-z]+)$/u.exec(url.pathname);
      // As Telegram's does, the Bot API answers a GET with its query as well as a POST with its body.
      if (bot?.[1] !== undefined && (request.method === "POST" || request.method === "GET")) {
        const method = bot[1];
        const payload = (request.method === "GET" ? Object.fromEntries(url.searchParams) : await readJson(request)) as BotApiPayload; // alasio calls the Bot API
        // As Telegram, which delivers to a webhook alone while one is registered.
        if (method === "getUpdates" && webhook) {
          return reply(409, { ok: false, error_code: 409, description: "Conflict: can't use getUpdates method while webhook is active; use deleteWebhook to delete the webhook first" });
        }
        const failure = failures.get(method)?.shift();
        if (failure) {
          recorded.push({ method, payload, at: Date.now(), status: failure.status });
          return reply(failure.status, {
            ok: false,
            error_code: failure.status,
            description: failure.description,
            ...(failure.retryAfter === undefined ? {} : { parameters: { retry_after: failure.retryAfter } }),
          });
        }
        const result = await botApi(method, payload);
        if (method !== "getUpdates") recorded.push({ method, payload, at: Date.now(), status: 200, result });
        return reply(200, { ok: true, result });
      }
      const download = /^\/file\/bot[^/]+\/files\/(.+)$/u.exec(url.pathname);
      const content = download?.[1] === undefined ? undefined : files.get(decodeURIComponent(download[1]));
      if (content && request.method === "GET") {
        return response.writeHead(200, { "content-type": "application/octet-stream" }).end(content);
      }
      if (url.pathname === "/control/message" && request.method === "POST") {
        const sentMessage = message((await readJson(request)) as ControlMessage); // the test posts one
        queue({ message: sentMessage });
        return reply(200, { ok: true, message: sentMessage });
      }
      if (url.pathname === "/control/file" && request.method === "POST") {
        const { fileId, content } = (await readJson(request)) as { fileId?: string; content?: string }; // the test posts one
        if (!fileId || content === undefined) return reply(400, { ok: false });
        files.set(fileId, Buffer.from(content, "base64"));
        return reply(200, { ok: true });
      }
      if (url.pathname === "/control/callback" && request.method === "POST") {
        const press = callback((await readJson(request)) as ControlCallback); // the test posts one
        return reply(200, { ok: true, callback_query: press });
      }
      if (url.pathname === "/control/updates" && request.method === "GET") {
        const after = Number(url.searchParams.get("after") ?? 0);
        const waiting = () => updates.filter(({ update_id }) => update_id > after);
        if (waiting().length === 0) {
          await new Promise<void>((resolve) => {
            const wake = () => { waiters.delete(wake); clearTimeout(timer); resolve(); };
            const timer = setTimeout(wake, 25_000);
            waiters.add(wake);
          });
        }
        return reply(200, waiting());
      }
      if (url.pathname === "/control/commit" && request.method === "POST") {
        commit(Number(((await readJson(request)) as { updateId?: number }).updateId ?? 0)); // the test's alasio posts it
        return reply(200, { ok: true });
      }
      if (url.pathname === "/control/committed" && request.method === "GET") {
        return reply(200, { updateId: committed });
      }
      if (url.pathname === "/control/calls" && request.method === "GET") {
        return reply(200, calls(Number(url.searchParams.get("since") ?? 0)) satisfies CallsListing);
      }
      return reply(404, { ok: false, description: "Not Found" });
    } catch (error) {
      return reply(500, { ok: false, description: error instanceof Error ? error.message : undefined });
    } finally {
      save();
    }
  });

  // A closed stand-in answers its waits at once, rather than holding its process open.
  server.on("close", () => {
    closed = true;
    for (const wake of waiters) wake();
  });

  function callback({ data, chatId = CHAT, userId = USER, messageId: pressed = messageId }: ControlCallback): Press {
    const press: Press = {
      id: String(++callbackId),
      from: { id: userId, is_bot: false, first_name: "Operator" },
      message: { message_id: Number(pressed), chat: { id: chatId, type: "private" }, date: 0, text: "" },
      chat_instance: "1",
      data,
    };
    queue({ callback_query: press });
    return press;
  }

  function calls(since = 0): CallsListing {
    return { calls: recorded.slice(since), total: recorded.length };
  }

  // What it held queued, delivered on to the webhook it held, as Telegram goes on once it is back.
  void deliver();

  return {
    server,
    message(sentMessage) {
      const queued = message(sentMessage);
      queue({ message: queued });
      return queued;
    },
    callback,
    calls,
    file(fileId, content) {
      files.set(fileId, content);
      save();
    },
    fail(method, failure) {
      failures.set(method, [...(failures.get(method) ?? []), failure]);
    },
  };
}

if (import.meta.main) {
  const port = Number(process.argv[2] ?? process.env["PORT"] ?? 8081);
  const tlsPort = process.argv[3];
  const { server } = createTelegramStub({ ...(process.env["STATE"] ? { state: process.env["STATE"] } : {}) });
  server.listen(port, "0.0.0.0", () => console.log(`telegram stub on ${port}`));
  if (tlsPort) {
    const here = new URL(".", import.meta.url);
    const tls = createTlsServer({ cert: readFileSync(new URL("tls.pem", here)), key: readFileSync(new URL("tls.key", here)) }, (request, response) => server.emit("request", request, response));
    tls.listen(Number(tlsPort), "0.0.0.0", () => console.log(`telegram stub on ${tlsPort}, over TLS`));
  }
  process.on("SIGTERM", () => server.close(() => process.exit(0)));
}
