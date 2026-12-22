/**
 * What a pod's MCP server is asked as an agent's process starts, answered by the front (./server.ts)
 * while the pod is not serving yet, as while its session is restored.
 *
 * An agent's process asks each of its MCP servers to initialize as it starts, then for its tools,
 * and asks its model nothing until it has both: Claude Code, a third of a second after it starts.
 * A process that starts with its turn, as one does where the last was let go of, would so wait out
 * its session's restore before its model began to think, though it needs the session only as its
 * model first calls a tool. What a server answers to these is the same each time it is asked, for
 * as long as it runs, a restore among it; so the front asks a key's server once, beside the first
 * client that initializes with it, and keeps what it said (`learn`). While the key is bound to no
 * pod that serves, a client that initializes is then answered so at once (`answered`), in an MCP
 * session of an id the front makes, as are its telling that it has initialized and its asking for
 * the tools; and the front opens that session with the server, under that id, once it serves,
 * by the client's own initialize, which binds the key as any request does. Whatever else the
 * client asks in it, a tool's call first among it, waits for that, and is then passed on as it
 * is: from then on the session is the server's own, and nothing of it the front's.
 *
 * It holds what it learns in memory, of each replica, and a client's requests may each come to
 * another one: what this one knows nothing of, a server it has not asked or a session it does not
 * open, it asks its `peers` for first, each in turn, by the client's own bearer. One that knows
 * answers for it, or holds the request until the session is the server's; where none does, it is
 * passed on, and a session no peer opens is asked of them no more. A key whose server no replica
 * has asked, as after they started again, is waited for once. A server that takes no id its client names, as
 * another than bayma may not, is never answered for, as what it learns it asks in such a session. One
 * that comes back saying otherwise than it did is forgotten, and asked again. A session it could
 * not open, its key not bound within BIND_WAIT_MS, is unknown to the server, which says so to what
 * is asked in it next (404), at which an MCP client initializes again.
 */
import { randomUUID } from "node:crypto";
import type { IncomingHttpHeaders } from "node:http";

import { BIND_WAIT_MS } from "../sandbox/gateway-client.ts";
import { passToGateway } from "../sandbox/gateway-passing.ts";
import { OWN, OWN_HEADER } from "./names.ts";

/** Where a pod's MCP server is, and the header that names a client's session with it. */
export const MCP_PATH = "/mcp";
export const MCP_SESSION_HEADER = "mcp-session-id";

/** The most keys it keeps what it learnt of, and the most sessions it is opening or knows no replica to be: past each, the oldest is let go of. */
const KEPT = 4096;

/** How long a peer is waited for to answer for a server, at most, which it does at once where it knows it. */
const PEER_WAIT_MS = 2_000;

/** A request of a key's MCP server, as the front has read it. */
export interface McpRequest {
  /** The key, by its pool's namespace, as the front keeps what it knows of it. */
  readonly slot: string;
  readonly method: string;
  readonly headers: IncomingHttpHeaders;
  readonly body: Uint8Array;
  /** Whether a peer asks it, for what this replica knows of it alone. */
  readonly peers: boolean;
}

/** How the front answers one itself. */
export interface EarlyAnswer {
  readonly status: number;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
}

/** What a server says of itself, at one version of MCP: its answer to an initialize, and its tools, each a result's JSON. */
interface Said {
  readonly initialized: string;
  readonly tools: string;
}

/** A session answered for and not yet the server's: whose, what its client was told, and what opens it, under way. */
interface Opening {
  readonly slot: string;
  readonly said: Said;
  opened: Promise<void>;
}

/** A JSON-RPC message, of what is read of one. */
interface Message {
  readonly id?: string | number;
  readonly method?: string;
  readonly params?: { readonly protocolVersion?: unknown; readonly cursor?: unknown };
  readonly result?: unknown;
}

function messageOf(body: Uint8Array | string): Message | null {
  try {
    const message: unknown = JSON.parse(typeof body === "string" ? body : Buffer.from(body).toString("utf8"));
    return typeof message === "object" && message !== null && !Array.isArray(message) ? message : null;
  } catch {
    return null;
  }
}

/** The JSON of the result `text` answers a request with, as JSON or as the one event of a stream; null where it is none. */
function resultOf(text: string): string | null {
  const data = text.split("\n").filter((line) => line.startsWith("data:")).map((line) => line.slice("data:".length).trim());
  const result = messageOf(data.length > 0 ? data.at(-1) ?? "" : text)?.result;
  return result === undefined ? null : JSON.stringify(result);
}

/** `map`'s entry of `key` set, as its newest, its oldest let go of past KEPT. */
function keep<V>(map: Map<string, V>, key: string, value: V): void {
  map.delete(key);
  map.set(key, value);
  for (const [oldest] of map) {
    if (map.size <= KEPT) break;
    map.delete(oldest);
  }
}

export interface Early {
  /** Whether a request is one it may answer, or hold: a new client's, or one in a session it is opening, or that a peer may be. */
  readonly concerns: (method: string, headers: IncomingHttpHeaders) => boolean;
  /**
   * How it answers `request`, whose key is bound to a pod that serves where `serves`; null where the request is to be passed
   * on, which one in a session it or a peer is opening waits for first.
   */
  readonly answered: (request: McpRequest, serves: boolean) => Promise<EarlyAnswer | null>;
  /** Told of a request the key's server answered with success, through the front: what it says of itself asked, where that was a client's initialize and it is not known. */
  readonly learn: (request: McpRequest) => void;
}

/** Answers for the servers of the front at `origin`, as the module says, asking them through it, and the fronts at `peers`, each a host and port, for what they know; `warn` told of a session it could not open. */
export function makeEarly({ origin, peers, warn, bindWaitMs = BIND_WAIT_MS }: { readonly origin: () => string; readonly peers: () => Promise<readonly string[]>; readonly warn: (message: string) => void; readonly bindWaitMs?: number }): Early {
  /** What each key's server says of itself, by the key and the version of MCP its client asked for; and how it answers what asks whether it speaks MCP without sessions. */
  const said = new Map<string, Said>();
  const discovered = new Map<string, EarlyAnswer>();
  const learning = new Set<string>();
  const opening = new Map<string, Opening>();
  /** The sessions no replica is opening: their server's own. */
  const settled = new Map<string, true>();
  /** One text of each there is, as the servers of one release all say the same. */
  const texts = new Map<string, string>();
  const one = (text: string): string => {
    const kept = texts.get(text);
    if (kept !== undefined) return kept;
    keep(texts, text, text);
    return text;
  };

  /** Asks the server of `headers`' bearer `body` through the front, in the MCP session `session`, where one is named: passed again while its key cannot be bound yet, for `withinMs`. */
  const ask = (headers: IncomingHttpHeaders, session: string | null, body: Uint8Array | object | null, withinMs = bindWaitMs): Promise<{ readonly status: number; readonly type: string; readonly text: string }> =>
    new Promise((resolve, reject) => {
      const version = headers["mcp-protocol-version"];
      passToGateway({
        method: body === null ? "DELETE" : "POST",
        body: body === null ? Buffer.alloc(0) : body instanceof Uint8Array ? Buffer.from(body) : Buffer.from(JSON.stringify(body)),
        retryWithinMs: withinMs,
        target: () =>
          Promise.resolve({
            url: new URL(MCP_PATH, origin()),
            headers: {
              authorization: headers.authorization ?? "",
              accept: "application/json, text/event-stream",
              "content-type": "application/json",
              [OWN_HEADER]: OWN.asked,
              ...(session === null ? {} : { [MCP_SESSION_HEADER]: session }),
              ...(version === undefined ? {} : { "mcp-protocol-version": version }),
            },
          }),
        answered: (answer) => {
          const chunks: Buffer[] = [];
          answer.on("data", (chunk: Buffer) => chunks.push(chunk));
          answer.on("error", reject);
          answer.on("aborted", () => reject(new Error("its answer was cut")));
          answer.on("end", () => resolve({ status: answer.statusCode ?? 502, type: String(answer.headers["content-type"] ?? ""), text: Buffer.concat(chunks).toString("utf8") }));
        },
        failed: reject,
      });
    });

  /** How a peer answers for `request`, waited for `withinMs` at most; null where none does, one not reached among them. */
  const peersAnswer = async ({ method, headers, body }: McpRequest, withinMs: number): Promise<EarlyAnswer | null> => {
    const passed = ["authorization", "accept", "content-type", "mcp-protocol-version", MCP_SESSION_HEADER].flatMap((name) => (headers[name] === undefined ? [] : [[name, String(headers[name])] as const]));
    for (const peer of await peers().catch(() => [])) {
      try {
        const answer = await fetch(`http://${peer}${MCP_PATH}`, {
          method,
          headers: { ...Object.fromEntries(passed), [OWN_HEADER]: OWN.peer },
          ...(method === "POST" ? { body: Buffer.from(body) } : {}),
          signal: AbortSignal.timeout(withinMs),
        });
        const text = await answer.text();
        if (answer.headers.get(OWN_HEADER) !== OWN.peer) continue;
        const kept = ["content-type", "cache-control", MCP_SESSION_HEADER].flatMap((name) => (answer.headers.has(name) ? [[name, answer.headers.get(name) ?? ""] as const] : []));
        return { status: answer.status, headers: Object.fromEntries(kept), body: text };
      } catch {
        // Not reached, or not in time: it answers for nothing.
      }
    }
    return null;
  };

  const versioned = (slot: string, message: Message): string => `${slot} ${String(message.params?.protocolVersion)}`;
  /** `result` as the answer to the request `id`, in `session`, as a server's stream of one event. */
  const event = (result: string, id: string | number, session: string): EarlyAnswer => ({
    status: 200,
    headers: { "content-type": "text/event-stream", "cache-control": "no-cache, no-transform", [MCP_SESSION_HEADER]: session },
    body: `event: message\ndata: {"result":${result},"jsonrpc":"2.0","id":${JSON.stringify(id)}}\n\n`,
  });

  /** Opens `session` with the server, by its client's initialize, as the module says. */
  const open = async (request: McpRequest, session: string, known: string, told: Said): Promise<void> => {
    const answer = await ask(request.headers, session, request.body);
    const now = answer.status === 200 ? resultOf(answer.text) : null;
    if (now === null) throw new Error(`its server answered ${answer.status}`);
    if (now !== told.initialized) said.delete(known);
  };

  return {
    concerns: (method, headers) => {
      const session = headers[MCP_SESSION_HEADER];
      return session === undefined ? method === "POST" : !settled.has(String(session));
    },

    answered: async (request, serves) => {
      const session = request.headers[MCP_SESSION_HEADER];
      const message = request.method === "POST" ? messageOf(request.body) : null;
      if (session !== undefined) {
        const id = String(session);
        const under = opening.get(id);
        if (under?.slot !== request.slot) {
          const given = request.peers || settled.has(id) ? null : await peersAnswer(request, bindWaitMs);
          // Another key's is that key's still.
          if (given === null && under === undefined && !request.peers) keep(settled, id, true);
          return given;
        }
        if (message?.method === "notifications/initialized") {
          // Told the server once the session is its own; and then nothing of it is the front's.
          under.opened = under.opened.then(async () => {
            const { status } = await ask(request.headers, id, request.body);
            if (status !== 202) throw new Error(`its server answered its client's having initialized ${status}`);
          });
          const over = () => {
            opening.delete(id);
            keep(settled, id, true);
          };
          under.opened.then(over, over);
          return { status: 202, headers: {}, body: "" };
        }
        if (message?.method === "tools/list" && message.id !== undefined && message.params?.cursor === undefined) return event(under.said.tools, message.id, id);
        await under.opened.catch(() => undefined);
        return null;
      }
      if (serves || message === null) return null;
      const askPeers = () => (request.peers ? null : peersAnswer(request, PEER_WAIT_MS));
      if (message.method === "server/discover") return discovered.get(request.slot) ?? askPeers();
      if (message.method !== "initialize" || message.id === undefined) return null;
      const known = versioned(request.slot, message);
      const told = said.get(known);
      if (told === undefined) return askPeers();
      const id = randomUUID();
      const opened = open(request, id, known, told);
      opened.catch((error: unknown) => {
        opening.delete(id);
        warn(`an MCP session of ${request.slot}, answered for before its server ran, could not be opened with it: ${error instanceof Error ? error.message : String(error)}`);
      });
      keep(opening, id, { slot: request.slot, said: told, opened });
      return event(told.initialized, message.id, id);
    },

    learn: (request) => {
      if (request.headers[MCP_SESSION_HEADER] !== undefined) return;
      const message = messageOf(request.body);
      if (message?.method !== "initialize") return;
      const known = versioned(request.slot, message);
      if (said.has(known) || learning.has(known)) return;
      learning.add(known);
      const session = randomUUID();
      void (async () => {
        const initialized = await ask(request.headers, session, request.body);
        const answer = initialized.status === 200 ? resultOf(initialized.text) : null;
        if (answer === null) return;
        try {
          await ask(request.headers, session, { jsonrpc: "2.0", method: "notifications/initialized" });
          const listed = resultOf((await ask(request.headers, session, { jsonrpc: "2.0", id: 1, method: "tools/list" })).text);
          // More tools than one answer holds: its client is to ask the server itself.
          if (listed === null || (JSON.parse(listed) as { readonly nextCursor?: unknown }).nextCursor !== undefined) return;
          const discover = await ask(request.headers, null, { jsonrpc: "2.0", id: 1, method: "server/discover", params: {} });
          // Refused alone, as by a server that speaks MCP with sessions: another's answer is its own to give.
          if (discover.status >= 400 && discover.status < 500) keep(discovered, request.slot, { status: discover.status, headers: { "content-type": discover.type }, body: one(discover.text) });
          keep(said, known, { initialized: one(answer), tools: one(listed) });
        } finally {
          await ask(request.headers, session, null).catch(() => undefined);
        }
      })().catch(() => undefined).finally(() => learning.delete(known));
    },
  };
}
