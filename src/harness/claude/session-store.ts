/**
 * Claude Code's transcripts in alasio's Neon database, through the Agent SDK's
 * SessionStore contract (@anthropic-ai/claude-agent-sdk, `SessionStore`).
 *
 * Every transcript entry Claude Code writes locally is mirrored here by the
 * SDK. This is the durable copy: a local transcript that is missing, on a new
 * machine or after Claude Code's own cleanup, is written back from it (see
 * transcripts.ts). Queries resume in the real Claude home through
 * `mirrorOnly(store)`; the SDK's session helpers read this store directly.
 *
 * Entries are opaque JSON lines, one row each, ordered by insertion, kept as
 * `json`: their exact text, which `jsonb` would not keep (it rejects the
 * \u0000 a tool's binary output can carry, and reorders keys). An entry
 * the SDK re-delivers after a retried append carries the same uuid and is
 * kept once; entries without a uuid are kept as appended.
 *
 * Postgres's JSON operators fail on any entry holding a NUL or half a
 * surrogate pair, so each row also has `doc`, a `jsonb` copy of its entry
 * for SQL to query, with those characters as U+FFFD. It is written with the
 * entry and never read here. Where Postgres will not take even that as
 * `jsonb`, `doc` is null and the entry is stored all the same.
 */
import {
  foldSessionSummary,
  type SessionKey,
  type SessionStore,
  type SessionStoreEntry,
  type SessionSummaryEntry,
} from "@anthropic-ai/claude-agent-sdk";
import { createHash } from "node:crypto";
import type { Pool } from "pg";

export const DEFAULT_SCHEMA = "claude_sessions";

const ddl = (SCHEMA: string): string => `
create schema if not exists ${SCHEMA};
create table if not exists ${SCHEMA}.entries (
  seq bigint generated always as identity primary key,
  project_key text not null,
  session_id text not null,
  -- '' is the main transcript; otherwise e.g. subagents/agent-<id>
  subpath text not null default '',
  uuid text,
  entry json not null,
  -- milliseconds since the epoch, alasio's clock, as the SDK's mtimes are
  mtime bigint not null,
  doc jsonb
);
create unique index if not exists entries_uuid
  on ${SCHEMA}.entries (project_key, session_id, subpath, uuid) where uuid is not null;
create index if not exists entries_key on ${SCHEMA}.entries (project_key, session_id, subpath, seq);
create index if not exists entries_session on ${SCHEMA}.entries (session_id);
-- What uuidlessDigestsOf reads, alone: else it reads every entry of the session, its subagents' too.
create index if not exists entries_uuidless
  on ${SCHEMA}.entries (project_key, session_id, subpath, seq) where uuid is null;
create table if not exists ${SCHEMA}.summaries (
  project_key text not null,
  session_id text not null,
  mtime bigint not null,
  data json not null,
  primary key (project_key, session_id)
);
-- How far each local transcript is known to be stored: its first bytes, the last of which
-- have the digest in tail, in its entries up to seq.
create table if not exists ${SCHEMA}.reconciled (
  project_key text not null,
  session_id text not null,
  subpath text not null default '',
  bytes bigint not null,
  tail text not null,
  seq bigint not null,
  primary key (project_key, session_id, subpath)
);

-- JSON text as jsonb, or null where Postgres will not take it, such as past
-- jsonb's size limit: a doc that cannot be made never fails its entry.
create or replace function ${SCHEMA}.as_doc(doc text) returns jsonb
language plpgsql immutable parallel safe as $$
begin
  return doc::jsonb;
exception when others then
  return null;
end $$;
`;

/** Rows one insert takes, so that a large append, an import's, is a few statements of bounded size. */
const ROWS_PER_INSERT = 5000;

const subpathOf = (key: SessionKey): string => key.subpath ?? "";

/** A session the store keeps, as `listSessions()` gives it: its id and when it last changed. */
export interface StoredSession {
  readonly sessionId: string;
  /** Milliseconds since the epoch. */
  readonly mtime: number;
}

/** A session's transcripts, main and subagents alike, as `listSubkeys()` takes it. */
export type SessionTranscripts = Omit<SessionKey, "subpath">;

/** How far a local transcript is known to be stored: its first `bytes` bytes, whose last have the digest `tail`, in its entries up to `seq`. */
export interface Reconciled {
  readonly bytes: number;
  readonly tail: string;
  readonly seq: number;
}

export interface NeonSessionStoreOptions {
  readonly schema?: string;
  /** Told of each write once it is committed: the lake's wake (src/neon/lake-wake.ts). */
  readonly written?: () => void;
}

/**
 * Text as Postgres can hold it, in `text` or in `jsonb`: NUL and any
 * surrogate without its other half as U+FFFD.
 */
export function storable(text: string): string {
  return text.replaceAll("\0", "\ufffd").toWellFormed();
}

/**
 * An entry as its doc: the same JSON, with every string storable (keys and
 * values alike), which is all that keeps jsonb from taking it. Text that only
 * writes about those escapes is left as it is.
 */
export function docOf(value: unknown): unknown {
  if (typeof value === "string") return storable(value);
  if (Array.isArray(value)) return value.map(docOf);
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([name, item]: [string, unknown]) => [storable(name), docOf(item)]));
  }
  return value;
}

export class NeonSessionStore implements SessionStore {
  #pool: Pool;
  #schema: string;
  #written: () => void;

  /** `schema` is where the tables live: alasio's, or a test's own. */
  constructor(pool: Pool, { schema = DEFAULT_SCHEMA, written = () => {} }: NeonSessionStoreOptions = {}) {
    if (!/^[a-z_][a-z0-9_]*$/u.test(schema)) {
      throw new Error(`invalid schema name: ${schema}`);
    }
    this.#pool = pool;
    this.#schema = schema;
    this.#written = written;
  }

  /** Creates the tables if they are missing. Idempotent. */
  async ensureSchema(): Promise<void> {
    await this.#pool.query(ddl(this.#schema));
  }

  async append(key: SessionKey, entries: readonly SessionStoreEntry[]): Promise<void> {
    if (entries.length === 0) return;
    const mtime = Date.now();
    const client = await this.#pool.connect();
    try {
      await client.query("begin");
      const inserted: SessionStoreEntry[] = [];
      for (let start = 0; start < entries.length; start += ROWS_PER_INSERT) {
        const batch = entries.slice(start, start + ROWS_PER_INSERT);
        const { rows } = await client.query<{ entry: SessionStoreEntry }>(
          `insert into ${this.#schema}.entries (project_key, session_id, subpath, uuid, entry, mtime, doc)
           select $1, $2, $3, u, e, $4, ${this.#schema}.as_doc(d)
           from unnest($5::text[], $6::json[], $7::text[]) with ordinality as t(u, e, d, n)
           order by n
           on conflict (project_key, session_id, subpath, uuid) where uuid is not null do nothing
           returning entry`,
          [
            key.projectKey,
            key.sessionId,
            subpathOf(key),
            mtime,
            batch.map((entry) => (typeof entry.uuid === "string" ? entry.uuid : null)),
            batch.map((entry) => JSON.stringify(entry)),
            batch.map((entry) => JSON.stringify(docOf(entry))),
          ],
        );
        inserted.push(...rows.map((row) => row.entry));
      }
      // The session's listing summary folds what is new, never what a retry
      // re-delivered. Subagent transcripts do not contribute to it.
      if (key.subpath === undefined && inserted.length > 0) {
        await client.query(
          `insert into ${this.#schema}.summaries (project_key, session_id, mtime, data)
           values ($1, $2, 0, '{}') on conflict do nothing`,
          [key.projectKey, key.sessionId],
        );
        const { rows } = await client.query<{ mtime: string; data: SessionSummaryEntry["data"] }>(
          `select mtime, data from ${this.#schema}.summaries
           where project_key = $1 and session_id = $2 for update`,
          [key.projectKey, key.sessionId],
        );
        // The insert above made the row if it was missing.
        const summary = rows[0]!;
        const previous =
          summary.mtime === "0"
            ? undefined
            : { sessionId: key.sessionId, mtime: Number(summary.mtime), data: summary.data };
        const next = foldSessionSummary(previous, key, inserted, { mtime });
        await client.query(
          `update ${this.#schema}.summaries set mtime = $3, data = $4
           where project_key = $1 and session_id = $2`,
          [key.projectKey, key.sessionId, next.mtime, next.data],
        );
      }
      await client.query("commit");
      if (inserted.length > 0) this.#written();
    } catch (error) {
      await client.query("rollback").catch(() => {});
      throw error;
    } finally {
      client.release();
    }
  }

  async load(key: SessionKey): Promise<SessionStoreEntry[] | null> {
    const { rows } = await this.#pool.query<{ entry: SessionStoreEntry }>(
      `select entry from ${this.#schema}.entries
       where project_key = $1 and session_id = $2 and subpath = $3 order by seq`,
      [key.projectKey, key.sessionId, subpathOf(key)],
    );
    return rows.length > 0 ? rows.map((row) => row.entry) : null;
  }

  async listSessions(projectKey: string): Promise<StoredSession[]> {
    const { rows } = await this.#pool.query<{ session_id: string; mtime: string }>(
      `select session_id, max(mtime) as mtime from ${this.#schema}.entries
       where project_key = $1 and subpath = ''
       group by session_id order by 2 desc`,
      [projectKey],
    );
    return rows.map((row) => ({ sessionId: row.session_id, mtime: Number(row.mtime) }));
  }

  async listSessionSummaries(projectKey: string): Promise<SessionSummaryEntry[]> {
    const { rows } = await this.#pool.query<{ session_id: string; mtime: string; data: SessionSummaryEntry["data"] }>(
      `select session_id, mtime, data from ${this.#schema}.summaries
       where project_key = $1 and mtime > 0 order by mtime desc`,
      [projectKey],
    );
    return rows.map((row) => ({ sessionId: row.session_id, mtime: Number(row.mtime), data: row.data }));
  }

  async delete(key: SessionKey): Promise<void> {
    if (key.subpath === undefined) {
      await this.#pool.query(
        `with gone as (delete from ${this.#schema}.entries where project_key = $1 and session_id = $2),
         unknown as (delete from ${this.#schema}.reconciled where project_key = $1 and session_id = $2)
         delete from ${this.#schema}.summaries where project_key = $1 and session_id = $2`,
        [key.projectKey, key.sessionId],
      );
      this.#written();
      return;
    }
    await this.#pool.query(
      `with unknown as (delete from ${this.#schema}.reconciled where project_key = $1 and session_id = $2 and subpath = $3)
       delete from ${this.#schema}.entries where project_key = $1 and session_id = $2 and subpath = $3`,
      [key.projectKey, key.sessionId, key.subpath],
    );
    this.#written();
  }

  async listSubkeys(key: SessionTranscripts): Promise<string[]> {
    const { rows } = await this.#pool.query<{ subpath: string }>(
      `select distinct subpath from ${this.#schema}.entries
       where project_key = $1 and session_id = $2 and subpath <> '' order by subpath`,
      [key.projectKey, key.sessionId],
    );
    return rows.map((row) => row.subpath);
  }

  /** The project a session's transcript is kept under, if it is here. */
  async projectKeyOf(sessionId: string): Promise<string | null> {
    const { rows } = await this.#pool.query<{ project_key: string }>(
      `select project_key from ${this.#schema}.entries where session_id = $1 and subpath = '' limit 1`,
      [sessionId],
    );
    return rows[0]?.project_key ?? null;
  }

  /** How far each of a session's local transcripts is known to be stored, by subpath, the main one's empty. */
  async reconciledOf(key: SessionTranscripts): Promise<Map<string, Reconciled>> {
    const { rows } = await this.#pool.query<{ subpath: string; bytes: string; tail: string; seq: string }>(
      `select subpath, bytes, tail, seq from ${this.#schema}.reconciled where project_key = $1 and session_id = $2`,
      [key.projectKey, key.sessionId],
    );
    return new Map(rows.map(({ subpath, bytes, tail, seq }) => [subpath, { bytes: Number(bytes), tail, seq: Number(seq) }]));
  }

  /** Records how far a local transcript is known to be stored. */
  async recordReconciled(key: SessionKey, { bytes, tail, seq }: Reconciled): Promise<void> {
    await this.#pool.query(
      `insert into ${this.#schema}.reconciled (project_key, session_id, subpath, bytes, tail, seq) values ($1, $2, $3, $4, $5, $6)
       on conflict (project_key, session_id, subpath) do update set bytes = excluded.bytes, tail = excluded.tail, seq = excluded.seq`,
      [key.projectKey, key.sessionId, subpathOf(key), bytes, tail, seq],
    );
  }

  /** The place of a transcript's latest entry, 0 if it has none. */
  async lastSeqOf(key: SessionKey): Promise<number> {
    const { rows } = await this.#pool.query<{ seq: string | null }>(
      `select max(seq) as seq from ${this.#schema}.entries where project_key = $1 and session_id = $2 and subpath = $3`,
      [key.projectKey, key.sessionId, subpathOf(key)],
    );
    return Number(rows[0]?.seq ?? 0);
  }

  /** Those of `uuids` that a transcript's entries have. */
  async storedOf(key: SessionKey, uuids: readonly string[]): Promise<Set<string>> {
    if (uuids.length === 0) return new Set();
    const { rows } = await this.#pool.query<{ uuid: string }>(
      `select uuid from ${this.#schema}.entries
       where project_key = $1 and session_id = $2 and subpath = $3 and uuid = any($4)`,
      [key.projectKey, key.sessionId, subpathOf(key), uuids],
    );
    return new Set(rows.map((row) => row.uuid));
  }

  /**
   * The digests of a transcript's entries past `seq` that have no uuid (entryDigest), made by Postgres:
   * those entries, the metadata Claude Code writes again on each turn, come to many MB in a
   * long session's transcript, which its digests are a small part of.
   */
  async uuidlessDigestsOf(key: SessionKey, seq: number): Promise<string[]> {
    const { rows } = await this.#pool.query<{ digest: string }>(
      `select encode(sha256(convert_to(entry::text, 'UTF8')), 'hex') as digest from ${this.#schema}.entries
       where project_key = $1 and session_id = $2 and subpath = $3 and seq > $4 and uuid is null`,
      [key.projectKey, key.sessionId, subpathOf(key), seq],
    );
    return rows.map((row) => row.digest);
  }
}

/**
 * An entry's digest, as uuidlessDigestsOf gives a stored one's: the SHA-256 of its JSON, as
 * append stores it (`json` keeps that text as it is), in hex.
 */
export function entryDigest(entry: SessionStoreEntry): string {
  return createHash("sha256").update(JSON.stringify(entry)).digest("hex");
}

/**
 * The store as a query sees it: every write mirrored, but nothing to resume
 * from. On `resume`, the SDK asks `load` first; answering null is the SDK's
 * documented path for running under the real Claude home and resuming the
 * local transcript, with the operator's skills, memory, and settings, rather
 * than in a throwaway directory built from the store. transcripts.ts makes
 * sure that local transcript exists before any resume.
 */
export function mirrorOnly(store: SessionStore): SessionStore {
  return {
    append: (key, entries) => store.append(key, entries),
    load: async () => null,
  };
}
