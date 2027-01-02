/**
 * OpenTelemetry's instrumentations of HTTP and of PostgreSQL's client, put on the modules by name
 * and not by a hook on what the process imports: it is the same under any runtime, and in a
 * program compiled whole. Each patches what its module shares with whatever imports it, before or after.
 */
import { syncBuiltinESMExports } from "node:module";

import { HttpInstrumentation } from "@opentelemetry/instrumentation-http";
import { PgInstrumentation } from "@opentelemetry/instrumentation-pg";

/** What an instrumentation has patched, by its module's name: a module's exports, or its class. */
type Modules = Readonly<Record<string, unknown>>;

interface Patching {
  readonly name: string;
  readonly patch?: ((exports: unknown, version?: string) => unknown) | undefined;
}

function patchAll(patchings: readonly Patching[], modules: Modules): void {
  for (const { name, patch } of patchings) patch?.(modules[name]);
}

/** HTTP's, hooking nothing. */
class Http extends HttpInstrumentation {
  override init(): ReturnType<HttpInstrumentation["init"]> {
    return [] as unknown as ReturnType<HttpInstrumentation["init"]>;
  }
  put(modules: Modules): void {
    patchAll(super.init(), modules);
  }
}

/** PostgreSQL's client's and its pool's, hooking nothing. */
class Pg extends PgInstrumentation {
  protected override init(): ReturnType<PgInstrumentation["init"]> {
    return [];
  }
  put(modules: Modules): void {
    patchAll(super.init(), modules);
  }
}

/** Has every HTTP request made or served, and every query, recorded from now on. */
export async function instrumentations(): Promise<[HttpInstrumentation, PgInstrumentation]> {
  const [{ default: http }, { default: https }, { default: pg }] = await Promise.all([import("node:http"), import("node:https"), import("pg")]);
  const requests = new Http();
  requests.put({ http, https });
  syncBuiltinESMExports();
  // Queries outside a trace (the transcript indexer's polling) would each be a
  // trace of their own; they still count in the pool's metrics.
  const queries = new Pg({ requireParentSpan: true });
  // pg's pool is pg-pool's, bound to its client.
  queries.put({ pg, "pg-pool": Object.getPrototypeOf(pg.Pool) });
  return [requests, queries];
}
