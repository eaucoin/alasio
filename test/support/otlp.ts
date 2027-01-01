/**
 * An OTLP endpoint at the loopback, taking what an alasio of a test exports as JSON, and what it
 * is made of: every name a dashboard, an alert or a query may be written against.
 */
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { gunzipSync } from "node:zlib";

interface Attributed {
  readonly attributes?: readonly { readonly key: string; readonly value: Readonly<Record<string, unknown>> }[];
}
interface Data {
  readonly dataPoints?: readonly (Attributed & { readonly explicitBounds?: readonly number[] })[];
  readonly isMonotonic?: boolean;
  readonly aggregationTemporality?: number;
}
type Metric = { readonly name: string; readonly description?: string; readonly unit?: string } & Readonly<Partial<Record<"sum" | "gauge" | "histogram", Data>>>;
interface Export {
  readonly resourceSpans?: readonly { readonly resource: Attributed; readonly scopeSpans: readonly { readonly spans: readonly (Attributed & { readonly name: string; readonly kind: number })[] }[] }[];
  readonly resourceMetrics?: readonly { readonly resource: Attributed; readonly scopeMetrics: readonly { readonly metrics: readonly Metric[] }[] }[];
  readonly resourceLogs?: readonly { readonly resource: Attributed; readonly scopeLogs: readonly { readonly logRecords: readonly (Attributed & { readonly severityText?: string })[] }[] }[];
}

/** Attributes by their names, each with the types its values had. */
type Named = Record<string, string>;
const named = (into: Named, { attributes = [] }: Attributed): Named => {
  for (const { key, value } of attributes) {
    const types = new Set([...(into[key]?.split(" or ") ?? []), ...Object.keys(value)]);
    into[key] = [...types].toSorted().join(" or ");
  }
  return into;
};
const sorted = <A>(record: Readonly<Record<string, A>>): Record<string, A> => Object.fromEntries(Object.entries(record).toSorted(([a], [b]) => (a < b ? -1 : 1)));

/** What was exported, as what it is made of. */
function surfaceOf(exports: readonly Export[]) {
  const resource: Named = {};
  const spans: Record<string, { readonly kind: number; readonly attributes: Named }> = {};
  const metrics: Record<string, { readonly is: string; readonly unit: string; readonly description: string; readonly bounds?: readonly number[]; readonly attributes: Named }> = {};
  const logs: Record<string, Named> = {};
  for (const { resourceSpans = [], resourceMetrics = [], resourceLogs = [] } of exports) {
    for (const each of [...resourceSpans, ...resourceMetrics, ...resourceLogs]) named(resource, each.resource);
    for (const span of resourceSpans.flatMap(({ scopeSpans }) => scopeSpans.flatMap((scope) => scope.spans))) {
      // Whether a statement is made on a connection that is open yet is a race's, as is which statements are.
      if (span.name === "pg.connect") continue;
      const name = span.name.replace(/^pg\.query:[A-Z]+/u, "pg.query:<statement>");
      named((spans[name] ??= { kind: span.kind, attributes: {} }).attributes, span);
    }
    for (const metric of resourceMetrics.flatMap(({ scopeMetrics }) => scopeMetrics.flatMap((scope) => scope.metrics))) {
      const is = (["sum", "gauge", "histogram"] as const).find((each) => metric[each] !== undefined) ?? "sum";
      const { dataPoints = [], isMonotonic } = metric[is] ?? {};
      const bounds = dataPoints[0]?.explicitBounds;
      const known = metrics[metric.name] ??= { is: isMonotonic === true ? "counter" : is, unit: metric.unit ?? "", description: metric.description ?? "", ...(bounds ? { bounds } : {}), attributes: {} };
      for (const point of dataPoints) named(known.attributes, point);
    }
    for (const log of resourceLogs.flatMap(({ scopeLogs }) => scopeLogs.flatMap((scope) => scope.logRecords))) named((logs[log.severityText ?? ""] ??= {}), log);
  }
  const ordered = <A extends { readonly attributes: Named }>(each: Readonly<Record<string, A>>) => sorted(Object.fromEntries(Object.entries(each).map(([name, of]) => [name, { ...of, attributes: sorted(of.attributes) }])));
  // Of the machine, which may have none.
  delete resource["host.id"];
  return { resource: sorted(resource), spans: ordered(spans), metrics: ordered(metrics), logs: sorted(Object.fromEntries(Object.entries(logs).map(([level, each]) => [level, sorted(each)]))) };
}

/** What was exported to an endpoint, by name. */
export type Surface = ReturnType<typeof surfaceOf>;

/** The endpoint: where it is, and what it has been sent. */
export async function otlpEndpoint(): Promise<{ readonly url: string; readonly surface: () => Surface; readonly close: () => Promise<void> }> {
  const exports: Export[] = [];
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk)).on("end", () => {
      const body = Buffer.concat(chunks);
      exports.push(JSON.parse((request.headers["content-encoding"] === "gzip" ? gunzipSync(body) : body).toString()) as Export);
      response.writeHead(200, { "content-type": "application/json" }).end("{}");
    });
  });
  await new Promise<void>((listening) => server.listen(0, "127.0.0.1", listening));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    surface: () => surfaceOf(exports),
    close: () => new Promise((closed) => {
      server.closeAllConnections();
      server.close(() => closed());
    }),
  };
}
