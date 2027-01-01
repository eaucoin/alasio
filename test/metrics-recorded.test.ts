/**
 * Every metric alasio's programs make, the gateway's and the node agent's among them, held to
 * what it was when it was recorded (./recorded/metrics.json): its name, kind, unit, description
 * and buckets. Each is made as its module loads, on OpenTelemetry's global meter, so this is
 * that meter before any of them does, and nothing of alasio's is imported above.
 */
import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { test } from "node:test";

import { type Meter, type MetricOptions, metrics } from "@opentelemetry/api";
import { MeterProvider } from "@opentelemetry/sdk-metrics";

const SOURCE = new URL("../src/", import.meta.url);

test("every metric alasio's programs make is as recorded", async () => {
  const made: Record<string, { readonly is: string } & MetricOptions> = {};
  const provider = new MeterProvider();
  metrics.setGlobalMeterProvider({
    getMeter: (...of) =>
      new Proxy(provider.getMeter(...of), {
        get(meter, method: string) {
          const make = meter[method as keyof Meter];
          if (!/^create/u.test(method)) return typeof make === "function" ? make.bind(meter) : make;
          return (name: string, options?: MetricOptions) => {
            made[name] = { is: method.slice("create".length), ...options };
            return (make as Meter["createCounter"]).call(meter, name, options);
          };
        },
      }),
  });
  for (const file of readdirSync(SOURCE, { recursive: true, encoding: "utf8" })) {
    const module = new URL(file, SOURCE);
    if (file.endsWith(".ts") && /\bmeter\.create/u.test(readFileSync(module, "utf8"))) await import(module.href);
  }
  assert.ok(Object.keys(made).length > 0, "none of alasio's modules makes a metric on OpenTelemetry's global meter");
  const { heldTo } = await import("./support/recorded.ts");
  heldTo("metrics", JSON.parse(JSON.stringify(Object.fromEntries(Object.entries(made).toSorted(([a], [b]) => (a < b ? -1 : 1))))));
});

