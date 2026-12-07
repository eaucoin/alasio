/**
 * What alasio's npm package may hold (tooling/cli-package.ts): the built command line,
 * with the CRDs it applies and the node's pins, and nothing else; CI's package job checks
 * the package npm packs against it.
 */
import assert from "node:assert/strict";
import { existsSync, readFileSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import { test } from "node:test";

import { packageProblems, REQUIRED } from "../../tooling/cli-package.ts";

test("a package of the built command line alone has no problem", () => {
  assert.deepEqual(packageProblems(["package.json", ...REQUIRED, "dist/cli/src/main.js.map", "dist/src/kube/client.js"]), []);
});

test("sources, tests and what is not built are refused, and what it needs is required", () => {
  assert.deepEqual(packageProblems(["package.json", "dist/cli/src/main.js", "src/main.ts", "dist/cli/test/commands.test.js", "dist/cli/src/config.d.ts"]), [
    "src/main.ts is not of the built command line",
    "dist/cli/src/config.d.ts is not of the built command line",
    "dist/cli/test/commands.test.js is a test's",
    "dist/cli/src/manifests/scaledobjects.keda.sh.json is missing",
    "dist/cli/src/manifests/scaledjobs.keda.sh.json is missing",
    "dist/cli/src/manifests/triggerauthentications.keda.sh.json is missing",
    "dist/cli/src/manifests/clustertriggerauthentications.keda.sh.json is missing",
    "dist/cli/src/manifests/cloudeventsources.eventing.keda.sh.json is missing",
    "dist/cli/src/manifests/clustercloudeventsources.eventing.keda.sh.json is missing",
    "dist/cli/src/manifests/verticalpodautoscalers.autoscaling.k8s.io.json is missing",
    "dist/cli/src/manifests/verticalpodautoscalercheckpoints.autoscaling.k8s.io.json is missing",
    "dist/cluster/node/pins.json is missing",
  ]);
});

test("the command line imports, of all the modules it reaches, no package its own package does not depend on, as one the gateway's alone needs would not be installed with it", () => {
  const root = join(import.meta.dirname, "..", "..");
  const seen = new Set<string>();
  const imported = new Map<string, string>();
  const visit = (file: string) => {
    if (seen.has(file)) return;
    seen.add(file);
    for (const [, spec = ""] of readFileSync(file, "utf8").matchAll(/^(?:import|export)\s+(?!type\b)[^;]*?from\s+"([^"]+)"/gmsu)) {
      if (spec.startsWith(".")) {
        const next = resolve(dirname(file), spec);
        if (existsSync(next)) visit(next);
      } else if (!spec.startsWith("node:")) {
        const name = spec.startsWith("@") ? spec.split("/").slice(0, 2).join("/") : spec.split("/")[0] ?? spec;
        if (!imported.has(name)) imported.set(name, relative(root, file));
      }
    }
  };
  visit(join(root, "cli", "src", "main.ts"));
  const dependencies = Object.keys((JSON.parse(readFileSync(join(root, "cli", "package.json"), "utf8")) as { dependencies?: Record<string, string> }).dependencies ?? {});
  assert.deepEqual([...imported].filter(([name]) => !dependencies.includes(name)).map(([name, by]) => `${name}, by ${by}`), []);
});
