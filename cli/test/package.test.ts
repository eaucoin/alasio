/**
 * What alasio's npm package may hold (tooling/cli-package.ts): the built command line,
 * with the CRDs it applies and the node's pins, and nothing else; CI's package job checks
 * the package npm packs against it.
 */
import assert from "node:assert/strict";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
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

/**
 * What the modules `entry` reaches import, of `root`: each package, by the first module that
 * imports it; and each relative import that names no file, by its module. Every form an import
 * takes is read, but those of types alone, which nothing runs: `import … from`, `export … from`,
 * an import for its effects alone (`import "…"`), and a dynamic one (`import("…")`).
 */
function importsOf(root: string, entry: string): { readonly packages: ReadonlyMap<string, string>; readonly unresolved: readonly string[] } {
  const seen = new Set<string>();
  const packages = new Map<string, string>();
  const unresolved: string[] = [];
  const forms = /^(?:import|export)\s+(?!type\b)[^;]*?from\s+"([^"]+)"|^import\s+"([^"]+)"|\bimport\(\s*"([^"]+)"\s*\)/gmsu;
  const visit = (file: string) => {
    if (seen.has(file)) return;
    seen.add(file);
    for (const [, from, effect, dynamic] of readFileSync(file, "utf8").matchAll(forms)) {
      const spec = from ?? effect ?? dynamic ?? "";
      if (spec.startsWith(".")) {
        const next = resolve(dirname(file), spec);
        if (existsSync(next)) visit(next);
        else unresolved.push(`${spec}, by ${relative(root, file)}`);
      } else if (!spec.startsWith("node:")) {
        const name = spec.startsWith("@") ? spec.split("/").slice(0, 2).join("/") : spec.split("/")[0] ?? spec;
        if (!packages.has(name)) packages.set(name, relative(root, file));
      }
    }
  };
  visit(entry);
  return { packages, unresolved };
}

test("the walk of what the command line imports reads every form of an import but of types, and names a relative one that resolves to no file", () => {
  const root = mkdtempSync(join(tmpdir(), "imports-"));
  try {
    writeFileSync(join(root, "main.ts"), [
      'import type { A } from "typed-only";',
      'import { b } from "./b.ts";',
      'import "for-its-effect";',
      'export { c } from "@scope/re-exported/deep";',
      "const later = await import(\"dynamic\");",
      'import { gone } from "./missing.ts";',
    ].join("\n"));
    writeFileSync(join(root, "b.ts"), 'import { d } from "node:fs";\nimport { e } from "from-b/sub";\n');
    const { packages, unresolved } = importsOf(root, join(root, "main.ts"));
    assert.deepEqual([...packages].sort(), [["@scope/re-exported", "main.ts"], ["dynamic", "main.ts"], ["for-its-effect", "main.ts"], ["from-b", "b.ts"]]);
    assert.deepEqual(unresolved, ["./missing.ts, by main.ts"]);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

test("the command line imports, of all the modules it reaches, no package its own package does not depend on, as one the gateway's alone needs would not be installed with it", () => {
  const root = join(import.meta.dirname, "..", "..");
  const { packages, unresolved } = importsOf(root, join(root, "cli", "src", "main.ts"));
  // A relative import that names no file would hide what lies behind it from the walk.
  assert.deepEqual(unresolved, []);
  const dependencies = Object.keys((JSON.parse(readFileSync(join(root, "cli", "package.json"), "utf8")) as { dependencies?: Record<string, string> }).dependencies ?? {});
  assert.deepEqual([...packages].filter(([name]) => !dependencies.includes(name)).map(([name, by]) => `${name}, by ${by}`), []);
});
