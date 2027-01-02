/** What a module's import loads: it, and all it imports as it is loaded, no module it imports later, when it is asked to, among them; as Bun resolves them. */
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, relative } from "node:path";

interface Graph {
  readonly inputs: Readonly<Record<string, { readonly imports: readonly { readonly path: string; readonly kind: string }[] }>>;
}

/** The paths, from the repository's root, of the modules `file`'s import loads. */
export function loadedBy(file: string): readonly string[] {
  const root = join(import.meta.dirname, "../..");
  const directory = mkdtempSync(join(tmpdir(), "alasio-loaded-"));
  try {
    execFileSync("bun", ["build", "--target=bun", "--splitting", `--metafile=${join(directory, "graph.json")}`, `--outdir=${directory}`, file], { cwd: root, stdio: ["ignore", "ignore", "inherit"] });
    const { inputs } = JSON.parse(readFileSync(join(directory, "graph.json"), "utf8")) as Graph;
    const loaded = new Set([relative(root, file)]);
    for (const each of loaded) for (const { path, kind } of inputs[each]?.imports ?? []) if (kind !== "dynamic-import" && path in inputs) loaded.add(path);
    return [...loaded];
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}
