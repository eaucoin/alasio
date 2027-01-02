/**
 * One version of each dependency, exact, in the root manifest's catalog: every package of the
 * workspace asks for the catalog's, or for a package of the workspace itself.
 */

/** What a manifest asks for, by name. */
export interface Asking {
  readonly file: string;
  readonly dependencies: Readonly<Record<string, string>>;
}

const EXACT = /^(?:npm:@?[\w./-]+@)?\d+\.\d+\.\d+(?:-[\w.-]+)?$/u;
/** Bun's own types, whose version the root manifest names beside Bun's. */
const BESIDE_BUN = "bun-types";

/** What is wrong with the `catalog`, and with what the `manifests` ask for, a line each. */
export const catalogProblems = (
  catalog: Readonly<Record<string, string>>,
  manifests: ReadonlyArray<Asking>,
): ReadonlyArray<string> => [
  ...Object.entries(catalog).flatMap(([name, version]) =>
    EXACT.test(version)
      ? []
      : [`the catalog has ${name} at ${version}, which is no exact version`],
  ),
  ...manifests.flatMap(({ file, dependencies }) =>
    Object.entries(dependencies).flatMap(([name, version]) =>
      version === "catalog:" ||
      version === "workspace:*" ||
      (name === BESIDE_BUN && EXACT.test(version))
        ? []
        : [
            `${file} asks for ${name} at ${version}: put it in the catalog, and ask for catalog:`,
          ],
    ),
  ),
  ...Object.keys(catalog).flatMap((name) =>
    manifests.some(({ dependencies }) => name in dependencies)
      ? []
      : [`the catalog has ${name}, which no package asks for`],
  ),
];
