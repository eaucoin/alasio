/**
 * One version of each pinned tool, wherever this repository names it.
 */

/** A file that names a tool's version, and where in it the version stands. */
export interface Naming {
  readonly file: string;
  /** Matches every place the file names the version, the version its first group. */
  readonly pattern: RegExp;
}

const WORKFLOWS_WITH_NODE = ["bench", "ci", "images", "release"];
const IMAGES_WITH_PACKAGES = [
  "Dockerfile",
  "neon/lake/Dockerfile",
  "webhook/Dockerfile",
];

const workflow = (name: string): string => `.github/workflows/${name}.yml`;

/**
 * Each pinned tool, and where its version is named. The workflows install the Bun package.json
 * names, and say none themselves.
 */
export const PINNED: Readonly<Record<string, ReadonlyArray<Naming>>> = {
  Bun: [
    { file: "package.json", pattern: /"packageManager": "bun@([^"]+)"/gu },
    { file: "package.json", pattern: /"bun-types": "([^"]+)"/gu },
    ...IMAGES_WITH_PACKAGES.map((file) => ({
      file,
      pattern: /FROM oven\/bun:([\d.]+)/gu,
    })),
  ],
  Node: [
    ...WORKFLOWS_WITH_NODE.map((name) => ({
      file: workflow(name),
      pattern: /node-version: (\S+)/gu,
    })),
    { file: "Dockerfile", pattern: /NODE_VERSION=(\S+)/gu },
    { file: "neon/lake/Dockerfile", pattern: /FROM node:([\d.]+)/gu },
  ],
};

/** What is wrong with the versions `contents`, each naming's file as read, name. */
export const versionProblems = (
  namings: ReadonlyArray<Naming>,
  contents: ReadonlyMap<string, string>,
): ReadonlyArray<string> => {
  const named = namings.map(({ file, pattern }) => ({
    file,
    versions: [
      ...new Set(
        Array.from(
          (contents.get(file) ?? "").matchAll(pattern),
          (match) => match[1] ?? "",
        ),
      ),
    ],
  }));
  const first = named.find(({ versions }) => versions.length > 0);
  return named.flatMap(({ file, versions }) => {
    if (first === undefined || versions.length === 0) {
      return [`${file} names no version where one is expected`];
    }
    const expected = first.versions[0] ?? "";
    return versions.flatMap((version) =>
      version === expected
        ? []
        : [`${file} names ${version}, where ${first.file} names ${expected}`],
    );
  });
};
