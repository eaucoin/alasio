/** Which cluster a kubeconfig names, and who it says asks. */
import { expect, live } from "@alasio/testing";
import {
  ConfigProvider,
  Effect,
  FileSystem,
  Option,
  Path,
  Redacted,
} from "effect";
import { Base64 } from "effect/encoding";

import { type Cluster, clusterOf, type KubeconfigRef } from "../src/index.ts";

/** What comes of `files`, made in a directory of their own, KUBECONFIG naming those of `named`. */
const reading = Effect.fnUntraced(function* (
  files: Readonly<Record<string, string>>,
  ref: KubeconfigRef = {},
  named: ReadonlyArray<string> = ["config"],
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fs.makeTempDirectoryScoped();
  for (const [name, text] of Object.entries(files)) {
    const file = path.join(directory, name);
    yield* fs.makeDirectory(path.dirname(file), { recursive: true });
    yield* fs.writeFileString(file, text, { mode: 0o755 });
  }
  const env = {
    HOME: directory,
    KUBECONFIG: named.map((name) => path.join(directory, name)).join(":"),
  };
  return yield* Effect.provideService(
    clusterOf(ref),
    ConfigProvider.ConfigProvider,
    ConfigProvider.fromEnv({ env }),
  );
});

const saying = Effect.fnUntraced(function* ({ authorization }: Cluster) {
  return Option.getOrUndefined(
    Option.map(yield* authorization, Redacted.value),
  );
});

const config = (cluster: string, user: string, current = "here"): string => `
current-context: ${current}
contexts:
  - name: here
    context: { cluster: c, user: u }
clusters:
  - name: c
    cluster: { server: "https://c:6443/", ${cluster} }
users:
  - name: u
    user: { ${user} }
`;

live(
  "a cluster is what its kubeconfig says, and the files beside it that it names",
  Effect.gen(function* () {
    const cluster = yield* reading({
      config: config(
        `certificate-authority: pki/ca, tls-server-name: name, insecure-skip-tls-verify: true, proxy-url: "http://p:1"`,
        `client-certificate-data: ${Base64.encode("cert")}, client-key: pki/key`,
      ),
      "pki/ca": "the authority",
      "pki/key": "the key",
    });
    const { authorization: _, ...rest } = cluster;
    expect(rest).toEqual({
      server: "https://c:6443",
      tls: {
        ca: "the authority",
        cert: "cert",
        key: "the key",
        servername: "name",
        rejectUnauthorized: false,
      },
      proxy: "http://p:1",
    });
    expect(yield* saying(cluster)).toBeUndefined();
  }),
);

const PROGRAM = `#!/bin/sh
printf '{"status":{"token":"%s %s","clientCertificateData":"cert","clientKeyData":"key","expirationTimestamp":null}}' "$1" "$WHO"
`;
const WRONG = `#!/bin/sh
echo '{"status":1}'
`;

for (const [what, user, authorization] of [
  ["a token", "token: one", "Bearer one"],
  ["a token in a file", "tokenFile: token", "Bearer two"],
  [
    "a name and a password",
    "username: me, password: secret",
    `Basic ${Base64.encode("me:secret")}`,
  ],
  [
    "a token a provider gave",
    "auth-provider: { name: oidc, config: { id-token: three } }",
    "Bearer three",
  ],
  [
    "what a program gives",
    `exec: { command: sh, args: [-c, 'exec "$(dirname "$KUBECONFIG")/program" "$@"', sh, four], env: [{ name: WHO, value: me }] }`,
    "Bearer four me",
  ],
] as const) {
  live(
    `who asks is said by ${what}`,
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fs.makeTempDirectoryScoped();
      yield* fs.writeFileString(path.join(directory, "program"), PROGRAM, {
        mode: 0o755,
      });
      const cluster = yield* reading({
        config: config(
          "",
          user.replace('$(dirname "$KUBECONFIG")', () => directory),
        ),
        token: "two\n",
      });
      expect(yield* saying(cluster)).toBe(authorization);
    }),
  );
}

live(
  "of several kubeconfigs, the first to name a thing says what it is",
  Effect.gen(function* () {
    const cluster = yield* reading(
      {
        a: "current-context: here\nusers: [{ name: u, user: { token: first } }]",
        b: config("", "token: second", "elsewhere"),
      },
      {},
      ["a", "b"],
    );
    expect(cluster.server).toBe("https://c:6443");
    expect(yield* saying(cluster)).toBe("Bearer first");
  }),
);

for (const [what, text, ref, reason] of [
  [
    "a context it has not",
    config("", ""),
    { context: "there" },
    "it has no context there, only here",
  ],
  ["none, and has none", "", {}, "its context (none) names no cluster"],
  [
    "one of a cluster it has not",
    "current-context: x\ncontexts: [{ name: x, context: { cluster: y } }]",
    {},
    "its context x names no cluster",
  ],
] as const) {
  live(
    `a kubeconfig asked for ${what} is refused`,
    Effect.gen(function* () {
      const refused = yield* Effect.flip(reading({ config: text }, ref));
      expect(refused.message).toBe(
        `the kubeconfig of KUBECONFIG or ~/.kube/config cannot be used: ${reason}`,
      );
    }),
  );
}

live(
  "a program that gives no credentials is named, with why",
  Effect.gen(function* () {
    const refused = yield* Effect.flip(
      reading({
        config: config("", `exec: { command: sh, args: [-c, "echo {}"] }`),
        wrong: WRONG,
      }),
    );
    expect(refused.message).toBe(
      `the kubeconfig of KUBECONFIG or ~/.kube/config cannot be used: sh gave no credentials: Missing key
  at ["status"]`,
    );
  }),
);
