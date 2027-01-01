/**
 * What alasio installs, held to what it installed when it was recorded (./rendered): every
 * object of an installation with all it can have; what each setting, changed alone, changes of
 * them, or why it is refused; what each other way to run alasio changes; and a branch
 * environment's. A difference is a mistake, or meant, and then recorded with the change that
 * makes it: RECORD=1 node --test cli/test/rendered.test.ts.
 */
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { test } from "node:test";

import { Result } from "effect";

import { installConfigOf, type TargetKind } from "../src/config.ts";
import { installationObjects } from "../src/install.ts";
import { branchObjects } from "../src/manifests/branch.ts";
import { type Carried, carriedFrom, NOTHING_CARRIED, NOTHING_KEPT } from "../src/manifests/index.ts";
import { mountServices } from "../src/manifests/sandbox-gateway.ts";
import { differences, type Json, type Objects, objectsOf, other, settingsOf, withSetting, written } from "./support/rendered.ts";

type Table = { readonly [key: string]: Json };

/** What `alasio up` finds of an installation that has run. */
const FOUND: Carried = {
  ...NOTHING_CARRIED,
  cpuBaseline: ["avx2", "sse4_2"],
  gvisorReleases: [...NOTHING_KEPT.gvisorReleases, "20260101.0"],
  botChecksum: "0123456789abcdef",
  apiServer: { addresses: ["192.0.2.1"], ports: [6443] },
  mountServices: Object.fromEntries(mountServices(Result.getOrThrow(installConfigOf({}, { claude: true, target: "host" }))).map((name, index) => [name, `00000000-0000-4000-8000-00000000000${index}`])),
};

/** An installation that has everything: the folders' instances, and room held free. */
const EVERYTHING: Table = { host: { enabled: true }, autoscaling: { headroom: { scaling: { min: 1, max: 1 } } } };

/** A setting's other value, where its kind alone does not say one it may have. */
const OTHER: Readonly<Record<string, Json>> = {
  ...Object.fromEntries(["alasio", "agent", "lake", "grafana", "log", "collector", "webhook"].map((image) => [`images.${image}.digest`, `sha256:${"1".repeat(64)}`])),
  "images.pullPolicy": "Always",
  imagePullSecrets: ["pull"],
  "alasio.defaultHarness": "codex",
  "alasio.env": { EXAMPLE: "value" },
  "alasio.envFrom": [{ secretRef: { name: "more" } }],
  "alasio.supplementalGroups": [44],
  "alasio.nodeSelector": { disk: "fast" },
  "alasio.tolerations": [{ key: "only", operator: "Exists" }],
  "alasio.affinity": { nodeAffinity: { requiredDuringSchedulingIgnoredDuringExecution: { nodeSelectorTerms: [{ matchExpressions: [{ key: "zone", operator: "In", values: ["a"] }] }] } } },
  "telemetry.otlpEndpoint": "https://collector.example.com",
  "telemetry.otlpProtocol": "grpc",
  "telemetry.resourceAttributes": "deployment.environment.name=example",
  "sessions.fullModeNameservers": ["9.9.9.9"],
  "sessions.blockedCidrs": ["10.0.0.0/8"],
  "sessions.nodeSelector": { disk: "fast" },
  "sessions.tolerations": [{ key: "only", operator: "Exists" }],
  "sessions.languages.keep": ["rust"],
  "sessions.snapshots.restoreReads": "proxy",
  "sessions.snapshots.stopWait": "60s",
  "sessions.resources.limits.cpu": "3",
  "host.baymaImage": {},
  "host.supplementalGroups": [44],
  "host.mounts": [{ name: "data", hostPath: "/data", mountPath: "/data" }],
  "host.workspaceRoot": "/home/operator/work",
  "host.env": { EXAMPLE: "value" },
  "neon.nodeSelector": { disk: "fast" },
  "neon.tolerations": [{ key: "only", operator: "Exists" }],
  "neon.safekeepers.scaling.min": 4,
  "objectStore.bundled.masters.scaling.min": 3,
  "objectStore.bundled.filerStore.entries": 100_000,
  "objectStore.bundled.filerStore.backups.keep": 24,
  "objectStore.external.endpoint": "https://s3.example.com",
  "log.scaling.min": 3,
  "objectStore.bundled.replication": "001",
  "webhook.publicAddress": "203.0.113.7",
  "webhook.port": 8443,
  "webhook.exposure": "node",
  "webhook.sources": ["198.51.100.0/24"],
};

const EXTERNAL_STORE: Table = {
  objectStore: { bundled: { enabled: false }, external: { endpoint: "https://s3.example.com", existingSecret: "store", snapshotsSecret: "snapshots" } },
};

/** The other ways to run alasio, each from nothing but its target and what it says. */
const WAYS: Readonly<Record<string, { readonly target?: TargetKind; readonly claude?: boolean; readonly install?: Table }>> = {
  "on this machine, as alasio init leaves it": {},
  "in Docker": { target: "docker" },
  "on another's cluster": { target: "kubeconfig" },
  "without a Claude Code token": { claude: false },
  "with the object store elsewhere": { install: EXTERNAL_STORE },
  "without the lake": { install: { lake: { enabled: false } } },
  "without Grafana": { install: { grafana: { enabled: false } } },
  "without KEDA or VPA of its own": { install: { autoscaling: { keda: { enabled: false }, vpa: { enabled: false } } } },
  "its telemetry sent elsewhere": {
    install: { telemetry: { otlpEndpoint: "https://collector.example.com", otlpProtocol: "grpc", headersSecret: "collector", headersKey: "authorization" } },
  },
  "without NetworkPolicies": { install: { networkPolicies: { enabled: false } } },
  "freezing, promoting and reclaiming sessions": { install: { host: { enabled: true }, sessions: { freeze: true, promote: true, reclaim: true } } },
  "on many nodes": {
    target: "kubeconfig",
    install: {
      neon: { pageserver: { scaling: { min: 2 } }, safekeepers: { scaling: { min: 5 } }, shards: 2, control: { scaling: { min: 2 } }, proxy: { scaling: { min: 2 } } },
      objectStore: { bundled: { replication: "001", masters: { scaling: { min: 3 } }, volumeServers: { scaling: { min: 3 } }, filers: { scaling: { min: 2 } }, gateways: { scaling: { min: 2, max: 4 } } } },
      log: { scaling: { min: 3 } },
      webhook: { scaling: { min: 2 } },
      grafana: { scaling: { min: 1 } },
    },
  },
};

const rendered = (install: Table, { target = "host", claude = true }: { readonly target?: TargetKind; readonly claude?: boolean } = {}, carried: Carried = FOUND): Result.Result<Objects, string> =>
  Result.map(installConfigOf(install, { claude, target }), (config) => objectsOf(installationObjects(config, carried)));

/** What `now` changes of `was`, or why there is none of it. */
const changes = (was: Objects, now: Result.Result<Objects, string>): Json =>
  Result.match(now, {
    onFailure: (refused): Json => ({ refused }),
    onSuccess: (objects): Json => Object.fromEntries(differences(was, objects).map(([path, before, after]) => [path, [before, after]])),
  });

const everything = Result.getOrThrow(rendered(EVERYTHING));
const config = Result.getOrThrow(installConfigOf(EVERYTHING, { claude: true, target: "host" }));
const SETTINGS = settingsOf(JSON.parse(JSON.stringify(config)) as Json);

/** Each recording, by its file's name. */
const RECORDINGS: Readonly<Record<string, () => Json>> = {
  everything: () => everything,
  settings: () =>
    Object.fromEntries(
      SETTINGS.map(([path, value]) => {
        const name = path.join(".");
        const to = OTHER[name] ?? other(value);
        // What is as many at least as at most is changed with its other end.
        const [end] = path.slice(-1);
        const both = end === "min" || end === "max" ? withSetting(EVERYTHING, [...path.slice(0, -1), end === "min" ? "max" : "min"], to) : EVERYTHING;
        const alone = rendered(withSetting(EVERYTHING, path, to));
        return [name, { from: value, to, changes: changes(everything, Result.isFailure(alone) && both !== EVERYTHING ? rendered(withSetting(both, path, to)) : alone) }];
      }),
    ),
  refusals: () =>
    Object.fromEntries(
      SETTINGS.map(([path]) => {
        const refused = (value: Json) => Result.match(installConfigOf(withSetting(EVERYTHING, path, value), { claude: true, target: "host" }), { onFailure: (reason) => reason, onSuccess: () => "taken" });
        return [path.join("."), { "-1": refused(-1), "\"?\"": refused("?"), "\"\"": refused(""), null: refused(null), "[]": refused([]), "{unknown: 1}": refused({ unknown: 1 }) }];
      }),
    ),
  ways: () => {
    const [[first, plain] = ["", {}], ...rest] = Object.entries(WAYS);
    const was = Result.getOrThrow(rendered(plain.install ?? {}, plain));
    return {
      [first]: changes(everything, Result.succeed(was)),
      ...Object.fromEntries(rest.map(([name, { install = {}, ...way }]) => [name, changes(was, rendered(install, way))])),
    };
  },
  carried: () => ({
    "a first installation": changes(everything, rendered(EVERYTHING, {}, NOTHING_CARRIED)),
    ...Object.fromEntries(
      (["cpuBaseline", "gvisorReleases", "botChecksum", "apiServer", "mountServices"] as const).map((kept) => [
        `with no ${kept} found`,
        changes(everything, rendered(EVERYTHING, {}, { ...FOUND, [kept]: NOTHING_CARRIED[kept] })),
      ]),
    ),
    "the pools' templates, as they change": (() => {
      const gateway = installationObjects(config, FOUND).find(({ kind, metadata }) => kind === "ConfigMap" && metadata?.name === "alasio-sandbox-gateway") as { readonly data?: Readonly<Record<string, string>> } | undefined;
      const next = withSetting(EVERYTHING, ["sessions", "resources", "requests", "cpu"], "300m");
      const settings = Result.getOrThrow(installConfigOf(next, { claude: true, target: "host" }));
      return changes(Result.getOrThrow(rendered(next)), rendered(next, {}, carriedFrom(settings, FOUND, gateway?.data?.["config.json"])));
    })(),
  }),
  branch: () => objectsOf(branchObjects(config, "try", ["avx2", "sse4_2"])),
};

for (const [name, made] of Object.entries(RECORDINGS)) {
  test(`what alasio installs is as recorded: ${name}`, () => {
    const file = new URL(`./rendered/${name}.json`, import.meta.url);
    const now = made();
    if (process.env["RECORD"] === "1") writeFileSync(file, `${written(now)}\n`);
    const different = differences(JSON.parse(readFileSync(file, "utf8")) as Json, now);
    const shown = (value: Json) => JSON.stringify(value).slice(0, 300);
    assert.equal(different.length, 0, different.slice(0, 40).map(([path, was, is]) => `${path}\n    was ${shown(was)}\n    is  ${shown(is)}`).join("\n"));
  });
}

test("an installation is rendered the same twice, its objects in the same order", () => {
  assert.deepEqual(Object.keys(Result.getOrThrow(rendered(EVERYTHING))), Object.keys(everything));
  assert.equal(JSON.stringify(Result.getOrThrow(rendered(EVERYTHING))), JSON.stringify(everything));
});
