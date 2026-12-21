/**
 * The operator's config: where alasio runs, and how it is installed. It is a JSON file,
 * $XDG_CONFIG_HOME/alasio/config.json (~/.config/alasio/config.json) unless --config says
 * another, readable by its owner alone, in a directory only its owner opens; `alasio
 * init` writes it, and an operator may edit it. It holds no secret: alasio's Secrets are
 * in the cluster alone (./secrets.ts).
 *
 *     {
 *       "target": { "host": {} },
 *       "install": { "telemetry": { "otlpEndpoint": "http://collector.example.com:4318" } }
 *     }
 *
 * The target is k3s alasio installs on this machine (./cluster/host.ts), as above, its
 * volumes in `storagePath` ($XDG_DATA_HOME/alasio/storage unless given) and its node
 * pulling through the `registries` it is given; or the cluster alasio makes on this
 * machine in Docker (./cluster/docker.ts),
 * `{ "docker": { "name": "alasio", "apiPort": 41873 } }`, with its API server on `apiPort`
 * of the loopback, its volumes and registries as k3s's on the machine; or one a kubeconfig
 * reaches: `{ "kubeconfig": { "path": "/home/me/.kube/config", "context": "prod" } }`,
 * both keys optional. A cluster alasio makes resolves its `hostAliases`. The
 * installation is the install configuration (./manifests/config.ts), every key optional,
 * but for the Secrets of the bot and of Claude Code, which alasio names.
 */
import { randomUUID } from "node:crypto";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

import { Config, Effect, FileSystem, Option, type PlatformError, Predicate, Result, Schema } from "effect";
import { Flag, GlobalFlag } from "effect/cli";

import { AbsolutePath, decodeInstallConfig, defaulted, describeIssue, type InstallConfig, matching, NonEmpty } from "./manifests/config.ts";
import { CLAUDE_SECRET, TELEGRAM_SECRET } from "./secrets.ts";

/** `--config`, the operator config's path, given before or after the command. */
export const ConfigFlag = GlobalFlag.Setting("config")({
  flag: Flag.String("config").pipe(
    Flag.optional,
    Flag.withMetavar("path"),
    Flag.withDescription("The config file to use, instead of $XDG_CONFIG_HOME/alasio/config.json (~/.config/alasio/config.json)"),
  ),
});

const Port = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65535 }, { message: "must be a port from 1 to 65535" }));
const Ipv4 = matching(/^(\d{1,3}\.){3}\d{1,3}$/u, "must be an IPv4 address");
const Url = matching(/^https?:\/\/.+$/u, "must be an http(s) URL");

/**
 * The registries the cluster's nodes pull images from, as k3s's registries.yaml says
 * them, its keys in camel case: a registry's mirrors, by its host (`*` for every one), and
 * its TLS, whose files are the nodes', as `mounts` mounts them. A registry's login is a
 * secret, which the config does not hold, so there is none: the registries are ones that
 * ask for none. stargz-snapshotter's daemon, which the nodes pull through, reads an eStargz
 * layer lazily through a mirror it can reach as it is (no `*`, no rewrite, no path), which
 * should answer range requests: from one that does not, a layer is fetched whole at its
 * first read.
 */
export const Registries = Schema.Struct({
  mirrors: defaulted(
    Schema.Record(
      NonEmpty,
      Schema.Struct({
        endpoint: Schema.Array(Url).check(Schema.isMinLength(1, { message: "must name an endpoint" })),
        rewrite: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
      }),
    ),
    {},
  ),
  configs: defaulted(
    Schema.Record(
      NonEmpty,
      Schema.Struct({
        tls: Schema.Struct({
          caFile: Schema.optionalKey(AbsolutePath),
          certFile: Schema.optionalKey(AbsolutePath),
          keyFile: Schema.optionalKey(AbsolutePath),
          insecureSkipVerify: Schema.optionalKey(Schema.Boolean),
        }),
      }),
    ),
    {},
  ),
});

/** Names the cluster's DNS resolves to addresses, as /etc/hosts lines say them. */
const HostAliases = Schema.Array(Schema.Struct({ ip: Ipv4, hostnames: Schema.Array(NonEmpty).check(Schema.isMinLength(1, { message: "must name a host" })) }));

/** k3s alasio installs on this machine, its HostClusterOptions. */
const HostTarget = Schema.Struct({
  hostAliases: defaulted(HostAliases, []),
  storagePath: Schema.optionalKey(AbsolutePath),
  registries: Schema.optionalKey(Registries),
  /**
   * Whether the nodes' stargz-snapshotter serves the session image's files through FUSE passthrough,
   * so the kernel reads them from the daemon's merged files with no round trip through it; on unless
   * set off. A kernel before Linux 6.9 has none: the daemon merges each file as it is first opened all
   * the same, then serves its reads itself, so it is set off there. It applies to the layers a node
   * mounts after the daemon starts with it.
   */
  imagePassthrough: defaulted(Schema.Boolean, true),
  /**
   * Whether sessions' sandboxes take copy-on-write checkpoints, from the first gVisor release that
   * takes them on (cluster/node/pins.json gvisor.copiesOnWriteSince): a save pauses a sandbox only
   * to take its save point, and writes its memory while it runs; a release keeps it paused until
   * its memory is written, unless a bind of its session aborts the release, and the session then
   * runs on in the same pod. Off unless set on. It applies to the sandboxes started after the node
   * is made with it.
   */
  copyOnWriteSaves: defaulted(Schema.Boolean, false),
});

/** The cluster alasio makes on this machine in Docker, its DockerClusterOptions. */
const DockerTarget = Schema.Struct({
  name: defaulted(matching(/^[a-z0-9]([-a-z0-9]{0,40}[a-z0-9])?$/u, "must be a name of lowercase letters, digits and dashes"), "alasio"),
  apiPort: Port.annotateKey({ messageMissingKey: "is required: alasio init chooses one" }),
  subnet: Schema.optionalKey(matching(/^(\d{1,3}\.){3}\d{1,3}\/\d{1,2}$/u, "must be an IPv4 subnet, such as 172.30.0.0/24")),
  hostAliases: defaulted(HostAliases, []),
  mounts: defaulted(Schema.Array(Schema.Struct({ source: AbsolutePath, target: AbsolutePath, readOnly: Schema.optionalKey(Schema.Boolean) })), []),
  storagePath: Schema.optionalKey(AbsolutePath),
  /** The node image, such as one built from cluster/node on this machine; this version's unless given. */
  image: Schema.optionalKey(NonEmpty),
  agents: defaulted(Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 16 }, { message: "must be from 0 to 16" })), 0),
  registries: Schema.optionalKey(Registries),
  /**
   * Whether the nodes' stargz-snapshotter serves the session image's files through FUSE passthrough,
   * so the kernel reads them from the daemon's merged files with no round trip through it; on unless
   * set off. A kernel before Linux 6.9 has none: the daemon merges each file as it is first opened all
   * the same, then serves its reads itself, so it is set off there. It applies to the layers a node
   * mounts after the daemon starts with it.
   */
  imagePassthrough: defaulted(Schema.Boolean, true),
  /**
   * Whether sessions' sandboxes take copy-on-write checkpoints, from the first gVisor release that
   * takes them on (cluster/node/pins.json gvisor.copiesOnWriteSince): a save pauses a sandbox only
   * to take its save point, and writes its memory while it runs; a release keeps it paused until
   * its memory is written, unless a bind of its session aborts the release, and the session then
   * runs on in the same pod. Off unless set on. It applies to the sandboxes started after the node
   * is made with it.
   */
  copyOnWriteSaves: defaulted(Schema.Boolean, false),
});

/** A cluster a kubeconfig reaches: the default kubeconfig and its current context unless they are given. */
const KubeconfigTarget = Schema.Struct({ path: Schema.optionalKey(AbsolutePath), context: Schema.optionalKey(NonEmpty) });

/** The targets, each by the key that names it. */
const TARGETS = {
  host: Schema.Struct({ host: HostTarget }),
  docker: Schema.Struct({ docker: DockerTarget }),
  kubeconfig: Schema.Struct({ kubeconfig: KubeconfigTarget }),
};

const Target = Schema.Union([TARGETS.host, TARGETS.docker, TARGETS.kubeconfig]);

/** The config with `target` as its target. */
const configOf = <S extends Schema.Top>(target: S) =>
  Schema.Struct({
    target: target.annotateKey({ messageMissingKey: "is required: alasio init writes it" }),
    install: defaulted(Schema.Record(Schema.String, Schema.Unknown), {}),
  });

const OperatorConfigSchema = configOf(Target);

/** What the config file holds. */
export type OperatorConfigFile = typeof OperatorConfigSchema.Encoded;
export type Target = typeof Target.Type;

/** The operator's config, read: where it is, what it holds as written, and as checked with its defaults. */
export interface OperatorConfig {
  readonly path: string;
  readonly file: OperatorConfigFile;
  readonly target: Target;
  /** The install configuration as written, without the Secrets alasio names. */
  readonly install: Readonly<Record<string, unknown>>;
}

/** Which of the targets `target` is. */
export type TargetKind = "host" | "docker" | "kubeconfig";

/** The kind of `target`. */
export const targetKind = (target: Target): TargetKind => ("host" in target ? "host" : "docker" in target ? "docker" : "kubeconfig");

/**
 * How Telegram reaches the webhook intake on a cluster of `kind`: on this machine's
 * address, from k3s on it; on the node's, from the cluster in Docker, whose port the
 * machine maps; through a LoadBalancer Service, on one a kubeconfig reaches.
 */
const EXPOSURES = { host: "hostAddress", docker: "node", kubeconfig: "loadBalancer" } as const;

/** The config file is not what alasio runs from: where, and which key and why. */
export class OperatorConfigError extends Schema.TaggedError<OperatorConfigError>()("OperatorConfigError", {
  path: Schema.String,
  reason: Schema.String,
}) {
  override get message(): string {
    return `${this.path}: ${this.reason}`;
  }
}

/** There is no config file yet. */
export class NotInitialized extends Schema.TaggedError<NotInitialized>()("NotInitialized", {
  path: Schema.String,
}) {
  override get message(): string {
    return `there is no alasio config at ${this.path}: alasio init makes one`;
  }
}

/**
 * The install configuration of `install`, with the Secrets alasio names: the bot's,
 * and Claude Code's when `claude`, as alasio finds Claude Code's login in its home when
 * there is none; and with how the webhook intake is reached, as the cluster's `target`
 * makes it. On a cluster alasio may share with others (one a kubeconfig reaches), its
 * pods take no other's place unless autoscaling.preemption says.
 */
export function installConfigOf(
  install: Readonly<Record<string, unknown>>,
  { claude, target }: { readonly claude: boolean; readonly target: TargetKind },
): Result.Result<InstallConfig, string> {
  const alasio = Predicate.isObject(install["alasio"]) ? install["alasio"] : {};
  const own = ["telegram", "claude"].find((key) => Predicate.hasProperty(alasio, key));
  if (own) return Result.fail(`install.alasio.${own} is alasio's own to say: its Secret is the one alasio init writes`);
  if (Predicate.hasProperty(install["webhook"], "exposure")) return Result.fail("install.webhook.exposure is alasio's own to say: the target makes it");
  // Given as anything but a map, each is refused as it is.
  const autoscaling = install["autoscaling"] ?? {};
  const webhook = install["webhook"] ?? {};
  const mapped = (value: unknown, defaults: Record<string, unknown>) => (Predicate.isObject(value) && !Array.isArray(value) ? { ...defaults, ...value } : value);
  return Result.mapBoth(
    decodeInstallConfig({
      ...install,
      alasio: { ...alasio, telegram: { existingSecret: TELEGRAM_SECRET }, claude: { existingSecret: claude ? CLAUDE_SECRET : "" } },
      autoscaling: mapped(autoscaling, { preemption: target !== "kubeconfig" }),
      webhook: mapped(webhook, { exposure: EXPOSURES[target] }),
    }),
    { onFailure: (error) => `install.${error.message}`, onSuccess: (config) => config },
  );
}

/**
 * Whether `config` reclaims frozen sessions (sessions.reclaim), as its install configuration says, which its loading checked
 * (decodeOperatorConfig), so it is one.
 */
export const reclaims = (config: OperatorConfig): boolean =>
  Result.match(installConfigOf(config.install, { claude: true, target: targetKind(config.target) }), { onFailure: () => false, onSuccess: (install) => install.sessions.reclaim });

/**
 * The config `input` (parsed JSON) is, checked: a key alasio does not know is refused. What
 * is refused of a target is said of the one its key names, rather than of the first of
 * them all.
 */
export function decodeOperatorConfig(path: string, input: unknown): Result.Result<OperatorConfig, OperatorConfigError> {
  const options = { onExcessProperty: "error" } as const;
  const decoded = Schema.decodeUnknownResult(OperatorConfigSchema)(input, options);
  if (Result.isFailure(decoded)) {
    const keys = Predicate.hasProperty(input, "target") && Predicate.isObject(input.target) ? Object.keys(input.target) : [];
    const named = keys.length === 1 ? Object.entries(TARGETS).find(([key]) => key === keys[0])?.[1] : undefined;
    const precise = named ? Schema.decodeUnknownResult(configOf(named))(input, options) : decoded;
    return Result.fail(new OperatorConfigError({ path, reason: describeIssue((Result.isFailure(precise) ? precise : decoded).failure.issue) }));
  }
  const { target, install } = decoded.success;
  const checked = installConfigOf(install, { claude: true, target: targetKind(target) });
  if (Result.isFailure(checked)) return Result.fail(new OperatorConfigError({ path, reason: checked.failure }));
  return Result.succeed({ path, file: input as OperatorConfigFile, target, install });
}

/** `$name`, or `fallback` under the home directory when it is unset or empty, as XDG says. */
const xdgHome = (name: string, fallback: string): Effect.Effect<string, Config.ConfigError> =>
  Effect.gen(function*() {
    const given = yield* Config.option(Config.String(name));
    if (Option.isSome(given) && given.value.trim()) return given.value;
    const home = yield* Config.String("HOME").pipe(Config.withDefault(homedir()));
    return join(home, fallback);
  });

/** Where the config file is: --config's path, or $XDG_CONFIG_HOME/alasio/config.json. */
export const configPath: Effect.Effect<string, Config.ConfigError, GlobalFlag.Setting.Identifier<"config">> = Effect.gen(function*() {
  const flag = yield* ConfigFlag;
  if (Option.isSome(flag)) return resolve(flag.value);
  return join(yield* xdgHome("XDG_CONFIG_HOME", ".config"), "alasio", "config.json");
});

/** Where the volumes of a cluster alasio makes on this machine are unless its target says: $XDG_DATA_HOME/alasio/storage. */
export const defaultStoragePath: Effect.Effect<string, Config.ConfigError> = Effect.map(xdgHome("XDG_DATA_HOME", ".local/share"), (data) => join(data, "alasio", "storage"));

/** The kubeconfig of a cluster alasio makes on this machine, beside the config file. */
export const clusterKubeconfigPath = (config: Pick<OperatorConfig, "path">): string => join(dirname(config.path), "kubeconfig");

/** The config at `path`, or null when there is none. */
export const readConfig = Effect.fnUntraced(function*(path: string): Effect.fn.Return<OperatorConfig | null, OperatorConfigError | PlatformError.PlatformError, FileSystem.FileSystem> {
  const fs = yield* FileSystem.FileSystem;
  if (!(yield* fs.exists(path))) return null;
  const text = yield* fs.readFileString(path);
  const parsed = yield* Effect.try({
    try: (): unknown => JSON.parse(text),
    catch: (cause) => new OperatorConfigError({ path, reason: `is not JSON: ${cause instanceof Error ? cause.message : String(cause)}` }),
  });
  return yield* Effect.fromResult(decodeOperatorConfig(path, parsed));
});

/** The config at configPath, which must exist. */
export const loadConfig = Effect.gen(function*() {
  const path = yield* configPath;
  const config = yield* readConfig(path);
  if (!config) return yield* new NotInitialized({ path });
  return config;
});

/**
 * Writes `file` to `path`, checked first, readable by its owner alone: whole, beside it,
 * then moved over it. A directory made for it only its owner opens.
 */
export const writeConfig = Effect.fnUntraced(function*(path: string, file: OperatorConfigFile): Effect.fn.Return<OperatorConfig, OperatorConfigError | PlatformError.PlatformError, FileSystem.FileSystem> {
  const config = yield* Effect.fromResult(decodeOperatorConfig(path, file));
  const fs = yield* FileSystem.FileSystem;
  if (!(yield* fs.exists(dirname(path)))) yield* fs.makeDirectory(dirname(path), { recursive: true, mode: 0o700 });
  const written = `${path}.${randomUUID()}`;
  yield* fs.writeFileString(written, `${JSON.stringify(file, null, 2)}\n`, { flag: "wx", mode: 0o600 });
  yield* fs.rename(written, path);
  return config;
});
