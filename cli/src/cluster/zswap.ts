/**
 * The swap frozen sessions are reclaimed to (`sessions.reclaim`, src/node-agent/reclaim.ts),
 * on a machine k3s runs on as alasio installs it (./host.ts): zswap, which keeps a reclaimed
 * page compressed in RAM, over a swap device it never writes to, as every cgroup that may
 * swap has its writeback off. The device is a plain dm-crypt mapping, under a key made at each
 * boot and kept nowhere, over a loop device of the file SWAP_FILE by direct I/O, made by the
 * service `alasio-zswap` before k3s starts (./zswap-script.ts). Beside it, systemd's drop-ins
 * that keep the host's slices off swap and every slice off writeback through daemon-reloads,
 * hibernation turned off (it would write all of memory to a swap device), and the modules it
 * needs loaded at boot.
 *
 * Configured (ConfigureZswap) once alasio is applied with reclaims on, its node agents rolled,
 * which keep alasio's pods off swap (src/node-agent/swap.ts) and reclaim none until the device
 * is on; refused first, nothing changed, where the machine cannot hold the promise (the
 * script's `check`). Removed (RemoveZswap) once alasio is applied with reclaims off, its
 * agents rolled, having let go of every pod they had opened: refused where the pages zswap
 * holds would not fit back in memory, then the swap turned off, which pulls them back, and
 * everything written removed. RemoveNode removes it first, as it removes k3s.
 */
import { createHash, randomUUID } from "node:crypto";
import { dirname } from "node:path";

import { Effect, FileSystem, type PlatformError, Schema } from "effect";

import { NODE_MEMORY_SOFT_EVICTION_BYTES } from "../../../src/node-agent/names.ts";
import { Machine, RootCommandFailed, RootSystem, under } from "./machine.ts";
import { SWAP_BYTES, SWAP_FILE, SWAP_NAME, SYSTEMD_ZSWAP_WRITEBACK, zswapScript } from "./zswap-script.ts";

/** The service that turns the swap on as the machine boots, before k3s. */
export const ZSWAP_SERVICE = "alasio-zswap";
const ZSWAP_UNIT = `/etc/systemd/system/${ZSWAP_SERVICE}.service`;
/** Its script. */
export const ZSWAP_SCRIPT = "/usr/local/libexec/alasio-zswap";
/** The drop-ins that keep the host's slices off swap and off writeback, and the pods' slice off writeback, as systemd realises them. */
export const SLICE_DROP_INS = {
  system: "/etc/systemd/system/system.slice.d/alasio-zswap.conf",
  user: "/etc/systemd/system/user.slice.d/alasio-zswap.conf",
  kubepods: "/etc/systemd/system/kubepods.slice.d/alasio-zswap.conf",
} as const;
/** Hibernation turned off, which would write all of memory to a swap device. */
const SLEEP_DROP_IN = "/etc/systemd/sleep.conf.d/alasio-zswap.conf";
/** The targets that hibernate, masked while the swap is installed. */
export const HIBERNATE_TARGETS = ["hibernate.target", "hybrid-sleep.target", "suspend-then-hibernate.target"] as const;
/** The modules the service needs, loaded as the machine boots, before it. */
const MODULES = "/etc/modules-load.d/alasio-zswap.conf";
/** What is left of memory for the pages zswap holds to come back into as the swap is turned off, beside kubelet's soft eviction threshold. */
export const REMOVE_MARGIN_BYTES = 512 * 1024 ** 2;

/**
 * The files of the swap, by their paths, under systemd `systemd`: its drop-ins say
 * MemoryZSwapWriteback= only where it knows it (SYSTEMD_ZSWAP_WRITEBACK); before, the script
 * writes memory.zswap.writeback itself, which such a systemd never writes. Pure, for tests.
 */
export function zswapFiles(systemd: number): ReadonlyMap<string, string> {
  const writeback = systemd >= SYSTEMD_ZSWAP_WRITEBACK;
  const slice = (lines: readonly string[]) => ["# alasio's swap for zswap: alasio up writes this file.", "[Slice]", ...lines, ""].join("\n");
  return new Map([
    [ZSWAP_SCRIPT, zswapScript()],
    [ZSWAP_UNIT, [
      "# alasio's swap for zswap: alasio up writes this file.",
      "[Unit]",
      "Description=alasio's swap, which frozen sessions are reclaimed to through zswap, compressed in RAM and never written to it",
      "After=local-fs.target systemd-modules-load.service",
      "Before=k3s.service",
      "",
      "[Service]",
      "Type=oneshot",
      "RemainAfterExit=yes",
      `ExecStart=${ZSWAP_SCRIPT} start`,
      "# No stop of its own: nothing needs the pages back as the machine stops, and systemd-shutdown turns every swap off last.",
      "TimeoutStopSec=10",
      "",
      "[Install]",
      "WantedBy=multi-user.target",
      "",
    ].join("\n")],
    [SLICE_DROP_INS.system, slice(["MemorySwapMax=0", ...(writeback ? ["MemoryZSwapWriteback=no"] : [])])],
    [SLICE_DROP_INS.user, slice(["MemorySwapMax=0", ...(writeback ? ["MemoryZSwapWriteback=no"] : [])])],
    // The pods' slice's memory controller on as systemd starts it, before k3s and its first pod, which systemd enables for no
    // zswap setting alone: its memory.zswap.writeback is there to be set only so.
    [SLICE_DROP_INS.kubepods, slice(["MemoryAccounting=yes", ...(writeback ? ["MemoryZSwapWriteback=no"] : [])])],
    [SLEEP_DROP_IN, ["# alasio's swap for zswap: alasio up writes this file.", "[Sleep]", "AllowHibernation=no", "AllowHybridSleep=no", "AllowSuspendThenHibernate=no", ""].join("\n")],
    [MODULES, ["# alasio's swap for zswap: alasio up writes this file.", "loop", "dm_crypt", "lz4", ""].join("\n")],
  ]);
}

/** Every path the swap may have written, whatever systemd's version, and the file of its device. */
export const ZSWAP_PATHS: readonly string[] = [...new Set([...zswapFiles(SYSTEMD_ZSWAP_WRITEBACK).keys(), ...zswapFiles(0).keys()]), SWAP_FILE];

/** A digest of what the swap is made of, whatever systemd's version: two that differ are a change, made by removing it first. */
export const zswapDigest = (): string => createHash("sha256").update(JSON.stringify([...zswapFiles(SYSTEMD_ZSWAP_WRITEBACK)])).digest("hex");

/** What the swap's stamp records: the digest it was configured with, and the targets it masked, all it unmasks. */
export const ZswapStamp = Schema.Struct({ digest: Schema.String, masked: Schema.Array(Schema.String) });
export type ZswapStamp = typeof ZswapStamp.Type;

/** The step that configures the swap and turns it on, refused first where the machine cannot hold its promise. */
export const ConfigureZswap = Schema.TaggedStruct("ConfigureZswap", {});
/** The step that turns the swap off, its pages back in memory, and removes it; refused where they would not fit, unless `force`, as RemoveNode's. */
export const RemoveZswap = Schema.TaggedStruct("RemoveZswap", { force: Schema.Boolean });

/** What the step `ConfigureZswap` or `RemoveZswap` does, as alasio says it will. */
export function describeZswapStep(step: typeof ConfigureZswap.Type | typeof RemoveZswap.Type): string {
  if (step._tag === "ConfigureZswap") {
    return `turn on alasio's swap for frozen sessions, the service ${ZSWAP_SERVICE}, before k3s at each boot: zswap with lz4 at most 20 % of memory, ` +
      `over ${SWAP_BYTES / 1024 ** 3} GiB of ${SWAP_FILE}, encrypted under a key made at each boot and kept nowhere, never written to, as every slice's ` +
      `zswap writeback is off (systemd drop-ins in /etc/systemd/system/{system,user,kubepods}.slice.d), the host's slices off swap; hibernation off ` +
      `(${SLEEP_DROP_IN}, ${HIBERNATE_TARGETS.join(", ")} masked); ${MODULES}. Refused first, nothing changed, where another swap is on, ` +
      "a crash kernel is set, or the kernel, systemd or the filesystem cannot";
  }
  return `turn alasio's swap off, which brings the pages of reclaimed sessions back into memory${step.force ? "" : " (refused where they would not fit)"}, ` +
    `and remove it: the service ${ZSWAP_SERVICE}, ${SWAP_FILE}, the drop-ins and the masks; zswap turned off, its other parameters, ` +
    "and the loop, dm_crypt and lz4 modules, left as they are until the machine boots again";
}

/** The swap's pages would not fit back in memory, so it is not removed. */
export class ZswapNoRoom extends Schema.TaggedError<ZswapNoRoom>()("ZswapNoRoom", {
  needBytes: Schema.Number,
  availableBytes: Schema.Number,
}) {
  override get message(): string {
    const mib = (bytes: number) => `${Math.round(bytes / 1024 ** 2)} MiB`;
    return `alasio's swap holds ${mib(this.needBytes)} more of reclaimed sessions than it takes compressed, and only ${mib(this.availableBytes)} is available ` +
      `beside kubelet's eviction threshold and ${mib(REMOVE_MARGIN_BYTES)}, so it was not turned off, nothing removed: thaw or release frozen sessions first, then alasio up again`;
  }
}

/** The machine refused the swap, as the script's check says why; nothing was changed. */
export class ZswapRefused extends Schema.TaggedError<ZswapRefused>()("ZswapRefused", { reason: Schema.String }) {
  override get message(): string {
    return `alasio's swap for frozen sessions was not turned on, nothing changed: ${this.reason}`;
  }
}

/** The swap was turned on, but the checks of its gate (the script's verify) did not hold, so it was turned off and removed again. */
export class ZswapUnverified extends Schema.TaggedError<ZswapUnverified>()("ZswapUnverified", { reason: Schema.String }) {
  override get message(): string {
    return `alasio's swap for frozen sessions was turned on, but its checks did not hold, so it was turned off and removed again: ${this.reason}`;
  }
}

/** The value, in bytes, of `key` in /proc/meminfo's `text`, or 0. */
const meminfo = (text: string, key: string): number => Number(new RegExp(`^${key}:\\s+([0-9]+) kB$`, "mu").exec(text)?.[1] ?? 0) * 1024;

/**
 * Whether the pages zswap holds would come back into memory beside kubelet's soft eviction
 * threshold and REMOVE_MARGIN_BYTES, as /proc/meminfo's `text` says: what they add, their
 * size less what they take compressed, and what is available. Pure, for tests.
 */
export function roomToRemove(text: string): { readonly fits: boolean; readonly needBytes: number; readonly availableBytes: number } {
  const needBytes = Math.max(0, meminfo(text, "Zswapped") - meminfo(text, "Zswap"));
  const availableBytes = Math.max(0, meminfo(text, "MemAvailable") - NODE_MEMORY_SOFT_EVICTION_BYTES - REMOVE_MARGIN_BYTES);
  return { fits: needBytes <= availableBytes, needBytes, availableBytes };
}

/** Writes `content` to `path` whole, beside it, then moves it over it. */
const writeWhole = Effect.fnUntraced(function*(path: string, content: string, mode: number): Effect.fn.Return<void, PlatformError.PlatformError, FileSystem.FileSystem> {
  const fs = yield* FileSystem.FileSystem;
  yield* fs.makeDirectory(dirname(path), { recursive: true });
  const written = `${path}.${randomUUID()}`;
  yield* fs.writeFileString(written, content, { flag: "wx", mode });
  yield* fs.chmod(written, mode);
  yield* fs.rename(written, path);
});

/** systemd's version, as `systemctl --version` says it first; 0 where it says none. */
const systemdVersion = Effect.flatMap(RootSystem, (system) => system.ask("systemctl", ["--version"])).pipe(
  Effect.map(({ stdout }) => Number(/^systemd ([0-9]+)/u.exec(stdout)?.[1] ?? 0)),
);

/** How a step of the swap fails. */
export type ZswapStepError = PlatformError.PlatformError | RootCommandFailed | ZswapRefused | ZswapUnverified | ZswapNoRoom;

/**
 * Configures the swap and turns it on, as ConfigureZswap says: what its stamp records, `recorded` before anything of it is
 * written or masked, so that a start refused after, or cut short, leaves a stamp its removal works from, the targets it
 * masks among it; `masked`, what an earlier one recorded it masked.
 */
export const configureZswap = <E, R>(masked: readonly string[], recorded: (stamp: ZswapStamp | null) => Effect.Effect<void, E, R>): Effect.Effect<ZswapStamp, ZswapStepError | E, FileSystem.FileSystem | Machine | RootSystem | R> =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem;
    const { root } = yield* Machine;
    const system = yield* RootSystem;
    // Its check first, from a copy of the script beside nothing of the machine's: refused, nothing is changed.
    const refused = yield* Effect.scoped(Effect.gen(function*() {
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "alasio-zswap-" });
      yield* fs.writeFileString(`${directory}/alasio-zswap`, zswapScript(), { mode: 0o700 });
      const { exitCode, stdout } = yield* system.ask("bash", [`${directory}/alasio-zswap`, "check"]);
      return exitCode === 0 ? null : stdout.trim() || `its check exited with ${exitCode}`;
    }));
    if (refused !== null) return yield* new ZswapRefused({ reason: refused });
    // The targets that hibernate masked, those masked already left to whoever masked them, but those an earlier one masked.
    const masking: string[] = [];
    for (const target of HIBERNATE_TARGETS) {
      const { stdout } = yield* system.ask("systemctl", ["is-enabled", target]);
      if (stdout.trim() !== "masked") masking.push(target);
    }
    const stamp = { digest: zswapDigest(), masked: [...new Set([...masked, ...masking])] };
    yield* recorded(stamp);
    const files = zswapFiles(yield* systemdVersion);
    for (const [path, content] of files) yield* writeWhole(under(root, path), content, path === ZSWAP_SCRIPT ? 0o755 : 0o644);
    if (masking.length > 0) yield* system.run("systemctl", ["mask", ...masking]);
    yield* system.run("systemctl", ["daemon-reload"]);
    yield* system.run("systemctl", ["enable", `${ZSWAP_SERVICE}.service`]);
    yield* system.run("systemctl", ["start", `${ZSWAP_SERVICE}.service`]);
    // Its gate: the runbook's host checks, read as root (the script's verify); where any does not hold, turned off and removed
    // again at once, its stamp forgotten, before any agent may reclaim to it.
    const verified = yield* system.ask("bash", [ZSWAP_SCRIPT, "verify"]);
    if (verified.exitCode !== 0) {
      const said = verified.stdout.trim() || `its verify exited with ${verified.exitCode}`;
      yield* removeZswap({ _tag: "RemoveZswap", force: true }, stamp.masked);
      yield* recorded(null);
      return yield* new ZswapUnverified({ reason: said });
    }
    yield* Effect.logInfo(`turned on alasio's swap for frozen sessions, the service ${ZSWAP_SERVICE}, its checks holding`);
    return stamp;
  });

/** Turns the swap off and removes it, as RemoveZswap says, unmasking the targets `masked`, those it masked. */
export const removeZswap = ({ force }: typeof RemoveZswap.Type, masked: readonly string[]): Effect.Effect<void, ZswapStepError, FileSystem.FileSystem | Machine | RootSystem> =>
  Effect.gen(function*() {
    const fs = yield* FileSystem.FileSystem;
    const { root } = yield* Machine;
    const system = yield* RootSystem;
    if (!force) {
      const room = roomToRemove(yield* fs.readFileString(under(root, "/proc/meminfo")));
      if (!room.fits) return yield* new ZswapNoRoom({ needBytes: room.needBytes, availableBytes: room.availableBytes });
    }
    // Off first, which brings every page back, then its device and the rest; the script, where it is there, knows how.
    if (yield* fs.exists(under(root, ZSWAP_SCRIPT))) yield* system.run("bash", [ZSWAP_SCRIPT, "stop"]);
    yield* system.run("systemctl", ["disable", "--now", `${ZSWAP_SERVICE}.service`]).pipe(Effect.catch(() => Effect.void));
    for (const path of ZSWAP_PATHS) yield* fs.remove(under(root, path), { force: true });
    for (const directory of Object.values(SLICE_DROP_INS).map(dirname)) {
      const at = under(root, directory);
      if ((yield* fs.exists(at)) && (yield* fs.readDirectory(at)).length === 0) yield* fs.remove(at, { recursive: true });
    }
    if (masked.length > 0) yield* system.run("systemctl", ["unmask", ...masked]);
    // init.scope's runtime setting the script made.
    yield* system.run("systemctl", ["revert", "init.scope"]).pipe(Effect.catch(() => Effect.void));
    yield* system.run("systemctl", ["daemon-reload"]);
    yield* Effect.logInfo(`removed alasio's swap for frozen sessions, ${SWAP_NAME}`);
  });
