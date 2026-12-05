/**
 * The cut-over of an installation of the release before (upgrades/from-10.0.28.sh), in how it
 * runs, without a cluster: its checks and refusals, its point of no return, the session
 * image's layers mounted anew once it has upgraded, and how a run again goes on from where
 * one before stopped. The end-to-end run's upgrade shard runs it on an installation of that
 * release (test/e2e/alasio.test.ts).
 */
import assert from "node:assert/strict";
import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { appendFileSync, chmodSync, closeSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, renameSync, rmSync, statSync, symlinkSync, writeFileSync, writeSync } from "node:fs";
import { tmpdir, userInfo } from "node:os";
import { delimiter, join } from "node:path";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";

import { Result } from "effect";

import { FUSE_MANAGER_SOCKET, FUSE_MANAGER_STORE, STARGZ_CONFIG, STARGZ_ROOT, STARGZ_SOCKET, stargzConfig } from "../cli/src/cluster/stargz.ts";
import { installConfigOf } from "../cli/src/config.ts";
import { imageReference } from "../cli/src/images.ts";
import { componentName, neonName } from "../cli/src/manifests/common.ts";
import { STORE_SNAPSHOT_CONFIGMAP } from "../cli/src/object-store.ts";

const SCRIPT = fileURLToPath(new URL("../upgrades/from-10.0.28.sh", import.meta.url));

/** The PATH the cut-over runs with: `bin`'s, and the system's. */
const pathOf = (bin: string) => [bin, "/usr/bin", "/bin"].join(delimiter);

/** The bundled object store's parts, by their StatefulSets, as the cut-over stops them. */
const STORE_PARTS = ["alasio-seaweedfs-filer", "alasio-seaweedfs-volume", "alasio-seaweedfs-master", "alasio-seaweedfs-filer-store"];
/** The same, as the cut-over starts them again: each once those it needs are ready. */
const STARTED = [...STORE_PARTS].reverse();
/** Neon's parts that hold what they write to the store, by their StatefulSets, which a restore stops. */
const NEON_WRITERS = ["alasio-neon-safekeeper", "alasio-neon-pageserver"];
/** The SeaweedFS the cut-over pulls onto the machine before its point of no return, as it names it. */
const STORE_IMAGE = /^STORE_IMAGE=(\S+)$/mu.exec(readFileSync(SCRIPT, "utf8"))?.[1] ?? "";
/** The claims of the parts that keep a volume: the masters', the volume servers' and the filers' store's. */
const MASTER = "data-alasio-seaweedfs-master-0";
const VOLUME = "data-alasio-seaweedfs-volume-0";
const FILER_STORE = "data-alasio-seaweedfs-filer-store-0";
const CLAIMS = [MASTER, VOLUME, FILER_STORE];
/** The image the masters run, as the cut-over reads it. */
const IMAGE = "chrislusf/seaweedfs:4.48@sha256:0123";
/** What the cut-over keeps of a volume's data file besides its link: its first bytes. */
const HEAD_BYTES = 8192;
/** The floor the cut-over keeps free of the snapshot's filesystem unless told otherwise: 60 GiB. */
const FLOOR_BYTES = 60 * 1024 ** 3;

/** Where a machine's daemon keeps the PIDs of the FUSE managers it started, a line each, in the machine's directory. */
const MANAGERS = "managers";

/** `length` bytes, from `seed` on: a file's content that no other file has. */
const bytesOf = (length: number, seed: number) => Buffer.from(Array.from({ length }, (_, at) => (seed + at) % 251));

/** Every file under `directory`, by its path under it, and what it holds; each directory by its path, as null. */
function tree(directory: string): Record<string, Buffer | null> {
  return Object.fromEntries(readdirSync(directory, { recursive: true, encoding: "utf8" }).sort().map((path) => {
    const at = join(directory, path);
    return [path, statSync(at).isDirectory() ? null : readFileSync(at)];
  }));
}

/** The mode, owner and group of every file and directory under `directory`, by its path under it. */
function modes(directory: string): Record<string, string> {
  return Object.fromEntries(readdirSync(directory, { recursive: true, encoding: "utf8" }).sort().map((path) => {
    const { mode, uid, gid } = statSync(join(directory, path));
    return [path, `${(mode & 0o7777).toString(8)} ${uid}:${gid}`];
  }));
}

/** A df that says every path is on the filesystem mounted at /, but the claims' volumes on `claimsOn`, with `avail` bytes free. */
const df = (avail: number, claimsOn = "/") =>
  `#!/bin/sh\ncase "$*" in\n  *--output=target*/volumes/*) printf 'Mounted on\\n${claimsOn}\\n' ;;\n  *--output=target*) printf 'Mounted on\\n/\\n' ;;\n  *) printf 'Avail\\n${avail}\\n' ;;\nesac\n`;

/**
 * A machine for the cut-over: a kubectl that reaches its cluster and lists the namespaces
 * `namespaces` names, `<name>\t<branch label>` each, and the bundled object store's claims, each
 * a directory of the machine's, whose parts it stops and starts as it is told, saying so in
 * `stopped` and `started`, a part named in `unready` never ready, and whose pods run while
 * `running` names one; that keeps what it was asked of ConfigMaps in `configMaps`, the ConfigMap's
 * path `named` says, and what the store's shell was given in `shell`, failing while `shellFails` is
 * there; that deletes a pod, its containers ended with it; a crictl of k3s's that keeps what it
 * pulled in `pulled`, failing while `pullFails` is there, and says each container's pod; an
 * UPGRADE and an UPGRADE_CHECK, each saying it ran, UPGRADE failing while `upgradeFails` is
 * there; and its root, NODE_ROOT, holding no stargz-snapshotter of alasio's until `stargz`
 * makes one.
 */
function machine() {
  const root = mkdtempSync(join(tmpdir(), "alasio-cut-over-"));
  const bin = join(root, "bin");
  const ran = join(root, "ran");
  const namespaces = join(root, "namespaces");
  const claims = join(root, "claims");
  const volumes = join(root, "volumes");
  const counts = join(root, "counts");
  const stopped = join(root, "stopped");
  const started = join(root, "started");
  const unready = join(root, "unready");
  const running = join(root, "running");
  const configMaps = join(root, "config-maps");
  const named = join(root, "named");
  const configMapsFail = join(root, "config-maps-fail");
  const patchHold = join(root, "patch-hold");
  const patchHeld = join(root, "patch-held");
  const shellHang = join(root, "shell-hang");
  const shellHung = join(root, "shell-hung");
  const claimsFail = join(root, "claims-fail");
  const podBin = join(root, "pod-bin");
  const changes = join(root, "changes");
  const masterImage = join(root, "master-image");
  const masterRevision = join(root, "master-revision");
  const scaleFails = join(root, "scale-fails");
  const sharedGroup = join(root, "shared-group");
  const members = join(root, "members");
  const unreadable = join(root, "unreadable");
  const active = join(root, "active");
  const shell = join(root, "shell");
  const shellFails = join(root, "shell-fails");
  const pulled = join(root, "pulled");
  const pullFails = join(root, "pull-fails");
  const upgradeFails = join(root, "upgrade-fails");
  const config = join(root, "config.json");
  const node = join(root, "node");
  /** What NODE_ROOT has mounted; each container's pod, `<id> <namespace> <name>` a line; and the pods deleted. */
  const mountinfo = join(node, "proc", "self", "mountinfo");
  const pods = join(root, "pods");
  const deleted = join(root, "deleted");
  for (const directory of [bin, volumes, counts, active]) mkdirSync(directory);
  mkdirSync(join(node, "proc", "self"), { recursive: true });
  writeFileSync(mountinfo, "");
  writeFileSync(pods, "");
  writeFileSync(namespaces, "");
  writeFileSync(claims, "");
  writeFileSync(config, JSON.stringify({ target: { host: {} }, install: { host: { enabled: true } } }), { mode: 0o600 });
  // The claims, '<claim>\t<volume>' a line, each volume's directory volumes/<volume>; each part's count counts/<part>.
  writeFileSync(join(bin, "kubectl"), `#!/bin/sh
case "$*" in
  "get --raw=/readyz") exit 0 ;;
  "get namespace -l alasio.dev/branch -o jsonpath="*) cat '${namespaces}' ;;
  "-n alasio get pvc -o jsonpath="*) [ ! -e '${claimsFail}' ] && cat '${claims}' ;;
  "get pv "*" -o jsonpath="*) printf '%s' '${volumes}'/"$3" ;;
  "-n alasio get statefulset "*" -o jsonpath={.spec.replicas}") ! grep -qx "$5" '${unreadable}' 2>/dev/null && { cat '${counts}'/"$5" 2>/dev/null || echo 1; } ;;
  "-n alasio patch cronjob "*" --type merge -p "*|"-n alasio delete job "*" --cascade=foreground --wait") echo "$*" >>'${changes}' ;;
  "-n alasio get cronjob "*" -o jsonpath={range .status.active"*) cat '${active}'/"$5" 2>/dev/null || true ;;
  "-n alasio get statefulset alasio-seaweedfs-master -o jsonpath={.spec.template.spec.containers[?(@.name==\\"master\\")].image}") cat '${masterImage}' 2>/dev/null || printf '%s' '${IMAGE}' ;;
  "-n alasio get statefulset alasio-seaweedfs-master -o jsonpath={.status.updateRevision}") cat '${masterRevision}' 2>/dev/null || echo first ;;
  "-n alasio get statefulset alasio-seaweedfs-master -o jsonpath={.status.updateRevision}/{.status.currentRevision}/{.spec.replicas}/{.status.updatedReplicas}/{.status.readyReplicas}")
    revision=$(cat '${masterRevision}' 2>/dev/null || echo first); printf '%s' "$revision/$revision/1/1/1" ;;
  "-n alasio get statefulset "*" -o jsonpath={.spec.replicas}/{.status.replicas}")
    count=$(cat '${counts}'/"$5" 2>/dev/null || echo 1); echo "$count/$count" ;;
  "-n alasio get statefulset "*" -o jsonpath={.spec.replicas}/{.status.readyReplicas}"|"-n alasio get deployment alasio-seaweedfs -o jsonpath={.spec.replicas}/{.status.readyReplicas}")
    count=$(cat '${counts}'/"$5" 2>/dev/null || echo 1)
    if grep -qx "$5" '${unready}' 2>/dev/null; then echo "$count/"; else echo "$count/$count"; fi ;;
  "-n alasio get deployment alasio-seaweedfs -o jsonpath={.spec.template.spec.containers[?(@.name==\\"buckets\\")].command[2]}")
    printf '%s' 'shell() { printf "%s\\n" "$1" | weed shell -master=alasio-seaweedfs-master-0.alasio-seaweedfs-master.alasio:9333 -filer=alasio-seaweedfs-filer:8888; }' ;;
  "-n alasio exec -i deployment/alasio-seaweedfs -c buckets -- sh -c "*)
    # What it runs runs in the gateway's container, which ending kubectl does not end: in a session of its own, on its PATH.
    shift 10
    setsid -w env PATH='${podBin}':"$PATH" sh -c "$1" ;;
  "-n alasio get configmap ${STORE_SNAPSHOT_CONFIGMAP} -o jsonpath={.data.path} --ignore-not-found") cat '${named}' 2>/dev/null || true ;;
  "-n alasio patch configmap ${STORE_SNAPSHOT_CONFIGMAP} --type merge -p "*)
    # The first patch once the test's hold is there held a second, as an API server slow to answer holds it, said by its mkdir.
    if [ -e '${patchHold}' ] && mkdir '${patchHeld}' 2>/dev/null; then sleep 1; fi
    echo "$*" >>'${configMaps}' ;;
  "-n alasio scale statefulset "*" --replicas="*)
    ! grep -qx "$5" '${scaleFails}' 2>/dev/null || exit 1
    count=\${6#--replicas=}
    echo "$count" >'${counts}'/"$5"
    echo "$*" >>'${changes}'
    if [ "$count" = 0 ]; then echo "$5" >>'${stopped}'; else echo "$5" >>'${started}'; fi ;;
  "-n alasio rollout status statefulset "*" --timeout="*) ! grep -qx "$6" '${unready}' 2>/dev/null ;;
  "-n alasio get pod -l app.kubernetes.io/component in ("*") -o name") cat '${running}' 2>/dev/null || true ;;
  "-n alasio get pod -l "*" -o name") ;;
  "-n alasio delete configmap "*" --ignore-not-found") [ ! -e '${configMapsFail}' ] && echo "$*" >>'${configMaps}' ;;
  "-n alasio create configmap "*) echo "$*" >>'${configMaps}' ;;
  "-n "*" delete pod "*" --wait=false --ignore-not-found")
    echo "$2/$5" >>'${deleted}'
    # Its containers ended and removed, their roots unmounted.
    awk -v ns="$2" -v pod="$5" '$2 == ns && $3 == pod { print "/k8s.io/" $1 "/rootfs " }' '${pods}' >'${root}/ended'
    grep -v -F -f '${root}/ended' '${mountinfo}' >'${mountinfo}.left' || true
    mv '${mountinfo}.left' '${mountinfo}' ;;
  *) echo "kubectl $* is not the cut-over's" >&2; exit 2 ;;
esac
`, { mode: 0o755 });
  // The weed of the gateway's container: its shell keeps what it was given in `shell`, failing while `shellFails` is there.
  mkdirSync(podBin);
  writeFileSync(join(podBin, "weed"), `#!/bin/sh
[ "$*" = "shell -master=alasio-seaweedfs-master-0.alasio-seaweedfs-master.alasio:9333 -filer=alasio-seaweedfs-filer:8888" ] || { echo "weed $* is not the cut-over's" >&2; exit 2; }
given=$(cat)
# The first shell once the test's hang is there waits while it is, as one waiting on a lock another holds, said by its mkdir:
# 8 s at the most, then takes the lock and runs what it was given, as a shell nothing ended would.
if [ -e '${shellHang}' ] && mkdir '${shellHung}' 2>/dev/null; then
  waited=0
  while [ -e '${shellHang}' ] && [ "$waited" -lt 80 ]; do sleep 0.1; waited=$((waited + 1)); done
fi
printf '%s\\n' "$given" >>'${shell}'
[ ! -e '${shellFails}' ] || echo "error: the shell fails, as the test asks"
# Where the test asks, much said after the error: more than a pipe holds, as a shell may say of each volume.
[ ! -s '${shellFails}' ] || awk 'BEGIN { for (i = 0; i < 4000; i++) printf "volume %d: compacted nothing, as it holds nothing deleted\\n", i }'
`, { mode: 0o755 });
  // The accounts and groups of the machine: the configuration's owner's own group, of no other account unless `sharedGroup` is there.
  const [uid, gid, user] = [process.getuid?.() ?? 0, process.getgid?.() ?? 0, userInfo().username];
  writeFileSync(join(bin, "getent"), `#!/bin/sh
case "$1" in
  group) echo "${user}:x:${gid}:$(cat '${members}' 2>/dev/null)" ;;
  passwd) echo "${user}:x:${uid}:${gid}::/home/${user}:/bin/sh"; [ ! -e '${sharedGroup}' ] || echo "other:x:${uid + 1}:${gid}::/home/other:/bin/sh" ;;
esac
`, { mode: 0o755 });
  writeFileSync(join(bin, "k3s"), `#!/bin/sh
case "$*" in
  "crictl pull "*) [ ! -e '${pullFails}' ] && echo "$3" >>'${pulled}' ;;
  "crictl inspect --output go-template --template "*) for id; do :; done; awk -v id="$id" '$1 == id { print $2, $3 }' '${pods}' ;;
  *) exit 2 ;;
esac
`, { mode: 0o755 });
  const out = join(root, "out");
  const snapshot = join(out, "object-store");
  /** The cut-over, failing at `failAt` if given, with `env` besides, keeping none of the snapshot's filesystem free unless told: what it came to. */
  const cutOver = (failAt?: string, env: Readonly<Record<string, string>> = {}) => {
    const run = spawnSync("bash", [SCRIPT], {
      encoding: "utf8",
      env: {
        PATH: pathOf(bin),
        OUT: out,
        CONFIG: config,
        UPGRADE: `echo upgrade >>'${ran}' && [ ! -e '${upgradeFails}' ]`,
        UPGRADE_CHECK: `echo check >>'${ran}'`,
        STORE_FLOOR_BYTES: "0",
        NODE_ROOT: node,
        ...(failAt === undefined ? {} : { FAIL_AT: failAt }),
        ...env,
      },
    });
    return { code: run.status, said: run.stderr };
  };
  /** The script `name` the snapshot carries, run as the machine's root runs it: what it came to. */
  const carried = (name: "restore.sh" | "delete.sh" | "pause.sh", ...args: string[]) => {
    const run = spawnSync("bash", [join(snapshot, name), ...args], { encoding: "utf8", env: { PATH: pathOf(bin) } });
    return { code: run.status, said: run.stderr };
  };
  /** The directory of `claim`'s volume. */
  const volume = (claim: string) => join(volumes, `pv-${claim}`);
  /** What of `file` was written since the last time it was asked, a line each. */
  const since = (file: string) => () => {
    const read = existsSync(file) ? readFileSync(file, "utf8").split("\n").filter(Boolean) : [];
    rmSync(file, { force: true });
    return read;
  };
  return {
    root,
    cutOver,
    /** What UPGRADE and UPGRADE_CHECK ran, in order, since the last time it was asked. */
    ran: since(ran),
    /** The cut-over's markers, of what it recorded. */
    marks: () => (existsSync(out) ? readdirSync(out).filter((name) => ["point-of-no-return", "upgraded"].includes(name)).sort() : []),
    out,
    namespaces: (listed: string) => writeFileSync(namespaces, listed),
    /** Makes NODE_ROOT a node of alasio's, its stargz-snapshotter's daemon running with the configuration `passthrough` says. */
    stargz: (passthrough: boolean) => stargzNode({ root, bin, node, pods, passthrough }),
    /** Each container's pod, `<id> <namespace> <name>` a line, as the node's container runtime says them. */
    podsFile: pods,
    /** The pods kubectl deleted, `<namespace>/<name>` each. */
    deleted: () => (existsSync(deleted) ? readFileSync(deleted, "utf8").split("\n").filter(Boolean) : []),
    /**
     * The cut-over, its process's own, with `env` besides, beside what the test runs meanwhile, `meanwhile` among it, given
     * the cut-over's process, ended past a minute: what it came to, and what it said.
     */
    cutOverAsync: async (env: Readonly<Record<string, string>> = {}, meanwhile?: (child: ChildProcess) => Promise<void>) => {
      // Its steps traced apart from what it says, on a descriptor of their own.
      const child = spawn("bash", ["-x", SCRIPT], {
        env: { PATH: pathOf(bin), OUT: out, CONFIG: config, UPGRADE: "true", UPGRADE_CHECK: "true", NODE_ROOT: node, BASH_XTRACEFD: "3", ...env },
        stdio: ["ignore", "ignore", "pipe", "pipe"],
      });
      const besides = meanwhile?.(child);
      let said = "";
      let traced = "";
      child.stderr?.on("data", (chunk: Buffer) => (said += chunk.toString()));
      child.stdio[3]?.on("data", (chunk: Buffer) => (traced += chunk.toString()));
      const closed = once(child, "close").then(() => true);
      // Its minute's bound cleared as it ends, holding the test's process open no longer.
      let bound: NodeJS.Timeout | undefined;
      const ended = await Promise.race([closed, new Promise<false>((resolve) => (bound = setTimeout(() => resolve(false), 60_000)))]);
      clearTimeout(bound);
      const exited = child.exitCode;
      if (!ended) child.kill("SIGKILL");
      assert.ok(ended, `the cut-over ${exited === null ? "ran on" : `exited with ${exited}, its output held open,`} past a minute, its last steps:\n${traced.split("\n").slice(-30).join("\n")}\nhaving said:\n${said}`);
      await besides;
      return { code: child.exitCode, said };
    },
    /**
     * Gives the cluster the bundled object store's claims, beside another's, each a volume of its own: the volume servers'
     * three volumes, each its data, its index and its info, the first's data longer than the head the cut-over keeps; the
     * masters' log, in a directory of its own; and the filers' store's dump.
     */
    store: () => {
      writeFileSync(claims, [...CLAIMS.map((claim) => `${claim}\tpv-${claim}`), "data-alasio-log-0\tpv-log", ""].join("\n"));
      // Each made by anyone to write, as local-path makes a volume's directory.
      for (const claim of CLAIMS) {
        mkdirSync(volume(claim), { recursive: true });
        chmodSync(volume(claim), 0o777);
      }
      for (const [id, length] of [[1, 10_000], [2, 3000], [3, 500]] as const) {
        writeFileSync(join(volume(VOLUME), `neon_${id}.dat`), bytesOf(length, id));
        writeFileSync(join(volume(VOLUME), `neon_${id}.idx`), bytesOf(16 * id, 100 + id));
        writeFileSync(join(volume(VOLUME), `neon_${id}.vif`), `{"version":3,"id":${id}}`);
      }
      mkdirSync(join(volume(MASTER), "m"), { recursive: true });
      writeFileSync(join(volume(MASTER), "m", "log"), bytesOf(700, 7));
      writeFileSync(join(volume(FILER_STORE), "dump.rdb"), bytesOf(900, 9));
    },
    volume,
    snapshot,
    /** Takes the directory of `claim`'s volume away, as of a volume kept elsewhere than this machine. */
    unkept: (claim: string) => rmSync(volume(claim), { recursive: true, force: true }),
    /** The parts the cut-over stopped, in order, since the last time it was asked. */
    stopped: since(stopped),
    /** The parts the cut-over started again, in order, since the last time it was asked. */
    started: since(started),
    /** Makes `part` never ready once started, or, given none, every part ready. */
    unready: (part?: string) => (part === undefined ? rmSync(unready, { force: true }) : writeFileSync(unready, `${part}\n`)),
    /** Makes the store's pod `pod` run, or, given none, none of its pods. */
    running: (pod?: string) => (pod === undefined ? rmSync(running, { force: true }) : writeFileSync(running, `pod/${pod}\n`)),
    /** What kubectl was asked of ConfigMaps, in order, since the last time it was asked. */
    configMaps: since(configMaps),
    /** The counts the cut-over kept of the object store's parts as it stopped them, a `<part>\t<count>` each. */
    replicas: () => readFileSync(join(out, "object-store-replicas"), "utf8").split("\n").filter(Boolean),
    restore: (...args: string[]) => carried("restore.sh", ...args),
    deleteSnapshot: (...args: string[]) => carried("delete.sh", ...args),
    pause: () => carried("pause.sh"),
    /** Makes the store's masters run `image`, as their StatefulSet says. */
    masterImage: (image: string) => writeFileSync(masterImage, image),
    masterImageFile: masterImage,
    masterRevisionFile: masterRevision,
    /** Holds the ConfigMap's next patch a second once this file is there, saying it is held by `patchHeldDirectory`. */
    patchHoldFile: patchHold,
    patchHeldDirectory: patchHeld,
    /** Has the store's next shell wait while this file is there, as one on a lock another holds, saying it waits by `shellHungDirectory`. */
    shellHangFile: shellHang,
    shellHungDirectory: shellHung,
    /** Has the listing of the cluster's claims fail while this file is there, as the API server just restarted may. */
    claimsFailFile: claimsFail,
    /** Makes the scale of the StatefulSet `part` fail, or, given none, every one's succeed. */
    scaleFails: (part?: string) => (part === undefined ? rmSync(scaleFails, { force: true }) : writeFileSync(scaleFails, `${part}\n`)),
    /** Makes the owner's group another account's too. */
    sharedGroup: () => writeFileSync(sharedGroup, ""),
    /** Makes the owner's group list the accounts `accounts` as its members besides. */
    members: (accounts: readonly string[]) => writeFileSync(members, accounts.join(",")),
    shellFile: shell,
    /** What kubectl was asked to change of the store's and Neon's StatefulSets, the CronJobs and their Jobs, in order, since the last time it was asked. */
    changes: since(changes),
    /** Makes the count of the StatefulSet `part` unreadable, or, given none, every one readable. */
    unreadable: (part?: string) => (part === undefined ? rmSync(unreadable, { force: true }) : writeFileSync(unreadable, `${part}\n`)),
    /** Makes the Jobs `jobs` of the CronJob `cronJob` run. */
    active: (cronJob: string, jobs: readonly string[]) => writeFileSync(join(active, cronJob), jobs.map((job) => `${job}\n`).join("")),
    /** Stops each part of the store `parts` names, as one would by hand: its StatefulSet at none. */
    stop: (parts: readonly string[]) => { for (const part of parts) writeFileSync(join(counts, part), "0\n"); },
    configMapsFail: (fails: boolean) => (fails ? writeFileSync(configMapsFail, "") : rmSync(configMapsFail, { force: true })),
    /** Makes the ConfigMap name the snapshot at `path`, or none. */
    named: (path?: string) => (path === undefined ? rmSync(named, { force: true }) : writeFileSync(named, path)),
    /** What the store's shell was given, since the last time it was asked, a line each. */
    shell: since(shell),
    /** Has the store's shell say an error while `fails`, then, where `long`, more than a pipe holds. */
    shellFails: (fails: boolean, long = false) => (fails ? writeFileSync(shellFails, long ? "long" : "") : rmSync(shellFails, { force: true })),
    /** Has the store's shell fail while this file is there. */
    shellFailsFile: shellFails,
    /** The images pulled onto the machine, since the last time it was asked. */
    pulled: since(pulled),
    pullFails: (fails: boolean) => (fails ? writeFileSync(pullFails, "") : rmSync(pullFails, { force: true })),
    bin,
    upgradeFails: (fails: boolean) => (fails ? writeFileSync(upgradeFails, "") : rmSync(upgradeFails, { force: true })),
    /** Ends the FUSE managers the daemon started, of MANAGERS, and removes the machine. */
    remove: () => {
      const managers = join(root, MANAGERS);
      for (const pid of existsSync(managers) ? readFileSync(managers, "utf8").split("\n").filter(Boolean) : []) {
        try {
          process.kill(Number(pid), "SIGKILL");
        } catch {
          // Ended already, as the cut-over kills a manager before.
        }
      }
      rmSync(root, { recursive: true, force: true });
    },
  };
}

test("the cut-over checks, upgrades past its point of no return, and says it is through", () => {
  const at = machine();
  try {
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(at.ran(), ["check", "upgrade"]);
    assert.deepEqual(at.marks(), ["point-of-no-return", "upgraded"]);
    // Of an installation whose object store is not the bundled one: none of it stopped, nor snapshotted.
    assert.match(run.said, /cutting over from 10\.0\.28[^\n]*\n[^\n]* checking that no branch environment exists[^\n]*\n[^\n]* checking that the upgrade can run[^\n]*\n[^\n]* the object store is not the bundled one: none of it to snapshot\n[^\n]* past the point of no return[^\n]*\n[^\n]* upgrading, from the cut-over begun at [^\n]*\n[^\n]* no stargz-snapshotter daemon of alasio's on this machine serves the session image through FUSE passthrough: no layer to mount anew\n[^\n]* upgraded at \S+\n[^\n]* through\n$/u);
    assert.deepEqual([at.stopped(), at.configMaps()], [[], []]);
  } finally {
    at.remove();
  }
});

test("the cut-over stops the bundled object store past its point of no return, writers first, snapshots it, each volume's data linked, its size and its head kept, every other file copied, every directory of it root's to write, and starts it again, each part once its peers are ready, its compaction paused, before the upgrade and after it, once", () => {
  const at = machine();
  try {
    at.store();
    const before = Object.fromEntries(CLAIMS.map((claim) => [claim, tree(at.volume(claim))]));
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(at.ran(), ["check", "upgrade"]);
    assert.deepEqual(at.stopped(), STORE_PARTS);
    assert.deepEqual(at.started(), STARTED);
    // SeaweedFS 4.54 pulled onto the machine before the point of no return, as the release pins it.
    assert.deepEqual(at.pulled(), [STORE_IMAGE]);
    // Each claim's files as they were: each volume's data the very file the store keeps, every other file a copy.
    for (const claim of CLAIMS) {
      const files = join(at.snapshot, claim, "files");
      assert.deepEqual(tree(files), before[claim], claim);
      for (const [path, held] of Object.entries(before[claim] ?? {})) {
        if (held !== null) assert.equal(statSync(join(files, path)).ino === statSync(join(at.volume(claim), path)).ino, path.endsWith(".dat"), `${claim}/${path}`);
      }
    }
    assert.equal(existsSync(join(at.snapshot, "data-alasio-log-0")), false);
    assert.deepEqual(readFileSync(join(at.snapshot, VOLUME, "sizes"), "utf8").split("\n").filter(Boolean).sort(), ["neon_1.dat\t10000", "neon_2.dat\t3000", "neon_3.dat\t500"]);
    assert.deepEqual(tree(join(at.snapshot, VOLUME, "heads")), { "neon_1.dat": bytesOf(HEAD_BYTES, 1), "neon_2.dat": bytesOf(3000, 2), "neon_3.dat": bytesOf(500, 3) });
    for (const claim of [MASTER, FILER_STORE]) assert.equal(readFileSync(join(at.snapshot, claim, "sizes"), "utf8"), "", claim);
    // What the restore and the deletion read beside, each written mode 0700.
    assert.equal(readFileSync(join(at.snapshot, "image"), "utf8"), IMAGE);
    assert.deepEqual(readFileSync(join(at.snapshot, "counts"), "utf8").split("\n").filter(Boolean), STORE_PARTS.map((part) => `${part}\t1`));
    assert.deepEqual(readFileSync(join(at.snapshot, "claims"), "utf8").split("\n").filter(Boolean).map((line) => line.split("\t")[0]).sort(), [...CLAIMS].sort());
    assert.equal(readFileSync(join(at.snapshot, "floor"), "utf8"), "0\n");
    for (const name of ["restore.sh", "delete.sh", "pause.sh"]) assert.equal(statSync(join(at.snapshot, name)).mode & 0o777, 0o700, name);
    // Every directory of it, and OUT, written by its owner alone, the claims' own made 0777 among them, and searchable by the
    // configuration owner's group alone; no file it copied read by any other account; each volume's data, which it shares with
    // the store, as the store keeps it.
    for (const [path, held] of Object.entries({ "..": null, ...tree(at.snapshot) })) {
      const { mode, gid } = statSync(join(at.snapshot, path));
      if (held === null) {
        assert.deepEqual([mode & 0o077, gid], [0o010, process.getgid?.()], path);
      } else if (/(^|\/)files\/[^/]*\.dat$/u.test(path)) {
        assert.equal(mode & 0o777, 0o644, path);
      } else {
        assert.equal(mode & 0o007, 0, path);
      }
    }
    // The ConfigMap alasio status reads, made anew: the files the snapshot links, and what it copied, the volumes' indexes and
    // infos, the masters' log and the filers' store's dump; and, once the upgrade is through, from when the compaction is paused.
    assert.deepEqual(readFileSync(join(at.snapshot, "volumes"), "utf8").split("\n").filter(Boolean).sort(), [1, 2, 3].map((id) => join(at.snapshot, VOLUME, "files", `neon_${id}.dat`)));
    const taken = readFileSync(join(at.snapshot, "taken"), "utf8").trim();
    const keepUntil = new Date(Date.parse(taken) + 48 * 3600_000).toISOString().replace(/\.000Z$/u, "Z");
    const copied = 16 * (1 + 2 + 3) + [1, 2, 3].reduce((total, id) => total + `{"version":3,"id":${id}}`.length, 0) + 700 + 900;
    const [deleted, made, patched, ...more] = at.configMaps();
    assert.deepEqual([deleted, made, more], [
      `-n alasio delete configmap ${STORE_SNAPSHOT_CONFIGMAP} --ignore-not-found`,
      `-n alasio create configmap ${STORE_SNAPSHOT_CONFIGMAP} --from-literal=path=${at.snapshot} --from-literal=taken=${taken} --from-literal=keepUntil=${keepUntil} --from-literal=floorBytes=0 --from-literal=copiedBytes=${copied} --from-file=volumes=${join(at.snapshot, "volumes")}`,
      [],
    ]);
    assert.match(patched ?? "", new RegExp(`^-n alasio patch configmap ${STORE_SNAPSHOT_CONFIGMAP} --type merge -p \\{"data":\\{"vacuumPausedAt":"\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\dZ"\\}\\}$`, "u"));
    // The compaction paused once the store started again on 4.48, and again on 4.54, the upgrade's masters knowing nothing of it.
    assert.deepEqual(at.shell(), ["lock", "volume.vacuum.disable", "unlock", "lock", "volume.vacuum.disable", "unlock"]);
    assert.match(run.said, /checking that the upgrade can run[^\n]*\n[^\n]* checking that the object store can be snapshotted, to \S+\/object-store\n[^\n]* the object store's snapshot links 3 volumes' data and copies 26332 bytes, leaving \d+ free on \S+, of \d+\n[^\n]* pulling SeaweedFS 4\.54 onto this machine \(chrislusf\/seaweedfs:4\.54@sha256:[0-9a-f]{64}\), for the store's parts to start on it at once\n[^\n]* past the point of no return[^\n]*\n[^\n]* stopping the object store[^\n]*\n/u);
    assert.match(run.said, new RegExp(`(snapshotted the object store's data-alasio-seaweedfs-[a-z-]+-0, \\d volumes' data linked and \\d+ bytes copied, in \\d+ s, to \\S+\\n[^\\n]* ){3}the object store snapshotted, to \\S+: restore\\.sh --disaster-recovery there puts it back, its parts stopped; delete\\.sh may delete it from \\S+\\n[^\\n]* the object store started again, each part ready, on ${IMAGE.replaceAll(".", "\\.")}\\n[^\\n]* the object store's compaction paused, so its snapshot holds no more of the disk\\n[^\\n]* upgrading, from the cut-over[^\\n]*\\n[^\\n]* the object store's compaction paused on SeaweedFS 4\\.54, until its snapshot is deleted\\n`, "u"));
    // Once: a run again snapshots, stops and starts nothing, and pauses the compaction again, which a master started anew forgets.
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual([at.stopped(), at.started(), at.pulled()], [[], [], []]);
    assert.doesNotMatch(again.said, /snapshotted/u);
    assert.deepEqual(at.shell(), ["lock", "volume.vacuum.disable", "unlock"]);
  } finally {
    at.remove();
  }
});

test("the cut-over pulls onto the machine the SeaweedFS its release pins, and refuses one it cannot pull before its point of no return, stopping nothing", () => {
  const config = installConfigOf({}, { claude: false, target: "host" });
  assert.ok(Result.isSuccess(config));
  assert.equal(STORE_IMAGE, imageReference(config.success.objectStore.bundled.image));
  const at = machine();
  try {
    at.store();
    at.pullFails(true);
    const refused = at.cutOver();
    assert.notEqual(refused.code, 0);
    assert.match(refused.said, /FAILED: SeaweedFS 4\.54 \(chrislusf\/seaweedfs:4\.54@sha256:[0-9a-f]{64}\) could not be pulled onto this machine \(k3s crictl pull\), which the upgrade starts the object store's parts on: nothing is changed, and the cut-over run again pulls it again\n$/u);
    assert.deepEqual([at.marks(), at.stopped(), at.ran()], [[], [], ["check"]]);
  } finally {
    at.remove();
  }
});

test("the cut-over whose snapshot of a claim fails at any step, or is not whole, fails before it is renamed whole or said taken, and a run again snapshots it again", () => {
  const at = machine();
  try {
    at.store();
    // A file it cannot read, as of a copy that fails: set -e holds no step of a function its caller tests.
    chmodSync(join(at.volume(VOLUME), "neon_2.idx"), 0o000);
    const unread = at.cutOver();
    chmodSync(join(at.volume(VOLUME), "neon_2.idx"), 0o644);
    assert.notEqual(unread.code, 0);
    assert.match(unread.said, /FAILED: the claim data-alasio-seaweedfs-volume-0 could not be snapshotted whole from \S+, and its snapshot is not taken: the cut-over run again snapshots it again\n$/u);
    // Failed by the copy itself, which says why, the snapshot never checked.
    assert.match(unread.said, /cp: [^\n]*neon_2\.idx[^\n]*Permission denied/u);
    assert.doesNotMatch(unread.said, /the snapshot of /u);
    assert.equal(existsSync(join(at.snapshot, VOLUME)), false);
    assert.equal(existsSync(join(at.snapshot, "..", "object-store-snapshotted")), false);
    assert.deepEqual(at.configMaps(), []);
    // A copy that says it copied, and did not, leaving the index linked to the store's own: not whole.
    writeFileSync(join(at.bin, "cp"), `#!/bin/sh\ncase "$*" in *--remove-destination*neon_2.idx*) exit 0 ;; esac\nexec /bin/cp "$@"\n`, { mode: 0o755 });
    const linked = at.cutOver();
    assert.notEqual(linked.code, 0);
    assert.match(linked.said, /the snapshot of \S+\/neon_2\.idx is linked to it, not a copy\n[^\n]* FAILED: the claim data-alasio-seaweedfs-volume-0 could not be snapshotted whole/u);
    assert.equal(existsSync(join(at.snapshot, VOLUME)), false);
    rmSync(join(at.bin, "cp"));
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(tree(join(at.snapshot, VOLUME, "files")), tree(at.volume(VOLUME)));
  } finally {
    at.remove();
  }
});

test("the cut-over refuses an object store's volume it cannot snapshot, one on another filesystem than the snapshot, or a filesystem the snapshot would leave less free than the floor, before its point of no return, stopping nothing", () => {
  const at = machine();
  try {
    at.store();
    at.unkept(VOLUME);
    const unkept = at.cutOver();
    assert.notEqual(unkept.code, 0);
    assert.match(unkept.said, /FAILED: the claim data-alasio-seaweedfs-volume-0 is kept in no directory of this machine/u);
    assert.deepEqual([at.marks(), at.stopped()], [[], []]);
    at.store();
    // The claims on a filesystem of their own.
    writeFileSync(join(at.bin, "df"), df(FLOOR_BYTES * 2, "/mnt/claims"), { mode: 0o755 });
    const elsewhere = at.cutOver();
    assert.notEqual(elsewhere.code, 0);
    assert.match(elsewhere.said, /FAILED: the claim data-alasio-seaweedfs-[a-z-]+-0 is kept on \/mnt\/claims, and \S+ on \/, where its volumes cannot be hard-linked: give STORE_SNAPSHOT a directory on \/mnt\/claims\n$/u);
    assert.deepEqual([at.marks(), at.stopped()], [[], []]);
    // 10 MB free, which the snapshot's copies, a tenth more with them, would leave under a floor of 9.999 MB.
    writeFileSync(join(at.bin, "df"), df(10_000_000), { mode: 0o755 });
    const short = at.cutOver(undefined, { STORE_FLOOR_BYTES: "9999000" });
    assert.notEqual(short.code, 0);
    assert.match(short.said, /FAILED: the snapshot of the object store copies 28965 bytes with a tenth more, which would leave 9971035 of the 10000000 free on \/, under the 9999000 kept free \(STORE_FLOOR_BYTES\): make room there\n$/u);
    assert.deepEqual([at.marks(), at.stopped()], [[], []]);
    // The floor kept unless told otherwise, 60 GiB: refused a byte short of it, taken with room.
    // The snapshot's copies: the volumes' indexes and infos, the masters' log, the filers' store's dump and each volume's head, a tenth more.
    const needed = 28_965;
    writeFileSync(join(at.bin, "df"), df(FLOOR_BYTES + needed - 1), { mode: 0o755 });
    const unfloored = at.cutOver(undefined, { STORE_FLOOR_BYTES: "" });
    assert.match(unfloored.said, new RegExp(`FAILED: the snapshot of the object store [^\\n]* under the ${FLOOR_BYTES} kept free`, "u"));
    writeFileSync(join(at.bin, "df"), df(FLOOR_BYTES + needed), { mode: 0o755 });
    const floored = at.cutOver("before-the-point-of-no-return", { STORE_FLOOR_BYTES: "" });
    assert.match(floored.said, new RegExp(`leaving ${FLOOR_BYTES} free on /, of ${FLOOR_BYTES + needed}\\n[^\\n]* pulling SeaweedFS 4\\.54[^\\n]*\\n[^\\n]* FAILED: a failure injected before the point of no return\\n$`, "u"));
    assert.deepEqual([at.marks(), at.stopped()], [[], []]);
  } finally {
    at.remove();
  }
});

test("the cut-over whose object store's part is not ready again fails, and a run again starts it again, snapshotting nothing again; an upgrade failing leaves the store running as its StatefulSets say, which it says, with its snapshot", () => {
  const at = machine();
  try {
    at.store();
    at.unready("alasio-seaweedfs-master");
    const unready = at.cutOver();
    assert.notEqual(unready.code, 0);
    assert.match(unready.said, /FAILED: the object store's alasio-seaweedfs-master was not ready within 600 s of its start \(kubectl -n alasio describe statefulset alasio-seaweedfs-master\): the cut-over run again starts it\n$/u);
    assert.deepEqual([at.ran(), at.stopped(), at.started()], [["check"], STORE_PARTS, STARTED.slice(0, 2)]);
    assert.deepEqual(at.replicas(), STORE_PARTS.map((part) => `${part}\t1`));
    at.unready();
    at.upgradeFails(true);
    const failed = at.cutOver();
    assert.notEqual(failed.code, 0);
    assert.ok(failed.said.endsWith(`FAILED: the upgrade failed (upgrade.log), the object store running as its StatefulSets say, its masters on ${IMAGE}, its snapshot kept in ${at.snapshot}: the cut-over run again goes on with it\n`), failed.said);
    assert.doesNotMatch(failed.said, /snapshotted/u);
    assert.deepEqual([at.ran(), at.stopped(), at.started()], [["upgrade"], [], STARTED]);
    at.upgradeFails(false);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual([at.ran(), at.stopped(), at.started()], [["upgrade"], [], STARTED]);
    // The compaction that cannot be paused once the upgrade is through fails the run, which a run again pauses.
    at.shellFails(true);
    const unpaused = at.cutOver();
    assert.notEqual(unpaused.code, 0);
    assert.match(unpaused.said, /the store's shell did not pause its compaction \(volume\.vacuum\.disable\)\n[^\n]* FAILED: the object store's compaction could not be paused on SeaweedFS 4\.54: the cut-over run again pauses it\n$/u);
  } finally {
    at.remove();
  }
});

test("the snapshot's restore refuses unless told it is a disaster's recovery, while a part of the store is not stopped or runs, or as a symbolic link is in either tree, changing nothing; then stops Neon's writers and puts each claim back as it was snapshotted, saying it put back the store alone, and how Neon and workspace storage recover", () => {
  const at = machine();
  try {
    at.store();
    const before = Object.fromEntries(CLAIMS.map((claim) => [claim, tree(at.volume(claim))]));
    const modesBefore = Object.fromEntries(CLAIMS.map((claim) => [claim, modes(at.volume(claim))]));
    assert.equal(at.cutOver().code, 0);
    at.stopped();
    const volume = at.volume(VOLUME);
    // What SeaweedFS 4.54 does to the volumes after. It appends to a volume's data, and to its index.
    appendFileSync(join(volume, "neon_1.dat"), bytesOf(4000, 50));
    appendFileSync(join(volume, "neon_1.idx"), bytesOf(16, 51));
    // It writes a volume's superblock, as its replication is configured.
    const superblock = openSync(join(volume, "neon_2.dat"), "r+");
    writeSync(superblock, Buffer.from([3, 1]), 0, 2, 0);
    closeSync(superblock);
    // It compacts a volume, writing it anew and renaming it over the old one.
    writeFileSync(join(volume, "neon_3.cpd"), bytesOf(200, 60));
    renameSync(join(volume, "neon_3.cpd"), join(volume, "neon_3.dat"));
    writeFileSync(join(volume, "neon_3.idx"), bytesOf(8, 61));
    // It removes a file, and makes a volume the masters as they were know nothing of.
    rmSync(join(volume, "neon_2.idx"));
    writeFileSync(join(volume, "neon_4.dat"), bytesOf(100, 70));
    writeFileSync(join(volume, "neon_4.idx"), bytesOf(16, 71));
    mkdirSync(join(volume, "made"));
    writeFileSync(join(volume, "made", "since"), "4.54");
    // Its masters and its filers' store write their own state, a directory of it removed.
    rmSync(join(at.volume(MASTER), "m"), { recursive: true });
    writeFileSync(join(at.volume(FILER_STORE), "dump.rdb"), bytesOf(800, 80));
    const changed = Object.fromEntries(CLAIMS.map((claim) => [claim, tree(at.volume(claim))]));
    for (const claim of CLAIMS) assert.notDeepEqual(changed[claim], before[claim], claim);
    const unchanged = (said: string) => {
      for (const claim of CLAIMS) assert.deepEqual(tree(at.volume(claim)), changed[claim], `${claim}: ${said}`);
      assert.deepEqual(at.stopped(), [], said);
    };
    // Not told it is a disaster's recovery.
    const untold = at.restore();
    assert.notEqual(untold.code, 0);
    assert.match(untold.said, /FAILED: this puts back the object store alone, as it was before its upgrade \(\S+\), dropping all it took since: Neon's safekeepers and pageservers, and workspace storage's metadata, would be ahead of it[^\n]*; run it as \S+\/restore\.sh --disaster-recovery where that is what the store's loss calls for\n$/u);
    unchanged(untold.said);
    // A part of the store not stopped, its StatefulSet at its count.
    const counted = at.restore("--disaster-recovery");
    assert.notEqual(counted.code, 0);
    assert.match(counted.said, /FAILED: the object store's alasio-seaweedfs-filer is at 1 replicas: stop each of its parts first/u);
    unchanged(counted.said);
    // Each at none, but a pod of one runs still.
    at.stop(STORE_PARTS);
    at.running("alasio-seaweedfs-volume-0");
    const refused = at.restore("--disaster-recovery");
    assert.notEqual(refused.code, 0);
    assert.match(refused.said, /FAILED: the object store runs \(pod\/alasio-seaweedfs-volume-0 \): wait until none of its parts' pods is left/u);
    unchanged(refused.said);
    at.running();
    // A symbolic link in a claim's directory, or in its snapshot, which it would write through.
    for (const link of [join(volume, "neon_9.dat"), join(at.snapshot, VOLUME, "heads", "neon_9.dat")]) {
      symlinkSync("/etc/hostname", link);
      const linked = at.restore("--disaster-recovery");
      rmSync(link);
      assert.notEqual(linked.code, 0);
      assert.match(linked.said, /FAILED: the claim data-alasio-seaweedfs-volume-0's snapshot \(\S+\) or its directory \(\S+\) holds a symbolic link, which the restore would write through: nothing is changed\n$/u);
      unchanged(linked.said);
    }
    const restored = at.restore("--disaster-recovery");
    assert.equal(restored.code, 0, restored.said);
    for (const claim of CLAIMS) assert.deepEqual(tree(at.volume(claim)), before[claim], claim);
    // Each file and directory with the mode, owner and group it had, not the snapshot's own, which kept them from other accounts.
    for (const claim of CLAIMS) assert.deepEqual(modes(at.volume(claim)), modesBefore[claim], claim);
    // Each volume's data the snapshot's file again, as linked.
    for (const id of [1, 2, 3]) assert.equal(statSync(join(volume, `neon_${id}.dat`)).ino, statSync(join(at.snapshot, VOLUME, "files", `neon_${id}.dat`)).ino, `neon_${id}.dat`);
    // Neon's writers stopped first, their counts kept.
    assert.deepEqual(at.stopped(), NEON_WRITERS);
    assert.equal(readFileSync(join(at.snapshot, "neon-counts"), "utf8"), NEON_WRITERS.map((part) => `${part}\t1\n`).join(""));
    const said = restored.said;
    assert.ok(said.includes(`the object store restored as it was snapshotted, ${readFileSync(join(at.snapshot, "taken"), "utf8").trim()}, and it alone: start it on ${IMAGE}, as 10.0.28 ran it`), said);
    assert.ok(said.includes("its masters, started anew, compact it again"), said);
    assert.ok(said.includes("Neon's safekeepers and pageservers are stopped (alasio-neon-safekeeper=1 alasio-neon-pageserver=1 ): what they hold is ahead of the store, so recover Neon's databases from their newest dump"), said);
    assert.ok(said.includes("workspace storage's metadata, in its Valkey, is ahead of the store too: load its newest JuiceFS dump"), said);
  } finally {
    at.remove();
  }
});

test("the snapshot's deletion refuses until it has been kept 48 hours, but told --under-floor while its disk is under the floor and the store is ready, or as its ConfigMap names another; then resumes the compaction, deletes it, and its ConfigMap last, and nothing of the store's", () => {
  const at = machine();
  try {
    at.store();
    assert.equal(at.cutOver(undefined, { STORE_FLOOR_BYTES: "5000000" }).code, 0);
    at.configMaps();
    at.shell();
    const kept = () => {
      assert.ok(existsSync(join(at.snapshot, VOLUME, "files", "neon_1.dat")));
      assert.deepEqual([at.configMaps(), at.shell()], [[], []]);
    };
    const early = at.deleteSnapshot();
    assert.notEqual(early.code, 0);
    assert.match(early.said, /FAILED: the snapshot \S+ is kept until \S+, for the store to be seen well on SeaweedFS 4\.54 first: run this again then, or sooner as \S+\/delete\.sh --under-floor, which deletes it only while its disk has less than 5000000 free and every part of the store is ready\n$/u);
    kept();
    // Told --under-floor: refused while its disk has room above the floor, and while a part of the store is not ready.
    writeFileSync(join(at.bin, "df"), df(5_000_000), { mode: 0o755 });
    const roomy = at.deleteSnapshot("--under-floor");
    assert.notEqual(roomy.code, 0);
    assert.match(roomy.said, /FAILED: --under-floor, but its disk has 5000000 free, not under the floor of 5000000: it is kept until \S+\n$/u);
    kept();
    writeFileSync(join(at.bin, "df"), df(4_999_999), { mode: 0o755 });
    at.unready("alasio-seaweedfs-volume");
    const unready = at.deleteSnapshot("--under-floor");
    assert.notEqual(unready.code, 0);
    assert.match(unready.said, /alasio-seaweedfs-volume has 1\/ of its replicas ready\nFAILED: --under-floor, but the object store is not ready, which its snapshot may yet be needed for: it is kept\n$/u);
    kept();
    at.unready();
    // Its ConfigMap naming another snapshot.
    at.named("/elsewhere/object-store");
    const other = at.deleteSnapshot("--under-floor");
    assert.notEqual(other.code, 0);
    assert.match(other.said, /FAILED: the ConfigMap alasio-object-store-snapshot names the snapshot \/elsewhere\/object-store, not \S+: nothing is deleted\n$/u);
    kept();
    at.named(at.snapshot);
    // The compaction not resumed, as the store does not answer: kept.
    at.shellFails(true);
    const unanswered = at.deleteSnapshot("--under-floor");
    assert.notEqual(unanswered.code, 0);
    assert.match(unanswered.said, /FAILED: the object store's compaction could not be resumed \(volume\.vacuum\.enable, in weed shell\), so the snapshot is kept: run this again once the store answers\n$/u);
    assert.ok(existsSync(join(at.snapshot, VOLUME, "files", "neon_1.dat")));
    assert.deepEqual(at.configMaps(), []);
    at.shell();
    at.shellFails(false);
    const deleted = at.deleteSnapshot("--under-floor");
    assert.equal(deleted.code, 0, deleted.said);
    assert.equal(existsSync(at.snapshot), false);
    assert.deepEqual([at.shell(), at.configMaps()], [["lock", "volume.vacuum.enable", "unlock"], [`-n alasio delete configmap ${STORE_SNAPSHOT_CONFIGMAP} --ignore-not-found`]]);
    assert.deepEqual(readFileSync(join(at.volume(VOLUME), "neon_1.dat")), bytesOf(10_000, 1));
  } finally {
    at.remove();
  }
});

test("the snapshot's deletion, once it has been kept 48 hours, needs no word of the floor; and deletes the snapshot before its ConfigMap, which names it while it is there", () => {
  for (const configMapFails of [false, true]) {
    const at = machine();
    try {
      at.store();
      assert.equal(at.cutOver().code, 0);
      at.configMaps();
      // Taken 47 hours ago, refused still; 49 hours ago, deleted.
      const ago = (hours: number) => writeFileSync(join(at.snapshot, "taken"), `${new Date(Date.now() - hours * 3600_000).toISOString()}\n`);
      ago(47);
      assert.notEqual(at.deleteSnapshot().code, 0);
      ago(49);
      at.configMapsFail(configMapFails);
      const deleted = at.deleteSnapshot();
      assert.equal(existsSync(at.snapshot), false);
      if (configMapFails) {
        assert.notEqual(deleted.code, 0);
        assert.match(deleted.said, /FAILED: the snapshot \S+ is deleted, but its ConfigMap alasio-object-store-snapshot could not be: delete it \(kubectl -n alasio delete configmap alasio-object-store-snapshot\)\n$/u);
        assert.deepEqual(at.configMaps(), []);
      } else {
        assert.equal(deleted.code, 0, deleted.said);
        assert.deepEqual(at.configMaps(), [`-n alasio delete configmap ${STORE_SNAPSHOT_CONFIGMAP} --ignore-not-found`]);
      }
    } finally {
      at.remove();
    }
  }
});

test("the snapshot's pause, for a master that restarted and forgot the compaction's pause, pauses it again and tells the ConfigMap from when; failing as the store does not answer", () => {
  const at = machine();
  try {
    at.store();
    assert.equal(at.cutOver().code, 0);
    at.shell();
    at.configMaps();
    const paused = at.pause();
    assert.equal(paused.code, 0, paused.said);
    assert.match(paused.said, /^the object store's compaction paused again, until its snapshot \S+ is deleted\n$/u);
    assert.deepEqual(at.shell(), ["lock", "volume.vacuum.disable", "unlock"]);
    const [patched, ...more] = at.configMaps();
    assert.deepEqual(more, []);
    assert.match(patched ?? "", new RegExp(`^-n alasio patch configmap ${STORE_SNAPSHOT_CONFIGMAP} --type merge -p \\{"data":\\{"vacuumPausedAt":"\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\dZ"\\}\\}$`, "u"));
    at.shellFails(true);
    const unanswered = at.pause();
    assert.notEqual(unanswered.code, 0);
    assert.match(unanswered.said, /the store's shell did not pause its compaction \(volume\.vacuum\.disable\)\nFAILED: the object store's compaction could not be paused: run this again once the store answers\n$/u);
    assert.deepEqual(at.configMaps(), []);
  } finally {
    at.remove();
  }
});

test("the snapshot's restore suspends the CronJobs that make the dumps its recovery reads, ending a Job of theirs that runs, before it stops Neon; keeps Neon's counts whole or not at all; and says how to resume the CronJobs", () => {
  assert.equal(/^DUMP_WRITERS="([^"]*)"$/mu.exec(readFileSync(SCRIPT, "utf8"))?.[1], `${neonName("backup")} ${componentName("juicefs-dump")}`);
  const at = machine();
  try {
    at.store();
    assert.equal(at.cutOver().code, 0);
    at.stop(STORE_PARTS);
    at.stopped();
    at.changes();
    // A count of Neon's it cannot read, the second: nothing of the store changed, no count kept, none in part.
    at.unreadable("alasio-neon-pageserver");
    const unread = at.restore("--disaster-recovery");
    assert.notEqual(unread.code, 0);
    assert.match(unread.said, /FAILED: Neon's alasio-neon-pageserver could not be read: nothing of the store is changed\nthe CronJobs that make the dumps the recovery reads are suspended still \(alasio-neon-backup alasio-juicefs-dump\)/u);
    assert.equal(existsSync(join(at.snapshot, "neon-counts")), false);
    assert.deepEqual(at.stopped(), []);
    at.changes();
    at.unreadable();
    at.active("alasio-neon-backup", ["alasio-neon-backup-29400000"]);
    const restored = at.restore("--disaster-recovery");
    assert.equal(restored.code, 0, restored.said);
    const suspend = (job: string) => `-n alasio patch cronjob ${job} --type merge -p {"spec":{"suspend":true}}`;
    assert.deepEqual(at.changes(), [
      suspend("alasio-neon-backup"),
      "-n alasio delete job alasio-neon-backup-29400000 --cascade=foreground --wait",
      suspend("alasio-juicefs-dump"),
      ...NEON_WRITERS.map((part) => `-n alasio scale statefulset ${part} --replicas=0`),
    ]);
    assert.equal(readFileSync(join(at.snapshot, "neon-counts"), "utf8"), NEON_WRITERS.map((part) => `${part}\t1\n`).join(""));
    assert.ok(restored.said.includes(`The CronJobs that make those dumps (alasio-neon-backup alasio-juicefs-dump) are suspended, so none replaces what the recovery reads: once it is through, resume each (kubectl -n alasio patch cronjob <name> --type merge -p '{"spec":{"suspend":false}}')`), restored.said);
  } finally {
    at.remove();
  }
});

test("the cut-over snapshots the store only where the upgrade changes the SeaweedFS its masters run, unless told always or never", () => {
  for (const [when, image, snapshotted] of [["", STORE_IMAGE, false], ["always", STORE_IMAGE, true], ["never", IMAGE, false], ["", IMAGE, true]] as const) {
    const at = machine();
    try {
      at.store();
      at.masterImage(image);
      const run = at.cutOver(undefined, when === "" ? {} : { STORE_SNAPSHOT_WHEN: when });
      assert.equal(run.code, 0, run.said);
      assert.equal(existsSync(join(at.snapshot, VOLUME)), snapshotted, `${when} ${image}`);
      assert.deepEqual(at.stopped(), snapshotted ? STORE_PARTS : [], `${when} ${image}`);
      assert.deepEqual(at.pulled(), snapshotted ? [STORE_IMAGE] : [], `${when} ${image}`);
      if (!snapshotted) {
        assert.match(run.said, when === "never" ? /the object store is told not to be snapshotted \(STORE_SNAPSHOT_WHEN=never\)\n/u : /the object store runs SeaweedFS 4\.54 already, as this release does: none of it to snapshot \(STORE_SNAPSHOT_WHEN=always snapshots it all the same\)\n/u);
        assert.deepEqual([at.shell(), at.configMaps()], [[], []]);
      }
    } finally {
      at.remove();
    }
  }
  const refused = machine();
  try {
    refused.store();
    const run = refused.cutOver(undefined, { STORE_SNAPSHOT_WHEN: "sometimes" });
    assert.match(run.said, /FAILED: STORE_SNAPSHOT_WHEN is 'sometimes', none of changed, always and never\n$/u);
  } finally {
    refused.remove();
  }
});

test("the cut-over pauses the store's compaction as soon as the upgrade has rolled its masters, ready, while the upgrade runs on", () => {
  const at = machine();
  try {
    at.store();
    at.shell();
    // An upgrade that rolls the masters onto this release's SeaweedFS, and waits, ten seconds at most, for the compaction's pause.
    const upgrade = `sleep 1.5; printf '%s' '${STORE_IMAGE}' >'${at.masterImageFile}'; echo second >'${at.masterRevisionFile}'; for i in $(seq 100); do [ "$(grep -c vacuum.disable '${at.shellFile}')" -ge 2 ] && echo paused-as-it-runs >>'${join(at.snapshot, "..", "..", "ran")}' && exit 0; sleep 0.1; done`;
    const run = at.cutOver(undefined, { UPGRADE: upgrade, POLL_SECONDS: "1" });
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(at.ran(), ["check", "paused-as-it-runs"]);
    assert.match(run.said, /upgrading, from the cut-over[^\n]*\n[^\n]* the object store's compaction paused on SeaweedFS 4\.54 as the upgrade rolled its masters, while it runs on\n[^\n]* the object store's compaction paused on SeaweedFS 4\.54, until its snapshot is deleted\n/u);
    // Paused three times: as the snapshot was taken, then, the ConfigMap told, as the masters rolled and once the upgrade was through.
    assert.equal(at.shell().filter((line) => line === "volume.vacuum.disable").length, 3);
    assert.equal(at.configMaps().filter((line) => line.includes("vacuumPausedAt")).length, 2);
  } finally {
    at.remove();
  }
});

test("the cut-over whose upgrade ends as the masters' compaction is being paused lets that pause end, said, before it goes on", () => {
  const at = machine();
  try {
    at.store();
    at.shell();
    // An upgrade that rolls the masters once the watch beside it has read the revision they run, and ends as soon as the
    // watch is telling the ConfigMap of its pause, which the API server holds a second: the cut-over ends the watch in
    // the middle of its pause.
    const upgrade = `: >'${at.patchHoldFile}'; sleep 1.5; printf '%s' '${STORE_IMAGE}' >'${at.masterImageFile}'; echo second >'${at.masterRevisionFile}'; for i in $(seq 200); do [ -d '${at.patchHeldDirectory}' ] && exit 0; sleep 0.05; done; exit 1`;
    const run = at.cutOver(undefined, { UPGRADE: upgrade, POLL_SECONDS: "1" });
    assert.equal(run.code, 0, run.said);
    // The pause the watch began, ended and said before the cut-over goes on to pause it again once the upgrade is through.
    assert.match(run.said, /upgrading, from the cut-over[^\n]*\n[^\n]* the object store's compaction paused on SeaweedFS 4\.54 as the upgrade rolled its masters, while it runs on\n[^\n]* the object store's compaction paused on SeaweedFS 4\.54, until its snapshot is deleted\n/u);
    assert.equal(at.shell().filter((line) => line === "volume.vacuum.disable").length, 3);
    assert.equal(at.configMaps().filter((line) => line.includes("vacuumPausedAt")).length, 2);
  } finally {
    at.remove();
  }
});

test("the cut-over whose watch of the masters meets a store's shell that does not answer gives it up within its bound, there and in the gateway's container, says so, and goes on past the upgrade", async () => {
  const at = machine();
  try {
    at.store();
    at.shell();
    // An upgrade that rolls the masters, and ends as soon as the watch beside it is waiting on a shell that answers nothing.
    const upgrade = `: >'${at.shellHangFile}'; sleep 1.5; printf '%s' '${STORE_IMAGE}' >'${at.masterImageFile}'; echo second >'${at.masterRevisionFile}'; for i in $(seq 200); do [ -d '${at.shellHungDirectory}' ] && exit 0; sleep 0.05; done; exit 1`;
    const began = Date.now();
    const run = at.cutOver(undefined, { UPGRADE: upgrade, POLL_SECONDS: "1", STORE_SHELL_SECONDS: "2" });
    assert.equal(run.code, 0, run.said);
    // Its shell given up after 2 s, not the minute it would wait.
    assert.ok(Date.now() - began < 20_000, `the cut-over took ${Date.now() - began} ms`);
    assert.match(run.said, /upgrading, from the cut-over[^\n]*\n[^\n]* the object store's compaction is not paused yet as the upgrade rolled its masters: the store's shell did not answer within 2 s \(volume\.vacuum\.disable\), as its lock may be held by another shell; it is paused once the upgrade is through, if not before\n[^\n]* the object store's compaction paused on SeaweedFS 4\.54, until its snapshot is deleted\n/u);
    // The lock let go, the shell given up runs nothing late, as it would were it given up here alone: paused as the
    // snapshot was taken and once the upgrade was through, the ConfigMap told of the second alone.
    rmSync(at.shellHangFile, { force: true });
    await new Promise((resolve) => setTimeout(resolve, 2_000));
    assert.equal(at.shell().filter((line) => line === "volume.vacuum.disable").length, 2);
    assert.equal(at.configMaps().filter((line) => line.includes("vacuumPausedAt")).length, 1);
  } finally {
    at.remove();
  }
});

test("the cut-over says, on the terminal and in its log, each way its watch of the masters failed to pause the compaction, once each", () => {
  const at = machine();
  try {
    at.store();
    at.shell();
    // An upgrade that rolls the masters while the store's shell fails, for some looks of the watch, then lets it answer.
    const upgrade = `: >'${at.shellFailsFile}'; sleep 1.5; printf '%s' '${STORE_IMAGE}' >'${at.masterImageFile}'; echo second >'${at.masterRevisionFile}'; sleep 3.5; rm -f '${at.shellFailsFile}'`;
    const run = at.cutOver(undefined, { UPGRADE: upgrade, POLL_SECONDS: "1" });
    assert.equal(run.code, 0, run.said);
    const failed = "the object store's compaction is not paused yet as the upgrade rolled its masters: the store's shell did not pause its compaction (volume.vacuum.disable); it is paused once the upgrade is through, if not before\n";
    for (const said of [run.said, readFileSync(join(at.out, "events.log"), "utf8")]) {
      assert.equal(said.split(failed).length - 1, 1, said);
      assert.match(said, /the object store's compaction paused on SeaweedFS 4\.54, until its snapshot is deleted\n/u);
    }
  } finally {
    at.remove();
  }
});

test("the cut-over whose listing of the store's claims fails once the upgrade is through stops there, saying so, and pauses the compaction when run again", () => {
  const at = machine();
  try {
    at.store();
    // An upgrade after which the API server, its k3s restarted, does not list the claims.
    const failed = at.cutOver(undefined, { UPGRADE: `echo upgrade >>'${join(at.snapshot, "..", "..", "ran")}'; : >'${at.claimsFailFile}'` });
    assert.notEqual(failed.code, 0, failed.said);
    assert.match(failed.said, /FAILED: the claims of alasio could not be listed, so the object store's cannot be snapshotted\n$/u);
    assert.doesNotMatch(failed.said, /compaction paused on SeaweedFS 4\.54, until its snapshot is deleted|through\n/u);
    assert.deepEqual(at.marks(), ["point-of-no-return", "upgraded"]);
    rmSync(at.claimsFailFile);
    at.shell();
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.match(again.said, /^[^\n]* the object store's compaction paused on SeaweedFS 4\.54, until its snapshot is deleted\n/u);
    assert.deepEqual(at.shell().filter((line) => line === "volume.vacuum.disable"), ["volume.vacuum.disable"]);
  } finally {
    at.remove();
  }
});

test("the cut-over keeps the snapshot searchable by the owner's group only where it is the owner's alone; root's alone where another account is of it", () => {
  const at = machine();
  try {
    at.store();
    at.sharedGroup();
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.match(run.said, /the group of \S+'s owner is another account's too, so the snapshot is root's alone: alasio status cannot read what of the disk it holds\n/u);
    for (const [path, held] of Object.entries({ "..": null, ...tree(at.snapshot) })) {
      const { mode } = statSync(join(at.snapshot, path));
      if (held === null) assert.equal(mode & 0o077, 0, path);
      else if (!/(^|\/)files\/[^/]*\.dat$/u.test(path)) assert.equal(mode & 0o077, 0, path);
    }
  } finally {
    at.remove();
  }
});

test("the snapshot's restore that fails once it has suspended the dumps' CronJobs says they are suspended still, and how to resume them", () => {
  const at = machine();
  try {
    at.store();
    assert.equal(at.cutOver().code, 0);
    at.stop(STORE_PARTS);
    at.scaleFails("alasio-neon-pageserver");
    const failed = at.restore("--disaster-recovery");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /FAILED: Neon's alasio-neon-pageserver could not be stopped: nothing of the store is changed\nthe CronJobs that make the dumps the recovery reads are suspended still \(alasio-neon-backup alasio-juicefs-dump\): once the store is restored and Neon and workspace storage recovered, resume each \(kubectl -n alasio patch cronjob <name> --type merge -p '\{"spec":\{"suspend":false\}\}'\)\n$/u);
    // One refused before it suspends any says nothing of them.
    at.scaleFails();
    const untold = at.restore();
    assert.doesNotMatch(untold.said, /suspended still/u);
  } finally {
    at.remove();
  }
});

test("the cut-over refuses an OUT holding another cut-over's record, as one kept from the cut-over before, before anything, its record left as it is", () => {
  for (const [kept, said] of [
    // An earlier cut-over's, whose script named none: every step of it marked done.
    [{ "point-of-no-return": "2026-11-28T10:00:00Z\n", upgraded: "2026-11-28T10:05:00Z\n", remounted: "2026-11-28T10:06:00Z\n" }, /FAILED: \S+\/out holds the record of another cut-over, which says not whose \(point-of-no-return there\): give this one an OUT of its own\n$/u],
    // A later one's, which names itself.
    [{ "cut-over": "the cut-over from 10.0.29\n", "point-of-no-return": "2026-12-09T10:00:00Z\n" }, /FAILED: \S+\/out holds the record of the cut-over from 10\.0\.29, not of the cut-over from 10\.0\.28: give this one an OUT of its own\n$/u],
  ] as const) {
    const at = machine();
    try {
      mkdirSync(at.out);
      for (const [name, content] of Object.entries(kept)) writeFileSync(join(at.out, name), content);
      const refused = at.cutOver();
      assert.notEqual(refused.code, 0, refused.said);
      assert.match(refused.said, said);
      assert.deepEqual(at.ran(), []);
      assert.deepEqual(readdirSync(at.out).sort(), Object.keys(kept).sort());
    } finally {
      at.remove();
    }
  }
  // Its own record, which a run again reads, as it says whose it is.
  const at = machine();
  try {
    assert.equal(at.cutOver("after-the-upgrade").code, 1);
    assert.equal(readFileSync(join(at.out, "cut-over"), "utf8"), "the cut-over from 10.0.28\n");
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(at.ran(), ["check", "upgrade"]);
  } finally {
    at.remove();
  }
});

test("the cut-over's list of what it keeps in OUT names everything it writes there, so that no record of another's is taken for its own", () => {
  const script = readFileSync(SCRIPT, "utf8");
  const listed = /^RECORDS="([^"]*)"$/mu.exec(script)?.[1]?.split(/\s+/u).filter(Boolean) ?? [];
  // Every name the script puts after $OUT/, but its log, which anything may have begun, and OUT itself.
  const written = [...new Set([...script.matchAll(/\$OUT\/([A-Za-z0-9._-]+)/gu)].map(([, name]) => name ?? ""))].filter((name) => name !== "events.log").sort();
  assert.ok(written.length > 10, written.join(", "));
  assert.deepEqual(written.filter((name) => !listed.includes(name)), []);
  // As an aborted run of an earlier candidate of this script leaves one: a remount begun, none of the step markers.
  const at = machine();
  try {
    mkdirSync(at.out);
    writeFileSync(join(at.out, "manager-before"), "4242 99\n");
    const refused = at.cutOver();
    assert.notEqual(refused.code, 0, refused.said);
    assert.match(refused.said, /FAILED: \S+\/out holds the record of another cut-over, which says not whose \(manager-before there\): give this one an OUT of its own\n$/u);
    assert.deepEqual(at.ran(), []);
  } finally {
    at.remove();
  }
});

test("the cut-over refuses a branch environment before it changes anything, naming each to delete, and no namespace that is no branch's own", () => {
  const at = machine();
  try {
    at.namespaces("alasio-branch-one\tone\nalasio-branch-two\ttwo\nalasio-sessions\tone\nother\t\n");
    const refused = at.cutOver();
    assert.notEqual(refused.code, 0);
    assert.match(refused.said, /FAILED: alasio upgrades main alone, and the branch environments 10\.0\.28 made [^\n]*\(alasio branch delete one, alasio branch delete two\)/u);
    assert.deepEqual([at.ran(), at.marks()], [[], []]);
    // A namespace labelled for a branch that is not that branch's own is no branch environment.
    at.namespaces("alasio-sessions\tone\n");
    assert.equal(at.cutOver().code, 0);
  } finally {
    at.remove();
  }
});

test("the cut-over failing before its point of no return leaves none, and a run again starts over", () => {
  const at = machine();
  try {
    const failed = at.cutOver("before-the-point-of-no-return");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /checking that the upgrade can run[^\n]*\n[^\n]* the object store is not the bundled one[^\n]*\n[^\n]* FAILED: a failure injected before the point of no return\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check"], []]);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.match(again.said, /checking that no branch environment exists/u);
    assert.deepEqual([at.ran(), at.marks()], [["check", "upgrade"], ["point-of-no-return", "upgraded"]]);
  } finally {
    at.remove();
  }
});

test("the cut-over failing past its point of no return, or in its upgrade, goes on with the upgrade when run again, checking nothing again", () => {
  const at = machine();
  try {
    const failed = at.cutOver("past-the-point-of-no-return");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /FAILED: a failure injected past the point of no return, before the upgrade\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check"], ["point-of-no-return"]]);
    at.upgradeFails(true);
    const broken = at.cutOver();
    assert.notEqual(broken.code, 0);
    assert.match(broken.said, /FAILED: the upgrade failed \(upgrade\.log\): the cut-over run again goes on with it\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["upgrade"], ["point-of-no-return"]]);
    at.upgradeFails(false);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.doesNotMatch(again.said, /checking that/u);
    assert.deepEqual([at.ran(), at.marks()], [["upgrade"], ["point-of-no-return", "upgraded"]]);
  } finally {
    at.remove();
  }
});

test("the cut-over failing once its upgrade is through goes on with what follows the upgrade alone when run again", () => {
  const at = machine();
  try {
    const failed = at.cutOver("after-the-upgrade");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /FAILED: a failure injected once the upgrade was through\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check", "upgrade"], ["point-of-no-return", "upgraded"]]);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.doesNotMatch(again.said, /checking that|upgrading, from the cut-over/u);
    assert.match(again.said, /^[^\n]* no stargz-snapshotter daemon of alasio's on this machine serves[^\n]*\n[^\n]* upgraded at \S+\n[^\n]* through\n$/u);
    assert.deepEqual(at.ran(), []);
  } finally {
    at.remove();
  }
});

test("the cut-over refuses to run without what it needs, or a cluster to reach, before it changes anything", () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-cut-over-"));
  try {
    const run = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { PATH: "/usr/bin:/bin" } });
    assert.notEqual(run.status, 0);
    assert.match(run.stderr, /UPGRADE: the upgrade of the release/u);
    const unchecked = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { PATH: "/usr/bin:/bin", UPGRADE: "true" } });
    assert.notEqual(unchecked.status, 0);
    assert.match(unchecked.stderr, /UPGRADE_CHECK: a command proving UPGRADE can run/u);
    const needs = { PATH: pathOf(join(root, "bin")), OUT: join(root, "out"), UPGRADE: "true", UPGRADE_CHECK: "true" };
    const unconfigured = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: needs });
    assert.notEqual(unconfigured.status, 0);
    assert.match(unconfigured.stderr, /CONFIG: the file of the configuration/u);
    // A kubectl that reaches no cluster.
    mkdirSync(join(root, "bin"));
    writeFileSync(join(root, "bin", "kubectl"), "#!/bin/sh\nexit 1\n", { mode: 0o755 });
    const unread = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { ...needs, CONFIG: join(root, "none.json") } });
    assert.notEqual(unread.status, 0);
    assert.match(unread.stderr, /FAILED: CONFIG \S+none\.json cannot be read/u);
    writeFileSync(join(root, "config.json"), "{}");
    const unreached = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { ...needs, CONFIG: join(root, "config.json") } });
    assert.notEqual(unreached.status, 0);
    assert.match(unreached.stderr, /FAILED: kubectl does not reach the cluster/u);
    assert.ok(!existsSync(join(root, "out", "point-of-no-return")));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});

/** Where stargz-snapshotter's daemon mounts the layer of the snapshot `id`. */
const layer = (id: number) => `${STARGZ_ROOT}/snapshotter/snapshots/${id}/fs`;
/** A container's id, 64 hex digits of `digit`. */
const containerId = (digit: string) => digit.repeat(64);
/**
 * The containers of the node stargzNode makes: a session's bound pod's and a free pod's, on the daemon's layers, and a standby's,
 * whose overlay names them relative to the daemon's snapshots, as containerd does past a page of options; a pod's of an image
 * pulled whole; and one of k3s's own snapshotter, whose relative lowerdir names its own snapshot 12, not the daemon's.
 */
const ON_LAYERS = { bound: containerId("a"), free: containerId("c"), standby: containerId("d") };
const PULLED_WHOLE = containerId("b");
const OF_K3S = containerId("e");
/** Where k3s's own overlay snapshotter keeps its snapshots. */
const K3S_SNAPSHOTS = "/var/lib/rancher/k3s/agent/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots";

/**
 * NODE_ROOT made a node of alasio's: the daemon's configuration, with FUSE passthrough as
 * `passthrough` says; its FUSE manager, a process of the test's own, by its executable and its
 * start; what is mounted: two layers of the daemon's, workspace storage's FUSE mount, and five
 * containers' roots, ON_LAYERS on those layers, PULLED_WHOLE on a snapshot of an image pulled
 * whole, and OF_K3S on k3s's own snapshotter; and a systemctl that stops and starts the daemon, which starts a manager of its own as
 * it starts and makes its socket, failing while `startFails` is there; and a umount that says
 * what it is asked and unmounts it. The machine's k3s crictl says each container's pod, by `pods`.
 */
function stargzNode({ root, bin, node, pods, passthrough }: { root: string; bin: string; node: string; pods: string; passthrough: boolean }) {
  const at = (path: string) => join(node, path);
  mkdirSync(at("/etc/containerd-stargz-grpc"), { recursive: true });
  writeFileSync(at(STARGZ_CONFIG), stargzConfig(undefined, passthrough));
  mkdirSync(at(STARGZ_ROOT), { recursive: true });
  mkdirSync(at("/run/containerd-stargz-grpc"), { recursive: true });
  writeFileSync(at(FUSE_MANAGER_SOCKET), "");
  writeFileSync(at(FUSE_MANAGER_STORE), "");
  writeFileSync(at(STARGZ_SOCKET), "");
  const manager = spawn("sleep", ["600"], { stdio: "ignore" });
  /** A process of NODE_ROOT's, running `exe`, started at `ticks`. */
  const processOf = (pid: number, exe: string, ticks: number) => {
    mkdirSync(at(`/proc/${pid}`), { recursive: true });
    symlinkSync(exe, at(`/proc/${pid}/exe`));
    writeFileSync(at(`/proc/${pid}/stat`), `${pid} (${exe.slice(exe.lastIndexOf("/") + 1, exe.lastIndexOf("/") + 16)}) S 1 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 ${ticks} 0 0\n`);
  };
  processOf(manager.pid ?? 0, "/usr/local/bin/stargz-fuse-manager", 4242);
  processOf(1, "/usr/lib/systemd/systemd", 1);
  const rootfs = (id: string, lower: string, upper = layer(90)) =>
    `50 25 0:50 / /run/k3s/containerd/io.containerd.runtime.v2.task/k8s.io/${id}/rootfs rw,relatime - overlay overlay rw,lowerdir=${lower},upperdir=${upper}/u,workdir=${upper}/w`;
  writeFileSync(at("/proc/self/mountinfo"), [
    `36 25 0:31 / ${layer(12)} ro,nodev,relatime shared:1 - fuse.rawBridge stargz ro,user_id=0,group_id=0`,
    `37 25 0:32 / ${layer(123)} ro,nodev,relatime shared:2 - fuse.rawBridge stargz ro,user_id=0,group_id=0`,
    "38 25 0:33 / /var/lib/alasio/workspaces rw,relatime shared:3 - fuse.juicefs JuiceFS:alasio rw,user_id=0",
    rootfs(ON_LAYERS.bound, `${layer(123)}:${layer(12)}`),
    rootfs(PULLED_WHOLE, layer(7)),
    rootfs(ON_LAYERS.free, layer(12)),
    rootfs(ON_LAYERS.standby, "123/fs:12/fs", layer(91)),
    rootfs(OF_K3S, "12/fs", `${K3S_SNAPSHOTS}/13/fs`),
    "",
  ].join("\n"));
  writeFileSync(pods, `${ON_LAYERS.bound} alasio-sessions sandboxes-none-bound\n${PULLED_WHOLE} alasio alasio-gateway-0\n${ON_LAYERS.free} alasio-sessions sandboxes-none-free\n${ON_LAYERS.standby} alasio-sessions sandboxes-none-standby\n${OF_K3S} kube-system coredns-0\n`);
  const calls = join(root, "calls");
  const startFails = join(root, "start-fails");
  const umountFails = join(root, "umount-fails");
  const umountHold = join(root, "umount-hold");
  const state = join(root, "daemon");
  writeFileSync(state, "active");
  // Each start a manager of its own, a process of the test's, kept in MANAGERS for the test to end, started at its PID's ticks.
  writeFileSync(join(bin, "systemctl"), `#!/bin/sh
echo "systemctl $*" >>'${calls}'
case "$*" in
  "stop stargz-snapshotter") echo inactive >'${state}' ;;
  "start stargz-snapshotter")
    [ ! -e '${startFails}' ] || exit 1
    echo active >'${state}'
    # Holding none of the cut-over's descriptors, its trace's among them, which would hold the test's pipes open.
    sleep 600 </dev/null >/dev/null 2>&1 3>&- &
    pid=$!
    echo "$pid" >>'${join(root, MANAGERS)}'
    mkdir -p '${node}'/proc/$pid && ln -sfn /usr/local/bin/stargz-fuse-manager '${node}'/proc/$pid/exe
    echo "$pid (stargz-fuse-ma) S 1 1 1 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 $pid 0 0" >'${node}'/proc/$pid/stat
    '${process.execPath}' -e 'require("net").createServer().listen(process.argv[1], () => process.exit(0))' '${at(STARGZ_SOCKET)}' ;;
  "is-active --quiet stargz-snapshotter") [ "$(cat '${state}')" = active ] ;;
  *) exit 2 ;;
esac
`, { mode: 0o755 });
  // Unmounts what is mounted last at the mount point it is given, waiting first while the test holds it, 10 s at the most;
  // failing while umountFails is there.
  writeFileSync(join(bin, "umount"), `#!/bin/sh
echo "umount $*" >>'${calls}'
waited=0
while [ -e '${umountHold}' ] && [ "$waited" -lt 100 ]; do sleep 0.1; waited=$((waited + 1)); done
[ ! -e '${umountFails}' ] || { echo "umount: $2: target is busy" >&2; exit 32; }
mountinfo='${at("/proc/self/mountinfo")}'
awk -v at="$2" '{ line[NR] = $0; if ($5 == at) last = NR } END { for (i = 1; i <= NR; i++) if (i != last) print line[i] }' "$mountinfo" >"$mountinfo.left"
mv "$mountinfo.left" "$mountinfo"
`, { mode: 0o755 });
  return {
    manager,
    at,
    /** What systemctl and umount were asked, in order, since the last time it was asked. */
    calls: () => {
      const read = existsSync(calls) ? readFileSync(calls, "utf8").split("\n").filter(Boolean) : [];
      rmSync(calls, { force: true });
      return read;
    },
    startFails: (fails: boolean) => (fails ? writeFileSync(startFails, "") : rmSync(startFails, { force: true })),
    /** What systemctl and umount were asked so far, left for `calls` to say. */
    asked: () => (existsSync(calls) ? readFileSync(calls, "utf8").split("\n").filter(Boolean) : []),
    umountFails: (fails: boolean) => (fails ? writeFileSync(umountFails, "") : rmSync(umountFails, { force: true })),
    umountHold: (held: boolean) => (held ? writeFileSync(umountHold, "") : rmSync(umountHold, { force: true })),
    /** Whether the daemon runs, as systemctl says. */
    active: () => readFileSync(state, "utf8").trim() === "active",
  };
}

/** Whether `child` ends within `ms`. */
const endsWithin = (child: ReturnType<typeof spawn>, ms: number) =>
  child.exitCode !== null || child.signalCode !== null
    ? Promise.resolve(true)
    : Promise.race([once(child, "exit").then(() => true), new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms))]);

test("the cut-over mounts the session image's layers anew under FUSE passthrough: the daemon stopped, its manager's layers unmounted lazily, the daemon started on a manager of its own, the pods of the containers on the layers before deleted, and the manager before killed once none runs", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    const run = await at.cutOverAsync();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(node.calls(), [
      "systemctl stop stargz-snapshotter",
      // The daemon's layers alone, workspace storage's mount kept, the deepest first.
      `umount -l ${layer(123)}`,
      `umount -l ${layer(12)}`,
      "systemctl is-active --quiet stargz-snapshotter",
      "systemctl start stargz-snapshotter",
    ]);
    // The manager's socket and its record removed, so the daemon started a manager of its own, whose socket is the daemon's to make.
    assert.deepEqual([existsSync(node.at(FUSE_MANAGER_SOCKET)), existsSync(node.at(FUSE_MANAGER_STORE))], [false, false]);
    // The pods of the containers on the layers before, the standby's named relative to the daemon's snapshots among them, and
    // none other: not k3s's snapshotter's, whose relative lowerdir names a snapshot of its own of the same number.
    assert.deepEqual(at.deleted(), ["alasio-sessions/sandboxes-none-bound", "alasio-sessions/sandboxes-none-free", "alasio-sessions/sandboxes-none-standby"]);
    assert.equal(await endsWithin(node.manager, 5_000), true, "the FUSE manager before still runs");
    assert.match(
      run.said,
      new RegExp(
        [
          `stopping stargz-snapshotter's daemon, its FUSE manager ${node.manager.pid} serving its layers on \\(remount\\.log\\)`,
          "unmounted the 2 layers it served, lazily, which 3 containers read on, the manager serving them still",
          "starting stargz-snapshotter's daemon, which starts a FUSE manager of its own and mounts each layer again through it, under FUSE passthrough",
          "stargz-snapshotter's daemon serves again, [0-9.]+ s after this run of the step began, each layer mounted anew through its FUSE manager \\d+",
          "deleting the 3 pods of the 3 containers on the layers before, as a drain does: a session's bound pod saved and released, the others made again \\(remount\\.log\\)",
          "the containers on the layers before ended, 0 s after their pods were deleted",
          `killed the FUSE manager before, ${node.manager.pid}, with the layers it served, which nothing reads`,
          "the session image's layers mounted anew, under FUSE passthrough, [0-9.]+ s after this run of the step began",
          "upgraded at \\S+",
          "through",
        ].map((line) => `[^\\n]* ${line}\\n`).join("") + "$",
        "u",
      ),
    );
    // Run again, it mounts nothing anew.
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(node.calls(), []);
    assert.match(again.said, /^[^\n]* the session image's layers mounted anew at \S+\n[^\n]* upgraded at \S+\n[^\n]* through\n$/u);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over whose old FUSE manager has ended by the time none of its containers runs says it had ended, not that it killed it", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    node.startFails(true);
    assert.notEqual((await at.cutOverAsync()).code, 0);
    // The manager before ended meanwhile, as one may once its layers are unmounted: its process gone from the node.
    node.manager.kill();
    rmSync(node.at(`/proc/${node.manager.pid}`), { recursive: true, force: true });
    node.startFails(false);
    const again = await at.cutOverAsync();
    assert.equal(again.code, 0, again.said);
    assert.match(again.said, new RegExp(`the FUSE manager before, ${node.manager.pid}, had ended already, with the layers it served, which nothing reads\\n`, "u"));
    assert.doesNotMatch(again.said, /killed the FUSE manager before/u);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over whose layers before hold no container says so and goes on, deleting no pod and waiting on none", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    // The daemon's two layers mounted, no container's root on them.
    const mountinfo = node.at("/proc/self/mountinfo");
    writeFileSync(mountinfo, readFileSync(mountinfo, "utf8").split("\n").filter((line) => !line.includes(" - overlay ")).join("\n"));
    const began = Date.now();
    const run = await at.cutOverAsync();
    assert.equal(run.code, 0, run.said);
    assert.ok(Date.now() - began < 20_000, `the cut-over took ${Date.now() - began} ms`);
    assert.match(run.said, /unmounted the 2 layers it served, lazily, which 0 containers read on[^\n]*\n(?:[^\n]*\n){2}[^\n]* no container runs on the layers before: no pod of theirs to delete\n[^\n]* killed the FUSE manager before/u);
    assert.deepEqual(at.deleted(), []);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over whose container runtime cannot say a pod on the layers before, failing or saying what is no pod, stops there, deleting none and killing no manager, rather than wait on them", async () => {
  for (const [crictl, said] of [
    ["#!/bin/sh\necho 'crictl: the runtime is not reachable' >&2\nexit 1\n", "nothing"],
    ["#!/bin/sh\necho '<no value> <no value>'\n", "<no value> <no value>"],
  ] as const) {
    const at = machine();
    const node = at.stargz(true);
    try {
      writeFileSync(join(at.bin, "k3s"), crictl.replace("#!/bin/sh\n", "#!/bin/sh\n[ \"$1 $2\" = \"crictl inspect\" ] || exit 2\n"), { mode: 0o755 });
      const began = Date.now();
      const failed = await at.cutOverAsync();
      assert.notEqual(failed.code, 0, failed.said);
      assert.ok(Date.now() - began < 20_000, `the cut-over took ${Date.now() - began} ms`);
      assert.match(failed.said, new RegExp(`FAILED: the pod of the container [0-9a-f]{64} on the layers before could not be read \\(k3s crictl inspect said '${said}', remount\\.log\\): the cut-over run again goes on with it\\n$`, "u"));
      assert.deepEqual(at.deleted(), []);
      assert.equal(await endsWithin(node.manager, 500), false, "the FUSE manager before was killed with its containers running on");
    } finally {
      node.manager.kill();
      at.remove();
    }
  }
});

test("the cut-over asks the node's container runtime for the containers' pods through CRICTL, as it pulls through it", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    // A crictl of its own, which says each container's pod as k3s's does; k3s's knowing none.
    writeFileSync(join(at.bin, "crictl"), `#!/bin/sh\n[ "$1" = inspect ] || exit 2\nfor id; do :; done; awk -v id="$id" '$1 == id { print $2, $3 }' '${at.podsFile}'\n`, { mode: 0o755 });
    writeFileSync(join(at.bin, "k3s"), "#!/bin/sh\nexit 2\n", { mode: 0o755 });
    const run = await at.cutOverAsync({ CRICTL: "crictl" });
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(at.deleted(), ["alasio-sessions/sandboxes-none-bound", "alasio-sessions/sandboxes-none-free", "alasio-sessions/sandboxes-none-standby"]);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over mounts nothing anew where the daemon's configuration sets no FUSE passthrough", () => {
  const at = machine();
  const node = at.stargz(false);
  try {
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual([node.calls(), at.deleted()], [[], []]);
    assert.match(run.said, /no stargz-snapshotter daemon of alasio's on this machine serves the session image through FUSE passthrough: no layer to mount anew\n/u);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over whose daemon does not start again goes on with it when run again, its layers unmounted and its containers found once", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    node.startFails(true);
    const failed = await at.cutOverAsync();
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /FAILED: stargz-snapshotter's daemon could not be started \(remount\.log\): the cut-over run again goes on with it\n[^\n]* stargz-snapshotter's daemon, which the cut-over stopped, could not be started again as it fails \(remount\.log\): no pod starts until it is \(systemctl start stargz-snapshotter\)\n$/u);
    assert.deepEqual(at.deleted(), []);
    assert.equal(await endsWithin(node.manager, 500), false, "the FUSE manager before was killed with its containers running on");
    node.calls();
    node.startFails(false);
    const again = await at.cutOverAsync();
    assert.equal(again.code, 0, again.said);
    // Neither stopped nor unmounted again: started, the containers found before deleted, the manager before killed.
    assert.deepEqual(node.calls(), ["systemctl is-active --quiet stargz-snapshotter", "systemctl start stargz-snapshotter"]);
    assert.deepEqual(at.deleted(), ["alasio-sessions/sandboxes-none-bound", "alasio-sessions/sandboxes-none-free", "alasio-sessions/sandboxes-none-standby"]);
    assert.equal(await endsWithin(node.manager, 5_000), true, "the FUSE manager before still runs");
  } finally {
    node.manager.kill();
    at.remove();
  }
});

/** The lines of NODE_ROOT's mountinfo `node` mounts, but those `dropped` says. */
const mountsBut = (node: ReturnType<typeof stargzNode>, dropped: (line: string) => boolean) => {
  const mountinfo = node.at("/proc/self/mountinfo");
  return readFileSync(mountinfo, "utf8").split("\n").filter((line) => line !== "" && !dropped(line));
};
/** Makes NODE_ROOT's mountinfo `lines`. */
const mountsOf = (node: ReturnType<typeof stargzNode>, lines: readonly string[]) => writeFileSync(node.at("/proc/self/mountinfo"), [...lines, ""].join("\n"));

test("the cut-over whose daemon serves no layer lazily, under the FUSE passthrough it is configured with, as where every image was pulled whole, mounts none anew, its daemon left running, stopped at no time", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    // As on a machine whose pods all run images pulled whole: fusectl's mount and workspace storage's, no layer of the daemon's.
    mountsOf(node, [
      "30 22 0:27 / /sys/fs/fuse/connections rw,nosuid,nodev,noexec,relatime shared:12 - fusectl fusectl rw",
      ...mountsBut(node, (line) => line.includes(" - fuse.rawBridge ") || Object.values(ON_LAYERS).some((id) => line.includes(`/${id}/rootfs `))),
    ]);
    const run = await at.cutOverAsync();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual([node.calls(), at.deleted(), node.active()], [[], [], true]);
    assert.match(run.said, /\n[^\n]* stargz-snapshotter's daemon serves no layer lazily on this machine: no layer to mount anew, the daemon left running as it is\n[^\n]* upgraded at \S+\n[^\n]* through\n$/u);
    assert.equal(await endsWithin(node.manager, 500), false, "the FUSE manager was killed");
    // Run again, it mounts nothing anew either.
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(node.calls(), []);
    assert.match(again.said, /^[^\n]* the session image's layers mounted anew at \S+\n/u);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over takes for the daemon's layers its FUSE mounts alone, by their type, not another FUSE filesystem's mounted in its snapshots' directory", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    mountsOf(node, [...mountsBut(node, () => false), `39 25 0:34 / ${layer(5)} rw,relatime shared:4 - fuseblk other rw,user_id=0,group_id=0`]);
    const run = await at.cutOverAsync();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(node.calls(), ["systemctl stop stargz-snapshotter", `umount -l ${layer(123)}`, `umount -l ${layer(12)}`, "systemctl is-active --quiet stargz-snapshotter", "systemctl start stargz-snapshotter"]);
    assert.equal(readFileSync(join(at.out, "layers-before"), "utf8"), `${layer(12)}\n${layer(123)}\n`);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over whose layers before hold no container, while others run on snapshots of their own, says so and goes on, deleting no pod", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    // The containers of images pulled whole and of k3s's own snapshotter run on, more than a pipe holds the ids of; none on the
    // daemon's layers.
    mountsOf(node, [
      ...mountsBut(node, (line) => Object.values(ON_LAYERS).some((id) => line.includes(`/${id}/rootfs `))),
      ...Array.from({ length: 1200 }, (_, index) => (index + 1).toString(16).padStart(64, "0")).map((id, index) =>
        `${100 + index} 25 0:${100 + index} / /run/k3s/containerd/io.containerd.runtime.v2.task/k8s.io/${id}/rootfs rw,relatime - overlay overlay rw,lowerdir=${K3S_SNAPSHOTS}/7/fs,upperdir=${K3S_SNAPSHOTS}/8/fs,workdir=${K3S_SNAPSHOTS}/8/work`),
    ]);
    const run = await at.cutOverAsync();
    assert.equal(run.code, 0, run.said);
    assert.match(run.said, /unmounted the 2 layers it served, lazily, which 0 containers read on[^\n]*\n(?:[^\n]*\n){2}[^\n]* no container runs on the layers before: no pod of theirs to delete\n/u);
    assert.deepEqual(at.deleted(), []);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over that fails once it has stopped the daemon starts it again before it ends, saying so, and goes on from there when run again", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    node.umountFails(true);
    const failed = await at.cutOverAsync();
    assert.notEqual(failed.code, 0, failed.said);
    assert.match(failed.said, new RegExp(`FAILED: the layer ${layer(123)} of stargz-snapshotter's FUSE manager could not be unmounted \\(remount\\.log\\): the cut-over run again goes on with it\\n[^\\n]* started stargz-snapshotter's daemon again, which the cut-over stopped, as it fails: pods start again, and a run again goes on from where this one stopped\\n$`, "u"));
    assert.deepEqual(node.calls(), ["systemctl stop stargz-snapshotter", `umount -l ${layer(123)}`, "systemctl is-active --quiet stargz-snapshotter", "systemctl start stargz-snapshotter"]);
    assert.equal(node.active(), true);
    assert.deepEqual(at.deleted(), []);
    // Run again: the manager the daemon started as the run before failed a manager before too, its layers' unmounted with the others.
    node.umountFails(false);
    const again = await at.cutOverAsync();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(node.calls(), ["systemctl stop stargz-snapshotter", `umount -l ${layer(123)}`, `umount -l ${layer(12)}`, "systemctl is-active --quiet stargz-snapshotter", "systemctl start stargz-snapshotter"]);
    const [first, second] = readFileSync(join(at.root, MANAGERS), "utf8").split("\n");
    assert.match(again.said, new RegExp(`stopping stargz-snapshotter's daemon, its FUSE manager ${node.manager.pid}, ${first} serving its layers on[^\\n]*\\n(?:[^\\n]*\\n)*[^\\n]* each layer mounted anew through its FUSE manager ${second}\\n(?:[^\\n]*\\n)*[^\\n]* killed the FUSE manager before, ${node.manager.pid}, [^\\n]*\\n[^\\n]* killed the FUSE manager before, ${first}, `, "u"));
    assert.deepEqual(at.deleted(), ["alasio-sessions/sandboxes-none-bound", "alasio-sessions/sandboxes-none-free", "alasio-sessions/sandboxes-none-standby"]);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over ended by a signal once it has stopped the daemon starts it again as it ends, saying so", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    node.umountHold(true);
    const ended = await at.cutOverAsync({}, async (child) => {
      // Its first unmount under way, the daemon stopped.
      for (let waited = 0; !node.asked().some((call) => call.startsWith("umount ")) && waited < 400; waited++) await sleep(50);
      child.kill("SIGTERM");
      node.umountHold(false);
    });
    assert.equal(ended.code, 143, ended.said);
    assert.match(ended.said, /\n[^\n]* started stargz-snapshotter's daemon again, which the cut-over stopped, as it fails: pods start again, and a run again goes on from where this one stopped\n$/u);
    assert.equal(node.active(), true);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the cut-over whose container runtime cannot say the pod of a container on the layers before stops there, however many containers run on them", async () => {
  const at = machine();
  const node = at.stargz(true);
  try {
    // More containers on the layers than a pipe holds the ids of, none of whose pods the runtime says, as one it no longer knows.
    const many = Array.from({ length: 1200 }, (_, index) => (index + 1).toString(16).padStart(64, "0"));
    mountsOf(node, [
      ...mountsBut(node, (line) => line.includes(" - overlay ")),
      ...many.map((id, index) => `${100 + index} 25 0:${100 + index} / /run/k3s/containerd/io.containerd.runtime.v2.task/k8s.io/${id}/rootfs rw,relatime - overlay overlay rw,lowerdir=${layer(12)},upperdir=${layer(90)}/u,workdir=${layer(90)}/w`),
    ]);
    const began = Date.now();
    const failed = await at.cutOverAsync();
    assert.notEqual(failed.code, 0, failed.said);
    assert.ok(Date.now() - began < 30_000, `the cut-over took ${Date.now() - began} ms`);
    assert.match(failed.said, new RegExp(`FAILED: the pod of the container ${many[0]} on the layers before could not be read \\(k3s crictl inspect said 'nothing', remount\\.log\\): the cut-over run again goes on with it\\n$`, "u"));
    assert.deepEqual(at.deleted(), []);
  } finally {
    node.manager.kill();
    at.remove();
  }
});

test("the store's shell that says an error, then more than a pipe holds, fails", () => {
  const at = machine();
  try {
    at.store();
    assert.equal(at.cutOver().code, 0);
    at.configMaps();
    at.shellFails(true, true);
    const unanswered = at.pause();
    assert.notEqual(unanswered.code, 0, unanswered.said);
    assert.match(unanswered.said, /FAILED: the object store's compaction could not be paused: run this again once the store answers\n$/u);
    assert.deepEqual(at.configMaps(), []);
  } finally {
    at.remove();
  }
});

test("the cut-over keeps the snapshot root's alone where another account is a member of the owner's group, however many are", () => {
  const at = machine();
  try {
    at.store();
    // More members than a pipe holds the names of.
    at.members(Array.from({ length: 8000 }, (_, index) => `member${index}`));
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.match(run.said, /the group of \S+'s owner is another account's too, so the snapshot is root's alone: alasio status cannot read what of the disk it holds\n/u);
  } finally {
    at.remove();
  }
});
