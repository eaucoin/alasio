/**
 * The store's own measures, as the bounds read them (BENCH_MODE=store).
 */
import { writeFileSync } from "node:fs";
import { dirname, join } from "node:path";

import type { V1Pod } from "@kubernetes/client-node";

import { NAMESPACE } from "../../cli/src/manifests/common.ts";
import { kube, nodeAgents, onNode } from "../../test/e2e/harness.ts";
import { inAgentNetwork } from "./node.ts";
import { BENCH_DIR, COMMON, PROFILE } from "./settings.ts";

/** The cpu.stat of the cgroup of the pod of uid `uid` on `node`, or null. */
async function podCpuStat(node: string, uid: string): Promise<string | null> {
  const printed = await onNode(node, [
    `dir=$(find /sys/fs/cgroup -maxdepth 6 -type d \\( -name '*pod${uid}*' -o -name '*pod${uid.replaceAll("-", "_")}*' \\) | head -n 1)`,
    `[ -n "$dir" ] && echo "$dir/cpu.stat"`,
  ].join("; ")).catch(() => "");
  return printed.trim() === "" ? null : printed.trim();
}

/** The cpu.stat of each of the store's pods, and of each node agent, by pod name. */
async function storeCgroups(node: string): Promise<Record<string, string>> {
  const pods = (await kube.list<V1Pod>("Pod", { namespace: NAMESPACE })).filter(({ metadata }) => /seaweedfs|node-agent|valkey/u.test(metadata?.name ?? ""));
  const found = await Promise.all(pods.map(async (pod) => [pod.metadata?.name ?? "", await podCpuStat(node, pod.metadata?.uid ?? "")] as const));
  return Object.fromEntries(found.filter((entry): entry is readonly [string, string] => entry[1] !== null));
}

/** The CPU time, in microseconds, of each cpu.stat of `files` on `node`, by name, or null. */
async function cpuUs(node: string, files: Record<string, string>): Promise<Record<string, number | null>> {
  return Object.fromEntries(await Promise.all(Object.entries(files).map(async ([name, file]) => {
    const printed = await onNode(node, `sed -n 's/^usage_usec //p' ${file}`).catch(() => "");
    return [name, printed.trim() === "" ? null : Number(printed.trim())] as const;
  })));
}

/** `run` timed, with the CPU each of `files` used meanwhile, in seconds. */
async function withCpu<T>(node: string, files: Record<string, string>, run: () => Promise<T>): Promise<{ readonly said: T; readonly seconds: number; readonly cpu_s: Record<string, number | null> }> {
  const before = await cpuUs(node, files);
  const started = Date.now();
  const said = await run();
  const seconds = (Date.now() - started) / 1000;
  const after = await cpuUs(node, files);
  const cpu = Object.fromEntries(Object.entries(after).map(([name, used]) => [name, used === null || before[name] === null || before[name] === undefined ? null : (used - (before[name] ?? 0)) / 1e6]));
  return { said, seconds, cpu_s: cpu };
}

/**
 * The stores on the runner beside alasio's (bench/common/store/up.sh) that the measures sweep, as
 * BENCH_STORE_VARIANTS says them, words separated by '/', each a topology and, for split, alasio's
 * settings after a ':' (up.sh's fourth argument); each topology bare, by default.
 */
const VARIANTS = (process.env["BENCH_STORE_VARIANTS"] ?? "single/split/filer-s3").split("/").filter(Boolean).map((word) => {
  const [topology = "", settings = ""] = word.split(":");
  return { name: word.replace(/[:,]/gu, "-"), topology, settings };
});

/**
 * The sweeps' options besides their prefix (bench/common/store/sweep.ts), as BENCH_STORE_SWEEP says
 * them, each <option>:<value>, separated by '/', as a run's settings carry no '=' or space: its whole
 * sweep by default.
 */
const SWEEP = (process.env["BENCH_STORE_SWEEP"] ?? "").split("/").filter(Boolean).map((word) => `--${word.replace(":", "=")}`);

/**
 * The store's own measures, for the job's profile, in place of its runs (BENCH_MODE=store): the
 * sweep of alasio's store, connections by range size (bench/common/store/sweep.ts), from the node
 * agent's network, three rounds, with the CPU its pods used in each cell and over each sweep, and
 * its conditional PUTs; and the same sweeps of a store on the runner (bench/common/store/up.sh) in
 * each of VARIANTS, through the same profile, which the bounds and M7's store hop compare it with.
 * Each in logs/store-<what>.json.
 */
export async function storeMeasures(): Promise<void> {
  const [node = ""] = (await nodeAgents()).keys();
  const write = (what: string, value: unknown) => writeFileSync(join(BENCH_DIR, "logs", `store-${what}.json`), `${JSON.stringify(value, null, 1)}\n`);
  const sweepScript = new URL("dist/sweep.mjs", COMMON).pathname;
  const alasio = await storeCgroups(node);
  const cgroups = { BENCH_STORE_CGROUPS: JSON.stringify(alasio) };
  for (const round of [1, 2, 3]) {
    write(`sweep-alasio-${round}`, await withCpu(node, alasio, async () => JSON.parse(await inAgentNetwork(node, [sweepScript, "sweep", "--prefix", `bench-sweep-${round}/`, ...SWEEP], cgroups))));
  }
  write("conditional-alasio", await withCpu(node, alasio, async () => JSON.parse(await inAgentNetwork(node, [sweepScript, "conditional", "--prefix", "bench-conditional/"], cgroups))));
  for (const { name, topology, settings } of VARIANTS) {
    // A store on the runner, its profile shaped by its own toxiproxy.
    const data = join(BENCH_DIR, `store-${name}`);
    await onNode(node, `PATH=${dirname(process.execPath)}:$PATH ${new URL("store/up.sh", COMMON).pathname} ${data} ${PROFILE} ${topology} '${settings}' > ${BENCH_DIR}/logs/store-${name}-up.txt 2>&1`);
    try {
      const containers = (await onNode(node, `cat ${data}/containers`)).trim().split("\n");
      const files = Object.fromEntries(await Promise.all(containers.map(async (container) => {
        const id = (await onNode(node, `docker inspect --format '{{.Id}}' ${container}`)).trim();
        return [container, `/sys/fs/cgroup/system.slice/docker-${id}.scope/cpu.stat`] as const;
      })));
      for (const round of [1, 2, 3]) {
        write(`sweep-${name}-${round}`, await withCpu(node, files, async () =>
          JSON.parse((await onNode(node, `set -a; . ${data}/store.env; set +a; BENCH_STORE_CGROUPS='${JSON.stringify(files)}' ${process.execPath} ${sweepScript} sweep --prefix bench-sweep-${round}/ ${SWEEP.join(" ")}`)).trim().split("\n").at(-1) ?? "null")));
      }
    } finally {
      await onNode(node, `docker rm -f $(cat ${data}/containers) bench-toxiproxy >/dev/null 2>&1 || true; docker network rm bench-store >/dev/null 2>&1 || true; rm -rf ${data}/seaweedfs`);
    }
  }
}
