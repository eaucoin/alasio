/**
 * What alasio's swap and its pods off swap ask of systemd, on a real systemd that knows
 * MemoryZSwapWriteback= (256 on), as the host the swap is made for runs one: in a container of
 * Debian 13's, booting its systemd, privileged, its cgroups its own. The slices' drop-ins as
 * alasio up writes them (../src/cluster/swap.ts swapFiles), each slice's swap off, through a
 * daemon-reload; and a pod's slice and its unit set off swap at runtime, as the node agent sets
 * them (src/node-agent/swap.ts), opened and closed as a reclaim does (src/node-agent/freeze.ts),
 * through a daemon-reload. Run where ALASIO_SYSTEMD_LIVE is set, as CI's systemd job sets it, with
 * Docker; skipped otherwise.
 */
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { after, before, test } from "node:test";

import { SLICE_DROP_INS, swapFiles } from "../src/cluster/swap.ts";

const LIVE = process.env["ALASIO_SYSTEMD_LIVE"] === "1";
const NAME = "alasio-systemd-live";
const IMAGE = "alasio-systemd-live:trixie";
const DOCKERFILE = ["FROM debian:trixie", "RUN apt-get update && apt-get install -y --no-install-recommends systemd && rm -rf /var/lib/apt/lists/*", 'CMD ["/lib/systemd/systemd"]', ""].join("\n");

const docker = (args: readonly string[], input?: string): string => execFileSync("docker", args, { encoding: "utf8", input, stdio: ["pipe", "pipe", "pipe"] });
/**
 * A shell's output in the container, the shell moved out of the root cgroup first, where docker exec starts it: a cgroup with
 * a process of its own can enable no controller for its children (cgroup v2's no internal processes), so systemd could
 * enable none for its slices while one ran there, as nothing runs in the root of a machine systemd booted.
 */
const inside = (script: string): string => docker(["exec", "-i", NAME, "sh", "-c", `echo $$ > /sys/fs/cgroup/init.scope/cgroup.procs || exit 1; ${script}`]).trim();
/** The cgroup file `file` of the cgroup `path`, under the container's cgroup root. */
const read = (path: string, file: string): string => inside(`cat /sys/fs/cgroup/${path}/${file}`);

before(() => {
  if (!LIVE) return;
  docker(["build", "-t", IMAGE, "-"], DOCKERFILE);
  docker(["run", "-d", "--name", NAME, "--privileged", "--cgroupns=private", "--tmpfs", "/run", "--tmpfs", "/run/lock", IMAGE]);
  // Its systemd makes its own cgroup some moments after the container started.
  docker(["exec", NAME, "sh", "-c", "for i in $(seq 600); do [ -e /sys/fs/cgroup/init.scope/cgroup.procs ] && exit 0; sleep 0.1; done; exit 1"]);
  inside("for i in $(seq 60); do s=$(systemctl is-system-running 2>/dev/null); case $s in running|degraded) exit 0;; esac; sleep 1; done; exit 1");
}, { timeout: 600_000 });

after(() => {
  if (LIVE) docker(["rm", "-f", NAME]);
});

test("systemd keeps the slices' drop-ins as alasio up writes them, system.slice and user.slice off swap, through a daemon-reload", { skip: !LIVE && "ALASIO_SYSTEMD_LIVE is not set" }, () => {
  for (const [path, content] of swapFiles()) {
    if (!(Object.values(SLICE_DROP_INS) as readonly string[]).includes(path)) continue;
    docker(["exec", "-i", NAME, "sh", "-c", `echo $$ > /sys/fs/cgroup/init.scope/cgroup.procs || exit 1; mkdir -p "$(dirname "$0")" && cat > "$0"`, path], content);
  }
  inside("systemctl daemon-reload && systemctl start user.slice");
  // A process in each, as a login's is in user.slice: systemd enables a slice's controllers as a unit under it runs, which the
  // empty container's slices would otherwise never have.
  inside("systemd-run --unit=alasio-user-stand-in --slice=user.slice sleep 3600 && systemd-run --unit=alasio-system-stand-in sleep 3600");
  const controls = () => ["system.slice", "user.slice"].map((slice) => read(slice, "memory.swap.max"));
  const slices = () => inside("for u in system.slice user.slice; do systemctl show $u -p MemoryAccounting -p MemorySwapMax -p DropInPaths; done");
  assert.deepEqual(controls(), ["0", "0"], slices());
  inside("systemctl daemon-reload");
  assert.deepEqual(controls(), ["0", "0"], slices());
});

test("systemd 256 on keeps a pod's slice and its unit off swap as the node agent sets them at runtime, opened and closed again as a reclaim does, through a daemon-reload", { skip: !LIVE && "ALASIO_SYSTEMD_LIVE is not set" }, () => {
  const version = Number(/^systemd ([0-9]+)/u.exec(inside("systemctl --version"))?.[1] ?? 0);
  assert.ok(version >= 256, `the container runs systemd ${version}, not one that knows MemoryZSwapWriteback=`);
  const slice = "kubepods-burstable-pode2e.slice";
  inside(`systemd-run --unit=alasio-sandbox --slice=${slice} sleep 600`);
  const path = inside("systemctl show --property=ControlGroup --value alasio-sandbox.service").replace(/^\//u, "");
  const slicePath = path.slice(0, path.lastIndexOf("/"));
  const values = () => [slicePath, path].map((cgroup) => [read(cgroup, "memory.swap.max"), read(cgroup, "memory.zswap.writeback")]);
  for (const unit of [slice, "alasio-sandbox.service"]) inside(`systemctl set-property --runtime ${unit} MemorySwapMax=0 MemoryZSwapWriteback=no`);
  assert.deepEqual(values(), [["0", "0"], ["0", "0"]]);
  inside("systemctl daemon-reload");
  assert.deepEqual(values(), [["0", "0"], ["0", "0"]]);
  // Opened to swap as a reclaim opens them, its writeback off still; closed again as its thaw closes them.
  for (const unit of [slice, "alasio-sandbox.service"]) inside(`systemctl set-property --runtime ${unit} MemorySwapMax=infinity`);
  assert.deepEqual(values(), [["max", "0"], ["max", "0"]]);
  inside("systemctl daemon-reload");
  assert.deepEqual(values(), [["max", "0"], ["max", "0"]]);
  for (const unit of [slice, "alasio-sandbox.service"]) inside(`systemctl set-property --runtime ${unit} MemorySwapMax=0`);
  assert.deepEqual(values(), [["0", "0"], ["0", "0"]]);
});
