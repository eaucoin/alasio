/**
 * What alasio's swap and its pods off swap ask of systemd, on a real systemd that knows
 * MemoryZSwapWriteback= (256 on), as the host the swap is made for runs one: in a container of
 * Debian 13's, booting its systemd, privileged, its cgroups its own. The slices' drop-ins as
 * alasio up writes them (../src/cluster/zswap.ts zswapFiles), each slice's writeback and swap
 * off, through a daemon-reload; and a pod's slice and its unit set off swap at runtime, as the
 * node agent sets them (src/node-agent/swap.ts), opened and closed as a reclaim does
 * (src/node-agent/freeze.ts), through a daemon-reload. Run where ALASIO_SYSTEMD_LIVE is set, as
 * CI's systemd job sets it, with Docker; skipped otherwise.
 */
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { after, before, test } from "node:test";

import { SLICE_DROP_INS, zswapFiles } from "../src/cluster/zswap.ts";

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
  inside("for i in $(seq 60); do s=$(systemctl is-system-running 2>/dev/null); case $s in running|degraded) exit 0;; esac; sleep 1; done; exit 1");
}, { timeout: 600_000 });

after(() => {
  if (LIVE) docker(["rm", "-f", NAME]);
});

test("systemd 256 on keeps the slices' drop-ins as alasio up writes them: kubepods.slice's writeback off, system.slice's and user.slice's swap and writeback off, through a daemon-reload", { skip: !LIVE && "ALASIO_SYSTEMD_LIVE is not set" }, () => {
  const version = Number(/^systemd ([0-9]+)/u.exec(inside("systemctl --version"))?.[1] ?? 0);
  assert.ok(version >= 256, `the container runs systemd ${version}, not one that knows MemoryZSwapWriteback=`);
  for (const [path, content] of zswapFiles(version)) {
    if (!(Object.values(SLICE_DROP_INS) as readonly string[]).includes(path)) continue;
    docker(["exec", "-i", NAME, "sh", "-c", `echo $$ > /sys/fs/cgroup/init.scope/cgroup.procs || exit 1; mkdir -p "$(dirname "$0")" && cat > "$0"`, path], content);
  }
  inside("systemctl daemon-reload && systemctl start kubepods.slice user.slice");
  // A process in the pods' slice, as kubelet's pods are, and one in user.slice, as a login's is: systemd enables a slice's
  // controllers as a unit under it runs, which the empty container's slices would otherwise never have.
  inside("systemd-run --unit=alasio-pod-stand-in --slice=kubepods-besteffort.slice sleep 3600 && systemd-run --unit=alasio-user-stand-in --slice=user.slice sleep 3600 && systemd-run --unit=alasio-system-stand-in sleep 3600");
  // And a memory limit on a QoS slice under it, as kubelet sets one on each it makes.
  inside("systemctl set-property --runtime kubepods-besteffort.slice MemoryMax=infinity");
  // What systemd made of them, said where a control is not there.
  const said = () => inside("systemctl show kubepods.slice -p MemoryAccounting -p MemoryZSwapWriteback -p DropInPaths -p ControlGroup; echo root: $(cat /sys/fs/cgroup/cgroup.controllers) / $(cat /sys/fs/cgroup/cgroup.subtree_control); echo kubepods: $(cat /sys/fs/cgroup/kubepods.slice/cgroup.controllers 2>&1); ls /sys/fs/cgroup/kubepods.slice | head -40 | tr '\\n' ' '; echo; cat /proc/self/cgroup");
  if (!inside("test -e /sys/fs/cgroup/kubepods.slice/memory.zswap.writeback && echo there || echo missing").includes("there")) assert.fail(`kubepods.slice has no memory.zswap.writeback: ${said()}`);
  const controls = () => ({
    kubepods: read("kubepods.slice", "memory.zswap.writeback"),
    system: [read("system.slice", "memory.swap.max"), read("system.slice", "memory.zswap.writeback")],
    user: [read("user.slice", "memory.swap.max"), read("user.slice", "memory.zswap.writeback")],
  });
  const off = { kubepods: "0", system: ["0", "0"], user: ["0", "0"] };
  const slices = () => inside("for u in kubepods.slice system.slice user.slice; do systemctl show $u -p MemoryAccounting -p MemorySwapMax -p MemoryZSwapWriteback -p DropInPaths; done");
  assert.deepEqual(controls(), off, `${said()}\n${slices()}`);
  inside("systemctl daemon-reload");
  assert.deepEqual(controls(), off, `${said()}\n${slices()}`);
  // A cgroup made under it, as kubelet makes each pod's, reads its own 1, the slice's 0 holding of it.
  inside("mkdir /sys/fs/cgroup/kubepods.slice/alasio-proof");
  assert.equal(read("kubepods.slice/alasio-proof", "memory.zswap.writeback"), "1");
  inside("rmdir /sys/fs/cgroup/kubepods.slice/alasio-proof");
});

test("systemd 256 on keeps a pod's slice and its unit off swap as the node agent sets them at runtime, opened and closed again as a reclaim does, through a daemon-reload", { skip: !LIVE && "ALASIO_SYSTEMD_LIVE is not set" }, () => {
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
