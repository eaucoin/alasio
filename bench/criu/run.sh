#!/usr/bin/env bash
# The criu system's job: installs CRIU and runc (install.sh), exports the
# instance's image to a root filesystem, makes the instances' network namespace, and runs the
# harness over the cases asked, which writes $BENCH_DIR/results.jsonl.
#
#   bench/criu/run.sh <target> <profile>
#
# With BENCH_DIR, BENCH_RUNS, BENCH_CASES, BENCH_VARIANT and GITHUB_WORKSPACE as the workflow
# gives them. BENCH_VARIANT `all` is the system as README.md configures it; `phaul` and `splice`
# are the defaults of the two knobs it tunes on the benchmark, measured beside; `chain` restores
# lazily a stopping save of pre-dump rounds on the live save's image, the evidence for its full one;
# `patched` restores lazily with uffd-eexist.patch in the lazy-pages daemon (not upstream);
# `eager` is `all` with the eager restores alone, rows `eager` (saves included).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
target=$1
profile=$2
[ "$target" = host ] || { echo "criu runs on the host target only, not $target" >&2; exit 1; }

IMAGE=ghcr.io/eaucoin/alasio-ci/run-51535263243-1/alasio-agent@sha256:18e8ccbddbdb06488a9d1fdf57af7dec568b2d28bb73541520267651d1bcc123
work=$BENCH_DIR/staging/criu
logs=$BENCH_DIR/logs/criu
mkdir -p "$logs"
# What the harness writes as root goes to the job's user, for the upload, however it ends.
trap 'sudo chown -R "$(id -u):$(id -g)" "$logs" "$BENCH_DIR/results.jsonl" 2>/dev/null || true' EXIT

"$here/install.sh" $([ "${BENCH_VARIANT:-all}" = patched ] && echo patched) 2>&1 | tee "$logs/install.log"

if [ "${BENCH_VARIANT:-}" = reproduce ]; then
  # What the tasks found, as small programs under criu alone.
  sudo bash "$here/reproduce/run.sh" "$BENCH_DIR/results.jsonl" "$logs" "${BENCH_RUNS:-10}"
  exit
fi

# The instance's root filesystem: the image's, whole, which the instances mount read-only.
sudo mkdir -p "$work/rootfs"
docker pull --quiet "$IMAGE"
container=$(docker create "$IMAGE")
docker export "$container" | sudo tar --extract --numeric-owner --directory "$work/rootfs"
docker rm "$container" >/dev/null

# No io_uring on the runner (kernel.io_uring_disabled, Linux 6.6+): CRIU dumps no io_uring
# instance, and Node's libuv sets one up for every event loop, which it does without where the
# kernel refuses it, as gVisor's does by default (README.md).
sudo sysctl --write kernel.io_uring_disabled=2

# The instances' network: a namespace runc is given, which CRIU leaves to it as external, and a
# veth to the runner, as runc's checkpoint tests and Podman give a container one.
sudo ip netns add criu-bench
sudo ip link add criu-bench0 type veth peer name eth0 netns criu-bench
sudo ip address add 10.89.0.1/30 dev criu-bench0
sudo ip link set criu-bench0 up
sudo ip -n criu-bench address add 10.89.0.2/30 dev eth0
sudo ip -n criu-bench link set eth0 up
sudo ip -n criu-bench link set lo up
sudo ip -n criu-bench route add default via 10.89.0.1
sudo --preserve-env=BENCH_CASES,BENCH_INTERNET "$here/../common/internet.sh" 10.89.0.0/30 "$work/rootfs"

case "${BENCH_VARIANT:-all}" in
all) knobs=() ;;
phaul) knobs=(--rounds phaul --variant-suffix phaul) ;;
splice) knobs=(--pre-dump-mode splice --variant-suffix splice) ;;
chain) knobs=(--stop chain --variants lazy --variant-suffix chain) ;;
patched) knobs=(--lazy-pages-criu /usr/local/sbin/criu-patched --variants lazy --variant-suffix patched) ;;
# No pre-dump: CRIU 4.3.1 dumps no memfd .NET maps twice on top of a pre-dump, which has no image of it.
# Its connections kept: closed, a listener's port is bound a second time by the connection it accepted, and refused.
whole) knobs=(--rounds none --tcp tcp-established --variant-suffix whole) ;;
eager) knobs=(--variants eager) ;;
# The tasks: connections within the instance kept, which bayma leaves open there.
tasks) knobs=(--tcp tcp-established) ;;
*) echo "criu has no variant $BENCH_VARIANT" >&2; exit 1 ;;
esac

set -a
. "$BENCH_DIR/store/store.env"
set +a
sudo --preserve-env=BENCH_CASES,BENCH_CONTROL,BENCH_RETURNS,BENCH_COLD,BENCH_FIRST,BENCH_MINUTES,S3_ENDPOINT,S3_BUCKET,S3_REGION,AWS_ACCESS_KEY_ID,AWS_SECRET_ACCESS_KEY,GITHUB_RUN_ID,GITHUB_JOB,GITHUB_SHA \
  "$(command -v node)" "$here/harness.ts" \
  --profile "$profile" --target "$target" --work "$work" --logs "$logs" \
  --host "$BENCH_DIR/host.json" --store "$BENCH_DIR/store.json" --dist "$GITHUB_WORKSPACE/bench/common/dist" \
  --out "$BENCH_DIR/results.jsonl" --runs "${BENCH_RUNS:-5}" "${knobs[@]}" \
  2>&1 | tee "$logs/harness.log"
