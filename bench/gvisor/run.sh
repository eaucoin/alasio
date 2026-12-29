#!/usr/bin/env bash
# The gvisor system's job: upstream gVisor's release and rclone installed,
# then every case's runs, as root, which runsc, the network namespace and dropping the page
# cache need (harness.ts), against the job's store (common/store/up.sh).
#
#   bench/gvisor/run.sh <target> <profile>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
target=$1
profile=$2
if [ "$target" != host ]; then
  echo "gvisor runs on the host target alone, not $target" >&2
  exit 2
fi
if [ "${BENCH_VARIANT:-}" = reproduce ]; then
  # What the programs found, as a small program under runsc alone.
  mkdir -p "$BENCH_DIR/logs/gvisor"
  trap 'sudo chown -R "$(id -u):$(id -g)" "$BENCH_DIR"' EXIT
  sudo bash "$here/reproduce/run.sh" "$BENCH_DIR/results.jsonl" "$BENCH_DIR/logs/gvisor" "${BENCH_RUNS:-5}"
  exit
fi
sudo --preserve-env=BENCH_VARIANT,BENCH_FORK_RUN,GH_TOKEN "$here/install.sh"
set -a
. "$BENCH_DIR/store/store.env"
set +a
# What the harness wrote as root, the job's own user uploads.
trap 'sudo chown -R "$(id -u):$(id -g)" "$BENCH_DIR"' EXIT
sudo --preserve-env "$(command -v node)" "$here/harness.ts" "$profile"
