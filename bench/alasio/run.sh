#!/usr/bin/env bash
# The benchmark of alasio on the job's runner: alasio installed from the images job's images as the
# end-to-end runs install it, on the runner itself (the host target), its sessions saved and restored
# through its own path, through the store profile $BENCH_PROFILE, in the variant $BENCH_VARIANT
# (bench/alasio/bench.test.ts).
#
#   bench/alasio/run.sh
set -euo pipefail
# The runner's memory every 10 s, the stack and the sessions on it together, to tell a run that ran out of it.
mkdir -p "$BENCH_DIR/logs"
(while sleep 10; do echo "$(date -u +%T) $(free -m | sed -n 2p)"; done) >"$BENCH_DIR/logs/memory.log" &
# The runner's CPU, its /proc/stat cpu line (user nice system idle iowait irq softirq steal, in ticks), its stalls (each
# /proc/pressure line: some, and full, their avg10 and total in µs) and its disks' counters (/proc/diskstats), every 5 s,
# as the kernel counts them: to tell a restore slow of the whole host, its disk or a neighbour, from one slow of its own.
(set +e; while sleep 5; do
  at=$(date -u +%T.%3N)
  echo "$at cpu $(sed -n 's/^cpu  *//p' /proc/stat)"
  for kind in cpu io memory; do sed "s/^/$at psi-$kind /" "/proc/pressure/$kind"; done
  grep -E ' (sd[a-z]+|nvme[0-9]+n[0-9]+|vd[a-z]+) ' /proc/diskstats | sed "s/^ */$at disk /"
done) >"$BENCH_DIR/logs/node.log" 2>/dev/null &
# k3s's journal, its kubelet's and containerd's, and the image snapshotter's, over the job, as it ends however it ends.
since=$(date -u '+%F %T')
trap 'sudo journalctl -u k3s -u stargz-snapshotter --since "$since" --utc --no-pager -o short-iso-precise 2>/dev/null | gzip >"$BENCH_DIR/logs/journal.txt.gz"' EXIT
# The runner's disks held to 256 MiB dirty, each by its own limit, so that other file systems, the workspaces' among them,
# keep the kernel's: a save of 3 GiB left gigabytes dirty on the
# disk the store and the node's cache share with k3s, and the stall of the fsyncs behind them ended k3s ("Transaction
# commit failed"). Said in logs/writeback.txt.
for disk in /sys/block/sd*/bdi /sys/block/nvme*/bdi /sys/block/vd*/bdi; do
  [ -e "$disk/strict_limit" ] || continue
  echo 1 | sudo tee "$disk/strict_limit" >/dev/null; echo 268435456 | sudo tee "$disk/max_bytes" >/dev/null
  grep . "$disk"/{strict_limit,max_bytes,min_bytes}
done | tee "$BENCH_DIR/logs/writeback.txt"
# The runner's own swap off where turns of reclaimed sessions are replayed (T2): alasio's refuses another beside it.
[[ ",${BENCH_TIERS:-}," != *,T2,* ]] || sudo swapoff --all
ALASIO_E2E_TARGET=host ALASIO_E2E_AGENTS=0 ALASIO_E2E_SHARD=bench \
  node --test --test-timeout=21600000 --test-force-exit --test-reporter=spec bench/alasio/bench.test.ts
