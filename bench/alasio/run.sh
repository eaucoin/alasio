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
# The runner's CPU, I/O pressure and disks every 0.2 s, to tell what a restore waits on outside runsc.
(
  while sleep 0.2; do
    echo "t $EPOCHREALTIME"
    sed -n 1p /proc/stat
    for p in cpu io memory; do echo "psi $p $(sed -n 1p /proc/pressure/$p)"; done
    awk '$3 !~ /^(loop|ram)/ && $3 !~ /[0-9]$/ || $3 ~ /nvme[0-9]+n[0-9]+$/ {print "disk", $3, $6, $10, $13}' /proc/diskstats
  done
) >"$BENCH_DIR/logs/pressure.log" &
# Each group of the runner's processes' CPU time every 0.2 s (kubelet in k3s, containerd, the shim, the gofer, the
# sentry, the store, its proxy), to tell which keeps its CPUs busy as a restore waits.
python3 bench/alasio/proc-cpu.py >"$BENCH_DIR/logs/proc-cpu.log" &
# The runner's writeback held to 256 MiB dirty, 64 MiB before it starts: a save of 3 GiB left gigabytes dirty on the
# disk the store and the node's cache share with k3s, and the stall of the fsyncs behind them ended k3s ("Transaction
# commit failed"). Said in logs/writeback.txt.
sudo sysctl -w vm.dirty_bytes=268435456 vm.dirty_background_bytes=67108864 | tee "$BENCH_DIR/logs/writeback.txt"
ALASIO_E2E_TARGET=host ALASIO_E2E_AGENTS=0 ALASIO_E2E_SHARD=bench \
  node --test --test-timeout=21600000 --test-force-exit --test-reporter=spec bench/alasio/bench.test.ts
