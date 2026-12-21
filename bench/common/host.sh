#!/usr/bin/env bash
# The runner, as every result records it: swap off, so the benchmark runs without, as the
# box does; then its CPU model, kernel, cores, memory, image, and the disk images are staged on
# ($1): its copy bandwidth, the sequential O_DIRECT write bandwidth the saturating fixture
# rewrites memory at; its sequential O_DIRECT read bandwidth, at which a warm restore reads the
# node's copy of an image; and how long a small write made durable there takes, as the last step
# of a save made durable on the node (a 4 KiB write made durable, the mean of 200). Prints the
# result's `host` object.
#
#   bench/common/host.sh <staging dir>
#
# The probe's size is 1 GiB, unless HOST_PROBE_MIB says another (a multiple of 16), as its test does.
set -euo pipefail
staging=$1
mib=${HOST_PROBE_MIB:-1024}
sudo swapoff -a
mkdir -p "$staging"
probe="$staging/.copy-bandwidth"
trap 'rm -f "$probe" "$probe.sync"' EXIT
# The seconds of dd's last line, as "1073741824 bytes (1.1 GB, 1.0 GiB) copied, 2.1 s, 511 MB/s" says them.
seconds() { tail -n 1 | awk '{ for (i = 1; i < NF; i++) if ($(i + 1) == "s,") { print $i; exit } }'; }
copied=$(dd if=/dev/zero of="$probe" bs=16M count=$((mib / 16)) oflag=direct conv=fsync 2>&1 | seconds)
read=$(dd if="$probe" of=/dev/null bs=16M count=$((mib / 16)) iflag=direct 2>&1 | seconds)
# 200 writes of 4 KiB, each made durable before the next (O_DSYNC): the mean of one, in ms.
synced=$(dd if=/dev/zero of="$probe.sync" bs=4k count=200 oflag=dsync 2>&1 | seconds)
jq --null-input \
  --arg cpu "$(lscpu | sed -n 's/^Model name: *//p' | head -n 1)" \
  --arg kernel "$(uname -r)" \
  --argjson cores "$(nproc)" \
  --argjson memory "$(($(sed -n 's/^MemTotal: *\([0-9]*\) kB/\1/p' /proc/meminfo) * 1024))" \
  --argjson copy "$(awk -v s="$copied" -v mib="$mib" 'BEGIN { printf "%.1f", mib / s }')" \
  --argjson read "$(awk -v s="$read" -v mib="$mib" 'BEGIN { printf "%.1f", mib / s }')" \
  --argjson fsync "$(awk -v s="$synced" 'BEGIN { printf "%.3f", s * 1000 / 200 }')" \
  --arg image "${ImageOS:-unknown}/${ImageVersion:-unknown}" \
  '{cpu_model: $cpu, kernel: $kernel, cores: $cores, memory_bytes: $memory, copy_mib_s: $copy, read_mib_s: $read, fsync_ms: $fsync, runner_image: $image}'
