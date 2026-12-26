#!/bin/bash
# The measurement of wake.c on this machine: an encrypted swap over a loop by direct I/O, zswap off, each case five times.
set -euo pipefail
cd "$(dirname "$0")"
uname -r; nproc; df -h / /mnt 2>/dev/null || true
swapoff -a
gcc -O2 -pthread -o wake wake.c
file=/var/lib/wake-swap; fallocate -l 8G $file; chmod 600 $file
fio --name=r --filename=$file --rw=read --bs=1M --iodepth=8 --ioengine=libaio --direct=1 --runtime=5 --time_based --output-format=terse | awk -F';' '{print "disk read MiB/s", $7/1024}' || true
fio --name=rr --filename=$file --rw=randread --bs=4k --iodepth=1 --ioengine=libaio --direct=1 --runtime=5 --time_based --output-format=terse | awk -F';' '{print "disk 4k reads/s, one at a time", $8}' || true
loop=$(losetup --find --show --direct-io=on $file)
printf '0 %s crypt aes-xts-plain64 %s 0 %s 0\n' $(( $(stat -c %s $file) / 512 )) "$(od -An -tx1 -N64 /dev/urandom | tr -d ' \n')" "$loop" | dmsetup create wake-swap
mkswap /dev/mapper/wake-swap >/dev/null; swapon /dev/mapper/wake-swap
echo N > /sys/module/zswap/parameters/enabled || true
cg=/sys/fs/cgroup/wake; mkdir -p $cg
for case in "1249 1 82" "1249 4 82" "1249 16 82" "200 4 57"; do
  for cluster in 3 5; do
    echo $cluster > /proc/sys/vm/page-cluster
    rm -f in out; mkfifo in out
    ./wake $case < in > out & pid=$!
    exec 3> in 4< out
    read -r ready <&4
    echo $pid > $cg/cgroup.procs
    # What it wrote before it joined is charged elsewhere: read back into this cgroup by the first round's park and load.
    for ask in "touch" "ahead 1" "ahead 8" "ahead 32" "all 8"; do
      for run in 1 2 3 4 5; do
        t0=$(date +%s%N)
        for try in 1 2 3; do echo "4G" > /sys/fs/cgroup/memory.reclaim 2>/dev/null || true; done
        t1=$(date +%s%N)
        held=$(awk '/^SwapTotal/ {t=$2} /^SwapFree/ {f=$2} END {print int((t-f)/1024)}' /proc/meminfo)
        echo "$ask" >&3; read -r took <&4
        echo "case=[$case] cluster=$cluster ask=[$ask] run=$run swapped=$held MiB park=$(( (t1-t0)/1000000 )) ms wake=$took ms"
      done
    done
    exec 3>&- 4<&-; wait $pid || true
  done
done
