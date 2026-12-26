#!/bin/bash
# Parking all but what a program used last: the kernel asked for its memory less what is kept, the rest left in RAM.
set -euo pipefail
cd "$(dirname "$0")"
uname -r; nproc; cat /sys/kernel/mm/lru_gen/enabled || true
swapoff -a
gcc -O2 -pthread -o wake wake.c
file=/var/lib/wake-swap; fallocate -l 8G $file; chmod 600 $file
loop=$(losetup --find --show --direct-io=on $file)
printf '0 %s crypt aes-xts-plain64 %s 0 %s 0\n' $(( $(stat -c %s $file) / 512 )) "$(od -An -tx1 -N64 /dev/urandom | tr -d ' \n')" "$loop" | dmsetup create wake-swap
mkswap /dev/mapper/wake-swap >/dev/null; swapon /dev/mapper/wake-swap
echo N > /sys/module/zswap/parameters/enabled || true
echo 3 > /proc/sys/vm/page-cluster
echo y > /sys/kernel/mm/lru_gen/enabled
mountpoint -q /sys/kernel/debug || mount -t debugfs none /sys/kernel/debug
# A new generation for the cgroup $1: what is touched from here on is younger than all touched before.
age() {
  local id gen
  id=$(awk -v at="/$1" '$1 == "memcg" && $3 == at { print $2 }' /sys/kernel/debug/lru_gen)
  gen=$(awk -v at="/$1" '$1 == "memcg" { on = ($3 == at) } on && $1 ~ /^[0-9]+$/ { last = $1 } END { print last }' /sys/kernel/debug/lru_gen)
  echo "+ $id 0 $gen 1 1" > /sys/kernel/debug/lru_gen
}
n=0
for case in "1249 1 82" "1249 4 82" "3000 4 82"; do
for keep in 128 192 256; do
for order in tick-between tick-after; do
    n=$((n+1)); cg=/sys/fs/cgroup/wake$n; mkdir -p $cg
    rm -f in out; mkfifo in out
    ( echo $BASHPID > $cg/cgroup.procs; exec ./wake $case < in > out ) & pid=$!
    exec 3> in 4< out
    read -r ready <&4
    for run in 1 2 3 4; do
      # A turn that used all of it, then what every turn uses, a tick of the ageing between the two or after both; every
      # other run, what every turn uses alone.
      if [ $run = 1 ] || [ $run = 3 ]; then echo "all 4" >&3; read -r _ <&4; fi
      a0=$(date +%s%N)
      [ $order = tick-after ] || age wake$n
      a1=$(date +%s%N)
      echo touch >&3; read -r _ <&4
      age wake$n
      sleep 2
      in0=$(awk '/^pswpin/ {print $2}' /proc/vmstat)
      t0=$(date +%s%N)
      for try in $(seq 1 200); do
        left=$(( $(cat $cg/memory.current) - keep * 1048576 ))
        [ $left -gt 1048576 ] || break
        [ $left -lt 67108864 ] || left=67108864
        echo $left > $cg/memory.reclaim 2>/dev/null || true
      done
      t1=$(date +%s%N)
      sleep 1
      in1=$(awk '/^pswpin/ {print $2}' /proc/vmstat)
      echo touch >&3; read -r took <&4
      in2=$(awk '/^pswpin/ {print $2}' /proc/vmstat)
      echo "order=$order case=[$case] keep=$keep run=$run held=$(( $(cat $cg/memory.current) / 1048576 )) MiB swapped=$(( $(cat $cg/memory.swap.current) / 1048576 )) MiB age=$(( (a1-a0)/1000000 )) ms park=$(( (t1-t0)/1000000 )) ms wake=$took ms back=$(( (in2-in1) / 256 )) MiB"
    done
    exec 3>&- 4<&-; wait $pid || true
done
done
done
