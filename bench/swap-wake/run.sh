#!/bin/bash
# Bringing a parked program's memory back before it is touched, by reading its memfd from outside it.
set -uo pipefail
cd "$(dirname "$0")"
uname -r; nproc; swapoff -a
gcc -O2 -pthread -o wake wake.c
file=/var/lib/wake-swap; fallocate -l 8G $file; chmod 600 $file
loop=$(losetup --find --show --direct-io=on $file)
printf '0 %s crypt aes-xts-plain64 %s 0 %s 0\n' $(( $(stat -c %s $file) / 512 )) "$(od -An -tx1 -N64 /dev/urandom | tr -d ' \n')" "$loop" | dmsetup create wake-swap
mkswap /dev/mapper/wake-swap >/dev/null; swapon /dev/mapper/wake-swap
echo N > /sys/module/zswap/parameters/enabled || true
n=0
for size in 1249 3000; do
for cluster in 3 5; do
echo $cluster > /proc/sys/vm/page-cluster
n=$((n+1)); cg=/sys/fs/cgroup/wake$n; mkdir -p $cg; rm -f in out; mkfifo in out
( echo $BASHPID > $cg/cgroup.procs; exec ./wake $size 256 $size < in > out ) & 
exec 3> in 4< out; read -r ready <&4
pid=$(cat $cg/cgroup.procs | head -1)
fd=$(ls -l /proc/$pid/fd | awk '/memfd/ {print $9; exit}')
for readers in 0 4 8 16 32; do
for lead in 0 3; do
  for try in $(seq 1 200); do
    left=$(( $(cat $cg/memory.current) - 192 * 1048576 )); [ $left -gt 1048576 ] || break
    [ $left -lt 67108864 ] || left=67108864
    echo $left > $cg/memory.reclaim 2>/dev/null || true
  done
  held=$(( $(cat $cg/memory.current) / 1048576 ))
  sleep 1; r0=$(date +%s%N); jobs=()
  # In turns of 4 MiB each, so all go forward together.
  python3 - $readers $pid $fd $size <<'E' &
import os,sys,threading
n,pid,fd,size=map(int,sys.argv[1:])
if n:
  f=os.open(f"/proc/{pid}/fd/{fd}",os.O_RDONLY); it=iter(range(0,size<<20,1<<20)); lock=threading.Lock()
  def go():
    b=bytearray(1<<20)
    while True:
      with lock: o=next(it,None)
      if o is None: return
      os.preadv(f,[b],o)
  t=[threading.Thread(target=go) for _ in range(n)]
  [x.start() for x in t]; [x.join() for x in t]
E
  reader=$!
  sleep $lead
  echo touch >&3; read -r took <&4
  wait $reader; r1=$(date +%s%N)
  echo "size=$size cluster=$cluster readers=$readers lead=$lead held=$held touch=$took ms all=$(( (r1-r0)/1000000 - lead*1000 )) ms after=$(( $(cat $cg/memory.current) / 1048576 ))"
done; done
exec 3>&- 4<&-; sleep 2
done; done
swapoff -a; fio --name=r --filename=$file --rw=read --bs=1M --iodepth=16 --direct=1 --ioengine=libaio --runtime=8 --time_based | grep -E "READ|IOPS"
fio --name=r --filename=$file --rw=read --bs=32k --iodepth=1 --direct=1 --ioengine=libaio --runtime=8 --time_based | grep -E "READ|IOPS"
