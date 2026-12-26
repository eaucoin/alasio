#!/bin/bash
# A workspace mount's memory while a session fills a large mapped file, the store as slow as S3: run.sh NAME MEMORY_MAX GOMEMLIMIT JUICEFS_OPTIONS...
set -u
name=$1 limit=$2 go=${3#-}; shift 3
out=results/$name; mkdir -p "$out"; root=/mnt/$name; cache=/var/tmp/cache-$name; mkdir -p "$root" "$cache"
meta=redis://127.0.0.1:6379/$((RANDOM % 15 + 1))
redis-cli -u "$meta" flushdb >/dev/null
juicefs format --storage s3 --bucket http://127.0.0.1:9100/$name --access-key minioadmin --secret-key minioadmin "$meta" "$name" >"$out/format.log" 2>&1 || { tail "$out/format.log"; exit 1; }
unit=mount-$name
props=(); bdi=; fill=5G; IFS=, read -r limit more <<<"$limit"; for each in ${more//,/ }; do case $each in lru_gen=*) echo "${each#*=}" >/sys/kernel/mm/lru_gen/enabled;; bdi=*) bdi=${each#*=};; fill=*) fill=${each#*=};; *) props+=(-p "$each");; esac; done
systemd-run --unit "$unit" -p MemoryMax="$limit" "${props[@]}" -p MemorySwapMax=0 ${go:+-E GOMEMLIMIT=$go} --collect sh -c "exec juicefs mount --no-bgjob --metrics 127.0.0.1:9567 --bucket http://127.0.0.1:9100/$name --cache-dir $cache $* '$meta' $root >$PWD/$out/juicefs.log 2>&1"
for _ in $(seq 60); do mountpoint -q "$root" && break; sleep 0.5; done
# How much of the host's dirty memory the mount may hold: FUSE's own limit is 1 % and strict.
info=/sys/class/bdi/$(mountpoint -d "$root"); grep . "$info"/{max_ratio,strict_limit,read_ahead_kb} >"$out/bdi.txt"
[ -z "$bdi" ] || { echo 0 >"$info/strict_limit"; echo "$bdi" >"$info/max_ratio"; grep . "$info"/{max_ratio,strict_limit} >>"$out/bdi.txt"; }
group=/sys/fs/cgroup/system.slice/$unit.service
( while [ -e "$group/memory.stat" ]; do
    awk -v t="$(date +%s.%N)" -v cur="$(cat "$group/memory.current" 2>/dev/null)" '/^(anon|file|kernel|file_mapped|file_dirty|file_writeback|shmem|sock|slab|workingset_refault_file) / { s = s " " $1 "=" int($2 / 1048576) } END { print t, "current=" int(cur / 1048576) s }' "$group/memory.stat" 2>/dev/null
    curl -s -m 1 127.0.0.1:9567/metrics 2>/dev/null | awk '/^juicefs_(used_buffer_size_bytes|store_cache_size_bytes|go_memstats_heap_inuse_bytes|go_memstats_heap_alloc_bytes|go_memstats_next_gc_bytes|object_request_uploading|blockcache_bytes)/ { sub(/\{.*\}/, "", $1); printf " %s=%d", $1, $2 / ($1 ~ /bytes/ ? 1048576 : 1) } END { print "" }'
    sleep 1; done ) >"$out/samples.txt" &
sampler=$!
began=$(date +%s)
systemd-run --quiet --scope -p MemoryMax="$fill" timeout 900 ./fill "$root/table" 512 >"$out/fill.txt" 2>&1; code=$?
[ -e "$group/memory.events" ] && cp "$group/memory.events" "$out/events.txt" && cat "$group/memory.peak" >>"$out/events.txt"
echo "$name: fill ended $code after $(($(date +%s) - began)) s; $(tr '\n' ';' <"$out/fill.txt"); $(tr '\n' ' ' <"$out/events.txt" 2>/dev/null); lru_gen $(cat /sys/kernel/mm/lru_gen/enabled); most $(sed 's/.*current=//' "$out/samples.txt" | grep -E '^[0-9]' | cut -d' ' -f1 | sort -n | tail -1) MiB; objects put $(tail -40 "$out/juicefs.log" | wc -l) log lines; $(tr '\n' ' ' <"$out/bdi.txt")" | tee -a results/said.txt
systemctl stop "$unit" 2>/dev/null; umount -l "$root" 2>/dev/null; kill $sampler 2>/dev/null; rm -rf "$cache"
dmesg | grep -iE "oom-kill|out of memory" | tail -3 | cut -c1-250 >>"$out/events.txt"
true
