#!/usr/bin/env bash
# What gVisor got wrong in the benchmark's programs, as a small program of its own, saved and restored by runsc alone: no
# bayma, no store. A line of results.jsonl for each try of each release. Run as root.
#
#   reproduce/run.sh <out.jsonl> <logs> [tries]
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$1 logs=$2 tries=${3:-5}
work=$(mktemp -d); upstream=https://storage.googleapis.com/gvisor/releases/release
mkdir -p "$work/bundle/rootfs/out"; gcc -O2 -static -o "$work/bundle/rootfs/decommit" "$here/decommit.c" || exit 1
fetch() { mkdir -p "$work/$1"; curl -fsSL "$2" | tar --zstd -xf - -C "$work/$1" || exit 1; "$work/$1/runsc" --version | head -n 1; }
fetch gvisor "$upstream/20261223.0/x86_64/gvisor.tar.zstd"
fetch gvisor-base "$upstream/20261102.0/x86_64/gvisor.tar.zstd"
fetch gvisor-fork https://github.com/eaucoin/gvisor/releases/download/release-20261102.0-eaucoin.15/gvisor-x86_64.tar.zstd
(cd "$work/bundle" && "$work/gvisor/runsc" spec -- /decommit 1024 /out/said && jq '.root.readonly = false | .process.terminal = false' config.json >c && mv c config.json)

once() { # <release> <way: loaded or background> <try>
  local release=$1 way=$2 number=$3 id=$1-$2-$3 said="" ok=false flags=()
  local dir="$work/$id"; mkdir -p "$dir/image" "$dir/log"; rm -f "$work/bundle/rootfs/out/said"
  local runsc=("$work/$release/runsc" --root="$dir/root" --network=none --platform=systrap --overlay2=none --file-access=shared "--debug-log=$dir/log/" )
  [ "$way" = background ] && flags=(--background)
  "${runsc[@]}" run --detach --bundle="$work/bundle" "$id" >"$dir/out" 2>&1 </dev/null
  for _ in $(seq 60); do grep -q ready "$work/bundle/rootfs/out/said" 2>/dev/null && break; sleep 0.5; done
  sleep 1
  if ! "${runsc[@]}" checkpoint --image-path="$dir/image" "$id" >>"$dir/out" 2>&1; then said="save: $(tail -n 2 "$dir/out" | tr '\n' ' ')"
  else
    "${runsc[@]}" delete --force "$id" >/dev/null 2>&1; sleep 3; sync; echo 1 >/proc/sys/vm/drop_caches
    if ! "${runsc[@]}" restore --detach --bundle="$work/bundle" --image-path="$dir/image" ${flags[@]+"${flags[@]}"} "$id" >>"$dir/out" 2>&1 </dev/null; then said="restore: $(tail -n 2 "$dir/out" | tr '\n' ' ')"
    else
      for _ in $(seq 60); do grep -q ' of ' "$work/bundle/rootfs/out/said" && break; sleep 1; done
      said=$(tail -n 1 "$work/bundle/rootfs/out/said")
      [[ $said =~ ^([0-9]+)\ of\ ([0-9]+)\ .*\;\ 0\ pages ]] && [ "${BASH_REMATCH[1]}" = "${BASH_REMATCH[2]}" ] && ok=true
    fi
  fi
  "${runsc[@]}" kill "$id" KILL >/dev/null 2>&1; sleep 1; "${runsc[@]}" delete --force "$id" >/dev/null 2>&1
  jq --null-input --compact-output --arg system "$release" --arg name "decommit-$way" --argjson run "$number" --argjson ok "$ok" --arg said "$said" \
    '{system: $system, fixture: $name, size_mib: 1024, run: $run, phase: "reproduce", ok: $ok, failure: (if $ok then null else $said end), said: $said}' | tee --append "$out"
  if [ "$ok" = false ]; then mkdir -p "$logs/$id"; cp "$dir/out" "$logs/$id/" 2>/dev/null; fi
  rm -rf "$dir"
}
for number in $(seq "$tries"); do for release in gvisor gvisor-base gvisor-fork; do for way in background loaded; do once "$release" "$way" "$number"; done; done; done
rm -rf "$work"
exit 0
