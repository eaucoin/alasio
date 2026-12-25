#!/usr/bin/env bash
# What CRIU got wrong in the benchmark's tasks, each as a small program of its own, saved and restored by
# `criu` alone: no container, no bayma, no store. A line of results.jsonl for each try. Run as root.
#
#   reproduce/run.sh <out.jsonl> <logs> [tries]
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
out=$1 logs=$2 tries=${3:-10}
work=$(mktemp -d)
for program in timers processes threads locks; do gcc -O2 -pthread -o "$work/$program" "$here/$program.c" || exit 1; done
ulimit -u unlimited -n 65536 -i unlimited
sysctl -qw kernel.pid_max=4194304 kernel.threads-max=200000 vm.max_map_count=1000000 fs.pipe-user-pages-soft=0

# <name> <try> <seconds before the save> <way: whole or lazy> <program and arguments...>
once() {
  local name=$1 number=$2 nap=$3 way=$4; shift 4
  local dir="$work/$name-$number" said="" ok=false pid
  mkdir -p "$dir/images"
  setsid "$@" >"$dir/out" 2>&1 </dev/null & pid=$!
  sleep "$nap"
  if [ "$way" = unsaved ]; then
    # The control: the same program, left alone.
    [ "$name" = timers ] || kill -USR1 "$pid"
    wait "$pid" 2>/dev/null
    said=$(grep ' of ' "$dir/out" | tail -n 1)
    [[ $said =~ ^([0-9]+)\ of\ ([0-9]+)\  ]] && [ "${BASH_REMATCH[1]}" = "${BASH_REMATCH[2]}" ] && ok=true
  elif ! criu dump --tree "$pid" --images-dir "$dir/images" --log-file dump.log -v4 >/dev/null 2>&1; then
    said="dump: $(grep -m 3 'Error' "$dir/images/dump.log" | tr '\n' ' ')"; kill -9 -- "-$pid" 2>/dev/null
  else
    wait "$pid" 2>/dev/null
    # The dumped children go to init, which takes a moment to let their pids go.
    sleep 3
    local lazy=() daemon=""
    if [ "$way" = lazy ]; then criu lazy-pages --images-dir "$dir/images" --log-file lazy.log -v4 >/dev/null 2>&1 & daemon=$!; sleep 1; lazy=(--lazy-pages); fi
    if ! criu restore --images-dir "$dir/images" --log-file restore.log -v4 --restore-detached "${lazy[@]}" >/dev/null 2>&1; then
      said="restore: $(grep -m 3 'Error' "$dir/images/restore.log" | tr '\n' ' ')"
    else
      [ "$name" = timers ] || { sleep 1; kill -USR1 "$pid"; }
      for _ in $(seq 60); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
      said=$(tail -n 1 "$dir/out")
      [[ $said =~ ^([0-9]+)\ of\ ([0-9]+)\  ]] && [ "${BASH_REMATCH[1]}" = "${BASH_REMATCH[2]}" ] && ok=true
    fi
    kill -9 -- "-$pid" 2>/dev/null; [ -z "$daemon" ] || kill "$daemon" 2>/dev/null
  fi
  jq --null-input --compact-output --arg name "$name-$way" --argjson run "$number" --argjson ok "$ok" --arg said "$said" --arg command "$(basename "$1") ${*:2}" \
    '{fixture: $name, size_mib: 0, run: $run, phase: "reproduce", ok: $ok, failure: (if $ok then null else $said end), said: $said, command: $command}' | tee --append "$out"
  if [ "$ok" = false ]; then mkdir -p "$logs/$name-$number"; for log in dump restore lazy; do tail -n 400 "$dir/images/$log.log" >"$logs/$name-$number/$log.log" 2>/dev/null; done; fi
  rm -rf "$dir"
}

# A record lock, held through a save and a restore with --file-locks: of a process, and of one that maps the locked file too.
locked() {
  local number=$1 way=$2; local dir="$work/locks-$way-$number" said="" ok=false pid
  mkdir -p "$dir/images"
  local mapped=(); [ "$way" = mapped ] && mapped=(mapped)
  setsid "$work/locks" "$dir/file" 6 "${mapped[@]}" >"$dir/out" 2>&1 </dev/null & pid=$!; sleep 2
  if ! criu dump --tree "$pid" --images-dir "$dir/images" --log-file dump.log -v4 --file-locks >/dev/null 2>&1; then said="dump: $(grep -m 3 'Error' "$dir/images/dump.log" | tr '\n' ' ')"
  else
    sleep 2
    if ! criu restore --images-dir "$dir/images" --log-file restore.log -v4 --file-locks --restore-detached >/dev/null 2>&1; then said="restore: $(grep -m 3 'Error' "$dir/images/restore.log" | tr '\n' ' ')"
    else sleep 8; said=$(tail -n 1 "$dir/out"); [ "$said" = "1 of 1 locks held" ] && ok=true; fi
  fi
  jq --null-input --compact-output --arg name "locks-$way" --argjson run "$number" --argjson ok "$ok" --arg said "$said" '{fixture: $name, size_mib: 0, run: $run, phase: "reproduce", ok: $ok, failure: (if $ok then null else $said end), said: $said, command: "locks 6 '$way'"}' | tee --append "$out"
  mkdir -p "$logs/locks-$way-$number"; cp "$dir/images/"*.log "$logs/locks-$way-$number/"
}
for number in $(seq "$tries"); do locked "$number" process; locked "$number" mapped; done

for number in $(seq "$tries"); do once timers "$number" 2 whole "$work/timers" 2000; once timers "$((number + 100))" 2 unsaved "$work/timers" 2000; done
for count in 200 400 500 600 700 1000; do once "processes-$count" 1 8 whole "$work/processes" "$count"; once "processes-$count" 101 8 unsaved "$work/processes" "$count"; done
for count in 1000 4000 10000; do once "threads-$count" 1 5 whole "$work/threads" "$count"; once "threads-$count" 2 5 lazy "$work/threads" "$count"; done
