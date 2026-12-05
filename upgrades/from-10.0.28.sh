#!/usr/bin/env bash
# An installation of alasio 10.0.28 upgraded to this release, with what the release needs done
# by hand around its upgrade: what the box's cut-over runs, and what the end-to-end run's
# upgrade shard proves, on an installation of 10.0.28 it put data in (test/e2e/alasio.test.ts).
# Run as root on the host, kubectl reaching the cluster (KUBECONFIG=/etc/rancher/k3s/k3s.yaml
# for k3s on this machine). Everything is recorded in OUT, which is to be on a disk that
# outlives a restart of the machine, as /tmp may not.
#
#   UPGRADE=<command> UPGRADE_CHECK=<command> CONFIG=<file> OUT=<dir> [FAIL_AT=<point>] upgrades/from-10.0.28.sh
#
# CONFIG is the configuration's file, the owner's alasio/config.json, which UPGRADE upgrades
# by and the steps below read, and change where they say.
#
# UPGRADE runs the release's upgrade as the configuration's owner, which replaces alasio,
# ending the turn it runs, with this release's: started at its count where that is fixed, or,
# where KEDA scales it, once an update, event or bound harness wakes it. UPGRADE_CHECK proves,
# before the upgrade, that it can, and that the release accepts the installation as it is. On
# a machine whose node is on the owner's PATH alone, as sudo's secure_path drops it:
#
#   as='sudo -u <owner> env HOME=/home/<owner> PATH=<node bin>:/usr/local/bin:/usr/bin:/bin'
#   UPGRADE="$as npx --yes alasio@<v> upgrade --timeout 30m"
#   UPGRADE_CHECK="$as npx --yes alasio@<v> upgrade --check && sudo -u <owner> sudo -n true"
#
# the last proving that the owner's sudo asks for no password, which the upgrade does what it
# does as root through. FAIL_AT=before-the-point-of-no-return fails the run there, once every
# step before the upgrade has run; FAIL_AT=past-the-point-of-no-return past it, before the
# upgrade; and FAIL_AT=after-the-upgrade once the upgrade is through, before what follows it:
# as the upgrade shard rehearses a failure at each.
#
# It upgrades main alone, as alasio upgrade does, which refuses while a branch environment
# 10.0.28 made exists: it refuses then too, before it changes anything. Delete each first
# (alasio branch delete <name>), and make it again once upgraded.
#
# The changes this release is made of add their steps to it, with what those steps need:
# before the point of no return, past it, before the upgrade, and once the upgrade is
# through, after it. Each change's steps are a section of their own below, between its BEGIN
# and END lines, which the flow at the end of the script calls. None changes, before the
# point of no return, what a run that fails there would have to make again: a step that does
# brings what makes it again, for the flow to run as such a run ends. Two have steps: the
# object store snapshotted before the upgrade, before the point of no return and past it, its
# compaction paused again once the upgrade is through; and the session image's layers mounted
# anew, under FUSE passthrough, once the upgrade is through, after that pause.
#
# Run again, it goes on from where it stopped: a run that failed before the point of no
# return starts over. Once past it (OUT/point-of-no-return), a run again goes on from there,
# and once the upgrade went through (OUT/upgraded), with what follows it alone. OUT is this
# cut-over's alone, as OUT/cut-over says: one holding another cut-over's record is refused.
set -euo pipefail
umask 077
: "${UPGRADE:?the upgrade of the release, run as the owner of the configuration}" "${UPGRADE_CHECK:?a command proving UPGRADE can run}" "${CONFIG:?the file of the configuration}" "${OUT:?where to record}"
mkdir -p "$OUT"
# Everything the cut-over keeps in OUT but its log (events.log): its record of whose it is (cut-over), each step's marker,
# what a run again reads, and what it says of each step. An OUT that names no cut-over yet holds any of these is another's.
RECORDS="cut-over point-of-no-return upgrade upgrade.log upgrade-check.log upgraded object-store object-store-snapshotted
object-store-unsnapshotted object-store-replicas object-store-replicas.read remount.log manager-before layers-before
layers-before.part containers-before containers-before.part unmounted remounted"
log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$OUT/events.log" >&2; }
fail() {
  log "FAILED: $*"
  exit 1
}
# Whether UPGRADE_CHECK passes now, what it said in OUT/upgrade-check.log.
accepted() { bash -c "$UPGRADE_CHECK" >"$OUT/upgrade-check.log" 2>&1; }

# BEGIN the object store snapshotted before the upgrade.
#
# The bundled object store holds Neon's, the lake's, the backups', workspace storage's and the
# session snapshots' data, of which nothing else keeps all. An upgrade that starts its parts on
# another SeaweedFS than the one they run, as this release's STORE_IMAGE may be, lets the new one
# write what the old did not (as 4.54 wrote its filer configuration's second version and its
# masters' topology id over 4.48's). So, where it does (STORE_SNAPSHOT_WHEN=changed, unless told
# always or never), past the point of no return, before the upgrade, the store is stopped and
# snapshotted as the SeaweedFS it ran left it, under STORE_SNAPSHOT (OUT/object-store unless
# given), from which the restore the snapshot carries (restore.sh) puts every part's volume back
# as it was, for that SeaweedFS to serve every bucket as it did.
#
# A copy of the volume servers' volumes would take as much again of the disk as they do; the
# snapshot takes next to nothing as it is taken, as SeaweedFS changes none of a volume's data file
# (<volume>.dat) but by appending to it, and by writing its first bytes, its superblock, as its
# replication is configured; a compaction writes the volume anew and renames it over the old one,
# and a volume deleted is unlinked. So each data file is hard-linked, which holds it whole through
# a rename or an unlink, and its size and its first HEAD_BYTES are kept beside; every other file,
# each volume's index and its info among them, and the masters' and the filers' store's volumes
# whole, is copied, and the mode and owner of every file and directory of each claim kept beside
# (modes), which the restore gives back what it puts back. The restore cuts each data file back to
# its size and writes its head back. The snapshot would hold more of the disk as the store
# compacted or deleted the volumes it shares, each then its own, up to what they held: so the
# store's compaction, which its masters ask of the volume servers, deleting what is empty with it,
# is paused from as the snapshot is taken (volume.vacuum.disable), on the SeaweedFS it ran, and
# again as soon as the upgrade has started the masters on STORE_IMAGE, watched for while the
# upgrade runs, as a master does its first compaction some 14 minutes after it starts, and once
# more once the upgrade is through, until the snapshot is deleted or restored. A master that
# restarts meanwhile forgets it, its pause held in its memory alone: `alasio status` says so, and
# that pause.sh, beside the snapshot, pauses it again and tells the ConfigMap so. The compaction
# paused, the store keeps what is deleted of it until the snapshot is deleted: some 9 GiB a day on
# the box, which the 48 hours it is kept for come to.
#
# Before the point of no return, changing nothing but making STORE_SNAPSHOT and pulling
# STORE_IMAGE onto this machine, as the upgrade would, so that none of the store's parts waits on
# the pull once it is stopped, nor an image that cannot be pulled fails it there: each claim of the
# parts that keep a volume, the masters', the volume servers' and the filers' store's, a directory
# of this machine, as local-path keeps a volume, on the filesystem STORE_SNAPSHOT is on, as a hard
# link is made on its own; and that filesystem's room for what the snapshot copies and a tenth
# more, leaving STORE_FLOOR_BYTES (60 GiB, the floor this machine's owner keeps free) free. A
# claim kept otherwise, or elsewhere, too little room, or an image not pulled, fails the run
# there, saying which. A store not bundled, or not to be snapshotted, is neither stopped nor
# snapshotted, as OUT/object-store-unsnapshotted says.
#
# Past it: the filers stopped first, which write to the other parts, then the volume servers, the
# masters and the filers' store, each its pods gone, so that each volume is snapshotted as its
# part left it; the image the masters ran kept (STORE_SNAPSHOT/image), and the count of each part
# (OUT/object-store-replicas, as first read); each claim snapshotted to STORE_SNAPSHOT/<claim>,
# into STORE_SNAPSHOT/<claim>.partial while it is, each step of it failing it, and checked whole
# against the claim before it is renamed: every file there, of its size, each volume's data the
# very file and every other a copy, each data file's size and head kept. How much it linked and
# copied and how long it took said: its files (files/), the size of each data file (sizes), its
# head (heads/), and the modes and owners (modes). Then the restore, the deletion and the pause
# written beside (restore.sh, delete.sh, pause.sh), every directory of the snapshot written by root
# alone, and the ConfigMap STORE_SNAPSHOT_CONFIGMAP made, of where the snapshot is, when it was
# taken, from when it may be deleted, the floor, what it copied and the data files it links, by
# which `alasio status` says it and how much of the disk it holds of its own, as the owner. For
# that, OUT and every directory of the snapshot are made searchable by the owner's group alone,
# none listable, where that group is the owner's own, of no other account; root's alone where it
# is not, `alasio status` then saying it cannot read them; and no file it copied is readable by
# any other account. OUT/object-store-snapshotted says it all was. Then each part started again,
# at its count, in the order its peers need: the filers' store, the masters, the volume servers,
# the filers, each ready, at the image its StatefulSet says, before the next starts, and the
# compaction paused. So the upgrade finds the store answering, as it reads what it does of it
# before it changes it, the snapshots the sandbox gateway names among them, and then starts each
# part again on STORE_IMAGE, as its StatefulSet says; meanwhile, and once it is through, the
# compaction paused again, and the ConfigMap says from when. The gateways run on, failing each
# request while the parts behind them are stopped. Meanwhile Neon's safekeepers and pageservers
# keep on their own volumes what they would upload, and upload it once the store answers; what
# else would write the store fails, and writes again: workspace storage's JuiceFS, the node
# agents' snapshots, the lake's loads; and a read fails, a Neon compute's of a layer its
# pageserver no longer holds among them. Run in a quiet hour, nothing is lost. The snapshot is of
# the store as it was stopped: what is written once it started again is in none, and a restore
# drops it, Neon's uploads among it. A run again snapshots again what was not snapshotted whole,
# and once OUT/object-store-snapshotted says it was, nothing, but starts each part again as above,
# which a part running at its count already is, at the image it runs then, STORE_IMAGE where an
# upgrade that failed got so far; should the upgrade fail, the store runs on what it ran when it
# did.
#
# The restore (restore.sh --disaster-recovery) puts back the object store alone: Neon's
# safekeepers and pageservers, and workspace storage's metadata, in its Valkey, are ahead of it
# then, holding what the store no longer does. So it refuses unless told it is a disaster's
# recovery, and unless every part of the store is stopped, its StatefulSets at none; it refuses a
# symbolic link in the snapshot or in a claim's directory, which it would write through; and it
# suspends the CronJobs that make the dumps the recovery reads (DUMP_WRITERS), ending any of their
# Jobs that runs, and stops Neon's safekeepers and pageservers, before it changes anything,
# keeping their counts beside (neon-counts), for their recovery, which its last words say, with
# how to resume the CronJobs once it is through, as its failure past their suspension says too.
#
# It takes as long as the stop, the parts' grace, 30 s, at most; the snapshot, seconds and the
# copy of what is not a volume's data, the filers' store's the most; and the parts' start, a minute
# or so. The snapshot is kept STORE_KEEP_SECONDS (48 h), for the store to be seen well on
# STORE_IMAGE: delete.sh deletes it then, and its ConfigMap, resuming the compaction, and refuses
# to before, but where told (--under-floor) as its filesystem has less free than the floor and
# every part of the store is ready. Its pods' end, and each part's being ready, is waited for
# STOP_WAIT_SECONDS (10 min) at most, the end looked for every POLL_SECONDS (5).

NS=alasio
STORE_SNAPSHOT=${STORE_SNAPSHOT:-$OUT/object-store}
STORE_FLOOR_BYTES=${STORE_FLOOR_BYTES:-$((60 * 1024 * 1024 * 1024))}
STORE_KEEP_SECONDS=$((48 * 60 * 60))
STORE_SNAPSHOT_CONFIGMAP=alasio-object-store-snapshot
# The image of SeaweedFS this release runs the store on, as its configuration pins it (cli/src/manifests/config.ts).
STORE_IMAGE=chrislusf/seaweedfs:4.54@sha256:4b42c212543a0acd4c0e675215ecdcaf62a186ef98def76c7e12701871222d15
# When the store is snapshotted: where the upgrade changes the image its masters run (changed), always, or never.
STORE_SNAPSHOT_WHEN=${STORE_SNAPSHOT_WHEN:-changed}
# How long the compaction's pause is watched for while the upgrade runs, at most: its timeout's.
PAUSE_WATCH_SECONDS=${PAUSE_WATCH_SECONDS:-1800}
# The release this one is upgraded from, as the restore says it ran the store.
RELEASE_BEFORE=10.0.28
# What the cut-over asks the node's container runtime through, to pull an image onto this machine or say a container's pod:
# k3s's crictl.
CRICTL=${CRICTL:-k3s crictl}
HEAD_BYTES=8192
STOP_WAIT_SECONDS=${STOP_WAIT_SECONDS:-600}
POLL_SECONDS=${POLL_SECONDS:-5}
# How long the store's shell is given to answer, at most: its lock waits while another shell holds it.
STORE_SHELL_SECONDS=${STORE_SHELL_SECONDS:-120}
# The store's parts, by their StatefulSets, in the order they are stopped: what writes to the others first. The filers keep no volume.
STORE_PARTS="alasio-seaweedfs-filer alasio-seaweedfs-volume alasio-seaweedfs-master alasio-seaweedfs-filer-store"
# Their pods' components, as a selector's set.
STORE_COMPONENTS="seaweedfs-filer,seaweedfs-volume,seaweedfs-master,seaweedfs-filer-store"
# The gateways' Deployment, in whose buckets container weed shell runs.
GATEWAYS=alasio-seaweedfs
# Neon's parts that hold what they write to the store, by their StatefulSets, which a restore stops.
NEON_WRITERS="alasio-neon-safekeeper alasio-neon-pageserver"
# The CronJobs that write the dumps a restore's recovery reads, Neon's (alasio.dump, on the backups claim) and workspace storage's
# metadata's (juicefs dump), which a restore suspends before it stops Neon, so none dumps a Neon or a metadata engine halfway.
DUMP_WRITERS="alasio-neon-backup alasio-juicefs-dump"
k() { kubectl -n "$NS" "$@"; }
# What the restore and the deletion say, and how they fail: on stderr, as they run on their own.
say() { printf '%s\n' "$*" >&2; }
# The SeaweedFS of the image '$1', as said: SeaweedFS <version>.
seaweedfs_of() {
  local version=${1#*:}
  printf 'SeaweedFS %s' "${version%%@*}"
}
# The image the store's masters run, as their StatefulSet says.
store_image() { kubectl -n "$NS" get statefulset alasio-seaweedfs-master -o jsonpath='{.spec.template.spec.containers[?(@.name=="master")].image}'; }
refuse() {
  say "FAILED: $*"
  exit 1
}
# Whether alasio's namespace has no pod of the selector '$1' within '$2' seconds, looking every POLL_SECONDS.
gone() {
  local waited=0 listed
  while :; do
    listed=$(k get pod -l "$1" -o name) || fail "the pods of $1 in $NS could not be listed"
    [ -n "$listed" ] || return 0
    [ "$waited" -lt "$2" ] || return 1
    sleep "$POLL_SECONDS"
    waited=$((waited + POLL_SECONDS))
  done
}
# The filesystem the path '$1' is on, by where it is mounted.
mounted_at() { df --output=target "$1" | tail -n 1; }
# How the gateway's buckets container reaches the store's masters and filers, as its command says, the first time it does.
STORE_REACH='-master=[^ ]* -filer=[^ ;]*'
# Runs the store's shell commands '$1', locked, in a gateway's buckets container, as its own shell reaches the masters and the
# filers; fails where it cannot, the shell says an error, or it does not answer within STORE_SHELL_SECONDS, which it says.
store_shell() {
  local made reach said status
  made=$(kubectl -n "$NS" get deployment "$GATEWAYS" -o jsonpath='{.spec.template.spec.containers[?(@.name=="buckets")].command[2]}') || return 1
  [[ $made =~ $STORE_REACH ]] || return 1
  reach=${BASH_REMATCH[0]}
  # Bounded in the gateway's container itself, so that a shell given up there runs none of its commands later, once its lock
  # is let go, after another's; and here, a little longer, should kubectl not come back from it.
  said=$(printf 'lock\n%s\nunlock\n' "$1" | timeout "$((STORE_SHELL_SECONDS + 15))" kubectl -n "$NS" exec -i "deployment/$GATEWAYS" -c buckets -- sh -c "timeout $STORE_SHELL_SECONDS weed shell $reach" 2>&1) || {
    status=$?
    # timeout's own status, or the TERM it ends the shell by, as the container's timeout gives it.
    case "$status" in
      124 | 143) say "the store's shell did not answer within $STORE_SHELL_SECONDS s ($1), as its lock may be held by another shell" ;;
    esac
    return 1
  }
  # Read from a string, not a pipe, as grep -q ends at its first match, which would end what writes the pipe as it writes on.
  ! grep -qi 'error' <<<"$said"
}
# Each claim of the store's parts that keep a volume, and the directory of this machine it is, '<claim>\t<directory>' a line:
# the claim of each pod of their StatefulSets, data-<StatefulSet>-<ordinal>; none where the store is not bundled.
store_claims() {
  local claims named claim volume directory
  claims=$(k get pvc -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.spec.volumeName}{"\n"}{end}') ||
    fail "the claims of $NS could not be listed, so the object store's cannot be snapshotted"
  named=$(printf '%s\n' "$claims" | grep -E '^data-alasio-seaweedfs-(master|volume|filer-store)-[0-9]+'$'\t' || true)
  while IFS=$'\t' read -r claim volume; do
    [ -n "$claim" ] || continue
    directory=$(kubectl get pv "$volume" -o jsonpath='{.spec.hostPath.path}{.spec.local.path}') ||
      fail "the volume of the claim $claim, $volume, could not be read, so it cannot be snapshotted"
    [ -n "$directory" ] && [ -d "$directory" ] ||
      fail "the claim $claim is kept in no directory of this machine (its volume $volume says '$directory'), so the cut-over cannot snapshot it: copy the object store's volumes by hand, its parts stopped, and stop the cut-over from snapshotting them, as a run again past them does (date -u +%FT%TZ >OUT/object-store-snapshotted)"
    printf '%s\t%s\n' "$claim" "$directory"
  done <<<"$named"
}
# The store said not to be snapshotted, as '$1' says, and recorded so, for the steps past the point of no return to leave it be.
store_unsnapshotted() {
  log "$1"
  date -u +%FT%TZ >"$OUT/object-store-unsnapshotted"
}
# The claims store_claims says, where the store is to be snapshotted; none where the cut-over found it is not.
store_wanted() { [ -e "$OUT/object-store-unsnapshotted" ] || store_claims; }
store_snapshot_checked() {
  local listed copied=0 volumes=0 copies needed room at claim directory running
  listed=$(store_claims)
  if [ -z "$listed" ]; then
    log "the object store is not the bundled one: none of it to snapshot"
    return 0
  fi
  # Whether it is to be: where the upgrade changes the SeaweedFS its masters run, unless told otherwise.
  rm -f "$OUT/object-store-unsnapshotted"
  running=$(store_image) || fail "the image of the object store's masters could not be read"
  case "$STORE_SNAPSHOT_WHEN" in
    always) ;;
    never) store_unsnapshotted "the object store is told not to be snapshotted (STORE_SNAPSHOT_WHEN=never)"; return 0 ;;
    changed)
      if [ "$running" = "$STORE_IMAGE" ]; then
        store_unsnapshotted "the object store runs $(seaweedfs_of "$STORE_IMAGE") already, as this release does: none of it to snapshot (STORE_SNAPSHOT_WHEN=always snapshots it all the same)"
        return 0
      fi
      ;;
    *) fail "STORE_SNAPSHOT_WHEN is '$STORE_SNAPSHOT_WHEN', none of changed, always and never" ;;
  esac
  log "checking that the object store can be snapshotted, to $STORE_SNAPSHOT"
  mkdir -p "$STORE_SNAPSHOT"
  at=$(mounted_at "$STORE_SNAPSHOT")
  while IFS=$'\t' read -r claim directory; do
    [ "$(mounted_at "$directory")" = "$at" ] ||
      fail "the claim $claim is kept on $(mounted_at "$directory"), and $STORE_SNAPSHOT on $at, where its volumes cannot be hard-linked: give STORE_SNAPSHOT a directory on $(mounted_at "$directory")"
    [ ! -d "$STORE_SNAPSHOT/$claim" ] || continue
    copied=$((copied + $(find "$directory" -type f ! -name '*.dat' -printf '%s\n' | awk '{ total += $1 } END { print total + 0 }')))
    volumes=$((volumes + $(find "$directory" -type f -name '*.dat' | wc -l)))
  done <<<"$listed"
  # What is not a volume's data, and each volume's head.
  copies=$((copied + volumes * HEAD_BYTES))
  needed=$((copies + copies / 10))
  room=$(df --output=avail -B1 "$STORE_SNAPSHOT" | tail -n 1)
  [ $((room - needed)) -ge "$STORE_FLOOR_BYTES" ] ||
    fail "the snapshot of the object store copies $needed bytes with a tenth more, which would leave $((room - needed)) of the $room free on $at, under the $STORE_FLOOR_BYTES kept free (STORE_FLOOR_BYTES): make room there"
  log "the object store's snapshot links $volumes volumes' data and copies $copies bytes, leaving $((room - needed)) free on $at, of $room"
  log "pulling $(seaweedfs_of "$STORE_IMAGE") onto this machine ($STORE_IMAGE), for the store's parts to start on it at once"
  $CRICTL pull "$STORE_IMAGE" >/dev/null ||
    fail "$(seaweedfs_of "$STORE_IMAGE") ($STORE_IMAGE) could not be pulled onto this machine ($CRICTL pull), which the upgrade starts the object store's parts on: nothing is changed, and the cut-over run again pulls it again"
}
# The claim's directory '$1' snapshotted into '$2': its files (files/), each volume's data linked, every other file copied; the
# mode, owner and group of each file and directory under it (modes, '<path>\t<mode>\t<uid>\t<gid>' a line, its path under the
# directory), which the snapshot's own are not, as they are kept from other accounts; the size of each volume's data (sizes,
# '<path>\t<bytes>' a line) and its first HEAD_BYTES (heads/); each step failing it, and checked whole once done
# (store_snapshot_whole).
store_snapshot_claim() {
  local directory=$1 into=$2 path size
  mkdir -p "$into/heads" || return 1
  # Every file linked, each directory made as it is; then every file but a volume's data copied over its link.
  cp -al "$directory" "$into/files" || return 1
  (cd "$directory" && find . -mindepth 1 -printf '%P\t%m\t%U\t%G\n') >"$into/modes" || return 1
  : >"$into/sizes" || return 1
  while IFS= read -r -d '' path; do
    case "$path" in
      *.dat)
        size=$(stat -c %s "$directory/$path") || return 1
        printf '%s\t%s\n' "$path" "$size" >>"$into/sizes" || return 1
        mkdir -p "$(dirname "$into/heads/$path")" || return 1
        head -c "$HEAD_BYTES" "$directory/$path" >"$into/heads/$path" || return 1
        ;;
      *) cp -a --remove-destination "$directory/$path" "$into/files/$path" || return 1 ;;
    esac
  done < <(cd "$directory" && find . ! -type d -printf '%P\0')
  store_snapshot_whole "$directory" "$into"
}
# Whether the snapshot '$2' of the claim's directory '$1' is whole: every file of the directory there, of its size, and no
# other; each volume's data the very file, its size and its head kept; every other file a copy. Saying what is not.
store_snapshot_whole() {
  local directory=$1 into=$2 listed path size kept volumes=0
  listed=$(cd "$directory" && find . ! -type d -printf '%P\t%s\n' | LC_ALL=C sort) || return 1
  [ "$listed" = "$(cd "$into/files" && find . ! -type d -printf '%P\t%s\n' | LC_ALL=C sort)" ] ||
    { log "the snapshot of $directory does not hold its files, each of its size, and no other"; return 1; }
  while IFS=$'\t' read -r path size; do
    [ -n "$path" ] || continue
    case "$path" in
      *.dat)
        volumes=$((volumes + 1))
        [ "$into/files/$path" -ef "$directory/$path" ] || { log "the snapshot of $directory/$path is not linked to it"; return 1; }
        kept=$(awk -F '\t' -v path="$path" '$1 == path { print $2 }' "$into/sizes")
        [ "$kept" = "$size" ] || { log "the snapshot of $directory/$path keeps its size as '$kept', not $size"; return 1; }
        head -c "$HEAD_BYTES" "$directory/$path" | cmp -s - "$into/heads/$path" || { log "the snapshot of $directory/$path does not keep its head"; return 1; }
        ;;
      *) [ ! "$into/files/$path" -ef "$directory/$path" ] || { log "the snapshot of $directory/$path is linked to it, not a copy"; return 1; } ;;
    esac
  done <<<"$listed"
  [ "$(wc -l <"$into/sizes")" -eq "$volumes" ] || { log "the snapshot of $directory keeps the sizes of other volumes than its $volumes"; return 1; }
}
store_snapshotted_past() {
  local listed
  listed=$(store_wanted)
  [ -n "$listed" ] || return 0
  [ -e "$OUT/object-store-snapshotted" ] || store_snapshotted "$listed"
  store_started
  store_shell volume.vacuum.disable || fail "the object store's compaction could not be paused (volume.vacuum.disable, in weed shell): the cut-over run again pauses it"
  log "the object store's compaction paused, so its snapshot holds no more of the disk"
}
# The group of the configuration's owner, where it is theirs alone: of no other account, as its member or as its primary group; none
# where it is another's too, so that no other account searches the snapshot through it.
store_owner_group() {
  local owner gid members
  owner=$(stat -c %U "$CONFIG") || return 1
  gid=$(id -g "$owner") || return 1
  members=$(getent group "$gid" | cut -d: -f4) || return 1
  if awk -v owner="$owner" 'BEGIN { RS = "," } { sub(/\n$/, "") } $0 != "" && $0 != owner { found = 1 } END { exit !found }' <<<"$members" ||
    getent passwd | awk -F: -v gid="$gid" -v owner="$owner" '$4 == gid && $1 != owner { found = 1 } END { exit !found }'; then
    return 0
  fi
  getent group "$gid" | cut -d: -f1
}
store_snapshotted() {
  local listed=$1 part count claim directory started linked copied taken group
  log "stopping the object store, to snapshot it as $(seaweedfs_of "$(store_image)") left it: every request of it fails until it is started again"
  # Each part's count before the cut-over stopped it, kept as first read: a run again after a stop reads none.
  if [ ! -e "$OUT/object-store-replicas" ]; then
    : >"$OUT/object-store-replicas.read"
    for part in $STORE_PARTS; do
      count=$(k get statefulset "$part" -o jsonpath='{.spec.replicas}') || fail "the count of the object store's $part could not be read"
      printf '%s\t%s\n' "$part" "$count" >>"$OUT/object-store-replicas.read"
    done
    mv "$OUT/object-store-replicas.read" "$OUT/object-store-replicas"
  fi
  mkdir -p "$STORE_SNAPSHOT"
  [ -s "$STORE_SNAPSHOT/image" ] || store_image >"$STORE_SNAPSHOT/image" ||
    fail "the image of the object store's masters could not be read"
  for part in $STORE_PARTS; do
    k scale statefulset "$part" --replicas=0 >/dev/null || fail "the object store's $part could not be stopped"
    gone "app.kubernetes.io/component=${part#alasio-}" "$STOP_WAIT_SECONDS" || fail "the object store's $part did not stop within ${STOP_WAIT_SECONDS} s"
  done
  while IFS=$'\t' read -r claim directory; do
    [ ! -d "$STORE_SNAPSHOT/$claim" ] || continue
    rm -rf "$STORE_SNAPSHOT/$claim.partial"
    started=$(date +%s)
    store_snapshot_claim "$directory" "$STORE_SNAPSHOT/$claim.partial" ||
      fail "the claim $claim could not be snapshotted whole from $directory, and its snapshot is not taken: the cut-over run again snapshots it again"
    mv "$STORE_SNAPSHOT/$claim.partial" "$STORE_SNAPSHOT/$claim"
    linked=$(wc -l <"$STORE_SNAPSHOT/$claim/sizes")
    copied=$(find "$STORE_SNAPSHOT/$claim/files" -type f ! -name '*.dat' -printf '%s\n' | awk '{ total += $1 } END { print total + 0 }')
    log "snapshotted the object store's $claim, $linked volumes' data linked and $copied bytes copied, in $(($(date +%s) - started)) s, to $STORE_SNAPSHOT/$claim"
  done <<<"$listed"
  printf '%s\n' "$listed" >"$STORE_SNAPSHOT/claims"
  cp "$OUT/object-store-replicas" "$STORE_SNAPSHOT/counts"
  printf '%s\n' "$STORE_FLOOR_BYTES" >"$STORE_SNAPSHOT/floor"
  taken=$(date -u +%FT%TZ)
  printf '%s\n' "$taken" >"$STORE_SNAPSHOT/taken"
  store_snapshot_scripts
  # The data files it links, each by its path, and what it copied: what `alasio status` reads of how much of the disk it holds.
  : >"$STORE_SNAPSHOT/volumes"
  copied=0
  while IFS=$'\t' read -r claim directory; do
    awk -F '\t' -v files="$STORE_SNAPSHOT/$claim/files/" '{ print files $1 }' "$STORE_SNAPSHOT/$claim/sizes" >>"$STORE_SNAPSHOT/volumes"
    copied=$((copied + $(find "$STORE_SNAPSHOT/$claim/files" -type f ! -name '*.dat' -printf '%s\n' | awk '{ total += $1 } END { print total + 0 }')))
  done <<<"$listed"
  # Every directory of it, and OUT, written by root alone and searchable by the owner's group alone, as `alasio status` stats the
  # data files it links as the owner; none of it read by any other account: every file it copied of its own, but the data files
  # it shares with the store, which no other account reaches through it.
  group=$(store_owner_group) || fail "the group of $CONFIG's owner could not be read"
  find "$STORE_SNAPSHOT" -type f ! -path '*/files/*.dat' -exec chmod go-rwx {} +
  if [ -n "$group" ]; then
    find "$STORE_SNAPSHOT" -type d -exec chgrp "$group" {} + -exec chmod go-w,g-r,g+x,o-rwx {} +
    chgrp "$group" "$OUT"
    chmod g-rw,g+x,o-rwx "$OUT"
  else
    find "$STORE_SNAPSHOT" -type d -exec chmod go-rwx {} +
    chmod go-rwx "$OUT"
    log "the group of $CONFIG's owner is another account's too, so the snapshot is root's alone: alasio status cannot read what of the disk it holds"
  fi
  k delete configmap "$STORE_SNAPSHOT_CONFIGMAP" --ignore-not-found >/dev/null || fail "the ConfigMap $STORE_SNAPSHOT_CONFIGMAP could not be deleted to be made anew"
  k create configmap "$STORE_SNAPSHOT_CONFIGMAP" --from-literal=path="$STORE_SNAPSHOT" --from-literal=taken="$taken" \
    --from-literal=keepUntil="$(date -u -d "@$(($(date -d "$taken" +%s) + STORE_KEEP_SECONDS))" +%FT%TZ)" \
    --from-literal=floorBytes="$STORE_FLOOR_BYTES" --from-literal=copiedBytes="$copied" --from-file=volumes="$STORE_SNAPSHOT/volumes" >/dev/null ||
    fail "the ConfigMap $STORE_SNAPSHOT_CONFIGMAP, by which alasio status says the snapshot, could not be made"
  date -u +%FT%TZ >"$OUT/object-store-snapshotted"
  log "the object store snapshotted, to $STORE_SNAPSHOT: restore.sh --disaster-recovery there puts it back, its parts stopped; delete.sh may delete it from $(date -u -d "@$(($(date -d "$taken" +%s) + STORE_KEEP_SECONDS))" +%FT%TZ)"
}
# Once the upgrade is through: the compaction, which the masters it started on STORE_IMAGE may not know is paused, paused again,
# and the ConfigMap told from when, which `alasio status` reads it by.
store_vacuum_paused_after() {
  local listed
  # Assigned apart, so that a listing that fails stops the cut-over, as it says, rather than reads as a store not snapshotted.
  listed=$(store_wanted)
  [ -n "$listed" ] || return 0
  store_vacuum_pause || fail "the object store's compaction could not be paused on $(seaweedfs_of "$STORE_IMAGE"): the cut-over run again pauses it"
  log "the object store's compaction paused on $(seaweedfs_of "$STORE_IMAGE"), until its snapshot is deleted"
}
# While the upgrade runs: the compaction paused as soon as the upgrade has rolled the masters, each ready at the revision it rolled
# them to, which forget the pause as they start, before their first compaction, some 14 minutes after they start, which an
# upgrade that goes on longer would let through; looked for every POLL_SECONDS, for PAUSE_WATCH_SECONDS at most, beside the
# upgrade, which ends it once it is through. Masters it does not roll keep the pause they have. Told to end, it looks no more,
# but a pause it has begun is ended, and said, first: bash runs its TERM trap only once the command it runs then has ended.
store_vacuum_watched() {
  local waited=0 ended= before rolled current count updated ready said said_before=
  trap 'ended=1' TERM
  before=$(k get statefulset alasio-seaweedfs-master -o jsonpath='{.status.updateRevision}' 2>/dev/null || true)
  while [ -z "$ended" ] && [ "$waited" -lt "$PAUSE_WATCH_SECONDS" ]; do
    # Its revision to roll to, the one it runs, its count, and those updated and ready.
    # kubectl ends its jsonpath with no newline, so read says it met the end: what it read is kept all the same.
    IFS=/ read -r rolled current count updated ready < <(k get statefulset alasio-seaweedfs-master -o jsonpath='{.status.updateRevision}/{.status.currentRevision}/{.spec.replicas}/{.status.updatedReplicas}/{.status.readyReplicas}' 2>/dev/null || true) || true
    if [ -z "$ended" ] && [ -n "$rolled" ] && [ "$rolled" != "$before" ] && [ "$current" = "$rolled" ] && [ -n "$count" ] && [ "$updated" = "$count" ] && [ "$ready" = "$count" ]; then
      # What the pause says of its failure kept, to be said here, on the terminal and in the log, as the cut-over says all.
      if said=$(store_vacuum_pause 2>&1); then
        log "the object store's compaction paused on $(seaweedfs_of "$(store_image)") as the upgrade rolled its masters, while it runs on"
        return 0
      fi
      # Each failure said once, as it is looked at again every POLL_SECONDS.
      if [ "${said%%$'\n'*}" != "$said_before" ]; then
        said_before=${said%%$'\n'*}
        log "the object store's compaction is not paused yet as the upgrade rolled its masters: ${said_before:-its pause failed, saying nothing}; it is paused once the upgrade is through, if not before"
      fi
    fi
    # The wait between two looks, which being told to end cuts short.
    sleep "$POLL_SECONDS" &
    wait $! || kill $! 2>/dev/null || true
    waited=$((waited + POLL_SECONDS))
  done
}
# The watch of the compaction's pause beside the upgrade, where it was started, ended: told to, and waited for, a pause it began
# ended and said.
store_vacuum_unwatched() {
  [ -n "${watcher:-}" ] || return 0
  kill -TERM "$watcher" 2>/dev/null || true
  wait "$watcher" 2>/dev/null || true
  watcher=
}
# The store's compaction paused (volume.vacuum.disable), and the ConfigMap told from when, which `alasio status` reads it by;
# saying which failed. As the cut-over pauses it, and pause.sh again, where a master started anew has forgotten it.
store_vacuum_pause() {
  store_shell volume.vacuum.disable || { say "the store's shell did not pause its compaction (volume.vacuum.disable)"; return 1; }
  kubectl -n "$NS" patch configmap "$STORE_SNAPSHOT_CONFIGMAP" --type merge -p "{\"data\":{\"vacuumPausedAt\":\"$(date -u +%FT%TZ)\"}}" >/dev/null ||
    { say "the ConfigMap $STORE_SNAPSHOT_CONFIGMAP could not be told the compaction is paused"; return 1; }
}
# pause.sh: the store's compaction paused again, as a master started since the cut-over has forgotten it, its snapshot '$1' kept.
store_vacuum_paused_again() {
  [ -r "$1/taken" ] || refuse "$1 holds no snapshot of the object store"
  store_vacuum_pause || refuse "the object store's compaction could not be paused: run this again once the store answers"
  say "the object store's compaction paused again, until its snapshot $1 is deleted"
}
# The restore, the deletion and the pause of the compaction again, written into the snapshot, each a script of its own of what it
# needs of this one.
store_snapshot_scripts() {
  local name run
  for name in restore delete pause; do
    case "$name" in
      restore) run=store_restore ;;
      delete) run=store_snapshot_delete ;;
      pause) run=store_vacuum_paused_again ;;
    esac
    {
      printf '#!/usr/bin/env bash\n'
      printf '# %s\n' "Written by the cut-over from 10.0.28 (upgrades/from-10.0.28.sh), which says what it does: run as root on the host, kubectl reaching the cluster."
      printf 'set -euo pipefail\n'
      declare -p NS STORE_PARTS STORE_COMPONENTS STORE_KEEP_SECONDS STORE_SNAPSHOT_CONFIGMAP STORE_IMAGE RELEASE_BEFORE GATEWAYS NEON_WRITERS DUMP_WRITERS POLL_SECONDS STOP_WAIT_SECONDS STORE_SHELL_SECONDS STORE_REACH
      declare -f say refuse seaweedfs_of store_restore_ended store_shell store_vacuum_pause store_vacuum_paused_again store_stopped_parts store_ready store_restore store_snapshot_delete
      printf '%s "$(dirname "$(readlink -f "$0")")" "$@"\n' "$run"
    } >"$STORE_SNAPSHOT/$name.sh"
    chmod 0700 "$STORE_SNAPSHOT/$name.sh"
  done
}
# Whether each of the StatefulSets '$@' is stopped, at none and its pods gone, within STOP_WAIT_SECONDS; saying which is not.
store_stopped_parts() {
  local part waited
  for part in "$@"; do
    waited=0
    # Its status's count of pods left out where it has none.
    until case "$(kubectl -n "$NS" get statefulset "$part" -o jsonpath='{.spec.replicas}/{.status.replicas}')" in 0/ | 0/0) true ;; *) false ;; esac do
      [ "$waited" -lt "$STOP_WAIT_SECONDS" ] || { say "$part is not stopped within $STOP_WAIT_SECONDS s"; return 1; }
      sleep "$POLL_SECONDS"
      waited=$((waited + POLL_SECONDS))
    done
  done
}
# Whether every part of the store is ready, each StatefulSet's and the gateways' replicas ready; saying which is not.
store_ready() {
  local part counts
  for part in $STORE_PARTS; do
    counts=$(kubectl -n "$NS" get statefulset "$part" -o jsonpath='{.spec.replicas}/{.status.readyReplicas}') || { say "$part could not be read"; return 1; }
    [ "${counts%/*}" -gt 0 ] && [ "${counts%/*}" = "${counts#*/}" ] || { say "$part has $counts of its replicas ready"; return 1; }
  done
  counts=$(kubectl -n "$NS" get deployment "$GATEWAYS" -o jsonpath='{.spec.replicas}/{.status.readyReplicas}') || { say "$GATEWAYS could not be read"; return 1; }
  [ "${counts%/*}" -gt 0 ] && [ "${counts%/*}" = "${counts#*/}" ] || { say "$GATEWAYS has $counts of its replicas ready"; return 1; }
}
# The store's volumes put back as the snapshot '$1' holds them, told '$2' --disaster-recovery, its parts stopped: Neon's writers
# stopped first, their counts kept; what the store made since, in no snapshot, removed, the volumes the store upgraded made among them, of which
# the masters as they were know nothing; every file but a volume's data copied back; and each volume's data, its file linked back
# where a compaction replaced it or a deletion removed it, cut to its size, past which the store appended, and its head written back.
store_restore() {
  local snapshot=$1 told=${2:-} part replicas running claim directory files path size count job active mode uid gid
  [ -r "$snapshot/claims" ] || refuse "$snapshot holds no snapshot of the object store"
  [ "$told" = --disaster-recovery ] ||
    refuse "this puts back the object store alone, as it was before its upgrade ($(cat "$snapshot/taken")), dropping all it took since: Neon's safekeepers and pageservers, and workspace storage's metadata, would be ahead of it, holding what it no longer does, so it stops Neon's for their recovery from their backups, and workspace storage's must be recovered too, before either runs again; run it as $0 --disaster-recovery where that is what the store's loss calls for"
  for part in $STORE_PARTS; do
    replicas=$(kubectl -n "$NS" get statefulset "$part" -o jsonpath='{.spec.replicas}') ||
      refuse "the object store's $part could not be read, so whether it is stopped cannot be told: give kubectl k3s's kubeconfig (KUBECONFIG=/etc/rancher/k3s/k3s.yaml)"
    [ "$replicas" = 0 ] || refuse "the object store's $part is at $replicas replicas: stop each of its parts first, $STORE_PARTS (kubectl -n $NS scale statefulset <part> --replicas=0), until none of their pods is left"
  done
  running=$(kubectl -n "$NS" get pod -l "app.kubernetes.io/component in ($STORE_COMPONENTS)" -o name) ||
    refuse "the object store's pods could not be listed, so whether it is stopped cannot be told"
  [ -z "$running" ] || refuse "the object store runs ($(printf '%s ' $running)): wait until none of its parts' pods is left"
  while IFS=$'\t' read -r claim directory; do
    files=$snapshot/$claim/files
    [ -d "$files" ] && [ -r "$snapshot/$claim/modes" ] && [ -d "$directory" ] || refuse "the claim $claim's snapshot ($files, and its modes) or its directory ($directory) is missing"
    [ ! -L "$directory" ] && [ -z "$(find "$snapshot/$claim" "$directory" -type l -print -quit)" ] ||
      refuse "the claim $claim's snapshot ($snapshot/$claim) or its directory ($directory) holds a symbolic link, which the restore would write through: nothing is changed"
  done <"$snapshot/claims"
  # The dumps the recovery reads made no more, each CronJob that makes one suspended, and any of its Jobs that runs ended: a dump
  # of a Neon whose pageservers are stopped, or of a metadata engine ahead of the store, would replace the one it needs.
  # Should it fail from here on, as one of them is suspended, it says which, and how to resume them.
  SUSPENDED=
  trap 'store_restore_ended $?' EXIT
  for job in $DUMP_WRITERS; do
    kubectl -n "$NS" patch cronjob "$job" --type merge -p '{"spec":{"suspend":true}}' >/dev/null || refuse "the CronJob $job could not be suspended: nothing of the store is changed"
    SUSPENDED="${SUSPENDED:+$SUSPENDED }$job"
    active=$(kubectl -n "$NS" get cronjob "$job" -o jsonpath='{range .status.active[*]}{.name}{"\n"}{end}') || refuse "the CronJob $job's Jobs could not be read: nothing of the store is changed"
    for running in $active; do
      kubectl -n "$NS" delete job "$running" --cascade=foreground --wait >/dev/null || refuse "the Job $running of the CronJob $job could not be ended: nothing of the store is changed"
    done
  done
  # Neon's writers stopped, as what they hold is ahead of the store once it is put back; their counts kept as first read, whole.
  if [ ! -s "$snapshot/neon-counts" ]; then
    : >"$snapshot/neon-counts.read"
    for part in $NEON_WRITERS; do
      count=$(kubectl -n "$NS" get statefulset "$part" -o jsonpath='{.spec.replicas}') || refuse "Neon's $part could not be read: nothing of the store is changed"
      printf '%s\t%s\n' "$part" "$count" >>"$snapshot/neon-counts.read"
    done
    mv "$snapshot/neon-counts.read" "$snapshot/neon-counts"
  fi
  for part in $NEON_WRITERS; do kubectl -n "$NS" scale statefulset "$part" --replicas=0 >/dev/null || refuse "Neon's $part could not be stopped: nothing of the store is changed"; done
  store_stopped_parts $NEON_WRITERS || refuse "Neon's writers did not stop: nothing of the store is changed"
  while IFS=$'\t' read -r claim directory; do
    files=$snapshot/$claim/files
    while IFS= read -r -d '' path; do
      [ -e "$files/$path" ] || rm -rf -- "${directory:?}/$path"
    done < <(cd "$directory" && find . -mindepth 1 -depth -printf '%P\0')
    while IFS= read -r -d '' path; do
      [ -d "$directory/$path" ] || mkdir "$directory/$path"
    done < <(cd "$files" && find . -mindepth 1 -type d -printf '%P\0')
    while IFS= read -r -d '' path; do
      cp -a --remove-destination "$files/$path" "$directory/$path"
    done < <(cd "$files" && find . ! -type d ! -name '*.dat' -printf '%P\0')
    # Each file and directory put back given the mode, owner and group it had, which the snapshot's copies were kept from: but each
    # volume's data, the very file it was, linked back below.
    while IFS=$'\t' read -r path mode uid gid; do
      case "$path" in *.dat) [ ! "$files/$path" -ef "$directory/$path" ] || continue ;; esac
      [ ! -e "$directory/$path" ] || { chown "$uid:$gid" "$directory/$path" && chmod "$mode" "$directory/$path"; }
    done <"$snapshot/$claim/modes"
    while IFS=$'\t' read -r path size; do
      [ "$files/$path" -ef "$directory/$path" ] || ln -f "$files/$path" "$directory/$path"
      truncate -s "$size" "$directory/$path"
      dd if="$snapshot/$claim/heads/$path" of="$directory/$path" conv=notrunc status=none
    done <"$snapshot/$claim/sizes"
    say "restored the object store's $claim, in $directory"
  done <"$snapshot/claims"
  say "the object store restored as it was snapshotted, $(cat "$snapshot/taken"), and it alone: start it on $(cat "$snapshot/image"), as $RELEASE_BEFORE ran it, each container of its StatefulSets and of its gateways' Deployment ($GATEWAYS) that runs SeaweedFS set to that image (kubectl -n $NS set image), then each part scaled back to its count ($(tr '\t\n' '= ' <"$snapshot/counts")), the filers' store, the masters, the volume servers, the filers in that order; its masters, started anew, compact it again. Neon's safekeepers and pageservers are stopped ($(tr '\t\n' '= ' <"$snapshot/neon-counts")): what they hold is ahead of the store, so recover Neon's databases from their newest dump, the backups claim's alasio.dump, newer than any the store holds, before they run again; and workspace storage's metadata, in its Valkey, is ahead of the store too: load its newest JuiceFS dump that the store holds (the backups bucket's) before workspaces are mounted again. The CronJobs that make those dumps ($DUMP_WRITERS) are suspended, so none replaces what the recovery reads: once it is through, resume each (kubectl -n $NS patch cronjob <name> --type merge -p '{\"spec\":{\"suspend\":false}}')"
}
# The restore ended with '$1': where it failed with CronJobs it suspended (SUSPENDED), which they are, and how to resume them.
store_restore_ended() {
  [ "$1" != 0 ] && [ -n "${SUSPENDED:-}" ] || return 0
  say "the CronJobs that make the dumps the recovery reads are suspended still ($SUSPENDED): once the store is restored and Neon and workspace storage recovered, resume each (kubectl -n $NS patch cronjob <name> --type merge -p '{\"spec\":{\"suspend\":false}}')"
}
# The snapshot '$1' deleted, and its ConfigMap, the store's compaction resumed, once it has been kept STORE_KEEP_SECONDS; before,
# only told '$2' --under-floor, as its filesystem has less free than the floor and every part of the store is ready.
store_snapshot_delete() {
  local snapshot=$1 told=${2:-} named taken kept free floor
  [ -r "$snapshot/taken" ] || refuse "$snapshot holds no snapshot of the object store"
  named=$(kubectl -n "$NS" get configmap "$STORE_SNAPSHOT_CONFIGMAP" -o jsonpath='{.data.path}' --ignore-not-found) ||
    refuse "the ConfigMap $STORE_SNAPSHOT_CONFIGMAP could not be read: give kubectl k3s's kubeconfig (KUBECONFIG=/etc/rancher/k3s/k3s.yaml)"
  [ -z "$named" ] || [ "$named" = "$snapshot" ] || refuse "the ConfigMap $STORE_SNAPSHOT_CONFIGMAP names the snapshot $named, not $snapshot: nothing is deleted"
  taken=$(date -d "$(cat "$snapshot/taken")" +%s)
  kept=$((taken + STORE_KEEP_SECONDS))
  if [ "$(date +%s)" -lt "$kept" ]; then
    floor=$(cat "$snapshot/floor")
    [ "$told" = --under-floor ] ||
      refuse "the snapshot $snapshot is kept until $(date -u -d "@$kept" +%FT%TZ), for the store to be seen well on $(seaweedfs_of "$STORE_IMAGE") first: run this again then, or sooner as $0 --under-floor, which deletes it only while its disk has less than $floor free and every part of the store is ready"
    free=$(df --output=avail -B1 "$snapshot" | tail -n 1)
    [ "$free" -lt "$floor" ] || refuse "--under-floor, but its disk has $free free, not under the floor of $floor: it is kept until $(date -u -d "@$kept" +%FT%TZ)"
    store_ready || refuse "--under-floor, but the object store is not ready, which its snapshot may yet be needed for: it is kept"
  fi
  store_shell volume.vacuum.enable || refuse "the object store's compaction could not be resumed (volume.vacuum.enable, in weed shell), so the snapshot is kept: run this again once the store answers"
  rm -rf -- "$snapshot" || refuse "$snapshot could not be deleted whole"
  kubectl -n "$NS" delete configmap "$STORE_SNAPSHOT_CONFIGMAP" --ignore-not-found >/dev/null ||
    refuse "the snapshot $snapshot is deleted, but its ConfigMap $STORE_SNAPSHOT_CONFIGMAP could not be: delete it (kubectl -n $NS delete configmap $STORE_SNAPSHOT_CONFIGMAP)"
  say "deleted the object store's snapshot $snapshot, taken $(date -u -d "@$taken" +%FT%TZ), its compaction resumed"
}
# Each part started again at the count kept of it, those its peers need first: the reverse of the order they are stopped in; each
# waited on as its StatefulSet says it runs, at the image it says, STORE_IMAGE where an upgrade that failed got so far.
store_started() {
  local part count image
  for part in $(printf '%s\n' $STORE_PARTS | tac); do
    count=$(awk -F '\t' -v part="$part" '$1 == part { print $2 }' "$OUT/object-store-replicas")
    [ -n "$count" ] || fail "$OUT/object-store-replicas keeps no count of the object store's $part"
    k scale statefulset "$part" --replicas="$count" >/dev/null || fail "the object store's $part could not be started again: the cut-over run again starts it"
    k rollout status statefulset "$part" --timeout="${STOP_WAIT_SECONDS}s" >/dev/null ||
      fail "the object store's $part was not ready within ${STOP_WAIT_SECONDS} s of its start (kubectl -n $NS describe statefulset $part): the cut-over run again starts it"
  done
  image=$(store_image) ||
    fail "the image of the object store's masters could not be read"
  log "the object store started again, each part ready, on $image"
}
# What an upgrade that failed leaves of the bundled store: the image its masters run, as their StatefulSet says, and its snapshot.
store_said() {
  [ -e "$OUT/object-store-snapshotted" ] || return 0
  printf ', the object store running as its StatefulSets say, its masters on %s, its snapshot kept in %s' "$(store_image 2>/dev/null || echo 'what could not be read')" "$STORE_SNAPSHOT"
}
# END the object store snapshotted before the upgrade.

# BEGIN the session image's layers mounted anew, under FUSE passthrough.
#
# This release has stargz-snapshotter's daemon serve the session image's files through FUSE
# passthrough (cli/src/cluster/stargz.ts), which the daemon sets on a layer as it mounts it. The
# upgrade writes the daemon's configuration and restarts it with k3s, but its FUSE manager, which
# keeps its mounts through every restart of the daemon, serves on each layer it mounted under the
# release before's, and a pod made since reads those as they are. Once the upgrade is through, so,
# the layers are mounted anew, as the daemon mounts them where its manager has gone: the daemon
# stopped; the layers its manager serves unmounted lazily, which the containers on them read on,
# the manager serving them still; the manager's socket and its record of what it mounted removed,
# so that the daemon, started again, starts a manager of its own and mounts each of its snapshots'
# layers again through it, under its configuration (stargz-snapshotter's StartFuseManager and
# restoreRemoteSnapshot; its service's ExecStartPre leaves all as it is, as the manager before
# still listens). Then the pod of each container on the layers before is deleted, as a drain
# deletes it: a session's bound pod saved, its session released, as its bayma holds its stop
# (src/gateway/snapshots.ts saveStopping), and restored at its next bind onto the layers mounted
# anew; a pool's free pod, a standby, a harness's pod and a folder instance made again on them, as
# each is once deleted. Once none of those containers runs, the manager before is killed, with what
# it served. Nothing else restarts: not containerd, nor k3s, which the upgrade restarted, nor a pod
# of an image pulled whole. The daemon serves again within seconds, and the sessions' saves take
# what a drain's take, their pods' grace at the most. Where the daemon's configuration sets no
# passthrough, as the target's imagePassthrough may set it off, or no daemon of alasio's runs on
# this machine, as on a cluster in Docker, whose nodes the upgrade makes anew where it changes
# their configuration, none is mounted anew; nor where the daemon serves no layer lazily, as where
# every image it holds was pulled whole, its daemon then not stopped at all. Once the daemon is
# stopped, the cut-over ending by any way but through starts it again where it is stopped still,
# and says so, so that no pod waits on it until the cut-over is run again. Run again, it goes on
# from where it stopped.
STARGZ_ROOT=/var/lib/containerd-stargz-grpc
# Where the daemon mounts its snapshots' layers, each in a directory of its own.
STARGZ_SNAPSHOTS=$STARGZ_ROOT/snapshotter/snapshots/
# The type of each of those mounts, as go-fuse names a filesystem that names none: its raw bridge's.
STARGZ_FSTYPE=fuse.rawBridge
FUSE_MANAGER=/usr/local/bin/stargz-fuse-manager
# The machine's root, but for tests.
node_root=${NODE_ROOT:-}
stargz_config=$node_root/etc/containerd-stargz-grpc/config.toml
stargz_run=$node_root/run/containerd-stargz-grpc
# The processes of the daemon's FUSE manager, a PID a line, by the executable each runs.
fuse_managers() {
  local exe
  for exe in "$node_root"/proc/[0-9]*/exe; do
    if [ "$(readlink "$exe" 2>/dev/null)" = "$FUSE_MANAGER" ]; then basename "$(dirname "$exe")"; fi
  done
}
# When the process PID started, in the kernel's ticks since the machine booted, so that a PID used again is told apart; nothing where it has ended.
started_at() { sed 's/^.*) //' "$node_root/proc/$1/stat" 2>/dev/null | cut -d ' ' -f 20; }
# The seconds since MS, milliseconds since the epoch.
seconds_since() { awk -v from="$1" -v to="$(date +%s%3N)" 'BEGIN { printf "%.1f", (to - from) / 1000 }'; }
# The mount points of what is mounted of the type '$1', that type alone (fuse is not fusectl, nor fuse.rawBridge), as
# /proc/self/mountinfo lists them.
mounted() { awk -v type="$1" '{ for (i = 7; i <= NF; i++) if ($i == "-") { if ($(i + 1) == type) print $5; next } }' "$node_root/proc/self/mountinfo"; }
# The lines of the standard input that are lines of the file '$1' too, in their order: none where it holds none. Read whole, as
# no early end may leave what writes them stopped by a closed pipe, which pipefail would take for its failure.
among() { awk 'FILENAME == ARGV[1] { listed[$0] = 1; next } $0 in listed' "$1" -; }
# The layers stargz-snapshotter's daemon serves lazily, through its FUSE manager: its mounts, each of the type go-fuse gives it,
# in its snapshots' directory; none where it serves none, as where every image was pulled whole.
served_layers() { mounted "$STARGZ_FSTYPE" | awk -v snapshots="$STARGZ_SNAPSHOTS" 'index($0, snapshots) == 1'; }
# The FUSE managers that started since those of OUT/manager-before, by their PIDs: not one of those, nor a process given its PID since.
managers_since() {
  local pid
  for pid in $(fuse_managers); do
    grep -qxF -- "$pid $(started_at "$pid")" "$OUT/manager-before" || printf '%s\n' "$pid"
  done
}
# The FUSE managers of OUT/manager-before, by their PIDs, said as a list.
managers_before() { awk '{ printf "%s%s", (NR > 1 ? ", " : ""), $1 }' "$OUT/manager-before"; }
# From the daemon's stop on, the cut-over ending by any way but through, a failure, set -e's or a signal, starts it again where it
# is stopped still, said, so that no pod waits on it until a run again: which goes on from where this one stopped.
stargz_watched() {
  trap 'stargz_started_again $?' EXIT
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 143' TERM
}
stargz_started_again() {
  local status=$1
  trap - EXIT
  if ! systemctl is-active --quiet stargz-snapshotter; then
    if systemctl start stargz-snapshotter >>"$OUT/remount.log" 2>&1; then
      log "started stargz-snapshotter's daemon again, which the cut-over stopped, as it fails: pods start again, and a run again goes on from where this one stopped"
    else
      log "stargz-snapshotter's daemon, which the cut-over stopped, could not be started again as it fails (remount.log): no pod starts until it is (systemctl start stargz-snapshotter)"
    fi
  fi
  exit "$status"
}
# The containers whose roots are overlays of a layer before (OUT/layers-before), by their ids: each overlay's lowerdirs read as
# containerd writes them, absolute, or, where they would not fit a page of options, relative to the snapshots directory of its
# snapshotter, its upperdir's; each layer told by the stargz-snapshotter snapshot it is (STARGZ_SNAPSHOTS<id>/fs), not its path.
containers_on_layers_before() {
  awk -v snapshots="$STARGZ_SNAPSHOTS" '
    FILENAME == ARGV[1] { if (index($0, snapshots) == 1) { id = substr($0, length(snapshots) + 1); sub(/\/fs$/, "", id); before[id] = 1 } next }
    {
      for (f = 7; f <= NF && $f != "-"; f++) {}
      if ($(f + 1) != "overlay") next
      upper = ""; lower = ""
      count = split($(f + 3), option, ",")
      for (i = 1; i <= count; i++) {
        if (index(option[i], "upperdir=") == 1) upper = substr(option[i], 10)
        if (index(option[i], "lowerdir=") == 1) lower = substr(option[i], 10)
      }
      base = match(upper, /^.*\/snapshots\//) ? substr(upper, 1, RLENGTH) : ""
      count = split(lower, dir, ":")
      for (i = 1; i <= count; i++) {
        path = substr(dir[i], 1, 1) == "/" ? dir[i] : base dir[i]
        if (index(path, snapshots) != 1) continue
        id = substr(path, length(snapshots) + 1)
        sub(/\/fs$/, "", id)
        if (id in before) { print $5; next }
      }
    }' "$OUT/layers-before" "$node_root/proc/self/mountinfo" | container_ids
}
# The ids of the containers whose roots' mount points are the lines of the standard input, each the directory its root is in.
container_ids() { sed -n 's|^.*/\([^/]*\)/rootfs$|\1|p'; }
# The containers of the layers before (OUT/containers-before) whose roots are still mounted, by their ids: those that run, and
# those made and not started, as a standby's are, until each ends and is removed.
mounted_before() { mounted overlay | container_ids | among "$OUT/containers-before"; }
layers_mounted_anew() {
  if [ -e "$OUT/remounted" ]; then
    log "the session image's layers mounted anew at $(cat "$OUT/remounted")"
    return 0
  fi
  if [ ! -e "$stargz_config" ] || ! grep -qx 'passthrough = true' "$stargz_config"; then
    log "no stargz-snapshotter daemon of alasio's on this machine serves the session image through FUSE passthrough: no layer to mount anew"
    date -u +%FT%TZ >"$OUT/remounted"
    return 0
  fi
  local began managers served still pass layer pid before started now on pods pod container waited
  began=$(date +%s%3N)
  if [ ! -e "$OUT/unmounted" ]; then
    served=$(served_layers) || fail "the layers stargz-snapshotter's daemon serves could not be read from $node_root/proc/self/mountinfo"
    if [ ! -e "$OUT/manager-before" ]; then
      # A daemon that serves no layer lazily, as where each image it holds was pulled whole, has none to mount anew: left running.
      if [ -z "$served" ]; then
        log "stargz-snapshotter's daemon serves no layer lazily on this machine: no layer to mount anew, the daemon left running as it is"
        date -u +%FT%TZ >"$OUT/remounted"
        return 0
      fi
      managers=$(fuse_managers)
      [ -n "$managers" ] && [ "$(wc -l <<<"$managers")" -eq 1 ] ||
        fail "stargz-snapshotter's daemon has not one FUSE manager but ${managers:-none}, so what serves its layers cannot be told: the cut-over run again goes on with it"
      printf '%s %s\n' "$managers" "$(started_at "$managers")" >"$OUT/manager-before"
    else
      # A run before stopped the daemon and failed before its layers were all unmounted, the daemon started again as it failed:
      # the FUSE manager that start made serves what the cut-over mounts anew too, a manager before as well.
      for pid in $(managers_since); do printf '%s %s\n' "$pid" "$(started_at "$pid")" >>"$OUT/manager-before"; done
    fi
    log "stopping stargz-snapshotter's daemon, its FUSE manager $(managers_before) serving its layers on (remount.log)"
    stargz_watched
    systemctl stop stargz-snapshotter >>"$OUT/remount.log" 2>&1 || fail "stargz-snapshotter's daemon could not be stopped (remount.log): the cut-over run again goes on with it"
    # The layers the managers before serve, as they were before any was unmounted: those of a run before too, and any mounted since.
    served=$(served_layers) || fail "the layers stargz-snapshotter's daemon serves could not be read from $node_root/proc/self/mountinfo"
    { [ ! -e "$OUT/layers-before" ] || cat "$OUT/layers-before"; [ -z "$served" ] || printf '%s\n' "$served"; } | LC_ALL=C sort -u >"$OUT/layers-before.part"
    mv "$OUT/layers-before.part" "$OUT/layers-before"
    rm -f "$stargz_run/fuse-manager.sock" "$node_root$STARGZ_ROOT/fusestore.db" "$stargz_run/containerd-stargz-grpc.sock"
    # Those still mounted, deepest first; again, as a run before may have left a layer mounted twice, the daemon it started again
    # mounting it over what the manager before served.
    for pass in 1 2 3 4; do
      still=$(served_layers | among "$OUT/layers-before" | LC_ALL=C sort -r) || fail "the layers stargz-snapshotter's daemon serves could not be read from $node_root/proc/self/mountinfo"
      [ -n "$still" ] || break
      for layer in $still; do
        umount -l "$layer" 2>>"$OUT/remount.log" ||
          fail "the layer $layer of stargz-snapshotter's FUSE manager could not be unmounted (remount.log): the cut-over run again goes on with it"
      done
    done
    [ -z "$still" ] || fail "the layers of stargz-snapshotter's FUSE manager are mounted still, each unmounted $pass times (remount.log): the cut-over run again goes on with them"
    # The containers on them: each whose root is an overlay of them, which holds on to them, unmounted as they are.
    containers_on_layers_before >"$OUT/containers-before.part" || fail "the containers on the layers before could not be read from $node_root/proc/self/mountinfo"
    mv "$OUT/containers-before.part" "$OUT/containers-before"
    date -u +%FT%TZ >"$OUT/unmounted"
    log "unmounted the $(wc -l <"$OUT/layers-before") layers it served, lazily, which $(wc -l <"$OUT/containers-before") containers read on, the manager serving them still"
  fi
  # A run before's, which stopped the daemon, as this one's: started again however this one ends.
  stargz_watched
  if ! systemctl is-active --quiet stargz-snapshotter; then
    log "starting stargz-snapshotter's daemon, which starts a FUSE manager of its own and mounts each layer again through it, under FUSE passthrough"
    systemctl start stargz-snapshotter >>"$OUT/remount.log" 2>&1 || fail "stargz-snapshotter's daemon could not be started (remount.log): the cut-over run again goes on with it"
  fi
  # Its socket, which it makes once it has mounted its snapshots' layers again.
  waited=0
  until [ -S "$stargz_run/containerd-stargz-grpc.sock" ] || [ "$waited" -ge 3000 ]; do
    sleep 0.1
    waited=$((waited + 1))
  done
  [ -S "$stargz_run/containerd-stargz-grpc.sock" ] || fail "stargz-snapshotter's daemon did not serve again within 5 minutes (remount.log): the cut-over run again goes on with it"
  now=$(managers_since)
  [ -n "$now" ] && [ "$(wc -l <<<"$now")" -eq 1 ] ||
    fail "stargz-snapshotter's daemon started not one FUSE manager of its own but ${now:-none}: the cut-over run again goes on with it"
  log "stargz-snapshotter's daemon serves again, $(seconds_since "$began") s after this run of the step began, each layer mounted anew through its FUSE manager $now"
  on=$(mounted_before)
  if [ -z "$on" ]; then
    log "no container runs on the layers before: no pod of theirs to delete"
  else
    # Each one's pod, '<namespace> <name>', as the runtime says it. One it cannot say, where the container's root is mounted still,
    # stops the cut-over: its pod would be left, and its end waited for in vain.
    pods=
    for container in $on; do
      if pod=$($CRICTL inspect --output go-template --template '{{index .status.labels "io.kubernetes.pod.namespace"}} {{index .status.labels "io.kubernetes.pod.name"}}' "$container" 2>>"$OUT/remount.log") &&
        [[ $pod =~ ^[a-z0-9.-]+\ [a-z0-9.-]+$ ]]; then
        pods+="$pod"$'\n'
      elif ! still=$(mounted_before) || grep -qxF -- "$container" <<<"$still"; then
        fail "the pod of the container $container on the layers before could not be read ($CRICTL inspect said '${pod:-nothing}', remount.log): the cut-over run again goes on with it"
      fi
    done
    pods=$(printf '%s' "$pods" | sort -u)
    log "deleting the $(awk 'NF' <<<"$pods" | wc -l) pods of the $(printf '%s\n' "$on" | wc -l) containers on the layers before, as a drain does: a session's bound pod saved and released, the others made again (remount.log)"
    printf '%s\n' "$pods" | while read -r namespace name; do
      [ -z "$name" ] || kubectl -n "$namespace" delete pod "$name" --wait=false --ignore-not-found >>"$OUT/remount.log" 2>&1 || exit 1
    done || fail "the pods on the layers before could not all be deleted (remount.log): the cut-over run again goes on with them"
    waited=0
    while on=$(mounted_before) && [ -n "$on" ]; do
      [ "$waited" -lt 600 ] || fail "$(printf '%s\n' "$on" | wc -l) containers on the layers before are still there 10 minutes after their pods were deleted (remount.log): the cut-over run again goes on with them"
      sleep 1
      waited=$((waited + 1))
    done
    log "the containers on the layers before ended, $waited s after their pods were deleted"
  fi
  # Each manager before, as it started, not another given its PID since; said as it was, ended already or killed.
  while read -r before started; do
    if [ -n "$started" ] && [ "$(started_at "$before")" = "$started" ]; then
      kill -KILL "$before" 2>/dev/null || true
      log "killed the FUSE manager before, $before, with the layers it served, which nothing reads"
    else
      log "the FUSE manager before, $before, had ended already, with the layers it served, which nothing reads"
    fi
  done <"$OUT/manager-before"
  trap - EXIT HUP INT TERM
  date -u +%FT%TZ >"$OUT/remounted"
  log "the session image's layers mounted anew, under FUSE passthrough, $(seconds_since "$began") s after this run of the step began"
}
# END the session image's layers mounted anew, under FUSE passthrough.

# OUT records this cut-over's steps alone (OUT/cut-over says whose): one that holds another's, whose steps this one would take as
# done, as an OUT kept from the cut-over before this release's, is refused before anything, its record left as it is.
recorded=$(cat "$OUT/cut-over" 2>/dev/null || true)
if [ -z "$recorded" ]; then
  for marker in $RECORDS; do
    [ ! -e "$OUT/$marker" ] || refuse "$OUT holds the record of another cut-over, which says not whose ($marker there): give this one an OUT of its own"
  done
  printf 'the cut-over from %s\n' "$RELEASE_BEFORE" >"$OUT/cut-over"
elif [ "$recorded" != "the cut-over from $RELEASE_BEFORE" ]; then
  refuse "$OUT holds the record of $recorded, not of the cut-over from $RELEASE_BEFORE: give this one an OUT of its own"
fi

command -v kubectl >/dev/null || fail "kubectl is not on root's PATH"
[ -r "$CONFIG" ] || fail "CONFIG $CONFIG cannot be read"
kubectl get --raw=/readyz >/dev/null 2>&1 || fail "kubectl does not reach the cluster: give it k3s's kubeconfig (KUBECONFIG=/etc/rancher/k3s/k3s.yaml)"

if [ ! -e "$OUT/point-of-no-return" ]; then
  log "cutting over from 10.0.28, recording in $OUT"
  # What UPGRADE_CHECK refuses that needs no release to read, read before anything changes.
  log "checking that no branch environment exists, as the upgrade refuses one 10.0.28 made"
  # Each by its own namespace, alasio-branch-<name>, which its sessions' is labelled as too.
  namespaces=$(kubectl get namespace -l alasio.dev/branch -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.metadata.labels.alasio\.dev/branch}{"\n"}{end}') ||
    fail "the cluster's namespaces could not be listed, so whether a branch environment exists cannot be told"
  branches=$(printf '%s\n' "$namespaces" | awk -F '\t' 'NF == 2 && $1 == "alasio-branch-" $2 { print $2 }')
  [ -z "$branches" ] ||
    fail "alasio upgrades main alone, and the branch environments 10.0.28 made would not run on what upgrading changes: delete each first ($(printf '%s\n' "$branches" | awk 'NR > 1 { printf ", " } { printf "alasio branch delete %s", $0 }')), and make them again once alasio is upgraded"
  log "checking that the upgrade can run (upgrade-check.log)"
  accepted || fail "UPGRADE_CHECK failed, so UPGRADE could not run (upgrade-check.log): $(tail -n 3 "$OUT/upgrade-check.log")"
  store_snapshot_checked
  [ "${FAIL_AT:-}" != before-the-point-of-no-return ] || fail "a failure injected before the point of no return"
  date -u +%FT%TZ >"$OUT/point-of-no-return"
  log "past the point of no return: a run again goes on from here"
fi

if [ ! -e "$OUT/upgraded" ]; then
  [ "${FAIL_AT:-}" != past-the-point-of-no-return ] || fail "a failure injected past the point of no return, before the upgrade"
  store_snapshotted_past
  log "upgrading, from the cut-over begun at $(cat "$OUT/point-of-no-return"): alasio restarts"
  printf '%s\n' "$UPGRADE" >"$OUT/upgrade"
  watcher=
  listed=$(store_wanted)
  if [ -n "$listed" ]; then
    store_vacuum_watched &
    watcher=$!
  fi
  if ! bash -c "$UPGRADE" 2>&1 | tee -a "$OUT/upgrade.log"; then
    store_vacuum_unwatched
    fail "the upgrade failed (upgrade.log)$(store_said): the cut-over run again goes on with it"
  fi
  store_vacuum_unwatched
  date -u +%FT%TZ >"$OUT/upgraded"
fi
[ "${FAIL_AT:-}" != after-the-upgrade ] || fail "a failure injected once the upgrade was through"
store_vacuum_paused_after
layers_mounted_anew

log "upgraded at $(cat "$OUT/upgraded")"
log "through"
