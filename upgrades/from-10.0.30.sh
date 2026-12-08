#!/usr/bin/env bash
# An installation of alasio 10.0.30 upgraded to this release, with what the release needs done
# by hand around its upgrade: what the box's cut-over runs, and what the end-to-end run's
# upgrade shard proves, on an installation of 10.0.30 it put data in (test/e2e/alasio.test.ts).
# Run as root on the host, kubectl reaching the cluster (KUBECONFIG=/etc/rancher/k3s/k3s.yaml
# for k3s on this machine). Everything is recorded in OUT, which is to be on a disk that
# outlives a restart of the machine, as /tmp may not.
#
#   UPGRADE=<command> UPGRADE_CHECK=<command> CONFIG=<file> OUT=<dir> [FAIL_AT=<point>] upgrades/from-10.0.30.sh
#
# CONFIG is the configuration's file, the owner's alasio/config.json, which UPGRADE upgrades
# by and the steps below read, and change where they say.
#
# UPGRADE runs the release's upgrade as the configuration's owner, which replaces alasio,
# ending the turn it runs, with this release's: started at its count where that is fixed, or,
# where KEDA scales it, once an update, event or bound harness wakes it. UPGRADE_CHECK proves,
# before the upgrade, that it can, and that the release accepts the installation as it is, the
# room its workloads would ask as they roll among it: `alasio upgrade --check` prints that plan,
# a line a workload with the room before and after it, every amount in MiB, and last whether it
# fits and by how much ("fits: asks <n> MiB of <m> MiB unrequested, <k> MiB left"), which
# upgrade-check.log keeps, and refuses where the nodes are short, before the point of no return,
# as UPGRADE refuses again before it changes anything. On a machine whose node is on the
# owner's PATH alone, as sudo's secure_path drops it:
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
# 10.0.30 made exists: it refuses then too, before it changes anything. Delete each first
# (alasio branch delete <name>), and make it again once upgraded.
#
# The changes this release is made of add their steps to it, with what those steps need:
# before the point of no return, past it, before the upgrade, and once the upgrade is
# through, after it. Each change's steps are a section of their own below, between its BEGIN
# and END lines, which the flow at the end of the script calls. None changes, before the
# point of no return, what a run that fails there would have to make again: a step that does
# brings what makes it again, for the flow to run as such a run ends. A step that finds nothing
# to do, as on a machine without what it changes, changes nothing, stopping nothing. A step that
# stops what pods need, as a service of the machine's, sets an EXIT trap before it does, which
# starts it again wherever the cut-over ends but through (a failure, set -e's or a signal's)
# and says so, so that nothing waits on it until the cut-over is run again. And as the script
# runs under pipefail, no pipe ends in what may exit before it has read all it is given
# (grep -q, grep -m, head, sed's q, an awk that exits) nor in a grep -f of a list that may be
# empty, which exits without reading: what writes to it then dies of SIGPIPE, which pipefail
# makes the pipe's failure, set -e the script's, and a condition false. A set is read by an awk
# that reads all of its input (FILENAME == ARGV[1]), a match in a string by a here-string or
# [[ =~ ]], and a mount by its type whole (fuse is neither fusectl nor fuse.rawBridge).
#
# Where what the upgrade waits for, each cheap to make again, waits for room alone, it ends
# degraded rather than failing, and the cut-over is through, saying so and why ("through,
# degraded: <what waits for room on which node, short of how much>").
#
# The upgrade takes an installation of 10.0.30 to this release, letting the folder instances
# go, saved, before it applies the workloads where their template changes; rolling the
# platform's Deployments only once the nodes have room for their surge pods too, and each
# other Deployment without a surge pod where they have no room for it. What the release before the
# last left, which the cut-over from it deleted and which may have been written again as that
# cut-over ran, one section deletes again after it.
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
RECORDS="cut-over point-of-no-return upgrade upgrade.log upgrade-check.log upgraded"
# The release this one is upgraded from, as OUT/cut-over names it.
RELEASE_BEFORE=10.0.30
log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$OUT/events.log" >&2; }
fail() {
  log "FAILED: $*"
  exit 1
}
# What is refused before anything is recorded: on stderr alone, as OUT may be another cut-over's.
refuse() {
  printf 'FAILED: %s\n' "$*" >&2
  exit 1
}
# Whether UPGRADE_CHECK passes now, what it said in OUT/upgrade-check.log.
accepted() { bash -c "$UPGRADE_CHECK" >"$OUT/upgrade-check.log" 2>&1; }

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
  log "cutting over from $RELEASE_BEFORE, recording in $OUT"
  # What UPGRADE_CHECK refuses that needs no release to read, read before anything changes.
  log "checking that no branch environment exists, as the upgrade refuses one $RELEASE_BEFORE made"
  # Each by its own namespace, alasio-branch-<name>, which its sessions' is labelled as too.
  namespaces=$(kubectl get namespace -l alasio.dev/branch -o jsonpath='{range .items[*]}{.metadata.name}{"\t"}{.metadata.labels.alasio\.dev/branch}{"\n"}{end}') ||
    fail "the cluster's namespaces could not be listed, so whether a branch environment exists cannot be told"
  branches=$(printf '%s\n' "$namespaces" | awk -F '\t' 'NF == 2 && $1 == "alasio-branch-" $2 { print $2 }')
  [ -z "$branches" ] ||
    fail "alasio upgrades main alone, and the branch environments $RELEASE_BEFORE made would not run on what upgrading changes: delete each first ($(printf '%s\n' "$branches" | awk 'NR > 1 { printf ", " } { printf "alasio branch delete %s", $0 }')), and make them again once alasio is upgraded"
  log "checking that the upgrade can run (upgrade-check.log)"
  accepted || fail "UPGRADE_CHECK failed, so UPGRADE could not run (upgrade-check.log): $(tail -n 3 "$OUT/upgrade-check.log")"
  [ "${FAIL_AT:-}" != before-the-point-of-no-return ] || fail "a failure injected before the point of no return"
  date -u +%FT%TZ >"$OUT/point-of-no-return"
  log "past the point of no return: a run again goes on from here"
fi

if [ ! -e "$OUT/upgraded" ]; then
  [ "${FAIL_AT:-}" != past-the-point-of-no-return ] || fail "a failure injected past the point of no return, before the upgrade"
  log "upgrading, from the cut-over begun at $(cat "$OUT/point-of-no-return"): alasio restarts"
  printf '%s\n' "$UPGRADE" >"$OUT/upgrade"
  bash -c "$UPGRADE" 2>&1 | tee -a "$OUT/upgrade.log" || fail "the upgrade failed (upgrade.log): the cut-over run again goes on with it"
  date -u +%FT%TZ >"$OUT/upgraded"
fi
[ "${FAIL_AT:-}" != after-the-upgrade ] || fail "a failure injected once the upgrade was through"

log "upgraded at $(cat "$OUT/upgraded")"

# BEGIN the folders' memory peaks left over: 10.0.29's sandbox gateway kept each folder's memory peaks in a Lease of the folder
# namespace, labelled alasio.dev/folder-sizing, which no release since reads. The cut-over to 10.0.30 deleted them once its
# upgrade returned, but that gateway, still ending then, could write one again as it let a folder instance go. Deleted again
# here, in every namespace, as the folder namespace is the configuration's, 10.0.30's gateway, which writes none, having long
# replaced it; on a machine without any, nothing is. Here, not in the gateway, which would carry a release's leftover for
# good: what a release before left is its cut-over's to delete, once.
log "deleting the folders' memory peaks 10.0.29's sandbox gateway may have written again (Leases alasio.dev/folder-sizing=true)"
kubectl delete lease --all-namespaces -l alasio.dev/folder-sizing=true --ignore-not-found >>"$OUT/events.log" 2>&1 ||
  fail "the folders' memory peaks could not be deleted: the cut-over run again deletes them"
# END the folders' memory peaks left over

# What the upgrade said waits for room alone, each cheap to make again, as alasio then runs degraded rather than failing the
# upgrade (its "degraded: " lines, cli/src/commands/up.ts): said as the cut-over ends, through all the same, with why each waits.
# Of its last attempt alone, after the last line saying where alasio runs, as upgrade.log keeps every attempt's.
degraded=$(awk '/^alasio [^ ]+ runs in / { said = ""; n = 0 } /^degraded: / { sub(/^degraded: /, ""); said = said (n++ ? "; " : "") $0 } END { printf "%s", said }' "$OUT/upgrade.log" 2>/dev/null || true)
if [ -n "$degraded" ]; then
  log "through, degraded: $degraded"
else
  log "through"
fi
