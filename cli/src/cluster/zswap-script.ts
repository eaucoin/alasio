/**
 * The script of the service `alasio-zswap` (./zswap.ts), which turns on, as the machine boots
 * and before k3s, the swap device frozen sessions are reclaimed to through zswap, compressed in
 * RAM and never written to the device: `check` refuses, saying why on its standard output, and
 * changes nothing; `start` refuses as `check` does, then sets zswap, the writeback guard and
 * the device up, each step skipping what is so already, `swapon` last, once each before it reads
 * back as set; `stop` takes it down, the swap off first, which pulls every page back. Every path
 * of the machine's it reads or writes is under ALASIO_ZSWAP_ROOT, empty but in tests.
 */

/** The swap device's name, as device-mapper maps it, /dev/mapper/<name>. */
export const SWAP_NAME = "alasio-swap";
/** Its mapping's uuid, a crypt mapping's as cryptsetup names a plain one's, which the node agent checks before a reclaim (src/node-agent/reclaim.ts). */
export const SWAP_UUID = `CRYPT-PLAIN-${SWAP_NAME}`;
/** The file the device is made over. */
export const SWAP_FILE = "/var/lib/alasio/swap";
/** The device's size, a constant 2 GiB, which caps what a node reclaims at 2 GiB of pages, uncompressed. */
export const SWAP_BYTES = 2 * 1024 ** 3;
/** What must be free on the device's filesystem beside it as it is made. */
export const SWAP_FREE_MARGIN_BYTES = 10 * 1024 ** 3;
/**
 * The change that has memory.zswap.writeback hold of a cgroup's descendants (torvalds/linux e399257349098bf7, "mm/memcontrol:
 * respect zswap.writeback setting from parent cg too", first in v6.11 and sent to the stable kernels): before it, a cgroup took
 * its parent's value as it was made and the kernel read its own alone; since, one is made at 1 and the kernel reads every
 * cgroup above it too. So a cgroup made under one at 0 reads 1 on a kernel that has it, whatever its version says, as a
 * vendor's may have it backported, and 0 on one that has not: what the script proves, a throwaway cgroup made and removed.
 */
export const HIERARCHICAL_WRITEBACK_CHANGE = "e399257349098bf7";
/** The first systemd that knows MemoryZSwapWriteback=. */
export const SYSTEMD_ZSWAP_WRITEBACK = 256;
/** zswap's pool, at most this share of the machine's memory. */
export const ZSWAP_MAX_POOL_PERCENT = 20;

/** The script, as the module says. */
export const zswapScript = (): string => `#!/bin/bash
# The swap device frozen sessions are reclaimed to through zswap, compressed in RAM, never written to it: alasio up writes
# this file (cli/src/cluster/zswap-script.ts). check | start | stop | verify.
set -euo pipefail
R="\${ALASIO_ZSWAP_ROOT:-}"
NAME=${SWAP_NAME}
UUID=${SWAP_UUID}
FILE="$R${SWAP_FILE}"
SIZE=${SWAP_BYTES}
MARGIN=${SWAP_FREE_MARGIN_BYTES}
ZSWAP="$R/sys/module/zswap/parameters"
CGROUPS="$R/sys/fs/cgroup"

refuse() {
  echo "$*"
  exit 1
}

# The device's major:minor, as device-mapper maps it; nothing where it is not mapped.
mapped() {
  dmsetup info -c --noheadings -o major,minor "$NAME" 2>/dev/null | tr -d ' ' || true
}

# Each active swap's major:minor (a file's: "file"), a line each.
swaps() {
  local device
  while read -r device _; do
    [ "$device" = Filename ] && continue
    if [ "$(stat -L -c %F "$R$device" 2>/dev/null)" = "block special file" ]; then
      printf '%d:%d\\n' "0x$(stat -L -c %t "$R$device")" "0x$(stat -L -c %T "$R$device")"
    else
      echo file
    fi
  done < "$R/proc/swaps"
}

# Whether the device is on, as /proc/swaps says it by its major:minor (each read whole, as the script runs under pipefail).
on() {
  local device listed
  device=$(mapped)
  listed=$(swaps)
  [ -n "$device" ] && [[ $'\n'"$listed"$'\n' == *$'\n'"$device"$'\n'* ]]
}

# Whether the kernel's zswap writeback holds of a cgroup's descendants, as a throwaway cgroup made under \$1, at 0, reads 1 as
# the kernel makes it (${HIERARCHICAL_WRITEBACK_CHANGE}); refused otherwise. The throwaway removed whatever it read. An
# indirect proof, and enough: the one change made a new cgroup start at 1 and the kernel check every cgroup above it, so a
# kernel whose new cgroup reads 1 has both, as mainline and its stable releases do; one carrying half of it, a vendor's
# own, would pass, and is what verify's device writes, held to mkswap's header page, and the runbook's watch would show.
hierarchical() {
  local proof="$1/alasio-zswap-proof" got
  [ ! -d "$proof" ] || rmdir "$proof"
  mkdir "$proof"
  got=$(cat "$proof/memory.zswap.writeback" 2>/dev/null || echo none)
  rmdir "$proof"
  [ "$got" = 1 ] || refuse "a cgroup made under $(basename "$1"), whose zswap writeback is 0, reads $got, not 1: the kernel keeps writeback of each cgroup alone, not of the cgroups above it (torvalds/linux ${HIERARCHICAL_WRITEBACK_CHANGE}), so a pod's cgroup could write back"
}

check() {
  local device other systemd free at proof said
  [ -e "$ZSWAP/enabled" ] || refuse "the kernel has no zswap (CONFIG_ZSWAP)"
  [ -e "$CGROUPS/system.slice/memory.zswap.writeback" ] || refuse "the kernel's cgroups have no memory.zswap.writeback"
  # Its writeback of the hierarchy, proven under a throwaway cgroup of its own at 0, made and removed.
  proof="$CGROUPS/alasio-zswap-check"
  [ ! -d "$proof" ] || { rmdir "$proof/alasio-zswap-proof" 2>/dev/null || true; rmdir "$proof"; }
  mkdir "$proof"
  echo 0 > "$proof/memory.zswap.writeback"
  grep -qw memory "$proof/cgroup.subtree_control" 2>/dev/null || echo +memory > "$proof/cgroup.subtree_control"
  said=$(hierarchical "$proof") || { rmdir "$proof"; refuse "$said"; }
  rmdir "$proof"
  systemd=$(systemctl --version | sed -n '1s/^systemd \\([0-9]*\\).*/\\1/p')
  [ -n "$systemd" ] || refuse "systemctl says no version of systemd"
  for tool in dmsetup losetup mkswap swapon swapoff fallocate; do
    command -v "$tool" >/dev/null || refuse "$tool is not installed"
  done
  modprobe -a loop dm_crypt lz4 2>/dev/null || refuse "the kernel cannot load loop, dm_crypt and lz4"
  # zsmalloc, where the kernel's zswap still takes another pool (its zpool parameter); one without the parameter has no other.
  if [ -e "$ZSWAP/zpool" ] && [ "$(cat "$ZSWAP/zpool")" != zsmalloc ]; then
    modprobe zsmalloc 2>/dev/null || refuse "the kernel has no zsmalloc, which zswap is to keep its pool in"
  fi
  device=$(mapped)
  other=$(swaps | grep -vx "\${device:-none}" || true)
  [ -z "$other" ] || refuse "another swap is active (/proc/swaps), which sessions' memory could be written to in the clear: turn it off first"
  if grep -q 'crashkernel=' "$R/proc/cmdline" || [ "$(cat "$R/sys/kernel/kexec_crash_loaded" 2>/dev/null || echo 0)" = 1 ]; then
    refuse "a crash kernel is set (crashkernel= or kdump), whose dump would hold the reclaimed sessions in the clear"
  fi
  if [ ! -e "$FILE" ]; then
    # Of the directory the file is made in, or the nearest one above it there is yet.
    at=$(dirname "$FILE")
    while [ ! -d "$at" ]; do at=$(dirname "$at"); done
    case "$(stat -f -c %T "$at")" in
      ext2/ext3|xfs) ;;
      *) refuse "$at is on $(stat -f -c %T "$at"), not ext4 or xfs, which swap over a loop device needs" ;;
    esac
    free=$(( $(stat -f -c '%a * %S' "$at") ))
    [ "$free" -ge $(( SIZE + MARGIN )) ] || refuse "$at has $free bytes free, less than the device's $SIZE and $MARGIN beside it"
  fi
}

# A cgroup's control set to 0, read back.
zeroed() {
  [ "$(cat "$1")" = 0 ]
}

start() {
  local systemd loop sectors key
  check
  systemd=$(systemctl --version | sed -n '1s/^systemd \\([0-9]*\\).*/\\1/p')
  # zswap: lz4 in zsmalloc, at most ${ZSWAP_MAX_POOL_PERCENT} % of memory, its shrinker off (it would write back), then on.
  echo lz4 > "$ZSWAP/compressor"
  if [ -e "$ZSWAP/zpool" ]; then
    echo zsmalloc > "$ZSWAP/zpool"
    [ "$(cat "$ZSWAP/zpool")" = zsmalloc ] || refuse "zswap did not take zsmalloc as its pool"
  fi
  echo ${ZSWAP_MAX_POOL_PERCENT} > "$ZSWAP/max_pool_percent"
  [ ! -e "$ZSWAP/shrinker_enabled" ] || echo N > "$ZSWAP/shrinker_enabled"
  echo Y > "$ZSWAP/enabled"
  [ "$(cat "$ZSWAP/enabled")" = Y ] && [ "$(cat "$ZSWAP/compressor")" = lz4 ] || refuse "zswap did not take its parameters"
  # The guard: kubepods.slice made now, before k3s, its writeback off, so no pod's cgroup made under it writes back; the
  # host's slices off swap and off writeback. systemd keeps what its drop-ins say; one before ${SYSTEMD_ZSWAP_WRITEBACK} knows no
  # MemoryZSwapWriteback=, and never writes memory.zswap.writeback, which is written here.
  systemctl start kubepods.slice
  [ -e "$CGROUPS/kubepods.slice/memory.zswap.writeback" ] || refuse "kubepods.slice has no memory controller as systemd started it, so its zswap writeback, the guard, is not set"
  if [ "$systemd" -lt ${SYSTEMD_ZSWAP_WRITEBACK} ]; then
    for slice in kubepods.slice system.slice user.slice; do echo 0 > "$CGROUPS/$slice/memory.zswap.writeback"; done
  fi
  systemctl set-property --runtime init.scope MemorySwapMax=0 $([ "$systemd" -lt ${SYSTEMD_ZSWAP_WRITEBACK} ] || echo MemoryZSwapWriteback=no)
  [ "$systemd" -ge ${SYSTEMD_ZSWAP_WRITEBACK} ] || echo 0 > "$CGROUPS/init.scope/memory.zswap.writeback"
  for control in kubepods.slice/memory.zswap.writeback system.slice/memory.zswap.writeback user.slice/memory.zswap.writeback \\
    init.scope/memory.zswap.writeback system.slice/memory.swap.max user.slice/memory.swap.max init.scope/memory.swap.max; do
    [ ! -e "$CGROUPS/$control" ] || zeroed "$CGROUPS/$control" || refuse "$control is not 0"
  done
  # And of the pods' slice itself: a cgroup made under it, as kubelet makes each pod's, reads 1, the slice's 0 holding of it.
  grep -qw memory "$CGROUPS/kubepods.slice/cgroup.subtree_control" 2>/dev/null || echo +memory > "$CGROUPS/kubepods.slice/cgroup.subtree_control"
  hierarchical "$CGROUPS/kubepods.slice"
  # The device: the file, a loop over it by direct I/O (no page cache to allocate as a page goes out), and a plain crypt
  # mapping over the loop under a key of 64 random bytes made now and kept nowhere but the kernel's table: given to
  # dmsetup on its standard input by printf, a builtin, never in a command's arguments nor in a file.
  if [ -z "$(mapped)" ]; then
    if [ ! -e "$FILE" ]; then
      install -d -m 700 "$(dirname "$FILE")"
      fallocate -l "$SIZE" "$FILE"
      chmod 600 "$FILE"
    fi
    loop=$(losetup -j "$FILE" | cut -d: -f1)
    loop=\${loop%%$'\n'*}
    [ -n "$loop" ] || loop=$(losetup --find --show --direct-io=on --nooverlap "$FILE")
    if [ "$(cat "$R/sys/block/\${loop#/dev/}/loop/dio")" != 1 ]; then
      losetup -d "$loop"
      refuse "the loop device over $FILE does not do direct I/O"
    fi
    sectors=$(( $(stat -c %s "$FILE") / 512 ))
    key=$(od -An -tx1 -N64 /dev/urandom | tr -d ' \\n')
    printf '0 %s crypt aes-xts-plain64 %s 0 %s 0\\n' "$sectors" "$key" "$loop" | dmsetup create "$NAME" --uuid "$UUID"
    key=
  fi
  # On last, its swap made on the mapping first, whenever it is not on: a start cut short after the mapping but before its
  # swap was made, or before it was on, is carried through by the next.
  if ! on; then
    mkswap "/dev/mapper/$NAME" >/dev/null
    swapon --priority -2 "/dev/mapper/$NAME"
  fi
  echo "on: /dev/mapper/$NAME, $(mapped), zswap $(cat "$ZSWAP/compressor") at most $(cat "$ZSWAP/max_pool_percent") %"
}

# What the runbook's host checks read, alasio up's gate once the service is on (./zswap.ts configureZswap): zswap on with
# lz4; alasio's swap on, the only swap, its mapping alasio's crypt one, whose table shows no key; the guard's controls at 0
# through a daemon-reload, which writes every unit's cgroup anew; the pods' slice's writeback holding of what kubelet makes
# under it; and the device written nothing but mkswap's header page. Refused, saying which, otherwise.
verify() {
  local device other key at dm=""
  [ "$(cat "$ZSWAP/enabled")" = Y ] && [ "$(cat "$ZSWAP/compressor")" = lz4 ] || refuse "zswap is not on with lz4"
  on || refuse "alasio's swap is not on"
  device=$(mapped)
  other=$(swaps | grep -vx "$device" || true)
  [ -z "$other" ] || refuse "another swap is active beside alasio's (/proc/swaps)"
  [ "$(dmsetup info -c --noheadings -o uuid "$NAME" | tr -d ' ')" = "$UUID" ] || refuse "the mapping $NAME is not alasio's encrypted one"
  key=$(dmsetup table "$NAME" | awk '{ print $5 }')
  [[ "$key" =~ ^0+$ ]] || refuse "dmsetup's table of $NAME shows its key"
  systemctl daemon-reload
  [ -e "$CGROUPS/kubepods.slice/memory.zswap.writeback" ] || refuse "kubepods.slice has no memory controller as systemd started it, so its zswap writeback, the guard, is not set"
  for control in kubepods.slice/memory.zswap.writeback system.slice/memory.zswap.writeback user.slice/memory.zswap.writeback \\
    init.scope/memory.zswap.writeback system.slice/memory.swap.max user.slice/memory.swap.max init.scope/memory.swap.max; do
    [ ! -e "$CGROUPS/$control" ] || zeroed "$CGROUPS/$control" || refuse "$control is not 0 after a daemon-reload"
  done
  hierarchical "$CGROUPS/kubepods.slice"
  for at in "$R"/sys/block/dm-*; do [ "$(cat "$at/dm/name" 2>/dev/null)" = "$NAME" ] && dm=$at; done
  [ -n "$dm" ] || refuse "the mapping $NAME has no block device"
  [ "$(awk '{ print $7 }' "$dm/stat")" -le 8 ] || refuse "alasio's swap was written $(awk '{ print $7 }' "$dm/stat") sectors, more than mkswap's header page"
}

stop() {
  local loop
  ! on || swapoff "/dev/mapper/$NAME"
  # The swap's close wakes udev, whose probe of the mapping holds it open a moment: the mapping is removed once udev has
  # settled, and again while it is busy, as dmsetup retries for some seconds.
  if [ -n "$(mapped)" ]; then
    ! command -v udevadm >/dev/null || udevadm settle --timeout=10 || true
    dmsetup remove --retry "$NAME"
  fi
  for loop in $(losetup -j "$FILE" | cut -d: -f1); do losetup -d "$loop"; done
  [ ! -e "$ZSWAP/enabled" ] || echo N > "$ZSWAP/enabled"
}

case "\${1:-}" in
  check) check ;;
  start) start ;;
  stop) stop ;;
  verify) verify ;;
  *) refuse "usage: $0 check | start | stop | verify" ;;
esac
`;
