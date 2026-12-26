/**
 * The script of the service `alasio-swap` (./swap.ts), which turns on, as the machine boots and
 * before k3s, the encrypted swap device frozen sessions' memory is moved to: `check` refuses,
 * saying why on its standard output, and changes nothing; `start` refuses as `check` does, then
 * turns zswap off and sets the device up, each step skipping what is so already, `swapon` last;
 * `verify` reads it back; `stop` takes it down, the swap off first, which brings every page back.
 * Every path of the machine's it reads or writes is under ALASIO_SWAP_ROOT, empty but in tests.
 *
 * zswap is off, as it would hold a page compressed in RAM first, and spend a processor on pages
 * that do not compress, which a session's often do not: with it off, a page goes to the device as
 * it is, encrypted by dm-crypt on its way.
 */

/** The swap device's name, as device-mapper maps it, /dev/mapper/<name>. */
export const SWAP_NAME = "alasio-swap";
/** Its mapping's uuid, a crypt mapping's as cryptsetup names a plain one's, which the node agent checks before a reclaim (src/node-agent/reclaim.ts). */
export const SWAP_UUID = `CRYPT-PLAIN-${SWAP_NAME}`;
/** The file the device is made over. */
export const SWAP_FILE = "/var/lib/alasio/swap";
/** The device's size, which caps what a node's frozen sessions hold on it. */
export const SWAP_BYTES = 8 * 1024 ** 3;
/** What must be free on the device's filesystem beside it as it is made. */
export const SWAP_FREE_MARGIN_BYTES = 10 * 1024 ** 3;

/** The script, as the module says. */
export const swapScript = (): string => `#!/bin/bash
# The encrypted swap device frozen sessions' memory is moved to: alasio up writes this file (cli/src/cluster/swap-script.ts). check | start | stop | verify.
set -euo pipefail
R="\${ALASIO_SWAP_ROOT:-}"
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

check() {
  local device other free at
  [ -e "$CGROUPS/system.slice/memory.swap.max" ] || refuse "the kernel's cgroups have no memory.swap.max"
  for tool in dmsetup losetup mkswap swapon swapoff fallocate; do
    command -v "$tool" >/dev/null || refuse "$tool is not installed"
  done
  modprobe -a loop dm_crypt 2>/dev/null || refuse "the kernel cannot load loop and dm_crypt"
  device=$(mapped)
  other=$(swaps | grep -vx "\${device:-none}" || true)
  [ -z "$other" ] || refuse "another swap is active (/proc/swaps), which sessions' memory could be written to in the clear: turn it off first"
  if grep -q 'crashkernel=' "$R/proc/cmdline" || [ "$(cat "$R/sys/kernel/kexec_crash_loaded" 2>/dev/null || echo 0)" = 1 ]; then
    refuse "a crash kernel is set (crashkernel= or kdump), whose dump would hold sessions, and the swap's key, in the clear"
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

# The host's slices off swap, as their drop-ins and init.scope's setting say; refused, saying which, otherwise.
unswapped() {
  local slice
  for slice in system.slice user.slice init.scope; do
    [ ! -e "$CGROUPS/$slice/memory.swap.max" ] || [ "$(cat "$CGROUPS/$slice/memory.swap.max")" = 0 ] || refuse "$slice/memory.swap.max is not 0$1"
  done
}

# Whether zswap is off, or the kernel has none.
unzswapped() {
  [ ! -e "$ZSWAP/enabled" ] || [ "$(cat "$ZSWAP/enabled")" = N ]
}

start() {
  local loop sectors key
  check
  [ ! -e "$ZSWAP/enabled" ] || echo N > "$ZSWAP/enabled"
  unzswapped || refuse "zswap was not turned off"
  systemctl set-property --runtime init.scope MemorySwapMax=0
  unswapped ""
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
  echo "on: /dev/mapper/$NAME, $(mapped)"
}

# What alasio up's gate reads once the service is on (./swap.ts configureSwap): zswap off; alasio's swap on, the only swap,
# its mapping alasio's crypt one, whose table shows no key, over a loop of direct I/O; and the host's slices off swap through
# a daemon-reload, which writes every unit's cgroup anew. Refused, saying which, otherwise.
verify() {
  local device other key loop
  unzswapped || refuse "zswap is on"
  on || refuse "alasio's swap is not on"
  device=$(mapped)
  other=$(swaps | grep -vx "$device" || true)
  [ -z "$other" ] || refuse "another swap is active beside alasio's (/proc/swaps)"
  [ "$(dmsetup info -c --noheadings -o uuid "$NAME" | tr -d ' ')" = "$UUID" ] || refuse "the mapping $NAME is not alasio's encrypted one"
  key=$(dmsetup table "$NAME" | awk '{ print $5 }')
  [[ "$key" =~ ^0+$ ]] || refuse "dmsetup's table of $NAME shows its key"
  loop=$(losetup -j "$FILE" | cut -d: -f1)
  [ "$(cat "$R/sys/block/\${loop#/dev/}/loop/dio" 2>/dev/null)" = 1 ] || refuse "alasio's swap is over no loop device of direct I/O"
  systemctl daemon-reload
  unswapped " after a daemon-reload"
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
}

case "\${1:-}" in
  check) check ;;
  start) start ;;
  stop) stop ;;
  verify) verify ;;
  *) refuse "usage: $0 check | start | stop | verify" ;;
esac
`;
