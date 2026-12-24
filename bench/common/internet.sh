#!/usr/bin/env bash
# The internet, for the instances of the subnet $1 whose root filesystem is $2, where the cases asked
# hold `runtimes`, whose C# session's first start restores its reference assemblies from NuGet, or
# BENCH_INTERNET is full, as the tasks fetch the packages they use. The other cases reach nothing beyond the runner, and run without it. Run as root.
set -euo pipefail
case "${BENCH_INTERNET:-} ${BENCH_CASES:-} " in full\ * | *" runtimes/"*) ;; *) exit 0 ;; esac
sysctl --quiet --write net.ipv4.ip_forward=1
iptables --table nat --append POSTROUTING --source "$1" ! --destination "$1" --jump MASQUERADE
iptables --insert FORWARD --source "$1" --jump ACCEPT
iptables --insert FORWARD --destination "$1" --jump ACCEPT
rm -f "$2/etc/resolv.conf"
printf 'nameserver 8.8.8.8\nnameserver 1.1.1.1\n' >"$2/etc/resolv.conf"
chmod 0644 "$2/etc/resolv.conf"
