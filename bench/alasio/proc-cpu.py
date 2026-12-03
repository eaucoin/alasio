"""The runner's processes' CPU time every 0.2 s, by group, to tell what keeps its CPUs busy.

Each sample is a line: "t <unix seconds>" then "<group> <clock ticks>" per group, the user and
system time of every live process of it summed, read from /proc/<pid>/stat. A process's group is
the first of GROUPS whose name its argv[0]'s base name or its comm starts with, else "other".

    python3 bench/alasio/proc-cpu.py >logs/proc-cpu.log
"""
import os
import sys
import time

GROUPS = [
    ("runsc-sandbox", "sentry"),
    ("runsc-gofer", "gofer"),
    ("runsc", "runsc"),
    ("containerd-shim", "shim"),
    ("containerd", "containerd"),
    ("k3s", "k3s"),
    ("weed", "store"),
    ("toxiproxy", "proxy"),
    ("node", "node"),
    ("bayma", "bayma"),
]


def group(pid):
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            argv0 = os.path.basename(f.read().split(b"\0", 1)[0].decode(errors="replace"))
        with open(f"/proc/{pid}/stat") as f:
            stat = f.read()
    except OSError:
        return None, 0
    comm = stat[stat.index("(") + 1:stat.rindex(")")]
    fields = stat[stat.rindex(")") + 2:].split()
    ticks = int(fields[11]) + int(fields[12])
    for prefix, name in GROUPS:
        if argv0.startswith(prefix) or comm.startswith(prefix):
            return name, ticks
    return "other", ticks


while True:
    sums = {}
    for entry in os.scandir("/proc"):
        if entry.name.isdigit():
            name, ticks = group(entry.name)
            if name is not None:
                sums[name] = sums.get(name, 0) + ticks
    lines = [f"t {time.time():.3f}"] + [f"{name} {ticks}" for name, ticks in sorted(sums.items())]
    sys.stdout.write("\n".join(lines) + "\n")
    sys.stdout.flush()
    time.sleep(0.2)
