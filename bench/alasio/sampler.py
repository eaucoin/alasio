#!/usr/bin/env python3
"""Spike: samples, every 100 ms until killed, where the runner's CPU goes and the queues of the
connections that carry a restore's pages, as JSON lines to stdout.

- host: the runner's CPU ticks since the sample before, user, nice, system, idle, iowait, irq,
  softirq and steal.
- cgroup: per cgroup of the runner's slices and pods (four levels under /sys/fs/cgroup, a pod's
  containers too), the CPU it used and the periods it was throttled since the sample before, only
  those that used some.
- names: every 5 s, the cgroups' processes, a command line each, to tell them apart.
- process, cpu: per process of WATCHED, its command line once, then the user and system ticks it
  used since the sample before.
- self: the sampler's own CPU, so that what it takes is known.
- tcp: per connection to or from a port of PORTS, in every network namespace of a watched process,
  its receive and send queues (only those with bytes queued, or new since the sample before).

    sudo python3 bench/alasio/sampler.py | gzip >"$BENCH_DIR/logs/sampler.jsonl.gz" &
"""
import json
import os
import sys
import time

# The store (SeaweedFS), its emulation (toxiproxy), runsc's processes (the Sentry and the gofers run
# as `exe`), the node agent and the benchmark (node), containerd's shims.
WATCHED = ("weed", "toxiproxy", "runsc", "exe", "node", "containerd-shim")
# SeaweedFS's S3 port and toxiproxy's listener for it.
PORTS = {8333, 28333}
INTERVAL = 0.1
ROOT = "/sys/fs/cgroup"


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return None


def host_ticks():
    return [int(v) for v in read("/proc/stat").split("\n", 1)[0].split()[1:9]]


def cgroups():
    """The cgroups sampled: the slices and their children, down to a pod's containers."""
    found = []

    def walk(path, depth):
        try:
            children = [entry.path for entry in os.scandir(path) if entry.is_dir()]
        except OSError:
            return
        for child in children:
            found.append(child)
            if depth < 4:
                walk(child, depth + 1)

    walk(ROOT, 1)
    return found


def cpu_stat(directory):
    text = read(f"{directory}/cpu.stat")
    if text is None:
        return None
    stat = dict(line.split() for line in text.splitlines() if line)
    return int(stat.get("usage_usec", 0)), int(stat.get("nr_throttled", 0)), int(stat.get("throttled_usec", 0))


def processes():
    """Every process, by pid, with its command, command line and cgroup."""
    found = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        comm = read(f"/proc/{entry}/comm")
        group = read(f"/proc/{entry}/cgroup")
        if comm is None or group is None:
            continue
        cmdline = (read(f"/proc/{entry}/cmdline") or "").replace("\0", " ")[:160]
        path = next((line[3:] for line in group.splitlines() if line.startswith("0::")), None)
        found[int(entry)] = (comm.strip(), cmdline, path)
    return found


def ticks_of(pid):
    text = read(f"/proc/{pid}/stat")
    if text is None:
        return None
    fields = text.rsplit(")", 1)[1].split()
    return int(fields[11]), int(fields[12])


def sockets_of(pid):
    out = []
    for name in ("tcp", "tcp6"):
        text = read(f"/proc/{pid}/net/{name}")
        for line in (text or "").splitlines()[1:]:
            p = line.split()
            lport, rport = int(p[1].rsplit(":", 1)[1], 16), int(p[2].rsplit(":", 1)[1], 16)
            if lport in PORTS or rport in PORTS:
                tx, rx = (int(q, 16) for q in p[4].split(":"))
                out.append((p[9], p[1], p[2], p[3], tx, rx))
    return out


def main():
    host = host_ticks()
    stats, ticks, seen = {}, {}, set()
    groups, watched, namespaces = [], {}, {}
    for sample in range(sys.maxsize):
        now = time.time()
        lines = []
        if sample % 50 == 0:
            groups = cgroups()
            every = processes()
            watched = {pid: info for pid, info in every.items() if info[0].startswith(WATCHED)}
            names = {}
            for comm, cmdline, path in every.values():
                names.setdefault(path, set()).add(f"{comm}: {cmdline[:100]}")
            lines.append({"t": now, "kind": "names", "cgroups": {path: sorted(n)[:6] for path, n in names.items()}})
            namespaces = {}
            for pid in watched:
                try:
                    namespaces.setdefault(os.readlink(f"/proc/{pid}/ns/net"), pid)
                except OSError:
                    pass
        now_host = host_ticks()
        lines.append({"t": now, "kind": "host", "ticks": [a - b for a, b in zip(now_host, host)]})
        host = now_host
        for directory in groups:
            stat = cpu_stat(directory)
            before = stats.get(directory)
            stats[directory] = stat
            if stat and before and stat[0] != before[0]:
                lines.append({"t": now, "kind": "cgroup", "cgroup": directory[len(ROOT):], "usage_us": stat[0] - before[0], "throttled": stat[1] - before[1], "throttled_us": stat[2] - before[2]})
        for pid, (comm, cmdline, _) in watched.items():
            t = ticks_of(pid)
            if t is None:
                continue
            before = ticks.get(pid)
            ticks[pid] = t
            if before is None:
                lines.append({"t": now, "kind": "process", "pid": pid, "comm": comm, "args": cmdline})
            elif t != before:
                lines.append({"t": now, "kind": "cpu", "pid": pid, "user": t[0] - before[0], "system": t[1] - before[1]})
        for ns, pid in namespaces.items():
            for inode, local, remote, state, tx, rx in sockets_of(pid):
                key = (ns, inode)
                if tx or rx or key not in seen:
                    seen.add(key)
                    lines.append({"t": now, "kind": "tcp", "ns": ns, "inode": inode, "local": local, "remote": remote, "state": state, "tx": tx, "rx": rx})
        own = os.times()
        lines.append({"t": now, "kind": "self", "user": own.user, "system": own.system})
        sys.stdout.write("".join(json.dumps(line) + "\n" for line in lines))
        sys.stdout.flush()
        time.sleep(max(0.0, INTERVAL - (time.time() - now)))


if __name__ == "__main__":
    main()
