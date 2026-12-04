#!/usr/bin/env python3
"""Spike: samples, every 50 ms until killed, the CPU of the processes that carry a restore's pages
and the queues of the TCP connections they carry them on, as JSON lines to stdout.

- cpu: per process whose command is one of WATCHED's, the user and system ticks it used since the
  sample before (only those that used some).
- host: the runner's CPU ticks since the sample before, user, nice, system, idle, iowait, irq,
  softirq and steal.
- tcp: per connection to or from a port of PORTS, in every network namespace of a watched process,
  its receive and send queues (only those with bytes queued, or new since the sample before).

    sudo python3 bench/alasio/sampler.py | gzip >"$BENCH_DIR/logs/sampler.jsonl.gz" &
"""
import json
import os
import sys
import time

# The store (SeaweedFS), its emulation (toxiproxy), runsc's processes (the Sentry, the gofers, the
# checkpoint gofer), the node agent and its proxy (node), containerd's shims.
WATCHED = ("weed", "toxiproxy", "runsc", "gofer", "exe", "node", "containerd-shim")
# SeaweedFS's S3 port, toxiproxy's listener for it, and the node agent's proxy's (any it listens on is
# caught by its peer's port being one of these, or by its own process's namespace).
PORTS = {8333, 28333}
INTERVAL = 0.05


def comm_of(pid):
    try:
        with open(f"/proc/{pid}/comm") as f:
            return f.read().strip()
    except OSError:
        return None


def ticks_of(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            fields = f.read().rsplit(")", 1)[1].split()
        return int(fields[11]), int(fields[12])
    except (OSError, IndexError, ValueError):
        return None


def args_of(pid):
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return f.read().replace(b"\0", b" ").decode(errors="replace")[:160]
    except OSError:
        return ""


def sockets_of(pid):
    out = []
    for name in ("tcp", "tcp6"):
        try:
            with open(f"/proc/{pid}/net/{name}") as f:
                next(f)
                for line in f:
                    p = line.split()
                    local, remote, state, queues, inode = p[1], p[2], p[3], p[4], p[9]
                    lport, rport = int(local.rsplit(":", 1)[1], 16), int(remote.rsplit(":", 1)[1], 16)
                    if lport in PORTS or rport in PORTS:
                        tx, rx = (int(q, 16) for q in queues.split(":"))
                        out.append((inode, local, remote, state, tx, rx))
        except OSError:
            pass
    return out


def host_ticks():
    """The runner's CPU ticks, user, nice, system, idle, iowait, irq, softirq and steal, of all its CPUs."""
    with open("/proc/stat") as f:
        return [int(v) for v in f.readline().split()[1:9]]


def watched():
    """The watched processes running, by pid, with their commands."""
    found = {}
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            comm = comm_of(int(entry))
            if comm is not None and comm.startswith(WATCHED):
                found[int(entry)] = comm
    return found


def main():
    ticks, names, seen = {}, {}, set()
    pids = {}
    host = host_ticks()
    for sample in range(sys.maxsize):
        now = time.time()
        lines = []
        namespaces = {}
        # The processes looked for again every second, the samples between of those found.
        if sample % 20 == 0:
            pids = watched()
        now_host = host_ticks()
        lines.append({"t": now, "kind": "host", "ticks": [a - b for a, b in zip(now_host, host)]})
        host = now_host
        for pid, comm in pids.items():
            t = ticks_of(pid)
            if t is None:
                continue
            before = ticks.get(pid)
            ticks[pid] = t
            if pid not in names:
                names[pid] = args_of(pid)
                lines.append({"t": now, "kind": "process", "pid": pid, "comm": comm, "args": names[pid]})
            if before is not None and t != before:
                lines.append({"t": now, "kind": "cpu", "pid": pid, "user": t[0] - before[0], "system": t[1] - before[1]})
            try:
                namespaces.setdefault(os.readlink(f"/proc/{pid}/ns/net"), pid)
            except OSError:
                pass
        for ns, pid in namespaces.items():
            for inode, local, remote, state, tx, rx in sockets_of(pid):
                key = (ns, inode)
                if tx or rx or key not in seen:
                    seen.add(key)
                    lines.append({"t": now, "kind": "tcp", "ns": ns, "inode": inode, "local": local, "remote": remote, "state": state, "tx": tx, "rx": rx})
        sys.stdout.write("".join(json.dumps(line) + "\n" for line in lines))
        sys.stdout.flush()
        time.sleep(max(0.0, INTERVAL - (time.time() - now)))


if __name__ == "__main__":
    main()
