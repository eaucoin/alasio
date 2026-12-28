# The Python tasks, installed into a bayma Python session by the driver's setup exec, which prepends
# `PARAMS = {...}`. Each is what an agent's session holds as its user goes away, and answers the same
# calls: `first`, the small thing the next message asks for; `verify`, everything read back and checked;
# `mark` and `gaps`, around a save, the longest time a thread that wakes every 1 ms did not run.
import hashlib
import importlib
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request

if "bench" in globals():
    raise RuntimeError("this session holds a task already")

MIB = 1 << 20


def rss_bytes(pids=None):
    total = 0
    for pid in pids or [os.getpid()]:
        try:
            with open(f"/proc/{pid}/status") as status:
                total += next(int(line.split()[1]) for line in status if line.startswith("VmRSS:")) * 1024
        except (OSError, StopIteration):
            pass
    return total


def packages(*names):
    # Into the workspace, as an agent installs what a session lacks.
    target = os.path.join(PARAMS["workspace"], ".packages")
    if not os.path.isdir(target):
        for attempt in range(3):
            done = subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "--disable-pip-version-check", "--no-cache-dir", "--target", target, *names], capture_output=True, text=True)
            if done.returncode == 0:
                break
        else:
            raise RuntimeError("pip: " + done.stderr[-1500:])
    if target not in sys.path:
        sys.path.insert(0, target)
    importlib.invalidate_caches()


class Task:
    pids = None
    # What the task's own work counts, where it goes on in the background: the rate of a window is its slowdown.
    work = None

    def __init__(self):
        self.marker = hashlib.sha256(f"{PARAMS['runId']}/{PARAMS['fixture']}".encode()).hexdigest()
        self.measuring = threading.Event()
        self.max_gap_ms = 0.0
        # Each gap over 10 ms, by the clock's time at its end.
        self.long_gaps = []
        self.ticks = 0
        self.steady = None
        self.failures = []
        self.setup()
        threading.Thread(target=self._tick, daemon=True).start()

    def _tick(self):
        while True:
            self.measuring.wait()
            last = time.monotonic()
            while self.measuring.is_set():
                time.sleep(0.001)
                now = time.monotonic()
                gap = (now - last) * 1000
                self.max_gap_ms = max(self.max_gap_ms, gap)
                if gap > 10 and len(self.long_gaps) < 100:
                    self.long_gaps.append([time.time(), gap])
                self.ticks += 1
                last = now

    def said(self, **more):
        return {"marker": self.marker, **more}

    def baseline(self):
        if self.work is not None:
            before, at = self.work(), time.monotonic()
            time.sleep(5)
            self.steady = (self.work() - before) / (time.monotonic() - at)
        return {"baseline_rate": self.steady, "rss_bytes": rss_bytes(self.pids)}

    def mark(self):
        self.max_gap_ms = 0.0
        self.long_gaps = []
        self.ticks = 0
        self.marked_at = time.monotonic()
        self.marked_work = self.work() if self.work is not None else None
        self.measuring.set()
        return {"marked": True}

    def gaps(self):
        self.measuring.clear()
        window = time.monotonic() - self.marked_at
        rate = (self.work() - self.marked_work) / window if self.work is not None else None
        return {"max_gap_ms": self.max_gap_ms, "long_gaps": self.long_gaps, "ticks": self.ticks, "window_ms": window * 1000, "rate": rate, "slowdown": rate / self.steady if rate is not None and self.steady else None}

    def check(self, what, ok):
        if not ok:
            self.failures.append(what)
        return bool(ok)

    def verify(self):
        self.failures = []
        said = {"memory": None, "children": None, "file": None, "socket": None, "running": None}
        said.update(self.verified())
        return self.said(**said, failures=self.failures, rss_bytes=rss_bytes(self.pids))


class FreshPython(Task):
    # What the driver keeps in the session, for what it runs in others beside it.
    kept = None

    def keep(self, what):
        self.kept = what
        return {}

    def setup(self):
        self.names = ["ada", "grace", "edsger"]
        self.totals = {name: len(name) * 7 for name in self.names}
        self.double = lambda n: n * 2

    def first(self):
        return self.said(answer=self.double(sum(self.totals.values())))

    def verified(self):
        return {"memory": self.check("the variables are not as set", self.names == ["ada", "grace", "edsger"] and self.totals == {"ada": 21, "grace": 35, "edsger": 42} and self.double(4) == 8)}


class CsvAnalysis(Task):
    # A CSV of `size` MB, read into a data frame, grouped and charted; the frame, its summaries and the figure are kept.
    def setup(self):
        packages("numpy==2.5.5", "pandas==3.1.2", "matplotlib==3.11.2")
        os.environ["MPLCONFIGDIR"] = os.path.join(PARAMS["workspace"], ".mpl")
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import numpy as np
        import pandas as pd
        self.pd, self.plt = pd, plt
        path = os.path.join(PARAMS["workspace"], "orders.csv")
        rng = np.random.default_rng(int(self.marker[:8], 16))
        regions, products = np.array(["north", "south", "east", "west", "centre"]), np.array([f"item-{i:03d}" for i in range(400)])
        written = 0
        with open(path, "w") as out:
            out.write("id,day,region,product,units,price,note\n")
            while written < PARAMS["size"] * 1_000_000:
                n = 100_000
                columns = zip(range(n), rng.integers(1, 366, n), regions[rng.integers(0, 5, n)], products[rng.integers(0, 400, n)], rng.integers(1, 60, n), np.round(rng.gamma(2.0, 20.0, n), 2), rng.integers(1 << 40, 1 << 44, n))
                text = "".join(f"{a},{b},{c},{d},{e},{f},n{g:x}\n" for a, b, c, d, e, f, g in columns)
                written += len(text)
                out.write(text)
        self.frame = pd.read_csv(path)
        self.frame["revenue"] = self.frame["units"] * self.frame["price"]
        self.by_region = self.frame.groupby("region")["revenue"].agg(["sum", "mean", "count"])
        self.by_day = self.frame.pivot_table(index="day", columns="region", values="revenue", aggfunc="sum")
        self.figure, axes = plt.subplots(figsize=(9, 4))
        self.by_day.plot(ax=axes)
        self.figure.savefig(os.path.join(PARAMS["workspace"], "revenue.png"))
        self.top = self.frame.groupby("product")["revenue"].sum().nlargest(5).to_dict()
        self.digest = self.whole()

    def whole(self):
        return int(self.pd.util.hash_pandas_object(self.frame, index=True).sum())

    def first(self):
        # What a user asks next: a chart of what is already summarised.
        figure, axes = self.plt.subplots(figsize=(6, 4))
        self.by_region["sum"].plot.bar(ax=axes)
        path = os.path.join(PARAMS["workspace"], "regions.png")
        figure.savefig(path)
        self.plt.close(figure)
        return self.said(rows=len(self.frame), png_bytes=os.path.getsize(path))

    def verified(self):
        same = self.frame.groupby("product")["revenue"].sum().nlargest(5).to_dict() == self.top
        return {"memory": self.check("the frame is not as read", self.whole() == self.digest and same)}


class BigTable(Task):
    # A table of `size` MiB in 32 columns; the next call reads one of them.
    def setup(self):
        packages("numpy==2.5.5", "pandas==3.1.2")
        import numpy as np
        import pandas as pd
        rows = PARAMS["size"] * MIB // 32 // 8
        rng = np.random.default_rng(int(self.marker[:8], 16))
        self.table = pd.DataFrame({f"c{i:02d}": rng.standard_normal(rows) for i in range(32)}, copy=False)
        self.digests = [self.of(name) for name in self.table]
        self.mean = float(self.table["c17"].mean())

    def of(self, name):
        return hashlib.blake2b(memoryview(self.table[name].to_numpy()).cast("B")).hexdigest()

    def first(self):
        return self.said(right=float(self.table["c17"].mean()) == self.mean)

    def verified(self):
        return {"memory": self.check("a column is not as made", [self.of(name) for name in self.table] == self.digests)}


class LanguageModel(Task):
    # SmolLM2-360M's published weights, as 32-bit floats, run by a small Llama of NumPy's, writing one token
    # after another in the background, always the likeliest, so that what it writes is known: from the prompt
    # to LIMIT tokens, then from the prompt again.
    REPO = "HuggingFaceTB/SmolLM2-360M"
    REVISION = "f8027fd0eaeea54caa13c31d31b9fdc459c38b49"
    LAYERS, WIDTH, HEADS, KV_HEADS, THETA, EPS = 32, 960, 15, 5, 100000.0, 1e-5
    PROMPT = [504, 3575, 282, 4649, 314]
    LIMIT = 192

    def setup(self):
        packages("numpy==2.5.5")
        import numpy as np
        self.np = np
        path = os.path.join(PARAMS["workspace"], "model.safetensors")
        source = f"https://huggingface.co/{self.REPO}/resolve/{self.REVISION}/model.safetensors"
        for attempt in range(3):
            try:
                urllib.request.urlretrieve(source, path)
                break
            except OSError:
                if attempt == 2:
                    raise
        raw = np.memmap(path, dtype=np.uint8, mode="r")
        head = int.from_bytes(raw[:8].tobytes(), "little")
        self.weights = {}
        for name, at in json.loads(raw[8 : 8 + head].tobytes()).items():
            if name == "__metadata__":
                continue
            begin, end = at["data_offsets"]
            data = raw[8 + head + begin : 8 + head + end]
            if at["dtype"] == "BF16":
                value = (data.view("<u2").astype(np.uint32) << 16).view(np.float32)
            else:
                value = data.view("<f4").copy()
            self.weights[name.removeprefix("model.")] = value.reshape(at["shape"])
        del raw, data
        os.unlink(path)
        size = self.WIDTH // self.HEADS
        inverse = 1.0 / self.THETA ** (np.arange(0, size, 2, dtype=np.float32) / size)
        angles = np.outer(np.arange(self.LIMIT + 8, dtype=np.float32), inverse)
        angles = np.concatenate([angles, angles], axis=1)
        self.cos, self.sin = np.cos(angles), np.sin(angles)
        self.digest = self.weigh()
        self.reference = None
        self.produced = 0
        self.mismatch = None
        self.current = []
        self.paused = threading.Event()
        self.idle = threading.Event()
        self.reference = self.generate(self.LIMIT)
        self.work = lambda: self.produced
        threading.Thread(target=self._write, daemon=True).start()

    def weigh(self):
        digest = hashlib.blake2b()
        for name in sorted(self.weights):
            digest.update(memoryview(self.weights[name].reshape(-1)).cast("B"))
        return digest.hexdigest()

    def norm(self, x, name):
        return x / self.np.sqrt((x * x).mean(-1, keepdims=True) + self.EPS) * self.weights[name]

    def turned(self, x, at):
        half = x.shape[-1] // 2
        cos, sin = self.cos[at : at + x.shape[1]], self.sin[at : at + x.shape[1]]
        return x * cos + self.np.concatenate([-x[..., half:], x[..., :half]], -1) * sin

    def step(self, tokens, at, cache):
        np, w = self.np, self.weights
        size, repeat = self.WIDTH // self.HEADS, self.HEADS // self.KV_HEADS
        x = w["embed_tokens.weight"][tokens]
        n = len(tokens)
        for i in range(self.LAYERS):
            p = f"layers.{i}."
            h = self.norm(x, p + "input_layernorm.weight")
            q = (h @ w[p + "self_attn.q_proj.weight"].T).reshape(n, self.HEADS, size).transpose(1, 0, 2)
            k = (h @ w[p + "self_attn.k_proj.weight"].T).reshape(n, self.KV_HEADS, size).transpose(1, 0, 2)
            v = (h @ w[p + "self_attn.v_proj.weight"].T).reshape(n, self.KV_HEADS, size).transpose(1, 0, 2)
            keys, values = cache[i]
            keys[:, at : at + n], values[:, at : at + n] = self.turned(k, at), v
            scores = self.turned(q, at) @ np.repeat(keys[:, : at + n], repeat, 0).transpose(0, 2, 1) / np.sqrt(np.float32(size))
            if n > 1:
                scores += np.triu(np.full((n, at + n), -np.inf, np.float32), at + 1)
            scores = np.exp(scores - scores.max(-1, keepdims=True))
            scores /= scores.sum(-1, keepdims=True)
            x = x + (scores @ np.repeat(values[:, : at + n], repeat, 0)).transpose(1, 0, 2).reshape(n, -1) @ w[p + "self_attn.o_proj.weight"].T
            h = self.norm(x, p + "post_attention_layernorm.weight")
            gate = h @ w[p + "mlp.gate_proj.weight"].T
            x = x + (gate / (1 + np.exp(-gate)) * (h @ w[p + "mlp.up_proj.weight"].T)) @ w[p + "mlp.down_proj.weight"].T
        return int((self.norm(x[-1:], "norm.weight") @ w["embed_tokens.weight"].T).argmax())

    def generate(self, limit, each=None):
        np, size = self.np, self.WIDTH // self.HEADS
        cache = [(np.zeros((self.KV_HEADS, limit + 8, size), np.float32), np.zeros((self.KV_HEADS, limit + 8, size), np.float32)) for _ in range(self.LAYERS)]
        tokens, at = list(self.PROMPT), 0
        while len(tokens) < limit:
            tokens.append(self.step(tokens[at:], at, cache))
            at = len(tokens) - 1
            if each is not None and not each(tokens):
                break
        return tokens

    def _write(self):
        def each(tokens):
            self.current = tokens
            self.produced += 1
            if tokens[-1] != self.reference[len(tokens) - 1] and self.mismatch is None:
                self.mismatch = (len(tokens), tokens[-1])
            if self.paused.is_set():
                self.idle.set()
                while self.paused.is_set():
                    time.sleep(0.001)
                self.idle.clear()
            return True

        while True:
            self.generate(self.LIMIT, each)

    def first(self):
        # What has been written, once one more token is.
        before = self.produced
        while self.produced == before:
            time.sleep(0.001)
        return self.said(tokens=len(self.current), produced=self.produced)

    def verified(self):
        before = self.produced
        until = time.monotonic() + 60
        while self.produced == before and time.monotonic() < until:
            time.sleep(0.05)
        running = self.produced > before
        self.paused.set()
        self.idle.wait(60)
        memory = self.weigh() == self.digest
        written = self.current == self.reference[: len(self.current)] and self.mismatch is None
        self.paused.clear()
        return {"memory": self.check("the weights are not as loaded", memory) & self.check(f"the text went another way at token {self.mismatch}", written), "running": self.check("the model writes no more", running)}


class LadderMemory(Task):
    # `size` MiB of random bytes, held and left alone.
    def setup(self):
        import mmap
        import random
        rng = random.Random(int(self.marker[:8], 16))
        self.held = mmap.mmap(-1, PARAMS["size"] * MIB, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
        for at in range(0, len(self.held), MIB):
            self.held[at : at + MIB] = rng.randbytes(MIB)
        self.digest = self.whole()

    def whole(self):
        digest = hashlib.blake2b()
        with memoryview(self.held) as view:
            for at in range(0, len(view), MIB):
                digest.update(view[at : at + MIB])
        return digest.hexdigest()

    def first(self):
        return self.said(byte=self.held[len(self.held) // 2])

    def verified(self):
        return {"memory": self.check("the memory is not as written", self.whole() == self.digest)}


class LadderProcesses(Task):
    # `size` children, each a `cat` with a pipe to it and one from it.
    def setup(self):
        self.children = []
        for _ in range(PARAMS["size"]):
            in_r, in_w = os.pipe()
            out_r, out_w = os.pipe()
            os.set_inheritable(in_r, True)
            os.set_inheritable(out_w, True)
            pid = os.posix_spawn("/bin/cat", ["cat"], {}, file_actions=[(os.POSIX_SPAWN_DUP2, in_r, 0), (os.POSIX_SPAWN_DUP2, out_w, 1), (os.POSIX_SPAWN_CLOSE, in_r), (os.POSIX_SPAWN_CLOSE, out_w)])
            os.close(in_r)
            os.close(out_w)
            self.children.append((pid, in_w, out_r))
        self.pids = [os.getpid(), *(pid for pid, _, _ in self.children)]
        for index in range(len(self.children)):
            self.ask(index)
            # A line each leaves in its pipe, unread, for after the restore.
            os.write(self.children[index][1], f"left {index}\n".encode())

    def ask(self, index):
        _, to, back = self.children[index]
        os.write(to, f"{index}\n".encode())
        return os.read(back, 64)

    def first(self):
        os.write(self.children[0][1], b"now\n")
        return self.said(children=len(self.children))

    def verified(self):
        import select
        wrong = gone = 0
        for index, (pid, to, back) in enumerate(self.children):
            if os.waitpid(pid, os.WNOHANG) != (0, 0):
                gone += 1
                continue
            os.write(to, b"end\n")
            # Not select(), which takes no descriptor past 1,023.
            said, deadline, answers = b"", time.monotonic() + 10, select.poll()
            answers.register(back, select.POLLIN)
            while not said.endswith(b"end\n") and answers.poll(max(0, deadline - time.monotonic()) * 1000):
                said += os.read(back, 256)
            wrong += said != f"left {index}\n".encode() + (b"now\n" if index == 0 else b"") + b"end\n"
        return {"children": self.check(f"{gone} children are gone", gone == 0) & self.check(f"{wrong} children do not answer as asked", wrong == 0)}


class LadderFiles(Task):
    # `size` files of 4 KiB in /tmp, which is the sandbox's own memory and so in its image.
    def setup(self):
        self.root = "/tmp/ladder-files"
        for index in range(PARAMS["size"]):
            folder = f"{self.root}/{index // 1000}"
            if index % 1000 == 0:
                os.makedirs(folder)
            with open(f"{folder}/{index}", "wb") as out:
                out.write(self.of(index))

    def of(self, index):
        return hashlib.blake2b(f"{self.marker}{index}".encode()).digest() * 64

    def first(self):
        with open(f"{self.root}/0/0", "rb") as one:
            return self.said(right=one.read() == self.of(0))

    def verified(self):
        found = wrong = 0
        for folder, _, names in os.walk(self.root):
            for name in names:
                found += 1
                with open(f"{folder}/{name}", "rb") as one:
                    wrong += one.read() != self.of(int(name))
        return {"file": self.check(f"{found} files of {PARAMS['size']}, {wrong} of them wrong", found == PARAMS["size"] and wrong == 0)}


class LadderCycles(Task):
    # A session saved and restored again and again; each time it adds what it checks from then on.
    def setup(self):
        self.count = 0
        self.held = []
        self.path = os.path.join(PARAMS["workspace"], "cycles.log")
        self.log = open(self.path, "a+b", buffering=0)
        self.child = subprocess.Popen(["cat"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        self.pids = [os.getpid(), self.child.pid]
        self.beats = 0
        threading.Thread(target=self._beat, daemon=True).start()
        self.first()

    def _beat(self):
        while True:
            self.beats += 1
            time.sleep(0.01)

    def of(self, index):
        return hashlib.blake2b(f"{self.marker}{index}".encode()).digest() * (MIB // 64)

    def first(self):
        # Each cycle's own work: 1 MiB more, a line in the file, a word to the child.
        self.held.append(self.of(self.count))
        self.log.write(f"{self.count}\n".encode())
        self.child.stdin.write(f"{self.count}\n".encode())
        said = self.child.stdout.read(64)
        self.count += 1
        return self.said(count=self.count, right=said == f"{self.count - 1}\n".encode())

    def verified(self):
        before = self.beats
        time.sleep(0.1)
        self.log.seek(0)
        return {
            "memory": self.check("what an earlier cycle left is not as it was", all(held == self.of(i) for i, held in enumerate(self.held))),
            "file": self.check("the log is not what the cycles wrote", self.log.read() == b"".join(f"{i}\n".encode() for i in range(self.count))),
            "children": self.check("the child is gone", self.child.poll() is None),
            "running": self.check("the thread runs no more", self.beats > before),
        }


TASKS = {
    "fresh-python": FreshPython,
    "beside": FreshPython,
    "csv-analysis": CsvAnalysis,
    "big-table": BigTable,
    "language-model": LanguageModel,
    "ladder-memory": LadderMemory,
    "ladder-processes": LadderProcesses,
    "ladder-files": LadderFiles,
    "ladder-cycles": LadderCycles,
}
PARAMS["size"] = PARAMS["sizeMib"]
bench = TASKS[PARAMS["fixture"]]()
print("BENCH:" + json.dumps({"marker": bench.marker, "pids": bench.pids or [os.getpid()], "rss_bytes": rss_bytes(bench.pids)}))
