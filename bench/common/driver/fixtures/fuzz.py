# The interpreter in Python of the fuzzer's programs (../fuzz.ts says what each step does), installed into
# a bayma Python session by the driver's setup exec, which prepends `PARAMS = {...}`. It takes the steps of
# the file `steps`, one after another, in a thread; `stop` has it end after the step it is at, and says
# how many it took and what it reads back of everything it holds.
import hashlib
import json
import os
import signal
import socket
import subprocess
import threading
import time

if "bench" in globals():
    raise RuntimeError("this session holds a program already")

M = 0xFFFFFFFF
START = 2166136261


def fold(h, w):
    return ((h ^ (w & M)) * 16777619) & M


def word(tag, i):
    return (tag * 2654435761 + i * 40503) & M


def run_of(tag, n):
    return bytes((word(tag, i) >> 11) & 255 for i in range(n))


def digest_bytes(data):
    h = START
    for each in data:
        h = ((h ^ each) * 16777619) & M
    return h


def digest_block(view):
    h = START
    for at in range(0, len(view), 4096):
        p = START
        for w in memoryview(view)[at : at + 4096].cast("I"):
            p = ((p ^ w) * 16777619) & M
        h = fold(h, p)
    return h


def page_of(tag):
    return b"".join(word(tag, i).to_bytes(4, "little") for i in range(1024))


def threads_number(c):
    h = START
    for i in range(5000):
        h = fold(h, c + i)
    return h


def exactly(read, n):
    got = b""
    while len(got) < n:
        more = read(n - len(got))
        if not more:
            raise RuntimeError(f"a queue ended after {len(got)} of {n} bytes")
        got += more
    return got


class Bench:
    def __init__(self):
        self.marker = hashlib.sha256(f"{PARAMS['runId']}/{PARAMS['fixture']}".encode()).hexdigest()
        self.steps = [tuple(map(int, line.split())) for line in PARAMS["steps"].splitlines()]
        self.count = 0
        self.acc = START
        self.failure = None
        self.stopping = threading.Event()
        self.ended = threading.Event()
        self.blocks, self.files, self.children, self.threads, self.copies = {}, {}, {}, {}, {}
        self.fired = 0
        self.fired_lock = threading.Lock()
        self.signals = [0, 0]
        for index, each in enumerate((signal.SIGUSR1, signal.SIGUSR2)):
            signal.signal(each, self._handler(index))
        self.pipes = [os.pipe(), os.pipe()]
        listener = socket.create_server(("127.0.0.1", 0))
        self.sockets = []
        for _ in range(2):
            near = socket.create_connection(listener.getsockname())
            far, _ = listener.accept()
            near.settimeout(20)
            far.settimeout(20)
            self.sockets.append((near, far))
        listener.close()
        self.folder = os.path.join(PARAMS["workspace"], "fuzz")
        os.makedirs(self.folder, exist_ok=True)
        os.makedirs("/tmp/fuzz", exist_ok=True)
        self.started = time.monotonic()

    def _handler(self, index):
        def handle(_signal, _frame):
            self.signals[index] += 1
        return handle

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        try:
            while self.count < len(self.steps) and not self.stopping.is_set():
                self.take(*self.steps[self.count])
                self.count += 1
                time.sleep(0.002)
        except BaseException as error:
            self.failure = f"step {self.count} {self.steps[self.count]}: {type(error).__name__}: {error}"
        self.ended.set()

    def folded(self, value):
        self.acc = fold(self.acc, value)

    def _fire(self):
        with self.fired_lock:
            self.fired += 1

    def _thread(self, c, go, said):
        said.append(threads_number(c))
        go.wait()

    def _answer(self, child):
        return int(child.stdout.readline())

    def take(self, code, a, b, c):
        if code == 0:
            block = bytearray(b * 4096)
            for i in range(b):
                block[i * 4096 : (i + 1) * 4096] = page_of(c + i)
            self.blocks[a] = block
        elif code == 1:
            self.blocks[a][b * 4096 : (b + 1) * 4096] = page_of(c)
        elif code == 2:
            del self.blocks[a]
        elif code == 3:
            path = f"{self.folder if b else '/tmp/fuzz'}/{a}"
            self.files[a] = [path, os.open(path, os.O_CREAT | os.O_TRUNC | os.O_RDWR, 0o644), 0]
        elif code == 4:
            _, fd, _ = self.files[a]
            data = run_of(c, b)
            if os.pwrite(fd, data, os.fstat(fd).st_size) != b:
                raise RuntimeError("a short write")
        elif code == 5:
            self.folded(digest_bytes(exactly(lambda n: os.read(self.files[a][1], n), b)))
        elif code == 6:
            os.lseek(self.files[a][1], b, os.SEEK_SET)
        elif code == 7:
            os.unlink(self.files[a][0])
        elif code == 8:
            if a < 2:
                os.write(self.pipes[a][1], run_of(c, b))
            else:
                self.sockets[a - 2][0].sendall(run_of(c, b))
        elif code == 9:
            self.folded(digest_bytes(self._pull(a, b)))
        elif code == 10:
            self.children[a] = [subprocess.Popen(["cat"], stdin=subprocess.PIPE, stdout=subprocess.PIPE), 0]
        elif code == 11:
            child = self.children[a]
            child[0].stdin.write(f"{c}\n".encode())
            child[0].stdin.flush()
            child[1] += 1
        elif code == 12:
            self.children[a][1] -= 1
            self.folded(self._answer(self.children[a][0]))
        elif code == 13:
            child, _ = self.children.pop(a)
            child.kill()
            if child.wait(20) != -9:
                raise RuntimeError(f"a killed child ended with {child.returncode}")
            child.stdin.close()
            child.stdout.close()
        elif code == 14:
            go, said = threading.Event(), []
            thread = threading.Thread(target=self._thread, args=(c, go, said), daemon=True)
            thread.start()
            self.threads[a] = (thread, go, said)
        elif code == 15:
            self.folded(self._join(self.threads.pop(a)))
        elif code == 16:
            timer = threading.Timer(b / 1000, self._fire)
            timer.daemon = True
            timer.start()
        elif code == 17:
            before = self.signals[a]
            signal.pthread_kill(threading.get_ident(), (signal.SIGUSR1, signal.SIGUSR2)[a])
            # Python runs a handler in the main thread, between two of its instructions: before the next, or they would be one.
            deadline = time.monotonic() + 20
            while self.signals[a] == before:
                if time.monotonic() > deadline:
                    raise RuntimeError("a signal's handler did not run")
                time.sleep(0.0005)
        elif code == 18:
            ask_r, ask_w = os.pipe()
            say_r, say_w = os.pipe()
            block = self.blocks[b]
            pid = os.fork()
            if pid == 0:
                try:
                    os.read(ask_r, 1)
                    os.write(say_w, f"{digest_block(block)}\n".encode())
                finally:
                    os._exit(0)
            os.close(ask_r)
            os.close(say_w)
            self.copies[a] = (pid, ask_w, say_r)
        elif code == 19:
            self.folded(self._copy(self.copies.pop(a)))
        else:
            raise RuntimeError(f"no step {code}")

    def _pull(self, queue, n):
        return exactly((lambda k: os.read(self.pipes[queue][0], k)) if queue < 2 else self.sockets[queue - 2][1].recv, n)

    def _join(self, held):
        thread, go, said = held
        go.set()
        thread.join(20)
        if thread.is_alive():
            raise RuntimeError("a thread did not end")
        return said[0]

    def _copy(self, held):
        pid, ask, say = held
        os.write(ask, b".")
        said = int(os.read(say, 64))
        if os.waitpid(pid, 0) != (pid, 0):
            raise RuntimeError("a copy did not end well")
        os.close(ask)
        os.close(say)
        return said

    def status(self):
        return {"marker": self.marker, "count": self.count, "steps": len(self.steps), "failure": self.failure, "ended": self.ended.is_set(), "running_ms": (time.monotonic() - self.started) * 1000}

    def stop(self, held):
        # `held`: the bytes each queue should hold, by the model, for a queue is read to its end only by knowing it.
        said = {}
        try:
            for id, block in self.blocks.items():
                said[f"block {id}"] = str(digest_block(block))
            for id, (path, fd, _) in self.files.items():
                size = os.fstat(fd).st_size
                at = os.lseek(fd, 0, os.SEEK_CUR)
                said[f"file {id}"] = str(digest_bytes(os.pread(fd, size, 0)))
                said[f"file {id} rest"] = str(digest_bytes(os.pread(fd, size, at)))
                said[f"file {id} named"] = str(int(os.path.exists(path)))
            for queue, n in enumerate(held):
                if n:
                    said[f"queue {queue}"] = str(digest_bytes(self._pull(queue, n)))
            for id, (child, waiting) in self.children.items():
                child.stdin.close()
                h = START
                for line in child.stdout.read().split():
                    h = fold(h, int(line))
                said[f"child {id}"] = str(h)
                child.wait(20)
            for id, thread in self.threads.items():
                said[f"thread {id}"] = str(self._join(thread))
            for id, copy in self.copies.items():
                said[f"copy {id}"] = str(self._copy(copy))
            time.sleep(1.8)
            said["acc"] = str(self.acc)
            said["timers"] = str(self.fired)
            said["signals"] = f"{self.signals[0]} {self.signals[1]}"
        except BaseException as error:
            return {"count": self.count, "failure": f"reading back: {type(error).__name__}: {error}", "said": said}
        return {"count": self.count, "failure": self.failure, "said": said}

    def halt(self):
        self.stopping.set()
        return {"ended": self.ended.wait(60), "count": self.count, "failure": self.failure}


bench = Bench()
bench.start()
print("BENCH:" + json.dumps(bench.status()))
