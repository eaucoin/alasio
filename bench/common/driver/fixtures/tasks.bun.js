// The Bun tasks (sqlite-transaction, typescript-build, web-server), installed into a bayma Bun session by the driver's
// setup exec, which prepends `const PARAMS = {...};`. bayma runs a Bun session's main thread only
// while an exec runs, so what goes on in the background is a child process, as an agent starts a
// server or a compiler that watches; the ticker is a Worker.
const fs = require("node:fs");
const path = require("node:path");

if (globalThis.bench) throw new Error("this session holds a task already");

const { fixture, sizeMib: size, runId, workspace = "/workspace" } = PARAMS;
const marker = new Bun.CryptoHasher("sha256").update(`${runId}/${fixture}`).digest("hex");
const root = path.join(workspace, fixture);
fs.mkdirSync(root, { recursive: true });
const pause = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const shared = new Float64Array(new SharedArrayBuffer(16));
const flag = new Int32Array(new SharedArrayBuffer(8));
const ticker = new Worker(URL.createObjectURL(new Blob([`onmessage = ({ data: { shared, flag } }) => {
  for (;;) {
    Atomics.wait(flag, 0, 0);
    let last = performance.now();
    while (Atomics.load(flag, 0) === 1) {
      Atomics.wait(flag, 1, 0, 1);
      const now = performance.now();
      if (now - last > shared[0]) shared[0] = now - last;
      shared[1] += 1;
      last = now;
    }
  }
};`], { type: "text/javascript" })));
ticker.postMessage({ shared, flag });

const rssOf = (pid) => {
  try {
    return Number(/VmRSS:\s+(\d+)/u.exec(fs.readFileSync(`/proc/${pid}/status`, "utf8"))?.[1] ?? 0) * 1024;
  } catch {
    return 0;
  }
};

const failures = [];
const check = (what, ok) => {
  if (!ok) failures.push(what);
  return Boolean(ok);
};

/** A database file of `size` MiB, a transaction with 10,000 rows not committed, and a reader that began before it. */
async function sqliteTransaction() {
  const { Database } = require("bun:sqlite");
  const file = path.join(root, "ledger.db");
  const writer = new Database(file, { create: true });
  writer.exec("PRAGMA journal_mode = WAL");
  writer.exec("CREATE TABLE entries (id INTEGER PRIMARY KEY, account INTEGER, amount INTEGER, note TEXT)");
  const rows = Math.floor((size * 1048576) / 220);
  const insert = writer.prepare("INSERT INTO entries VALUES (?, ?, ?, ?)");
  writer.exec("BEGIN");
  let sum = 0;
  for (let i = 0; i < rows; i++) { const amount = ((i * 7919) % 1000) - 500; sum += amount; insert.run(i, i % 997, amount, String(i).padStart(190, "0")); }
  writer.exec("COMMIT");
  writer.exec("CREATE INDEX by_account ON entries (account)");
  const reader = new Database(file);
  reader.exec("BEGIN");
  const seen = reader.query("SELECT count(*) AS n FROM entries").get().n;
  writer.exec("BEGIN IMMEDIATE");
  for (let i = 0; i < 10_000; i++) insert.run(rows + i, 5000, 1, "not committed");
  return {
    pids: [process.pid],
    async first() {
      return { right: writer.query("SELECT count(*) AS n FROM entries WHERE account = 5000").get().n === 10_000 };
    },
    async verified() {
      // Whether another process is still kept out: a lock that did not come back with the session lets it write.
      const other = Bun.spawnSync([process.execPath, "-e", `const { Database } = require("bun:sqlite"); const db = new Database(${JSON.stringify(file)}); try { db.exec("BEGIN IMMEDIATE"); console.log("in"); } catch (error) { console.log(error.message); }`], { stdout: "pipe", stderr: "pipe" });
      const answer = other.stdout.toString().trim();
      const locked = check(`another process was let in while the transaction is open (${answer}${other.stderr.toString().slice(0, 200)})`, answer === "database is locked");
      const held = check("the reader sees another state than it began with", reader.query("SELECT count(*) AS n FROM entries").get().n === seen && seen === rows);
      writer.exec("COMMIT");
      reader.exec("COMMIT");
      const after = reader.query("SELECT count(*) AS n, sum(amount) AS sum FROM entries").get();
      const right = check(`after the commit ${after.n} rows sum to ${after.sum}`, after.n === rows + 10_000 && after.sum === sum + 10_000);
      const sound = check("the database is not sound", reader.query("PRAGMA integrity_check").get().integrity_check === "ok");
      return { file: locked && held && right && sound };
    },
  };
}

/** An HTTP server in a process of its own, and in another `size` WebSocket clients of it, each sending numbered messages for the server to number too. */
async function webServer() {
  fs.writeFileSync(path.join(root, "server.js"), `let requests = 0;
const sessions = new Map();
const server = Bun.serve({
  hostname: "127.0.0.1", port: 0,
  fetch(request, server) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") return server.upgrade(request, { data: { id: url.searchParams.get("id"), seen: 0 } }) ? undefined : new Response("no", { status: 400 });
    requests += 1;
    return Response.json({ requests, sessions: sessions.size, started });
  },
  websocket: {
    open(ws) { sessions.set(ws.data.id, ws); },
    message(ws, said) { ws.data.seen += 1; ws.send(said + ":" + ws.data.seen); },
    close(ws) { sessions.delete(ws.data.id); },
  },
});
const started = crypto.randomUUID();
console.log(server.port);
`);
  fs.writeFileSync(path.join(root, "clients.js"), `const [port, count] = process.argv.slice(2).map(Number);
const clients = [];
let wrong = 0, closed = 0, answered = 0;
for (let id = 0; id < count; id++) {
  const ws = new WebSocket("ws://127.0.0.1:" + port + "/ws?id=" + id);
  const client = { ws, sent: 0, got: 0 };
  ws.onmessage = ({ data }) => { client.got += 1; answered += 1; if (data !== client.got + ":" + client.got) wrong += 1; };
  ws.onclose = () => { closed += 1; };
  await new Promise((resolve, reject) => { ws.onopen = resolve; ws.onerror = reject; });
  clients.push(client);
}
// Each client says something ten times a second.
setInterval(() => { for (const client of clients) if (client.ws.readyState === 1) { client.sent += 1; client.ws.send(String(client.sent)); } }, 100);
process.stdin.on("data", () => console.log(JSON.stringify({ wrong, closed, answered, behind: Math.max(...clients.map((c) => c.sent - c.got)), open: clients.filter((c) => c.ws.readyState === 1).length })));
console.log("ready");
`);
  const start = (args) => Bun.spawn([process.execPath, ...args], { cwd: root, stdin: "pipe", stdout: "pipe", stderr: Bun.file(path.join(root, "stderr.log")) });
  const lines = (child) => {
    const reader = child.stdout.getReader();
    let kept = "";
    return async () => {
      while (!kept.includes("\n")) {
        const { value, done } = await reader.read();
        if (done) throw new Error(`a process ended: ${fs.readFileSync(path.join(root, "stderr.log"), "utf8").slice(-500)}`);
        kept += new TextDecoder().decode(value);
      }
      const at = kept.indexOf("\n");
      const line = kept.slice(0, at);
      kept = kept.slice(at + 1);
      return line;
    };
  };
  const server = start(["server.js"]);
  const port = Number(await lines(server)());
  const clients = start(["clients.js", String(port), String(size)]);
  const said = lines(clients);
  await said();
  const ask = async () => {
    clients.stdin.write("?\n");
    await clients.stdin.flush();
    return JSON.parse(await said());
  };
  const get = () => fetch(`http://127.0.0.1:${port}/`, { signal: AbortSignal.timeout(20_000) }).then((answer) => answer.json());
  const { started, requests } = await get();
  let asked = requests;
  return {
    pids: [process.pid, server.pid, clients.pid],
    async first() {
      const answer = await get();
      asked += 1;
      return { right: answer.started === started && answer.requests === asked };
    },
    async verified() {
      const before = await ask();
      let after = before;
      for (let tries = 0; tries < 40 && after.answered - before.answered < size * 5; tries++) {
        await pause(1500);
        after = await ask();
      }
      return {
        socket: after.closed === 0 && after.open === size ? "open" : "closed",
        memory: check(`${after.wrong} answers are not the ones to what was sent, the furthest behind by ${after.behind}`, after.wrong === 0 && after.behind <= 5),
        running: check(`the clients got ${after.answered - before.answered} answers in 60 s`, after.answered - before.answered >= size * 5),
        children: check("the server or the clients are gone", server.exitCode === null && clients.exitCode === null),
      };
    },
  };
}

/** A project of `size` modules, its packages installed, its compiler left watching it. */
async function typescriptBuild() {
  fs.mkdirSync(path.join(root, "src"), { recursive: true });
  fs.writeFileSync(path.join(root, "package.json"), JSON.stringify({ name: "project", private: true, type: "module", dependencies: { typescript: "7.1.2", zod: "4.3.6", hono: "4.11.4", "date-fns": "4.1.0", "lodash-es": "4.17.22", "@types/lodash-es": "4.17.12", "@types/node": "25.0.3" } }));
  fs.writeFileSync(path.join(root, "tsconfig.json"), JSON.stringify({ compilerOptions: { target: "es2023", module: "nodenext", strict: true, rootDir: "src", outDir: "out", incremental: true, declaration: true, skipLibCheck: false, types: ["node"] }, include: ["src"] }));
  for (let i = 0; i < size; i++) {
    const uses = [1, 2, 3].map((n) => i - n * n).filter((at) => at >= 0);
    fs.writeFileSync(path.join(root, "src", `module${i}.ts`), `import { z } from "zod";\nimport { sortBy } from "lodash-es";\n${uses.map((at) => `import { Model${at}, value${at} } from "./module${at}.js";`).join("\n")}\nexport const Model${i} = z.object({ id: z.number(), name: z.string(), tags: z.array(z.string())${uses.map((at) => `, m${at}: Model${at}.optional()`).join("")} });\nexport type Model${i} = z.infer<typeof Model${i}>;\nexport const value${i}: number = ${i}${uses.map((at) => ` + value${at} % 7`).join("")};\nexport const sorted${i} = (all: Model${i}[]) => sortBy(all, (each) => each.name);\n`);
  }
  const run = async (args) => {
    const child = Bun.spawn(args, { cwd: root, stdout: "pipe", stderr: "pipe" });
    const [out, err, code] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text(), child.exited]);
    return { out, err, code };
  };
  for (let tries = 1; ; tries++) {
    const installed = await run([process.execPath, "install", "--no-progress", "--backend=copyfile"]);
    if (installed.code === 0) break;
    if (tries === 3) throw new Error(`the packages were not installed: ${installed.err.slice(-1000)}`);
  }
  const log = path.join(root, "watch.log");
  const tsc = path.join(root, "node_modules", ".bin", "tsc");
  const watcher = Bun.spawn([tsc, "--watch", "--preserveWatchOutput"], { cwd: root, stdin: "ignore", stdout: Bun.file(log), stderr: Bun.file(log) });
  // What a changed file's times were seen to be while the compiler was waited for.
  const times = [];
  const target = path.join(root, "src", "module0.ts");
  const look = () => {
    const { mtimeNs, ctimeNs, size: bytes } = fs.statSync(target, { bigint: true });
    const seen = `${mtimeNs} ${ctimeNs} ${bytes}`;
    if (times.at(-1)?.seen !== seen) times.push({ at: Date.now(), seen });
  };
  const built = async (count, limit) => {
    const deadline = Date.now() + limit;
    for (;;) {
      look();
      const said = fs.readFileSync(log, "utf8");
      const ends = [...said.matchAll(/Found (\d+) errors?/gu)];
      if (ends.length >= count) return Number(ends.at(-1)[1]);
      if (watcher.exitCode !== null) throw new Error(`the compiler ended: ${said.slice(-1000)}`);
      if (Date.now() > deadline) return null;
      await pause(50);
    }
  };
  const errors = await built(1, 600_000);
  if (errors !== 0) throw new Error(`the first build ended with ${errors} errors: ${fs.readFileSync(log, "utf8").slice(-1000)}`);
  let builds = [...fs.readFileSync(log, "utf8").matchAll(/Found (\d+) errors?/gu)].length;
  // Every process under the compiler's: its launcher starts the compiler itself.
  const tree = () => {
    const parents = fs.readdirSync("/proc").filter((name) => /^\d+$/u.test(name)).flatMap((pid) => {
      try {
        return [[Number(pid), Number(fs.readFileSync(`/proc/${pid}/stat`, "utf8").split(") ").at(-1).split(" ")[1])]];
      } catch {
        return [];
      }
    });
    const found = [watcher.pid];
    for (let i = 0; i < found.length; i++) for (const [pid, parent] of parents) if (parent === found[i]) found.push(pid);
    return [process.pid, ...found];
  };
  const files = (folder) => fs.readdirSync(folder, { recursive: true }).length;
  const counted = files(root);
  return {
    pids: tree(),
    files: counted,
    async first() {
      return { right: fs.existsSync(path.join(root, "out", `module${size - 1}.js`)) };
    },
    async verified() {
      const kept = check(`the project has ${files(root)} files, not ${counted}`, files(root) === counted);
      // A file changed: the compiler that was watching notices, and says what is wrong; and again once it is put right.
      const before = fs.readFileSync(target, "utf8");
      fs.writeFileSync(target, before.replace("value0: number = 0", 'value0: number = "wrong"'));
      const wrong = await built(++builds, 60_000);
      fs.writeFileSync(target, before.replace("value0: number = 0", "value0: number = 4242"));
      const right = wrong === null ? null : await built(++builds, 60_000);
      const early = fs.readFileSync(log, "utf8").length;
      if (right !== 0) await pause(10_000);
      const told = `${JSON.stringify(times.slice(-8))}; it said later: ${fs.readFileSync(log, "utf8").slice(early)}; and in all: ${fs.readFileSync(log, "utf8").slice(-1200)}`;
      const out = fs.readFileSync(path.join(root, "out", "module0.js"), "utf8");
      return {
        file: kept,
        children: check("the compiler is gone", watcher.exitCode === null),
        running: check(`the watching compiler answered a change with ${wrong} errors and its repair with ${right}; the file's times: ${told}`, wrong === 1 && right === 0 && out.includes("4242")),
      };
    },
  };
}

const task = await { "sqlite-transaction": sqliteTransaction, "web-server": webServer, "typescript-build": typescriptBuild }[fixture]();
const rss = () => task.pids.reduce((sum, pid) => sum + rssOf(pid), 0);
let markedAt = 0;
globalThis.bench = {
  baseline: async () => ({ baseline_rate: null, rss_bytes: rss() }),
  mark: async () => {
    shared[0] = 0;
    shared[1] = 0;
    markedAt = performance.now();
    Atomics.store(flag, 0, 1);
    Atomics.notify(flag, 0);
    return { marked: true };
  },
  gaps: async () => {
    Atomics.store(flag, 0, 0);
    return { max_gap_ms: shared[0], ticks: shared[1], window_ms: performance.now() - markedAt, rate: null, slowdown: null };
  },
  first: async () => ({ marker, ...(await task.first()) }),
  verify: async () => {
    failures.length = 0;
    return { marker, memory: null, children: null, file: null, socket: null, running: null, ...(await task.verified()), failures: [...failures], rss_bytes: rss() };
  },
};
console.log("BENCH:" + JSON.stringify({ marker, pids: task.pids, files: task.files ?? null, rss_bytes: rss() }));
