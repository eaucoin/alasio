// The interpreter in JavaScript of the random system programs (../fuzz.ts says what each step does): a program of its
// own, as a Bun session runs nothing between its cells, which the session starts, and asks over its stdin and stdout.
import { closeSync, existsSync, fstatSync, mkdirSync, openSync, readFileSync, readSync, unlinkSync, writeSync } from "node:fs";
import { connect, createServer } from "node:net";
import { createInterface } from "node:readline";

const WORKSPACE = process.argv[2];
const START = 2166136261;
const fold = (h, w) => Math.imul(h ^ (w >>> 0), 16777619) >>> 0;
const word = (tag, i) => (Math.imul(tag >>> 0, 2654435761) + Math.imul(i, 40503)) >>> 0;
const runOf = (tag, n) => Uint8Array.from({ length: n }, (_, i) => (word(tag, i) >>> 11) & 255);
const bytes = (b) => { let h = START; for (const c of b) h = fold(h, c); return h; };
const digest = (b) => { let h = START; for (let p = 0; p < b.length; p += 1024) { let d = START; for (let i = p; i < p + 1024; i++) d = fold(d, b[i]); h = fold(h, d); } return h; };
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const within = (promise, what) => Promise.race([promise, sleep(20000).then(() => { throw new Error(what + " did not come"); })]);

/** What a stream gave and nobody took yet. */
class Inbox {
  constructor() { this.held = Buffer.alloc(0); this.ended = false; this.wake = () => {}; }
  put(chunk) { this.held = Buffer.concat([this.held, chunk]); this.wake(); }
  end() { this.ended = true; this.wake(); }
  async until(enough) { while (!enough() && !this.ended) await new Promise((resolve) => (this.wake = resolve)); }
  async exactly(n) { await within(this.until(() => this.held.length >= n), n + " bytes"); if (this.held.length < n) throw new Error("a stream ended early"); const got = this.held.subarray(0, n); this.held = this.held.subarray(n); return got; }
  async line() { await within(this.until(() => this.held.includes(10)), "a line"); const at = this.held.indexOf(10); const got = this.held.subarray(0, at).toString(); this.held = this.held.subarray(at + 1); return Number(got); }
}
const pump = async (stream, inbox) => { for await (const chunk of stream) inbox.put(Buffer.from(chunk)); inbox.end(); };

const blocks = new Map(), files = new Map(), children = new Map(), threads = new Map(), writes = [], reads = [];
let acc = START, count = 0, fired = 0, failure = "", stopping = false, ended = false;
const THREAD = URL.createObjectURL(new Blob(["self.onmessage = ({ data }) => { if (data === 'go') { postMessage(self.said); return; } let h = 2166136261; for (let i = 0; i < 5000; i++) h = Math.imul(h ^ ((data + i) >>> 0), 16777619) >>> 0; self.said = h; };"], { type: "application/javascript" }));
const joined = async (t) => { const said = new Promise((resolve, reject) => { t.onmessage = ({ data }) => resolve(data); t.onerror = (e) => reject(new Error("a worker: " + e.message)); }); t.postMessage("go"); const got = await within(said, "a worker's answer"); t.terminate(); return got; };

async function take([code, a, b, c]) {
  switch (code) {
    case 0: blocks.set(a, Uint32Array.from({ length: b * 1024 }, (_, i) => word(c + (i >>> 10), i & 1023))); break;
    case 1: for (let i = 0; i < 1024; i++) blocks.get(a)[b * 1024 + i] = word(c, i); break;
    case 2: blocks.delete(a); break;
    case 3: { const path = (b ? WORKSPACE + "/fuzz-bun/" : "/tmp/fuzz-bun/") + a; files.set(a, { path, fd: openSync(path, "w+"), at: 0 }); break; }
    case 4: { const { fd } = files.get(a); if (writeSync(fd, runOf(c, b), 0, b, fstatSync(fd).size) !== b) throw new Error("a short write"); break; }
    case 5: { const f = files.get(a); const got = Buffer.alloc(b); if (readSync(f.fd, got, 0, b, f.at) !== b) throw new Error("a short read"); f.at += b; acc = fold(acc, bytes(got)); break; }
    case 6: files.get(a).at = b; break;
    case 7: unlinkSync(files.get(a).path); break;
    case 8: writes[a - 2].write(runOf(c, b)); break;
    case 9: acc = fold(acc, bytes(await reads[a - 2].exactly(b))); break;
    case 10: { const child = Bun.spawn(["cat"], { stdin: "pipe", stdout: "pipe", stderr: "ignore" }); const inbox = new Inbox(); void pump(child.stdout, inbox); children.set(a, { child, inbox }); break; }
    case 11: { const { child } = children.get(a); child.stdin.write(c + "\n"); await child.stdin.flush(); break; }
    case 12: acc = fold(acc, await children.get(a).inbox.line()); break;
    case 13: { const { child } = children.get(a); child.kill(9); await within(child.exited, "a killed child's end"); if (child.signalCode !== "SIGKILL") throw new Error("a killed child ended with " + child.exitCode); children.delete(a); break; }
    case 14: { const t = new Worker(THREAD); t.postMessage(c); threads.set(a, t); break; }
    case 15: acc = fold(acc, await joined(threads.get(a))); threads.delete(a); break;
    case 16: setTimeout(() => { fired += 1; }, b); break;
    default: throw new Error("no step " + code);
  }
}

mkdirSync(WORKSPACE + "/fuzz-bun", { recursive: true });
mkdirSync("/tmp/fuzz-bun", { recursive: true });
const server = createServer();
await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
for (let i = 0; i < 2; i++) {
  const far = new Promise((resolve) => server.once("connection", resolve));
  const near = connect(server.address().port, "127.0.0.1");
  await new Promise((resolve) => near.once("connect", resolve));
  const inbox = new Inbox();
  (await far).on("data", (chunk) => inbox.put(chunk)).on("end", () => inbox.end());
  writes.push(near);
  reads.push(inbox);
}
const steps = readFileSync(WORKSPACE + "/bun.steps", "utf8").trim().split("\n").map((line) => line.split(" ").map(Number));
void (async () => {
  while (!existsSync(WORKSPACE + "/go")) await sleep(1);
  try {
    while (count < steps.length && !stopping) { await take(steps[count]); count += 1; await sleep(4); }
  } catch (error) { failure = "step " + count + ": " + error.message; }
  ended = true;
})();

const say = (what) => console.log(JSON.stringify(what));
say({ steps: steps.length });
for await (const line of createInterface({ input: process.stdin })) {
  const [ask, ...held] = line.split(" ");
  if (ask === "halt") {
    stopping = true;
    for (let i = 0; i < 60000 && !ended; i++) await sleep(1);
    say({ count, ended, failure });
    continue;
  }
  const said = {};
  try {
    for (const [id, b] of blocks) said["block " + id] = String(digest(b));
    for (const [id, f] of files) { const all = Buffer.alloc(fstatSync(f.fd).size); if (all.length > 0 && readSync(f.fd, all, 0, all.length, 0) !== all.length) throw new Error("a short read"); said["file " + id] = String(bytes(all)); said["file " + id + " rest"] = String(bytes(all.subarray(f.at))); said["file " + id + " named"] = existsSync(f.path) ? "1" : "0"; closeSync(f.fd); }
    for (const queue of [2, 3]) if (Number(held[queue]) > 0) said["queue " + queue] = String(bytes(await reads[queue - 2].exactly(Number(held[queue]))));
    for (const [id, { child, inbox }] of children) { child.stdin.end(); await within(child.exited, "a child's end"); await within(inbox.until(() => false), "a child's last words"); let h = START; for (const each of inbox.held.toString().split("\n").filter(Boolean)) h = fold(h, Number(each)); said["child " + id] = String(h); }
    for (const [id, t] of threads) said["thread " + id] = String(await joined(t));
  } catch (error) { failure ||= "reading back: " + error.message; }
  await sleep(2000);
  say({ said: { ...said, acc: String(acc), timers: String(fired) }, failure });
}
