// Fills bayma's cache as the image is built: a first session of each runtime compiles what
// every session of it needs, Go's standard library for plugins and the crates of Rust's
// support among it, tens of seconds of a processor's time that each new sandbox would
// otherwise spend again. Runs the bayma it is given (its command, as arguments) over stdio,
// a cell in each runtime, twice in Go and Rust, whose second cell compiles the least a cell
// takes, and fails where any fails, so an image whose cache is not whole is never made.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";

/** The packages of Go's standard library cells import most, compiled as a cell's plugin imports them. */
const GO_PACKAGES = [
  "bufio", "bytes", "cmp", "context", "crypto/hmac", "crypto/md5", "crypto/rand", "crypto/sha1", "crypto/sha256", "embed", "encoding/base64", "encoding/binary",
  "encoding/csv", "encoding/hex", "encoding/json", "encoding/xml", "errors", "flag", "fmt", "go/ast", "go/parser", "go/token", "html/template", "io", "io/fs",
  "iter", "log", "log/slog", "maps", "math", "math/big", "math/bits", "math/rand", "math/rand/v2", "net", "net/http", "net/http/httptest", "net/url", "os",
  "os/exec", "os/signal", "path", "path/filepath", "reflect", "regexp", "runtime", "runtime/debug", "slices", "sort", "strconv", "strings", "sync",
  "sync/atomic", "syscall", "testing", "text/tabwriter", "text/template", "time", "unicode", "unicode/utf8", "unsafe",
];

const CELLS = {
  bun: ["1 + 1"],
  python: ["1 + 1"],
  "dotnet-script": ["1 + 1"],
  c: ['#include <stdio.h>\nprintf("%d\\n", 2);'],
  cpp: ["#include <iostream>\nstd::cout << 2 << std::endl;"],
  lean: ["#eval 1 + 1"],
  rust: ['println!("{}", 1 + 1);', "let warmed: i32 = 2; println!(\"{}\", warmed);"],
  go: [`import (\n${GO_PACKAGES.map((name) => `  _ "${name}"`).join("\n")}\n)`, 'import "fmt"\nfmt.Println(1 + 1)'],
};

const [runtimes, command, ...args] = process.argv.slice(2);
const server = spawn(command, args, { stdio: ["pipe", "pipe", "inherit"] });
server.on("exit", (code, signal) => {
  if (pending.size > 0) fail(`bayma ended (${signal ?? code})`);
});
const pending = new Map();
createInterface({ input: server.stdout }).on("line", (line) => {
  const message = JSON.parse(line);
  const settle = pending.get(message.id);
  if (settle === undefined || message.method !== undefined) return;
  pending.delete(message.id);
  settle(message);
});

const fail = (reason) => {
  console.error(`bayma's cache was not filled: ${reason}`);
  server.kill();
  process.exit(1);
};
let asked = 0;
const ask = async (method, params) => {
  const id = ++asked;
  const answered = new Promise((resolve) => pending.set(id, resolve));
  server.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", id, method, params })}\n`);
  const { error, result } = await answered;
  if (error !== undefined) fail(`${method}: ${error.message}`);
  return result;
};
/** What the tool `name` answered, structured. */
const call = async (name, input) => {
  const result = await ask("tools/call", { name, arguments: input });
  if (result.isError) fail(`${name}: ${JSON.stringify(result.content)}`);
  return result.structuredContent;
};

await ask("initialize", { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "warm", version: "1" } });
server.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" })}\n`);
for (const runtime of runtimes.split(" ")) {
  const cells = CELLS[runtime];
  if (cells === undefined) fail(`no runtime is named ${runtime}`);
  const { session: { session_id } } = await call("session.create", { runtime, title: "warm", cwd: process.cwd(), role: "controller" });
  for (const code of cells) {
    const began = Date.now();
    let ran = await call("exec", { session_id, code, yield_time_ms: 300_000 });
    while (!ran.done) ran = await call("wait", { session_id, exec_id: ran.exec_id, from_seq: ran.next_seq, yield_time_ms: 300_000 });
    if (ran.status !== "ok") fail(`a ${runtime} cell ended ${ran.status}: ${ran.error_text || ran.stderr_text}`);
    console.log(`${runtime}: a cell in ${Date.now() - began} ms`);
  }
  await call("session.close", { session_id });
}
server.stdin.end();
server.kill();
