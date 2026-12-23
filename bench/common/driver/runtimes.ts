/**
 * What of an interpreter's live state survives a restore, in each of bayma's runtimes: a session per
 * runtime beside the fixture "runtimes"'s own, each given the kinds of state a program holds, and read
 * after the restore. Each check prints a line "kind=true" or "kind=false" per kind; a kind the runtime
 * cannot hold between two execs is not printed.
 *
 * - variable: a value a statement left;
 * - closure: a function defined earlier, and the state it changed since;
 * - heap: 1 MiB written before;
 * - file: an open file's read position;
 * - background: a thread, task or timer that goes on counting;
 * - child: a child process that answers over its pipes;
 * - loopback: a TCP connection within the sandbox that carries bytes both ways.
 */
export interface Runtime {
  readonly runtime: string;
  readonly define: readonly string[];
  readonly check: string;
}

export const KINDS = ["variable", "closure", "heap", "file", "background", "child", "loopback"] as const;

/** C, and C++ as the C it also is. */
const C_DEFINE = [
  `#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>`,
  "int k_marker = 41;",
  "int k_n = 0;",
  "int k_bump(void) { return ++k_n; }",
  "k_bump(); k_bump();",
  "unsigned char *k_heap;",
  "k_heap = (unsigned char *)malloc(1 << 20);",
  "for (int i = 0; i < (1 << 20); i++) k_heap[i] = (unsigned char)(i * 31);",
  "int k_file;",
  'void k_open(void) { char four[4]; k_file = open("FILE", O_RDWR | O_CREAT | O_TRUNC, 0644); if (write(k_file, "0123456789", 10) != 10 || lseek(k_file, 0, SEEK_SET) != 0 || read(k_file, four, 4) != 4) abort(); }',
  "k_open();",
  "volatile long k_ticks = 0;",
  "void *k_tick(void *arg) { (void)arg; for (;;) { k_ticks = k_ticks + 1; usleep(50000); } return 0; }",
  "pthread_t k_thread;",
  "pthread_create(&k_thread, 0, k_tick, 0);",
  "int k_in[2]; int k_out[2];",
  "pipe(k_in); pipe(k_out);",
  'void k_spawn(void) { signal(SIGPIPE, SIG_IGN); if (fork() == 0) { dup2(k_in[0], 0); dup2(k_out[1], 1); close(k_in[1]); close(k_out[0]); execlp("cat", "cat", (char *)0); _exit(1); } close(k_in[0]); close(k_out[1]); }',
  "k_spawn();",
  "int k_client = -1; int k_server = -1;",
  `void k_connect(void) { int l = socket(AF_INET, SOCK_STREAM, 0); struct sockaddr_in a; memset(&a, 0, sizeof a); a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_LOOPBACK); socklen_t n = sizeof a; bind(l, (struct sockaddr *)&a, sizeof a); listen(l, 1); getsockname(l, (struct sockaddr *)&a, &n); k_client = socket(AF_INET, SOCK_STREAM, 0); connect(k_client, (struct sockaddr *)&a, sizeof a); k_server = accept(l, 0, 0); struct timeval t = {3, 0}; setsockopt(k_client, SOL_SOCKET, SO_RCVTIMEO, &t, sizeof t); setsockopt(k_server, SOL_SOCKET, SO_RCVTIMEO, &t, sizeof t); }`,
  "k_connect();",
  'const char *k_said(int ok) { return ok ? "true" : "false"; }',
  `void k_check(void) {
  int heap = 1; for (int i = 0; i < (1 << 20); i++) if (k_heap[i] != (unsigned char)(i * 31)) heap = 0;
  char four[5] = {0}; int file = read(k_file, four, 4) == 4 && strcmp(four, "4567") == 0;
  long before = k_ticks; usleep(500000); int background = k_ticks > before;
  char buf[4] = {0}; int child = write(k_in[1], "hey", 3) == 3 && read(k_out[0], buf, 3) == 3 && strcmp(buf, "hey") == 0;
  char x[4] = {0}, y[4] = {0};
  int loop = send(k_client, "abc", 3, MSG_NOSIGNAL) == 3 && recv(k_server, x, 3, 0) == 3 && send(k_server, x, 3, MSG_NOSIGNAL) == 3 && recv(k_client, y, 3, 0) == 3 && strcmp(y, "abc") == 0;
  printf("variable=%s\\nclosure=%s\\nheap=%s\\nfile=%s\\nbackground=%s\\nchild=%s\\nloopback=%s\\n", k_said(k_marker == 41), k_said(k_bump() == 3), k_said(heap), k_said(file), k_said(background), k_said(child), k_said(loop));
  fflush(stdout);
}`,
];

export const RUNTIMES: readonly Runtime[] = [
  {
    runtime: "bun",
    define: [
      `const k_fs = await import("node:fs"), k_net = await import("node:net"), k_cp = await import("node:child_process");
const k_marker = 41;
let k_n = 0;
const k_bump = () => ++k_n;
k_bump(); k_bump();
const k_heap = Uint8Array.from({ length: 1 << 20 }, (_, i) => (i * 31) & 255);
k_fs.writeFileSync("FILE", "0123456789");
const k_file = k_fs.openSync("FILE", "r");
k_fs.readSync(k_file, Buffer.alloc(4), 0, 4, null);
let k_ticks = 0;
const k_timer = setInterval(() => { k_ticks++; }, 50);
const k_child = k_cp.spawn("cat", { stdio: ["pipe", "pipe", "ignore"] });
const k_server = k_net.createServer((s) => { s.on("error", () => {}); s.pipe(s); });
await new Promise((r) => k_server.listen(0, "127.0.0.1", r));
const k_client = k_net.connect(k_server.address().port, "127.0.0.1");
await new Promise((r) => k_client.once("connect", r));
k_client.on("error", () => {});
void 0;`,
    ],
    check: `await (async () => {
  const answers = (write, stream) => new Promise((resolve) => { const t = setTimeout(() => resolve(false), 3000); stream.once("data", (d) => { clearTimeout(t); resolve(String(d) === "hey"); }); try { write.write("hey"); } catch { resolve(false); } });
  const four = Buffer.alloc(4); k_fs.readSync(k_file, four, 0, 4, null);
  const before = k_ticks; await new Promise((r) => setTimeout(r, 500));
  console.log("variable=" + (k_marker === 41)); console.log("closure=" + (k_bump() === 3)); console.log("heap=" + k_heap.every((v, i) => v === ((i * 31) & 255)));
  console.log("file=" + (String(four) === "4567")); console.log("background=" + (k_ticks > before));
  console.log("child=" + (await answers(k_child.stdin, k_child.stdout))); console.log("loopback=" + (await answers(k_client, k_client)));
})();`,
  },
  {
    runtime: "python",
    define: [
      `import socket as k_socket, subprocess as k_subprocess, threading as k_threading, time as k_time
k_marker = 41
def k_counter():
    n = 0
    def bump():
        nonlocal n
        n += 1
        return n
    return bump
k_bump = k_counter(); k_bump(); k_bump()
k_heap = bytearray((i * 31) & 255 for i in range(1 << 20))
open("FILE", "w").write("0123456789")
k_file = open("FILE", "rb", buffering=0); k_file.read(4)
k_ticks = 0
def k_tick():
    global k_ticks
    while True:
        k_ticks += 1
        k_time.sleep(0.05)
k_threading.Thread(target=k_tick, daemon=True).start()
k_child = k_subprocess.Popen(["cat"], stdin=k_subprocess.PIPE, stdout=k_subprocess.PIPE, bufsize=0)
k_listener = k_socket.create_server(("127.0.0.1", 0))
k_client = k_socket.create_connection(k_listener.getsockname(), timeout=3)
k_server, _ = k_listener.accept(); k_server.settimeout(3)`,
    ],
    check: `def k_says(kind, test):
    try: ok = bool(test())
    except Exception: ok = False
    print(kind + "=" + str(ok).lower())
def k_loop():
    k_client.sendall(b"abc"); k_server.sendall(k_server.recv(3)); return k_client.recv(3) == b"abc"
def k_goes():
    before = k_ticks; k_time.sleep(0.5); return k_ticks > before
def k_cat():
    k_child.stdin.write(b"hey"); return k_child.stdout.read(3) == b"hey"
k_says("variable", lambda: k_marker == 41); k_says("closure", lambda: k_bump() == 3)
k_says("heap", lambda: all(v == (i * 31) & 255 for i, v in enumerate(k_heap)))
k_says("file", lambda: k_file.read(4) == b"4567"); k_says("background", k_goes); k_says("child", k_cat); k_says("loopback", k_loop)`,
  },
  {
    runtime: "dotnet-script",
    define: [
      `using System.Net; using System.Net.Sockets; using System.Diagnostics; using System.Threading;
var k_marker = 41;
var k_n = 0;
Func<int> k_bump = () => ++k_n;
k_bump(); k_bump();
var k_heap = new byte[1 << 20];
for (var i = 0; i < k_heap.Length; i++) k_heap[i] = (byte)(i * 31);
File.WriteAllText("FILE", "0123456789");
var k_file = new FileStream("FILE", FileMode.Open, FileAccess.Read, FileShare.ReadWrite, 0);
k_file.ReadExactly(new byte[4], 0, 4);
long k_ticks = 0;
var k_timer = new Timer(_ => Interlocked.Increment(ref k_ticks), null, 0, 50);
var k_child = Process.Start(new ProcessStartInfo("cat") { RedirectStandardInput = true, RedirectStandardOutput = true });
var k_listener = new TcpListener(IPAddress.Loopback, 0); k_listener.Start();
var k_client = new TcpClient("127.0.0.1", ((IPEndPoint)k_listener.LocalEndpoint).Port);
var k_server = k_listener.AcceptTcpClient();
k_client.ReceiveTimeout = 3000; k_server.ReceiveTimeout = 3000;`,
    ],
    check: `void k_says(string kind, Func<bool> test) { bool ok; try { ok = test(); } catch { ok = false; } Console.WriteLine(kind + "=" + (ok ? "true" : "false")); }
k_says("variable", () => k_marker == 41); k_says("closure", () => k_bump() == 3);
k_says("heap", () => k_heap.Select((v, i) => v == (byte)(i * 31)).All(x => x));
k_says("file", () => { var b = new byte[4]; k_file.ReadExactly(b, 0, 4); return System.Text.Encoding.ASCII.GetString(b) == "4567"; });
k_says("background", () => { var before = Interlocked.Read(ref k_ticks); Thread.Sleep(500); return Interlocked.Read(ref k_ticks) > before; });
k_says("child", () => { k_child.StandardInput.WriteLine("hey"); k_child.StandardInput.Flush(); return k_child.StandardOutput.ReadLine() == "hey"; });
k_says("loopback", () => { var b = new byte[3]; k_client.GetStream().Write(new byte[] { 1, 2, 3 }, 0, 3); k_server.GetStream().ReadExactly(b, 0, 3); k_server.GetStream().Write(b, 0, 3); var c = new byte[3]; k_client.GetStream().ReadExactly(c, 0, 3); return c[2] == 3; });`,
  },
  {
    runtime: "rust",
    define: [
      "use std::io::{Read, Write}; use std::sync::{Arc, atomic::{AtomicU64, Ordering}};",
      "let k_marker: i32 = 41;",
      "fn k_counter() -> Box<dyn FnMut() -> i32 + Send> { let mut n = 0; Box::new(move || { n += 1; n }) }",
      "let mut k_bump: Box<dyn FnMut() -> i32 + Send> = k_counter(); k_bump(); k_bump();",
      "let k_heap: Vec<u8> = (0..1usize << 20).map(|i| (i * 31) as u8).collect();",
      'std::fs::write("FILE", "0123456789").unwrap(); let mut k_file: std::fs::File = std::fs::File::open("FILE").unwrap(); k_file.read_exact(&mut [0u8; 4]).unwrap();',
      "let k_ticks: Arc<AtomicU64> = Arc::new(AtomicU64::new(0)); { let t = k_ticks.clone(); std::thread::spawn(move || loop { t.fetch_add(1, Ordering::SeqCst); std::thread::sleep(std::time::Duration::from_millis(50)); }); }",
      'let mut k_child: std::process::Child = std::process::Command::new("cat").stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn().unwrap();',
      `let k_listener: std::net::TcpListener = std::net::TcpListener::bind("127.0.0.1:0").unwrap(); let mut k_client: std::net::TcpStream = std::net::TcpStream::connect(k_listener.local_addr().unwrap()).unwrap(); let mut k_server: std::net::TcpStream = k_listener.accept().unwrap().0; k_client.set_read_timeout(Some(std::time::Duration::from_secs(3))).unwrap(); k_server.set_read_timeout(Some(std::time::Duration::from_secs(3))).unwrap();`,
    ],
    check: `{
  let heap = k_heap.iter().enumerate().all(|(i, v)| *v == (i * 31) as u8);
  let mut four = [0u8; 4]; let file = k_file.read_exact(&mut four).is_ok() && &four == b"4567";
  let before = k_ticks.load(Ordering::SeqCst); std::thread::sleep(std::time::Duration::from_millis(500)); let background = k_ticks.load(Ordering::SeqCst) > before;
  let mut said = [0u8; 3]; let child = k_child.stdin.as_mut().unwrap().write_all(b"hey").is_ok() && k_child.stdout.as_mut().unwrap().read_exact(&mut said).is_ok() && &said == b"hey";
  let (mut x, mut y) = ([0u8; 3], [0u8; 3]); let loopback = k_client.write_all(b"abc").is_ok() && k_server.read_exact(&mut x).is_ok() && k_server.write_all(&x).is_ok() && k_client.read_exact(&mut y).is_ok() && &y == b"abc";
  println!("variable={}\nclosure={}\nheap={}\nfile={}\nbackground={}\nchild={}\nloopback={}", k_marker == 41, k_bump() == 3, heap, file, background, child, loopback);
}`,
  },
  { runtime: "c", define: C_DEFINE, check: "k_check();" },
  { runtime: "cpp", define: C_DEFINE, check: "k_check();" },
  {
    // A Lean session holds its environment, definitions and proofs, between execs, and nothing that runs.
    runtime: "lean",
    define: ["def k_marker := 41", "def k_bump (n : Nat) : Nat := n + 1\ntheorem k_bumped : k_bump 2 = 3 := rfl"],
    check: `#eval IO.println s!"variable={k_marker == 41}"
example : k_bump 2 = 3 := k_bumped
#eval IO.println s!"closure={k_bump 2 == 3}"
#eval IO.println "checked"`,
  },
  {
    runtime: "go",
    define: [
      `import (
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"sync/atomic"
	"time"
)`,
      "var k_marker = 41",
      "func k_counter() func() int { n := 0; return func() int { n++; return n } }",
      "var k_bump = k_counter()",
      "k_bump(); k_bump()",
      "var k_heap = make([]byte, 1<<20)",
      "for i := range k_heap { k_heap[i] = byte(i * 31) }",
      'os.WriteFile("FILE", []byte("0123456789"), 0o644)',
      'var k_file, _ = os.Open("FILE")',
      "io.ReadFull(k_file, make([]byte, 4))",
      "var k_ticks atomic.Int64",
      "go func() { for { k_ticks.Add(1); time.Sleep(50 * time.Millisecond) } }()",
      'var k_child = exec.Command("cat")',
      "var k_stdin, _ = k_child.StdinPipe()",
      "var k_stdout, _ = k_child.StdoutPipe()",
      "k_child.Start()",
      // Plain TCP, where Go's own listeners are of MPTCP, which CRIU cannot dump and advises to turn off.
      "import \"context\"",
      "var k_plain net.ListenConfig",
      "k_plain.SetMultipathTCP(false)",
      'var k_listener, _ = k_plain.Listen(context.Background(), "tcp", "127.0.0.1:0")',
      'var k_client, _ = net.Dial("tcp", k_listener.Addr().String())',
      "var k_server, _ = k_listener.Accept()",
    ],
    check: `func() {
	heap := true
	for i, v := range k_heap { if v != byte(i*31) { heap = false } }
	four := make([]byte, 4); io.ReadFull(k_file, four)
	before := k_ticks.Load(); time.Sleep(500 * time.Millisecond); background := k_ticks.Load() > before
	k_stdin.Write([]byte("hey")); said := make([]byte, 3); io.ReadFull(k_stdout, said)
	limit := time.Now().Add(3 * time.Second); k_client.SetDeadline(limit); k_server.SetDeadline(limit)
	x, y := make([]byte, 3), make([]byte, 3); k_client.Write([]byte("abc")); io.ReadFull(k_server, x); k_server.Write(x); io.ReadFull(k_client, y)
	fmt.Printf("variable=%t\\nclosure=%t\\nheap=%t\\nfile=%t\\nbackground=%t\\nchild=%t\\nloopback=%t\\n", k_marker == 41, k_bump() == 3, heap, string(four) == "4567", background, string(said) == "hey", string(y) == "abc")
}()`,
  },
];

/** A runtime's code with its file named, in the session's own directory. */
export const codeOf = (code: string, runtime: string, workspace: string): string => code.replaceAll("FILE", `${workspace}/kinds-${runtime}`);

/** The kinds a check printed, by name. */
export function kindsOf(stdout: string): Record<string, boolean> {
  return Object.fromEntries([...stdout.matchAll(/^"?([a-z]+)=(true|false)"?$/gmu)].map(([, kind = "", said]) => [kind, said === "true"]));
}
