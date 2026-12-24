// The interpreter in C# of the random system programs (../fuzz.ts says what each step does), a cell between two "//---" lines.
using System.Diagnostics; using System.IO.Pipes; using System.Net; using System.Net.Sockets; using System.Runtime.InteropServices; using System.Threading;
static class Zed {
  sealed record ZThread(Thread Thread, ManualResetEventSlim Go, uint[] Said);
  [DllImport("libc", SetLastError = true)] static extern int kill(int pid, int signal);
  static readonly Dictionary<int, byte[]> Blocks = new(); static readonly Dictionary<int, FileStream> Files = new(); static readonly Dictionary<int, Process> Children = new(); static readonly Dictionary<int, ZThread> Threads = new(); static readonly List<System.Threading.Timer> Timers = new(); static readonly List<IDisposable> Kept = new();
  static readonly Stream[] Reads = new Stream[4], Writes = new Stream[4]; static long[][] Steps = []; static int count, fired; static int[] signals = new int[2]; static volatile bool stopping, ended; static uint acc = 2166136261; static string failure = "";
  const string Dir = "@WORKSPACE@/fuzz-csharp";
  static uint Fold(uint h, uint w) => unchecked((h ^ w) * 16777619u);
  static uint Word(uint tag, uint i) => unchecked(tag * 2654435761u + i * 40503u);
  static byte[] RunOf(uint tag, int n) { var b = new byte[n]; for (int i = 0; i < n; i++) b[i] = (byte)(Word(tag, (uint)i) >> 11); return b; }
  static uint Bytes(ReadOnlySpan<byte> b) { uint h = 2166136261; foreach (var c in b) h = Fold(h, c); return h; }
  static void Stamp(Span<byte> page, uint tag) { var w = MemoryMarshal.Cast<byte, uint>(page.Slice(0, 4096)); for (int i = 0; i < 1024; i++) w[i] = Word(tag, (uint)i); }
  static uint Digest(byte[] b) { uint h = 2166136261; for (int p = 0; p < b.Length; p += 4096) { uint d = 2166136261; foreach (var w in MemoryMarshal.Cast<byte, uint>(b.AsSpan(p, 4096))) d = Fold(d, w); h = Fold(h, d); } return h; }
  static byte[] Exactly(Stream s, int n) { var b = new byte[n]; s.ReadExactly(b); return b; }
  static uint Join(ZThread t) { t.Go.Set(); if (!t.Thread.Join(20000)) throw new Exception("a thread did not end"); return t.Said[0]; }
  static void Take(int code, int a, int b, uint c) {
    switch (code) {
      case 0: { var k = new byte[b * 4096]; for (int i = 0; i < b; i++) Stamp(k.AsSpan(i * 4096), unchecked(c + (uint)i)); Blocks[a] = k; break; }
      case 1: Stamp(Blocks[a].AsSpan(b * 4096), c); break;
      case 2: Blocks.Remove(a); break;
      case 3: Files[a] = new FileStream((b == 1 ? Dir : "/tmp/fuzz-csharp") + "/" + a, FileMode.Create, FileAccess.ReadWrite, FileShare.ReadWrite | FileShare.Delete, 0); break;
      case 4: RandomAccess.Write(Files[a].SafeFileHandle, RunOf(c, b), RandomAccess.GetLength(Files[a].SafeFileHandle)); break;
      case 5: acc = Fold(acc, Bytes(Exactly(Files[a], b))); break;
      case 6: Files[a].Seek(b, SeekOrigin.Begin); break;
      case 7: File.Delete(Files[a].Name); break;
      case 8: Writes[a].Write(RunOf(c, b)); Writes[a].Flush(); break;
      case 9: acc = Fold(acc, Bytes(Exactly(Reads[a], b))); break;
      case 10: Children[a] = Process.Start(new ProcessStartInfo("cat") { RedirectStandardInput = true, RedirectStandardOutput = true })!; break;
      case 11: Children[a].StandardInput.Write(c + "\n"); Children[a].StandardInput.Flush(); break;
      case 12: acc = Fold(acc, uint.Parse(Children[a].StandardOutput.ReadLine()!)); break;
      case 13: { var k = Children[a]; k.Kill(); if (!k.WaitForExit(20000) || k.ExitCode != 137) throw new Exception("a killed child ended with " + k.ExitCode); k.Dispose(); Children.Remove(a); break; }
      case 14: { var go = new ManualResetEventSlim(); var said = new uint[1]; var t = new Thread(() => { uint h = 2166136261; for (uint i = 0; i < 5000; i++) h = Fold(h, unchecked(c + i)); said[0] = h; go.Wait(); }) { IsBackground = true }; t.Start(); Threads[a] = new ZThread(t, go, said); break; }
      case 15: acc = Fold(acc, Join(Threads[a])); Threads.Remove(a); break;
      case 16: Timers.Add(new System.Threading.Timer(_ => Interlocked.Increment(ref fired), null, b, Timeout.Infinite)); break;
      case 17: { int before = Volatile.Read(ref signals[a]); if (kill(Environment.ProcessId, a == 1 ? 12 : 10) != 0) throw new Exception("kill failed"); for (int i = 0; Volatile.Read(ref signals[a]) == before; i++) { if (i > 20000) throw new Exception("a signal did not come"); Thread.Sleep(1); } break; }
      default: throw new Exception("no step " + code);
    }
  }
  public static void Go() {
    Directory.CreateDirectory(Dir); Directory.CreateDirectory("/tmp/fuzz-csharp");
    for (int i = 0; i < 2; i++) { int at = i; Kept.Add(PosixSignalRegistration.Create((PosixSignal)(i == 1 ? 12 : 10), context => { context.Cancel = true; Interlocked.Increment(ref signals[at]); })); var w = new AnonymousPipeServerStream(PipeDirection.Out); Writes[i] = w; Reads[i] = new AnonymousPipeClientStream(PipeDirection.In, w.ClientSafePipeHandle); }
    var l = new TcpListener(IPAddress.Loopback, 0); l.Start(); for (int i = 2; i < 4; i++) { var near = new TcpClient(); near.Connect((IPEndPoint)l.LocalEndpoint); var far = l.AcceptTcpClient(); Kept.Add(near); Kept.Add(far); Writes[i] = near.GetStream(); Reads[i] = far.GetStream(); } l.Stop();
    Steps = File.ReadAllLines("@WORKSPACE@/csharp.steps").Select(line => line.Split(' ').Select(long.Parse).ToArray()).ToArray();
    new Thread(() => { while (!File.Exists("@WORKSPACE@/go")) Thread.Sleep(1); try { while (count < Steps.Length && !stopping) { var s = Steps[count]; Take((int)s[0], (int)s[1], (int)s[2], (uint)s[3]); count++; Thread.Sleep(4); } } catch (Exception e) { failure = $"step {count}: {e.Message}".Replace("\"", "'").Replace("\n", " "); } ended = true; }) { IsBackground = true }.Start();
    Console.WriteLine($"BENCH:{{\"steps\":{Steps.Length}}}");
  }
  public static void Halt() { stopping = true; for (int i = 0; i < 60000 && !ended; i++) Thread.Sleep(1); Console.WriteLine($"BENCH:{{\"count\":{count},\"ended\":{(ended ? "true" : "false")},\"failure\":\"{failure}\"}}"); }
  public static void Stop(params int[] held) {
    var said = new Dictionary<string, object>();
    try {
      foreach (var (id, b) in Blocks) said[$"block {id}"] = Digest(b);
      foreach (var (id, f) in Files) { var all = new byte[RandomAccess.GetLength(f.SafeFileHandle)]; int got = 0; while (got < all.Length) { int n = RandomAccess.Read(f.SafeFileHandle, all.AsSpan(got), got); if (n == 0) throw new Exception("a file ended early"); got += n; } said[$"file {id}"] = Bytes(all); said[$"file {id} rest"] = Bytes(all.AsSpan((int)f.Position)); said[$"file {id} named"] = File.Exists(f.Name) ? 1 : 0; }
      for (int i = 0; i < 4; i++) if (held[i] > 0) said[$"queue {i}"] = Bytes(Exactly(Reads[i], held[i]));
      foreach (var (id, k) in Children) { k.StandardInput.Close(); uint h = 2166136261; string? line; while ((line = k.StandardOutput.ReadLine()) != null) h = Fold(h, uint.Parse(line)); k.WaitForExit(20000); said[$"child {id}"] = h; }
      foreach (var (id, t) in Threads) said[$"thread {id}"] = Join(t);
    } catch (Exception e) { if (failure == "") failure = $"reading back: {e.Message}".Replace("\"", "'").Replace("\n", " "); }
    Thread.Sleep(2000); said["acc"] = acc; said["timers"] = fired; said["signals"] = $"{signals[0]} {signals[1]}";
    Console.WriteLine("BENCH:{\"said\":{" + string.Join(",", said.Select(p => $"\"{p.Key}\":\"{p.Value}\"")) + "},\"failure\":\"" + failure + "\"}");
  }
}
//---
Zed.Go();
