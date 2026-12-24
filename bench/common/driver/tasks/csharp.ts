/** The C# tasks: queries over records, objects that hold each other, and a pipeline of asynchronous stages. */
import type { Task } from "./task.ts";

const COMMON = `using System.Threading; using System.Threading.Channels; using System.Diagnostics; using System.Collections.Concurrent;
static class T {
  public static volatile bool On; public static double Gap; public static long Ticks; public static long Work; public static long From; public static double Steady; public static Stopwatch At = Stopwatch.StartNew();
  public const string Marker = "@MARKER@";
  public static long Rss() => long.Parse(File.ReadLines("/proc/self/status").First(l => l.StartsWith("VmRSS:")).Split(new[] { ' ', '\\t' }, StringSplitOptions.RemoveEmptyEntries)[1]) * 1024;
  public static ulong Mix(ulong x) { unchecked { x ^= x >> 30; x *= 0xbf58476d1ce4e5b9UL; x ^= x >> 27; x *= 0x94d049bb133111ebUL; return x ^ (x >> 31); } }
  static string B(bool? v) => v is null ? "null" : v.Value ? "true" : "false";
  public static void Start() { var t = new Thread(() => { var w = Stopwatch.StartNew(); double last = 0; bool was = false; for (;;) { Thread.Sleep(1); double now = w.Elapsed.TotalMilliseconds; bool on = On; if (on && was) { if (now - last > Gap) Gap = now - last; Ticks++; } was = on; last = now; } }); t.IsBackground = true; t.Start(); }
  public static void Installed() => Console.WriteLine($"BENCH:{{\\"marker\\":\\"{Marker}\\",\\"pids\\":[{Environment.ProcessId}],\\"rss_bytes\\":{Rss()}}}");
  public static void Baseline(bool works) { if (works) { var from = Interlocked.Read(ref Work); var w = Stopwatch.StartNew(); Thread.Sleep(5000); Steady = (Interlocked.Read(ref Work) - from) / w.Elapsed.TotalSeconds; } Console.WriteLine($"BENCH:{{\\"baseline_rate\\":{Steady:F3},\\"rss_bytes\\":{Rss()}}}"); }
  public static void Mark() { Gap = 0; Ticks = 0; From = Interlocked.Read(ref Work); At = Stopwatch.StartNew(); On = true; Console.WriteLine("BENCH:{\\"marked\\":true}"); }
  public static void Gaps() { On = false; var s = At.Elapsed.TotalSeconds; var r = (Interlocked.Read(ref Work) - From) / s; Console.WriteLine($"BENCH:{{\\"max_gap_ms\\":{Gap:F3},\\"ticks\\":{Ticks},\\"window_ms\\":{s * 1e3:F3},\\"rate\\":{(Steady > 0 ? r.ToString("F3") : "null")},\\"slowdown\\":{(Steady > 0 ? (r / Steady).ToString("F6") : "null")}}}"); }
  public static void First(bool right) => Console.WriteLine($"BENCH:{{\\"marker\\":\\"{Marker}\\",\\"right\\":{B(right)}}}");
  public static void Verified(bool? memory, bool? running, string why) => Console.WriteLine($"BENCH:{{\\"marker\\":\\"{Marker}\\",\\"memory\\":{B(memory)},\\"children\\":null,\\"file\\":null,\\"socket\\":null,\\"running\\":{B(running)},\\"rss_bytes\\":{Rss()},\\"failures\\":[{(why == "" ? "" : "\\"" + why + "\\"")}]}}");
}`;
const csharp = (define: readonly string[], first: string, verify: string, works: boolean): Task => ({
  runtime: "dotnet-script",
  define: [COMMON, ...define, "T.Start(); T.Installed();"],
  calls: { baseline: `T.Baseline(${works});`, mark: "T.Mark();", gaps: "T.Gaps();", first, verify },
});

export const CSHARP_TASKS: Readonly<Record<string, Task>> = {
  // About `size` MB of records, queried as lists are.
  "csharp-queries": csharp(
    [
      `public record Sale(int Id, string Region, string Product, int Units, decimal Price, DateTime At);
var regions = new[] { "north", "south", "east", "west", "centre" };
var sales = Enumerable.Range(0, @SIZE@ * 1_000_000 / 170).Select(i => { var r = T.Mix((ulong)i + 1); return new Sale(i, regions[r % 5], "item-" + (r >> 8) % 400, (int)((r >> 20) % 60) + 1, (decimal)((r >> 32) % 10000) / 100m, new DateTime(2026, 1, 1).AddSeconds((r >> 12) % 30_000_000)); }).ToList();
var byRegion = sales.GroupBy(s => s.Region).ToDictionary(g => g.Key, g => g.Sum(s => s.Units * s.Price));
long Whole() { unchecked { long h = 17; foreach (var s in sales) h = h * 31 + s.Id + s.Region[0] * 7 + s.Product.Length * 13 + s.Product[^1] + s.Units + (long)(s.Price * 100) + s.At.Ticks; return h; } }
var whole = Whole();`,
    ],
    `T.First(sales.Skip(1000).Take(5).Sum(s => s.Units) > 0 && byRegion.OrderByDescending(p => p.Value).First().Value > 0);`,
    `{ var same = Whole() == whole && sales.GroupBy(s => s.Region).All(g => byRegion[g.Key] == g.Sum(s => s.Units * s.Price)); T.Verified(same, null, same ? "" : "the records are not as made"); }`,
    false,
  ),
  // About `size` MiB of objects: a tree by key, whose nodes hold their parents, names and lists.
  "csharp-objects": csharp(
    [
      `public sealed class Node { public ulong Key; public Node Parent, Left, Right; public string Name; public List<int> Seen; }
Node root = null; long nodes = 0;
void Add(ulong key) { var n = new Node { Key = key, Name = "node " + key, Seen = new List<int> { (int)(key % 1000), 2, 3 } }; if (root == null) { root = n; nodes++; return; } var at = root; for (;;) { if (key == at.Key) return; if (key < at.Key) { if (at.Left == null) { at.Left = n; n.Parent = at; break; } at = at.Left; } else { if (at.Right == null) { at.Right = n; n.Parent = at; break; } at = at.Right; } } nodes++; }
for (ulong i = 0; i < (ulong)@SIZE@ * 1048576 / 230; i++) Add(T.Mix(i + 1));
long WholeTree() { unchecked { long h = 17, n = 0; var stack = new Stack<Node>(); stack.Push(root); while (stack.Count > 0) { var at = stack.Pop(); n++; h = h * 31 + (long)at.Key + at.Name.Length + at.Name[^1] + at.Seen[0] + at.Seen.Count; if (at.Seen[0] != (int)(at.Key % 1000)) return 0; if (at.Left != null) { if (at.Left.Parent != at || at.Left.Key >= at.Key) return 0; stack.Push(at.Left); } if (at.Right != null) { if (at.Right.Parent != at || at.Right.Key <= at.Key) return 0; stack.Push(at.Right); } } return n == nodes ? h : 0; } }
var tree = WholeTree();`,
    ],
    `{ var at = root; while (at.Left != null) at = at.Left; T.First(at.Name == "node " + at.Key); }`,
    `{ var same = tree != 0 && WholeTree() == tree; T.Verified(same, null, same ? "" : "the tree is not as made"); }`,
    false,
  ),
  // `size` producers on timers of their own, a stage that works on what they make, and one that adds it up, joined by bounded channels.
  "csharp-pipeline": csharp(
    [
      `var made = Channel.CreateBounded<(int From, long N)>(256); var worked = Channel.CreateBounded<(int From, long N, ulong Value)>(256);
var next = new long[@SIZE@]; var sums = new ulong[@SIZE@]; var counts = new long[@SIZE@]; long misplaced = 0; Exception ended = null;
async Task Guard(Func<Task> run) { try { await run(); } catch (Exception e) { ended = e; } }
for (var i = 0; i < @SIZE@; i++) { var me = i; _ = Task.Run(() => Guard(async () => { using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(50)); while (await timer.WaitForNextTickAsync()) await made.Writer.WriteAsync((me, next[me]++)); })); }
for (var i = 0; i < 4; i++) _ = Task.Run(() => Guard(async () => { await foreach (var (from, n) in made.Reader.ReadAllAsync()) await worked.Writer.WriteAsync((from, n, T.Mix((ulong)(from * 1000003L + n)))); }));
_ = Task.Run(() => Guard(async () => { await foreach (var (from, n, value) in worked.Reader.ReadAllAsync()) { if (value != T.Mix((ulong)(from * 1000003L + n))) misplaced++; lock (sums) { unchecked { sums[from] += (ulong)n + 1; } counts[from]++; } Interlocked.Increment(ref T.Work); } }));
Thread.Sleep(500);`,
    ],
    `{ var from = Interlocked.Read(ref T.Work); T.First(SpinWait.SpinUntil(() => Interlocked.Read(ref T.Work) > from, 20000)); }`,
    `{ long[] was; lock (sums) was = counts.ToArray(); long still = 1; for (var tries = 0; tries < 30 && still > 0; tries++) { Thread.Sleep(2000); still = 0; lock (sums) for (var i = 0; i < @SIZE@; i++) if (counts[i] == was[i]) still++; } var kept = false; for (var tries = 0; tries < 400 && !kept; tries++) { lock (sums) { long under = 0; for (var i = 0; i < @SIZE@; i++) under += next[i] - counts[i]; kept = under >= 0 && under <= @SIZE@ + 600; } if (!kept) Thread.Sleep(5); } var why = ended != null ? "a stage ended: " + ended.GetType().Name : misplaced > 0 ? misplaced + " values are not their numbers'" : !kept ? "messages were lost" : still > 0 ? still + " producers make no more" : ""; T.Verified(ended == null && misplaced == 0 && kept, still == 0, why); }`,
    true,
  ),
};
