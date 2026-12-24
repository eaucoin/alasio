/** The Go tasks: a log parsed and totalled, a cache under the garbage collector, and goroutines on timers. */
import type { Task } from "./task.ts";

const COMMON = [
  `import (
	"bufio"
	"fmt"
	"os"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)`,
  `var gOn atomic.Bool
var gGap, gTicks, gWork atomic.Int64
var gAt time.Time
var gFrom int64
var gSteady float64
var gUsed = []any{bufio.NewReader, debug.SetGCPercent, sort.Slice, strconv.Itoa, strings.Split, sync.OnceFunc}
func gRss() int64 { b, _ := os.ReadFile("/proc/self/status"); for _, l := range strings.Split(string(b), "\\n") { var k int64; if _, err := fmt.Sscanf(l, "VmRSS: %d", &k); err == nil { return k * 1024 } }; return 0 }
func gMix(x uint64) uint64 { x ^= x >> 30; x *= 0xbf58476d1ce4e5b9; x ^= x >> 27; x *= 0x94d049bb133111eb; return x ^ (x >> 31) }
func gTick() { last, was := time.Now(), false; for { time.Sleep(time.Millisecond); now, on := time.Now(), gOn.Load(); if on && was { if d := int64(now.Sub(last)); d > gGap.Load() { gGap.Store(d) }; gTicks.Add(1) }; last, was = now, on } }
func gBase(works bool) { if works { from, at := gWork.Load(), time.Now(); time.Sleep(5 * time.Second); gSteady = float64(gWork.Load()-from) / time.Since(at).Seconds() }; fmt.Printf("BENCH:{\\"baseline_rate\\":%f,\\"rss_bytes\\":%d}\\n", gSteady, gRss()) }
func gMark() { gGap.Store(0); gTicks.Store(0); gFrom = gWork.Load(); gAt = time.Now(); gOn.Store(true); fmt.Println("BENCH:{\\"marked\\":true}") }
func gGaps() { gOn.Store(false); w := time.Since(gAt).Seconds(); r := float64(gWork.Load()-gFrom) / w; slow := "null"; if gSteady > 0 { slow = strconv.FormatFloat(r/gSteady, 'f', 6, 64) }; fmt.Printf("BENCH:{\\"max_gap_ms\\":%f,\\"ticks\\":%d,\\"window_ms\\":%f,\\"rate\\":%f,\\"slowdown\\":%s}\\n", float64(gGap.Load())/1e6, gTicks.Load(), w*1e3, r, slow) }
func gFirst(right bool) { fmt.Printf("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"right\\":%t}\\n", right) }
func gVerified(memory bool, running string, why string) { if why != "" { why = "\\"" + why + "\\"" }; fmt.Printf("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"memory\\":%t,\\"children\\":null,\\"file\\":null,\\"socket\\":null,\\"running\\":%s,\\"rss_bytes\\":%d,\\"failures\\":[%s]}\\n", memory, running, gRss(), why) }
func gInstalled() { go gTick(); fmt.Printf("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"pids\\":[%d],\\"rss_bytes\\":%d}\\n", os.Getpid(), gRss()) }`,
];
const goTask = (define: string, start: string, works: boolean): Task => ({
  runtime: "go",
  define: [...COMMON, define, start, "gInstalled()"],
  calls: { baseline: `gBase(${works})`, mark: "gMark()", gaps: "gGaps()", first: "wFirst()", verify: "wVerify()" },
});

export const GO_TASKS: Readonly<Record<string, Task>> = {
  // A log of `size` MB in the workspace, each line parsed and kept, and its totals.
  "go-logs": goTask(
    `type entry struct { at int64; status int; took int64; host, path string }
var entries []entry
type total struct { n, took, errors int64 }
var totals map[string]*total
var logBytes int64
func wWrite(path string) { f, _ := os.Create(path); w := bufio.NewWriterSize(f, 1<<20); for i := uint64(1); logBytes < @SIZE@*1000000; i++ { r := gMix(i); n, _ := fmt.Fprintf(w, "2026-12-01T%02d:%02d:%02dZ host-%03d GET /api/v%d/items/%d %d %dus agent=%x\\n", r%24, r>>8%60, r>>16%60, r>>24%200, r>>32%3, r>>34%5000, []int{200, 200, 200, 304, 404, 500}[r>>48%6], r>>40%90000, r); logBytes += int64(n) }; w.Flush(); f.Close() }
func wTotal() map[string]*total { m := map[string]*total{}; for i := range entries { e := &entries[i]; t := m[e.host]; if t == nil { t = &total{}; m[e.host] = t }; t.n++; t.took += e.took; if e.status >= 500 { t.errors++ } }; return m }
func wGo() { path := "@WORKSPACE@/access.log"; wWrite(path); f, _ := os.Open(path); s := bufio.NewScanner(f); for s.Scan() { p := strings.Fields(s.Text()); st, _ := strconv.Atoi(p[4]); took, _ := strconv.ParseInt(strings.TrimSuffix(p[5], "us"), 10, 64); at, _ := time.Parse(time.RFC3339, p[0]); entries = append(entries, entry{at.Unix(), st, took, p[1], p[3]}) }; f.Close(); totals = wTotal() }
func wFirst() { hosts := make([]string, 0, len(totals)); for h := range totals { hosts = append(hosts, h) }; sort.Slice(hosts, func(i, j int) bool { return totals[hosts[i]].errors > totals[hosts[j]].errors }); gFirst(len(hosts) == 200) }
func wVerify() { same := len(totals) == 200; for i := range entries { r := gMix(uint64(i + 1)); e := &entries[i]; if e.took != int64(r>>40%90000) || !strings.HasSuffix(e.path, "/"+strconv.FormatUint(r>>34%5000, 10)) { same = false; break } }; for h, t := range wTotal() { if *t != *totals[h] { same = false } }; why := ""; if !same { why = "the entries are not as parsed" }; gVerified(same, "null", why) }`,
    "wGo()",
    false,
  ),
  // A cache of about `size` MiB of values of a few hundred bytes, some replaced all the time, so that the collector always has work.
  "go-cache": goTask(
    `type value struct { version uint64; data []byte }
type shard struct { sync.RWMutex; m map[uint64]*value }
var shards [64]shard
var keys uint64
var stopped sync.RWMutex
func wMake(key, version uint64) *value { d := make([]byte, 200+gMix(key^version)%600); seed := gMix(key*31 + version); for i := range d { d[i] = byte(seed >> (uint(i) % 8 * 8)) + byte(i) }; return &value{version, d} }
func wRight(key uint64, v *value) bool { if v == nil || len(v.data) != int(200+gMix(key^v.version)%600) { return false }; seed := gMix(key*31 + v.version); for i := range v.data { if v.data[i] != byte(seed>>(uint(i)%8*8))+byte(i) { return false } }; return true }
func wPut(key, version uint64) { s := &shards[key%64]; v := wMake(key, version); s.Lock(); s.m[key] = v; s.Unlock() }
func wGet(key uint64) *value { s := &shards[key%64]; s.RLock(); defer s.RUnlock(); return s.m[key] }
var wrong atomic.Int64
func wChurn(who uint64) { for n := uint64(1); ; n++ { stopped.RLock(); key := gMix(n*2+who) % keys / 2 * 2 + who; if key < keys { old := wGet(key); if !wRight(key, old) { wrong.Add(1) }; if old != nil { wPut(key, old.version+1) } }; stopped.RUnlock(); gWork.Add(1); if n%200 == 0 { time.Sleep(time.Millisecond) } } }
func wGo() { debug.SetGCPercent(50); for i := range shards { shards[i].m = map[uint64]*value{} }; keys = @SIZE@ * 1048576 / 640; for k := uint64(0); k < keys; k++ { wPut(k, 0) }; go wChurn(0); go wChurn(1) }
func wFirst() { gFirst(wRight(12345%keys, wGet(12345%keys))) }
func wVerify() { from := gWork.Load(); for i := 0; i < 60 && gWork.Load() == from; i++ { time.Sleep(time.Second) }; runs := gWork.Load() > from; stopped.Lock(); bad := wrong.Load(); for k := uint64(0); k < keys; k++ { if !wRight(k, wGet(k)) { bad++ } }; stopped.Unlock(); why := ""; if bad > 0 { why = fmt.Sprintf("%d values are not their keys'", bad) } else if !runs { why = "the cache is written no more" }; gVerified(bad == 0, strconv.FormatBool(runs), why) }`,
    "wGo()",
    true,
  ),
  // `size` goroutines, each waking on a timer of its own ten times a second, counting, and answering over a channel.
  "go-goroutines": goTask(
    `type gone struct { n atomic.Int64; ask chan chan int64; own [64]int }
var gs = make([]*gone, @SIZE@)
func wRun(i int, g *gone) { t := time.NewTicker(100 * time.Millisecond); for k := range g.own { g.own[k] = i * k }; for { select { case <-t.C: g.n.Add(1); gWork.Add(1); case back := <-g.ask: sum := int64(0); for _, v := range g.own { sum += int64(v) }; back <- sum } } }
func wAsk(i int) bool { back := make(chan int64, 1); select { case gs[i].ask <- back: case <-time.After(5 * time.Second): return false }; select { case sum := <-back: return sum == int64(i)*2016; case <-time.After(5 * time.Second): return false } }
func wGo() { for i := range gs { gs[i] = &gone{ask: make(chan chan int64)}; go wRun(i, gs[i]) }; time.Sleep(300 * time.Millisecond) }
func wFirst() { gFirst(wAsk(len(gs) / 2)) }
func wVerify() { was := make([]int64, len(gs)); for i, g := range gs { was[i] = g.n.Load() }; still, wrong := 0, 0; for try := 0; try < 40; try++ { time.Sleep(1500 * time.Millisecond); still = 0; for i, g := range gs { if g.n.Load() <= was[i] { still++ } }; if still == 0 { break } }; for i := range gs { if !wAsk(i) { wrong++; if wrong > 5 { break } } }; why := ""; if still+wrong > 0 { why = fmt.Sprintf("%d goroutines' timers fire no more, %d do not answer", still, wrong) }; gVerified(wrong == 0, strconv.FormatBool(still == 0), why) }`,
    "wGo()",
    true,
  ),
};
