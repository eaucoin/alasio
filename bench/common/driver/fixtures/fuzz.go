// The interpreter in Go of the random system programs (../fuzz.ts says what each step does), a cell between two "//---" lines.
import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)
//---
type zFile struct{ f *os.File; path string }
type zChild struct{ cmd *exec.Cmd; in io.WriteCloser; out *bufio.Reader }
type zThread struct{ go_, said chan uint32 }
var zBlocks = map[int][]byte{}
var zFiles = map[int]*zFile{}
var zChildren = map[int]*zChild{}
var zThreads = map[int]*zThread{}
var zReads [4]io.Reader
var zWrites [4]io.Writer
var zSteps [][4]int64
var zCount, zFired, zOne, zTwo atomic.Int64
var zStopping atomic.Bool
var zEnded = make(chan bool)
var zAcc uint32 = 2166136261
var zFailure string
var zDir = "@WORKSPACE@/fuzz-go"
func zFold(h, w uint32) uint32 { return (h ^ w) * 16777619 }
func zWord(tag, i uint32) uint32 { return tag*2654435761 + i*40503 }
func zRunOf(tag uint32, n int) []byte { b := make([]byte, n); for i := range b { b[i] = byte(zWord(tag, uint32(i)) >> 11) }; return b }
func zBytes(b []byte) uint32 { h := uint32(2166136261); for _, c := range b { h = zFold(h, uint32(c)) }; return h }
func zStamp(page []byte, tag uint32) { for i := 0; i < 1024; i++ { w := zWord(tag, uint32(i)); page[i*4], page[i*4+1], page[i*4+2], page[i*4+3] = byte(w), byte(w>>8), byte(w>>16), byte(w>>24) } }
func zDigest(b []byte) uint32 { h := uint32(2166136261); for p := 0; p < len(b); p += 4096 { d := uint32(2166136261); for i := p; i < p+4096; i += 4 { d = zFold(d, uint32(b[i])|uint32(b[i+1])<<8|uint32(b[i+2])<<16|uint32(b[i+3])<<24) }; h = zFold(h, d) }; return h }
func zNeed(err error) { if err != nil { panic(err) } }
func zExactly(r io.Reader, n int) []byte { b := make([]byte, n); _, err := io.ReadFull(r, b); zNeed(err); return b }
func zLine(r *bufio.Reader) uint32 { s, err := r.ReadString('\n'); zNeed(err); v, err := strconv.ParseUint(strings.TrimSpace(s), 10, 32); zNeed(err); return uint32(v) }
func zTake(code, a, b int, c uint32) {
	switch code {
	case 0: k := make([]byte, b*4096); for i := 0; i < b; i++ { zStamp(k[i*4096:], c+uint32(i)) }; zBlocks[a] = k
	case 1: zStamp(zBlocks[a][b*4096:], c)
	case 2: delete(zBlocks, a)
	case 3: path := "/tmp/fuzz-go/" + strconv.Itoa(a); if b == 1 { path = zDir + "/" + strconv.Itoa(a) }; f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644); zNeed(err); zFiles[a] = &zFile{f, path}
	case 4: st, err := zFiles[a].f.Stat(); zNeed(err); _, err = zFiles[a].f.WriteAt(zRunOf(c, b), st.Size()); zNeed(err)
	case 5: zAcc = zFold(zAcc, zBytes(zExactly(zFiles[a].f, b)))
	case 6: _, err := zFiles[a].f.Seek(int64(b), io.SeekStart); zNeed(err)
	case 7: zNeed(os.Remove(zFiles[a].path))
	case 8: _, err := zWrites[a].Write(zRunOf(c, b)); zNeed(err)
	case 9: zAcc = zFold(zAcc, zBytes(zExactly(zReads[a], b)))
	case 10: cmd := exec.Command("cat"); in, err := cmd.StdinPipe(); zNeed(err); out, err := cmd.StdoutPipe(); zNeed(err); zNeed(cmd.Start()); zChildren[a] = &zChild{cmd, in, bufio.NewReader(out)}
	case 11: _, err := fmt.Fprintf(zChildren[a].in, "%d\n", c); zNeed(err)
	case 12: zAcc = zFold(zAcc, zLine(zChildren[a].out))
	case 13: k := zChildren[a]; zNeed(k.cmd.Process.Kill()); st, err := k.cmd.Process.Wait(); zNeed(err); if s := st.Sys().(syscall.WaitStatus); !s.Signaled() || s.Signal() != syscall.SIGKILL { panic("a killed child ended otherwise") }; k.in.Close(); delete(zChildren, a)
	case 14: t := &zThread{make(chan uint32), make(chan uint32, 1)}; go func() { h := uint32(2166136261); for i := uint32(0); i < 5000; i++ { h = zFold(h, c+i) }; <-t.go_; t.said <- h }(); zThreads[a] = t
	case 15: zAcc = zFold(zAcc, zJoin(zThreads[a])); delete(zThreads, a)
	case 16: time.AfterFunc(time.Duration(b)*time.Millisecond, func() { zFired.Add(1) })
	case 17: counts, s := &zOne, syscall.SIGUSR1; if a == 1 { counts, s = &zTwo, syscall.SIGUSR2 }; before := counts.Load(); zNeed(syscall.Kill(syscall.Getpid(), s)); for i := 0; counts.Load() == before; i++ { if i > 20000 { panic("a signal did not come") }; time.Sleep(time.Millisecond) }
	default: panic(fmt.Sprintf("no step %d", code))
	}
}
func zJoin(t *zThread) uint32 { t.go_ <- 1; return <-t.said }
func zRun() { defer close(zEnded); defer func() { if e := recover(); e != nil { zFailure = strings.ReplaceAll(fmt.Sprintf("step %d: %v", zCount.Load(), e), "\"", "'") } }(); for { if _, err := os.Stat("@WORKSPACE@/go"); err == nil { break }; time.Sleep(time.Millisecond) }; for zCount.Load() < int64(len(zSteps)) && !zStopping.Load() { s := zSteps[zCount.Load()]; zTake(int(s[0]), int(s[1]), int(s[2]), uint32(s[3])); zCount.Add(1); time.Sleep(4 * time.Millisecond) } }
func zGo() { ones, twos := make(chan os.Signal, 64), make(chan os.Signal, 64); signal.Notify(ones, syscall.SIGUSR1); signal.Notify(twos, syscall.SIGUSR2); go func() { for range ones { zOne.Add(1) } }(); go func() { for range twos { zTwo.Add(1) } }(); zNeed(os.MkdirAll(zDir, 0o755)); zNeed(os.MkdirAll("/tmp/fuzz-go", 0o755)); for i := 0; i < 2; i++ { r, w, err := os.Pipe(); zNeed(err); zReads[i], zWrites[i] = r, w }; l, err := net.Listen("tcp", "127.0.0.1:0"); zNeed(err); for i := 2; i < 4; i++ { near, err := net.Dial("tcp", l.Addr().String()); zNeed(err); far, err := l.Accept(); zNeed(err); zWrites[i], zReads[i] = near, far }; l.Close(); text, err := os.ReadFile("@WORKSPACE@/go.steps"); zNeed(err); for _, line := range bytes.Fields(bytes.ReplaceAll(bytes.TrimSpace(text), []byte("\n"), []byte(" "))) { v, _ := strconv.ParseInt(string(line), 10, 64); if n := len(zSteps); n == 0 || zFill == 4 { zSteps = append(zSteps, [4]int64{}); zFill = 0 }; zSteps[len(zSteps)-1][zFill] = v; zFill++ }; go zRun(); fmt.Printf("BENCH:{\"steps\":%d}\n", len(zSteps)) }
var zFill = 0
func zHalt() { zStopping.Store(true); ended := "true"; select { case <-zEnded: case <-time.After(time.Minute): ended = "false" }; fmt.Printf("BENCH:{\"count\":%d,\"ended\":%s,\"failure\":\"%s\"}\n", zCount.Load(), ended, zFailure) }
func zStop(held [4]int) { said := []string{}; say := func(k string, v any) { said = append(said, fmt.Sprintf("\"%s\":\"%v\"", k, v)) }; func() { defer func() { if e := recover(); e != nil && zFailure == "" { zFailure = strings.ReplaceAll(fmt.Sprintf("reading back: %v", e), "\"", "'") } }(); for id, b := range zBlocks { say(fmt.Sprintf("block %d", id), zDigest(b)) }; for id, f := range zFiles { st, err := f.f.Stat(); zNeed(err); at, err := f.f.Seek(0, io.SeekCurrent); zNeed(err); all := make([]byte, st.Size()); if len(all) > 0 { _, err = f.f.ReadAt(all, 0); zNeed(err) }; named := 1; if _, err := os.Stat(f.path); err != nil { named = 0 }; say(fmt.Sprintf("file %d", id), zBytes(all)); say(fmt.Sprintf("file %d rest", id), zBytes(all[at:])); say(fmt.Sprintf("file %d named", id), named) }; for i, n := range held { if n > 0 { say(fmt.Sprintf("queue %d", i), zBytes(zExactly(zReads[i], n))) } }; for id, k := range zChildren { k.in.Close(); h := uint32(2166136261); all, err := io.ReadAll(k.out); zNeed(err); for _, l := range strings.Fields(string(all)) { v, _ := strconv.ParseUint(l, 10, 32); h = zFold(h, uint32(v)) }; k.cmd.Wait(); say(fmt.Sprintf("child %d", id), h) }; for id, t := range zThreads { say(fmt.Sprintf("thread %d", id), zJoin(t)) } }(); time.Sleep(2 * time.Second); say("acc", zAcc); say("timers", zFired.Load()); say("signals", fmt.Sprintf("%d %d", zOne.Load(), zTwo.Load())); fmt.Printf("BENCH:{\"said\":{%s},\"failure\":\"%s\"}\n", strings.Join(said, ","), zFailure) }
//---
zGo()
