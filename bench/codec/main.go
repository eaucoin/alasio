// Spike: the decode cost of a pages file's stored forms, as the checkpoint gofer would pay it.
//
//	codec <pages.img> <pages.img.zst> <out.json>
//
// The stored form is alasio's own (zstd level 1, 256 KiB frames, seek table). It is decoded as the
// gofer decodes it, a stream per 16 MiB read (one decoder of concurrency 1, Reset on the body), and
// frame by frame into the destination (DecodeAll); single-threaded, and 15 reads at once as the
// gofer's workers make them, at GOMAXPROCS as the process has it. The same file is compressed as
// LZ4 blocks of 256 KiB, independently, and decoded the same two ways. Each measure reports its
// rate in bytes of the pages file per second of wall time and per CPU-second, and the process's
// cgroup's CPU throttling over it.
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

const frameBytes = 256 << 10
const readBytes = 16 << 20
const workers = 15

type frame struct{ phys, physEnd, log, logEnd int }

func seekTable(stored []byte) []frame {
	n := int(binary.LittleEndian.Uint32(stored[len(stored)-9:]))
	tbl := stored[len(stored)-(8+8*n+9):]
	var fs []frame
	p, l := 0, 0
	for i := 0; i < n; i++ {
		s := int(binary.LittleEndian.Uint32(tbl[8+8*i:]))
		d := int(binary.LittleEndian.Uint32(tbl[8+8*i+4:]))
		fs = append(fs, frame{p, p + s, l, l + d})
		p += s
		l += d
	}
	return fs
}

func cpu() time.Duration {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func throttled() map[string]int64 {
	out := map[string]int64{}
	cg, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return out
	}
	path := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(string(cg)), "0::"))
	st, err := os.ReadFile("/sys/fs/cgroup" + path + "/cpu.stat")
	if err != nil {
		return out
	}
	for _, line := range strings.Split(string(st), "\n") {
		var k string
		var v int64
		if n, _ := fmt.Sscanf(line, "%s %d", &k, &v); n == 2 {
			out[k] = v
		}
	}
	max, _ := os.ReadFile("/sys/fs/cgroup" + path + "/cpu.max")
	out["cpu_max_quota_us"] = -1
	var q, per int64
	if n, _ := fmt.Sscanf(string(max), "%d %d", &q, &per); n == 2 {
		out["cpu_max_quota_us"], out["cpu_max_period_us"] = q, per
	}
	return out
}

type measure struct {
	Name         string  `json:"name"`
	Bytes        int     `json:"bytes"`
	WallS        float64 `json:"wall_s"`
	CPUS         float64 `json:"cpu_s"`
	MBps         float64 `json:"mb_per_s"`
	MBpsPerCore  float64 `json:"mb_per_cpu_s"`
	NrThrottled  int64   `json:"nr_throttled"`
	ThrottledUs  int64   `json:"throttled_usec"`
}

// run times decode over each 16 MiB read of the logical file, `parallel` reads at once, three times, the best kept.
func run(name string, logical int, parallel int, decode func(worker, from, to int) error) measure {
	var best measure
	for rep := 0; rep < 3; rep++ {
		t0, c0, th0 := time.Now(), cpu(), throttled()
		reads := make(chan int, logical/readBytes+1)
		for off := 0; off < logical; off += readBytes {
			reads <- off
		}
		close(reads)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var failed error
		for w := 0; w < parallel; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for off := range reads {
					if err := decode(w, off, min(off+readBytes, logical)); err != nil {
						mu.Lock()
						failed = err
						mu.Unlock()
					}
				}
			}(w)
		}
		wg.Wait()
		if failed != nil {
			panic(fmt.Sprintf("%s: %v", name, failed))
		}
		wall, c, th := time.Since(t0).Seconds(), (cpu() - c0).Seconds(), throttled()
		m := measure{name, logical, wall, c, float64(logical) / wall / 1e6, float64(logical) / c / 1e6, th["nr_throttled"] - th0["nr_throttled"], th["throttled_usec"] - th0["throttled_usec"]}
		if rep == 0 || m.WallS < best.WallS {
			best = m
		}
	}
	return best
}

func main() {
	pages, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	stored, err := os.ReadFile(os.Args[2])
	if err != nil {
		panic(err)
	}
	fs := seekTable(stored)
	logical := fs[len(fs)-1].logEnd
	if logical != len(pages) {
		panic(fmt.Sprintf("stored form holds %d bytes, the pages file %d", logical, len(pages)))
	}
	dst := make([]byte, logical)
	frameOf := func(off int) int { return off / frameBytes }

	// LZ4: each 256 KiB of the file a block of its own.
	var lz4Blocks [][]byte
	lz4Bytes := 0
	var c lz4.Compressor
	for off := 0; off < len(pages); off += frameBytes {
		src := pages[off:min(off+frameBytes, len(pages))]
		buf := make([]byte, lz4.CompressBlockBound(len(src)))
		n, err := c.CompressBlock(src, buf)
		if err != nil {
			panic(err)
		}
		if n == 0 { // incompressible: kept as it is
			buf = append(buf[:0], src...)
			n = len(src)
		}
		lz4Blocks = append(lz4Blocks, buf[:n])
		lz4Bytes += n
	}

	// A decoder of each worker's for each way: one that streams holds its block decoder until its stream is reset.
	decoders := func() []*zstd.Decoder {
		decs := make([]*zstd.Decoder, workers)
		for i := range decs {
			decs[i], _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(4<<20), zstd.WithDecoderMaxMemory(4<<20))
		}
		return decs
	}
	streams, wholes := decoders(), decoders()
	stream := func(w, from, to int) error {
		first, last := frameOf(from), frameOf(to-1)
		if err := streams[w].Reset(bytes.NewReader(stored[fs[first].phys:fs[last].physEnd])); err != nil {
			return err
		}
		_, err := io.ReadFull(streams[w], dst[from:to])
		return err
	}
	whole := func(w, from, to int) error {
		for i := frameOf(from); i <= frameOf(to-1); i++ {
			f := fs[i]
			out, err := wholes[w].DecodeAll(stored[f.phys:f.physEnd], dst[f.log:f.log])
			if err != nil {
				return err
			}
			if len(out) != f.logEnd-f.log {
				return fmt.Errorf("frame %d: %d bytes", i, len(out))
			}
		}
		return nil
	}
	lz4Decode := func(w, from, to int) error {
		for i := frameOf(from); i <= frameOf(to-1); i++ {
			lo := i * frameBytes
			hi := min(lo+frameBytes, len(pages))
			b := lz4Blocks[i]
			if len(b) == hi-lo {
				copy(dst[lo:hi], b)
				continue
			}
			n, err := lz4.UncompressBlock(b, dst[lo:hi])
			if err != nil {
				return err
			}
			if n != hi-lo {
				return fmt.Errorf("block %d: %d bytes", i, n)
			}
		}
		return nil
	}
	check := func(name string) {
		if !bytes.Equal(dst, pages) {
			panic(name + " decoded other bytes")
		}
		clear(dst)
	}
	out := map[string]any{
		"pages_bytes": len(pages), "zstd_bytes": len(stored), "lz4_bytes": lz4Bytes,
		"zstd_ratio": float64(len(pages)) / float64(len(stored)), "lz4_ratio": float64(len(pages)) / float64(lz4Bytes),
		"gomaxprocs": runtime.GOMAXPROCS(0), "numcpu": runtime.NumCPU(), "cgroup": throttled(),
	}
	var ms []measure
	for _, v := range []struct {
		name string
		f    func(int, int, int) error
	}{{"zstd-stream", stream}, {"zstd-whole-frame", whole}, {"lz4-block", lz4Decode}} {
		ms = append(ms, run(v.name+"-1", logical, 1, v.f))
		check(v.name)
		ms = append(ms, run(v.name+"-15", logical, workers, v.f))
		check(v.name)
	}
	out["measures"] = ms
	b, _ := json.MarshalIndent(out, "", " ")
	if err := os.WriteFile(os.Args[3], b, 0o644); err != nil {
		panic(err)
	}
	os.Stdout.Write(b)
}
