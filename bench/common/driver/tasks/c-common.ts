import type { Task } from "./task.ts";

/** What every C and C++ task has: the ticker, a thread that wakes each millisecond of a window and keeps the longest it did not run. */
export const C_COMMON = [
  `#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <pthread.h>
#include <time.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>`,
  `volatile int t_on = 0; volatile double t_gap = 0; volatile long t_ticks = 0; double t_at = 0; volatile uint64_t t_work = 0; uint64_t t_from = 0; double t_steady = 0; long t_size = @SIZE@;`,
  `double t_now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }`,
  `void t_nap(double ms) { struct timespec t; t.tv_sec = (time_t)(ms / 1e3); t.tv_nsec = (long)((ms - t.tv_sec * 1e3) * 1e6); while (nanosleep(&t, &t) && errno == EINTR) ; }`,
  `long t_rss(void) { char line[256]; long kib = 0; FILE *f = fopen("/proc/self/status", "r"); while (f && fgets(line, sizeof line, f)) if (sscanf(line, "VmRSS: %ld", &kib) == 1) break; if (f) fclose(f); return kib * 1024; }`,
  `void *t_tick(void *arg) { (void)arg; for (;;) { while (!t_on) t_nap(1); double last = t_now(); while (t_on) { t_nap(1); double now = t_now(); if (now - last > t_gap) t_gap = now - last; t_ticks++; last = now; } } return 0; }`,
  `void t_start(void) { pthread_t t; pthread_create(&t, 0, t_tick, 0); }`,
  `void t_mark(void) { t_gap = 0; t_ticks = 0; t_from = t_work; t_at = t_now(); t_on = 1; printf("BENCH:{\\"marked\\":true}\\n"); fflush(stdout); }`,
  `void t_gaps(void) { t_on = 0; double w = t_now() - t_at; double r = (t_work - t_from) / (w / 1e3); if (t_steady > 0) printf("BENCH:{\\"max_gap_ms\\":%f,\\"ticks\\":%ld,\\"window_ms\\":%f,\\"rate\\":%f,\\"slowdown\\":%f}\\n", t_gap, t_ticks, w, r, r / t_steady); else printf("BENCH:{\\"max_gap_ms\\":%f,\\"ticks\\":%ld,\\"window_ms\\":%f,\\"rate\\":null,\\"slowdown\\":null}\\n", t_gap, t_ticks, w); fflush(stdout); }`,
  `void t_base(int works) { if (works) { uint64_t from = t_work; double at = t_now(); t_nap(5000); t_steady = (t_work - from) / ((t_now() - at) / 1e3); } printf("BENCH:{\\"baseline_rate\\":%f,\\"rss_bytes\\":%ld}\\n", t_steady, t_rss()); fflush(stdout); }`,
  `const char *t_said(int v) { return v < 0 ? "null" : v ? "true" : "false"; }`,
  `void t_verified(int memory, int file, int sock, int running, const char *why) { printf("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"memory\\":%s,\\"children\\":null,\\"file\\":%s,\\"socket\\":%s,\\"running\\":%s,\\"rss_bytes\\":%ld,\\"failures\\":[%s%s%s]}\\n", t_said(memory), t_said(file), sock < 0 ? "null" : sock ? "\\"open\\"" : "\\"closed\\"", t_said(running), t_rss(), *why ? "\\"" : "", why, *why ? "\\"" : ""); fflush(stdout); }`,
  `void t_first(int right) { printf("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"right\\":%s}\\n", right ? "true" : "false"); fflush(stdout); }`,
];
const C_INSTALLED = `t_start(); printf("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"pids\\":[%d],\\"rss_bytes\\":%ld}\\n", getpid(), t_rss()); fflush(stdout);`;
export const cTask = (define: readonly string[], works: boolean, runtime: "c" | "cpp" = "c"): Task => ({
  runtime,
  define: [...C_COMMON, ...define, C_INSTALLED],
  calls: { baseline: `t_base(${works ? 1 : 0});`, mark: "t_mark();", gaps: "t_gaps();", first: "l_first();", verify: "l_verify();" },
});

