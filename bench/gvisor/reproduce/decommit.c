// Memory given back with MADV_DONTNEED must read as zeros, whatever a restore in the background still loads.
//   decommit <MiB> <file its answer goes to>
// Fills huge pages with ones, waits until the clock jumps, as it does across a save and a restore, gives half of every huge
// page back at once, and reads all of it again once the restore has had time to load the rest.
#define _GNU_SOURCE
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>
#define HUGE (2ul << 20)
#define PIECE (64ul << 10)
static double now(void) { struct timespec t; clock_gettime(CLOCK_REALTIME, &t); return t.tv_sec + t.tv_nsec / 1e9; }
int main(int argc, char **argv) {
  size_t size = strtoull(argv[1], 0, 10) << 20;
  char *all = mmap(0, size + HUGE, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  char *at = (char *)(((uintptr_t)all + HUGE - 1) & ~(HUGE - 1));
  madvise(at, size, MADV_HUGEPAGE);
  for (size_t i = 0; i < size; i += 8) *(uint64_t *)(at + i) = 0x0101010101010101ull ^ i;
  FILE *out = fopen(argv[2], "w"); setvbuf(out, 0, _IOLBF, 0); fprintf(out, "ready\n");
  double last = now();
  for (int turns = 0; turns < 120000; turns++) { usleep(1000); double t = now(); if (t - last > 2) break; last = t; }
  size_t given = 0;
  for (size_t i = 0; i < size; i += 2 * PIECE) given += madvise(at + i, PIECE, MADV_DONTNEED) == 0 ? PIECE : 0;
  sleep(10);
  size_t stale = 0, lost = 0;
  for (size_t i = 0; i < size; i += 4096) { int gone = i / PIECE % 2 == 0; uint64_t v = *(uint64_t *)(at + i); if (gone) stale += v != 0; else lost += v != (0x0101010101010101ull ^ i); }
  fprintf(out, "%zu of %zu pages given back read as zeros; %zu pages kept are wrong\n", given / 4096 - stale, given / 4096, lost);
  return 0;
}
