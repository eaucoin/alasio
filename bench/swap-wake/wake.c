// How long a frozen program's memory takes to come back from an encrypted swap device.
// hold <MiB> <run pages> <touch MiB>: a memfd of incompressible pages, then, a line of stdin at a time:
//   touch: read one byte of each page of the touched set, in random order of its runs, as a program does
//   ahead <threads>: bring the touched set in first, in the file's order, then touch it
//   all <threads>: bring the whole file in, in order
#define _GNU_SOURCE
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <unistd.h>
static uint8_t *mem; static size_t pages, nruns, runp; static uint32_t *runs, *sorted; static int threads; static int whole;
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec / 1e6; }
static uint64_t s = 88172645463325252ull;
static uint64_t rnd(void) { s ^= s << 13; s ^= s >> 7; s ^= s << 17; return s; }
static int cmp(const void *a, const void *b) { uint32_t x = *(uint32_t *)a, y = *(uint32_t *)b; return x < y ? -1 : x > y; }
static void *load(void *arg) {
  size_t me = (size_t)arg;
  if (whole) {
    size_t step = 256; // 1 MiB
    for (size_t p = me * step; p < pages; p += step * threads) {
      size_t n = pages - p < step ? pages - p : step;
      madvise(mem + p * 4096, n * 4096, 22 /* MADV_POPULATE_READ */);
    }
  } else for (size_t i = me; i < nruns; i += threads) madvise(mem + (size_t)sorted[i] * runp * 4096, runp * 4096, 22);
  return 0;
}
static void ahead(void) { pthread_t t[64]; for (long i = 0; i < threads; i++) pthread_create(t + i, 0, load, (void *)i); for (int i = 0; i < threads; i++) pthread_join(t[i], 0); }
static double touch(void) { volatile uint8_t sum = 0; double a = now(); for (size_t i = 0; i < nruns; i++) for (size_t p = 0; p < runp; p++) sum += mem[((size_t)runs[i] * runp + p) * 4096]; return now() - a; }
int main(int c, char **v) {
  size_t mib = atoi(v[1]); runp = atoi(v[2]); size_t tm = atoi(v[3]); pages = mib * 256; nruns = tm * 256 / runp;
  int fd = memfd_create("session", 0); ftruncate(fd, pages * 4096);
  mem = mmap(0, pages * 4096, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  for (size_t i = 0; i < pages * 512; i++) ((uint64_t *)mem)[i] = rnd();
  size_t slots = pages / runp; uint32_t *all = malloc(slots * 4); for (size_t i = 0; i < slots; i++) all[i] = i;
  for (size_t i = 0; i < nruns; i++) { size_t j = i + rnd() % (slots - i); uint32_t t = all[i]; all[i] = all[j]; all[j] = t; }
  runs = all; sorted = malloc(nruns * 4); memcpy(sorted, runs, nruns * 4); qsort(sorted, nruns, 4, cmp);
  puts("ready"); fflush(stdout);
  char line[64];
  while (fgets(line, sizeof line, stdin)) {
    double a = now();
    if (!strncmp(line, "touch", 5)) printf("%.1f\n", touch());
    else if (!strncmp(line, "ahead", 5)) { whole = 0; threads = atoi(line + 6); ahead(); double b = now(); double t = touch(); printf("%.1f (ahead %.1f, touch %.1f)\n", now() - a, b - a, t); }
    else { whole = 1; threads = atoi(line + 4); ahead(); printf("%.1f\n", now() - a); }
    fflush(stdout);
  }
}
