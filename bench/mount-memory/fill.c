// Fills a hash table in a shared mapping of a file, at random places, as a session's index does.
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>
static uint64_t mix(uint64_t x) { x ^= x >> 33; x *= 0xff51afd7ed558ccdull; x ^= x >> 33; x *= 0xc4ceb9fe1a85ec53ull; return x ^ (x >> 33); }
int main(int argc, char **argv) {
  uint64_t slots = strtoull(argv[2], 0, 10) * 65536ull, count = slots / 4 * 3;
  int fd = open(argv[1], O_CREAT | O_TRUNC | O_RDWR, 0644);
  if (argc < 3 || fd < 0 || ftruncate(fd, slots * 16)) { perror("open"); return 1; }
  uint64_t *map = mmap(0, slots * 16, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (map == MAP_FAILED) { perror("mmap"); return 1; }
  for (uint64_t k = 1; k <= count; k++) { uint64_t at = mix(k) % slots; while (map[at * 2]) at = (at + 1) % slots; map[at * 2] = k; map[at * 2 + 1] = mix(k ^ 77); }
  puts("filled"); fflush(stdout);
  if (msync(map, slots * 16, MS_SYNC)) { perror("msync"); return 1; }
  uint64_t sum = 0; for (uint64_t i = 0; i < slots; i++) sum += map[i * 2] != 0;
  printf("synced, %llu of %llu kept\n", (unsigned long long)sum, (unsigned long long)count); return sum != count;
}
