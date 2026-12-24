/** The ladders in C, each raising one thing that a program holds of its kernel's. */
import { cTask } from "./c-common.ts";
import type { Task } from "./task.ts";

export const LADDERS: Readonly<Record<string, Task>> = {
  // 1 GiB, of which `size` MiB/s are rewritten, a page's stamp at a time: each page holds which it is and the pass that last wrote it.
  "ladder-rewrite": cTask([
    `#define L_PAGES 262144
uint64_t *l_mem; volatile uint64_t l_pass = 1; volatile long l_page = 0; volatile int l_hold = 0, l_held = 0;`,
    `void l_fill(void) { l_mem = (uint64_t *)mmap(0, L_PAGES * 4096L, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); uint64_t x = 88172645463325252ull; for (long p = 0; p < L_PAGES; p++) { uint64_t *w = l_mem + p * 512; for (int i = 2; i < 512; i++) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; w[i] = x; } w[0] = p; w[1] = 0; } }`,
    `void *l_write(void *arg) { (void)arg; double at = t_now(); double done = 0; for (;;) { for (long n = 0; n < 64; n++) { l_mem[l_page * 512] = l_page; l_mem[l_page * 512 + 1] = l_pass; if (++l_page == L_PAGES) { l_page = 0; l_pass++; } } t_work += 64; done += 0.25; double ahead = done / t_size * 1e3 - (t_now() - at); if (ahead > 2) t_nap(ahead); else if (ahead < -100) { at = t_now(); done = 0; } if (l_hold) { l_held = 1; while (l_hold) t_nap(1); l_held = 0; at = t_now(); done = 0; } } return 0; }`,
    `void l_go(void) { l_fill(); pthread_t t; pthread_create(&t, 0, l_write, 0); }`,
    `void l_first(void) { t_first(l_mem[512 * 7] == 7); }`,
    `void l_verify(void) { uint64_t from = t_work; for (int i = 0; i < 60 && t_work == from; i++) t_nap(1000); int runs = t_work > from; l_hold = 1; while (!l_held) t_nap(1); long bad = 0; uint64_t x = 88172645463325252ull; for (long p = 0; p < L_PAGES; p++) { uint64_t *w = l_mem + p * 512; uint64_t want = p < l_page ? l_pass : l_pass - 1; int wrong = w[0] != (uint64_t)p || w[1] != want; for (int i = 2; i < 512; i++) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; if (w[i] != x) wrong = 1; } bad += wrong; } l_hold = 0; char why[96] = ""; if (bad) snprintf(why, sizeof why, "%ld pages are not as last written", bad); else if (!runs) snprintf(why, sizeof why, "the writer does not go on"); t_verified(bad == 0, -1, -1, runs, why); }`,
    `l_go();`,
  ], true),
  // `size` threads, each counting on its own a hundred times in a second at the most, on 64 KiB of stack.
  "ladder-threads": cTask([
    `volatile uint32_t *l_counts; volatile long l_started = 0;`,
    `void *l_thread(void *arg) { long i = (long)arg; volatile uint64_t own = i * 2654435761ull; __atomic_add_fetch(&l_started, 1, __ATOMIC_SEQ_CST); for (;;) { t_nap(t_size > 100 ? t_size / 10.0 : 10); if (own != i * 2654435761ull) l_counts[i] = 1u << 31; else l_counts[i]++; } return 0; }`,
    `long l_failed = 0; int l_errno = 0;`,
    `void l_go(void) { l_counts = (volatile uint32_t *)calloc(t_size, 4); pthread_attr_t a; pthread_attr_init(&a); pthread_attr_setstacksize(&a, 65536); for (long i = 0; i < t_size; i++) { pthread_t t; int e = pthread_create(&t, &a, l_thread, (void *)i); if (e) { l_failed = t_size - i; l_errno = e; break; } } while (l_started < t_size - l_failed) t_nap(1); if (l_failed) { fprintf(stderr, "SETUP: %ld of %ld threads not started: %s\\n", l_failed, t_size, strerror(l_errno)); } }`,
    `void l_first(void) { t_first(l_started == t_size); }`,
    `void l_verify(void) { uint32_t *was = (uint32_t *)malloc(t_size * 4); for (long i = 0; i < t_size; i++) was[i] = l_counts[i]; long still = 1, bad = 0; for (int tries = 0; tries < 10 && still && !bad; tries++) { t_nap(t_size > 100 ? t_size / 10.0 * 3 + 2000 : 1000); still = bad = 0; for (long i = 0; i < t_size; i++) { if (l_counts[i] >> 31) bad++; else if (l_counts[i] == was[i]) still++; } } free(was); char why[128] = ""; if (still || bad) snprintf(why, sizeof why, "%ld threads count no more, %ld have lost their stack", still, bad); t_verified(bad == 0, -1, -1, still == 0, why); }`,
    `l_go();`,
  ], false),
  // `size` open descriptors: a third files read up to a place of their own, the rest both ends of TCP connections over the loopback, a word waiting in each.
  "ladder-descriptors": cTask([
    `int *l_files, *l_client, *l_server; long l_nfiles, l_npairs; char l_broke[128] = "";`,
    `void l_go(void) { l_npairs = t_size / 3; l_nfiles = t_size - 2 * l_npairs; l_files = (int *)malloc(l_nfiles * 4); l_client = (int *)malloc(l_npairs * 4); l_server = (int *)malloc(l_npairs * 4); int w = open("@WORKSPACE@/ladder-descriptors", O_CREAT | O_TRUNC | O_WRONLY, 0644); for (int i = 0; i < 65536; i++) { char c = (char)(i % 251); if (write(w, &c, 1) != 1) abort(); } close(w); for (long i = 0; i < l_nfiles; i++) { l_files[i] = open("@WORKSPACE@/ladder-descriptors", O_RDONLY); if (l_files[i] < 0) { fprintf(stderr, "SETUP: file %ld: %s\\n", i, strerror(errno)); return; } lseek(l_files[i], i % 65000, SEEK_SET); } int l = socket(AF_INET, SOCK_STREAM, 0); struct sockaddr_in a; memset(&a, 0, sizeof a); a.sin_family = AF_INET; a.sin_addr.s_addr = htonl(INADDR_LOOPBACK); socklen_t n = sizeof a; bind(l, (struct sockaddr *)&a, sizeof a); listen(l, 128); getsockname(l, (struct sockaddr *)&a, &n); for (long i = 0; i < l_npairs; i++) { l_client[i] = socket(AF_INET, SOCK_STREAM, 0); if (l_client[i] < 0 || connect(l_client[i], (struct sockaddr *)&a, sizeof a) || (l_server[i] = accept(l, 0, 0)) < 0) { fprintf(stderr, "SETUP: connection %ld: %s\\n", i, strerror(errno)); return; } struct timeval t; t.tv_sec = 5; t.tv_usec = 0; setsockopt(l_client[i], SOL_SOCKET, SO_RCVTIMEO, &t, sizeof t); setsockopt(l_server[i], SOL_SOCKET, SO_RCVTIMEO, &t, sizeof t); if (send(l_client[i], &i, 8, 0) != 8) abort(); } }`,
    `void l_first(void) { char c; off_t at = lseek(l_files[1], 0, SEEK_CUR); t_first(pread(l_files[1], &c, 1, at) == 1 && c == (char)(1 % 251)); }`,
    `void l_verify(void) { long files = 0, pairs = 0; for (long i = 0; i < l_nfiles; i++) { char c; if (read(l_files[i], &c, 1) != 1 || c != (char)((i % 65000) % 251)) files++; } int e = 0; for (long i = 0; i < l_npairs; i++) { long got = -1, back = -1; if (recv(l_server[i], &got, 8, MSG_WAITALL) != 8 || got != i || send(l_server[i], &got, 8, MSG_NOSIGNAL) != 8 || recv(l_client[i], &back, 8, MSG_WAITALL) != 8 || back != i) { pairs++; e = errno; } } char why[160] = ""; if (files || pairs) snprintf(why, sizeof why, "%ld files are not at their place, %ld connections do not carry (%s)", files, pairs, strerror(e)); t_verified(-1, files == 0, pairs == 0, -1, why); }`,
    `l_go();`,
  ], false),
  // `size` mappings of one page, no two beside each other alike in what may be done to them, so that none is merged, and a page nothing may touch on each side of them all.
  "ladder-mappings": cTask([
    `uint64_t **l_maps; long l_made = 0;`,
    `void l_go(void) { l_maps = (uint64_t **)malloc(t_size * 8); char *room = (char *)mmap(0, (t_size + 2) * 4096L, PROT_NONE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0) + 4096; for (long i = 0; i < t_size; i++) { l_maps[i] = (uint64_t *)mmap(room + i * 4096, 4096, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_FIXED, -1, 0); if (l_maps[i] == MAP_FAILED) { fprintf(stderr, "SETUP: mapping %ld: %s\\n", i, strerror(errno)); return; } l_maps[i][0] = i * 11400714819323198485ull; l_maps[i][511] = i; if (i % 2 && mprotect(l_maps[i], 4096, PROT_READ)) { fprintf(stderr, "SETUP: mapping %ld: %s\\n", i, strerror(errno)); return; } l_made++; } }`,
    `void l_first(void) { t_first(l_maps[3][511] == 3); }`,
    `void l_verify(void) { long bad = 0, kinds = 0; for (long i = 0; i < l_made; i++) if (l_maps[i][0] != i * 11400714819323198485ull || l_maps[i][511] != (uint64_t)i) bad++; FILE *f = fopen("/proc/self/maps", "r"); char line[512]; while (f && fgets(line, sizeof line, f)) { unsigned long a, b; char p[5]; if (sscanf(line, "%lx-%lx %4s", &a, &b, p) == 3 && b - a == 4096 && a >= (unsigned long)l_maps[0] && a <= (unsigned long)l_maps[l_made - 1]) { long i = (a - (unsigned long)l_maps[0]) / 4096; if ((p[1] == 'w') != (i % 2)) kinds++; } } if (f) fclose(f); char why[160] = ""; if (bad || kinds < l_made) snprintf(why, sizeof why, "%ld pages are not as written, %ld of %ld mappings are as made", bad, kinds, l_made); t_verified(bad == 0 && kinds >= l_made, -1, -1, -1, why); }`,
    `l_go();`,
  ], false),
};
