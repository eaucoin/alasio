/** The C tasks: a file mapped into memory, a simulation, and a family of processes. */
import { cTask } from "./c-common.ts";
import type { Task } from "./task.ts";

export const C_TASKS: Readonly<Record<string, Task>> = {
  // An index of `size` MiB in a file of the workspace, mapped shared: an open-addressed table of 16-byte entries, three quarters full, some of it written through the map and not synced.
  "c-mapped-index": cTask([
    `#define W_FILE "@WORKSPACE@/index.bin"
uint64_t *w_map; uint64_t w_slots, w_count; int w_fd;`,
    `uint64_t w_mix(uint64_t x) { x ^= x >> 30; x *= 0xbf58476d1ce4e5b9ull; x ^= x >> 27; x *= 0x94d049bb133111ebull; return x ^ (x >> 31); }`,
    `uint64_t *w_find(uint64_t key) { uint64_t at = w_mix(key) % w_slots; while (w_map[at * 2] && w_map[at * 2] != key) at = (at + 1) % w_slots; return w_map + at * 2; }`,
    `void w_go(void) { w_slots = t_size * 65536ull; w_count = w_slots / 4 * 3; w_fd = open(W_FILE, O_CREAT | O_TRUNC | O_RDWR, 0644); if (ftruncate(w_fd, w_slots * 16)) abort(); w_map = (uint64_t *)mmap(0, w_slots * 16, PROT_READ | PROT_WRITE, MAP_SHARED, w_fd, 0); if (w_map == MAP_FAILED) { fprintf(stderr, "SETUP: %s\\n", strerror(errno)); return; } for (uint64_t k = 1; k <= w_count; k++) { uint64_t *e = w_find(k); e[0] = k; e[1] = w_mix(k ^ 77); } msync(w_map, w_slots * 16, MS_SYNC); for (uint64_t k = 1; k <= w_count; k += 101) w_find(k)[1] = k; }`,
    `void l_first(void) { uint64_t k = 101 * 5 + 1; t_first(w_find(k)[1] == k && w_find(5)[1] == w_mix(5 ^ 77)); }`,
    `void l_verify(void) { long bad = 0; for (uint64_t k = 1; k <= w_count; k++) { uint64_t *e = w_find(k); if (e[0] != k || e[1] != (k % 101 == 1 ? k : w_mix(k ^ 77))) bad++; } long apart = 0; static uint64_t page[8192]; for (uint64_t at = 0; at < w_slots * 16; at += sizeof page) { ssize_t n = pread(w_fd, page, sizeof page, at); if (n != (ssize_t)sizeof page || memcmp(page, (char *)w_map + at, sizeof page)) apart++; } char why[128] = ""; if (bad || apart) snprintf(why, sizeof why, "%ld entries are not as written, %ld pages of the file are not the map's", bad, apart); t_verified(bad == 0, apart == 0, -1, -1, why); }`,
    `w_go();`,
  ], false),
  // A cellular simulation over `size` MiB: two grids of 32-bit numbers, each step's cell the sum of its own and its four neighbours', round the edges, so that each step's total is five times the last's.
  "c-grid": cTask([
    `uint32_t *g_now, *g_next; long g_rows, g_step = 0; uint32_t g_total; volatile int g_hold = 0, g_held = 0;`,
    `#define G_COLS 4096
uint32_t g_sum(void) { uint32_t s = 0; for (long i = 0; i < g_rows * G_COLS; i++) s += g_now[i]; return s; }`,
    `void *g_run(void *arg) { (void)arg; for (;;) { for (long r = 0; r < g_rows; r++) { uint32_t *up = g_now + (r ? r - 1 : g_rows - 1) * G_COLS, *me = g_now + r * G_COLS, *down = g_now + (r + 1 < g_rows ? r + 1 : 0) * G_COLS, *out = g_next + r * G_COLS; out[0] = me[0] + up[0] + down[0] + me[G_COLS - 1] + me[1]; for (long c = 1; c < G_COLS - 1; c++) out[c] = me[c] + up[c] + down[c] + me[c - 1] + me[c + 1]; out[G_COLS - 1] = me[G_COLS - 1] + up[G_COLS - 1] + down[G_COLS - 1] + me[G_COLS - 2] + me[0]; t_work++; } uint32_t *was = g_now; g_now = g_next; g_next = was; g_total *= 5; g_step++; if (g_hold) { g_held = 1; while (g_hold) t_nap(1); g_held = 0; } } return 0; }`,
    `void g_go(void) { g_rows = t_size * 1048576L / 2 / 4 / G_COLS; long bytes = g_rows * G_COLS * 4L; g_now = (uint32_t *)mmap(0, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); g_next = (uint32_t *)mmap(0, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); uint32_t x = 2463534242u; for (long i = 0; i < g_rows * G_COLS; i++) { x ^= x << 13; x ^= x >> 17; x ^= x << 5; g_now[i] = x; } g_total = g_sum(); pthread_t t; pthread_create(&t, 0, g_run, 0); }`,
    `void l_first(void) { t_first(g_step >= 0 && g_rows > 0); }`,
    `void l_verify(void) { uint64_t from = t_work; for (int i = 0; i < 60 && t_work == from; i++) t_nap(1000); int runs = t_work > from; g_hold = 1; double limit = t_now() + 60000; while (!g_held && t_now() < limit) t_nap(1); int same = g_held && g_sum() == g_total; g_hold = 0; t_verified(same, -1, -1, runs, same ? (runs ? "" : "the simulation does not go on") : "the grid's total is not what its steps make it"); }`,
    `g_go();`,
  ], true),
  // `size` forked children, each its own state and a loop of its own; the parent asks one after another over pipes, and each answer comes with a queued signal the parent counts.
  "c-children": cTask([
    `#include <signal.h>
#include <sys/wait.h>
struct f_child { pid_t pid; int ask, say; uint64_t sent; }; struct f_child *f_all; volatile long f_signals = 0; long f_answers = 0, f_wrong = 0; pthread_mutex_t f_lock = PTHREAD_MUTEX_INITIALIZER;`,
    `void f_on(int s) { (void)s; __atomic_add_fetch(&f_signals, 1, __ATOMIC_SEQ_CST); }`,
    `uint64_t f_next(uint64_t x) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; return x; }`,
    `void f_child_main(long i, int ask, int say, pid_t parent) { uint64_t state = i + 1; static uint64_t held[131072]; for (int k = 0; k < 131072; k++) held[k] = (i + 1) * k; char c; while (read(ask, &c, 1) == 1) { state = f_next(state); int ok = 1; for (int k = 0; k < 131072; k += 97) if (held[k] != (uint64_t)(i + 1) * k) ok = 0; uint64_t back = ok ? state : 0; union sigval v; v.sival_int = 0; while (sigqueue(parent, SIGRTMIN + 3, v)) t_nap(1); if (write(say, &back, 8) != 8) break; } _exit(0); }`,
    `int f_ask(long i) { struct f_child *k = f_all + i; uint64_t back = 0; char c = '.'; if (write(k->ask, &c, 1) != 1) return 0; char *p = (char *)&back; for (int n = 0; n < 8;) { ssize_t got = read(k->say, p + n, 8 - n); if (got < 0 && errno == EINTR) continue; if (got <= 0) return 0; n += got; } k->sent = f_next(k->sent); f_answers++; t_work++; return back == k->sent; }`,
    `void *f_drive(void *arg) { (void)arg; for (long i = 0;; i = (i + 1) % t_size) { pthread_mutex_lock(&f_lock); if (!f_ask(i)) f_wrong++; pthread_mutex_unlock(&f_lock); t_nap(1); } return 0; }`,
    `void f_go(void) { struct sigaction a; memset(&a, 0, sizeof a); a.sa_handler = f_on; a.sa_flags = SA_RESTART; sigaction(SIGRTMIN + 3, &a, 0); signal(SIGPIPE, SIG_IGN); f_all = (struct f_child *)calloc(t_size, sizeof *f_all); pid_t me = getpid(); for (long i = 0; i < t_size; i++) { int a1[2], s1[2]; if (pipe(a1) || pipe(s1)) abort(); pid_t pid = fork(); if (pid == 0) { close(a1[1]); close(s1[0]); f_child_main(i, a1[0], s1[1], me); } close(a1[0]); close(s1[1]); f_all[i].pid = pid; f_all[i].ask = a1[1]; f_all[i].say = s1[0]; f_all[i].sent = i + 1; } pthread_t t; pthread_create(&t, 0, f_drive, 0); }`,
    `void l_first(void) { pthread_mutex_lock(&f_lock); int ok = f_ask(0); pthread_mutex_unlock(&f_lock); t_first(ok); }`,
    `void l_verify(void) { uint64_t from = t_work; for (int i = 0; i < 60 && t_work == from; i++) t_nap(1000); int runs = t_work > from; pthread_mutex_lock(&f_lock); long gone = 0, wrong = f_wrong; for (long i = 0; i < t_size; i++) { if (waitpid(f_all[i].pid, 0, WNOHANG)) gone++; else if (!f_ask(i)) wrong++; } t_nap(200); long lost = f_answers - f_signals; pthread_mutex_unlock(&f_lock); char why[160] = ""; if (gone || wrong || lost || !runs) snprintf(why, sizeof why, "%ld children are gone, %ld answers wrong, %ld of %ld signals not come%s", gone, wrong, lost, f_answers, runs ? "" : ", none is asked any more"); t_verified(gone == 0 && wrong == 0 && lost == 0, -1, -1, runs, why); }`,
    `f_go();`,
  ], true),
};
