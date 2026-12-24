// The interpreter in C of the random system programs (../fuzz.ts says what each step does), a cell between two "//---" lines.
#define _GNU_SOURCE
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
#include <arpa/inet.h>
#include <signal.h>
#include <semaphore.h>
#include <sys/wait.h>
#include <sys/stat.h>
#include <sys/eventfd.h>
struct z_block { int id, pages; unsigned char *at, *gone; }; struct z_file { int id, fd; char path[300]; };
struct z_child { int id, in, out; pid_t pid; }; struct z_thread { int id; uint32_t c, said; sem_t go; pthread_t t; }; struct z_copy { int id, ask, say; pid_t pid; };
struct z_block z_blocks[64]; struct z_file z_files[32]; struct z_child z_children[8]; struct z_thread z_threads[24]; struct z_copy z_copies[8];
int (*z_steps)[4]; int z_total = 0; volatile int z_count = 0, z_stopping = 0, z_ended = 0; uint32_t z_acc = 2166136261u; volatile int z_fired = 0, z_signals[2]; int z_queues[4][2]; int z_events = -1; char z_failure[400] = ""; const char *z_dir = "@WORKSPACE@/fuzz-c";
//---
void t_nap(double ms) { struct timespec t; t.tv_sec = (time_t)(ms / 1e3); t.tv_nsec = (long)((ms - t.tv_sec * 1e3) * 1e6); while (nanosleep(&t, &t) && errno == EINTR) ; }
//---
uint32_t z_fold(uint32_t h, uint32_t w) { return (h ^ w) * 16777619u; }
//---
uint32_t z_word(uint32_t tag, uint32_t i) { return tag * 2654435761u + i * 40503u; }
//---
void z_fail(const char *what) { if (!*z_failure) snprintf(z_failure, sizeof z_failure, "step %d: %s: %s", z_count, what, strerror(errno)); }
//---
void z_run_of(uint32_t tag, unsigned char *to, int n) { for (int i = 0; i < n; i++) to[i] = (z_word(tag, i) >> 11) & 255; }
//---
void z_stamp(unsigned char *page, uint32_t tag) { uint32_t *w = (uint32_t *)page; for (int i = 0; i < 1024; i++) w[i] = z_word(tag, i); }
//---
uint32_t z_bytes(const unsigned char *p, long n) { uint32_t h = 2166136261u; for (long i = 0; i < n; i++) h = z_fold(h, p[i]); return h; }
//---
uint32_t z_digest(struct z_block *b) { uint32_t h = 2166136261u; for (int p = 0; p < b->pages; p++) { if (b->gone[p]) { h = z_fold(h, 0); continue; } uint32_t *w = (uint32_t *)(b->at + p * 4096l), d = 2166136261u; for (int i = 0; i < 1024; i++) d = z_fold(d, w[i]); h = z_fold(h, d); } return h; }
//---
int z_exactly(int fd, unsigned char *to, int n) { for (int got = 0; got < n;) { ssize_t k = read(fd, to + got, n - got); if (k < 0 && errno == EINTR) continue; if (k <= 0) { z_fail("a read ended early"); return 0; } got += k; } return 1; }
//---
int z_all(int fd, const unsigned char *from, int n) { for (int put = 0; put < n;) { ssize_t k = write(fd, from + put, n - put); if (k < 0 && errno == EINTR) continue; if (k <= 0) { z_fail("a write"); return 0; } put += k; } return 1; }
//---
uint32_t z_line(int fd) { uint32_t v = 0; unsigned char c; while (z_exactly(fd, &c, 1) && c != '\n') v = v * 10 + (c - '0'); return v; }
//---
void z_on_signal(int s) { __atomic_add_fetch(&z_signals[s == SIGUSR2], 1, __ATOMIC_SEQ_CST); }
//---
void z_on_timer(int s) { (void)s; __atomic_add_fetch(&z_fired, 1, __ATOMIC_SEQ_CST); }
//---
void *z_thread_main(void *arg) { struct z_thread *t = (struct z_thread *)arg; uint32_t h = 2166136261u; for (uint32_t i = 0; i < 5000; i++) h = z_fold(h, t->c + i); t->said = h; while (sem_wait(&t->go)) ; return 0; }
//---
uint32_t z_join(struct z_thread *t) { sem_post(&t->go); if (pthread_join(t->t, 0)) z_fail("a join"); sem_destroy(&t->go); t->id = 0; return t->said; }
//---
uint32_t z_ask_copy(struct z_copy *c) { unsigned char dot = '.'; z_all(c->ask, &dot, 1); uint32_t v = z_line(c->say); int st = 1; while (waitpid(c->pid, &st, 0) < 0 && errno == EINTR) ; if (st) z_fail("a copy did not end well"); close(c->ask); close(c->say); c->id = 0; return v; }
//---
#define Z_FIND(all, want) ({ int z_i = 0, z_n = sizeof all / sizeof *all; while (z_i < z_n && all[z_i].id != (want)) z_i++; if (z_i == z_n) { z_fail("the interpreter holds no such thing"); z_i = 0; } all + z_i; })
void z_take(int code, int a, int b, uint32_t c) {
  static unsigned char buf[70000];
  if (code == 0) { struct z_block *k = Z_FIND(z_blocks, 0); k->at = (unsigned char *)mmap(0, b * 4096l, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0); if (k->at == MAP_FAILED) { z_fail("mmap"); return; } k->id = a; k->pages = b; k->gone = (unsigned char *)calloc(b, 1); for (int i = 0; i < b; i++) z_stamp(k->at + i * 4096l, c + i); }
  else if (code == 1) z_stamp(Z_FIND(z_blocks, a)->at + b * 4096l, c);
  else if (code == 2) { struct z_block *k = Z_FIND(z_blocks, a); for (int i = 0; i < k->pages; i++) if (!k->gone[i]) munmap(k->at + i * 4096l, 4096); free(k->gone); k->id = 0; }
  else if (code == 3) { struct z_file *f = Z_FIND(z_files, 0); f->id = a; snprintf(f->path, sizeof f->path, "%s/%d", b ? z_dir : "/tmp/fuzz-c", a); f->fd = open(f->path, O_CREAT | O_TRUNC | O_RDWR, 0644); if (f->fd < 0) z_fail("open"); }
  else if (code == 4) { struct z_file *f = Z_FIND(z_files, a); struct stat st; z_run_of(c, buf, b); if (fstat(f->fd, &st) || pwrite(f->fd, buf, b, st.st_size) != b) z_fail("an append"); }
  else if (code == 5) { if (z_exactly(Z_FIND(z_files, a)->fd, buf, b)) z_acc = z_fold(z_acc, z_bytes(buf, b)); }
  else if (code == 6) { if (lseek(Z_FIND(z_files, a)->fd, b, SEEK_SET) != b) z_fail("lseek"); }
  else if (code == 7) { if (unlink(Z_FIND(z_files, a)->path)) z_fail("unlink"); }
  else if (code == 8) { z_run_of(c, buf, b); z_all(z_queues[a][1], buf, b); }
  else if (code == 9) { if (z_exactly(z_queues[a][0], buf, b)) z_acc = z_fold(z_acc, z_bytes(buf, b)); }
  else if (code == 10) { struct z_child *k = Z_FIND(z_children, 0); int to[2], from[2]; if (pipe2(to, O_CLOEXEC) || pipe2(from, O_CLOEXEC)) { z_fail("pipe"); return; } pid_t pid = fork(); if (pid == 0) { dup2(to[0], 0); dup2(from[1], 1); execlp("cat", "cat", (char *)0); _exit(127); } if (pid < 0) z_fail("fork"); close(to[0]); close(from[1]); k->id = a; k->pid = pid; k->in = to[1]; k->out = from[0]; }
  else if (code == 11) { char line[32]; int n = snprintf(line, sizeof line, "%u\n", c); z_all(Z_FIND(z_children, a)->in, (unsigned char *)line, n); }
  else if (code == 12) z_acc = z_fold(z_acc, z_line(Z_FIND(z_children, a)->out));
  else if (code == 13) { struct z_child *k = Z_FIND(z_children, a); int st = 0; kill(k->pid, SIGKILL); while (waitpid(k->pid, &st, 0) < 0 && errno == EINTR) ; if (!WIFSIGNALED(st) || WTERMSIG(st) != SIGKILL) z_fail("a killed child ended otherwise"); close(k->in); close(k->out); k->id = 0; }
  else if (code == 14) { struct z_thread *t = Z_FIND(z_threads, 0); t->id = a; t->c = c; sem_init(&t->go, 0, 0); if (pthread_create(&t->t, 0, z_thread_main, t)) z_fail("pthread_create"); }
  else if (code == 15) z_acc = z_fold(z_acc, z_join(Z_FIND(z_threads, a)));
  else if (code == 16) { timer_t t; struct sigevent e; struct itimerspec at; memset(&e, 0, sizeof e); memset(&at, 0, sizeof at); e.sigev_notify = SIGEV_SIGNAL; e.sigev_signo = SIGRTMIN + 5; at.it_value.tv_sec = b / 1000; at.it_value.tv_nsec = b % 1000 * 1000000l; if (timer_create(CLOCK_MONOTONIC, &e, &t) || timer_settime(t, 0, &at, 0)) z_fail("a timer"); }
  else if (code == 17) pthread_kill(pthread_self(), a ? SIGUSR2 : SIGUSR1);
  else if (code == 18) { struct z_copy *k = Z_FIND(z_copies, 0); struct z_block *of = Z_FIND(z_blocks, b); int ask[2], say[2]; if (pipe2(ask, O_CLOEXEC) || pipe2(say, O_CLOEXEC)) { z_fail("pipe"); return; } pid_t pid = fork(); if (pid == 0) { unsigned char dot; while (read(ask[0], &dot, 1) < 0 && errno == EINTR) ; char line[32]; uint32_t v = z_digest(of); int n = 31; line[n--] = '\n'; do { line[n--] = '0' + v % 10; v /= 10; } while (v); if (write(say[1], line + n + 1, 31 - n) < 0) _exit(1); _exit(0); } if (pid < 0) z_fail("fork"); close(ask[0]); close(say[1]); k->id = a; k->pid = pid; k->ask = ask[1]; k->say = say[0]; }
  else if (code == 19) z_acc = z_fold(z_acc, z_ask_copy(Z_FIND(z_copies, a)));
  else if (code == 20) { if (mprotect(Z_FIND(z_blocks, a)->at + b * 4096l, 4096, PROT_READ)) z_fail("mprotect"); }
  else if (code == 21) { struct z_block *k = Z_FIND(z_blocks, a); if (munmap(k->at + b * 4096l, 4096)) z_fail("munmap"); k->gone[b] = 1; }
  else if (code == 22) { uint64_t n = b; if (write(z_events, &n, 8) != 8) z_fail("an eventfd"); }
}
//---
void *z_run(void *arg) { (void)arg; while (access("@WORKSPACE@/go", F_OK)) t_nap(1); while (z_count < z_total && !z_stopping && !*z_failure) { int *s = z_steps[z_count]; z_take(s[0], s[1], s[2], (uint32_t)s[3]); if (*z_failure) break; z_count++; t_nap(4); } z_ended = 1; return 0; }
//---
void z_go(void) { struct sigaction s; memset(&s, 0, sizeof s); s.sa_flags = SA_RESTART; s.sa_handler = z_on_signal; sigaction(SIGUSR1, &s, 0); sigaction(SIGUSR2, &s, 0); s.sa_handler = z_on_timer; sigaction(SIGRTMIN + 5, &s, 0); signal(SIGPIPE, SIG_IGN); mkdir(z_dir, 0755); mkdir("/tmp/fuzz-c", 0755); z_events = eventfd(0, EFD_CLOEXEC); for (int i = 0; i < 2; i++) if (pipe2(z_queues[i], O_CLOEXEC)) z_fail("pipe"); struct sockaddr_in at; memset(&at, 0, sizeof at); at.sin_family = AF_INET; at.sin_addr.s_addr = htonl(INADDR_LOOPBACK); socklen_t len = sizeof at; int l = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0); if (bind(l, (struct sockaddr *)&at, sizeof at) || listen(l, 4) || getsockname(l, (struct sockaddr *)&at, &len)) z_fail("listen"); for (int i = 2; i < 4; i++) { z_queues[i][1] = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0); if (connect(z_queues[i][1], (struct sockaddr *)&at, sizeof at)) z_fail("connect"); z_queues[i][0] = accept4(l, 0, 0, SOCK_CLOEXEC); } close(l); z_steps = (int (*)[4])calloc(@STEPS@, sizeof *z_steps); FILE *f = fopen("@WORKSPACE@/c.steps", "r"); while (f && z_total < @STEPS@ && fscanf(f, "%d %d %d %d", z_steps[z_total], z_steps[z_total] + 1, z_steps[z_total] + 2, z_steps[z_total] + 3) == 4) z_total++; if (f) fclose(f); pthread_t t; pthread_create(&t, 0, z_run, 0); printf("BENCH:{\"steps\":%d}\n", z_total); fflush(stdout); }
//---
void z_halt(void) { z_stopping = 1; for (int i = 0; i < 60000 && !z_ended; i++) t_nap(1); printf("BENCH:{\"count\":%d,\"ended\":%s,\"failure\":\"%s\"}\n", z_count, z_ended ? "true" : "false", z_failure); fflush(stdout); }
//---
void z_stop(int q0, int q1, int q2, int q3) { static unsigned char buf[200000]; int held[4] = { q0, q1, q2, q3 }; printf("BENCH:{\"said\":{"); for (int i = 0; i < 64; i++) if (z_blocks[i].id) printf("\"block %d\":\"%u\",", z_blocks[i].id, z_digest(z_blocks + i)); for (int i = 0; i < 32; i++) if (z_files[i].id) { struct z_file *f = z_files + i; struct stat st; fstat(f->fd, &st); long at = lseek(f->fd, 0, SEEK_CUR); if (st.st_size > (long)sizeof buf || pread(f->fd, buf, st.st_size, 0) != st.st_size) z_fail("a file's reading"); printf("\"file %d\":\"%u\",\"file %d rest\":\"%u\",\"file %d named\":\"%d\",", f->id, z_bytes(buf, st.st_size), f->id, z_bytes(buf + at, st.st_size - at), f->id, !access(f->path, F_OK)); } for (int i = 0; i < 4; i++) if (held[i] && z_exactly(z_queues[i][0], buf, held[i])) printf("\"queue %d\":\"%u\",", i, z_bytes(buf, held[i])); for (int i = 0; i < 8; i++) if (z_copies[i].id) { int id = z_copies[i].id; printf("\"copy %d\":\"%u\",", id, z_ask_copy(z_copies + i)); } for (int i = 0; i < 8; i++) if (z_children[i].id) { close(z_children[i].in); uint32_t h = 2166136261u, v = 0; unsigned char c; ssize_t k; while ((k = read(z_children[i].out, &c, 1)) == 1 || (k < 0 && errno == EINTR)) { if (k < 0) continue; if (c == '\n') { h = z_fold(h, v); v = 0; } else v = v * 10 + (c - '0'); } int st; waitpid(z_children[i].pid, &st, 0); printf("\"child %d\":\"%u\",", z_children[i].id, h); } for (int i = 0; i < 24; i++) if (z_threads[i].id) { int id = z_threads[i].id; printf("\"thread %d\":\"%u\",", id, z_join(z_threads + i)); } t_nap(2000); uint64_t events = 0; fcntl(z_events, F_SETFL, O_NONBLOCK); if (read(z_events, &events, 8) == 8) printf("\"events\":\"%llu\",", (unsigned long long)events); printf("\"acc\":\"%u\",\"timers\":\"%d\",\"signals\":\"%d %d\"},\"failure\":\"%s\"}\n", z_acc, z_fired, z_signals[0], z_signals[1], z_failure); fflush(stdout); }
//---
z_go();
