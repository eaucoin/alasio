// Starts threads that count, each on a page of its own, and once asked by SIGUSR1 says whether every one still does. threads <count>
#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <unistd.h>
static volatile sig_atomic_t asked; static volatile long *pages; static int count;
static void on(int signal) { (void)signal; asked = 1; }
static void *work(void *at) { long i = (long)at; for (;;) { pages[i * 512]++; usleep(200000); } return NULL; }
int main(int argc, char **argv) {
  count = argc > 1 ? atoi(argv[1]) : 4000; signal(SIGUSR1, on);
  pages = mmap(NULL, (size_t)count * 4096, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  pthread_attr_t small; pthread_attr_init(&small); pthread_attr_setstacksize(&small, 65536);
  for (long i = 0; i < count; i++) { pthread_t thread; if (pthread_create(&thread, &small, work, (void *)i) != 0) { fprintf(stderr, "thread %ld not started\n", i); return 1; } }
  printf("started\n"); fflush(stdout); while (!asked) pause();
  long *was = calloc(count, sizeof *was); for (int i = 0; i < count; i++) was[i] = pages[(long)i * 512];
  for (int nap = 0; nap < 40; nap++) usleep(200000);
  int going = 0; for (int i = 0; i < count; i++) going += pages[(long)i * 512] > was[i];
  printf("%d of %d threads go on\n", going, count); fflush(stdout); return 0;
}
