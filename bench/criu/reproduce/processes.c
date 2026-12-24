// Starts children that each hold one end of a pipe of their own, as a program that runs many commands
// does, and once asked by SIGUSR1 has every one answer. processes <count>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <unistd.h>
static volatile sig_atomic_t asked;
static void on(int signal) { (void)signal; asked = 1; }
int main(int argc, char **argv) {
  int count = argc > 1 ? atoi(argv[1]) : 1000; struct rlimit files = {65536, 65536}; setrlimit(RLIMIT_NOFILE, &files);
  int (*down)[2] = calloc(count, sizeof *down), (*up)[2] = calloc(count, sizeof *up); signal(SIGUSR1, on);
  for (int i = 0; i < count; i++) {
    if (pipe(down[i]) != 0 || pipe(up[i]) != 0) { perror("pipe"); return 1; }
    pid_t child = fork(); if (child < 0) { perror("fork"); return 1; }
    if (child == 0) { char byte; while (read(down[i][0], &byte, 1) == 1) if (write(up[i][1], &byte, 1) != 1) _exit(1); _exit(0); }
  }
  printf("started\n"); fflush(stdout); while (!asked) pause();
  int right = 0; for (int i = 0; i < count; i++) { char byte = (char)i, back = 0; right += write(down[i][1], &byte, 1) == 1 && read(up[i][0], &back, 1) == 1 && back == byte; }
  printf("%d of %d children answered\n", right, count); fflush(stdout); kill(0, SIGTERM); return 0;
}
