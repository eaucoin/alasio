// Arms one-shot POSIX timers 1 ms apart, each of which sends one queued real-time signal, and
// counts what arrives. Prints how many of them fired once all are due. timers <count>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
static volatile sig_atomic_t fired;
static void on(int signal) { (void)signal; fired++; }
int main(int argc, char **argv) {
  int count = argc > 1 ? atoi(argv[1]) : 2000;
  struct sigaction action; memset(&action, 0, sizeof action); action.sa_handler = on; sigaction(SIGRTMIN + 5, &action, NULL);
  struct sigevent event; memset(&event, 0, sizeof event); event.sigev_notify = SIGEV_SIGNAL; event.sigev_signo = SIGRTMIN + 5;
  for (int i = 0; i < count; i++) {
    timer_t timer; struct itimerspec at; memset(&at, 0, sizeof at); at.it_value.tv_sec = 1 + i / 1000; at.it_value.tv_nsec = (long)(i % 1000) * 1000000 + 1;
    if (timer_create(CLOCK_MONOTONIC, &event, &timer) != 0 || timer_settime(timer, 0, &at, NULL) != 0) { perror("timer"); return 1; }
  }
  // CLOCK_MONOTONIC is what a restored process is given back; the wait is by naps, as signals cut them short.
  struct timespec now, end; clock_gettime(CLOCK_MONOTONIC, &end); end.tv_sec += 3 + count / 1000;
  do { usleep(20000); clock_gettime(CLOCK_MONOTONIC, &now); } while (now.tv_sec < end.tv_sec);
  printf("%d of %d timers fired\n", (int)fired, count); fflush(stdout); return fired == count ? 0 : 2;
}
