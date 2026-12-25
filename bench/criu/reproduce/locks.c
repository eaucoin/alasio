// Whether a process still holds its record lock, as SQLite holds its own, once saved and restored: takes one, waits `seconds`,
// then has a child ask for it. With a third argument the file is mapped too, as SQLite maps the index of its
// write-ahead log: CRIU puts the locks back (cr-restore.c, prepare_file_locks), and its restorer then closes the descriptor it
// mapped the file by (pie/restorer.c), and closing any descriptor of a file drops a process's locks on it.
// Says "1 of 1 locks held" or "0 of 1".
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

static struct flock whole(short type) { return (struct flock){.l_type = type, .l_whence = SEEK_SET, .l_start = 120, .l_len = 1}; }

int main(int argc, char **argv) {
  const char *path = argv[1];
  int file = open(path, O_RDWR | O_CREAT, 0600);
  struct flock lock = whole(F_WRLCK);
  if (argc < 3 || file < 0 || write(file, "x", 1) != 1 || fcntl(file, F_SETLK, &lock) != 0) { perror("lock"); return 1; }
  if (argc > 3 && mmap(NULL, 1, PROT_READ | PROT_WRITE, MAP_SHARED, file, 0) == MAP_FAILED) { perror("mmap"); return 1; }
  for (int i = atoi(argv[2]) * 10; i > 0; i--) usleep(100000);
  pid_t child = fork();
  if (child == 0) {
    int own = open(path, O_RDWR);
    struct flock asked = whole(F_WRLCK);
    _exit(fcntl(own, F_SETLK, &asked) == 0 ? 0 : 1);
  }
  int status = 0;
  waitpid(child, &status, 0);
  printf("%d of 1 locks held\n", WEXITSTATUS(status) == 1 ? 1 : 0);
  return 0;
}
