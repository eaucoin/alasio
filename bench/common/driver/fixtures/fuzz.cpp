// The interpreter in C++ of the random system programs (../fuzz.ts says what each step does), a cell between two "//---" lines.
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <fcntl.h>
#include <spawn.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
extern char **environ;
struct ZFile { int fd; std::string path; }; struct ZChild { pid_t pid; int in, out; };
struct ZThread { std::mutex lock; std::condition_variable ready; bool go = false; uint32_t said = 0; std::thread thread; };
struct ZState { std::map<int, std::vector<uint32_t>> blocks; std::map<int, ZFile> files; std::map<int, ZChild> children; std::map<int, std::unique_ptr<ZThread>> threads; int queues[4][2]; std::vector<std::array<long, 4>> steps; std::atomic<int> count{0}, fired{0}; std::atomic<bool> stopping{false}, ended{false}; uint32_t acc = 2166136261u; std::string failure; };
ZState *z = new ZState; volatile std::sig_atomic_t z_one = 0, z_two = 0; const std::string z_dir = "@WORKSPACE@/fuzz-cpp";
//---
uint32_t zFold(uint32_t h, uint32_t w) { return (h ^ w) * 16777619u; }
//---
uint32_t zWord(uint32_t tag, uint32_t i) { return tag * 2654435761u + i * 40503u; }
//---
std::string zRun(uint32_t tag, int n) { std::string s(n, 0); for (int i = 0; i < n; i++) s[i] = char((zWord(tag, i) >> 11) & 255); return s; }
//---
uint32_t zBytes(const std::string &s) { uint32_t h = 2166136261u; for (unsigned char c : s) h = zFold(h, c); return h; }
//---
uint32_t zDigest(const std::vector<uint32_t> &b) { uint32_t h = 2166136261u; for (size_t p = 0; p < b.size(); p += 1024) { uint32_t d = 2166136261u; for (size_t i = p; i < p + 1024; i++) d = zFold(d, b[i]); h = zFold(h, d); } return h; }
//---
void zNeed(bool ok, const std::string &what) { if (!ok) throw std::runtime_error(what + ": " + std::strerror(errno)); }
//---
std::string zExactly(int fd, int n) { std::string s(n, 0); for (int got = 0; got < n;) { ssize_t k = read(fd, &s[got], n - got); if (k < 0 && errno == EINTR) continue; zNeed(k > 0, "a read ended early"); got += k; } return s; }
//---
void zAll(int fd, const std::string &s) { for (size_t put = 0; put < s.size();) { ssize_t k = write(fd, s.data() + put, s.size() - put); if (k < 0 && errno == EINTR) continue; zNeed(k > 0, "a write"); put += k; } }
//---
uint32_t zLine(int fd) { std::string s; for (;;) { std::string c = zExactly(fd, 1); if (c == "\n") return uint32_t(std::stoul(s)); s += c; } }
//---
uint32_t zJoin(ZThread &t) { { std::lock_guard<std::mutex> hold(t.lock); t.go = true; } t.ready.notify_one(); t.thread.join(); return t.said; }
//---
void zTake(int code, int a, int b, uint32_t c) {
  switch (code) {
  case 0: { std::vector<uint32_t> block(b * 1024); for (int p = 0; p < b; p++) for (int i = 0; i < 1024; i++) block[p * 1024 + i] = zWord(c + p, i); z->blocks.emplace(a, std::move(block)); break; }
  case 1: for (int i = 0; i < 1024; i++) z->blocks.at(a)[b * 1024 + i] = zWord(c, i); break;
  case 2: z->blocks.erase(a); break;
  case 3: { std::string path = (b ? z_dir : std::string("/tmp/fuzz-cpp")) + "/" + std::to_string(a); int fd = open(path.c_str(), O_CREAT | O_TRUNC | O_RDWR | O_CLOEXEC, 0644); zNeed(fd >= 0, "open"); z->files[a] = ZFile{fd, path}; break; }
  case 4: { ZFile &f = z->files.at(a); struct stat st; zNeed(fstat(f.fd, &st) == 0, "fstat"); std::string s = zRun(c, b); zNeed(pwrite(f.fd, s.data(), b, st.st_size) == b, "an append"); break; }
  case 5: z->acc = zFold(z->acc, zBytes(zExactly(z->files.at(a).fd, b))); break;
  case 6: zNeed(lseek(z->files.at(a).fd, b, SEEK_SET) == b, "lseek"); break;
  case 7: zNeed(std::filesystem::remove(z->files.at(a).path), "remove"); break;
  case 8: zAll(z->queues[a][1], zRun(c, b)); break;
  case 9: z->acc = zFold(z->acc, zBytes(zExactly(z->queues[a][0], b))); break;
  case 10: { int to[2], from[2]; zNeed(pipe2(to, O_CLOEXEC) == 0 && pipe2(from, O_CLOEXEC) == 0, "pipe"); posix_spawn_file_actions_t act; posix_spawn_file_actions_init(&act); posix_spawn_file_actions_adddup2(&act, to[0], 0); posix_spawn_file_actions_adddup2(&act, from[1], 1); char name[] = "cat"; char *args[] = {name, nullptr}; pid_t pid; int bad = posix_spawnp(&pid, "cat", &act, nullptr, args, environ); posix_spawn_file_actions_destroy(&act); close(to[0]); close(from[1]); errno = bad; zNeed(bad == 0, "posix_spawnp"); z->children[a] = ZChild{pid, to[1], from[0]}; break; }
  case 11: zAll(z->children.at(a).in, std::to_string(c) + "\n"); break;
  case 12: z->acc = zFold(z->acc, zLine(z->children.at(a).out)); break;
  case 13: { ZChild k = z->children.at(a); int st = 0; kill(k.pid, SIGKILL); while (waitpid(k.pid, &st, 0) < 0 && errno == EINTR) { } zNeed(WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL, "a killed child ended otherwise"); close(k.in); close(k.out); z->children.erase(a); break; }
  case 14: { auto t = std::make_unique<ZThread>(); ZThread *p = t.get(); p->thread = std::thread([p, c] { uint32_t h = 2166136261u; for (uint32_t i = 0; i < 5000; i++) h = zFold(h, c + i); std::unique_lock<std::mutex> hold(p->lock); p->said = h; p->ready.wait(hold, [p] { return p->go; }); }); z->threads.emplace(a, std::move(t)); break; }
  case 15: z->acc = zFold(z->acc, zJoin(*z->threads.at(a))); z->threads.erase(a); break;
  case 16: std::thread([b] { std::this_thread::sleep_for(std::chrono::milliseconds(b)); z->fired++; }).detach(); break;
  case 17: std::raise(a ? SIGUSR2 : SIGUSR1); break;
  default: throw std::runtime_error("no step " + std::to_string(code));
  }
}
//---
void zGo() { std::signal(SIGUSR1, [](int) { z_one = z_one + 1; }); std::signal(SIGUSR2, [](int) { z_two = z_two + 1; }); std::signal(SIGPIPE, SIG_IGN); std::filesystem::create_directories(z_dir); std::filesystem::create_directories("/tmp/fuzz-cpp"); for (int i = 0; i < 2; i++) zNeed(pipe2(z->queues[i], O_CLOEXEC) == 0, "pipe"); sockaddr_in at{}; at.sin_family = AF_INET; at.sin_addr.s_addr = htonl(INADDR_LOOPBACK); socklen_t len = sizeof at; int l = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0); zNeed(bind(l, (sockaddr *)&at, sizeof at) == 0 && listen(l, 4) == 0 && getsockname(l, (sockaddr *)&at, &len) == 0, "listen"); for (int i = 2; i < 4; i++) { z->queues[i][1] = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0); zNeed(connect(z->queues[i][1], (sockaddr *)&at, sizeof at) == 0, "connect"); z->queues[i][0] = accept4(l, nullptr, nullptr, SOCK_CLOEXEC); } close(l); std::ifstream in("@WORKSPACE@/cpp.steps"); std::array<long, 4> s; while (in >> s[0] >> s[1] >> s[2] >> s[3]) z->steps.push_back(s); std::thread([] { while (!std::filesystem::exists("@WORKSPACE@/go")) std::this_thread::sleep_for(std::chrono::milliseconds(1)); try { while (z->count < int(z->steps.size()) && !z->stopping) { auto &s = z->steps[z->count]; zTake(int(s[0]), int(s[1]), int(s[2]), uint32_t(s[3])); z->count++; std::this_thread::sleep_for(std::chrono::milliseconds(4)); } } catch (const std::exception &e) { z->failure = "step " + std::to_string(z->count) + ": " + e.what(); } z->ended = true; }).detach(); std::cout << "BENCH:{\"steps\":" << z->steps.size() << "}" << std::endl; }
//---
void zHalt() { z->stopping = true; for (int i = 0; i < 60000 && !z->ended; i++) std::this_thread::sleep_for(std::chrono::milliseconds(1)); std::cout << "BENCH:{\"count\":" << z->count << ",\"ended\":" << (z->ended ? "true" : "false") << ",\"failure\":\"" << z->failure << "\"}" << std::endl; }
//---
void zStop(std::array<int, 4> held) { std::ostringstream o; auto say = [&](const std::string &k, const std::string &v) { o << "\"" << k << "\":\"" << v << "\","; }; try { for (auto &[id, b] : z->blocks) say("block " + std::to_string(id), std::to_string(zDigest(b))); for (auto &[id, f] : z->files) { struct stat st; fstat(f.fd, &st); long at = lseek(f.fd, 0, SEEK_CUR); std::string all(st.st_size, 0); zNeed(pread(f.fd, &all[0], all.size(), 0) == ssize_t(all.size()), "a file's reading"); std::string n = "file " + std::to_string(id); say(n, std::to_string(zBytes(all))); say(n + " rest", std::to_string(zBytes(all.substr(at)))); say(n + " named", std::filesystem::exists(f.path) ? "1" : "0"); } for (int i = 0; i < 4; i++) if (held[i]) say("queue " + std::to_string(i), std::to_string(zBytes(zExactly(z->queues[i][0], held[i])))); for (auto &[id, k] : z->children) { close(k.in); std::string all; char c; ssize_t n; while ((n = read(k.out, &c, 1)) == 1 || (n < 0 && errno == EINTR)) if (n == 1) all += c; std::istringstream lines(all); uint32_t h = 2166136261u; unsigned long v; while (lines >> v) h = zFold(h, uint32_t(v)); int st; waitpid(k.pid, &st, 0); say("child " + std::to_string(id), std::to_string(h)); } for (auto &[id, t] : z->threads) say("thread " + std::to_string(id), std::to_string(zJoin(*t))); z->threads.clear(); std::this_thread::sleep_for(std::chrono::seconds(2)); } catch (const std::exception &e) { if (z->failure.empty()) z->failure = std::string("reading back: ") + e.what(); } say("acc", std::to_string(z->acc)); say("timers", std::to_string(z->fired)); std::cout << "BENCH:{\"said\":{" << o.str() << "\"signals\":\"" << int(z_one) << " " << int(z_two) << "\"},\"failure\":\"" << z->failure << "\"}" << std::endl; }
//---
zGo();
