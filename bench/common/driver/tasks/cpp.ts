/** The C++ tasks: an order book of the standard containers, small objects by the million, and a pool of threads. */
import { cTask } from "./c-common.ts";
import type { Task } from "./task.ts";

const STANDARD = `#include <map>
#include <list>
#include <unordered_map>
#include <vector>
#include <string>
#include <memory>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <deque>
#include <atomic>
#include <algorithm>`;
const MIX = `uint64_t c_mix(uint64_t x) { x ^= x >> 30; x *= 0xbf58476d1ce4e5b9ull; x ^= x >> 27; x *= 0x94d049bb133111ebull; return x ^ (x >> 31); }`;

export const CPP_TASKS: Readonly<Record<string, Task>> = {
  // `size` thousand orders resting at their prices, in the order they came, each found by its number too, after as many again came and went.
  "cpp-order-book": cTask([
    STANDARD,
    MIX,
    `struct Order { uint64_t id; uint32_t quantity; int64_t price; std::string trader; };`,
    `struct Book { std::map<int64_t, std::list<Order>> levels; std::unordered_map<uint64_t, std::list<Order>::iterator> by_id; };`,
    `Book book; uint64_t b_digest = 0; uint64_t b_next = 1;`,
    `void b_add() { uint64_t id = b_next++; uint64_t r = c_mix(id); int64_t price = 100000 + (int64_t)(r % 4000) - 2000; auto &level = book.levels[price]; level.push_back(Order{id, (uint32_t)(r >> 40) % 1000 + 1, price, "trader-" + std::to_string(r % 5000)}); book.by_id[id] = std::prev(level.end()); }`,
    `bool b_cancel(uint64_t id) { auto at = book.by_id.find(id); if (at == book.by_id.end()) return false; auto level = book.levels.find(at->second->price); level->second.erase(at->second); if (level->second.empty()) book.levels.erase(level); book.by_id.erase(at); return true; }`,
    `uint64_t b_whole() { uint64_t h = 1; uint64_t n = 0; for (auto &level : book.levels) for (auto &o : level.second) { h = h * 31 + c_mix(o.id ^ o.quantity) + (uint64_t)o.price + o.trader.size() + (unsigned char)o.trader.back(); auto at = book.by_id.find(o.id); if (at == book.by_id.end() || &*at->second != &o || o.price != level.first) return 0; n++; } return n == book.by_id.size() ? h : 0; }`,
    `void b_go() { for (long i = 0; i < t_size * 1000; i++) b_add(); for (long i = 0; i < t_size * 1000; i++) { b_add(); b_cancel(1 + c_mix(i) % (b_next - 1)) || b_cancel(b_next - 1); } b_digest = b_whole(); }`,
    `void l_first(void) { t_first(!book.levels.empty() && book.levels.begin()->first < book.levels.rbegin()->first); }`,
    `void l_verify(void) { bool same = b_digest != 0 && b_whole() == b_digest; if (same) { b_add(); same = b_cancel(b_next - 1); b_next--; } t_verified(same, -1, -1, -1, same ? "" : "the book is not as it was left"); }`,
    `b_go();`,
  ], false, "cpp"),
  // About `size` MiB of objects of a hundred bytes or so, each owning a name and pointing at the next of its kind.
  "cpp-objects": cTask([
    STANDARD,
    MIX,
    `struct Thing { uint64_t id; Thing *next; std::unique_ptr<std::string> name; virtual ~Thing() {} virtual uint64_t said() const { return id; } };`,
    `struct Odd : Thing { uint64_t extra[3]; uint64_t said() const override { return id * 3 + extra[2]; } };`,
    `std::vector<std::unique_ptr<Thing>> things; Thing *heads[1000]; uint64_t o_digest = 0;`,
    `uint64_t o_whole() { uint64_t h = 1; size_t n = 0; for (int k = 0; k < 1000; k++) for (Thing *t = heads[k]; t; t = t->next) { h = h * 31 + t->said() + t->name->size() + (unsigned char)(*t->name)[t->id % t->name->size()]; n++; } return n == things.size() ? h : 0; }`,
    `void o_go() { long count = t_size * 1048576L / 160; things.reserve(count); for (long i = 0; i < count; i++) { std::unique_ptr<Thing> t; if (i % 2) { auto o = std::make_unique<Odd>(); o->extra[2] = c_mix(i); t = std::move(o); } else t = std::make_unique<Thing>(); t->id = i; t->name = std::make_unique<std::string>("a thing with a name of its own, " + std::to_string(c_mix(i))); int k = c_mix(i + 5) % 1000; t->next = heads[k]; heads[k] = t.get(); things.push_back(std::move(t)); } o_digest = o_whole(); }`,
    `void l_first(void) { t_first(heads[7] && heads[7]->said() != 0 && things[41]->said() == 41 * 3 + c_mix(41)); }`,
    `void l_verify(void) { bool same = o_digest != 0 && o_whole() == o_digest; t_verified(same, -1, -1, -1, same ? "" : "the objects are not as made"); }`,
    `o_go();`,
  ], false, "cpp"),
  // Eight threads taking jobs from a queue, each job rewriting a 1 MiB block of `size` MiB and saying which; jobs are always waiting.
  "cpp-pool": cTask([
    STANDARD,
    MIX,
    `struct Pool { std::vector<std::thread> threads; std::deque<std::function<void()>> jobs; std::mutex lock; std::condition_variable wake, done; long finished = 0, given = 0; int busy = 0; bool hold = false; };`,
    `Pool *pool = new Pool; std::vector<std::vector<uint64_t>> blocks; std::vector<uint64_t> versions; std::deque<std::mutex> each;`,
    `void p_write(size_t b, uint64_t version) { std::lock_guard<std::mutex> alone(each[b]); if (version < versions[b]) return; auto &block = blocks[b]; for (size_t i = 0; i < block.size(); i++) block[i] = b * 1000003 + version * 31 + i; versions[b] = version; }`,
    `void p_give(uint64_t job) { size_t b = job % blocks.size(); uint64_t version = job / blocks.size() + 1; pool->jobs.push_back([b, version] { p_write(b, version); }); pool->given++; }`,
    `void p_work() { std::unique_lock<std::mutex> held(pool->lock); for (;;) { pool->wake.wait(held, [] { return !pool->jobs.empty() && !pool->hold; }); auto job = std::move(pool->jobs.front()); pool->jobs.pop_front(); pool->busy++; if (pool->jobs.size() < blocks.size() / 2) p_give(pool->given); held.unlock(); job(); held.lock(); pool->busy--; pool->finished++; t_work = pool->finished; pool->done.notify_all(); pool->wake.notify_one(); } }`,
    `void p_go() { blocks.assign(t_size, std::vector<uint64_t>(131072)); versions.assign(t_size, 0); each.resize(t_size); for (long i = 0; i < t_size; i++) p_write(i, 0); for (long i = 0; i < t_size / 2; i++) p_give(i); for (int i = 0; i < 8; i++) pool->threads.emplace_back(p_work); }`,
    `void l_first(void) { std::unique_lock<std::mutex> held(pool->lock); long from = pool->finished; bool more = pool->done.wait_for(held, std::chrono::seconds(20), [from] { return pool->finished > from; }); t_first(more); }`,
    `void l_verify(void) { uint64_t from = t_work; for (int i = 0; i < 60 && t_work == from; i++) t_nap(1000); int runs = t_work > from; long bad = 0; { std::unique_lock<std::mutex> held(pool->lock); pool->hold = true; pool->done.wait_for(held, std::chrono::seconds(20), [] { return pool->busy == 0; }); long left = (long)pool->jobs.size(); if (pool->busy || pool->finished + left != pool->given) bad++; for (size_t b = 0; b < blocks.size(); b++) for (size_t i = 0; i < blocks[b].size(); i++) if (blocks[b][i] != b * 1000003 + versions[b] * 31 + i) { bad++; break; } pool->hold = false; } pool->wake.notify_all(); char why[128] = ""; if (bad) snprintf(why, sizeof why, "%ld blocks are not as last written", bad); else if (!runs) snprintf(why, sizeof why, "the pool does no more"); t_verified(bad == 0, -1, -1, runs, why); }`,
    `p_go();`,
  ], true, "cpp"),
};
