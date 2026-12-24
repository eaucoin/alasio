/** The Rust tasks: a search index, a graph on the heap, and threads that pass messages. */
import type { Task } from "./task.ts";

const COMMON = [
  `use std::sync::{Arc, Mutex, mpsc, atomic::{AtomicU64, AtomicBool, Ordering}}; use std::time::{Duration, Instant}; use std::collections::HashMap;`,
  `pub fn mixed(mut x: u64) -> u64 { x ^= x >> 30; x = x.wrapping_mul(0xbf58476d1ce4e5b9); x ^= x >> 27; x = x.wrapping_mul(0x94d049bb133111eb); x ^ (x >> 31) }
pub struct Ticker { pub on: AtomicBool, pub gap_us: AtomicU64, pub ticks: AtomicU64, pub work: AtomicU64, pub from: AtomicU64, pub steady_milli: AtomicU64, pub at: Mutex<Instant> }
pub fn ticker() -> Arc<Ticker> { let t = Arc::new(Ticker { on: AtomicBool::new(false), gap_us: AtomicU64::new(0), ticks: AtomicU64::new(0), work: AtomicU64::new(0), from: AtomicU64::new(0), steady_milli: AtomicU64::new(0), at: Mutex::new(Instant::now()) }); let u = t.clone(); std::thread::spawn(move || { let mut last = Instant::now(); let mut was = false; loop { std::thread::sleep(Duration::from_millis(1)); let now = Instant::now(); let on = u.on.load(Ordering::SeqCst); if on && was { u.gap_us.fetch_max((now - last).as_micros() as u64, Ordering::SeqCst); u.ticks.fetch_add(1, Ordering::SeqCst); } was = on; last = now; } }); t }
pub fn rss() -> u64 { std::fs::read_to_string("/proc/self/status").unwrap().lines().find(|l| l.starts_with("VmRSS:")).and_then(|l| l.split_whitespace().nth(1)).and_then(|k| k.parse::<u64>().ok()).unwrap_or(0) * 1024 }
pub fn baseline(t: &Ticker, works: bool) { if works { let from = t.work.load(Ordering::SeqCst); let at = Instant::now(); std::thread::sleep(Duration::from_secs(5)); t.steady_milli.store(((t.work.load(Ordering::SeqCst) - from) as f64 / at.elapsed().as_secs_f64() * 1e3) as u64, Ordering::SeqCst); } println!("BENCH:{{\\"baseline_rate\\":{},\\"rss_bytes\\":{}}}", t.steady_milli.load(Ordering::SeqCst) as f64 / 1e3, rss()); }
pub fn mark(t: &Ticker) { t.gap_us.store(0, Ordering::SeqCst); t.ticks.store(0, Ordering::SeqCst); t.from.store(t.work.load(Ordering::SeqCst), Ordering::SeqCst); *t.at.lock().unwrap() = Instant::now(); t.on.store(true, Ordering::SeqCst); println!("BENCH:{{\\"marked\\":true}}"); }
pub fn gaps(t: &Ticker) { t.on.store(false, Ordering::SeqCst); let window = t.at.lock().unwrap().elapsed().as_secs_f64(); let rate = (t.work.load(Ordering::SeqCst) - t.from.load(Ordering::SeqCst)) as f64 / window; let steady = t.steady_milli.load(Ordering::SeqCst) as f64 / 1e3; println!("BENCH:{{\\"max_gap_ms\\":{},\\"ticks\\":{},\\"window_ms\\":{},\\"rate\\":{},\\"slowdown\\":{}}}", t.gap_us.load(Ordering::SeqCst) as f64 / 1e3, t.ticks.load(Ordering::SeqCst), window * 1e3, rate, if steady > 0.0 { (rate / steady).to_string() } else { "null".to_string() }); }
pub fn first(right: bool) { println!("BENCH:{{\\"marker\\":\\"@MARKER@\\",\\"right\\":{}}}", right); }
pub fn verified(memory: bool, running: Option<bool>, why: &str) { println!("BENCH:{{\\"marker\\":\\"@MARKER@\\",\\"memory\\":{},\\"children\\":null,\\"file\\":null,\\"socket\\":null,\\"running\\":{},\\"rss_bytes\\":{},\\"failures\\":[{}]}}", memory, running.map_or("null".to_string(), |r| r.to_string()), rss(), if why.is_empty() { String::new() } else { format!("\\"{}\\"", why) }); }
pub fn installed() { println!("BENCH:{{\\"marker\\":\\"@MARKER@\\",\\"pids\\":[{}],\\"rss_bytes\\":{}}}", std::process::id(), rss()); }`,
];
const rust = (define: string, start: string, first: string, verify: string, works: boolean): Task => ({
  runtime: "rust",
  define: [...COMMON, define, `let tick: Arc<Ticker> = ticker(); ${start} installed();`],
  calls: { baseline: `baseline(&tick, ${works});`, mark: "mark(&tick);", gaps: "gaps(&tick);", first, verify },
});

export const RUST_TASKS: Readonly<Record<string, Task>> = {
  // An inverted index of `size` MB of made text: where each word of 50,000 is found, and the text itself.
  "rust-index": rust(
    `pub struct Index { pub docs: Vec<String>, pub words: HashMap<String, Vec<u32>>, pub sum: u64 }
pub fn text(id: u64) -> String { (0..60u64).map(|i| { let r = mixed(id * 64 + i); format!("w{}", (r % 50_000) * (r >> 40) % 50_000) }).collect::<Vec<_>>().join(" ") }
pub fn build(bytes: u64) -> Index { let mut index = Index { docs: vec![], words: HashMap::new(), sum: 0 }; let mut made = 0u64; while made < bytes { let id = index.docs.len() as u32; let doc = text(id as u64 + 1); made += doc.len() as u64; for word in doc.split(' ') { let at = index.words.entry(word.to_string()).or_default(); if at.last() != Some(&id) { at.push(id); } } index.docs.push(doc); } index.sum = whole(&index); index }
pub fn whole(index: &Index) -> u64 { let mut sum = 0u64; for (word, at) in &index.words { let mut h = 0u64; for id in at { h = h.wrapping_mul(31).wrapping_add(*id as u64); } sum = sum.wrapping_add(mixed(h ^ word.len() as u64 ^ word[1..].parse::<u64>().unwrap_or(0) << 20)); } for (i, doc) in index.docs.iter().enumerate() { if i % 16 == 0 && *doc != text(i as u64 + 1) { return 0; } sum = sum.wrapping_add(doc.bytes().fold(0u64, |h, b| h.wrapping_mul(31).wrapping_add(b as u64))); } sum | 1 }`,
    "let index: Index = build(@SIZE@ * 1_000_000);",
    `first(index.words.get("w0").map_or(false, |at| index.docs[at[0] as usize].split(' ').any(|w| w == "w0")));`,
    `{ let same = index.sum != 0 && whole(&index) == index.sum; verified(same, None, if same { "" } else { "the index is not as built" }); }`,
    false,
  ),
  // A graph of `size` million nodes, each a heap allocation of its own holding its neighbours' addresses.
  "rust-graph": rust(
    `pub struct Node { pub id: u64, pub value: u64, pub next: [*const Node; 3] }
pub struct Graph { pub nodes: Vec<Box<Node>>, pub sum: u64, pub walk: u64 }
unsafe impl Send for Graph {}
pub fn build(count: u64) -> Graph {
    let mut nodes: Vec<Box<Node>> = (0..count).map(|id| Box::new(Node { id, value: mixed(id + 1), next: [std::ptr::null(); 3] })).collect();
    let at: Vec<*const Node> = nodes.iter().map(|n| &**n as *const Node).collect();
    for n in nodes.iter_mut() { for k in 0..3u64 { n.next[k as usize] = at[(mixed(n.id * 3 + k + 7) % count) as usize]; } }
    drop(at);
    let mut g = Graph { nodes, sum: 0, walk: 0 };
    g.sum = whole(&g); g.walk = walk(&g, 1000); g
}
pub fn whole(g: &Graph) -> u64 { let count = g.nodes.len() as u64; let mut sum = 0u64; for (i, n) in g.nodes.iter().enumerate() { if n.id != i as u64 || n.value != mixed(n.id + 1) { return 0; } for k in 0..3u64 { let to = unsafe { &*n.next[k as usize] }; if to.id != mixed(n.id * 3 + k + 7) % count { return 0; } sum = sum.wrapping_mul(31).wrapping_add(to.value); } } sum | 1 }
pub fn walk(g: &Graph, steps: usize) -> u64 { let mut at: *const Node = &*g.nodes[0]; let mut sum = 0u64; for i in 0..steps { let n = unsafe { &*at }; sum = sum.wrapping_add(n.value); at = n.next[i % 3]; } sum }`,
    "let graph: Graph = build(@SIZE@ * 1_000_000);",
    "first(walk(&graph, 1000) == graph.walk);",
    `{ let same = graph.sum != 0 && whole(&graph) == graph.sum; verified(same, None, if same { "" } else { "the graph is not as built" }); }`,
    false,
  ),
  // `size` threads in a ring, each passing on what the one before sends it, 64 messages always on their way, and a table all of them count in.
  "rust-channels": rust(
    `pub struct Ring { pub seen: Arc<Mutex<HashMap<u64, u64>>>, pub laps: Arc<Vec<AtomicU64>>, pub wrong: Arc<AtomicU64>, pub threads: usize }
pub fn ring(count: usize, tick: Arc<Ticker>) -> Ring {
    let r = Ring { seen: Arc::new(Mutex::new(HashMap::new())), laps: Arc::new((0..64).map(|_| AtomicU64::new(0)).collect()), wrong: Arc::new(AtomicU64::new(0)), threads: count };
    let (senders, receivers): (Vec<_>, Vec<_>) = (0..count).map(|_| mpsc::channel::<(u64, u64, u64)>()).unzip();
    for (i, from) in receivers.into_iter().enumerate() {
        let (to, seen, laps, wrong, tick) = (senders[(i + 1) % count].clone(), r.seen.clone(), r.laps.clone(), r.wrong.clone(), tick.clone());
        std::thread::spawn(move || for (id, hop, value) in from {
            if value != mixed(id * 1_000_000_007 + hop) || hop % count as u64 != i as u64 { wrong.fetch_add(1, Ordering::SeqCst); }
            *seen.lock().unwrap().entry(id * 1000 + i as u64).or_insert(0) += 1;
            if i == 0 { laps[id as usize].store(hop / count as u64, Ordering::SeqCst); std::thread::sleep(Duration::from_micros(200)); }
            tick.work.fetch_add(1, Ordering::SeqCst);
            if to.send((id, hop + 1, mixed(id * 1_000_000_007 + hop + 1))).is_err() { wrong.fetch_add(1, Ordering::SeqCst); }
        });
    }
    for id in 0..64u64 { senders[0].send((id, 0, mixed(id * 1_000_000_007))).unwrap(); }
    r
}
pub fn check(r: &Ring) -> (u64, usize, bool) { let was: Vec<u64> = r.laps.iter().map(|l| l.load(Ordering::SeqCst)).collect(); let mut still = r.threads; for _ in 0..30 { std::thread::sleep(Duration::from_secs(2)); still = r.laps.iter().zip(&was).filter(|(l, w)| l.load(Ordering::SeqCst) <= **w).count(); if still == 0 { break; } } let seen = r.seen.lock().unwrap(); let even = (0..64u64).all(|id| { let counts: Vec<u64> = (0..r.threads as u64).map(|i| *seen.get(&(id * 1000 + i)).unwrap_or(&0)).collect(); counts[0] - counts[r.threads - 1] <= 1 && counts.windows(2).all(|w| w[0] >= w[1]) }); (r.wrong.load(Ordering::SeqCst), still, even) }`,
    "let messages: Ring = ring(@SIZE@, tick.clone());",
    `{ let from = messages.laps[7].load(Ordering::SeqCst); let at = Instant::now(); while messages.laps[7].load(Ordering::SeqCst) <= from && at.elapsed().as_secs() < 20 { std::thread::sleep(Duration::from_millis(1)); } first(messages.laps[7].load(Ordering::SeqCst) > from); }`,
    `{ let (wrong, still, even) = check(&messages); let why = if wrong > 0 { format!("{} messages are not what was sent", wrong) } else if !even { "a thread's count is not its neighbours'".to_string() } else if still > 0 { format!("{} messages go round no more", still) } else { String::new() }; verified(wrong == 0 && even, Some(still == 0), &why); }`,
    true,
  ),
};
