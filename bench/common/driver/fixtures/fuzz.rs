// The interpreter in Rust of the random system programs (../fuzz.ts says what each step does), a cell between two "//---" lines.
use std::collections::BTreeMap; use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write}; use std::os::unix::fs::FileExt; use std::os::unix::process::ExitStatusExt; use std::sync::{Arc, Mutex, mpsc, atomic::{AtomicBool, AtomicU32, Ordering}}; use std::time::{Duration, Instant};
//---
type ZError = Box<dyn std::error::Error>;
pub struct ZChild { pub child: std::process::Child, pub out: BufReader<std::process::ChildStdout> }
pub struct ZThread { pub go: mpsc::Sender<()>, pub thread: std::thread::JoinHandle<u32> }
pub struct Zed { pub blocks: BTreeMap<i64, Vec<u32>>, pub files: BTreeMap<i64, (std::fs::File, String)>, pub children: BTreeMap<i64, ZChild>, pub threads: BTreeMap<i64, ZThread>, pub reads: Vec<Box<dyn Read + Send>>, pub writes: Vec<Box<dyn Write + Send>>, pub acc: u32, pub failure: String }
pub struct ZShared { pub zed: Mutex<Zed>, pub count: AtomicU32, pub fired: AtomicU32, pub stopping: AtomicBool, pub ended: AtomicBool, pub steps: Vec<[i64; 4]> }
pub fn z_fold(h: u32, w: u32) -> u32 { (h ^ w).wrapping_mul(16777619) }
pub fn z_word(tag: u32, i: u32) -> u32 { tag.wrapping_mul(2654435761).wrapping_add(i.wrapping_mul(40503)) }
pub fn z_run_of(tag: u32, n: i64) -> Vec<u8> { (0..n as u32).map(|i| (z_word(tag, i) >> 11) as u8).collect() }
pub fn z_bytes(b: &[u8]) -> u32 { b.iter().fold(2166136261, |h, c| z_fold(h, *c as u32)) }
pub fn z_digest(b: &[u32]) -> u32 { b.chunks(1024).fold(2166136261, |h, p| z_fold(h, p.iter().fold(2166136261, |d, w| z_fold(d, *w)))) }
pub fn z_number(c: u32) -> u32 { (0..5000u32).fold(2166136261, |h, i| z_fold(h, c.wrapping_add(i))) }
pub fn z_join(t: ZThread) -> Result<u32, ZError> { t.go.send(())?; t.thread.join().map_err(|_| "a thread panicked".into()) }
pub fn z_take(shared: &Arc<ZShared>, z: &mut Zed, step: [i64; 4]) -> Result<(), ZError> {
  let [code, a, b, c] = step; let c = c as u32; let q = a as usize;
  match code {
    0 => { z.blocks.insert(a, (0..b as u32).flat_map(|p| (0..1024u32).map(move |i| z_word(c.wrapping_add(p), i))).collect()); }
    1 => { let at = b as usize * 1024; let block = z.blocks.get_mut(&a).ok_or("no block")?; for i in 0..1024 { block[at + i] = z_word(c, i as u32); } }
    2 => { z.blocks.remove(&a); }
    3 => { let path = if b == 1 { format!("@WORKSPACE@/fuzz-rust/{}", a) } else { format!("/tmp/fuzz-rust/{}", a) }; z.files.insert(a, (std::fs::OpenOptions::new().create(true).truncate(true).read(true).write(true).open(&path)?, path)); }
    4 => { let (f, _) = &z.files[&a]; f.write_all_at(&z_run_of(c, b), f.metadata()?.len())?; }
    5 => { let mut got = vec![0u8; b as usize]; z.files.get_mut(&a).ok_or("no file")?.0.read_exact(&mut got)?; z.acc = z_fold(z.acc, z_bytes(&got)); }
    6 => { z.files.get_mut(&a).ok_or("no file")?.0.seek(SeekFrom::Start(b as u64))?; }
    7 => { std::fs::remove_file(&z.files[&a].1)?; }
    8 => { z.writes[q].write_all(&z_run_of(c, b))?; }
    9 => { let mut got = vec![0u8; b as usize]; z.reads[q].read_exact(&mut got)?; z.acc = z_fold(z.acc, z_bytes(&got)); }
    10 => { let mut child = std::process::Command::new("cat").stdin(std::process::Stdio::piped()).stdout(std::process::Stdio::piped()).spawn()?; let out = BufReader::new(child.stdout.take().ok_or("no stdout")?); z.children.insert(a, ZChild { child, out }); }
    11 => { let k = z.children.get_mut(&a).ok_or("no child")?; k.child.stdin.as_mut().ok_or("no stdin")?.write_all(format!("{}\n", c).as_bytes())?; }
    12 => { let k = z.children.get_mut(&a).ok_or("no child")?; let mut line = String::new(); k.out.read_line(&mut line)?; z.acc = z_fold(z.acc, line.trim().parse::<u32>()?); }
    13 => { let mut k = z.children.remove(&a).ok_or("no child")?; k.child.kill()?; if k.child.wait()?.signal() != Some(9) { return Err("a killed child ended otherwise".into()); } }
    14 => { let (go, wait) = mpsc::channel::<()>(); let thread = std::thread::spawn(move || { let h = z_number(c); let _ = wait.recv(); h }); z.threads.insert(a, ZThread { go, thread }); }
    15 => { let t = z.threads.remove(&a).ok_or("no thread")?; z.acc = z_fold(z.acc, z_join(t)?); }
    16 => { let s = shared.clone(); std::thread::spawn(move || { std::thread::sleep(Duration::from_millis(b as u64)); s.fired.fetch_add(1, Ordering::SeqCst); }); }
    _ => return Err(format!("no step {}", code).into()),
  }
  Ok(())
}
pub fn z_go() -> Arc<ZShared> {
  std::fs::create_dir_all("@WORKSPACE@/fuzz-rust").unwrap(); std::fs::create_dir_all("/tmp/fuzz-rust").unwrap();
  let mut reads: Vec<Box<dyn Read + Send>> = Vec::new(); let mut writes: Vec<Box<dyn Write + Send>> = Vec::new();
  for _ in 0..2 { let (r, w) = std::io::pipe().unwrap(); reads.push(Box::new(r)); writes.push(Box::new(w)); }
  let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
  for _ in 0..2 { let near = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap(); let (far, _) = l.accept().unwrap(); reads.push(Box::new(far)); writes.push(Box::new(near)); }
  let steps: Vec<[i64; 4]> = std::fs::read_to_string("@WORKSPACE@/rust.steps").unwrap().lines().map(|line| { let v: Vec<i64> = line.split(' ').map(|n| n.parse().unwrap()).collect(); [v[0], v[1], v[2], v[3]] }).collect();
  println!("BENCH:{{\"steps\":{}}}", steps.len());
  let shared = Arc::new(ZShared { zed: Mutex::new(Zed { blocks: BTreeMap::new(), files: BTreeMap::new(), children: BTreeMap::new(), threads: BTreeMap::new(), reads, writes, acc: 2166136261, failure: String::new() }), count: AtomicU32::new(0), fired: AtomicU32::new(0), stopping: AtomicBool::new(false), ended: AtomicBool::new(false), steps });
  let s = shared.clone();
  std::thread::spawn(move || {
    while !std::path::Path::new("@WORKSPACE@/go").exists() { std::thread::sleep(Duration::from_millis(1)); }
    while (s.count.load(Ordering::SeqCst) as usize) < s.steps.len() && !s.stopping.load(Ordering::SeqCst) {
      let at = s.count.load(Ordering::SeqCst); let mut z = s.zed.lock().unwrap();
      if let Err(e) = z_take(&s, &mut z, s.steps[at as usize]) { z.failure = format!("step {}: {}", at, e).replace('"', "'"); break; }
      drop(z); s.count.fetch_add(1, Ordering::SeqCst); std::thread::sleep(Duration::from_millis(4));
    }
    s.ended.store(true, Ordering::SeqCst);
  });
  shared
}
pub fn z_halt(s: &ZShared) { s.stopping.store(true, Ordering::SeqCst); let from = Instant::now(); while !s.ended.load(Ordering::SeqCst) && from.elapsed().as_secs() < 60 { std::thread::sleep(Duration::from_millis(1)); } let ended = s.ended.load(Ordering::SeqCst); println!("BENCH:{{\"count\":{},\"ended\":{},\"failure\":\"{}\"}}", s.count.load(Ordering::SeqCst), ended, if ended { s.zed.lock().unwrap().failure.clone() } else { String::new() }); }
pub fn z_read(z: &mut Zed, held: [usize; 4], said: &mut BTreeMap<String, String>) -> Result<(), ZError> {
  for (id, b) in &z.blocks { said.insert(format!("block {}", id), z_digest(b).to_string()); }
  for (id, (f, path)) in z.files.iter_mut() { let at = f.stream_position()? as usize; let mut all = vec![0u8; f.metadata()?.len() as usize]; f.read_exact_at(&mut all, 0)?; said.insert(format!("file {}", id), z_bytes(&all).to_string()); said.insert(format!("file {} rest", id), z_bytes(&all[at..]).to_string()); said.insert(format!("file {} named", id), (std::path::Path::new(path).exists() as u8).to_string()); }
  for i in 0..4 { if held[i] > 0 { let mut got = vec![0u8; held[i]]; z.reads[i].read_exact(&mut got)?; said.insert(format!("queue {}", i), z_bytes(&got).to_string()); } }
  for (id, k) in z.children.iter_mut() { drop(k.child.stdin.take()); let mut all = String::new(); k.out.read_to_string(&mut all)?; let mut h = 2166136261u32; for line in all.lines() { h = z_fold(h, line.parse::<u32>()?); } k.child.wait()?; said.insert(format!("child {}", id), h.to_string()); }
  for (id, t) in std::mem::take(&mut z.threads) { said.insert(format!("thread {}", id), z_join(t)?.to_string()); }
  Ok(())
}
pub fn z_stop(s: &ZShared, held: [usize; 4]) { let mut z = s.zed.lock().unwrap(); let mut said = BTreeMap::new(); if let Err(e) = z_read(&mut z, held, &mut said) { if z.failure.is_empty() { z.failure = format!("reading back: {}", e).replace('"', "'"); } } std::thread::sleep(Duration::from_secs(2)); said.insert("acc".to_string(), z.acc.to_string()); said.insert("timers".to_string(), s.fired.load(Ordering::SeqCst).to_string()); let all: Vec<String> = said.iter().map(|(k, v)| format!("\"{}\":\"{}\"", k, v)).collect(); println!("BENCH:{{\"said\":{{{}}},\"failure\":\"{}\"}}", all.join(","), z.failure); }
//---
let zed: Arc<ZShared> = z_go();
