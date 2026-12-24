/**
 * Random system programs, and what each must hold after any of its steps. A program is a list of concrete steps made
 * from its seed (generate), which an interpreter of a page or two in each language (./fixtures/fuzz.*) takes one after
 * another in the background of a session, a few milliseconds apart, while the sandbox is saved. The expectation never
 * comes from the sandbox: it is worked out here (expected), from the steps alone, for the number of them the restored
 * program says it took, and is compared with what the program then reads back of its memory, files, pipes, sockets,
 * processes, threads, timers and signals.
 *
 * Steps, as `code a b c`, one a line:
 *   0 new block a, of b pages, each stamped with the tag c + its index
 *   1 stamp page b of block a with the tag c
 *   2 free block a
 *   3 open file a (b: 0 in /tmp, 1 in the workspace), empty
 *   4 append to file a, b bytes of the tag c
 *   5 read b bytes from file a's place, folded
 *   6 move file a's place to b
 *   7 delete file a's name, kept open
 *   8 write b bytes of the tag c into queue a (0, 1: pipes; 2, 3: TCP over the loopback)
 *   9 read b bytes from queue a, folded
 *  10 start child a, which gives back what it is sent
 *  11 send child a the number c, and leave its answer unread
 *  12 read one answer of child a's, folded
 *  13 kill child a, and wait for it
 *  14 start thread a, which works a number out from c and waits
 *  15 let thread a end, its number folded
 *  16 a timer that fires once, in b ms
 *  17 raise a signal, SIGUSR1 (a: 0) or SIGUSR2 (a: 1)
 *  18 fork a child a that keeps a copy of block b as it is now (C, Python)
 *  19 ask copy a for the digest of what it kept, folded, and let it end
 *  20 make page b of block a read-only (C)
 *  21 unmap page b of block a, for good (C)
 *  22 add b to the event counter (C: an eventfd)
 */
export const LANGUAGES = ["c", "cpp", "python", "bun", "rust", "go", "csharp"] as const;
export type FuzzLanguage = (typeof LANGUAGES)[number];
/** The steps a language's programs never take, as its own library has no such thing. */
const LACKS: Readonly<Record<FuzzLanguage, readonly number[]>> = {
  c: [], cpp: [18, 19, 20, 21, 22], python: [20, 21, 22], bun: [17, 18, 19, 20, 21, 22], rust: [17, 18, 19, 20, 21, 22], go: [18, 19, 20, 21, 22], csharp: [18, 19, 20, 21, 22],
};
export type Step = readonly [code: number, a: number, b: number, c: number];

export const STEPS = 3000;
const QUEUES = 4;
const QUEUE_BYTES = 2048;

/** A small generator of numbers, the same for a seed wherever it runs. */
export function numbers(seed: number): (below: number) => number {
  let x = (seed * 2654435761 + 1013904223) >>> 0 || 1;
  const next = () => {
    x ^= x << 13;
    x >>>= 0;
    x ^= x >>> 17;
    x ^= x << 5;
    x >>>= 0;
    return x;
  };
  for (let i = 0; i < 8; i++) next();
  return (below) => next() % below;
}

/** The hash everything is folded with: 32-bit FNV-1a, a word at a time. */
const fold = (hash: number, word: number): number => Math.imul(hash ^ (word >>> 0), 16777619) >>> 0;
const START = 2166136261;
/** Word `i` of a page or a run of bytes of the tag `tag`. */
const word = (tag: number, i: number): number => (Math.imul(tag >>> 0, 2654435761) + Math.imul(i, 40503)) >>> 0;
/** Byte `i` of a run of the tag `tag`. */
const byte = (tag: number, i: number): number => (word(tag, i) >>> 11) & 255;

const pages = new Map<number, number>();
function pageDigest(tag: number): number {
  const known = pages.get(tag);
  if (known !== undefined) return known;
  let hash = START;
  for (let i = 0; i < 1024; i++) hash = fold(hash, word(tag, i));
  pages.set(tag, hash);
  return hash;
}
const blockDigest = (tags: readonly (number | null)[]): number => tags.reduce<number>((hash, tag) => fold(hash, tag === null ? 0 : pageDigest(tag)), START);
const bytesDigest = (bytes: Iterable<number>): number => {
  let hash = START;
  for (const each of bytes) hash = fold(hash, each);
  return hash;
};

interface State {
  acc: number;
  readonly blocks: Map<number, (number | null)[]>;
  readonly readOnly: Set<string>;
  readonly files: Map<number, { bytes: number[]; at: number; named: boolean }>;
  readonly queues: number[][];
  readonly children: Map<number, number[]>;
  readonly threads: Map<number, number>;
  timers: number;
  readonly signals: [number, number];
  readonly copies: Map<number, number>;
  events: number;
}

const fresh = (): State => ({ acc: START, blocks: new Map(), readOnly: new Set(), files: new Map(), queues: Array.from({ length: QUEUES }, () => []), children: new Map(), threads: new Map(), timers: 0, signals: [0, 0], copies: new Map(), events: 0 });

/** What a thread works out from `c`. */
function threadsNumber(c: number): number {
  let hash = START;
  for (let i = 0; i < 5000; i++) hash = fold(hash, c + i);
  return hash;
}

function take(state: State, [code, a, b, c]: Step): void {
  const folded = (value: number) => { state.acc = fold(state.acc, value); };
  const file = state.files.get(a);
  switch (code) {
    case 0: state.blocks.set(a, Array.from({ length: b }, (_, i) => c + i)); break;
    case 1: (state.blocks.get(a) as (number | null)[])[b] = c; break;
    case 2: state.blocks.delete(a); break;
    case 3: state.files.set(a, { bytes: [], at: 0, named: true }); break;
    case 4: for (let i = 0; i < b; i++) file?.bytes.push(byte(c, i)); break;
    case 5: if (file) { folded(bytesDigest(file.bytes.slice(file.at, file.at + b))); file.at += b; } break;
    case 6: if (file) file.at = b; break;
    case 7: if (file) file.named = false; break;
    case 8: for (let i = 0; i < b; i++) state.queues[a]?.push(byte(c, i)); break;
    case 9: folded(bytesDigest(state.queues[a]?.splice(0, b) ?? [])); break;
    case 10: state.children.set(a, []); break;
    case 11: state.children.get(a)?.push(c); break;
    case 12: folded(state.children.get(a)?.shift() ?? 0); break;
    case 13: state.children.delete(a); break;
    case 14: state.threads.set(a, c); break;
    case 15: folded(threadsNumber(state.threads.get(a) ?? 0)); state.threads.delete(a); break;
    case 16: state.timers += 1; break;
    case 17: state.signals[a as 0 | 1] += 1; break;
    case 18: state.copies.set(a, blockDigest(state.blocks.get(b) ?? [])); break;
    case 19: folded(state.copies.get(a) ?? 0); state.copies.delete(a); break;
    case 20: state.readOnly.add(`${a}/${b}`); break;
    case 21: (state.blocks.get(a) as (number | null)[])[b] = null; break;
    case 22: state.events += b; break;
    default: throw new Error(`no step ${code}`);
  }
}

/** When the sandbox of the programs of `seed` is saved, in ms from their start. */
export const saveAtMs = (seed: number): number => 200 + numbers(seed)(2800);

/** The program of `seed` in `language`. */
export function generate(seed: number, language: FuzzLanguage): readonly Step[] {
  const below = numbers(seed * LANGUAGES.length + LANGUAGES.indexOf(language) + 1_000_000);
  const state = fresh();
  const steps: Step[] = [];
  let ids = 1;
  let tags = 1 + below(1 << 20);
  const pick = <T>(all: Iterable<T>): T | undefined => {
    const list = [...all];
    return list.length === 0 ? undefined : list[below(list.length)];
  };
  // A program's own taste: how often each kind of step comes, so that programs differ in kind and not in order alone.
  const weights = Array.from({ length: 23 }, () => (below(5) === 0 ? 0 : 1 + below(10)));
  const possible = (code: number): Step | undefined => {
    if (LACKS[language].includes(code)) return undefined;
    const tag = () => (tags += 1 + below(64));
    switch (code) {
      case 0: return state.blocks.size < 40 ? [0, ids++, 1 + (below(6) === 0 ? below(256) : below(16)), (tags += 300)] : undefined;
      case 1: case 20: case 21: {
        const block = pick(state.blocks);
        if (!block) return undefined;
        const page = below(block[1].length);
        if (block[1][page] === null || state.readOnly.has(`${block[0]}/${page}`)) return undefined;
        return [code, block[0], page, code === 1 ? tag() : 0];
      }
      case 2: { const block = pick(state.blocks.keys()); return block === undefined ? undefined : [2, block, 0, 0]; }
      case 3: return state.files.size < 24 ? [3, ids++, below(2), 0] : undefined;
      case 4: { const file = pick(state.files); return file && file[1].bytes.length < 60_000 ? [4, file[0], 1 + below(3000), tag()] : undefined; }
      case 5: { const file = pick(state.files); return file && file[1].at < file[1].bytes.length ? [5, file[0], 1 + below(Math.min(2000, file[1].bytes.length - file[1].at)), 0] : undefined; }
      case 6: { const file = pick(state.files); return file ? [6, file[0], below(file[1].bytes.length + 1), 0] : undefined; }
      case 7: { const file = pick(state.files); return file?.[1].named ? [7, file[0], 0, 0] : undefined; }
      case 8: { const queue = below(QUEUES); if (language === "bun" && queue < 2) return undefined; const room = QUEUE_BYTES - (state.queues[queue]?.length ?? 0); return room > 0 ? [8, queue, 1 + below(room), tag()] : undefined; }
      case 9: { const queue = below(QUEUES); const held = state.queues[queue]?.length ?? 0; return held > 0 ? [9, queue, 1 + below(held), 0] : undefined; }
      case 10: return state.children.size < 6 ? [10, ids++, 0, 0] : undefined;
      case 11: { const child = pick(state.children); return child && child[1].length < 50 ? [11, child[0], 0, below(1 << 30)] : undefined; }
      case 12: { const child = pick(state.children); return child && child[1].length > 0 ? [12, child[0], 0, 0] : undefined; }
      case 13: { const child = pick(state.children.keys()); return child === undefined ? undefined : [13, child, 0, 0]; }
      case 14: return state.threads.size < (language === "bun" ? 4 : 16) ? [14, ids++, 0, below(1 << 30)] : undefined;
      case 15: { const thread = pick(state.threads.keys()); return thread === undefined ? undefined : [15, thread, 0, 0]; }
      case 16: return [16, 0, 1 + below(5) * below(400), 0];
      case 17: return [17, below(2), 0, 0];
      case 18: { if (state.copies.size >= 4) return undefined; const block = pick(state.blocks.keys()); return block === undefined ? undefined : [18, ids++, block, 0]; }
      case 19: { const copy = pick(state.copies.keys()); return copy === undefined ? undefined : [19, copy, 0, 0]; }
      case 22: return [22, 0, 1 + below(9), 0];
      default: return undefined;
    }
  };
  // Processes and threads cost more than the rest: they come a tenth as often.
  const rare = new Set([10, 13, 14, 18]);
  const total = weights.reduce((sum, each) => sum + each, 0) || 1;
  while (steps.length < STEPS) {
    let at = below(total);
    const code = weights.findIndex((each) => (at -= each) < 0);
    if (rare.has(code) && below(10) !== 0) continue;
    const step = possible(code) ?? (total < 3 ? ([16, 0, 1, 0] as const) : undefined);
    if (!step) {
      // A taste that can go no further, as of frees alone, is given a block.
      if (below(50) === 0 && state.blocks.size < 40) { const more: Step = [0, ids++, 1, (tags += 300)]; take(state, more); steps.push(more); }
      continue;
    }
    take(state, step);
    steps.push(step);
  }
  return steps;
}

/** What the program of `steps` holds once it has taken `count` of them, as its interpreter says it: a value by name. */
export function expected(language: FuzzLanguage, steps: readonly Step[], count: number): { readonly said: Record<string, string>; readonly queues: readonly number[] } {
  const state = fresh();
  for (const step of steps.slice(0, count)) take(state, step);
  const said: Record<string, string> = { acc: String(state.acc) };
  for (const [id, tags] of state.blocks) said[`block ${id}`] = String(blockDigest(tags));
  for (const [id, { bytes, at, named }] of state.files) {
    said[`file ${id}`] = String(bytesDigest(bytes));
    said[`file ${id} rest`] = String(bytesDigest(bytes.slice(at)));
    said[`file ${id} named`] = String(Number(named));
  }
  state.queues.forEach((bytes, id) => { if (bytes.length > 0) said[`queue ${id}`] = String(bytesDigest(bytes)); });
  for (const [id, waiting] of state.children) said[`child ${id}`] = String(bytesDigest(waiting));
  for (const [id, c] of state.threads) said[`thread ${id}`] = String(threadsNumber(c));
  for (const [id, digest] of state.copies) said[`copy ${id}`] = String(digest);
  said["timers"] = String(state.timers);
  if (!LACKS[language].includes(17)) said["signals"] = `${state.signals[0]} ${state.signals[1]}`;
  if (state.events > 0) said["events"] = String(state.events);
  return { said, queues: state.queues.map(({ length }) => length) };
}

/** How `actual` differs from `wanted`: a line each, none where they agree. */
export function differences(wanted: Record<string, string>, actual: Record<string, string>): string[] {
  return [...new Set([...Object.keys(wanted), ...Object.keys(actual)])].filter((key) => wanted[key] !== actual[key]).map((key) => `${key}: ${actual[key] ?? "nothing"}, not ${wanted[key] ?? "nothing"}`);
}

export const programText = (steps: readonly Step[]): string => `${steps.map((step) => step.join(" ")).join("\n")}\n`;
