/**
 * Random programs of cells, one a runtime: definitions, redefinitions, updates, calls, reads, cells that do not
 * compile, that throw, that end their process, that only an interrupt stops, and that go on through a save. What each
 * must print is worked out here from a model of the session, never from the session.
 */
import { numbers } from "./fuzz.ts";
import type { Runtime } from "./tasks/task.ts";

export const RUNTIMES_OF_CELLS: readonly Runtime[] = ["python", "bun", "dotnet-script", "rust", "c", "cpp", "lean", "go"];
const M = 1_000_003;

/** What a cell must come to. */
export interface Cell {
  readonly code: string;
  /** ok: it prints out (where given); error: it ends in error; lost: it ends in error and says the session's state is lost; interrupted: it is interrupted once it runs. */
  readonly how: "ok" | "error" | "lost" | "interrupted";
  readonly out?: string;
  /** Whether the next cell must be told that state was lost. */
  readonly tells?: boolean;
}

interface Shown { readonly kind: "int" | "list" | "text" | "call"; readonly name: string; /** What a call is given. */ readonly x?: number }

/** How a runtime says each step. */
interface Tongue {
  readonly prelude: string;
  int(name: string, value: number): string;
  update(name: string, a: number, b: number, was: string): string;
  list(name: string, first: number): string;
  push(name: string, value: string, was: string): string;
  text(name: string, value: string): string;
  add(name: string, value: string, was: string): string;
  fn(name: string, a: number, b: number): string;
  put(name: string, fn: string, x: number): string;
  read(all: readonly Shown[]): string;
  readonly broken: string;
  readonly throws?: string;
  readonly exits: string;
  readonly endless: string;
  /** Adds the numbers from 0 on until the file is there, then prints "summed" if their sum is what it must be. */
  busy(stop: string): string;
  /** Whether a name can be declared again, in another cell. */
  readonly redeclares: boolean;
  /** Whether each new value is a new name, as nothing changes. */
  readonly immutable?: boolean;
  /** Whether what the session holds outlives the end of its process, as its checkpoint keeps it all. */
  readonly keepsAll?: boolean;
  /** Whether an interrupt stops the cell alone. */
  readonly soft?: boolean;
}

const q = JSON.stringify;
/** The parts of a read as a format's placeholders and its arguments. */
const parts = (all: readonly Shown[], int: string, of: (each: Shown) => readonly string[]) => ({
  format: all.map((each) => (each.kind === "int" ? `${each.name}=${int}` : each.kind === "list" ? `${each.name}=${int}:${int}` : each.kind === "text" ? `${each.name}=%TEXT%` : `${each.name}(${each.x})=${int}`)).join(" "),
  args: all.flatMap(of).join(", "),
});

const TONGUES: Readonly<Record<Runtime, Tongue>> = {
  python: {
    prelude: "import os, time",
    int: (name, value) => `${name} = ${value}`,
    update: (name, a, b) => `${name} = (${name} * ${a} + ${b}) % ${M}`,
    list: (name, first) => `${name} = [${first}]`,
    push: (name, value) => `${name}.append(${value})`,
    text: (name, value) => `${name} = ${q(value)}`,
    add: (name, value) => `${name} += ${q(value)}`,
    fn: (name, a, b) => `def ${name}(x):\n    return (x * ${a} + ${b}) % ${M}`,
    put: (name, fn, x) => `${name} = ${fn}(${x})`,
    read: (all) => `print(${all.map((each) => (each.kind === "int" ? `f"${each.name}={${each.name}}"` : each.kind === "list" ? `f"${each.name}={len(${each.name})}:{sum(${each.name})}"` : each.kind === "text" ? `f"${each.name}={${each.name}}"` : `f"${each.name}(${each.x})={${each.name}(${each.x})}"`)).join(", ")})`,
    broken: "def (",
    throws: "raise ValueError('thrown')",
    exits: "os._exit(3)",
    endless: "while True:\n    pass",
    busy: (stop) => `_n = _s = 0\nwhile _n % 65536 or not os.path.exists(${q(stop)}):\n    _s += _n\n    _n += 1\nprint('summed' if _s == _n * (_n - 1) // 2 else f'wrong: {_n} {_s}')`,
    redeclares: true,
    soft: true,
  },
  bun: {
    prelude: "const fs = require('node:fs')",
    int: (name, value) => `let ${name} = ${value}`,
    update: (name, a, b) => `${name} = (${name} * ${a} + ${b}) % ${M}`,
    list: (name, first) => `let ${name} = [${first}]`,
    push: (name, value) => `${name}.push(${value})`,
    text: (name, value) => `let ${name} = ${q(value)}`,
    add: (name, value) => `${name} += ${q(value)}`,
    fn: (name, a, b) => `function ${name}(x) { return (x * ${a} + ${b}) % ${M} }`,
    put: (name, fn, x) => `${name} = ${fn}(${x})`,
    read: (all) => `console.log([${all.map((each) => (each.kind === "int" || each.kind === "text" ? `"${each.name}=" + ${each.name}` : each.kind === "list" ? `"${each.name}=" + ${each.name}.length + ":" + ${each.name}.reduce((a, b) => a + b, 0)` : `"${each.name}(${each.x})=" + ${each.name}(${each.x})`)).join(", ")}].join(" "))`,
    broken: "let = = 3",
    throws: "throw new Error('thrown')",
    exits: "process.exit(3)",
    endless: "while (true) {}",
    busy: (stop) => `{ let n = 0n, s = 0n; while (n % 65536n !== 0n || !fs.existsSync(${q(stop)})) { s += n; n += 1n; } console.log(s === n * (n - 1n) / 2n ? 'summed' : 'wrong: ' + n + ' ' + s) }`,
    redeclares: true,
  },
  "dotnet-script": {
    prelude: "using System.IO;",
    int: (name, value) => `long ${name} = ${value};`,
    update: (name, a, b) => `${name} = (${name} * ${a} + ${b}) % ${M};`,
    list: (name, first) => `var ${name} = new List<long> { ${first} };`,
    push: (name, value) => `${name}.Add(${value});`,
    text: (name, value) => `string ${name} = ${q(value)};`,
    add: (name, value) => `${name} += ${q(value)};`,
    fn: (name, a, b) => `long ${name}(long x) => (x * ${a} + ${b}) % ${M};`,
    put: (name, fn, x) => `${name} = ${fn}(${x});`,
    read: (all) => `Console.WriteLine($"${all.map((each) => (each.kind === "int" || each.kind === "text" ? `${each.name}={${each.name}}` : each.kind === "list" ? `${each.name}={${each.name}.Count}:{${each.name}.Sum()}` : `${each.name}(${each.x})={${each.name}(${each.x})}`)).join(" ")}");`,
    broken: "int = = 3;",
    throws: "throw new Exception(\"thrown\");",
    exits: "Environment.Exit(3);",
    endless: "while (true) {}",
    busy: (stop) => `{ ulong n = 0, s = 0; while (n % 65536 != 0 || !File.Exists(${q(stop)})) { s += n; n += 1; } Console.WriteLine(s == (n % 2 == 0 ? n / 2 * (n - 1) : (n - 1) / 2 * n) ? "summed" : $"wrong: {n} {s}"); }`,
    redeclares: true,
  },
  rust: {
    prelude: "use std::path::Path;",
    int: (name, value) => `let mut ${name}: i64 = ${value};`,
    update: (name, a, b) => `${name} = (${name} * ${a} + ${b}) % ${M};`,
    list: (name, first) => `let mut ${name}: Vec<i64> = vec![${first}];`,
    push: (name, value) => `${name}.push(${value});`,
    text: (name, value) => `let mut ${name}: String = String::from(${q(value)});`,
    add: (name, value) => `${name}.push_str(${q(value)});`,
    fn: (name, a, b) => `fn ${name}(x: i64) -> i64 { (x * ${a} + ${b}) % ${M} }`,
    put: (name, fn, x) => `${name} = ${fn}(${x});`,
    read: (all) => {
      const { format, args } = parts(all, "{}", (each) => (each.kind === "int" || each.kind === "text" ? [each.name] : each.kind === "list" ? [`${each.name}.len()`, `${each.name}.iter().sum::<i64>()`] : [`${each.name}(${each.x})`]));
      return `println!("${format.replaceAll("%TEXT%", "{}")}", ${args});`;
    },
    broken: "let wrong: i64 = \"text\";",
    exits: "std::process::exit(3);",
    endless: "loop {}",
    busy: (stop) => `{ let (mut n, mut s) = (0u64, 0u64); while n % 65536 != 0 || !Path::new(${q(stop)}).exists() { s = s.wrapping_add(n); n += 1; } let half = if n % 2 == 0 { (n / 2).wrapping_mul(n - 1) } else { ((n - 1) / 2).wrapping_mul(n) }; if s == half { println!("summed") } else { println!("wrong: {} {}", n, s) } }`,
    redeclares: true,
  },
  c: {
    prelude: "#include <stdio.h>\n#include <stdlib.h>\n#include <string.h>\n#include <unistd.h>\nlong sum_of(const long *all, int n) { long s = 0; for (int i = 0; i < n; i++) s += all[i]; return s; }",
    int: (name, value) => `long ${name} = ${value};`,
    update: (name, a, b) => `${name} = (${name} * ${a} + ${b}) % ${M};`,
    list: (name, first) => `long ${name}[300] = { ${first} }; int ${name}_n = 1;`,
    push: (name, value) => `${name}[${name}_n++] = ${value};`,
    text: (name, value) => `char ${name}[4000] = ${q(value)};`,
    add: (name, value) => `strcat(${name}, ${q(value)});`,
    fn: (name, a, b) => `long ${name}(long x) { return (x * ${a} + ${b}) % ${M}; }`,
    put: (name, fn, x) => `${name} = ${fn}(${x});`,
    read: (all) => {
      const { format, args } = parts(all, "%ld", (each) => (each.kind === "int" || each.kind === "text" ? [each.name] : each.kind === "list" ? [`(long)${each.name}_n`, `sum_of(${each.name}, ${each.name}_n)`] : [`${each.name}(${each.x})`]));
      return `printf("${format.replaceAll("%TEXT%", "%s")}\\n", ${args});`;
    },
    broken: "long = = 3;",
    exits: "exit(3);",
    endless: "for (;;) ;",
    busy: (stop) => `{ unsigned long n = 0, s = 0; while (n % 65536 || access(${q(stop)}, F_OK)) { s += n; n += 1; } puts(s == (n % 2 ? (n - 1) / 2 * n : n / 2 * (n - 1)) ? "summed" : "wrong"); }`,
    redeclares: false,
  },
  cpp: {
    prelude: "#include <cstdio>\n#include <cstdlib>\n#include <iostream>\n#include <numeric>\n#include <string>\n#include <vector>\n#include <unistd.h>",
    int: (name, value) => `long ${name} = ${value};`,
    update: (name, a, b) => `${name} = (${name} * ${a} + ${b}) % ${M};`,
    list: (name, first) => `std::vector<long> ${name}{ ${first} };`,
    push: (name, value) => `${name}.push_back(${value});`,
    text: (name, value) => `std::string ${name} = ${q(value)};`,
    add: (name, value) => `${name} += ${q(value)};`,
    fn: (name, a, b) => `long ${name}(long x) { return (x * ${a} + ${b}) % ${M}; }`,
    put: (name, fn, x) => `${name} = ${fn}(${x});`,
    read: (all) => `std::cout << ${all.map((each) => (each.kind === "int" || each.kind === "text" ? `"${each.name}=" << ${each.name}` : each.kind === "list" ? `"${each.name}=" << ${each.name}.size() << ":" << std::accumulate(${each.name}.begin(), ${each.name}.end(), 0L)` : `"${each.name}(${each.x})=" << ${each.name}(${each.x})`)).join(` << " " << `)} << std::endl;`,
    broken: "long = = 3;",
    exits: "std::exit(3);",
    endless: "for (;;) ;",
    busy: (stop) => `{ unsigned long n = 0, s = 0; while (n % 65536 || access(${q(stop)}, F_OK)) { s += n; n += 1; } puts(s == (n % 2 ? (n - 1) / 2 * n : n / 2 * (n - 1)) ? "summed" : "wrong"); }`,
    redeclares: false,
  },
  lean: {
    prelude: "def summed (all : List Nat) : Nat := all.foldl (· + ·) 0",
    int: (name, value) => `def ${name} : Nat := ${value}`,
    update: (name, a, b, was) => `def ${name} : Nat := (${was} * ${a} + ${b}) % ${M}`,
    list: (name, first) => `def ${name} : List Nat := [${first}]`,
    push: (name, value, was) => `def ${name} : List Nat := ${was} ++ [${value}]`,
    text: (name, value) => `def ${name} : String := ${q(value)}`,
    add: (name, value, was) => `def ${name} : String := ${was} ++ ${q(value)}`,
    fn: (name, a, b) => `def ${name} (x : Nat) : Nat := (x * ${a} + ${b}) % ${M}\ntheorem ${name}_small (x : Nat) : ${name} x < ${M} := Nat.mod_lt _ (by decide)`,
    put: (name, fn, x) => `def ${name} : Nat := ${fn} ${x}`,
    read: (all) => `#eval IO.println s!"${all.map((each) => (each.kind === "int" || each.kind === "text" ? `${each.name}={${each.name}}` : each.kind === "list" ? `${each.name}={${each.name}.length}:{summed ${each.name}}` : `${each.name}(${each.x})={${each.name} ${each.x}}`)).join(" ")}"`,
    broken: "def : := 3",
    throws: "#eval (throw (IO.userError \"thrown\") : IO Unit)",
    exits: "#eval (IO.Process.exit 3 : IO Unit)",
    endless: "partial def spins@N@ (n : Nat) : Nat := spins@N@ (n + 1)\n#eval spins@N@ 0",
    busy: (stop) => `#eval show IO Unit from do\n  let mut n := 0\n  let mut s := 0\n  repeat\n    if n % 65536 == 0 then\n      if ← System.FilePath.pathExists ${q(stop)} then break\n    s := s + n\n    n := n + 1\n  IO.println (if s == n * (n - 1) / 2 then "summed" else s!"wrong: {n} {s}")`,
    redeclares: false,
    immutable: true,
    keepsAll: true,
  },
  go: {
    prelude: "import (\n\t\"fmt\"\n\t\"os\"\n)\nfunc sumOf(all []int64) int64 { s := int64(0); for _, x := range all { s += x }; return s }\nfmt.Print(\"\")\nvar _ = os.Args",
    int: (name, value) => `${name} := int64(${value})`,
    update: (name, a, b) => `${name} = (${name}*${a} + ${b}) % ${M}`,
    list: (name, first) => `${name} := []int64{${first}}`,
    push: (name, value) => `${name} = append(${name}, ${value})`,
    text: (name, value) => `${name} := ${q(value)}`,
    add: (name, value) => `${name} += ${q(value)}`,
    fn: (name, a, b) => `func ${name}(x int64) int64 { return (x*${a} + ${b}) % ${M} }`,
    put: (name, fn, x) => `${name} = ${fn}(${x})`,
    read: (all) => {
      const { format, args } = parts(all, "%v", (each) => (each.kind === "int" || each.kind === "text" ? [each.name] : each.kind === "list" ? [`len(${each.name})`, `sumOf(${each.name})`] : [`${each.name}(${each.x})`]));
      return `fmt.Printf("${format.replaceAll("%TEXT%", "%v")}\\n", ${args})\nvar _ = 0`;
    },
    broken: "v = = 3",
    throws: "panic(\"thrown\")",
    exits: "os.Exit(3)",
    endless: "for {}",
    busy: (stop) => `func() { var n, s uint64; for { if n%65536 == 0 { if _, err := os.Stat(${q(stop)}); err == nil { break } }; s += n; n++ }; half := n / 2 * (n - 1); if n%2 == 1 { half = (n - 1) / 2 * n }; if s == half { fmt.Println("summed") } else { fmt.Println("wrong", n, s) } }()`,
    redeclares: true,
  },
};

interface Model {
  readonly ints: Map<string, { value: number; now: string }>;
  readonly lists: Map<string, { values: number[]; now: string }>;
  readonly texts: Map<string, { value: string; now: string }>;
  readonly fns: Map<string, readonly [number, number]>;
}

export interface CellProgram {
  readonly runtime: Runtime;
  readonly seed: number;
  readonly cells: readonly Cell[];
  /** How many cells run before the save. */
  readonly before: number;
  /** The cell that runs through the save, until the file it was given is there. */
  readonly during?: Cell;
}

export interface CellOptions {
  readonly count: number;
  /** Whether cells may end the session's process or take an interrupt to end. */
  readonly rough: boolean;
  /** The file that ends the cell that runs through the save; none runs where it is not given. */
  readonly stop?: string;
  readonly before?: number;
}

/** The program of `seed` in `runtime`: its first cell the runtime's imports, its last a read of all it holds. */
export function cellProgram(runtime: Runtime, seed: number, { count, rough, stop, before }: CellOptions): CellProgram {
  const tongue = TONGUES[runtime];
  const below = numbers(seed * 8 + RUNTIMES_OF_CELLS.indexOf(runtime));
  let model: Model = { ints: new Map(), lists: new Map(), texts: new Map(), fns: new Map() };
  let names = 0;
  const cells: Cell[] = [{ code: tongue.prelude, how: "ok" }];
  const pick = <T>(all: Iterable<T>): T | undefined => {
    const list = [...all];
    return list.length === 0 ? undefined : list[below(list.length)];
  };
  const fresh = (kind: string) => `${kind}${++names}`;
  /** The name the next value of `was` goes by: its own, or a new one where nothing changes. */
  const next = (was: string) => (tongue.immutable ? `${was.replace(/_\d+$/u, "")}_${++names}` : was);
  const word = () => Array.from({ length: 1 + below(9) }, () => String.fromCharCode(97 + below(26))).join("");
  const ok = (code: string) => cells.push({ code, how: "ok" });
  const read = (all: boolean): Cell => {
    const everything: (Shown & { said: string })[] = [
      ...[...model.ints.values()].map(({ value, now }) => ({ kind: "int" as const, name: now, said: `${now}=${value}` })),
      ...[...model.lists.values()].map(({ values, now }) => ({ kind: "list" as const, name: now, said: `${now}=${values.length}:${values.reduce((a, b) => a + b, 0)}` })),
      ...[...model.texts.values()].map(({ value, now }) => ({ kind: "text" as const, name: now, said: `${now}=${value}` })),
      ...[...model.fns].map(([name, [a, b]]) => { const x = below(1000); return { kind: "call" as const, name, x, said: `${name}(${x})=${(x * a + b) % M}` }; }),
    ];
    const shown = all ? everything : everything.filter(() => below(3) === 0);
    const chosen = shown.length === 0 ? everything.slice(0, 1) : shown;
    return { code: tongue.read(chosen), how: "ok", out: chosen.map(({ said }) => said).join(" ") };
  };
  const forget = () => { model = { ints: new Map(), lists: new Map(), texts: new Map(), fns: new Map() }; };
  const declare = () => {
    const which = below(4);
    if (which === 0) { const name = fresh("v"); const value = below(M); model.ints.set(name, { value, now: name }); ok(tongue.int(name, value)); }
    else if (which === 1) { const name = fresh("l"); const first = below(1000); model.lists.set(name, { values: [first], now: name }); ok(tongue.list(name, first)); }
    else if (which === 2) { const name = fresh("t"); const value = word(); model.texts.set(name, { value, now: name }); ok(tongue.text(name, value)); }
    else { const name = fresh("f"); const a = 1 + below(999); const b = below(999); model.fns.set(name, [a, b]); ok(tongue.fn(name, a, b)); }
  };
  declare();
  while (cells.length < count - 1) {
    const step = below(100);
    const held = model.ints.size + model.lists.size + model.texts.size + model.fns.size;
    if (held === 0 || (step < 22 && held < 40)) declare();
    else if (step < 34) {
      const int = pick(model.ints.values());
      if (!int) continue;
      const [a, b] = [1 + below(999), below(999)];
      const was = int.now;
      int.now = next(was);
      int.value = (int.value * a + b) % M;
      ok(tongue.update(int.now, a, b, was));
    } else if (step < 44) {
      const list = pick(model.lists.values());
      if (!list) continue;
      const int = below(2) === 0 ? pick(model.ints.values()) : undefined;
      const value = int ? int.value : below(1000);
      const was = list.now;
      list.now = next(was);
      list.values.push(value);
      ok(tongue.push(list.now, int ? int.now : String(value), was));
    } else if (step < 50) {
      const text = pick(model.texts.values());
      if (!text || text.value.length > 3000) continue;
      const more = word();
      const was = text.now;
      text.now = next(was);
      text.value += more;
      ok(tongue.add(text.now, more, was));
    } else if (step < 56) {
      const int = pick(model.ints.values());
      const fn = pick(model.fns);
      if (!int || !fn) continue;
      const x = below(1000);
      int.now = next(int.now);
      int.value = (x * fn[1][0] + fn[1][1]) % M;
      ok(tongue.put(int.now, fn[0], x));
    } else if (step < 64) {
      // A name declared again: another value, another type, or a function of another body; refused where the language refuses it.
      const [a, b] = [1 + below(999), below(999)];
      const fn = pick(model.fns.keys());
      const int = pick(model.ints.keys());
      if (fn !== undefined && below(2) === 0) {
        if (tongue.redeclares) model.fns.set(fn, [a, b]);
        cells.push({ code: tongue.fn(fn, a, b), how: tongue.redeclares ? "ok" : "error" });
      } else if (int !== undefined) {
        const now = model.ints.get(int)?.now ?? int;
        if (!tongue.redeclares) cells.push({ code: tongue.int(now, a), how: "error" });
        else if (below(2) === 0) { model.ints.set(int, { value: a, now: int }); ok(tongue.int(int, a)); }
        else { const value = word(); model.ints.delete(int); model.texts.set(int, { value, now: int }); ok(tongue.text(int, value)); }
      }
    } else if (step < 70) cells.push({ code: tongue.broken, how: "error" });
    else if (step < 75) { if (tongue.throws) cells.push({ code: tongue.throws, how: "error" }); }
    else if (step < 78) {
      if (!rough) continue;
      cells.push({ code: tongue.exits, how: "lost" });
      if (!tongue.keepsAll) { forget(); cells.push({ code: tongue.prelude, how: "ok" }); }
    } else if (step < 79) {
      if (!rough) continue;
      cells.push({ code: tongue.endless.replaceAll("@N@", String(++names)), how: "interrupted", tells: !tongue.soft });
      if (!tongue.keepsAll && !tongue.soft) { forget(); cells.push({ code: tongue.prelude, how: "ok" }); }
    } else cells.push(read(below(3) === 0));
  }
  if (model.ints.size + model.lists.size + model.texts.size + model.fns.size === 0) declare();
  const last = read(true);
  const asked = Math.min(before ?? 3 + below(Math.max(1, cells.length - 4)), cells.length);
  // Never between the end of a session's process and the cell that declares its imports anew, which the cell that goes on through the save needs.
  const saved = cells[asked]?.code === tongue.prelude ? asked + 1 : asked;
  return { runtime, seed, cells: [...cells, last], before: saved, ...(stop !== undefined ? { during: { code: tongue.busy(stop), how: "ok" as const, out: "summed" } } : {}) };
}
