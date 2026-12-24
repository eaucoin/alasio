/**
 * The Lean tasks. A Lean session holds its environment, what was imported, defined and proven, and runs
 * nothing between execs, so none can watch its own pause: a small Python session beside it does (`beside`), and
 * answers `baseline`, `mark` and `gaps` in its place.
 */
import type { Task } from "./task.ts";

const said = (memory: string, why: string) => `#eval show IO Unit from do
  let same := ${memory}
  let kib := ((((← IO.FS.readFile "/proc/self/status").splitOn "\\n").filter (fun l => l.startsWith "VmRSS")).map (fun l => ((l.toList.filter Char.isDigit).asString.toNat?).getD 0)).headD 0
  IO.println ("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"memory\\":" ++ toString same ++ ",\\"children\\":null,\\"file\\":null,\\"socket\\":null,\\"running\\":null,\\"rss_bytes\\":" ++ toString (kib * 1024) ++ ",\\"failures\\":[" ++ (if same then "" else "\\"${why}\\"") ++ "]}")`;
const first = (right: string) => `#eval IO.println ("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"right\\":" ++ toString (${right}) ++ "}")`;
const installed = `#eval IO.println "BENCH:{\\"marker\\":\\"@MARKER@\\",\\"pids\\":[],\\"rss_bytes\\":0}"`;
const nothing = { baseline: "", mark: "", gaps: "" };

export const LEAN_TASKS: Readonly<Record<string, Task>> = {
  // A small theory and `size` definitions on it, each with a theorem proven of it.
  "lean-definitions": {
    runtime: "lean",
    beside: true,
    define: [
      `inductive Tree where
  | leaf : Tree
  | node : Tree → Nat → Tree → Tree
deriving Repr
def Tree.size : Tree → Nat
  | .leaf => 0
  | .node l _ r => l.size + 1 + r.size
def Tree.mirror : Tree → Tree
  | .leaf => .leaf
  | .node l v r => .node r.mirror v l.mirror
theorem Tree.size_mirror (t : Tree) : t.mirror.size = t.size := by
  induction t with
  | leaf => rfl
  | node l v r hl hr => simp [Tree.mirror, Tree.size, hl, hr]; omega
theorem Tree.mirror_mirror (t : Tree) : t.mirror.mirror = t := by
  induction t with
  | leaf => rfl
  | node l v r hl hr => simp [Tree.mirror, hl, hr]
def Tree.insert (v : Nat) : Tree → Tree
  | .leaf => .node .leaf v .leaf
  | .node l w r => if v < w then .node (l.insert v) w r else .node l w (r.insert v)
def grown (n : Nat) : Tree := (List.range n).foldl (fun t i => t.insert (i * 7919 % 1009)) .leaf`,
      "@DEFINITIONS@",
      installed,
    ],
    calls: {
      ...nothing,
      first: first("(grown 100).size == 100 && value0 3 == 3"),
      verify: `example (t : Tree) : t.mirror.mirror.size = t.size := by rw [Tree.mirror_mirror]\n@THEOREMS@\n${said("(grown 500).mirror.size == 500 && @VALUES@", "a definition is not as made")}`,
    },
  },
  // Lean's own library, whole: 200,000 constants, read from its files mapped into memory.
  "lean-library": {
    runtime: "lean",
    beside: true,
    define: [
      "import Lean\nopen Lean Meta Elab",
      `def countAll : CoreM (Nat × UInt64) := do
  let env ← getEnv
  return env.constants.map₁.fold (fun (n, h) name info => (n + 1, h + name.hash * 31 + info.type.hash + (match info.value? with | some v => v.hash | none => 7))) (0, 0)`,
      `open Lean Elab Command in
#eval show CommandElabM Unit from do
  let (n, h) ← liftCoreM countAll
  elabCommand (← \`(def $(mkIdent \`wasCount) : Nat := $(quote n)))
  elabCommand (← \`(def $(mkIdent \`wasHash) : Nat := $(quote h.toNat)))`,
      installed,
    ],
    calls: {
      ...nothing,
      first: `#eval show MetaM Unit from do
  let t ← inferType (mkConst \`\`Nat.add_comm)
  IO.println ("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"right\\":" ++ toString t.isForall ++ "}")`,
      verify: `#eval show CoreM Unit from do
  let (n, h) ← countAll
  let same := n == wasCount && h.toNat == wasHash
  let kib := ((((← IO.FS.readFile "/proc/self/status").splitOn "\\n").filter (fun l => l.startsWith "VmRSS")).map (fun l => ((l.toList.filter Char.isDigit).asString.toNat?).getD 0)).headD 0
  IO.println ("BENCH:{\\"marker\\":\\"@MARKER@\\",\\"memory\\":" ++ toString same ++ ",\\"children\\":null,\\"file\\":null,\\"socket\\":null,\\"running\\":null,\\"rss_bytes\\":" ++ toString (kib * 1024) ++ ",\\"failures\\":[" ++ (if same then "" else "\\"the library is not as loaded\\"") ++ "]}")`,
    },
  },
  // One exec that goes on proving, theorem after theorem, while the sandbox is saved and restored, until a file says to stop.
  "lean-search": {
    runtime: "lean",
    beside: true,
    define: ["import Lean\nopen Lean Meta Elab", installed],
    running: `set_option maxHeartbeats 0 in
open Lean Elab Command in
#eval show CommandElabM Unit from do
  let stop : System.FilePath := "@STOP@"
  let mut n := 0
  let mut bad := 0
  while !(← stop.pathExists) do
    n := n + 1
    let a := Syntax.mkNumLit (toString (n % 97 + 3))
    let b := Syntax.mkNumLit (toString (n % 89 + 2))
    elabCommand (← \`(example (x y z : Nat) (h : x < y) (g : y ≤ $b * z) : $a * x + $a ≤ $a * ($b * z) := by
      have : x + 1 ≤ $b * z := by omega
      calc $a * x + $a = $a * (x + 1) := by omega
        _ ≤ $a * ($b * z) := Nat.mul_le_mul_left _ this))
    -- And one that is not so, which must go on failing.
    let wrongs := (← get).messages.hasErrors
    if wrongs then bad := bad + 1
    elabCommand (← \`(example : $a + $b = $b + $a + 1 := by decide))
    unless (← get).messages.hasErrors do bad := bad + 1
    modify fun s => { s with messages := {}, infoState := {} }
  IO.println ("BENCH:{\\"rounds\\":" ++ toString n ++ ",\\"bad\\":" ++ toString bad ++ "}")`,
    calls: { ...nothing, first: "", verify: "" },
  },
};

/** The definitions task's cells with its \`size\` definitions in them, twenty to a cell. */
export function withDefinitions(task: Task, size: number): Task {
  const one = (i: number) => `def value${i} (n : Nat) : Nat := ${i === 0 ? "n" : `value${i - 1} n + ${i % 13}`}\ntheorem value${i}_grows (n : Nat) : n ≤ value${i} n := by ${i === 0 ? "simp [value0]" : `have := value${i - 1}_grows n; simp only [value${i}]; omega`}`;
  const all = Array.from({ length: size }, (_, i) => one(i));
  const cells = Array.from({ length: Math.ceil(size / 20) }, (_, i) => all.slice(i * 20, i * 20 + 20).join("\n"));
  const last = size - 1;
  const total = Array.from({ length: size }, (_, i) => i % 13).reduce((sum, each) => sum + each, 0);
  return {
    ...task,
    define: task.define.flatMap((cell) => (cell === "@DEFINITIONS@" ? cells : [cell])),
    calls: { ...task.calls, verify: task.calls.verify.replace("@THEOREMS@", `example : 5 ≤ value${last} 5 := value${last}_grows 5`).replace("@VALUES@", `value${last} 5 == ${5 + total}`) },
  };
}
