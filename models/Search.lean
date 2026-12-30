import Std.Data.HashMap
/-!
# Every order of a system's steps, searched

A system is a state to start from, the steps each state may take, and what is wrong of a state. Its states are finite,
and all of them are looked at, the nearest first, up to the first wrong one, so that the way given to it is among the shortest.
-/

structure System (σ : Type) where
  start : σ
  /-- Each step from a state, as said, and where it leads. -/
  next : σ → List (String × σ)
  /-- What is wrong of the state, where anything is. -/
  wrong : σ → Option String
  /-- Whether what the system is for holds: from every state some way must lead to one where it does. -/
  good : σ → Bool

/-- What a search found: how many states, the first wrong one with the way to it, and the way to one from which none is good. -/
structure Found where
  states : Nat
  wrong : Option (String × List String)
  stuck : Option (List String)
  /-- The way to the last state come to, where there were more than are looked at: the system is likely without end. -/
  endless : Option (List String)

/-- How many states are looked at, at most. -/
def most : Nat := 1000000

partial def System.search {σ : Type} [BEq σ] [Hashable σ] [Inhabited σ] (system : System σ) : Found := Id.run do
  let mut index : Std.HashMap σ Nat := {}
  -- Of each state: the one it was first come to from, by which step; and every one that leads to it.
  let mut came : Array (Nat × String) := #[(0, "")]
  let mut states : Array σ := #[system.start]
  let mut back : Array (Array Nat) := #[#[]]
  index := index.insert system.start 0
  let way := fun (came : Array (Nat × String)) (n : Nat) => Id.run do
    let mut n := n
    let mut said : List String := []
    while n ≠ 0 do
      let (before, step) := came[n]!
      said := step :: said
      n := before
    return said
  let mut k := 0
  while k < states.size do
    if states.size > most then return { states := states.size, wrong := none, stuck := none, endless := some (way came (states.size - 1)) }
    let s := states[k]!
    for (step, t) in system.next s do
        match index[t]? with
        | some n => back := back.modify n (·.push k)
        | none =>
          let n := states.size
          index := index.insert t n
          states := states.push t
          came := came.push (k, step)
          back := back.push #[k]
          if let some why := system.wrong t then
            return { states := states.size, wrong := some (why, way came n), stuck := none, endless := none }
    k := k + 1
  let mut good : Array Bool := Array.replicate states.size false
  let mut todo : Array Nat := #[]
  for h : n in [0:states.size] do
    if system.good states[n] then
      good := good.set! n true
      todo := todo.push n
  while !todo.isEmpty do
    let n := todo.back!
    todo := todo.pop
    for b in back[n]! do
      if !good[b]! then
        good := good.set! b true
        todo := todo.push b
  return { states := states.size, wrong := none, stuck := (good.findIdx? (!·)).map (way came), endless := none }

/-- Says what the search of `system`, named `name`, found, and whether nothing was wrong. -/
def report {σ : Type} [BEq σ] [Hashable σ] [Inhabited σ] (name : String) (system : System σ) : IO Bool := do
  let found := system.search
  IO.println s!"{name}: {found.states} states"
  if let some (why, steps) := found.wrong then
    IO.println s!"  WRONG: {why}"
    for step in steps do IO.println s!"    {step}"
  if let some steps := found.stuck then
    IO.println "  STUCK, with no way on to where it is to come:"
    for step in steps do IO.println s!"    {step}"
  if let some steps := found.endless then
    IO.println "  ENDLESS, or too many to look at, the last come to by, at its end:"
    for step in steps.drop (steps.length - 30) do IO.println s!"    {step}"
  let right := found.wrong.isNone && found.stuck.isNone && found.endless.isNone
  if right then IO.println "  right"
  return right

/--
Searches each of `right`, in which nothing may be wrong, and each of `wrong`, the code without a part of it that makes it
so, in which something must be: a model that finds nothing without the part says nothing of it. 0 where all are as they are to be.
-/
def checked {σ : Type} [BEq σ] [Hashable σ] [Inhabited σ] (right wrong : List (String × System σ)) : IO UInt32 := do
  let mut code : UInt32 := 0
  for (name, system) in right do
    if !(← report name system) then code := 1
  for (name, system) in wrong do
    if ← report name system then
      IO.println "  nothing is found wrong, which should be"
      code := 1
  return code
