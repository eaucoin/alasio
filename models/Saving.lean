import Search
/-!
# A snapshot's memory is the memory as it was at its save point

One page of a session's memory, as alasio's gVisor saves it (`pkg/sentry/pgalloc`'s dirty.go, precopy.go and cow.go,
`pkg/sentry/kernel`'s dirty.go and precopy.go, `pkg/sentry/mm/dirty.go`), one save after another: each whole, or relative to
the image before it; at once as its tasks are paused, after rounds of copies made as they run, or copied as they run on from
its save point; and each may be given up, or fail. The page is written meanwhile by a task's stores, which fault where the page
is write-protected; by the Sentry for a task, which marks the page before it writes through a mapping of its own, and is through
before the tasks are paused; and by the Sentry on its own, which is not, but is within a round, and is stopped at a save point.
One of its own that it began before tracking starts, which marks nothing, is taken to be through before the first round reads the
page, the tasks having been paused between: the code relies on it, and only its clock's page is written so.
A page is what it was last written, counted; one read as it is written is `torn`.
-/
namespace Saving

structure Code where
  /-- A round, and a save point, write-protects the page again. -/
  arms : Bool := true
  /-- A round write-protects the page only once it took what was dirty. -/
  armsAfterSwap : Bool := true
  /-- A write captures the page first, where a save has yet to. -/
  captures : Bool := true
  /-- What the Sentry marked before a round is dirty in the next as well. -/
  carries : Bool := true
  /-- A save given up, or failed, gives back what it took as dirty. -/
  givesBack : Bool := true
  writes : Nat := 4
  saves : Nat := 2
  rounds : Nat := 2

inductive Saver
  | idle
  /-- A pre-copy's round: it took what was dirty; write-protected the page as tasks ran; paused them and did so again; is reading the page; read it. -/
  | swapped | preArmed | armed | reading (from_ : Nat) | copied
  /-- A copy-on-write save past its save point. -/
  | copying
  deriving DecidableEq, Hashable, Repr

/-- What a pre-copy's round copied the page as: not at all since it was dirty, or what it was. -/
inductive Copy
  | unknown | is (value : Nat) | torn
  deriving DecidableEq, Hashable, Repr

structure State where
  mem : Nat := 0
  writable : Bool := true
  tracked : Bool := false
  dirty : Bool := false
  /-- Marked by the Sentry since the last swap; and before it, to be dirty at the next. -/
  marked : Bool := false
  carried : Bool := false
  /-- The Sentry's write for a task, and its own, marked and yet to land; whether its own has seen a swap since its mark. -/
  forTask : Bool := false
  ownWrite : Option Bool := none
  /-- The last image, which the next save may be relative to. -/
  image : Option Nat := none
  saver : Saver := .idle
  round : Nat := 0
  /-- Of the save under way: whether it is relative to the last image; whether what it took was dirty; its copy; the page at its save point; whether it has yet to capture it, and as what it did. -/
  delta : Bool := false
  took : Bool := false
  copy : Copy := .unknown
  point : Nat := 0
  pending : Bool := false
  captured : Nat := 0
  saves : Nat := 0
  wrong : Option String := none
  deriving DecidableEq, Hashable, Repr, Inhabited

abbrev Steps := List (String × State)

/-- The mark made before a write, once a save has captured what it has yet to of the page. -/
def State.mark (code : Code) (s : State) (sentry : Bool) : State :=
  let s := if s.pending && code.captures then { s with pending := false, captured := s.mem } else s
  if s.tracked then { s with dirty := true, marked := s.marked || sentry } else s

def writes (code : Code) (s : State) : Steps :=
  let write (s : State) : State := { s with mem := s.mem + 1 }
  (if s.mem < code.writes then
    [if s.writable then ("a task writes the page", write s) else ("a task's write faults, and is marked", { s.mark code false with writable := true })]
    ++ (if !s.forTask then [("the Sentry marks the page, to write it for a task", { s.mark code true with forTask := true })] else [])
    ++ (if s.ownWrite.isNone then [("the Sentry marks the page, to write it on its own", { s.mark code true with ownWrite := some false })] else [])
  else [])
  ++ (if s.forTask then [("the Sentry writes it for the task", { write s with forTask := false })] else [])
  ++ (if s.ownWrite.isSome then [("the Sentry writes it on its own", { write s with ownWrite := none })] else [])

/-- Takes what is dirty, and starts anew. -/
def State.swap (code : Code) (s : State) (paused : Bool) : State × Bool :=
  ({ s with dirty := false, marked := false, carried := !paused && s.marked && code.carries, ownWrite := s.ownWrite.map fun _ => true }, s.dirty || s.carried)

def State.arm (code : Code) (s : State) : State := if code.arms && s.tracked then { s with writable := false } else s

/-- The save is through, its image `value`; the next may be relative to it. -/
def State.saved (s : State) (value : Option Nat) (from_ : Nat) : State :=
  { s with image := value, saver := .idle, round := 0, delta := false, took := false, copy := .unknown, point := 0, pending := false, captured := 0, saves := s.saves + 1,
           wrong := if value = some from_ then none else some s!"the image has the page as {repr value}, which was {from_} at its save point" }

def State.givenUp (code : Code) (s : State) : State :=
  { s with saver := .idle, round := 0, delta := false, took := false, copy := .unknown, point := 0, pending := false, captured := 0, saves := s.saves + 1,
           dirty := s.dirty || (s.took && code.givesBack) }

/-- What a round's swap did: what was dirty is no longer known, until it is copied. -/
def round (code : Code) (s : State) (delta : Bool) : State :=
  let s := if code.armsAfterSwap then s else s.arm code
  let (s', took) := s.swap code false
  { s' with delta, saver := .swapped, round := s.round + 1, took := s.took || took, copy := if took then .unknown else s.copy }

def saver (code : Code) (s : State) : Steps :=
  -- A save point: the tasks paused, what the Sentry writes for them through, and what it writes on its own stopped.
  let still := !s.forTask && s.ownWrite.isNone
  let between := !s.forTask && s.ownWrite ≠ some true
  match s.saver with
  | .idle => if s.saves ≥ code.saves then [] else
    let deltas := if s.image.isSome then [false, true] else [false]
    deltas.flatMap fun delta =>
      let kind := if delta then "relative to the last" else "whole"
      -- Rounds: what tracking just started takes no swap, as the first copies the page whole.
      (if !s.tracked then (if s.ownWrite.isSome then [] else [(s!"a pre-copy starts, tracking what is written, for an image {kind}", { s with tracked := true, delta, saver := .swapped, round := 1 })])
        else if between then [(s!"a pre-copy starts, for an image {kind}", round code s delta)] else [])
      ++ (if still then
        let (s', took) := s.swap code true
        let clean := delta && !took
        [(s!"the tasks are paused, and an image {kind} saved", (({ s' with tracked := true, took }.arm code).saved (if clean then s.image else some s.mem) s.mem)),
         (s!"the tasks are paused for a save point, and run on as an image {kind} is copied",
           { ({ s' with tracked := true, took }.arm code) with delta, saver := .copying, point := s.mem, pending := !clean, captured := if clean then s.image.getD 0 else 0 })]
        else [])
  | .swapped => [("the page is write-protected as tasks run", { (if code.armsAfterSwap then s.arm code else s) with saver := .preArmed })]
  | .preArmed => if s.forTask then [] else [("the tasks are paused, and the page write-protected again", { (if code.armsAfterSwap then s.arm code else s) with saver := .armed })]
  | .armed =>
    -- The first round of an image saved whole copies the page whatever was dirty; every other, what was.
    if s.copy = .unknown && (s.took || !s.delta) then [("the round reads the page", { s with saver := .reading s.mem })] else [("the round has nothing to copy", { s with saver := .copied })]
  | .reading from_ => [("the round has read it", { s with saver := .copied, copy := if s.mem = from_ then .is from_ else .torn })]
  | .copied =>
    (if s.round < code.rounds && between then [("another round starts", round code s s.delta)] else [])
    ++ (if still then
      let (s', last) := s.swap code true
      let value := if last then some s.mem else match s.copy with
        | .is value => some value
        | .torn => none
        | .unknown => if s.delta then s.image else some s.mem
      [("the tasks are paused, and what is dirty saved with the copies", ({ s' with took := s.took || last }.arm code).saved value s.mem)] else [])
  | .copying =>
    (if s.pending then [("the copier captures the page", { s with pending := false, captured := s.mem })]
    else [("the image is written", s.saved (some s.captured) s.point)])

def system (code : Code) : System State where
  start := {}
  next s := writes code s ++ saver code s ++ (if s.saver matches .idle then [] else [("the save is given up, or fails", (s.givenUp code).arm code)])
  wrong s := s.wrong
  good s := s.saves = code.saves

end Saving

open Saving in
def main : IO UInt32 :=
  let named := List.map fun (name, code) => (name, system code)
  checked
    (named [
      ("two saves, of two rounds at most", {}),
      ("three saves", { saves := 3, writes := 3 }),
      ("rounds enough for a write to be dirty in one alone", { rounds := 3 })])
    (named [
      ("where the page is not write-protected again", { arms := false }),
      ("where it is before what was dirty is taken", { armsAfterSwap := false }),
      ("where a write captures nothing", { captures := false }),
      ("where what the Sentry marked is dirty in one round alone", { carries := false }),
      ("where a save given up keeps what it took", { givesBack := false, saves := 3 })])
