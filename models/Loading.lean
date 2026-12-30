import Search
/-!
# No page is used before it is loaded, nor changed by its load after

Two pages of a session's memory loaded as it runs, as alasio's gVisor restores it (`pkg/sentry/pgalloc/save_restore.go`): read
by its loader each once, in any order, and first where a goroutine awaits them. Two goroutines use the pages, each one after the
other, waiting for each to be loaded: on a waiter taken from a pool, which the loader wakes as the page is loaded, and which
is woken as the goroutine is cut short, as a signal does its task. A page may be zeroed (decommitted) before its read starts, or
as it is under way; and the store may fail, after which no other page is loaded.
-/
namespace Loading

structure Code where
  /-- A goroutine woken makes sure that its page is loaded, or that it was cut short itself. -/
  checks : Bool := true
  /-- A page zeroed as its read is under way is zeroed again once it is through. -/
  zeroesAgain : Bool := true
  /-- A page zeroed before its read started is not read. -/
  forgets : Bool := true
  /-- A loader that fails wakes every goroutine that waits. -/
  wakesAll : Bool := true
  cuts : Nat := 1
  zeroes : Nat := 1
  fails : Bool := false

inductive Held
  | zero | image | written
  deriving DecidableEq, Hashable, Repr

inductive Load
  | unread
  /-- Its read is under way; it has written the page, or not; the page was zeroed since it started. -/
  | reading (wrote zeroed : Bool)
  | loaded
  deriving DecidableEq, Hashable, Repr

structure Page where
  load : Load := .unread
  holds : Held := .zero
  /-- What it is to hold, once it is loaded. -/
  should : Held := .image
  deriving DecidableEq, Hashable, Repr, Inhabited

/-- A waiter: whether it was woken since last waited on; cut short; and awaits its page still. -/
structure Waiter where
  woken : Bool := false
  cut : Bool := false
  pending : Bool := false
  page : Nat := 0
  free : Bool := true
  deriving DecidableEq, Hashable, Repr, Inhabited

/-- Where a goroutine is with the page it is to use: about to look whether it is loaded; asleep on its waiter; through with it, but reached by a cut yet; to use the page. -/
inductive At
  | looks | sleeps (waiter : Nat) | leaves (waiter : Nat) (cut : Bool) | uses
  deriving DecidableEq, Hashable, Repr

structure User where
  page : Nat
  at_ : At := .looks
  /-- How many pages it has yet to use, this one included. -/
  left : Nat := 2
  deriving DecidableEq, Hashable, Repr, Inhabited

structure State where
  pages : List Page := [{}, {}]
  waiters : List Waiter := [{}, {}]
  users : List User := [{ page := 0 }, { page := 1 }]
  /-- The waiters whose pages are loaded, which the loader has yet to wake. -/
  waking : List Nat := []
  failed : Bool := false
  cuts : Nat := 0
  zeroes : Nat := 0
  wrong : Option String := none
  deriving DecidableEq, Hashable, Repr, Inhabited

abbrev Steps := List (String × State)

def State.page! (s : State) (p : Nat) (f : Page → Page) : State := { s with pages := s.pages.modify p f }
def State.waiter! (s : State) (w : Nat) (f : Waiter → Waiter) : State := { s with waiters := s.waiters.modify w f }
def State.user! (s : State) (u : Nat) (at_ : At) : State := { s with users := s.users.modify u ({ · with at_ }) }
/-- The waiters of the page have nothing to wait for: those that did, to be woken. -/
def State.unwait (s : State) (p : Nat) : State × List Nat :=
  let of := s.waiters.zipIdx.filterMap fun (w, i) => if w.pending && w.page = p then some i else none
  (of.foldl (fun s i => s.waiter! i ({ · with pending := false })) s, of)

def user (code : Code) (s : State) (u : Nat) (r : User) : Steps :=
  if r.left = 0 then [] else
  let p := s.pages[r.page]!
  let done (s : State) : State := { s with users := s.users.set u { page := 1 - r.page, left := r.left - 1 } }
  match r.at_ with
  | .looks =>
    if p.load = .loaded then [(s!"{u} finds page {r.page} loaded", s.user! u .uses)]
    else if s.failed then [(s!"{u} is refused page {r.page}, which is never loaded", done s)]
    -- Any free waiter of the pool may be the one it gets.
    else s.waiters.zipIdx.filterMap fun (w, i) => if w.free then
      some (s!"{u} awaits page {r.page} on waiter {i}", (s.waiter! i fun w => { w with cut := false, pending := true, page := r.page, free := false }).user! u (.sleeps i)) else none
  | .sleeps i =>
    let w := s.waiters[i]!
    if !w.woken then [] else
    let s := s.waiter! i ({ · with woken := false })
    if w.cut && w.pending then [(s!"{u} wakes, cut short", (s.waiter! i ({ · with pending := false })).user! u (.leaves i true))]
    else if w.pending && code.checks then [(s!"{u} wakes, and waits on", s)]
    -- Its page, not loaded as the loader failed, is refused it.
    else [(s!"{u} wakes, its page taken to be loaded", s.user! u (.leaves i (s.failed && p.load ≠ .loaded)))]
  | .leaves i refused => [(s!"{u} gives waiter {i} back", let s := s.waiter! i ({ · with free := true }); if refused then done s else s.user! u .uses)]
  | .uses =>
    let used (say : String) (s : State) : String × State := (say, done (if p.load = .loaded then s else { s with wrong := s!"page {r.page} is used before it is loaded" }))
    [used s!"{u} reads page {r.page}" (if p.holds = p.should then s else { s with wrong := s!"page {r.page} is read as {repr p.holds}, and should be {repr p.should}" }),
     used s!"{u} writes page {r.page}" (s.page! r.page ({ · with holds := .written, should := .written }))]

def loader (code : Code) (s : State) : Steps :=
  (match s.waking with
  | i :: rest => [(s!"the loader wakes waiter {i}", { s with waking := rest }.waiter! i ({ · with woken := true }))]
  | [] => if s.failed then [] else
    (s.pages.zipIdx.flatMap fun (p, n) => match p.load with
      | .unread => [(s!"the loader reads page {n}", s.page! n ({ · with load := .reading false false }))]
      | .reading false zeroed => [(s!"page {n}'s read writes it", s.page! n ({ · with load := .reading true zeroed, holds := .image }))]
      | .reading true zeroed =>
        let (s, waking) := (s.page! n fun p => { p with load := .loaded, holds := if zeroed && code.zeroesAgain then .zero else p.holds }).unwait n
        [(s!"page {n} is loaded", { s with waking })]
      | .loaded => [])
    ++ (if code.fails then
      let (s', waking) := [0, 1].foldl (fun (s, all) n => let (s, w) := s.unwait n; (s, all ++ w)) (s, [])
      [("the store fails, and loading ends", if code.wakesAll then { s' with failed := true, waking } else { s with failed := true })] else []))

def others (code : Code) (s : State) : Steps :=
  (if s.cuts < code.cuts then s.users.zipIdx.filterMap fun (r, u) => match r.at_ with
    | .sleeps i | .leaves i _ => if r.left = 0 then none else some (s!"{u} is cut short", { s with cuts := s.cuts + 1 }.waiter! i ({ · with cut := true, woken := true }))
    | _ => none
  else [])
  ++ (if s.zeroes < code.zeroes then s.pages.zipIdx.filterMap fun (p, n) =>
    let zero (load : Load) := { s with zeroes := s.zeroes + 1 }.page! n fun p => { p with load, holds := .zero, should := .zero }
    match p.load with
    | .unread => if code.forgets then
        let (s, waking) := (zero .loaded).unwait n
        some (s!"page {n} is zeroed, and not to be read", { s with waking := s.waking ++ waking })
      else some (s!"page {n} is zeroed, and is to be read yet", zero .unread)
    | .reading wrote _ => some (s!"page {n} is zeroed as it is read", zero (.reading wrote true))
    | .loaded => some (s!"page {n} is zeroed", zero .loaded)
  else [])

def system (code : Code) : System State where
  start := {}
  next s := (s.users.zipIdx.flatMap fun (r, u) => user code s u r) ++ loader code s ++ others code s
  wrong s := s.wrong
  good s := s.users.all (·.left = 0)

end Loading

open Loading in
def main : IO UInt32 :=
  let named := List.map fun (name, code) => (name, system code)
  checked
    (named [
      ("one cut short, a page zeroed", {}),
      ("two cut short", { cuts := 2, zeroes := 0 }),
      ("two zeroed", { cuts := 0, zeroes := 2 }),
      ("the store fails", { fails := true })])
    (named [
      ("where a goroutine takes any wake for its page's", { checks := false, zeroes := 0 }),
      ("where a page zeroed as it is read is not zeroed again", { zeroesAgain := false }),
      ("where a page zeroed is read yet", { forgets := false }),
      ("where a loader that fails wakes none", { wakesAll := false, fails := true })])
