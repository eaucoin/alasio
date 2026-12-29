import Search
/-!
# Who owns a session

Two gateways bind and release one session by a Lease, whose every write is conditioned on the version that was
read (`src/binder/binder.ts`, `src/binder/bindings.ts`), and save and restore it (`src/gateway/snapshots.ts`).
Each step here is one call of theirs that another's may come between. All orders of the steps are searched.

A version is not counted: a gateway remembers whether the Lease is still as it read or wrote it (`cur`),
which any other's write of the Lease ends. So the states are finite.

What is left out: freezing and thawing, promotes, forks, and compaction.

`lake exe ownership` searches the code as it is, which must be right however a gateway ends or is cut off, and the code
without each thing that makes it so, which the search must find wrong. The code itself is run in orders drawn at
random, with what is left out here but promotes and forks, by `test/gateway-orders.test.ts`.
-/
namespace Ownership

/-- What of the code is modelled: as it is, or without a part of it. -/
structure Code where
  /-- A bind that finds a release whose gateway stopped renewing it finishes that release, rather than delete its pod unsaved. -/
  bindFinishesRelease : Bool := true
  /-- A release that finds its pod's sandbox ended takes the snapshot the store holds of that pod, where it holds one. -/
  adoptsCommitted : Bool := true
  /-- A bind that takes over another's adopts the pod that one had restored and let run, rather than delete it. -/
  adoptsResumed : Bool := true
  /-- A bind makes sure the Lease is its own still just before it deletes a pod, or writes what the workspace was released into; and so does a release. -/
  confirms : Bool := true
  /-- A gateway tells a request's stamp of the Lease, which moves its version, from another's taking it. -/
  tellsStamps : Bool := true
  /-- A release takes on one whose gateway stopped renewing it. -/
  releaseTakesOn : Bool := true
  /-- Gateways that die, and Leases that lapse though their gateway lives, as one cut off from the API server lets them, at most. -/
  crashes : Nat := 1
  lapses : Nat := 0

inductive Phase
  | running
  /-- Its node's agent saves it: it runs no more of the session. -/
  | saving
  /-- Its sandbox ended with its save. -/
  | ended
  | gone
  deriving DecidableEq, Hashable, Repr

/-- A pod: how it stands, and which of the session's states it holds. -/
structure Pod where
  phase : Phase
  holds : Nat
  /-- Restored, and let run: its readiness says so. -/
  resumed : Bool := false
  /-- Its save is in the store. -/
  stored : Bool := false
  deriving DecidableEq, Hashable, Repr

/-- A snapshot: the pod it was taken of, and the state it holds. -/
structure Snapshot where
  pod : Nat
  holds : Nat
  deriving DecidableEq, Hashable, Repr

structure Lease where
  holder : Option Nat := none
  releasing : Bool := false
  released : Bool := false
  /-- Not renewed for as long as makes it another's to take. -/
  stale : Bool := false
  deriving DecidableEq, Hashable, Repr

/-- Where a gateway is in a bind or a release; `cur` says whether the Lease is still as it knows it. -/
inductive At
  | idle
  | bindLook
  /-- It found a release that nobody renews, and is about to delete its pod, then its Lease. -/
  | bindDrops (pod : Nat) (cur : Bool)
  | bindDropped (cur : Bool)
  /-- It holds the Lease, and is to get a pod. -/
  | bindPod (cur over : Bool)
  /-- It made the pod of what the workspace was released into; then the pod runs, and says so; then the record is cleared. -/
  | bindMade (pod : Nat) (cur : Bool)
  | bindResumed (pod : Nat) (cur : Bool)
  | bindHold (pod : Nat) (cur : Bool)
  /-- It marked the Lease releasing. `again`: for a bind, which it goes on with after. -/
  | save (pod : Nat) (cur again : Bool)
  | saveAsked (pod : Nat) (cur again : Bool)
  | saved (pod : Nat) (cur again : Bool)
  | ending (pod : Nat) (cur again : Bool)
  | letGo (cur again : Bool)
  | dead
  deriving DecidableEq, Hashable, Repr

structure State where
  lease : Option Lease := none
  pods : List Pod := []
  /-- The store's current snapshot. -/
  store : Option Snapshot := none
  /-- What the workspace was recorded released into. -/
  record : Option Snapshot := none
  gateways : List At := [.idle, .idle]
  /-- The session's latest state that its person was answered from. -/
  latest : Nat := 0
  /-- The pod the last bind through gave. -/
  route : Option Nat := none
  crashes : Nat := 0
  lapses : Nat := 0
  stamped : Bool := false
  /-- What went wrong, first. -/
  wrong : Option String := none
  deriving DecidableEq, Hashable, Repr, Inhabited

def mostPods : Nat := 3
def mostWrites : Nat := 2

/-- The gateway `i` now at `a`. -/
def State.at (s : State) (i : Nat) (a : At) : State := { s with gateways := s.gateways.set i a }

def At.moved : At → At
  | .bindDrops p _ => .bindDrops p false
  | .bindDropped _ => .bindDropped false
  | .bindPod _ o => .bindPod false o
  | .bindMade p _ => .bindMade p false
  | .bindResumed p _ => .bindResumed p false
  | .bindHold p _ => .bindHold p false
  | .save p _ a => .save p false a
  | .saveAsked p _ a => .saveAsked p false a
  | .saved p _ a => .saved p false a
  | .ending p _ a => .ending p false a
  | .letGo _ a => .letGo false a
  | a => a

/-- The Lease written: every gateway that knew it knows it no more, but for the writer, whose place is set after. -/
def State.lease! (s : State) (lease : Option Lease) : State :=
  { s with lease, gateways := s.gateways.map At.moved }

def State.pod! (s : State) (p : Nat) (f : Pod → Pod) : State := { s with pods := s.pods.modify p f }
def State.phase (s : State) (p : Nat) : Phase := (s.pods[p]?.map (·.phase)).getD .gone

def remove (s : State) (p : Nat) : State := s.pod! p ({ · with phase := .gone })

/-- A bind through, its session served by the pod `p`: wrong where that is not the session as its person last had it. -/
def serve (s : State) (p : Nat) : State :=
  let holds := (s.pods[p]?.map (·.holds)).getD 0
  let two := s.pods.zipIdx.any fun (pod, i) => i != p && pod.phase = .running && s.route = some i
  { s with
    route := some p
    wrong := s.wrong <|> (if two then some "two pods of the session run and are served" else none)
      <|> (if holds ≠ s.latest then some s!"the session came back as it was at {holds}, not at {s.latest}" else none) }

/-- Whether a gateway alive renews the Lease now, or is about to let it go, one call away. -/
def renewed (s : State) : Bool := s.gateways.any fun
  | .bindPod c _ | .bindMade _ c | .bindResumed _ c | .bindHold _ c | .save _ c _ | .saveAsked _ c _ | .saved _ c _ | .ending _ c _ | .letGo c _ | .bindDropped c => c
  | _ => false

abbrev Steps := List (String × State)

/-- A release's first step, of the Lease as it is now: it marks it, or finds none to release. -/
def releaseLook (code : Code) (s : State) (i : Nat) : Steps :=
  match s.lease with
  | some l =>
    match l.holder with
    | some p =>
      if l.releasing && !(l.stale && code.releaseTakesOn) then []
      else
        let to := if l.released then At.ending p true false else At.save p true false
        [(s!"gateway {i} marks the session releasing", (s.lease! (some { l with releasing := true, stale := false })).at i to)]
    | none => []
  | none => []

def bindLook (code : Code) (s : State) (i : Nat) : Steps :=
  match s.lease with
  | none => [(s!"gateway {i} makes the Lease, to bind", (s.lease! (some {})).at i (.bindPod true false))]
  | some l =>
    match l.holder with
    | none => if l.stale then [(s!"gateway {i} takes over a bind nobody renews", (s.lease! (some {})).at i (.bindPod true true))] else []
    | some p =>
      if l.releasing then
        if !l.stale then []
        else if code.bindFinishesRelease then
          let to := if l.released then At.ending p true true else At.save p true true
          [(s!"gateway {i}, to bind, takes on a release nobody renews", (s.lease! (some { l with stale := false })).at i to)]
        else [(s!"gateway {i}, to bind, finds a release nobody renews", s.at i (.bindDrops p true))]
      else match s.phase p with
        | .running | .saving => [(s!"gateway {i} finds the session bound to pod {p}, and serves it", (serve s p).at i .idle)]
        | .ended => []
        | .gone => [(s!"gateway {i} finds the session's pod gone, and lets its Lease go", (s.lease! none).at i .bindLook)]

/-- After a release: idle, or on with the bind it was made for. -/
def after (again : Bool) : At := if again then .bindLook else .idle

/-- What the gateway `i` may do next. -/
def gateway (code : Code) (s : State) (i : Nat) (a : At) : Steps :=
  match a with
  | .dead => []
  | .idle => (s!"gateway {i} is asked to bind", s.at i .bindLook) :: releaseLook code s i
  | .bindLook => bindLook code s i
  | .bindDrops p cur => [(s!"gateway {i} deletes pod {p}, unsaved", (remove s p).at i (.bindDropped cur))]
  | .bindDropped cur => [(s!"gateway {i} lets the Lease go, where it is as it read it", (if cur then s.lease! none else s).at i .bindLook)]
  | .bindPod cur over =>
    let bound := (List.range s.pods.length).filter fun p => s.phase p ≠ .gone
    let adopted := if code.adoptsResumed && over && cur then bound.find? fun p => s.phase p = .running && (s.pods[p]?.any (·.resumed)) else none
    match adopted with
    | some p => [(s!"gateway {i} adopts pod {p}, restored and running", { s with record := none, store := none }.at i (.bindHold p cur))]
    | none =>
    if code.confirms && !cur then [(s!"gateway {i} finds the Lease another's", s.at i .bindLook)] else
    -- Any pod bound before is deleted first; then one made of what the workspace was released into.
    let s := bound.foldl remove s
    if s.pods.length ≥ mostPods then []
    else
      let p := s.pods.length
      match s.record with
      | some r =>
        -- Restored only where bayma's state is still what its save caught.
        if r.holds = s.latest then [(s!"gateway {i} makes pod {p}, of the session's snapshot", { s with pods := s.pods ++ [Pod.mk .running r.holds false false] }.at i (.bindMade p cur))]
        else [(s!"gateway {i} finds the snapshot recorded outlived, and starts pod {p} with none", { s with pods := s.pods ++ [Pod.mk .running 0 false false], record := none, store := none }.at i (.bindHold p cur))]
      | none => [(s!"gateway {i} starts pod {p} with no snapshot", { s with pods := s.pods ++ [Pod.mk .running 0 false false] }.at i (.bindHold p cur))]
  | .bindMade p cur =>
    if s.phase p = .gone then [(s!"gateway {i} finds pod {p} gone", s.at i .bindLook)]
    else [(s!"gateway {i} lets pod {p} run, which says so", (s.pod! p ({ · with resumed := true })).at i (.bindResumed p cur))]
  | .bindResumed p cur => if code.confirms && !cur then [(s!"gateway {i} finds the Lease another's", s.at i .bindLook)] else [(s!"gateway {i} clears the record", { s with record := none, store := none }.at i (.bindHold p cur))]
  | .bindHold p cur =>
    if cur then [(s!"gateway {i} names pod {p} the Lease's, and serves it", (serve (s.lease! (some { holder := some p })) p).at i .idle)]
    else [(s!"gateway {i} finds the Lease another's", s.at i .bindLook)]
  | .save p cur again =>
    if code.confirms && !cur then [(s!"gateway {i} finds its release another's", s.at i (after again))] else
    if s.record.any (·.pod = p) then [(s!"gateway {i} finds pod {p} saved and recorded already", s.at i (.saved p cur again))]
    else match s.phase p with
      | .running => [(s!"gateway {i} asks for pod {p} to be saved", (s.pod! p ({ · with phase := .saving })).at i (.saveAsked p cur again))]
      -- One save of a workspace runs at a time: one asked while it runs is that one.
      | .saving => [(s!"gateway {i} asks for pod {p} to be saved, as it is already", s.at i (.saveAsked p cur again))]
      | _ =>
        if code.adoptsCommitted && s.store.any (·.pod = p) then [(s!"gateway {i} records the snapshot the store holds of pod {p}", { s with record := s.store }.at i (.saved p cur again))]
        else [(s!"gateway {i} finds pod {p} ended, and forgets its snapshots", { s with store := none }.at i (.saved p cur again))]
  | .saveAsked p cur again =>
    if code.confirms && !cur then [(s!"gateway {i} finds its release another's", s.at i (after again))] else
    match s.pods[p]? with
    | some pod => if pod.stored then [(s!"gateway {i} records pod {p}'s snapshot", { s with record := some (Snapshot.mk p pod.holds) }.at i (.saved p cur again))]
      else if pod.phase = .gone then [(s!"gateway {i} hears pod {p} went as it was saved", s.at i (.save p cur again))] else []
    | none => []
  | .saved p cur again =>
    match s.lease with
    | some l => if cur then [(s!"gateway {i} marks the session released", (s.lease! (some { l with released := true })).at i (.ending p true again))]
      else [(s!"gateway {i} finds its release another's", s.at i (.ending p false again))]
    | none => [(s!"gateway {i} finds its release's Lease gone", s.at i (.ending p false again))]
  | .ending p cur again => if code.confirms && !cur then [(s!"gateway {i} finds its release another's", s.at i (after again))] else [(s!"gateway {i} deletes pod {p}", (remove s p).at i (.letGo cur again))]
  | .letGo cur again => [(s!"gateway {i} lets the Lease go", (if cur then s.lease! none else s).at i (after again))]

/-- What the node agents, the session itself, and misfortune may do. -/
def others (code : Code) (s : State) : Steps :=
  let saves := (List.range s.pods.length).filterMap fun p =>
    if s.phase p = .saving then
      let holds := (s.pods[p]?.map (·.holds)).getD 0
      some (s!"the save of pod {p} is in the store, and its sandbox ends", { s.pod! p ({ · with phase := .ended, stored := true }) with store := some (Snapshot.mk p holds) })
    else none
  let writes := match s.route with
    | some p => if s.phase p = .running && s.latest < mostWrites && s.lease.any (fun l => l.holder = some p && !l.releasing) then
        [(s!"the session runs a cell in pod {p}", { s.pod! p ({ · with holds := s.latest + 1 }) with latest := s.latest + 1 })] else []
    | none => []
  let dies := if s.crashes < code.crashes then
      (s.gateways.zipIdx.filter fun (a, _) => a ≠ .dead && a ≠ .idle).map fun (_, i) => (s!"gateway {i} dies", { s with crashes := s.crashes + 1 }.at i .dead)
    else []
  let lapse := match s.lease with
    | some l => if l.stale || !(l.releasing || l.holder.isNone) then []
      else if !renewed s then
        -- Another is to wait it out, a minute: only for a gateway that ended, or was cut off.
        let wrong := if s.crashes + s.lapses = 0 then some "the session waits out a Lease no gateway renews, though none ended" else none
        [("the Lease goes stale, nobody renewing it", { s with lease := some { l with stale := true }, wrong })]
      else if s.lapses < code.lapses then [("the Lease goes stale, its gateway cut off", { s with lease := some { l with stale := true }, lapses := s.lapses + 1 })]
      else []
    | none => []
  -- Told from another's taking it, a stamp changes nothing here.
  let stamps := if code.tellsStamps || s.stamped || s.lease.isNone then []
    else [("a request stamps the Lease active", { s.lease! s.lease with stamped := true })]
  saves ++ writes ++ dies ++ lapse ++ stamps

def next (code : Code) (s : State) : Steps :=
  (s.gateways.zipIdx.flatMap fun (a, i) => gateway code s i a) ++ others code s

/-- A session's first bind is of none before: its state is 0, which bayma's own checkpoints hold too. -/
def start : State := {}

/-- The code `code`: a session is to be served again from every state, but where the pods searched ran out, or no gateway is left. -/
def system (code : Code) : System State where
  start := start
  next := next code
  wrong := (·.wrong)
  good s :=
    (match s.route, s.lease with
      | some p, some l => l.holder = some p && !l.releasing && s.phase p = .running
      | _, _ => false)
    || s.pods.length ≥ mostPods || s.gateways.all (· = .dead)

end Ownership

open Ownership in
def main : IO UInt32 :=
  let named := List.map fun (name, code) => (name, system code)
  checked
    (named [
      ("no gateway ends", { crashes := 0 }),
      ("a gateway ends", {}),
      ("a gateway is cut off", { crashes := 0, lapses := 1 }),
      ("a gateway ends, and one is cut off", { lapses := 1 })])
    (named [
      ("where a bind deletes the pod of a release left part way", { bindFinishesRelease := false }),
      ("where a snapshot saved but not recorded is not looked for", { adoptsCommitted := false }),
      ("where a pod restored by a bind that ended is not taken on", { adoptsResumed := false }),
      ("where a gateway cut off does not make sure its Lease is its own", { confirms := false, crashes := 0, lapses := 1 }),
      ("where a request's stamp is taken for another's taking the Lease", { tellsStamps := false, crashes := 0 })])
