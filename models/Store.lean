import Search
/-!
# Which of a session's snapshots is its current one

A session's snapshots are in the bucket as images, manifests that name them, and `current.json`, the manifest of the one that
is current; and its record in its workspace names the one it was released into, which its next bind restores
(`src/node-agent/agent.ts`, `src/gateway/snapshots.ts`). They are written by the agent of whichever node its pod is on: a save, live or
a release's, whose agent goes on with it whatever becomes of the gateway that asked; the spend of what a pod was restored
from; the compaction of a released one; and, by the agent of any node, the collection of what none needs and the forgetting of
all of them. An agent does one at a time of a workspace, a compaction's upload aside; those of two nodes know nothing of each other.
Each step here is one that another agent's may come between. A write or a delete as of an ETag is one step, as
`test/store-promises.test.ts` proves of the store alasio runs.

A snapshot's id is when it was begun, so of two pods', the later pod's is the greater. What was written within the last hour a
collection leaves, and a save or a compaction whose upload began longer ago commits nothing: here an hour passes at once, or not.
Left as it is: a node's agent cut off, whose late live save of a pod that ended is committed as current once the session runs again
from the one before, on another node, and for more than an hour with no save of its own: a collection then takes the images the
pod runs from, and its next save, a delta of them, fails unless its node caches them. It takes two failures at once and an hour.
A fork's copy is left out: both its workspaces' Leases are held meanwhile, and a collection keeps what it reads.
-/
namespace Store

structure Code where
  /-- A gateway that finds a pod ended asks its node's agent whether a save of it runs still, and waits for it. -/
  waitsForSave : Bool := true
  /-- A save commits only where the current snapshot is no later one than its own, as the bucket holds it as it was read. -/
  commitsForward : Bool := true
  /-- A release's save that fails leaves the snapshots before it, a live one the session is at still its next bind's; else it forgets all there is. -/
  failsKeeping : Bool := true
  /-- A compaction commits only where the snapshot it compacted is current still. -/
  compactsIf : Bool := true
  /-- A spend uncommits only the snapshot the pod was restored from, or one compacted from it. -/
  spendsIf : Bool := true
  /-- A collection leaves what was written within the hour. -/
  grace : Bool := true
  /-- A commit whose upload began longer ago is refused. -/
  inTime : Bool := true
  /-- A collection keeps the snapshot the latest was compacted from. -/
  keepsOrigin : Bool := true
  /-- A compaction's snapshot is ordered right after the one it is of, not by when it was compacted. -/
  compactsInPlace : Bool := true
  /-- A collection keeps what the session's record names. -/
  keepsRecord : Bool := true
  /-- A forgetting that ran only once other work of the workspace was through forgets nothing taken since it was asked. -/
  forgetsAsAsked : Bool := true
  /-- A live snapshot is restored only where the session has not moved on since its save, as its pod's end and its restore both look. -/
  checksGeneration : Bool := true
  /-- A node's agent may be out of the gateway's reach, and go on. -/
  cutOff : Bool := true
  /-- How many execs, pods, snapshots, collections and hours are searched. -/
  execs : Nat := 1
  pods : Nat := 3
  snapshots : Nat := 3
  collections : Nat := 0
  hours : Nat := 0
  deriving Inhabited

structure Snap where
  id : Nat
  /-- When its sandbox was as it caught it, by which snapshots are ordered: a compaction's, right after the one it is of. -/
  order : Nat
  /-- What of the session it caught. -/
  gen : Nat
  pod : Nat
  live : Bool
  /-- The images it is restored from, its own first. -/
  images : List Nat
  /-- The snapshot it was compacted from, or 0. -/
  origin : Nat := 0
  deriving DecidableEq, Hashable, Repr, Inhabited

/-- What a node's agent does of the workspace, one at a time. -/
inductive Work
  | idle
  | saving (snap : Snap) | uploaded (snap : Snap) (overdue : Bool) | named (snap : Snap)
  | forgetting (pod : Nat) | removing (images : List Nat) (manifests : List Nat)
  | listed (manifests : List (Snap × Bool)) (images : List (Nat × Bool))
  deriving DecidableEq, Hashable, Repr, Inhabited

inductive Pod
  | none | running | ended
  deriving DecidableEq, Hashable, Repr, Inhabited

/-- A compaction, on the node its snapshot was saved on. -/
inductive Compaction
  | none | writing (of : Snap) | uploaded (of : Snap) (id : Nat) (overdue : Bool)
  deriving DecidableEq, Hashable, Repr, Inhabited

structure State where
  /-- The session's state, moved on by each exec. -/
  gen : Nat := 0
  pod : Pod := .running
  /-- The pods there have been, the last the one there is; and the node it is on. -/
  pods : Nat := 1
  node : Bool := false
  /-- What the pod's next save is a delta of. -/
  base : Option Snap := none
  /-- The snapshot the pod was restored from, not spent yet, or 0. -/
  unspent : Nat := 0
  record : Option Snap := none
  current : Option Snap := none
  /-- In the bucket: each with whether it was written within the hour. -/
  manifests : List (Snap × Bool) := []
  images : List (Nat × Bool) := []
  a : Work := .idle
  b : Work := .idle
  compaction : Compaction := .none
  compactedOn : Bool := false
  /-- A forgetting that waits on a node, its asker gone on: the snapshots there had been as it was asked. -/
  forget : Option Nat := none
  /-- A gateway waits for the pod's release. -/
  releasing : Bool := false
  /-- The first node's agent is out of the gateway's reach. -/
  cut : Bool := false
  ids : Nat := 0
  collections : Nat := 0
  hours : Nat := 0
  bad : Option String := none
  deriving DecidableEq, Hashable, Repr, Inhabited

abbrev Steps := List (String × State)

def State.work (s : State) (n : Bool) : Work := if n then s.b else s.a
def State.does (s : State) (n : Bool) (w : Work) : State := if n then { s with b := w } else { s with a := w }
def State.holds (s : State) (snap : Snap) : Bool := snap.images.all fun i => s.images.any (·.1 = i)
def put {α : Type} [BEq α] (a : α) (all : List (α × Bool)) : List (α × Bool) := all.filter (·.1 != a) ++ [(a, true)]
def nodeName (n : Bool) : String := if n then "the second node" else "the first node"

/-- Of a work under way: whether it is a save of the pod there is. -/
def Work.saves (w : Work) (pod : Nat) : Bool :=
  match w with
  | .saving s | .uploaded s _ | .named s => s.pod = pod
  | .forgetting p => p = pod
  | _ => false

/-- What the session's pod does, and its saves as they begin. -/
def session (code : Code) (s : State) : Steps :=
  if s.pod ≠ .running then [] else
    let snap (live : Bool) : Snap := { id := s.ids + 1, order := 2 * (s.ids + 1), gen := s.gen, pod := s.pods, live, images := (s.ids + 1) :: ((s.base.map (·.images)).getD []) }
    (if s.gen < code.execs then [("an exec moves the session on", { s with gen := s.gen + 1 })] else [])
    ++ (if s.ids < code.snapshots && s.work s.node = .idle then
          [(s!"a live save, {s.ids + 1}, begins on {nodeName s.node}", { s.does s.node (.saving (snap true)) with ids := s.ids + 1 }),
           (s!"a release's save, {s.ids + 1}, ends the pod on {nodeName s.node}", { s.does s.node (.saving (snap false)) with ids := s.ids + 1, pod := .ended, releasing := true })]
        else [])
    ++ [("the pod ends unsaved", { s with pod := .ended })]
    ++ (if s.unspent ≠ 0 && s.work s.node = .idle then
          let own := s.current.any fun c => c.id = s.unspent || c.origin = s.unspent
          [("the snapshot the pod was restored from is spent", { s with unspent := 0, current := if own || !code.spendsIf then none else s.current })]
        else [])

/-- The commit of `snap` as current. -/
def State.commits (s : State) (code : Code) (snap : Snap) : State :=
  let later := s.current.any (·.order > snap.order)
  if later && code.commitsForward then s
  else { s with current := some snap, bad := if later then some "a snapshot taken before the current one is made current over it" else s.bad }

/-- A node's agent goes on with what it does. -/
def agent (code : Code) (s : State) (n : Bool) : Steps :=
  let here := nodeName n
  let to (w : Work) (s : State) := s.does n w
  match s.work n with
  | .idle => if s.collections < code.collections then [(s!"a collection lists the bucket on {here}", { to (.listed s.manifests s.images) s with collections := s.collections + 1 })] else []
  | .saving snap =>
    [(s!"the image of {snap.id} is uploaded", to (.uploaded snap false) { s with images := put snap.id s.images })] ++ failed snap s
  | .uploaded snap overdue =>
    (if overdue && code.inTime then [] else [(s!"the manifest of {snap.id} is written", to (.named snap) { s with manifests := put snap s.manifests })]) ++ failed snap s
  | .named snap =>
    let t := to .idle (s.commits code snap)
    [(s!"{snap.id} is committed", if snap.live && s.pod = .running && s.pods = snap.pod then { t with base := some snap } else t)]
  | .forgetting _ => [(s!"all the snapshots there are are uncommitted and listed on {here}", to (.removing (s.images.map (·.1)) (s.manifests.map (·.1.id))) { s with current := none })]
  | .removing images manifests =>
    [(s!"what was listed is removed on {here}", to .idle { s with images := s.images.filter (!images.contains ·.1), manifests := s.manifests.filter (!manifests.contains ·.1.id) })]
  | .listed manifests images =>
    let sorted := (manifests.toArray.qsort (·.1.order < ·.1.order)).toList
    let latest := sorted.getLast?
    let origin := if code.keepsOrigin then (latest.map (·.1.origin)).getD 0 else 0
    let fresh (written : Bool) := code.grace && written
    let nexts := sorted.drop 1
    let kept := (sorted.zipIdx.filter fun ((snap, own), k) =>
      latest.any (·.1.id = snap.id) || (origin ≠ 0 && snap.id = origin) || fresh ((nexts[k]?.map (·.2)).getD own)).map (·.1.1)
    let needed := (kept ++ s.current.toList ++ (if code.keepsRecord then s.record.toList else [])).flatMap (·.images)
    let gone := (images.filter fun (i, written) => !needed.contains i && !fresh written).map (·.1)
    [(s!"the collection reads what is needed on {here}", to (.removing gone ((sorted.map (·.1.id)).filter fun id => !kept.any (·.id = id))) s)]
where
  failed (snap : Snap) (s : State) : Steps :=
    if snap.live then
      [(s!"the live save {snap.id} fails", { s.does n .idle with base := if s.pods = snap.pod then none else s.base })]
    else [(s!"the release's save {snap.id} fails", s.does n (if code.failsKeeping then .idle else .forgetting snap.pod))]

/-- The gateway that holds the session's Lease: its release's end, its look at a pod that ended, and its next bind. -/
def gateway (code : Code) (s : State) : Steps :=
  match s.pod with
  | .running => []
  | .ended =>
    let saving := (s.work s.node).saves s.pods
    let reached := !(s.cut && !s.node)
    let bucket : Option Snap := s.current.filter fun c => if c.live then c.gen = s.gen || !code.checksGeneration else c.pod = s.pods
    let unbound (into : Option Snap) : State :=
      let dropped := into.isNone && saving && reached && !(s.work s.node matches .saving { live := true, .. } | .uploaded { live := true, .. } _ | .named { live := true, .. })
      let lost := into.isNone && !saving && s.manifests.any fun (m, _) => m.pod = s.pods && m.gen = s.gen
      { s with pod := .none, releasing := false, record := into, base := none, unspent := 0,
               bad := if dropped then some "a release's save is dropped as its agent goes on with it"
                      else if lost then some "a session is released into none, though a save holds it as it is" else s.bad }
    let compacts (t : State) : State :=
      if t.compaction = .none && t.ids < code.snapshots && t.record.any (fun r => r.images.length > 1 && !r.live) then { t with compaction := .writing t.record.get!, compactedOn := s.node } else t
    if s.releasing then
      (if saving || !reached then [] else [("the gateway hears how the release's save went, and records it", compacts (unbound bucket))])
      ++ [("the gateway that waits for the release ends", { s with releasing := false })]
    else if code.waitsForSave && reached && saving then []
    else [("a gateway finds the pod ended, and records what the bucket says of it", compacts (unbound bucket))]
  | .none =>
    if s.pods ≥ code.pods then [] else
      [false, true].flatMap fun n =>
        let free := s.work n = .idle && !(s.cut && !n)
        if !free then [] else
          let stopped (s : State) : State := if s.compactedOn = n then { s with compaction := .none } else s
          let fresh (s : State) : State := { s with pod := .running, pods := s.pods + 1, node := n, base := none, unspent := 0, record := none }
          match s.record with
          | none => [(s!"a bind makes a pod of none on {nodeName n}", fresh s)]
          | some r =>
            (if s.holds r && (r.gen = s.gen || !code.checksGeneration) then
              [(s!"a bind restores {r.id} on {nodeName n}",
                { stopped (fresh s) with base := some r, unspent := r.id, bad := if r.gen ≠ s.gen then some "a session is restored to before what it did since" else s.bad })] else [])
            -- As it does of one no node or template is left for, too. All is forgotten before it goes on; or once the work of the
            -- agent asked is through, which the bind waits for no longer than a while.
            ++ [(s!"a bind falls back from {r.id} on {nodeName n}", { stopped (fresh s) with current := none, manifests := [], images := [] })]
            ++ (if s.forget = none then [(s!"a bind falls back from {r.id} on {nodeName n}, its forgetting waiting still", { stopped (fresh s) with forget := some s.ids })] else [])

/-- The forgetting that waited, its agent's other work through. -/
def forgetting (code : Code) (s : State) : Steps :=
  match s.forget with
  | none => []
  | some asked =>
    if s.a ≠ .idle then []
    else if code.forgetsAsAsked then [("the forgetting that waited runs", { s with forget := none, current := s.current.filter (·.order > 2 * asked + 1) })]
    else [("the forgetting that waited runs", { s.does false (.forgetting 0) with forget := none })]

def compaction (code : Code) (s : State) : Steps :=
  match s.compaction with
  | .none => []
  | .writing of => if s.ids < code.snapshots then [(s!"{s.ids + 1}, compacted from {of.id}, is uploaded", { s with compaction := .uploaded of (s.ids + 1) false, ids := s.ids + 1, images := put (s.ids + 1) s.images })] else []
  | .uploaded of id overdue =>
    let snap : Snap := { of with id, order := if code.compactsInPlace then of.order + 1 else 2 * id, images := [id], origin := of.id }
    if s.work s.compactedOn ≠ .idle then [] else
      let over (s : State) : State := { s with compaction := .none }
      if overdue && code.inTime then [("the compaction is overdue", over s)]
      else if s.current.any (·.id = of.id) || !code.compactsIf then
        -- Its image looked for in the bucket, and put again where it is gone.
        let t := over { s with images := put id s.images, manifests := put snap s.manifests }
        [(s!"{id}, compacted from {of.id}, is committed",
          { t with current := some snap, record := if t.record.any (·.id = of.id) then some snap else t.record,
                   bad := if s.current.any (·.id = of.id) then s.bad else some "a compaction makes a snapshot the session moved on from current" })]
      else [("the compaction finds the session moved on", over s)]

def overdueToo : Compaction → Compaction
  | .uploaded of id _ => .uploaded of id true
  | c => c

def world (code : Code) (s : State) : Steps :=
  let overdue : Work → Work | .uploaded snap _ => .uploaded snap true | w => w
  let collecting : Work → Bool | .listed .. | .removing .. | .forgetting _ | .named _ => true | _ => false
  -- Not while a commit is between its two writes, nor a collection between its list and its removals, each bounded far below.
  (if s.hours < code.hours && !collecting s.a && !collecting s.b then
    [("an hour passes", { s with hours := s.hours + 1, a := overdue s.a, b := overdue s.b,
                                  compaction := overdueToo s.compaction,
                                  images := s.images.map (fun (i, _) => (i, false)), manifests := s.manifests.map (fun (m, _) => (m, false)) })] else [])
  ++ (if code.cutOff && !s.cut && s.a ≠ .idle then [("the first node's agent is cut off from the gateway", { s with cut := true })] else [])

def system (code : Code) : System State where
  start := {}
  next s := if s.bad.isSome then [] else session code s ++ agent code s false ++ agent code s true ++ gateway code s ++ forgetting code s ++ compaction code s ++ world code s
  wrong s :=
    if s.bad.isSome then s.bad
    -- Of a pod before, a save that an agent cut off commits once what it uploaded was forgotten: its restore fails, and falls back,
    -- as it would with no save.
    else if s.pod = .none && s.record.any (fun r => r.pod = s.pods && !s.holds r) then some "a session's record names an image that is gone"
    else if s.pod ≠ .none && s.current.any (fun c => c.pod = s.pods && !s.holds c) then some "the current snapshot names an image that is gone"
    else if s.pod = .running && s.base.any (!s.holds ·) then some "a pod's next save builds on an image that is gone"
    else none
  good s := s.pod = .none || s.pod = .running

end Store

open Store in
def main : IO UInt32 :=
  let named := List.map fun (name, code) => (name, system code)
  checked
    (named [
      ("three pods", {}),
      ("three pods, and more execs", { execs := 2, cutOff := false }),
      ("collections", { execs := 0, pods := 2, collections := 2, hours := 1, cutOff := false }),
      ("collections, where an agent is cut off", { execs := 0, pods := 1, collections := 2, hours := 1 }),
      ("collections, and more snapshots", { execs := 0, pods := 2, snapshots := 4, collections := 1, hours := 1, cutOff := false })])
    (named [
      ("where no save is waited for", { waitsForSave := false, cutOff := false }),
      ("where a save commits over a later one", { commitsForward := false }),
      ("where a release's save that fails forgets all there is", { failsKeeping := false }),
      ("where a compaction commits whatever is current", { compactsIf := false }),
      ("where a spend uncommits whatever is current", { spendsIf := false }),
      ("where a forgetting that waited forgets all there is", { forgetsAsAsked := false }),
      ("where a live snapshot is restored whatever the session did since", { checksGeneration := false }),
      ("where a collection leaves nothing for being new", { pods := 2, collections := 1, hours := 1, grace := false }),
      ("where a commit is never overdue", { pods := 2, collections := 1, hours := 1, inTime := false }),
      ("where a compaction is ordered by when it was compacted", { execs := 0, pods := 2, snapshots := 4, collections := 1, hours := 1, cutOff := false, compactsInPlace := false }),
      ("where a collection keeps nothing for the record", { execs := 0, pods := 2, collections := 1, hours := 1, keepsRecord := false }),
      ("where the snapshot compacted is not kept", { execs := 0, pods := 2, snapshots := 4, collections := 1, hours := 1, cutOff := false, keepsOrigin := false })])
