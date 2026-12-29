import Search
/-!
# A session frozen as it idles, and asked of again

A gateway freezes an idle session (`src/gateway/sessions.ts` frozenNow): it marks its Lease frozen, waits for the other
gateways' watches to hear of it, asks its bayma whether anything went on, has its node's agent pause its pod where the Lease
is as the mark left it, and reads the Lease once more. Another gateway passes a request on to the session meanwhile
(`src/binder/server.ts`): by a bind, which thaws the pod, marks the Lease running and thaws the pod again
(`src/binder/binder.ts` runningAgain), where it knows the session frozen; else straight on, the Lease stamped first.
Each step here is one call that another's may come between.

A request of the gateway that freezes waits for its freeze (`src/binder/freezes.ts`), so is not here. A request is taken to
stamp the Lease each time: one within ACTIVE_STAMP_MS of the last stamp stamps nothing, but then the session is not idle for
as long as a freeze waits.
-/
namespace Freezing

structure Code where
  /-- A request that stamps the Lease reads in the answer whether the session is frozen, and is bound first where it is. -/
  readsStamped : Bool := true
  /-- The node's agent pauses the pod only where the Lease is at the version its gateway's mark left. -/
  agentChecks : Bool := true
  /-- The gateway reads the Lease again once the pod is paused, and thaws it where it moved: sooner than what moved it does, no more. -/
  readsAfter : Bool := true
  /-- A bind thaws the pod again once it marked the Lease running. -/
  thawsTwice : Bool := true
  /-- The other gateway's watch may hear of a freeze only after its settle, as one cut off for a while does. -/
  watchLags : Bool := true
  /-- The gateway that freezes may end part way. -/
  crashes : Bool := true
  deriving Inhabited

/-- Where the gateway that freezes is; `cur`, whether the Lease is as its mark left it. -/
inductive Freezer
  | idle | marked (cur : Bool) | settled (cur : Bool) | asked (cur : Bool) | pausing (cur : Bool) | paused (cur : Bool) | thawed (cur : Bool) | dead
  deriving DecidableEq, Hashable, Repr

/-- Where the other gateway's request is; `cur`, whether the Lease is as its bind read it. -/
inductive Request
  | none | came | bindRead (cur : Bool) | bindThawed (cur : Bool) | bindMarked | passed | answered
  deriving DecidableEq, Hashable, Repr

structure State where
  /-- The Lease says it is frozen. -/
  frozen : Bool := false
  paused : Bool := false
  /-- The other gateway's watch says it is frozen. -/
  heard : Bool := false
  freezer : Freezer := .idle
  request : Request := .none
  /-- Freezes begun, and requests, of which so many are searched. -/
  freezes : Nat := 0
  requests : Nat := 0
  /-- Something went on in the session since its last save. -/
  unsaved : Bool := false
  deriving DecidableEq, Hashable, Repr, Inhabited

def most : Nat := 2

def Freezer.moved : Freezer → Freezer
  | .marked _ => .marked false
  | .settled _ => .settled false
  | .asked _ => .asked false
  | .pausing _ => .pausing false
  | .paused _ => .paused false
  | .thawed _ => .thawed false
  | f => f
def Request.moved : Request → Request
  | .bindRead _ => .bindRead false
  | .bindThawed _ => .bindThawed false
  | r => r

/-- The Lease written, by either: the other's is as it knew it no more. -/
def State.wrote (s : State) (frozen : Bool) : State := { s with frozen, freezer := s.freezer.moved, request := s.request.moved }

abbrev Steps := List (String × State)

def freezer (code : Code) (s : State) : Steps :=
  match s.freezer with
  | .dead => []
  -- Idle for as long as a freeze waits, and saved as it idled: no request is under way, nor has the session moved since.
  | .idle => if s.freezes < most && !s.frozen && s.request matches .none | .answered then
      [("the session is saved, and its Lease marked frozen", { s.wrote true with freezer := .marked true, freezes := s.freezes + 1, unsaved := false })] else []
  | .marked cur => if s.heard || code.watchLags then [("the settle is through", { s with freezer := .settled cur })] else []
  | .settled cur =>
    -- Its bayma is asked just before: a request it runs, or has run since, gives the freeze up.
    if !cur || s.unsaved || s.request = .passed then
      [("the freeze is given up, its Lease marked running", { (if s.frozen then s.wrote false else s) with freezer := .idle })]
    else [("nothing went on in the session: its agent is asked to pause it", { s with freezer := .asked cur })]
  | .asked cur =>
    if code.agentChecks && !cur then [("the agent refuses, as the Lease moved", { (if s.frozen then s.wrote false else s) with freezer := .idle })]
    else [("the agent finds the Lease as it was marked", { s with freezer := .pausing cur })]
  | .pausing cur => [("the agent pauses the pod", { s with paused := true, freezer := .paused cur })]
  | .paused cur =>
    if code.readsAfter && (!cur || !s.frozen) then [("the Lease moved: the pod is thawed", { s with paused := false, freezer := .thawed true })]
    else [("the session is frozen", { s with freezer := .idle })]
  | .thawed cur => [("the freezer marks the Lease running, where it is as it read it", { (if cur && s.frozen then s.wrote false else s) with freezer := .idle })]

def request (code : Code) (s : State) : Steps :=
  -- A thaw waits for the agent's freeze of the pod under way, whose lock is held from its look at the Lease on.
  let locked := s.freezer matches .pausing _
  match s.request with
  | .none | .answered => if s.requests < most then [("a request comes", { s with request := .came, requests := s.requests + 1 })] else []
  | .came =>
    if s.heard then [("it is bound first, as its gateway heard of the freeze", { s with request := .bindRead true })]
    else
      let t := s.wrote s.frozen
      if code.readsStamped && s.frozen then [("it stamps the Lease, which says frozen: it is bound first", { t with request := .bindRead true })]
      else [("it stamps the Lease, and is passed on", { t with request := .passed })]
  | .bindRead cur => if s.frozen then if locked then [] else [("its bind thaws the pod", { s with paused := false, request := .bindThawed cur })]
    else [("its bind finds the session running, and it is passed on", { s with request := .passed, heard := false })]
  | .bindThawed cur =>
    -- Where the Lease moved it is stamped, whatever it says, so that a freeze that paused the pod since reads it moved.
    if cur then [("its bind marks the Lease running", { s.wrote false with request := .bindMarked, heard := false })]
    else [("its bind finds the Lease moved, and stamps it", { s.wrote s.frozen with request := .bindRead true })]
  | .bindMarked => if locked then [] else [("its bind thaws the pod again, and it is passed on", { s with paused := s.paused && !code.thawsTwice, request := .passed })]
  | .passed => if s.paused then [] else [("the session answers it", { s with request := .answered, unsaved := true })]

def others (code : Code) (s : State) : Steps :=
  (if s.heard ≠ s.frozen then [(s!"the other gateway's watch hears the session is {if s.frozen then "frozen" else "running"}", { s with heard := s.frozen })] else [])
  ++ (if code.crashes && s.freezer ≠ .idle && s.freezer ≠ .dead && !(s.freezer matches .pausing _) then [("the gateway that freezes ends", { s with freezer := .dead })] else [])
  -- Only what its agent's sweep thaws at last, half a minute on: a pod paused whose Lease says it runs.
  ++ (if s.paused && !s.frozen && s.freezer matches .dead then [("the agent's sweep thaws the pod, whose Lease says it runs", { s with paused := false })] else [])

def system (code : Code) : System State where
  start := {}
  next s := freezer code s ++ request code s ++ others code s
  wrong s :=
    let over := s.freezer matches .idle | .dead
    if s.request = .passed && s.paused && over && s.frozen then some "a request waits in a paused pod that nothing thaws"
    else if s.request = .passed && s.paused && s.freezer = .idle then some "a request waits in a paused pod for its agent's sweep, though no gateway ended"
    else if s.frozen && s.paused && s.freezer = .idle && s.unsaved then some "the session is held frozen with what it did since its save"
    else none
  good s := s.request matches .none | .answered

end Freezing

open Freezing in
def main : IO UInt32 :=
  let named := List.map fun (name, code) => (name, system code)
  checked
    (named [
      ("every watch hears of a freeze in time", { watchLags := false, crashes := false }),
      ("a watch lags", { crashes := false }),
      ("nor is the Lease read after the pause", { readsAfter := false, crashes := false }),
      ("a watch lags, and the gateway that freezes ends", {})])
    (named [
      ("where a stamp's answer is not read", { readsStamped := false }),
      ("where the agent pauses whatever the Lease says, and nothing reads it after", { agentChecks := false, readsAfter := false, crashes := false }),
      ("where a bind thaws the pod once", { thawsTwice := false, crashes := false })])
