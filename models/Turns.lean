import Search
/-!
# Every message answered, once

Two alasios on one store drive a conversation's prompts, each a job (`src/codex/turns.ts`, `src/persistence/`), on a pod
of its harness (`src/harness/host.ts`), which may be lost under a turn. The one that holds the conversation's worker's claim
drives it; one that ended, or stalled past its claim's life, is taken over from, and what it left is recovered. Two messages
are sent, so that one waits while the other's turn is recovered. Each step here is one transaction, or one call, that another's
may come between.

A turn whose pod is lost with it is run again as itself where its prompt was never sent to the agent, and as a prompt that
says so where it was: here the message's `again`. The agent is taken to answer each prompt.
-/
namespace Turns

structure Code where
  /-- A turn left active, as its pod was lost or its alasio ended, keeps its conversation busy until it is recovered. -/
  waitsForLeft : Bool := true
  /-- A prompt is sent only once it is recorded sent, where its job runs still and its turn is active. -/
  recordsSent : Bool := true
  /-- A lost turn whose reply is complete is not run again. -/
  looksForReply : Bool := true
  /-- What an alasio writes of a conversation holds only while the claim is its own. -/
  fences : Bool := true
  /-- Alasios that end, and claims that lapse though theirs lives on, and pods lost, at most. -/
  ends : Nat := 1
  stalls : Nat := 0
  losses : Nat := 1

inductive Job
  | pending | running
  /-- Settled: completed, interrupted or failed. -/
  | over
  deriving DecidableEq, Hashable, Repr

inductive Reply
  | none | open | complete | posted
  deriving DecidableEq, Hashable, Repr

/-- A message: its job, whether its prompt was recorded sent, and its answer recorded finished; its reply; and, once its turn is lost, whether it is run as a prompt that says so. -/
structure Message where
  job : Job := .pending
  sent : Bool := false
  finished : Bool := false
  reply : Reply := .none
  /-- How often the agent was sent the prompt itself. -/
  given : Nat := 0
  /-- How many replies the agent completed for it. -/
  replies : Nat := 0
  again : Bool := false
  /-- Its chat was told that it would not be answered. -/
  told : Bool := false
  deriving DecidableEq, Hashable, Repr, Inhabited

structure Turn where
  epoch : Nat := 0
  active : Bool := false
  of : Nat := 0
  /-- The pod it runs on, by how many were lost before it. -/
  pod : Option Nat := none
  deriving DecidableEq, Hashable, Repr

/-- How far the pod is with a turn: asked to run it, its reply opened, its prompt recorded sent, its prompt sent, its reply complete, its job recorded finished, which ends it. -/
inductive Stage
  | asked | opened | recorded | sent | complete | through
  deriving DecidableEq, Hashable, Repr

structure Run where
  epoch : Nat
  of : Nat
  stage : Stage
  deriving DecidableEq, Hashable, Repr

/-- Where the worker of an alasio is. -/
inductive Worker
  | off
  /-- It took the claim, and recovers what the last left: its jobs settled, then its turn ended where its job finished. -/
  | recover | recoverTurn (finished : Bool)
  | drain
  /-- It started the message's job; claimed the conversation for its turn; asked the pod to run it; has its answer; posted it; ended the turn. -/
  | started (of : Nat) | claimed (of epoch : Nat) | waits (of epoch : Nat) | answered (of epoch : Nat) | posted (of epoch : Nat) | ended (of : Nat)
  deriving DecidableEq, Hashable, Repr

structure Alasio where
  alive : Bool := true
  worker : Worker := .off
  /-- The epoch of a turn left that it attaches to again. -/
  attaches : Option Nat := none
  deriving DecidableEq, Hashable, Repr, Inhabited

structure State where
  messages : List Message := [{}, {}]
  turn : Turn := {}
  /-- The turn the pod runs, or keeps the answer of; how many pods were lost, and whether the last's loss is yet to be heard. -/
  run : Option Run := none
  lost : Nat := 0
  unheard : Bool := false
  claim : Option Nat := none
  alasios : List Alasio := [{}, {}]
  ends : Nat := 0
  stalls : Nat := 0
  wrong : Option String := none
  deriving DecidableEq, Hashable, Repr, Inhabited

abbrev Steps := List (String × State)

def State.message (s : State) (m : Nat) : Message := s.messages[m]!
def State.message! (s : State) (m : Nat) (f : Message → Message) : State := { s with messages := s.messages.modify m f }
def State.worker! (s : State) (i : Nat) (worker : Worker) : State := { s with alasios := s.alasios.modify i ({ · with worker }) }

/-- What the turn's recovery does as it is lost (Store.stageLostRecovery), where it is the turn of `epoch` still: ended, and run again but where its reply is complete. -/
def recoverLost (code : Code) (s : State) (epoch : Nat) : State :=
  if !s.turn.active || s.turn.epoch ≠ epoch then s
  else
    let s' := { s with turn := { s.turn with active := false } }
    let m := s.message s.turn.of
    if code.looksForReply && m.reply = .complete || m.reply = .posted then s'.message! s.turn.of ({ · with job := .over })
    else if m.job = .running && !m.sent && !m.finished && !m.again then s'.message! s.turn.of ({ · with job := .pending, reply := .none })
    -- A recovery itself lost is given up, and said so.
    else if m.again then s'.message! s.turn.of ({ · with job := .over, told := true })
    else s'.message! s.turn.of ({ · with job := .pending, again := true, sent := false, finished := false, reply := .none })

/-- Whether the pod says a turn runs in the conversation. A turn that is over leaves it free, its answer kept. -/
def State.podBusy (s : State) : Bool := s.run.any (·.stage ≠ .through)
/-- Whether an alasio's reservation holds the pod. -/
def State.reserved (s : State) : Bool := s.alasios.any fun a => a.alive && match a.worker with
  | .claimed .. | .waits .. | .answered .. | .posted .. => true
  | _ => false

def worker (code : Code) (s : State) (i : Nat) (a : Alasio) : Steps :=
  let mine := s.claim = some i || !code.fences
  -- A write refused, its claim another's: what it drove is interrupted.
  let fenced (say : String) (t : State) : Steps := if mine then [(s!"alasio {i} {say}", t)]
    else [(s!"alasio {i} finds the conversation another's", { s with alasios := s.alasios.modify i ({ · with worker := .off, attaches := none }) })]
  let busy := s.podBusy || s.reserved || (code.waitsForLeft && s.turn.active)
  (match a.worker with
  | .off => if s.claim.isNone && (s.turn.active || s.messages.any fun m => m.job ≠ .over) then
      [(s!"alasio {i} takes the conversation", { s with claim := some i }.worker! i .recover)] else []
  | .recover =>
    let settled := s.messages.zipIdx.map fun (m, n) =>
      if m.job ≠ .running then m
      else if m.finished then { m with job := .over }
      else if m.sent then { m with job := .over }
      else if s.turn.active && s.turn.of = n then m
      else { m with job := .pending }
    let finished := s.messages.any fun m => m.job = .running && m.finished
    fenced "settles the jobs left running" ({ s with messages := settled }.worker! i (.recoverTurn finished))
  | .recoverTurn finished =>
    if !s.turn.active then fenced "finds no turn left" (s.worker! i .drain)
    else if finished then fenced "ends the turn left, its job finished" ({ s with turn := { s.turn with active := false } }.worker! i .drain)
    else fenced "attaches again to the turn left" { s with alasios := s.alasios.modify i ({ · with worker := .drain, attaches := some s.turn.epoch }) }
  | .drain =>
    if busy then []
    else match (s.messages.zipIdx.filter fun (m, _) => m.job = .pending).head? with
      | some (_, n) => fenced s!"starts message {n}'s job" (s.message! n ({ · with job := .running }) |>.worker! i (.started n))
      | none => if a.attaches.isNone then fenced "has nothing to run, and lets the conversation go" ({ s with claim := none }.worker! i .off) else []
  | .started m =>
    if s.podBusy || s.reserved then fenced s!"finds the conversation busy, and has message {m} wait" (s.message! m ({ · with job := .pending }) |>.worker! i .drain)
    else fenced s!"claims the conversation for message {m}'s turn" ({ s with turn := { epoch := s.turn.epoch + 1, active := true, of := m } }.worker! i (.claimed m (s.turn.epoch + 1)))
  | .claimed m e =>
    -- No write of the store's: one whose claim lapsed asks all the same.
    if s.podBusy then [] else
    [(s!"alasio {i} asks the pod to run message {m}'s turn", { s with run := some ⟨e, m, .asked⟩, turn := if s.turn.epoch = e then { s.turn with pod := some s.lost } else s.turn }.worker! i (.waits m e))]
  | .waits m e => match s.run with
    | some r => if r.epoch = e && r.stage = .through then [(s!"alasio {i} has message {m}'s answer", s.worker! i (.answered m e))] else []
    | none => fenced "loses the pod, and attaches to the turn again" { s with alasios := s.alasios.modify i ({ · with worker := .drain, attaches := some e }) }
  | .answered m e => fenced s!"posts message {m}'s reply" ((if (s.message m).reply = .complete then s.message! m ({ · with reply := .posted }) else s).worker! i (.posted m e))
  | .posted m e => fenced "ends the turn" ({ s with turn := if s.turn.epoch = e then { s.turn with active := false } else s.turn }.worker! i (.ended m))
  | .ended m => fenced s!"settles message {m}'s job" ((if (s.message m).job = .running then s.message! m ({ · with job := .over }) else s).worker! i .drain))
  ++ (match a.attaches with
  | some e =>
    let done (t : State) : State := { t with alasios := t.alasios.modify i ({ · with attaches := none }) }
    -- What of its job is left once its turn is ended, settled as at a claim's start.
    let settle (t : State) : State := if s.turn.epoch = e then t.message! s.turn.of fun m => if m.job = .running then { m with job := if m.sent || m.finished then .over else .pending } else m else t
    match s.run with
    | some r =>
      if r.epoch ≠ e then fenced "finds the turn unknown to the pod" (done (settle (recoverLost code s e)))
      else if r.stage = .through then fenced "takes the answer of the turn left" (done (settle { s with turn := if s.turn.epoch = e then { s.turn with active := false } else s.turn }))
      else []
    | none => fenced "finds the pod of the turn left gone" (done (settle (recoverLost code s e)))
  | none => [])
  ++ (if s.claim ≠ some i && !(a.worker matches .off) && code.fences then
      [(s!"alasio {i} hears the conversation is another's", { s with alasios := s.alasios.modify i ({ · with worker := .off, attaches := none }) })] else [])

def pod (code : Code) (s : State) : Steps :=
  match s.run with
  | none => []
  | some r =>
    let on (stage : Stage) (t : State) : State := { t with run := some { r with stage } }
    let held := s.turn.epoch = r.epoch
    let refused : Steps := [("the pod's turn is refused, as another claimed the conversation", { s with run := none })]
    match r.stage with
    | .asked => if held then [("the pod opens the reply", on .opened (s.message! r.of ({ · with reply := .open })))] else refused
    | .opened => if !code.recordsSent then [("the pod sends the prompt, unrecorded", on .sent (s.message! r.of fun m => { m with given := if m.again then m.given else m.given + 1 }))]
      else if held && s.turn.active && (s.message r.of).job = .running then [("the pod records the prompt sent", on .recorded (s.message! r.of ({ · with sent := true })))]
      else [("the pod sends no prompt, as its turn ended", { s with run := none })]
    | .recorded => [("the pod sends the prompt", on .sent (s.message! r.of fun m => { m with given := if m.again then m.given else m.given + 1 }))]
    | .sent => if held then [("the agent answers, its reply complete", on .complete (s.message! r.of fun m => { m with reply := .complete, replies := m.replies + 1 }))] else refused
    | .complete => [("the pod records the job finished", on .through (if (s.message r.of).job = .running then s.message! r.of ({ · with finished := true }) else s))]
    | .through => []

def others (code : Code) (s : State) : Steps :=
  -- Replies complete and not posted are looked for every so often, whatever claim holds.
  (if s.alasios.any (·.alive) then s.messages.zipIdx.filterMap fun (m, n) => if m.reply = .complete then some (s!"message {n}'s reply, complete, is posted", s.message! n ({ · with reply := .posted })) else none else [])
  ++ (if s.lost < code.losses && s.run.isSome then [("the pod is lost", { s with run := none, lost := s.lost + 1, unheard := true })] else [])
  ++ (if s.unheard then [("the pod's loss is heard, and the turn it ran recovered", let t := { s with unheard := false }; if s.turn.pod = some (s.lost - 1) then recoverLost code t s.turn.epoch else t)] else [])
  ++ (if s.ends < code.ends then (s.alasios.zipIdx.filter fun (a, _) => a.alive && a.worker ≠ .off).map fun (_, i) =>
      (s!"alasio {i} ends", { s with ends := s.ends + 1, alasios := s.alasios.set i { alive := false }, claim := s.claim }) else [])
  ++ (match s.claim with
    | some i => if !(s.alasios[i]!).alive then [("its claim lapses", { s with claim := none })]
      else if s.stalls < code.stalls then [(s!"alasio {i} stalls, its claim lapsing", { s with claim := none, stalls := s.stalls + 1 })] else []
    | none => [])

def system (code : Code) : System State where
  start := {}
  next s := ((s.alasios.zipIdx.filter (·.1.alive)).flatMap fun (a, i) => worker code s i a) ++ pod code s ++ others code s
  wrong s := s.messages.zipIdx.findSome? fun (m, n) =>
    let turning := (s.turn.active && s.turn.of = n) || s.run.any (fun r => r.of = n && r.epoch = s.turn.epoch)
    if m.given > 1 then some s!"message {n} is sent to the agent twice"
    else if m.replies > 1 then some s!"message {n} is answered twice"
    else if m.job = .over && !turning && !m.told && m.reply matches .none | .open then some s!"message {n} is never answered, nor its chat told"
    else none
  good s := s.messages.all fun m => m.job = .over && (m.told || m.reply = .posted)

end Turns

open Turns in
def main : IO UInt32 :=
  let named := List.map fun (name, code) => (name, system code)
  checked
    (named [
      ("nothing fails", { ends := 0, losses := 0 }),
      ("an alasio ends", { losses := 0 }),
      ("a pod is lost", { ends := 0 }),
      ("an alasio stalls", { ends := 0, losses := 0, stalls := 1 }),
      ("an alasio ends, and a pod is lost", {}),
      ("an alasio stalls, and a pod is lost", { ends := 0, stalls := 1 })])
    (named [
      ("where a turn left is not waited for", { waitsForLeft := false }),
      ("where a prompt is sent unrecorded", { recordsSent := false }),
      ("where a lost turn's reply is not looked for", { looksForReply := false }),
      ("where an alasio's writes are not fenced", { fences := false, stalls := 1 })])
