import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import { Deferred, Effect, Exit, Fiber, Layer, Option, Schedule } from "effect";

import { CodexAppServer } from "../src/codex/app-server/client.ts";
import { ActiveTurns } from "../src/harness/active-turns.ts";
import { whileHeld } from "../src/harness/holds.ts";
import { HarnessHost } from "../src/harness/host.ts";
import { Harnesses } from "../src/harness/index.ts";
import { CODEX_HARNESS } from "../src/harness/names.ts";
import { poolDatabase, StoreError } from "../src/persistence/sql.ts";
import { NeonPromptJobRepository } from "../src/persistence/prompt-job-repository.ts";
import { NeonWorkerRepository } from "../src/persistence/worker-repository.ts";
import { CurrentWorkerFence, Store, TurnFenced, type WorkerFence, WorkerTakenOver } from "../src/persistence/store.ts";
import { ReceivedFiles } from "../src/telegram/files.ts";
import { holdsIn, newSchema, run, testPool, testStore } from "./support/store.ts";
import { inProcessEvents } from "./support/host-events.ts";

/** A conversation of Codex's in a new store, in `schema`, and a turn claim of it. */
async function conversation() {
  const schema = newSchema();
  const store = await testStore({ schema });
  const conversationId = await run(store.upsertConversation({ chatId: "7", user: { id: 7 } }));
  await run(store.setActiveHarness(conversationId, CODEX_HARNESS));
  const claim = (messageId: string) => run(store.claimTurn({ conversationId, chatId: "7", messageId, harness: CODEX_HARNESS, prompt: messageId }));
  return { store, schema, conversationId, claim };
}

/** That `effect` failed as a write of the turn of `epoch` refused, its conversation claimed since: with TurnFenced, not as the store fails. */
async function refused(effect: Effect.Effect<unknown, unknown>, epoch: number): Promise<void> {
  const exit = await Effect.runPromiseExit(effect);
  assert.ok(Exit.isFailure(exit), "the write was made");
  const failure = exit.cause.reasons.find((reason) => reason._tag === "Fail");
  assert.ok(failure && failure._tag === "Fail");
  assert.ok(failure.error instanceof TurnFenced, String(failure.error));
  assert.equal(failure.error.epoch, epoch);
}

test("each turn claims its conversation under an epoch one more than the turn's before it, working, its outcome cleared, and ends under its own", async () => {
  const { store, conversationId, claim } = await conversation();
  assert.equal(await claim("1"), 1);
  assert.equal(await run(store.endTurn(conversationId, 1, "completed")), true);
  const ended = await run(store.getTurn(conversationId));
  assert.deepEqual([ended?.state, ended?.status, ended?.outcome], ["completed", "ended", "completed"]);
  assert.equal(await run(store.getActiveTurn(conversationId)), null);
  // An ended turn ends no more.
  assert.equal(await run(store.endTurn(conversationId, 1, "failed")), false);
  assert.equal((await run(store.getTurn(conversationId)))?.outcome, "completed");
  assert.equal(await claim("2"), 2);
  const turn = await run(store.getActiveTurn(conversationId));
  assert.deepEqual([turn?.epoch, turn?.status, turn?.outcome, turn?.waiting_on, turn?.status_outbox_id], ["2", "working", null, null, null]);
});

test("a turn's writes, and its harness's, hold until another turn claims the conversation, and are refused after", async () => {
  const { store, conversationId, claim } = await conversation();
  const first = store.turnPersistence(conversationId, await claim("1"));
  const response = await run(first.createPendingResponse("7", "1", null));
  await run(first.updateActiveTurnPendingResponseId(response));
  await run(first.updateActiveTurnSessionId("session-1"));
  await run(first.appendBlocksToPending(response, [{ type: "text", content: "Working.", phase: "commentary" }]));
  await run(first.updatePendingSessionId(response, "session-1"));
  assert.equal((await run(store.getActiveTurn(conversationId)))?.session_id, "session-1");
  assert.equal((await run(store.getMount(conversationId))).sessionId, "session-1");

  // Another turn claims it: the first's every write is refused, and changes nothing.
  const second = store.turnPersistence(conversationId, await claim("2"));
  await refused(first.createPendingResponse("7", "1", null), 1);
  await refused(first.updateActiveTurnPendingResponseId(response), 1);
  await refused(first.updateActiveTurnSessionId("session-stale"), 1);
  await refused(first.appendBlocksToPending(response, [{ type: "text", content: "Stale.", phase: "final_answer" }]), 1);
  await refused(first.markPendingResponseComplete(response), 1);
  await refused(first.updatePendingSessionId(response, "session-stale"), 1);
  await refused(first.markPendingAsPosted(response), 1);
  await refused(first.updateSessionUsage("session-1", { cacheReadInputTokens: 10 }), 1);
  await refused(first.setWaiting("workflow run 1 (watch)"), 1);
  assert.equal((await run(store.getMount(conversationId))).sessionId, "session-1");
  assert.equal(await run(store.getSessionTokens("session-1")), 0);
  assert.deepEqual(await run(store.getCompletedResponsesPendingDelivery), []);
  assert.equal((await run(store.getActiveTurn(conversationId)))?.status, "working");

  // The second's hold, its response its own.
  const own = await run(second.createPendingResponse("7", "2", null));
  await run(second.appendBlocksToPending(own, [{ type: "text", content: "Done.", phase: "final_answer" }]));
  await run(second.markPendingResponseComplete(own));
  await run(second.updateSessionUsage("session-2", { cacheReadInputTokens: 10 }));
  assert.deepEqual((await run(store.getCompletedResponsesPendingDelivery)).map(({ id }) => id), [own]);
  assert.equal(await run(store.getSessionTokens("session-2")), 10);
  // Its writes hold on after it ended, until another claims the conversation.
  assert.equal(await run(store.endTurn(conversationId, 2, "completed")), true);
  await run(second.markPendingAsPosted(own));
});

test("what alasio does with a turn holds only under the turn's epoch: a turn superseded ends, interrupts and names nothing of the one after it, nor is run again as lost", async () => {
  const { store, conversationId, claim } = await conversation();
  const first = await claim("1");
  const second = await claim("2");
  assert.equal(await run(store.endTurn(conversationId, first, "failed")), false);
  assert.equal(await run(store.setTurnStatus(conversationId, first, "interrupted")), false);
  assert.equal(await run(store.setTurnStatusMessage(conversationId, first, "status-of-the-first")), false);
  assert.equal(await run(store.setTurnBinding(conversationId, first, "binding-of-the-first")), false);
  const lost = { conversationId, epoch: first, binding: null, messageId: "lost:1", prompt: () => "again", said: () => "lost" };
  assert.deepEqual(await run(store.stageLostRecovery(lost)), { outcome: "none" });
  const turn = await run(store.getActiveTurn(conversationId));
  assert.deepEqual([turn?.epoch, turn?.state, turn?.status, turn?.status_outbox_id], [String(second), "active", "working", null]);

  // The second's own.
  assert.equal(await run(store.setTurnStatusMessage(conversationId, second, "status-of-the-second")), true);
  assert.equal(await run(store.endTurn(conversationId, second, "stopped")), true);
  const ended = await run(store.getTurn(conversationId));
  assert.deepEqual([ended?.outcome, ended?.status_outbox_id], ["stopped", "status-of-the-second"]);
});

test("a write racing a claim waits for it, and is refused once it commits", async () => {
  const { store, schema, conversationId, claim } = await conversation();
  const first = store.turnPersistence(conversationId, await claim("1"));
  const response = await run(first.createPendingResponse("7", "1", null));
  const client = await (await testPool()).connect();
  try {
    // A claim, in a transaction of its own, not yet committed.
    await client.query("begin");
    await client.query(`update ${schema}.turns set epoch = epoch + 1 where id = $1`, [conversationId]);
    let settled = 0;
    const writes = [
      first.appendBlocksToPending(response, [{ type: "text", content: "Late.", phase: "final_answer" }]),
      first.updateSessionUsage("session-1", { cacheReadInputTokens: 5 }),
    ].map((write) => Effect.runPromiseExit(write).finally(() => void (settled += 1)));
    await new Promise((resolve) => setTimeout(resolve, 300));
    assert.equal(settled, 0, "a write did not wait for the claim");
    await client.query("commit");
    for (const exit of await Promise.all(writes)) {
      assert.ok(Exit.isFailure(exit));
      const failure = exit.cause.reasons.find((reason) => reason._tag === "Fail");
      assert.ok(failure?._tag === "Fail" && failure.error instanceof TurnFenced, String(exit));
    }
  } finally {
    client.release();
  }
  assert.equal(await run(store.getSessionTokens("session-1")), 0);
});

test("a turn says what it waits on while it works, and works again once it is past it; one left for a restart, or ended, says what it said", async () => {
  const { store, conversationId, claim } = await conversation();
  const epoch = await claim("1");
  const writer = store.turnPersistence(conversationId, epoch);
  await run(writer.setWaiting("workflow run 42 (watch)"));
  assert.deepEqual(await statusOf(store, conversationId), ["waiting", "workflow run 42 (watch)", null]);
  await run(writer.setWaiting(null));
  assert.deepEqual(await statusOf(store, conversationId), ["working", null, null]);
  assert.equal(await run(store.setTurnStatus(conversationId, epoch, "interrupted")), true);
  await run(writer.setWaiting("workflow run 43 (poll)"));
  assert.deepEqual(await statusOf(store, conversationId), ["interrupted", null, null]);
  assert.equal(await run(store.endTurn(conversationId, epoch, "incomplete")), true);
  await run(writer.setWaiting("workflow run 44 (poll)"));
  const ended = await run(store.getTurn(conversationId));
  assert.deepEqual([ended?.status, ended?.waiting_on, ended?.outcome], ["ended", null, "incomplete"]);
  assert.equal(await claim("2"), epoch + 1);
});

/** The conversation's active turn's status, what it waits on, and its outcome. */
async function statusOf(store: Awaited<ReturnType<typeof testStore>>, conversationId: string) {
  const turn = await run(store.getActiveTurn(conversationId));
  return [turn?.status, turn?.waiting_on, turn?.outcome];
}

test("a fork's hold is a row of the store while it lasts, held only where no turn runs, and no turn starts under it", async () => {
  const { store, schema, conversationId } = await conversation();
  const reasons = () => holdsIn(schema);
  await Effect.runPromise(Effect.gen(function*() {
    const activeTurns = yield* ActiveTurns;
    const host = yield* HarnessHost;
    const forked = yield* whileHeld(host, store, [conversationId], "forking session fs-a into fs-b", () => Effect.gen(function*() {
      assert.deepEqual(yield* Effect.promise(reasons), [[conversationId, "forking session fs-a into fs-b"]]);
      assert.deepEqual([(yield* host.status(conversationId)).busy, (yield* host.status(conversationId)).held], [true, true]);
      assert.equal(yield* Effect.scoped(host.reserve(conversationId)), false);
      // A second hold of it, while the first lasts, is none.
      assert.deepEqual(yield* whileHeld(host, store, [conversationId], "forking again", () => Effect.void), Option.none());
      assert.deepEqual(yield* Effect.promise(reasons), [[conversationId, "forking session fs-a into fs-b"]]);
      return "forked";
    }));
    assert.deepEqual([forked, yield* Effect.promise(reasons)], [Option.some("forked"), []]);
    // A turn runs: no hold, and no row.
    yield* Effect.scoped(Effect.gen(function*() {
      yield* activeTurns.register(conversationId, { stop: () => Effect.void, steer: () => Effect.succeed(false), cliInitiated: false });
      assert.deepEqual(yield* whileHeld(host, store, [conversationId], "forking", () => Effect.die(new Error("no fork runs under a turn"))), Option.none());
      assert.deepEqual(yield* Effect.promise(reasons), []);
    }));
  }).pipe(Effect.provide(HarnessHost.layer.pipe(
    Layer.provideMerge(Harnesses.layer({})),
    Layer.provideMerge(Layer.mergeAll(inProcessEvents, ActiveTurns.layer, CodexAppServer.layer, ReceivedFiles.layer({ receivedDir: "/nonexistent-received-dir" }).pipe(Layer.provideMerge(Layer.succeed(Store, store))))),
  ))));
});

/** Runs `body` with the harness host of `store`, in alasio's process, and its running turns. */
const withHost = <A>(store: Store["Service"], body: (host: HarnessHost["Service"]) => Effect.Effect<A, unknown>) =>
  Effect.runPromise(Effect.flatMap(HarnessHost, body).pipe(Effect.provide(HarnessHost.layer.pipe(
    Layer.provideMerge(Harnesses.layer({})),
    Layer.provideMerge(Layer.mergeAll(inProcessEvents, ActiveTurns.layer, CodexAppServer.layer, ReceivedFiles.layer({ receivedDir: "/nonexistent-received-dir" }).pipe(Layer.provideMerge(Layer.succeed(Store, store))))),
  ))));

test("a fork's hold whose letting go fails is let go of once the store takes it, tried until it is through", async () => {
  const { store, schema, conversationId } = await conversation();
  let refusals = 2;
  const refusing: Store["Service"] = {
    ...store,
    releaseHolds: (holder) =>
      Effect.suspend(() => (refusals > 0 ? ((refusals -= 1), Effect.fail(new StoreError({ cause: new Error("Neon is not reached") }))) : store.releaseHolds(holder))),
  };
  await withHost(refusing, (host) =>
    whileHeld(host, refusing, [conversationId], "forking", () => Effect.void, { letGoAgain: Schedule.spaced("20 millis") }).pipe(
      Effect.tap((held) => Effect.sync(() => assert.ok(Option.isSome(held)))),
    ));
  for (let waited = 0; (await holdsIn(schema)).length > 0 && waited < 2000; waited += 20) await new Promise((resolve) => setTimeout(resolve, 20));
  assert.deepEqual([await holdsIn(schema), refusals], [[], 0]);
  assert.equal(await run(store.isConversationHeld(conversationId)), false);
});

test("a fork's hold lasts as long as its fork, renewed while it runs, and no longer than it lasts unrenewed, so a holder whose process stopped pins no conversation", async () => {
  const { store, conversationId } = await conversation();
  await withHost(store, (host) =>
    Effect.gen(function*() {
      // Renewed every 100 ms, it outlasts its 300 ms many times over.
      yield* whileHeld(host, store, [conversationId], "forking", () => Effect.gen(function*() {
        yield* Effect.sleep("900 millis");
        assert.equal((yield* host.status(conversationId)).held, true);
      }), { ttl: "300 millis", renewal: "100 millis" });
      // A holder that never lets go, nor renews (its process stopped): its hold ends as it expires.
      assert.notEqual(yield* store.holdConversations([conversationId], "forking, then stopped", 300), null);
      assert.deepEqual([(yield* host.status(conversationId)).held, yield* Effect.scoped(host.reserve(conversationId))], [true, false]);
      yield* Effect.sleep("500 millis");
      assert.deepEqual([(yield* host.status(conversationId)).busy, yield* Effect.scoped(host.reserve(conversationId))], [false, true]);
      // And another hold takes its place.
      assert.ok(Option.isSome(yield* whileHeld(host, store, [conversationId], "forking again", () => Effect.void)));
    }));
});

test("a fork's hold that expired is renewed no more, and its fork, which no longer holds the conversation, is stopped before it touches the workspace again", async () => {
  const { store, conversationId } = await conversation();
  // Expired, by the store's clock, as of the first renewal.
  const holder = await run(store.holdConversations([conversationId], "forking", 1));
  assert.ok(holder);
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(await run(store.renewHolds(holder, 60_000)), 0);
  assert.equal(await run(store.isConversationHeld(conversationId)), false);
  await run(store.releaseHolds(holder));
  // A fork whose renewals come only after its hold expired.
  let touched = false;
  const stopped = await withHost(store, (host) =>
    Effect.flip(whileHeld(host, store, [conversationId], "forking session fs-a into fs-b", () => Effect.sleep("1 second").pipe(Effect.andThen(Effect.sync(() => (touched = true)))), { ttl: "100 millis", renewal: "300 millis" })));
  assert.equal(stopped._tag, "HoldLost");
  assert.match(stopped.message, /forking session fs-a into fs-b expired before it was renewed/u);
  await new Promise((resolve) => setTimeout(resolve, 900));
  assert.equal(touched, false);
});

test("a fork's work that runs past its deadline, as one stuck in an await would, is stopped and its hold let go of", async () => {
  const { store, schema, conversationId } = await conversation();
  const stopped = await withHost(store, (host) =>
    Effect.flip(whileHeld(host, store, [conversationId], "forking session fs-a into fs-b", (begun) => Effect.andThen(begun, Effect.never), { renewal: "50 millis", deadline: "300 millis" })));
  assert.equal(stopped._tag, "HoldOverran");
  assert.deepEqual(await holdsIn(schema), []);
  assert.equal(await run(store.isConversationHeld(conversationId)), false);
});

test("a fork waiting its turn at forking, as another forks, is not stopped at its deadline, which it is given from when its turn comes", async () => {
  const { store, conversationId } = await conversation();
  const forked = await withHost(store, (host) =>
    whileHeld(host, store, [conversationId], "forking session fs-a into fs-b", (begun) =>
      // Its turn comes after twice its deadline, and its fork then takes half of it.
      Effect.sleep("600 millis").pipe(Effect.andThen(begun), Effect.andThen(Effect.sleep("150 millis")), Effect.as("forked")), { renewal: "50 millis", deadline: "300 millis" }));
  assert.deepEqual(forked, Option.some("forked"));
});

test("holds of conversations some of which are the same, made at once, are each all of their conversations or none, leaving no row of one that held none", async () => {
  const { store, schema } = await conversation();
  const [a, b, c] = await Promise.all(["11", "12", "13"].map((chatId) => run(store.upsertConversation({ chatId, user: { id: Number(chatId) } }))));
  if (!a || !b || !c) throw new Error("the conversations were not made");
  for (let attempt = 0; attempt < 200; attempt += 1) {
    const hold = (ids: readonly string[]): Promise<string | null> => run(store.holdConversations(ids, `forking ${ids.join(" and ")}`, 60_000));
    const held: (string | null)[] = await Promise.all([hold([a, b]), hold([b, c])]);
    const first: string | null = held[0] ?? null;
    const second: string | null = held[1] ?? null;
    const rows = (await holdsIn(schema)).map(([conversationId]) => conversationId).sort();
    // b is one's or the other's: the one that has it holds all of its, and the other none.
    assert.ok((first === null) !== (second === null), `attempt ${attempt}: ${first} and ${second}`);
    assert.deepEqual(rows, (first !== null ? [a, b] : [b, c]).sort(), `attempt ${attempt}`);
    for (const holder of held) if (holder !== null) await run(store.releaseHolds(holder));
  }
});

/** `effect` as the worker holding `fence` makes it. */
const under = <A, E>(fence: WorkerFence, effect: Effect.Effect<A, E>): Effect.Effect<A, E> => effect.pipe(Effect.provideService(CurrentWorkerFence, fence));

/** That `effect` failed as a worker's write refused, its conversation taken over by another alasio since its claim was taken. */
async function takenOver(effect: Effect.Effect<unknown, unknown>): Promise<void> {
  const exit = await Effect.runPromiseExit(effect);
  assert.ok(Exit.isFailure(exit), "the write was made");
  const failure = exit.cause.reasons.find((reason) => reason._tag === "Fail");
  assert.ok(failure && failure._tag === "Fail" && failure.error instanceof StoreError, String(failure));
  assert.ok(failure.error.cause instanceof WorkerTakenOver, String(failure.error.cause));
}

test("a worker's writes hold while its claim is the conversation's, lapsed or not, and none lands once another alasio took it over, as one stalled past its claim resumes", async () => {
  const { store, conversationId } = await conversation();
  const stalled = await run(store.claimWorker(conversationId, "stalled", 50));
  assert.ok(stalled);
  // Another alasio's claim refused while it holds.
  assert.equal(await run(store.claimWorker(conversationId, "other", 60_000)), null);
  const job = await run(under(stalled, store.enqueuePromptJob({ conversationId, chatId: "7", messageId: "1", prompt: "one" })));
  // Lapsed, as its alasio stalled, and taken by none yet: its writes still land.
  await sleep(100);
  assert.equal((await run(under(stalled, store.claimNextPromptJob(conversationId))))?.id, job.id);
  assert.deepEqual(await run(store.unheldConversations), [conversationId]);
  const other = await run(store.claimWorker(conversationId, "other", 60_000));
  assert.ok(other);
  assert.equal(other.generation, stalled.generation + 1);
  assert.deepEqual(await run(store.unheldConversations), []);
  // Resumed, it writes nothing more: neither its job's end, nor a reply, nor a turn, nor a job.
  await takenOver(under(stalled, store.setPromptJobDisposition(job.id, "completed")));
  await takenOver(under(stalled, store.enqueueOutboxText({ chatId: "7", text: "late", pendingResponseId: null })));
  await takenOver(under(stalled, store.claimTurn({ conversationId, chatId: "7", messageId: "2", harness: CODEX_HARNESS })));
  await takenOver(under(stalled, store.enqueuePromptJob({ conversationId, chatId: "7", messageId: "3", prompt: "three" })));
  await takenOver(under(stalled, store.recoverLeftPromptJobs(conversationId)));
  assert.equal((await run(store.getPromptJob(job.id)))?.state, "running");
  assert.equal(await run(store.getPendingOutboxCount), 0);
  assert.equal(await run(store.getActiveTurn(conversationId)), null);
  // Nor is its claim its own to renew or let go of.
  assert.equal(await run(store.renewWorker(stalled, 60_000)), false);
  await run(store.releaseWorker(stalled));
  assert.equal(await run(store.claimWorker(conversationId, "third", 60_000)), null);
  // The new holder's land, and recover what the stalled one left.
  assert.equal(await run(under(other, store.recoverLeftPromptJobs(conversationId))), false);
  assert.equal((await run(store.getPromptJob(job.id)))?.state, "pending");
  // Let go of, it is taken at once.
  await run(store.releaseWorker(other));
  assert.equal((await run(store.claimWorker(conversationId, "third", 60_000)))?.generation, stalled.generation + 2);
});

test("a takeover waits for a worker's write under way, its claim's row read for share, so the write lands before the claim is another's, never after", async () => {
  const { store, schema, conversationId } = await conversation();
  const stalled = await run(store.claimWorker(conversationId, "stalled", 50));
  assert.ok(stalled);
  await sleep(100);
  // A worker's fenced write, its claim lapsed but taken by none, held open as one under way is.
  const open = Effect.runSync(Deferred.make<void>());
  const checked = Effect.runSync(Deferred.make<void>());
  const writing = Effect.runFork(poolDatabase(await testPool()).transaction((sql) =>
    Effect.gen(function*() {
      assert.equal(yield* new NeonWorkerRepository(sql, schema).holds(stalled), true);
      yield* new NeonPromptJobRepository(sql, schema).enqueue({ conversationId, chatId: "7", messageId: "under-way", prompt: "under way" });
      yield* Deferred.succeed(checked, undefined);
      yield* Deferred.await(open);
    })
  ));
  await Effect.runPromise(Deferred.await(checked));
  let taken: number | null = null;
  const takeover = Effect.runPromise(store.claimWorker(conversationId, "other", 60_000)).then((fence) => (taken = fence?.generation ?? null));
  await sleep(500);
  assert.equal(taken, null, "the takeover went past the write under way");
  await Effect.runPromise(Deferred.succeed(open, undefined));
  await Effect.runPromise(Fiber.join(writing));
  await takeover;
  assert.equal(taken, stalled.generation + 1);
  assert.ok((await run(store.listWaitingPromptConversations)).includes(conversationId));
  // Taken over, the stalled one's next write is refused.
  await takenOver(under(stalled, store.enqueuePromptJob({ conversationId, chatId: "7", messageId: "after", prompt: "after" })));
});

test("each write of a turn's and of what drives it, made under a claim taken over since, is refused and changes nothing", async () => {
  const { store, conversationId } = await conversation();
  // A turn under way, as the stalled worker started it before its claim lapsed.
  const epoch = await run(store.claimTurn({ conversationId, chatId: "7", messageId: "1", harness: CODEX_HARNESS, prompt: "go" }));
  const persistence = store.turnPersistence(conversationId, epoch);
  const response = await run(persistence.createPendingResponse("7", "1", null));
  const status = await run(store.enqueueOutboxStatus({ chatId: "7", text: "Working." }));
  const stalled = await run(store.claimWorker(conversationId, "stalled", 50));
  assert.ok(stalled);
  await sleep(100);
  assert.ok(await run(store.claimWorker(conversationId, "other", 60_000)));
  const outbox = await run(store.getPendingOutboxCount);
  const writes: Record<string, Effect.Effect<unknown, unknown>> = {
    endTurn: store.endTurn(conversationId, epoch, "completed"),
    setTurnStatus: store.setTurnStatus(conversationId, epoch, "interrupted"),
    setTurnBinding: store.setTurnBinding(conversationId, epoch, "binding-1"),
    setTurnStatusMessage: store.setTurnStatusMessage(conversationId, epoch, status),
    enqueueOutboxStatus: store.enqueueOutboxStatus({ chatId: "7", text: "Working still." }),
    enqueueOutboxEdit: store.enqueueOutboxEdit(status, { chatId: "7", text: "Done." }),
    markPendingAsPosted: store.markPendingAsPosted(response),
    markAnswerPosted: store.markAnswerPosted(conversationId, response),
    issueHarnessGrant: store.issueHarnessGrant(conversationId, "binding-1", Buffer.from("digest")),
    stageLostRecovery: store.stageLostRecovery({ conversationId, epoch, binding: null, messageId: "lost:1", prompt: () => "again", said: () => "lost" }),
    "turnPersistence.createPendingResponse": persistence.createPendingResponse("7", "1", null),
    "turnPersistence.appendBlocksToPending": persistence.appendBlocksToPending(response, [{ type: "text", content: "late", phase: "final_answer" }]),
    "turnPersistence.markPendingResponseComplete": persistence.markPendingResponseComplete(response),
    "turnPersistence.updateActiveTurnSessionId": persistence.updateActiveTurnSessionId("session-late"),
    "turnPersistence.updateSessionUsage": persistence.updateSessionUsage("session-late", { cacheReadInputTokens: 7 }),
    "turnPersistence.setWaiting": persistence.setWaiting("a run"),
  };
  for (const [name, write] of Object.entries(writes)) {
    await takenOver(under(stalled, write)).catch((error: unknown) => assert.fail(`${name}: ${error instanceof Error ? error.message : String(error)}`));
  }
  const turn = await run(store.getActiveTurn(conversationId));
  assert.deepEqual([turn?.epoch, turn?.status, turn?.binding, turn?.status_outbox_id, turn?.waiting_on, turn?.session_id], [String(epoch), "working", null, null, null, null]);
  assert.equal(await run(store.getPendingOutboxCount), outbox);
  assert.deepEqual(await run(store.getCompletedResponsesPendingDelivery), []);
  assert.equal(await run(store.hasOpenPromptJobs(conversationId)), false);
});
