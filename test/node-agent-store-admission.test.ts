/**
 * The node agent's wait for its node to be admitted to the bundled store
 * (src/node-agent/store-admission.ts), as the policy's writer, the sandbox gateway, says of each
 * node: the agent only reads it.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import type { KubernetesObject } from "@kubernetes/client-node";
import { Clock, Effect, Fiber, Logger, Random } from "effect";
import { TestClock } from "effect/testing";

import { KubeApiError } from "../src/kube/client.ts";
import { NODE_ADDRESSES_ANNOTATION } from "../src/node-agent/names.ts";
import { admits, nodeAdmitted } from "../src/node-agent/store-admission.ts";

/** The policy, as its writer keeps the addresses `kept` of each node. */
const policyKeeping = (kept: string | Readonly<Record<string, readonly string[]>>): KubernetesObject => ({
  apiVersion: "networking.k8s.io/v1",
  kind: "NetworkPolicy",
  metadata: { name: "alasio-seaweedfs-from-nodes", namespace: "alasio", annotations: { [NODE_ADDRESSES_ANNOTATION]: typeof kept === "string" ? kept : JSON.stringify(kept) } },
});

test("a node is admitted where the policy keeps addresses of it, as its writer says; not where it keeps none, says nothing of it, or is not there", () => {
  assert.ok(admits(policyKeeping({ "node-1": ["172.18.0.2"] }), "node-1"));
  assert.ok(!admits(policyKeeping({ "node-1": ["172.18.0.2"] }), "node-2"));
  assert.ok(!admits(policyKeeping({ "node-1": [] }), "node-1"));
  assert.ok(!admits(policyKeeping("{not json"), "node-1"));
  assert.ok(!admits({ apiVersion: "networking.k8s.io/v1", kind: "NetworkPolicy", metadata: { name: "alasio-seaweedfs-from-nodes" } }, "node-1"));
  assert.ok(!admits(null, "node-1"));
});

/**
 * The looks of nodeAdmitted at the policy, from 20 ms to 120 ms apart, on a clock of the test's own and a jitter
 * of `random`, the fraction Effect's Random gives: the instants of each look, and what it logged. Its first two
 * looks fail, as the API server is away; the policy admits another node from 900 ms on, and its node from 1200 ms.
 */
const looksOf = (random: number) =>
  Effect.gen(function*() {
    let policy: KubernetesObject | null = null;
    const looks: number[] = [];
    let failing = 2;
    const kube = {
      read: () =>
        Effect.gen(function*() {
          looks.push(yield* Clock.currentTimeMillis);
          if (failing-- > 0) return yield* Effect.fail(new KubeApiError({ status: 503, cause: new Error("the API server is away") }));
          return policy;
        }),
    };
    const waiting = yield* Effect.forkChild(nodeAdmitted(kube, "alasio", "alasio-seaweedfs-from-nodes", "node-1", 20, 120));
    for (let at = 1; at <= 2_000 && waiting.pollUnsafe() === undefined; at++) {
      if (at === 900) policy = policyKeeping({ "node-2": ["172.18.0.3"] });
      if (at === 1_200) {
        assert.equal(waiting.pollUnsafe(), undefined, "admitted before its node is");
        policy = policyKeeping({ "node-1": ["172.18.0.2"], "node-2": ["172.18.0.3"] });
      }
      yield* TestClock.adjust("1 millis");
    }
    // Not admitted within 2 s of the test's clock, which a wait past its last would leave it: it looks no more.
    if (waiting.pollUnsafe() === undefined) {
      yield* Fiber.interrupt(waiting);
      assert.fail(`not admitted within 2000 ms, having looked at ${looks.join(", ")} ms`);
    }
    yield* Fiber.join(waiting);
    return looks;
  }).pipe(
    Effect.provide(TestClock.layer()),
    Effect.provideService(Random.Random, { nextDoubleUnsafe: () => random, nextIntUnsafe: () => 0 }),
  );

test("the agent waits until its node is admitted, looking again after a while that doubles from its first to its last, each scaled by a jitter of 0.8 to 1.2, said once, its looks that fail said and looked again", async () => {
  // The least, middling and most jitter Effect's Random can give.
  for (const random of [0, 0.5, 1 - Number.EPSILON]) {
    const logged: string[] = [];
    const looks = await Effect.runPromise(looksOf(random).pipe(Effect.provide(Logger.layer([Logger.make(({ message }) => void logged.push([message].flat().join(" ")))]))));
    const gaps = looks.slice(1).map((at, index) => at - (looks[index] ?? at));
    // Each wait the one before doubled, from 20 ms, to 120 ms at the most, then scaled by 0.8 + 0.4 x the jitter, as
    // the test's clock moves a millisecond at a time: the look comes on the first millisecond at or past its wait.
    const expected = gaps.map((_, index) => Math.ceil(Math.min(20 * 2 ** index, 120) * (0.8 + 0.4 * random)));
    assert.deepEqual(gaps, expected, `jitter ${random}: waited ${gaps.join(", ")} ms between looks`);
    // Admitted at its first look once the policy keeps its node, at 1200 ms; another node's rule, from 900 ms, admits it not.
    assert.ok((looks.at(-1) ?? 0) >= 1_200 && (looks.at(-2) ?? 0) < 1_200, `jitter ${random}: looked at ${looks.join(", ")} ms`);
    assert.equal(logged.filter((line) => line.startsWith("node-1 prepares no restore by URLs until")).length, 1);
    assert.equal(logged.filter((line) => line.startsWith("could not read whether node-1 is admitted")).length, 2);
  }
});
