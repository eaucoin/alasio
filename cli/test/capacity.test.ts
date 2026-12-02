/**
 * What alasio status says of a node short of memory (cli/src/capacity.ts): the threshold its
 * kubelet evicts below, which nodes' kubelets are asked it, what of kubelet's evictions falls
 * within the hour, and by which workload and node they are said.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { describeMemoryPressure, type Evicted, evictedWithinHour, evictedWorkload, evictionThresholdBytes, mayBeShort } from "../src/capacity.ts";

const MIB = 2 ** 20;
const GIB = 2 ** 30;

test("takes the threshold a kubelet evicts below from its configuration, soft before hard, as a quantity or a share of the node's memory, else alasio's own where alasio made the cluster", () => {
  assert.equal(evictionThresholdBytes({ evictionSoft: { "memory.available": "1536Mi" }, evictionHard: { "memory.available": "1Gi" } }, 16 * GIB, false), 1536 * MIB);
  assert.equal(evictionThresholdBytes({ evictionHard: { "memory.available": "1Gi" } }, 16 * GIB, false), GIB);
  assert.equal(evictionThresholdBytes({ evictionSoft: { "memory.available": "10%" } }, 16 * GIB, false), 1.6 * GIB);
  // Not read, or saying none: the 1536Mi alasio starts its kubelets with, on a cluster it made; not known on another.
  assert.equal(evictionThresholdBytes(null, 16 * GIB, true), 1536 * MIB);
  assert.equal(evictionThresholdBytes({}, 16 * GIB, true), 1536 * MIB);
  assert.equal(evictionThresholdBytes(null, 16 * GIB, false), null);
});

test("asks a node's kubelet its threshold only where the node may be short: under pressure, or with less available than a tenth of its memory and 2 GiB", () => {
  assert.equal(mayBeShort(true, null, 16 * GIB), true);
  assert.equal(mayBeShort(false, null, 16 * GIB), false);
  assert.equal(mayBeShort(false, 1.9 * GIB, 16 * GIB), true);
  assert.equal(mayBeShort(false, 2.1 * GIB, 16 * GIB), false);
  assert.equal(mayBeShort(false, 6 * GIB, 64 * GIB), true);
});

test("counts of an eviction event what falls within the hour: all of one begun within it, one or more of one begun before it, none of one last seen before it", () => {
  const now = Date.parse("2026-12-02T12:00:00Z");
  const ago = (minutes: number) => now - minutes * 60_000;
  assert.deepEqual(evictedWithinHour(8, ago(50), ago(1), now), { count: 8, orMore: false });
  assert.deepEqual(evictedWithinHour(8, ago(120), ago(1), now), { count: 1, orMore: true });
  assert.deepEqual(evictedWithinHour(1, ago(120), ago(1), now), { count: 1, orMore: false });
  assert.equal(evictedWithinHour(3, ago(130), ago(61), now), null);
});

test("names an evicted pod's workload, by its namespace where that is not alasio's, a CronJob's runs as one", () => {
  assert.equal(evictedWorkload("alasio", "alasio-seaweedfs-master-0", "alasio"), "alasio-seaweedfs-master");
  assert.equal(evictedWorkload("alasio", "alasio-keda-operator-7d9f8b6c5d-x2x9z", "alasio"), "alasio-keda-operator");
  assert.equal(evictedWorkload("alasio", "alasio-juicefs-dump-29937405-q4x2z", "alasio"), "alasio-juicefs-dump");
  assert.equal(evictedWorkload("alasio-sessions", "sandboxes-none-5c8796444-hljrb", "alasio"), "alasio-sessions/sandboxes-none");
});

test("says each node short of memory with its own kubelet's evictions, and other nodes' evictions on lines of their own", () => {
  const tally = (entries: readonly (readonly [string, Evicted])[]) => new Map(entries);
  const evicted = new Map([
    ["node1", tally([["alasio-seaweedfs-filer-store", { count: 8, orMore: false }]])],
    ["node2", tally([["alasio-keda-operator", { count: 1, orMore: true }]])],
    ["", tally([["alasio-log", { count: 1, orMore: false }]])],
  ]);
  const nodes = [
    { name: "node1", pressure: false, availableBytes: 4 * GIB, evictsBelowBytes: 1536 * MIB },
    { name: "node2", pressure: false, availableBytes: 1.2 * GIB, evictsBelowBytes: 1536 * MIB },
  ];
  assert.deepEqual(describeMemoryPressure(nodes, evicted), [
    "memory pressure on node2: 1.2 GiB available, the kubelet evicts below 1.5 GiB; evicted for memory in the last hour: alasio-keda-operator 1 or more",
    "evicted for memory in the last hour on a node its events do not say: alasio-log 1",
    "evicted for memory in the last hour on node1: alasio-seaweedfs-filer-store 8",
  ]);
  assert.deepEqual(describeMemoryPressure(nodes.slice(0, 1), new Map()), []);
});
