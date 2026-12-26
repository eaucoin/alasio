/**
 * The node agent's ageing of the memory of the sandboxes bound to sessions as they work
 * (src/node-agent/ageing.ts), on a stand-in of the node's cgroups and of its kernel's lru_gen,
 * whose file holds what was written to it last.
 */
import assert from "node:assert/strict";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

import { Effect, Logger } from "effect";

import { agedBy, boundCgroups, keepAged } from "../src/node-agent/ageing.ts";

const POD = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod11_22.slice";
const SAID = `memcg     1 /
 node     0
          0     100          1          2
          3      10          1          2
memcg    61 ${POD}
 node     0
          4     900          0           0
          5     100          0           0
memcg    62 ${POD}/cri-containerd-a.scope
 node     0
         11     900          5           0
         12     100          5           0
         13      10          5           0
 node     1
          2     100          5           0
memcg    70 ${POD}-other
 node     0
          7       1          1           1
`;

test("each cgroup of the pod is aged on each node of memory from its newest generation, no other pod's", () => {
  assert.deepEqual(agedBy(SAID, POD), ["+ 61 0 5 1 1", "+ 62 0 13 1 1", "+ 62 1 2 1 1"]);
  assert.deepEqual(agedBy(SAID, "/kubepods.slice/gone.slice"), []);
  assert.deepEqual(agedBy("", POD), []);
});

test("a sandbox bound to a session is aged once it has worked, and not while it is idle; one no session is bound to, never; none where the kernel has no multi-gen LRU, which is said", async () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-ageing-"));
  try {
    const nodeRoot = join(root, "node");
    const attachRoot = join(root, "attach");
    const pod = (uid: string, name: string, bound: boolean) => {
      const cgroup = join(nodeRoot, "sys", "fs", "cgroup", "kubepods.slice", "kubepods-burstable.slice", `kubepods-burstable-pod${uid.replaceAll("-", "_")}.slice`);
      for (const directory of [cgroup, join(attachRoot, "sessions", name), join(nodeRoot, "var", "log", "pods", `sessions_${name}_${uid}`)]) mkdirSync(directory, { recursive: true });
      writeFileSync(join(cgroup, "memory.current"), "1\n");
      if (bound) writeFileSync(join(attachRoot, "sessions", name, "token"), "t");
      const used = (usec: number) => writeFileSync(join(cgroup, "cpu.stat"), `usage_usec ${usec}\nuser_usec 1\n`);
      used(1000);
      return used;
    };
    const used = pod("11-22", "bound", true);
    const other = pod("33-44", "free", false);
    assert.deepEqual(await boundCgroups(nodeRoot, attachRoot), [POD]);
    const lruGen = join(nodeRoot, "sys", "kernel", "debug", "lru_gen");
    mkdirSync(join(nodeRoot, "sys", "kernel", "debug"), { recursive: true });
    mkdirSync(join(nodeRoot, "sys", "kernel", "mm", "lru_gen"), { recursive: true });
    const said: string[] = [];
    const logged = Logger.layer([Logger.make(({ message }) => void said.push(String(message)))]);
    writeFileSync(join(nodeRoot, "sys", "kernel", "mm", "lru_gen", "enabled"), "0x0000\n");
    writeFileSync(lruGen, SAID);
    await Effect.runPromise(Effect.scoped(keepAged({ nodeRoot, attachRoot, periodMs: 20 })).pipe(Effect.provide(logged)));
    assert.match(said.join("\n"), /multi-gen LRU off/u);
    writeFileSync(join(nodeRoot, "sys", "kernel", "mm", "lru_gen", "enabled"), "0x0007\n");
    await Effect.runPromise(Effect.scoped(Effect.gen(function*() {
      yield* keepAged({ nodeRoot, attachRoot, periodMs: 20 });
      yield* Effect.sleep("100 millis");
      // Idle, less than what counts as work each look; and one that works bound to none.
      used(10_000);
      other(10_000_000);
      yield* Effect.sleep("100 millis");
      used(19_000);
      yield* Effect.sleep("100 millis");
      assert.equal(readFileSync(lruGen, "utf8"), SAID);
      used(60_000);
      yield* Effect.sleep("200 millis");
      // The stand-in's file is what was written, over what it held: the last ask, from the file's start.
      assert.match(readFileSync(lruGen, "utf8"), /^\+ 62 1 2 1 1/u);
      writeFileSync(lruGen, SAID);
      yield* Effect.sleep("100 millis");
      assert.equal(readFileSync(lruGen, "utf8"), SAID);
    })));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
