// A suite that fails with an object, not an error, one of what has no string form (../../runner.test.ts).
import { describe, test } from "node:test";

describe("a suite that fails with what has no string form", () => {
  throw Object.assign(Object.create(null) as object, { reason: "no room on the node" });
  test("never registered", () => {});
});
