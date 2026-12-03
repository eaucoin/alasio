// A test that passes, leaving a timer that holds the process open after it, as a scope never closed leaves its loops (../../exits.test.ts).
import { test } from "node:test";

test("passes, its timer left running", () => {
  setInterval(() => {}, 1_000);
});
