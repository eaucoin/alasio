/**
 * Says on stderr that a test file's tests have ended, as they end, for ../exits.test.ts to bound how long its process takes
 * to end after them. Imported ahead of the file (--import), its hook is the first of the file's own hooks run once its tests
 * have ended, those after it, as one stopping the file's API server (./kube-apiserver.ts), still to run.
 */
import { after } from "node:test";

/** The line said. */
export const TESTS_ENDED = "the file's tests have ended";

after(() => void process.stderr.write(`\n${TESTS_ENDED}\n`));
