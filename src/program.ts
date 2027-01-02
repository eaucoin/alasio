/**
 * alasio's server, one program that is each of the things an installation runs of alasio's image: which, its first argument
 * says (PROGRAMS). Each is loaded alone, so none waits on another's modules, and each starts its telemetry before what it
 * records is loaded, where it has any.
 */

/** What the program is, by its first argument; what follows is that one's own. */
const PROGRAMS: Readonly<Record<string, (args: readonly string[]) => Promise<unknown>>> = {
  /** The Telegram bot of an environment. */
  bot: () => import("./index.ts"),
  /** The sandbox gateway. */
  gateway: () => import("./gateway/main.ts"),
  /** The receiver of the sandboxes' telemetry. */
  receiver: () => import("./receiver/main.ts"),
  /** A harness's host, in a pool's pod. */
  harness: () => import("./harness/main.ts"),
  /** The relay of an environment's Codex login; a login at the operator's terminal; and what is kept of one. */
  "codex-login": () => import("./codex/relay-main.ts"),
  "codex-login-device": () => import("./codex/login-device.ts"),
  "codex-login-state": () => import("./codex/login-state.ts"),
  /** The log's access: kept, or changed once for a branch's. */
  "log-access": async ([mode]) => await (await import("./log/access.ts")).logAccess(mode),
  /** Neon's setup, its control, and a pass of its bucket's expiry. */
  "neon-setup": async () => await (await import("../neon/control/kube-setup.ts")).setUpStack(),
  "neon-control": () => import("../neon/control/service.ts"),
  "neon-expiry": async () => await (await import("../neon/control/expiry.ts")).expireOnce(),
};

const [name = "bot", ...args] = process.argv.slice(2);
const program = PROGRAMS[name];
if (program === undefined) {
  console.error(`alasio's server is no ${name}: one of ${Object.keys(PROGRAMS).join(", ")}`);
  process.exit(2);
}
await program(args);
