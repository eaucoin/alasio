/**
 * The lake's image as one program, which is each of the things run of it: which, its first argument says (PROGRAMS), each
 * loaded alone.
 */

/** What the program is, by its first argument; what follows is that one's own. */
const PROGRAMS: Readonly<Record<string, (args: readonly string[]) => Promise<unknown>>> = {
  /** The loader. */
  loader: () => import("./service.ts"),
  /** The telemetry's intake. */
  intake: () => import("./intake-service.ts"),
  /** A reader, its queries' endpoint; what it waits for as it stops; and a query of it. */
  endpoint: async () => (await import("./endpoint.ts")).serveEndpoint(),
  drain: async () => await (await import("./drain.ts")).drainReader(),
  query: async (args) => await (await import("./query.ts")).runQuery(args),
  /** A pass of maintenance's. */
  maintain: async ([pass]) => await (await import("./maintain.ts")).maintainOnce(pass),
};

const [name = "loader", ...args] = process.argv.slice(2);
const program = PROGRAMS[name];
if (program === undefined) {
  console.error(`the lake is no ${name}: one of ${Object.keys(PROGRAMS).join(", ")}`);
  process.exit(2);
}
await program(args);
