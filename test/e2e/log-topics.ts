/** The log's topics, as its admin lists them, run as runScript says in the access applier's container: a JSON list of their names. */
import { logAdmin } from "../../src/log/access.ts";

const admin = logAdmin((process.env["LOG_BROKERS"] ?? "").split(","), process.env["LOG_ADMIN_PASSWORD"] ?? "");
console.log(JSON.stringify([...(await admin.topics()).keys()]));
await admin.close();
