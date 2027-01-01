// What a child alasio is started with (node --import) for a test of its telemetry, which starts
// before its modules load, as in its image (../../src/index.ts).
import { startTelemetry } from "../../src/telemetry/start.ts";

await startTelemetry();
