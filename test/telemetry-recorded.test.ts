/**
 * What alasio says of itself over OpenTelemetry, held to what it said when it was recorded
 * (./recorded/telemetry.json): each metric, span and attribute's name, and what it is of, which
 * dashboards, alerts and queries are written against, in an installation and by whoever runs
 * one. What of it the metrics of its programs no turn reaches are, ./metrics-recorded.test.ts. Recorded anew with RECORD=1, for a change that is meant.
 */
import { test } from "node:test";

import { startAlasio } from "./support/alasio.ts";
import { initMessage, successResult } from "./support/claude-sdk.ts";
import { otlpEndpoint } from "./support/otlp.ts";
import { heldTo } from "./support/recorded.ts";
import { answerThreadStart, answerTurn, answerTurnStart, mount } from "./support/scenarios.ts";
import { eventually } from "./support/wait.ts";

test("what alasio exports as it serves turns of Codex and of Claude Code is as recorded", async (t) => {
  const endpoint = await otlpEndpoint();
  t.after(() => endpoint.close());
  const alasio = await startAlasio({ folders: ["alpha"], telemetry: endpoint.url });
  t.after(() => alasio.close());
  const { telegram, codex, claude } = alasio;
  await mount(alasio, "codex", "alpha");
  telegram.say("Fix the build");
  await answerThreadStart(codex, "thread-1", alasio.folder("alpha"));
  await answerTurnStart(codex, "thread-1", "turn-1");
  answerTurn(codex, "thread-1", "turn-1", "Fixed.");
  await telegram.waitFor("sendRichMessage");
  const mark = telegram.mark();
  telegram.say("/service claude");
  await telegram.waitFor("sendMessage", (call) => call.params.text.startsWith("Service"), { mark });
  telegram.say("And the docs");
  const query = await claude.query(0);
  const { uuid } = await query.nextPrompt();
  query.emit(initMessage("session-1"), successResult({ result: "Documented.", session_id: "session-1", user_message_uuids: [uuid] }));
  await telegram.waitFor("sendRichMessage", () => true, { mark });
  // Asked of its database as metrics are collected, which a stopping alasio's no longer answers.
  await eventually("alasio to export how many replies it owes", () => endpoint.surface().metrics["alasio.outbox.pending"]);
  await alasio.stopped();
  heldTo("telemetry", endpoint.surface());
});
