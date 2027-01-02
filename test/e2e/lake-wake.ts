/**
 * Tells main's lake loader transcripts were written, as alasio does once its stores have committed them
 * (src/neon/lake-wake.ts): a record on main's wake topic, written as alasio's principal, run as runScript says in alasio's
 * container.
 */
import { readFileSync } from "node:fs";

import { Producer } from "@platformatic/kafka";

const {
  ALASIO_LOG_BROKERS: brokers = "",
  ALASIO_LOG_USERNAME: username = "",
  ALASIO_LOG_PASSWORD_FILE: passwordFile = "",
  ALASIO_LAKE_WAKE_TOPIC: topic = "",
} = process.env;
const producer = new Producer({ clientId: "e2e", bootstrapBrokers: brokers.split(","), sasl: { mechanism: "SCRAM-SHA-512", username, password: readFileSync(passwordFile, "utf8").trim() } });
await producer.send({ messages: [{ topic, value: Buffer.from("{}") }] });
await producer.close();
