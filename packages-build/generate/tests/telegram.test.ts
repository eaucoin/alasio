/** What is written of Telegram's Bot API, from a description of it. */
import { expect, test } from "@alasio/testing";
import { Effect } from "effect";

import { telegramPackage } from "../src/index.ts";

test(
  "each type is a Schema and a type, one of several told by what it always says, and each method what it is told and answers",
  Effect.gen(function* () {
    const written = yield* telegramPackage.write(
      JSON.stringify({
        version: "Bot API 1",
        types: {
          Box: [
            { name: "lids", types: ["Array of Array of Lid"], required: true },
            { name: "size", types: ["Integer", "String"], required: false },
          ],
          Lid: [
            { name: "type", types: ["String"], required: true, literal: "lid" },
          ],
        },
        methods: {
          send: {
            parameters: [
              {
                name: "all",
                types: ["Array of Box", "Array of Lid"],
                required: true,
              },
            ],
            returns: ["Boolean"],
          },
        },
      }),
    );
    expect(written.slice(written.indexOf("import"))).toMatchInlineSnapshot(`
      "import { Schema } from "effect";

      export const Lid = Schema.Struct({
        type: Schema.Literal("lid"),
      });
      export interface Lid extends Schema.Schema.Type<typeof Lid> {}

      export const Box = Schema.Struct({
        lids: Schema.Array(Schema.Array(Lid)),
        size: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
      });
      export interface Box extends Schema.Schema.Type<typeof Box> {}

      /** The methods called, by name: what each is told, and what it answers. */
      export const METHODS = {
        send: { parameters: Schema.Struct({
        all: Schema.Array(Schema.Union([Box, Lid])),
      }), result: Schema.Boolean },
      } as const;
      "
    `);
  }),
);

test(
  "a description without a type, a field or a method alasio uses is refused, each named",
  Effect.gen(function* () {
    const refused = yield* Effect.flip(
      telegramPackage.describe(
        JSON.stringify({ version: "Bot API 1", types: {}, methods: {} }),
      ),
    );
    expect(refused.message).toStartWith(
      "Telegram's Bot API has no update_id of Update",
    );
    expect(refused.message).toInclude("setWebhook");
  }),
);
