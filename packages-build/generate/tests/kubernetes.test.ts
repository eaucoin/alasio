/** What is written of Kubernetes' objects, from what its API describes them as. */
import { expect, test } from "@alasio/testing";
import { Effect } from "effect";

import { kubernetesPackage } from "../src/index.ts";

const DESCRIBED = {
  resources: [
    {
      apiVersion: "group/v1",
      kind: "Box",
      plural: "boxes",
      namespaced: true,
      definition: "io.k8s.api.group.v1.Box",
    },
  ],
  definitions: {
    "io.k8s.api.group.v1.Box": {
      type: "object",
      required: ["lids", "size"],
      properties: {
        apiVersion: { type: "string" },
        kind: { type: "string" },
        lids: {
          type: "array",
          items: { $ref: "#/definitions/io.k8s.api.group.v1.Lid" },
        },
        size: { $ref: "#/definitions/io.k8s.api.other.v1.Size" },
        "x-port": { $ref: "#/definitions/io.k8s.util.intstr.Port" },
        labels: { type: "object", additionalProperties: { type: "boolean" } },
        anything: {},
      },
    },
    "io.k8s.api.group.v1.Lid": {
      type: "object",
      properties: {
        within: { $ref: "#/definitions/io.k8s.api.group.v1.Lid" },
        weight: { type: "integer", format: "int64" },
      },
    },
    "io.k8s.api.group.v1.Size": { type: "number" },
    "io.k8s.api.other.v1.Size": { type: "string" },
    "io.k8s.util.intstr.Port": { type: "string" },
  },
};

test(
  "each definition is a Schema and a type, one that holds itself and one whose name two groups have among them",
  Effect.gen(function* () {
    const written = yield* kubernetesPackage.write(JSON.stringify(DESCRIBED));
    expect(written.slice(written.indexOf("import"))).toMatchInlineSnapshot(`
      "import { Schema } from "effect";

      export interface V1Lid {
        readonly within?: V1Lid;
        readonly weight?: number;
      }
      export const V1Lid: Schema.Codec<V1Lid> = Schema.Struct({
        within: Schema.optionalKey(Schema.suspend((): Schema.Codec<V1Lid> => V1Lid)),
        weight: Schema.optionalKey(Schema.Number),
      });

      export const OtherV1Size = Schema.String;
      export type OtherV1Size = typeof OtherV1Size.Type;

      export const Port = Schema.String;
      export type Port = typeof Port.Type;

      export const V1Box = Schema.Struct({
        apiVersion: Schema.optionalKey(Schema.Literal("group/v1")),
        kind: Schema.optionalKey(Schema.Literal("Box")),
        lids: Schema.Array(V1Lid),
        size: OtherV1Size,
        "x-port": Schema.optionalKey(Port),
        labels: Schema.optionalKey(Schema.Record(Schema.String, Schema.Boolean)),
        anything: Schema.optionalKey(Schema.Json),
      });
      export interface V1Box extends Schema.Schema.Type<typeof V1Box> {}

      export const GroupV1Size = Schema.Number;
      export type GroupV1Size = typeof GroupV1Size.Type;

      /** The fields that are lists that are always there. The API gives one that is empty as null. */
      export const LISTS: ReadonlySet<string> = new Set([
        "lids",
      ]);

      /** The kinds used, by name: where the API has each, and the Schema of an object of it. */
      export const KINDS = {
        Box: { apiVersion: "group/v1", kind: "Box", plural: "boxes", namespaced: true, schema: V1Box },
      } as const;
      "
    `);
  }),
);

test(
  "a description without a kind alasio uses is refused, each named",
  Effect.gen(function* () {
    const refused = yield* Effect.flip(
      kubernetesPackage.describe(
        JSON.stringify({ swagger: "2.0", definitions: {}, paths: {} }),
      ),
    );
    expect(refused.message).toStartWith(
      "Kubernetes' API has no ConfigMap of v1, Event of v1, ",
    );
  }),
);
