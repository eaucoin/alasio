/**
 * The package of Kubernetes' objects: from its API's own description, a Schema and a type of each
 * kind alasio makes or reads and of all that is in one, and where the API has each kind.
 */
import { Effect, Predicate, Result, Schema } from "effect";

import { type Generated } from "./generated.ts";

/** The kinds used, by their API version. */
const KINDS: Readonly<Record<string, ReadonlyArray<string>>> = {
  v1: [
    "ConfigMap",
    "Event",
    "Namespace",
    "Node",
    "PersistentVolume",
    "PersistentVolumeClaim",
    "Pod",
    "Secret",
    "Service",
    "ServiceAccount",
  ],
  "admissionregistration.k8s.io/v1": [
    "MutatingWebhookConfiguration",
    "ValidatingAdmissionPolicy",
    "ValidatingAdmissionPolicyBinding",
    "ValidatingWebhookConfiguration",
  ],
  "apiextensions.k8s.io/v1": ["CustomResourceDefinition"],
  "apiregistration.k8s.io/v1": ["APIService"],
  "apps/v1": ["ControllerRevision", "DaemonSet", "Deployment", "StatefulSet"],
  "autoscaling/v2": ["HorizontalPodAutoscaler"],
  "batch/v1": ["CronJob", "Job"],
  "coordination.k8s.io/v1": ["Lease"],
  "discovery.k8s.io/v1": ["EndpointSlice"],
  "networking.k8s.io/v1": ["NetworkPolicy"],
  "node.k8s.io/v1": ["RuntimeClass"],
  "policy/v1": ["PodDisruptionBudget"],
  "rbac.authorization.k8s.io/v1": [
    "ClusterRole",
    "ClusterRoleBinding",
    "Role",
    "RoleBinding",
  ],
  "scheduling.k8s.io/v1": ["PriorityClass"],
};

/** What no kind holds, but the API answers with. */
const ANSWERS = ["io.k8s.apimachinery.pkg.apis.meta.v1.Status"];

type Json = Schema.Json;
interface JsonObject {
  readonly [key: string]: Json;
}
const JsonObject = Schema.Record(Schema.String, Schema.Json);

const GroupVersionKind = Schema.Struct({
  group: Schema.String,
  version: Schema.String,
  kind: Schema.String,
});
type GroupVersionKind = typeof GroupVersionKind.Type;

/** As much of the API's description (Swagger 2.0) as is read. */
const Source = Schema.fromJsonString(
  Schema.Struct({
    swagger: Schema.Literal("2.0"),
    definitions: Schema.Record(Schema.String, JsonObject),
    paths: Schema.Record(
      Schema.String,
      Schema.Struct({
        post: Schema.optionalKey(
          Schema.Struct({
            "x-kubernetes-group-version-kind":
              Schema.optionalKey(GroupVersionKind),
          }),
        ),
      }),
    ),
  }),
);
type Source = typeof Source.Type;

/** A kind the API has: where its objects are, and which definition is of one. */
const Resource = Schema.Struct({
  apiVersion: Schema.String,
  kind: Schema.String,
  plural: Schema.String,
  namespaced: Schema.Boolean,
  definition: Schema.String,
});
type Resource = typeof Resource.Type;

/** A value, as far as the API's description says what one may be. */
interface Shape {
  readonly $ref?: string;
  readonly type?:
    "string" | "integer" | "number" | "boolean" | "array" | "object";
  readonly format?: string;
  readonly items?: Shape;
  readonly additionalProperties?: Shape;
  readonly properties?: Readonly<Record<string, Shape>>;
  readonly required?: ReadonlyArray<string>;
}
const Shape: Schema.Codec<Shape> = Schema.Struct({
  $ref: Schema.optionalKey(Schema.String),
  type: Schema.optionalKey(
    Schema.Literals([
      "string",
      "integer",
      "number",
      "boolean",
      "array",
      "object",
    ]),
  ),
  format: Schema.optionalKey(Schema.String),
  items: Schema.optionalKey(Schema.suspend(() => Shape)),
  additionalProperties: Schema.optionalKey(Schema.suspend(() => Shape)),
  properties: Schema.optionalKey(
    Schema.Record(
      Schema.String,
      Schema.suspend(() => Shape),
    ),
  ),
  required: Schema.optionalKey(Schema.Array(Schema.String)),
});

/** What of the API's description is kept: the kinds used, and every definition they come to. */
const Description = Schema.Struct({
  resources: Schema.Array(Resource),
  definitions: Schema.Record(Schema.String, Shape),
});
type Description = typeof Description.Type;

/** The API's description lacks something used. */
export class KindsMissing extends Schema.TaggedError<KindsMissing>()(
  "KindsMissing",
  { missing: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `Kubernetes' API has no ${this.missing.join(", ")}`;
  }
}

const REFERENCE = "#/definitions/";
const GROUP_VERSION_KIND = "x-kubernetes-group-version-kind";

const apiVersionOf = ({ group, version }: GroupVersionKind): string =>
  group === "" ? version : `${group}/${version}`;

const isObject = (value: Json): value is JsonObject =>
  Predicate.isObject(value) && !Array.isArray(value);

/** The names of the definitions `value` refers to. */
const referredTo = (value: Json): ReadonlyArray<string> => {
  if (Array.isArray(value)) {
    return value.flatMap((each: Json) => referredTo(each));
  }
  return isObject(value)
    ? Object.entries(value).flatMap(([key, each]) =>
        key === "$ref" && typeof each === "string"
          ? [each.slice(REFERENCE.length)]
          : referredTo(each),
      )
    : [];
};

/** `names`, and the names of every definition they come to. */
const closureOf = (
  definitions: Source["definitions"],
  names: ReadonlyArray<string>,
): ReadonlyArray<string> => {
  const found = new Set<string>();
  const add = (name: string): void => {
    if (found.has(name)) {
      return;
    }
    found.add(name);
    for (const each of referredTo(definitions[name] ?? {})) {
      add(each);
    }
  };
  for (const name of names) {
    add(name);
  }
  return [...found].toSorted();
};

const IN_NAMESPACE = "/namespaces/{namespace}/";

/** What is used of `source`. */
const describeKinds = (
  source: Source,
): Result.Result<
  {
    readonly resources: ReadonlyArray<Resource>;
    readonly definitions: Source["definitions"];
  },
  KindsMissing
> => {
  const isOf = Schema.is(Schema.Array(GroupVersionKind));
  const definitionOf = (of: GroupVersionKind): string | undefined =>
    Object.entries(source.definitions).find(([, definition]) => {
      const kinds = definition[GROUP_VERSION_KIND];
      return (
        isOf(kinds) &&
        kinds.length === 1 &&
        kinds.every(
          (each) =>
            each.kind === of.kind && apiVersionOf(each) === apiVersionOf(of),
        )
      );
    })?.[0];

  // An object is made where its kind's others are, which is the path its kind is posted to.
  const resources = Object.entries(source.paths).flatMap(([path, { post }]) => {
    const of = post?.[GROUP_VERSION_KIND];
    if (of === undefined || path.endsWith("}") || path.includes("{name}")) {
      return [];
    }
    const definition = definitionOf(of);
    return KINDS[apiVersionOf(of)]?.includes(of.kind) === true &&
      definition !== undefined
      ? [
          {
            apiVersion: apiVersionOf(of),
            kind: of.kind,
            plural: path.slice(path.lastIndexOf("/") + 1),
            namespaced: path.includes(IN_NAMESPACE),
            definition,
          },
        ]
      : [];
  });
  const missing = Object.entries(KINDS).flatMap(([apiVersion, kinds]) =>
    kinds.flatMap((kind) =>
      resources.some(
        (each) => each.apiVersion === apiVersion && each.kind === kind,
      )
        ? []
        : [`${kind} of ${apiVersion}`],
    ),
  );
  if (missing.length > 0) {
    return Result.fail(new KindsMissing({ missing }));
  }
  const names = closureOf(source.definitions, [
    ...resources.map(({ definition }) => definition),
    ...ANSWERS,
  ]);
  return Result.succeed({
    resources,
    definitions: Object.fromEntries(
      names.map((name) => [name, source.definitions[name] ?? {}]),
    ),
  });
};

const capital = (word: string): string =>
  `${word.slice(0, 1).toUpperCase()}${word.slice(1)}`;

/**
 * What each definition is called: its version and its name, as `V1Pod`; of names that are in more
 * than one group of the API, with the group's before, as `ApiextensionsV1ServiceReference`.
 */
const namesOf = (
  definitions: ReadonlyArray<string>,
): ReadonlyMap<string, string> => {
  const parts = definitions.map((definition) => {
    const [name = "", version = "", group = ""] = definition
      .split(".")
      .toReversed();
    const versioned = /^v\d/u.test(version) ? capital(version) : "";
    return { definition, name: `${versioned}${name}`, group: capital(group) };
  });
  return new Map(
    parts.map(({ definition, name, group }) => [
      definition,
      parts.filter((each) => each.name === name).length > 1
        ? `${group}${name}`
        : name,
    ]),
  );
};

/** What the API's description says less of than is so. */
const SAID_OTHERWISE: Readonly<Record<string, string>> = {
  // Described as a string, of the format int-or-string.
  "io.k8s.apimachinery.pkg.util.intstr.IntOrString":
    "Schema.Union([Schema.Number, Schema.String])",
};

/** What holds no other value, as a Schema and as a type. */
const SCALARS = {
  string: { schema: "Schema.String", type: "string" },
  integer: { schema: "Schema.Number", type: "number" },
  number: { schema: "Schema.Number", type: "number" },
  boolean: { schema: "Schema.Boolean", type: "boolean" },
} as const;

const key = (name: string): string =>
  /^[A-Za-z_$][\w$]*$/u.test(name) ? name : JSON.stringify(name);

/** The source of the package's index, from what is kept of the API's description. */
const sourceOf = ({ resources, definitions }: Description): string => {
  const names = namesOf(Object.keys(definitions));
  const written = new Set<string>();
  const sources: Array<string> = [];

  const literals = new Map(
    resources.map(({ definition, apiVersion, kind }) => [
      definition,
      { apiVersion, kind },
    ]),
  );

  const schemaOf = (shape: Shape): string => {
    if (shape.$ref !== undefined) {
      const definition = shape.$ref.slice(REFERENCE.length);
      write(definition);
      const name = names.get(definition) ?? definition;
      // One that is still being written holds itself.
      return written.has(definition)
        ? name
        : `Schema.suspend((): Schema.Codec<${name}> => ${name})`;
    }
    if (shape.type === undefined) {
      return "Schema.Json";
    }
    if (shape.type === "array") {
      return `Schema.Array(${schemaOf(shape.items ?? {})})`;
    }
    return shape.type === "object"
      ? objectOf(shape)
      : SCALARS[shape.type].schema;
  };
  const objectOf = (shape: Shape, of?: string): string => {
    if (shape.properties === undefined) {
      return `Schema.Record(Schema.String, ${schemaOf(shape.additionalProperties ?? {})})`;
    }
    const fixed = of === undefined ? undefined : literals.get(of);
    const fields = Object.entries(shape.properties).map(([name, field]) => {
      const literal =
        name === "apiVersion" || name === "kind" ? fixed?.[name] : undefined;
      const schema =
        literal === undefined
          ? schemaOf(field)
          : `Schema.Literal(${JSON.stringify(literal)})`;
      if (shape.required?.includes(name) !== true) {
        return `${key(name)}: Schema.optionalKey(${schema})`;
      }
      return `${key(name)}: ${schema}`;
    });
    return `Schema.Struct({\n  ${fields.join(",\n  ")},\n})`;
  };

  const begun = new Set<string>();
  const write = (definition: string): void => {
    if (begun.has(definition)) {
      return;
    }
    begun.add(definition);
    const shape = definitions[definition] ?? {};
    const name = names.get(definition) ?? definition;
    const schema =
      SAID_OTHERWISE[definition] ??
      (shape.properties === undefined
        ? schemaOf(shape)
        : objectOf(shape, definition));
    written.add(definition);
    const holdsItself = schema.includes(`Schema.Codec<${name}>`);
    sources.push(
      holdsItself
        ? `${interfaceOf(name, shape)}\nexport const ${name}: Schema.Codec<${name}> = ${schema};`
        : `export const ${name} = ${schema};\nexport ${
            shape.properties === undefined
              ? `type ${name} = typeof ${name}.Type;`
              : `interface ${name} extends Schema.Schema.Type<typeof ${name}> {}`
          }`,
    );
  };

  /** The type of one that holds itself, which no Schema can be asked for. */
  const typeOf = (shape: Shape): string => {
    if (shape.$ref !== undefined) {
      const definition = shape.$ref.slice(REFERENCE.length);
      return names.get(definition) ?? definition;
    }
    if (shape.type === undefined) {
      return "Schema.Json";
    }
    if (shape.type === "array") {
      return `ReadonlyArray<${typeOf(shape.items ?? {})}>`;
    }
    return shape.type === "object"
      ? `Readonly<Record<string, ${typeOf(shape.additionalProperties ?? {})}>>`
      : SCALARS[shape.type].type;
  };
  const interfaceOf = (name: string, shape: Shape): string =>
    `export interface ${name} {${Object.entries(shape.properties ?? {})
      .map(
        ([field, of]) =>
          `\n  readonly ${key(field)}${shape.required?.includes(field) === true ? "" : "?"}: ${typeOf(of)};`,
      )
      .join("")}\n}`;

  for (const definition of Object.keys(definitions)) {
    write(definition);
  }
  const kinds = resources.map(
    ({ definition, ...resource }) =>
      `${key(resource.kind)}: { ${Object.entries(resource)
        .map(([name, value]) => `${name}: ${JSON.stringify(value)}`)
        .join(", ")}, schema: ${names.get(definition) ?? definition} }`,
  );
  const lists = Object.values(definitions).flatMap(
    ({ properties = {}, required = [] }) =>
      required.flatMap((name) =>
        properties[name]?.type === "array" ? [JSON.stringify(name)] : [],
      ),
  );
  return [
    ...sources,
    `/** The fields that are lists that are always there. The API gives one that is empty as null. */\nexport const LISTS: ReadonlySet<string> = new Set([\n${[
      ...new Set(lists),
    ]
      .toSorted()
      .map((name) => `  ${name},\n`)
      .join("")}]);`,
    `/** The kinds used, by name: where the API has each, and the Schema of an object of it. */\nexport const KINDS = {${kinds.map((kind) => `\n  ${kind},`).join("")}\n} as const;`,
  ].join("\n\n");
};

const Kept = Schema.fromJsonString(Description);

export const kubernetesPackage: Generated = {
  directory: "packages-generated/kubernetes",
  // Of the version of the k3s that is pinned (cluster/node/pins.json).
  source: {
    url: "https://raw.githubusercontent.com/kubernetes/kubernetes/v1.37.1/api/openapi-spec/swagger.json",
    sha256: "465276aedf437726de5a6ed23a41b86d78bb0d347edf251a755ae26a93cdd8a6",
  },
  describe: Effect.fnUntraced(function* (source) {
    const read = yield* Schema.decodeUnknownEffect(Source)(source);
    const used = yield* Effect.fromResult(describeKinds(read));
    const kept = yield* Schema.decodeUnknownEffect(Description)(used);
    return yield* Schema.decodeUnknownEffect(Schema.Json)(kept);
  }),
  write: (described) =>
    Effect.map(
      Schema.decodeUnknownEffect(Kept)(described),
      (description) => `/**
 * The objects of Kubernetes' API, of version 1.37, as it describes them: what alasio makes and
 * reads of it. Written by bun run generate from description.json, and not by hand.
 */
import { Schema } from "effect";

${sourceOf(description)}
`,
    ),
};
