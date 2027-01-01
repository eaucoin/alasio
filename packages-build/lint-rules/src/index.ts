/**
 * The rules this repository holds its packages to that no linter has built in, as a plugin of
 * `bun lint`. Each looks at the shape of the code alone. What they refuse has one thing in
 * common: a type given up where a better one was at hand.
 */

/** A node of the syntax tree, as far as these rules read one. */
interface Node {
  readonly type: string;
  readonly [key: string]: unknown;
}

interface Comment {
  readonly value: string;
  readonly loc: unknown;
}

interface Context {
  readonly report: (problem: {
    readonly node?: Node;
    readonly loc?: unknown;
    readonly messageId: "refused";
  }) => void;
  readonly sourceCode: {
    readonly getAllComments: () => ReadonlyArray<Comment>;
  };
}

type Visitor = Readonly<Record<string, (node: Node) => void>>;

const isNode = (value: unknown): value is Node =>
  typeof value === "object" && value !== null && "type" in value;
const child = (node: Node | undefined, key: string): Node | undefined => {
  const value = node?.[key];
  return isNode(value) ? value : undefined;
};
const children = (node: Node | undefined, key: string): ReadonlyArray<Node> => {
  const value = node?.[key];
  return Array.isArray(value) ? value.filter(isNode) : [];
};
const nameOf = (node: Node | undefined): string | undefined =>
  typeof node?.["name"] === "string" ? node["name"] : undefined;

const GIVEN_UP = new Set([
  "TSUnknownKeyword",
  "TSAnyKeyword",
  "TSObjectKeyword",
]);
const givesUp = (type: Node | undefined): boolean =>
  type !== undefined && GIVEN_UP.has(type.type);
const typeArguments = (type: Node | undefined): ReadonlyArray<Node> =>
  children(
    child(type, "typeArguments") ?? child(type, "typeParameters"),
    "params",
  );
/** The type an annotation on `node` under `key` says. */
const annotated = (node: Node | undefined, key: string): Node | undefined =>
  child(child(node, key), "typeAnnotation");
const isConst = (assertion: Node): boolean =>
  nameOf(child(child(assertion, "typeAnnotation"), "typeName")) === "const";
const calls = (node: Node | undefined, method: string): boolean =>
  node?.type === "CallExpression" &&
  nameOf(child(child(node, "callee"), "property")) === method;

const rule = (
  refused: string,
  visit: (refuse: (node: Node) => void) => Visitor,
) => ({
  meta: { type: "problem", messages: { refused }, schema: [] },
  create: (context: Context): Visitor =>
    visit((node) => {
      context.report({ node, messageId: "refused" });
    }),
});
const everyFunction = (visit: (node: Node) => void): Visitor => ({
  ArrowFunctionExpression: visit,
  FunctionDeclaration: visit,
  FunctionExpression: visit,
});

const LITERALS = new Set([
  "ArrayExpression",
  "Literal",
  "ObjectExpression",
  "TemplateLiteral",
]);

export default {
  meta: { name: "alasio" },
  rules: {
    "directive-reason": {
      meta: {
        type: "problem",
        messages: {
          refused: "Say why after --, for whoever reads the exception.",
        },
        schema: [],
      },
      create: (context: Context): Visitor => ({
        Program: () => {
          for (const { value, loc } of context.sourceCode.getAllComments()) {
            if (
              /^\s*(?:eslint|oxlint)-disable/u.test(value) &&
              !/--\s*\S/u.test(value)
            ) {
              context.report({ loc, messageId: "refused" });
            }
          }
        },
      }),
    },
    "no-chained-assertion": rule(
      "Decode what is not of the type rather than assert twice.",
      (refuse) => ({
        TSAsExpression: (node) => {
          const inner = child(node, "expression");
          if (inner?.type === "TSAsExpression" && !isConst(inner)) {
            refuse(node);
          }
        },
      }),
    ),
    "no-conditional-empty-spread": rule(
      "Give the key a type that says it may be absent, or build the two objects apart.",
      (refuse) => ({
        SpreadElement: (node) => {
          const spread = child(node, "argument");
          const empty = [
            child(spread, "consequent"),
            child(spread, "alternate"),
          ].some(
            (side) =>
              side?.type === "ObjectExpression" &&
              children(side, "properties").length === 0,
          );
          if (spread?.type === "ConditionalExpression" && empty) {
            refuse(node);
          }
        },
      }),
    ),
    "no-filter-then-map": rule(
      "Do it in one pass with flatMap, which keeps what the filter learned of the type.",
      (refuse) => ({
        CallExpression: (node) => {
          if (
            calls(node, "map") &&
            calls(child(child(node, "callee"), "object"), "filter")
          ) {
            refuse(node);
          }
        },
      }),
    ),
    "no-known-value-widening": rule(
      "The value's own type is known: leave it, or hold it to one with satisfies.",
      (refuse) => ({
        VariableDeclarator: (node) => {
          if (
            givesUp(annotated(child(node, "id"), "typeAnnotation")) &&
            LITERALS.has(child(node, "init")?.type ?? "")
          ) {
            refuse(node);
          }
        },
      }),
    ),
    "no-object-parameter": rule("Say the parameter's shape.", (refuse) =>
      everyFunction((node) => {
        for (const parameter of children(node, "params")) {
          if (
            annotated(parameter, "typeAnnotation")?.type === "TSObjectKeyword"
          ) {
            refuse(parameter);
          }
        }
      }),
    ),
    "no-unknown-dictionary": rule(
      "Name the keys, or decode what has them with a Schema.",
      (refuse) => ({
        TSTypeReference: (node) => {
          const [key, value] = typeArguments(node);
          if (
            nameOf(child(node, "typeName")) === "Record" &&
            key?.type === "TSStringKeyword" &&
            givesUp(value)
          ) {
            refuse(node);
          }
        },
      }),
    ),
    "no-unknown-return": rule("Say what comes back.", (refuse) =>
      everyFunction((node) => {
        const returned = annotated(node, "returnType");
        if (
          givesUp(returned) ||
          (returned?.type === "TSTypeReference" &&
            givesUp(typeArguments(returned)[0]))
        ) {
          refuse(node);
        }
      }),
    ),
  },
};
