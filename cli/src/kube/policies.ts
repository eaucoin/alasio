/**
 * The admission policies of the installation a cluster runs, before its API server starts anew.
 * It compiles every policy as it starts, admitting no write until it has, and its type checker
 * takes a time of the square of what an expression asks of generic functions: the policies of a
 * release before this one's hold pods to their templates a field at a time, each template one
 * expression of tens of kilobytes, which take it about 20 s together, past which k3s ends and is
 * started again, to compile them again. This release's take it under a second
 * (../manifests/admission.ts), but are applied once k3s runs. So the policies there are, of any
 * release, have each long variable that is a conjunction made the conjunction of variables of a
 * part of it each: the same policy, which admits and refuses what it did, compiled in a tenth of
 * the time.
 */
import type { V1ValidatingAdmissionPolicy } from "@kubernetes/client-node";
import { Effect } from "effect";

import { kind, KubeApi } from "./api.ts";
import { INSTALLATION_SELECTOR } from "./apply.ts";

/** A policy's variable: its name, and its CEL expression. */
interface Variable {
  readonly name: string;
  readonly expression: string;
}

/** A variable longer than this is split, its parts each about PART_LENGTH long. */
const LONG = 2_000;
const PART_LENGTH = 300;

/**
 * The operands of `expression`, CEL, where it is a conjunction, itself or within parentheses, the
 * operands of one that is longer than PART_LENGTH in its place: itself alone where it is none.
 */
export function conjuncts(expression: string): readonly string[] {
  const operands: string[] = [];
  let [depth, quote, from] = [0, "", 0];
  // Where the parenthesis the expression opens with closes.
  let closes = -1;
  for (let at = 0; at < expression.length; at++) {
    const char = expression[at] ?? "";
    if (quote) {
      if (char === "\\") at += 1;
      else if (char === quote) quote = "";
    } else if (char === '"' || char === "'") quote = char;
    else if ("([{".includes(char)) depth += 1;
    else if (")]}".includes(char)) {
      depth -= 1;
      if (depth === 0 && closes < 0) closes = at;
    } else if (depth > 0) continue;
    else if (expression.startsWith("&&", at)) {
      operands.push(expression.slice(from, at).trim());
      from = at + 2;
      at += 1;
    } else if (expression.startsWith("||", at) || (char === "?" && expression[at - 1] !== ".")) return [expression]; // Binds looser than &&.
  }
  if (operands.length > 0) {
    return [...operands, expression.slice(from).trim()].flatMap((operand) => (operand.length > PART_LENGTH ? conjuncts(operand) : [operand]));
  }
  if (!expression.startsWith("(") || closes !== expression.length - 1) return [expression];
  const inner = conjuncts(expression.slice(1, -1).trim());
  return inner.length > 1 ? inner : [expression];
}

/** `variables`, each longer than LONG that is a conjunction given as that of variables before it, a part of it each. */
export function splitVariables(variables: readonly Variable[]): readonly Variable[] {
  return variables.flatMap((variable) => {
    const operands = variable.expression.length > LONG ? conjuncts(variable.expression) : [];
    if (operands.length < 2) return [variable];
    const parts: string[] = [];
    for (const operand of operands) {
      const last = parts.at(-1);
      if (last !== undefined && last.length + operand.length < PART_LENGTH) parts[parts.length - 1] = `${last} && ${operand}`;
      else parts.push(operand);
    }
    const named = parts.map((expression, index) => ({ name: `${variable.name}_${index}`, expression }));
    return [...named, { name: variable.name, expression: named.map(({ name }) => `variables.${name}`).join(" && ") }];
  });
}

/**
 * Has the installation's policies compiled fast by an API server started anew, as the module says:
 * each with a variable to split applied with its variables split. One that cannot be is left as it
 * is, and said, as the API server compiles it all the same, only slower.
 */
export const splitPolicies: Effect.Effect<void, never, KubeApi> = Effect.gen(function*() {
  const kube = yield* KubeApi;
  const policies = yield* kube.list<V1ValidatingAdmissionPolicy>(kind("ValidatingAdmissionPolicy"), { labelSelector: INSTALLATION_SELECTOR });
  yield* Effect.forEach(policies, ({ metadata, spec }) => {
    const variables = (spec?.variables ?? []) as readonly Variable[];
    const split = splitVariables(variables);
    if (split.length === variables.length) return Effect.void;
    return kube.apply({
      ...kind("ValidatingAdmissionPolicy"),
      metadata: { name: metadata?.name ?? "", labels: metadata?.labels ?? {}, annotations: metadata?.annotations ?? {} },
      spec: { ...spec, variables: split },
    } as V1ValidatingAdmissionPolicy).pipe(
      Effect.andThen(Effect.logInfo(`split the long expressions of the admission policy ${metadata?.name}, which the API server compiles anew as it starts`)),
    );
  }, { discard: true });
}).pipe(Effect.catch((error) => Effect.logWarning(`the admission policies could not be split, so the API server may take a while to start: ${error.message}`)));
