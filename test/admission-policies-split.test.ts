/**
 * The policies of an installation before its API server starts anew (cli/src/kube/policies.ts), on
 * a real API server: one whose long expression is a conjunction, as the releases before pinned a
 * pod's template by, is given in parts that refuse and admit what it did; and this release's is
 * applied over it, its variables each after those it reads.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import type { KubernetesObject, V1ValidatingAdmissionPolicy } from "@kubernetes/client-node";
import { Effect } from "effect";

import { kind, KubeApi } from "../cli/src/kube/api.ts";
import { labelled } from "../cli/src/kube/apply.ts";
import { conjuncts, splitPolicies, splitVariables } from "../cli/src/kube/policies.ts";
import { startKubeApiServer } from "./support/kube-apiserver.ts";

test("a conjunction's operands are those at its top level, whatever its strings and brackets hold, and within its parentheses; of what binds looser, itself", () => {
  assert.deepEqual(conjuncts('a && b == "x && (y" && c.all(k, k in d && e) && f.?g.orValue({}) == {}'), ["a", 'b == "x && (y"', "c.all(k, k in d && e)", "f.?g.orValue({}) == {}"]);
  assert.deepEqual(conjuncts('(a == "\\"&&" && b)'), ['a == "\\"&&"', "b"]);
  for (const whole of ["a && b || c", "a ? b && c : d", "(a && b) == (c && d)", "(a || b)", "a"]) assert.deepEqual(conjuncts(whole), [whole]);
  const long = Array.from({ length: 200 }, (_, index) => `variables.x["key-${index}"] == ${index}`).join(" && ");
  const split = splitVariables([{ name: "x", expression: "{}" }, { name: "pin", expression: `(${long})` }]);
  assert.equal(split[0]?.name, "x");
  assert.equal(split.at(-1)?.name, "pin");
  assert.equal(split.slice(1, -1).map(({ expression }) => expression).join(" && "), long);
  assert.equal(split.at(-1)?.expression, split.slice(1, -1).map(({ name }) => `variables.${name}`).join(" && "));
  assert.ok(split.every(({ expression }) => expression.length < 2_000));
});

test("a policy split refuses and admits what it did, and is replaced whole by the release's after it", async () => {
  const { kubeconfig } = await startKubeApiServer();
  const run = <A, E>(effect: Effect.Effect<A, E, KubeApi>) => Effect.runPromise(Effect.provide(effect, KubeApi.layer({ path: kubeconfig })));
  const apply = (object: KubernetesObject) => run(Effect.flatMap(KubeApi, (kube) => kube.apply(object)));
  const held = Object.fromEntries(Array.from({ length: 60 }, (_, index) => [`key-${index}`, `value && ${index}`]));
  const policy = (variables: { name: string; expression: string }[]) =>
    labelled({
      ...kind("ValidatingAdmissionPolicy"),
      metadata: { name: "held-configs" },
      spec: {
        failurePolicy: "Fail",
        matchConstraints: { resourceRules: [{ apiGroups: [""], apiVersions: ["*"], resources: ["configmaps"], operations: ["CREATE", "UPDATE"] }] },
        matchConditions: [{ name: "held", expression: 'object.metadata.name.startsWith("held-")' }],
        variables,
        validations: [{ expression: "variables.pin", message: "not what is held" }],
      },
    } as V1ValidatingAdmissionPolicy);
  const data = { name: "data", expression: "object.?data.orValue({})" };
  const pin = Object.entries(held).map(([key, value]) => `"${key}" in variables.data && variables.data["${key}"] == ${JSON.stringify(value)}`).join(" && ");
  await apply(policy([data, { name: "pin", expression: pin }]));
  await apply(labelled({ ...kind("ValidatingAdmissionPolicyBinding"), metadata: { name: "held-configs" }, spec: { policyName: "held-configs", validationActions: ["Deny"] } } as KubernetesObject));
  /** Whether a ConfigMap of `changed` is made, as a dry run: whether it is, or why not. */
  const made = (changed: Record<string, string>) =>
    run(Effect.flatMap(KubeApi, (kube) => kube.dryApply({ ...kind("ConfigMap"), metadata: { name: "held-one", namespace: "default" }, data: { ...held, ...changed } } as KubernetesObject)).pipe(Effect.as("made"), Effect.catch((error) => Effect.succeed(error.reason))));
  const refuses = async () => {
    for (const deadline = Date.now() + 30_000; (await made({ "key-59": "another" })) === "made"; await new Promise((resolve) => setTimeout(resolve, 100))) assert.ok(Date.now() < deadline, "the policy never came into force");
    assert.match(await made({ "key-0": "another" }), /not what is held/u);
    assert.equal(await made({}), "made");
  };
  await refuses();
  const variables = async () => (await run(Effect.flatMap(KubeApi, (kube) => kube.get<V1ValidatingAdmissionPolicy>({ ...kind("ValidatingAdmissionPolicy"), name: "held-configs" }))))?.spec?.variables?.map(({ name }) => name) ?? [];
  await run(splitPolicies);
  const split = await variables();
  assert.ok(split.length > 5 && split[0] === "data" && split.at(-1) === "pin", split.join(", "));
  await refuses();
  // Split already, it is left as it is.
  await run(splitPolicies);
  assert.deepEqual(await variables(), split);
  // The next release's: a variable the pin reads made before it, those of the split gone.
  await apply(policy([data, { name: "part0", expression: `variables.data == ${JSON.stringify(held)}` }, { name: "pin", expression: "variables.part0" }]));
  assert.deepEqual(await variables(), ["data", "part0", "pin"]);
  await refuses();
});
