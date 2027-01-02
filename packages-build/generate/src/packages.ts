/** Every generated package, and whether each is as it would be written. */
import { Effect } from "effect";

import { problems } from "./generated.ts";
import { kubernetesPackage } from "./kubernetes.ts";
import { telegramPackage } from "./telegram.ts";

export const GENERATED = [kubernetesPackage, telegramPackage];

/** What of the repository at `root` is not what it would be written as. */
export const generatedProblems = Effect.fn("generatedProblems")(function* (
  root: string,
) {
  const packages = yield* Effect.forEach(GENERATED, (each) =>
    problems(root, each),
  );
  return packages.flat();
});
