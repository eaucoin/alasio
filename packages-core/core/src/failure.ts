/**
 * What a failure reads as, in a sentence. What is caught may be anything, so it takes anything.
 */
import * as Predicate from "effect/Predicate";

/** A failure's message alone, for a sentence that names it. */
export const failureMessage = (failure: unknown): string =>
  Predicate.isError(failure) ? failure.message : String(failure);
