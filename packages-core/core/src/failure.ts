/**
 * What a failure reads as, in a sentence, a diagnostic or a reason kept with a session. What is
 * caught may be anything, so each takes anything.
 */
import type * as HttpClientError from "effect/http/HttpClientError";
import type * as PlatformError from "effect/PlatformError";
import * as Predicate from "effect/Predicate";

const isAggregate = (
  failure: unknown,
): failure is Error & { readonly errors: ReadonlyArray<unknown> } =>
  Predicate.isError(failure) &&
  failure.name === "AggregateError" &&
  "errors" in failure &&
  Array.isArray(failure.errors);

const describedWithin = (
  failure: unknown,
  within: ReadonlySet<unknown>,
): string => {
  if (!Predicate.isError(failure)) {
    return String(failure);
  }
  if (!isAggregate(failure)) {
    return `${failure.name}: ${failure.message}`;
  }
  if (within.has(failure)) {
    return "AggregateError: circular aggregate cause";
  }
  const around = new Set([...within, failure]);
  const nested = failure.errors
    .map((each) => describedWithin(each, around))
    .join("; ");
  const suffix = nested === "" ? "" : `: ${nested}`;
  return suffix !== "" && failure.message.endsWith(suffix)
    ? failure.message
    : `${failure.message}${suffix}`;
};

/** A failure's name and message, those of the failures it gathers with it. */
export const describeFailure = (failure: unknown): string =>
  describedWithin(failure, new Set());

/** One failure gathering `failures`, `message` saying what of, and its own message all of theirs. */
export const aggregateFailure = (
  message: string,
  failures: ReadonlyArray<unknown>,
): AggregateError => {
  const details = failures.map(describeFailure).join("; ");
  return new AggregateError(
    failures,
    details === "" ? message : `${message}: ${details}`,
  );
};

/**
 * A failure for a reason kept or a diagnostic: its stack, where it has one. One whose message is made
 * of its fields has it only once its stack was taken, which then does not say it.
 */
export const failureDetail = (failure: unknown): string => {
  if (!Predicate.isError(failure)) {
    return String(failure);
  }
  const { message, stack } = failure;
  if (stack === undefined || stack === "") {
    return message;
  }
  const [first = "", ...frames] = stack.split("\n");
  return stack.includes(message)
    ? stack
    : [`${first}: ${message}`, ...frames].join("\n");
};

/** One of the system's, or of a request over HTTP, which has what it came of. */
const isOfSystem = (
  failure: unknown,
): failure is PlatformError.PlatformError | HttpClientError.HttpClientError =>
  (Predicate.isTagged(failure, "PlatformError") ||
    Predicate.isTagged(failure, "HttpClientError")) &&
  Predicate.isError(failure);

/**
 * A failure's message alone, for a sentence that names it: for one of the system's or of a request's,
 * what the system said, without what was asked of it beside that.
 */
export const failureMessage = (failure: unknown): string => {
  const told = isOfSystem(failure)
    ? (failure.reason.cause ?? failure)
    : failure;
  return Predicate.isError(told) ? told.message : String(told);
};
