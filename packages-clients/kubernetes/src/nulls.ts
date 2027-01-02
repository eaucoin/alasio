/** What is null, which to Kubernetes is what is not there. */
import { Predicate, type Schema } from "effect";

const isObject = (value: Schema.Json): value is Schema.JsonObject =>
  Predicate.isObject(value) && !Array.isArray(value);

const NONE: ReadonlySet<string> = new Set();

/**
 * `value` without the fields that are null, in it or in what it holds, but for those named in
 * `lists`, which are lists that are always there: one that is null is empty.
 */
export const withoutNulls = (value: Schema.Json, lists = NONE): Schema.Json => {
  if (Array.isArray(value)) {
    return value.map((each: Schema.Json) => withoutNulls(each, lists));
  }
  return isObject(value)
    ? Object.fromEntries(
        Object.entries(value).flatMap(([name, each]) => {
          if (each === null) {
            return lists.has(name) ? [[name, []]] : [];
          }
          return [[name, withoutNulls(each, lists)]];
        }),
      )
    : value;
};
