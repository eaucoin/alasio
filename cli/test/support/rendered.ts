/**
 * What alasio installs, as data: the objects of a configuration, each by its kind and name; what
 * differs between two such sets, a line for each place; and each setting of a configuration with a
 * value other than its own, so that every one can be changed alone.
 */
import { createHash } from "node:crypto";

import type { KubernetesObject } from "@kubernetes/client-node";
import { Predicate } from "effect";

import { VERSION } from "../../src/release.ts";

export type Json = null | boolean | number | string | readonly Json[] | { readonly [key: string]: Json };
type Table = { readonly [key: string]: Json };
export type Objects = Readonly<Record<string, Json>>;

const isTable = (value: Json | undefined): value is Table => typeof value === "object" && value !== null && !Array.isArray(value);
const isList = (value: Json | undefined): value is readonly Json[] => Array.isArray(value);

/** The JSON `text` is, where it is a table or a list written as JSON. */
function parsed(text: string): Json | undefined {
  if (!/^[[{]/u.test(text)) return undefined;
  try {
    return JSON.parse(text) as Json;
  } catch {
    return undefined;
  }
}

/** `value` opened: a text that is JSON as what it says, one of many lines as its lines. */
function opened(value: Json): Json {
  if (typeof value === "string") {
    const json = parsed(value);
    if (json !== undefined) return { json: opened(json) };
    return value.includes("\n") ? { lines: value.split("\n") } : value;
  }
  if (isList(value)) return value.map(opened);
  return isTable(value) ? Object.fromEntries(Object.entries(value).map(([key, each]) => [key, opened(each)])) : value;
}

/** `objects` by kind, namespace and name, a CustomResourceDefinition, which is another's, by its digest. */
export function objectsOf(objects: readonly KubernetesObject[]): Objects {
  const named = objects.map((object) => {
    const json = JSON.stringify(object).replaceAll(VERSION, "<version>");
    const value = object.kind === "CustomResourceDefinition" ? `sha256:${createHash("sha256").update(json).digest("hex")}` : opened(JSON.parse(json) as Json);
    return [[object.kind, object.metadata?.namespace, object.metadata?.name].filter(Predicate.isNotUndefined).join("/"), value] as const;
  });
  const twice = named.map(([name]) => name).filter((name, index, all) => all.indexOf(name) !== index);
  if (twice.length > 0) throw new Error(`rendered twice: ${twice.join(", ")}`);
  return Object.fromEntries(named);
}

/** What a list's item is known by, so that one that came or went is not a change of every one after it. */
function known(item: Json): string {
  if (isTable(item)) {
    const name = ["name", "mountPath", "key", "ip", "cidr"].map((key) => item[key]).find((each) => typeof each === "string");
    if (name !== undefined) return `${String(name)}${item["subPath"] === undefined ? "" : `:${String(item["subPath"])}`}`;
  }
  return JSON.stringify(item);
}

/** `list` as a table of its items by what each is known by, where no two are known by the same. */
function byKnown(list: readonly Json[]): Table | undefined {
  const table = Object.fromEntries(list.map((item) => [known(item), item]));
  return Object.keys(table).length === list.length ? table : undefined;
}

/** `list` as a table of its items by their places. */
const byPlace = (list: readonly Json[]): Table => Object.fromEntries(list.map((item, place) => [String(place), item]));

/** How much of a long text is shown on each side of what differs in it. */
const AROUND = 40;

/** What differs of two long texts, each with a little of what is around it; two short ones whole. */
function narrowed(was: string, now: string): readonly [was: string, now: string] {
  const shorter = Math.min(was.length, now.length);
  if (shorter <= 4 * AROUND) return [was, now];
  let before = 0;
  while (before < shorter && was[before] === now[before]) before += 1;
  let after = 0;
  while (after < shorter - before && was.at(-1 - after) === now.at(-1 - after)) after += 1;
  const [from, to] = [Math.max(0, before - AROUND), Math.max(0, after - AROUND)];
  return [`…${was.slice(from, was.length - to)}…`, `…${now.slice(from, now.length - to)}…`];
}

/** Each place where `now` is not as `was`, by its path: what was there, and what is. */
export function differences(was: Json | undefined, now: Json | undefined, path = ""): readonly (readonly [path: string, was: Json, now: Json])[] {
  const at = (key: string) => (path === "" ? key : `${path} › ${key}`);
  const within = (before: Table, after: Table) => [...new Set([...Object.keys(before), ...Object.keys(after)])].flatMap((key) => differences(before[key], after[key], at(key)));
  if (was !== undefined && now !== undefined && JSON.stringify(was) === JSON.stringify(now)) return [];
  if (isTable(was) && isTable(now)) return within(was, now);
  if (typeof was === "string" && typeof now === "string") return [[path, ...narrowed(was, now)]];
  if (isList(was) && isList(now)) {
    // Of texts or lists as many as there were, each against the one in its place.
    if (was.length === now.length && !was.some((item) => isTable(item) && known(item) !== JSON.stringify(item))) return within(byPlace(was), byPlace(now));
    const [before, after] = [byKnown(was), byKnown(now)];
    if (before !== undefined && after !== undefined) {
      const found = within(before, after);
      if (found.length > 0) return found;
    }
  }
  return [[path, was ?? "nothing", now ?? "nothing"]];
}

/** The widest a value is written on one line. */
const WIDTH = 160;

/** `value` as a recording is kept: what fits on a line on one, so that a change of it is a line's. */
export function written(value: Json, indent = ""): string {
  const line = JSON.stringify(value);
  if (line.length <= WIDTH || typeof value !== "object" || value === null) return line;
  const inner = `${indent} `;
  const [open, close, each] = isList(value)
    ? ["[", "]", value.map((item) => written(item, inner))]
    : ["{", "}", Object.entries(value).map(([key, item]) => `${JSON.stringify(key)}: ${written(item, inner)}`)];
  return `${open}\n${each.map((text) => inner + text).join(",\n")}\n${indent}${close}`;
}

/** A setting, by the keys that lead to it, and what it is unless given. */
export type Setting = readonly [path: readonly string[], value: Json];

/** Every setting of the configuration `config`. */
export function settingsOf(config: Json, path: readonly string[] = []): readonly Setting[] {
  return isTable(config) && Object.keys(config).length > 0
    ? Object.entries(config).flatMap(([key, value]) => settingsOf(value, [...path, key]))
    : [[path, config]];
}

const DIGEST = `sha256:${"0".repeat(64)}`;
/** A value a setting of each kind may have in place of its own. */
const OTHERS: readonly (readonly [RegExp, (text: string) => string])[] = [
  [/^(|sha256:[0-9a-f]{64})$/u, (text) => (text === "" ? "other" : DIGEST)],
  [/^[0-9]+(h|m|s|mb|Mi|Gi|GiB)?$/u, (text) => `${Number.parseInt(text, 10) * 2}${text.replace(/^[0-9]+/u, "")}`],
  [/^[0-9*]+ .*$/u, (text) => text.replace(/^[0-9]+/u, "41")],
  [/^\//u, (text) => `/other${text}`],
  [/^/u, (text) => `${text}-other`],
];

/** A value `value` may be changed to, of its own kind. */
export function other(value: Json): Json {
  if (typeof value === "boolean") return !value;
  if (typeof value === "number") return value + 1;
  return typeof value === "string" ? (OTHERS.find(([pattern]) => pattern.test(value))?.[1](value) ?? value) : value;
}

/** `base` with `value` at `path`. */
export function withSetting(base: Table, [key = "", ...rest]: readonly string[], value: Json): Table {
  const inner = base[key];
  return { ...base, [key]: rest.length === 0 ? value : withSetting(isTable(inner) ? inner : {}, rest, value) };
}
