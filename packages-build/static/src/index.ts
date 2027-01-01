/**
 * Everything about this repository that can be checked without running alasio: its types, its
 * lint, its formatting, what each package may depend on, the versions it pins, and that the
 * folders being moved out of only shrink. `bun run static` runs every check side by side and
 * says all that failed.
 */
export * from "./catalog.ts";
export * from "./checks.ts";
export * from "./layout.ts";
export * from "./moving.ts";
export * from "./versions.ts";
