/**
 * How alasio is tested. A test is an Effect, run here and nowhere else: its time is turned by hand,
 * what it started ends with it, and it is quick, or says that it is slow. What it expects is a
 * value.
 */
export * from "./always.ts";
export * from "./judge.ts";
export * from "./machine.ts";
export * from "./declare.ts";
