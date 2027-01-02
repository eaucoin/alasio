/** What is said of a package of alasio's command line that is not as it should be. */
import { expect, test } from "@alasio/testing";
import { Effect } from "effect";

import { FILES, problemsOf, problemsOfAnswers } from "../src/index.ts";

test(
  "the package holds the command line alone: what is beside it is refused, and what it lacks is said",
  Effect.sync(() => {
    expect({
      whole: problemsOf(FILES),
      other: problemsOf([
        "package.json",
        "bin/alasio",
        "alasio.mjs",
        "src/main.ts",
      ]),
    }).toMatchInlineSnapshot(`
      {
        "other": [
          "src/main.ts is not of the command line",
          "linux-x64/alasio is missing",
        ],
        "whole": [],
      }
    `);
  }),
);

test(
  "a command line of another version, or that lists not every command, is refused",
  Effect.sync(() => {
    const listed = [
      "init",
      "up",
      "status",
      "logs",
      "restart",
      "upgrade",
      "login",
      "lake",
      "down",
      "uninstall",
    ].map((name) => `  ${name}  What it does`);
    expect({
      right: problemsOfAnswers("1.2.3", {
        version: "alasio v1.2.3",
        help: listed.join("\n"),
      }),
      wrong: problemsOfAnswers("1.2.3", {
        version: "alasio v1.2.2",
        help: listed.slice(1).join("\n"),
      }),
    }).toMatchInlineSnapshot(`
      {
        "right": [],
        "wrong": [
          "alasio --version answered alasio v1.2.2, not 1.2.3",
          "alasio --help lists no init",
        ],
      }
    `);
  }),
);
