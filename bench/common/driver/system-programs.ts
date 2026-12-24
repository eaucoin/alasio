/**
 * The random system programs (./fuzz.ts), each run in a session of its language: the cells that start its interpreter
 * (./fixtures/fuzz.*), which waits for a file to go; and those that end it and have it say what it holds.
 */
import { differences, expected, type FuzzLanguage, generate, LANGUAGES, programText, STEPS } from "./fuzz.ts";
import type { Runtime } from "./tasks/task.ts";

interface Interpreter {
  readonly runtime: Runtime;
  readonly file: string;
  readonly halt: string;
  /** The cell that reads everything back, told how much each queue must hold. */
  stop(queues: string): string;
}
const python = (call: string) => `import json\nprint("BENCH:" + json.dumps(bench.${call}))`;
const bun = (ask: string) => `programChild.stdin.write(${JSON.stringify(`${ask}\n`)}); await programChild.stdin.flush(); console.log("BENCH:" + await programSays());`;
const INTERPRETERS: Readonly<Record<FuzzLanguage, Interpreter>> = {
  c: { runtime: "c", file: "fuzz.c", halt: "z_halt();", stop: (queues) => `z_stop(${queues});` },
  cpp: { runtime: "cpp", file: "fuzz.cpp", halt: "zHalt();", stop: (queues) => `zStop({${queues}});` },
  python: { runtime: "python", file: "fuzz.py", halt: python("halt()"), stop: (queues) => python(`stop([${queues}])`) },
  bun: { runtime: "bun", file: "fuzz.bun.js", halt: bun("halt"), stop: (queues) => bun(`stop ${queues.replaceAll(",", "")}`) },
  rust: { runtime: "rust", file: "fuzz.rs", halt: "z_halt(&zed);", stop: (queues) => `z_stop(&zed, [${queues}]);` },
  go: { runtime: "go", file: "fuzz.go", halt: "zHalt()", stop: (queues) => `zStop([4]int{${queues}})` },
  csharp: { runtime: "dotnet-script", file: "fuzz.csx", halt: "Zed.Halt();", stop: (queues) => `Zed.Stop(${queues});` },
};
export const FIXTURES_OF_PROGRAMS = Object.values(INTERPRETERS).map(({ file }) => file);

export interface SystemProgram {
  readonly language: FuzzLanguage;
  readonly runtime: Runtime;
  /** Its steps, to be the file `<language>.steps` of the workspace. */
  readonly text: string;
  readonly start: readonly string[];
  readonly halt: string;
  /** The cell that reads back what it holds after `count` steps, and how that differs from what it must be. */
  stop(count: number): { readonly code: string; differ(said: Record<string, string>): string[] };
}

export function systemPrograms(seed: number, workspace: string, source: (name: string) => string): SystemProgram[] {
  return LANGUAGES.map((language) => {
    const { runtime, file, halt, stop } = INTERPRETERS[language];
    const steps = generate(seed, language);
    const text = source(file).replaceAll("@WORKSPACE@", workspace).replaceAll("@STEPS@", String(STEPS));
    const start =
      language === "python" ? [`import json\nPARAMS = json.loads(${JSON.stringify(JSON.stringify({ workspace }))})\n${text}`]
      : language === "bun" ? [`await Bun.write(${JSON.stringify(`${workspace}/interpreter.mjs`)}, ${JSON.stringify(text)});\nglobalThis.programChild = Bun.spawn([process.execPath, ${JSON.stringify(`${workspace}/interpreter.mjs`)}, ${JSON.stringify(workspace)}], { stdin: "pipe", stdout: "pipe", stderr: "pipe" });\nglobalThis.programReader = programChild.stdout.getReader();\nglobalThis.programSaid = "";\nglobalThis.programSays = async () => { while (!programSaid.includes("\\n")) { const { value, done } = await programReader.read(); if (done) throw new Error("the program ended: " + await new Response(programChild.stderr).text()); programSaid += new TextDecoder().decode(value); } const at = programSaid.indexOf("\\n"); const line = programSaid.slice(0, at); programSaid = programSaid.slice(at + 1); return line; };\nconsole.log("BENCH:" + await programSays());`]
      : text.split(/^\/\/---\n/mu).filter((cell) => cell.trim() !== "");
    return {
      language, runtime, text: programText(steps), start, halt,
      stop(count) {
        const wanted = expected(language, steps, count);
        return { code: stop(wanted.queues.join(", ")), differ: (said) => differences(wanted.said, said) };
      },
    };
  });
}
