/**
 * The cut-over of an installation of the release before (upgrades/from-10.0.30.sh), in how it
 * runs, without a cluster: its checks and refusals, its point of no return, and how a run
 * again goes on from where one before stopped. The end-to-end run's upgrade shard runs it on
 * an installation of that release (test/e2e/alasio.test.ts).
 */
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const SCRIPT = fileURLToPath(new URL("../upgrades/from-10.0.30.sh", import.meta.url));

/** The PATH the cut-over runs with: `bin`'s, and the system's. */
const pathOf = (bin: string) => [bin, "/usr/bin", "/bin"].join(delimiter);

/**
 * A machine for the cut-over: a kubectl that reaches its cluster and lists the namespaces
 * `namespaces` names, `<name>\t<branch label>` each; and an UPGRADE and an UPGRADE_CHECK,
 * each saying it ran, UPGRADE failing while `upgradeFails` is there.
 */
function machine() {
  const root = mkdtempSync(join(tmpdir(), "alasio-cut-over-"));
  const bin = join(root, "bin");
  const ran = join(root, "ran");
  const namespaces = join(root, "namespaces");
  const upgradeFails = join(root, "upgrade-fails");
  const peaksFail = join(root, "peaks-fail");
  const upgradeSays = join(root, "upgrade-says");
  const config = join(root, "config.json");
  mkdirSync(bin);
  writeFileSync(namespaces, "");
  writeFileSync(config, JSON.stringify({ target: { host: {} }, install: { host: { enabled: true } } }), { mode: 0o600 });
  writeFileSync(join(bin, "kubectl"), `#!/bin/sh
case "$*" in
  "get --raw=/readyz") exit 0 ;;
  "get namespace -l alasio.dev/branch -o jsonpath="*) cat '${namespaces}' ;;
  "delete lease --all-namespaces -l alasio.dev/folder-sizing=true --ignore-not-found") echo peaks >>'${ran}'; [ ! -e '${peaksFail}' ] ;;
  *) echo "kubectl $* is not the cut-over's" >&2; exit 2 ;;
esac
`, { mode: 0o755 });
  const out = join(root, "out");
  /** The cut-over, failing at `failAt` if given: what it came to. */
  const cutOver = (failAt?: string) => {
    const run = spawnSync("bash", [SCRIPT], {
      encoding: "utf8",
      env: {
        PATH: pathOf(bin),
        OUT: out,
        CONFIG: config,
        UPGRADE: `echo upgrade >>'${ran}' && { [ ! -e '${upgradeSays}' ] || cat '${upgradeSays}'; } && [ ! -e '${upgradeFails}' ]`,
        UPGRADE_CHECK: `echo check >>'${ran}'`,
        ...(failAt === undefined ? {} : { FAIL_AT: failAt }),
      },
    });
    return { code: run.status, said: run.stderr };
  };
  return {
    cutOver,
    /** What UPGRADE and UPGRADE_CHECK ran, in order, since the last time it was asked. */
    ran: () => {
      const read = existsSync(ran) ? readFileSync(ran, "utf8").split("\n").filter(Boolean) : [];
      rmSync(ran, { force: true });
      return read;
    },
    /** The cut-over's markers, of what it recorded. */
    marks: () => (existsSync(out) ? readdirSync(out).filter((name) => ["point-of-no-return", "upgraded"].includes(name)).sort() : []),
    namespaces: (listed: string) => writeFileSync(namespaces, listed),
    upgradeFails: (fails: boolean) => (fails ? writeFileSync(upgradeFails, "") : rmSync(upgradeFails, { force: true })),
    peaksFail: (fails: boolean) => (fails ? writeFileSync(peaksFail, "") : rmSync(peaksFail, { force: true })),
    /** What UPGRADE says as it runs. */
    upgradeSays: (said: string) => writeFileSync(upgradeSays, said),
    out,
    remove: () => rmSync(root, { recursive: true, force: true }),
  };
}

test("the cut-over checks, upgrades past its point of no return, and says it is through", () => {
  const at = machine();
  try {
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.deepEqual(at.ran(), ["check", "upgrade", "peaks"]);
    assert.deepEqual(at.marks(), ["point-of-no-return", "upgraded"]);
    assert.match(run.said, /cutting over from 10\.0\.30[^\n]*\n[^\n]* checking that no branch environment exists[^\n]*\n[^\n]* checking that the upgrade can run[^\n]*\n[^\n]* past the point of no return[^\n]*\n[^\n]* upgrading, from the cut-over begun at [^\n]*\n[^\n]* upgraded at \S+\n[^\n]* deleting the folders' memory peaks [^\n]*\n[^\n]* through\n$/u);
  } finally {
    at.remove();
  }
});

test("the cut-over refuses an OUT holding another cut-over's record, as one kept from the cut-over before, before anything, its record left as it is", () => {
  for (const [kept, said] of [
    // An earlier cut-over's, whose script named none: every step of it marked done.
    [{ "point-of-no-return": "2026-11-28T10:00:00Z\n", upgraded: "2026-11-28T10:05:00Z\n", remounted: "2026-11-28T10:06:00Z\n" }, /FAILED: \S+\/out holds the record of another cut-over, which says not whose \(point-of-no-return there\): give this one an OUT of its own\n$/u],
    // The cut-over before's, which names itself.
    [{ "cut-over": "the cut-over from 10.0.29\n", "point-of-no-return": "2026-12-02T10:00:00Z\n", upgraded: "2026-12-02T10:05:00Z\n" }, /FAILED: \S+\/out holds the record of the cut-over from 10\.0\.29, not of the cut-over from 10\.0\.30: give this one an OUT of its own\n$/u],
  ] as const) {
    const at = machine();
    try {
      mkdirSync(at.out);
      for (const [name, content] of Object.entries(kept)) writeFileSync(join(at.out, name), content);
      const refused = at.cutOver();
      assert.notEqual(refused.code, 0, refused.said);
      assert.match(refused.said, said);
      assert.deepEqual(at.ran(), []);
      assert.deepEqual(readdirSync(at.out).sort(), Object.keys(kept).sort());
    } finally {
      at.remove();
    }
  }
  // Its own record, which a run again reads, as it says whose it is.
  const at = machine();
  try {
    assert.equal(at.cutOver("after-the-upgrade").code, 1);
    assert.equal(readFileSync(join(at.out, "cut-over"), "utf8"), "the cut-over from 10.0.30\n");
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(at.ran(), ["check", "upgrade", "peaks"]);
  } finally {
    at.remove();
  }
});

test("the cut-over's list of what it keeps in OUT names everything it writes there, and nothing else, so that no record of another's is taken for its own", () => {
  const script = readFileSync(SCRIPT, "utf8");
  const listed = /^RECORDS="([^"]*)"$/mu.exec(script)?.[1]?.split(/\s+/u).filter(Boolean).sort() ?? [];
  // Every name the script puts after $OUT/, but its log, which anything may have begun, and OUT itself.
  const written = [...new Set([...script.matchAll(/\$OUT\/([A-Za-z0-9._-]+)/gu)].map(([, name]) => name ?? ""))].filter((name) => name !== "events.log").sort();
  assert.deepEqual(written, listed);
  // As a run of the cut-over before that its check refused leaves one: what the check said, none of the step markers.
  const at = machine();
  try {
    mkdirSync(at.out);
    writeFileSync(join(at.out, "upgrade-check.log"), "refused\n");
    const refused = at.cutOver();
    assert.notEqual(refused.code, 0, refused.said);
    assert.match(refused.said, /FAILED: \S+\/out holds the record of another cut-over, which says not whose \(upgrade-check\.log there\): give this one an OUT of its own\n$/u);
    assert.deepEqual(at.ran(), []);
  } finally {
    at.remove();
  }
});

/**
 * The lines of the shell script `script`, but its comments, that end a pipe in what may exit before it has read all it is
 * given, or read a grep -f's list, which with no line exits without reading: head; a grep that ends at a match or at a file
 * that has one (-q, -m, -l), of any of its options; a sed that quits (q, Q); an awk that exits. Under pipefail, what writes
 * to it dies of SIGPIPE, the pipe's failure, set -e's and a condition's false.
 */
const EARLY_EXITS = [
  /\|\s*head\b/u,
  /\|\s*grep\b[^|]*\s(?:-[A-Za-z]*[qml]\S*|--quiet|--silent|--max-count\S*|--files-with(?:out)?-match(?:es)?)(?=\s|$)/u,
  /\|\s*sed\b[^|]*(?:^|[\s;'"{}/0-9$])[qQ](?:[0-9]*)(?=[\s;'"}]|$)/u,
  /\|\s*awk\b[^|]*\bexit\b/u,
];
/** `script`'s commands a line each: a line continued (a backslash at its end), or a pipe at its end, joined with the next, so a pipe split over lines is scanned whole. */
const commandsOf = (script: string): string[] => script.replace(/\\\n/gu, " ").replace(/\|[ \t]*\n/gu, "| ").split("\n");
const earlyExits = (script: string) =>
  commandsOf(script).filter((line) => !/^\s*#/u.test(line) && (EARLY_EXITS.some((exits) => exits.test(line)) || /\bgrep\s+(?:[^|;&]*\s)?-[A-Za-z]*f\b/u.test(line)));

test("the cut-over ends no pipe in what may exit before it has read all it is given, nor greps a list that may be empty", () => {
  // As the cut-over from 10.0.28's remount step did, on a machine that served no layer lazily.
  assert.deepEqual(earlyExits([
    "# mounted | head names none in a comment",
    `mounted fuse | { grep -F -x -f "$OUT/layers-before" || true; } | sort -r | xargs -r -n 1 umount -l`,
    `printf '%s\\n' "$said" | grep -qi 'error'`,
    `printf '%s\\n' "$made" | grep -o 'x' | head -n 1`,
    `grep -qx 'passthrough = true' "$config"`,
    `printf '%s\\n' "$said" | grep -c .`,
  ].join("\n")).length, 3);
  // A sed that quits, an awk that exits, a grep that ends at a file with a match, and one that ends early by an option not its first.
  const early = [
    `printf '%s\\n' "$said" | sed -n '/ready/{p;q}'`,
    `printf '%s\\n' "$said" | sed 5q`,
    `printf '%s\\n' "$said" | sed '/ready/Q'`,
    `kubectl get pods | awk '/Running/ { print; exit }'`,
    `printf '%s\\n' "$said" | grep -l x`,
    `printf '%s\\n' "$said" | grep -E -q 'error'`,
    `printf '%s\\n' "$said" | grep -F --max-count=1 x`,
  ];
  // And what reads all it is given.
  const whole = [
    `printf '%s\\n' "$said" | sed 's/quiet/q/'`,
    `printf '%s\\n' "$said" | sed -n '/ready/p'`,
    `kubectl get pods | awk '{ print $1 }'`,
    `printf '%s\\n' "$said" | awk 'FILENAME == ARGV[1] { seen[$0] = 1; next }' "$OUT/before" -`,
    `printf '%s\\n' "$said" | grep -v -E 'lq|exit'`,
  ];
  assert.deepEqual(earlyExits([...early, ...whole].join("\n")), early);
  // A pipe split over lines, by a backslash or at a pipe, is scanned whole.
  assert.deepEqual(earlyExits([`printf '%s\\n' "$said" |`, "  grep -q x", `printf '%s\\n' "$said" \\`, "  | head -n 1", "kubectl get pods |", "  awk '{ print $1 }'"].join("\n")).length, 2);
});

test("the cut-over refuses a branch environment before it changes anything, naming each to delete, and no namespace that is no branch's own", () => {
  const at = machine();
  try {
    at.namespaces("alasio-branch-one\tone\nalasio-branch-two\ttwo\nalasio-sessions\tone\nother\t\n");
    const refused = at.cutOver();
    assert.notEqual(refused.code, 0);
    assert.match(refused.said, /FAILED: alasio upgrades main alone, and the branch environments 10\.0\.30 made [^\n]*\(alasio branch delete one, alasio branch delete two\)/u);
    assert.deepEqual([at.ran(), at.marks()], [[], []]);
    // A namespace labelled for a branch that is not that branch's own is no branch environment.
    at.namespaces("alasio-sessions\tone\n");
    assert.equal(at.cutOver().code, 0);
  } finally {
    at.remove();
  }
});

test("the cut-over failing before its point of no return leaves none, and a run again starts over", () => {
  const at = machine();
  try {
    const failed = at.cutOver("before-the-point-of-no-return");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /checking that the upgrade can run[^\n]*\n[^\n]* FAILED: a failure injected before the point of no return\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check"], []]);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.match(again.said, /checking that no branch environment exists/u);
    assert.deepEqual([at.ran(), at.marks()], [["check", "upgrade", "peaks"], ["point-of-no-return", "upgraded"]]);
  } finally {
    at.remove();
  }
});

test("the cut-over failing past its point of no return, or in its upgrade, goes on with the upgrade when run again, checking nothing again", () => {
  const at = machine();
  try {
    const failed = at.cutOver("past-the-point-of-no-return");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /FAILED: a failure injected past the point of no return, before the upgrade\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check"], ["point-of-no-return"]]);
    at.upgradeFails(true);
    const broken = at.cutOver();
    assert.notEqual(broken.code, 0);
    assert.match(broken.said, /FAILED: the upgrade failed \(upgrade\.log\): the cut-over run again goes on with it\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["upgrade"], ["point-of-no-return"]]);
    at.upgradeFails(false);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.doesNotMatch(again.said, /checking that/u);
    assert.deepEqual([at.ran(), at.marks()], [["upgrade", "peaks"], ["point-of-no-return", "upgraded"]]);
  } finally {
    at.remove();
  }
});

test("the cut-over failing once its upgrade is through goes on with what follows the upgrade alone when run again", () => {
  const at = machine();
  try {
    const failed = at.cutOver("after-the-upgrade");
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /FAILED: a failure injected once the upgrade was through\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check", "upgrade"], ["point-of-no-return", "upgraded"]]);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.doesNotMatch(again.said, /checking that|upgrading, from the cut-over/u);
    assert.match(again.said, /^[^\n]* upgraded at \S+\n[^\n]* deleting the folders' memory peaks [^\n]*\n[^\n]* through\n$/u);
    assert.deepEqual(at.ran(), ["peaks"]);
  } finally {
    at.remove();
  }
});

test("the cut-over deletes again, once the upgrade is through, the folders' memory peaks 10.0.29's gateway may have written as the cut-over before ran; failing to, it fails, and a run again deletes them, upgrading nothing again", () => {
  const at = machine();
  try {
    at.peaksFail(true);
    const failed = at.cutOver();
    assert.notEqual(failed.code, 0);
    assert.match(failed.said, /upgraded at \S+\n[^\n]* deleting the folders' memory peaks [^\n]*\n[^\n]* FAILED: the folders' memory peaks could not be deleted: the cut-over run again deletes them\n$/u);
    assert.deepEqual([at.ran(), at.marks()], [["check", "upgrade", "peaks"], ["point-of-no-return", "upgraded"]]);
    at.peaksFail(false);
    const again = at.cutOver();
    assert.equal(again.code, 0, again.said);
    assert.deepEqual(at.ran(), ["peaks"]);
  } finally {
    at.remove();
  }
});

test("the cut-over whose upgrade ends degraded, a workload waiting for room alone, is through, saying it is degraded and why", () => {
  const at = machine();
  try {
    at.upgradeSays([
      "alasio 10.0.30 runs in k3s on this machine.",
      "alasio 10.0.31 runs in k3s on this machine, degraded.",
      "degraded: alasio-lake-intake: alasio-lake-intake-5d4f8b7c9-x2v8q waits for room on node1: 600 MiB of memory short",
      "degraded: alasio-grafana: alasio-grafana-7c9d-k2m4p waits for room on node1: 128 MiB of memory short",
      "",
    ].join("\n"));
    const run = at.cutOver();
    assert.equal(run.code, 0, run.said);
    assert.match(run.said, /\n[^\n]* through, degraded: alasio-lake-intake: alasio-lake-intake-5d4f8b7c9-x2v8q waits for room on node1: 600 MiB of memory short; alasio-grafana: alasio-grafana-7c9d-k2m4p waits for room on node1: 128 MiB of memory short\n$/u);
    // Run again after an attempt that ended degraded and was not recorded upgraded, as one the machine stopped: of the attempt that
    // went through alone, through, as such.
    const again = machine();
    try {
      again.upgradeSays("alasio 10.0.31 runs in k3s on this machine, degraded.\ndegraded: alasio-lake-intake: alasio-lake-intake-0 waits for room on node1: 600 MiB of memory short\n");
      again.upgradeFails(true);
      assert.notEqual(again.cutOver().code, 0);
      again.upgradeSays("alasio 10.0.31 runs in k3s on this machine.\n");
      again.upgradeFails(false);
      const through = again.cutOver();
      assert.equal(through.code, 0, through.said);
      assert.match(through.said, /\n[^\n]* through\n$/u);
    } finally {
      again.remove();
    }
    // Not degraded: through, as such.
    const clean = machine();
    try {
      assert.match(clean.cutOver().said, /\n[^\n]* through\n$/u);
    } finally {
      clean.remove();
    }
  } finally {
    at.remove();
  }
});

test("the cut-over refuses to run without what it needs, or a cluster to reach, before it changes anything", () => {
  const root = mkdtempSync(join(tmpdir(), "alasio-cut-over-"));
  try {
    const run = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { PATH: "/usr/bin:/bin" } });
    assert.notEqual(run.status, 0);
    assert.match(run.stderr, /UPGRADE: the upgrade of the release/u);
    const unchecked = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { PATH: "/usr/bin:/bin", UPGRADE: "true" } });
    assert.notEqual(unchecked.status, 0);
    assert.match(unchecked.stderr, /UPGRADE_CHECK: a command proving UPGRADE can run/u);
    const needs = { PATH: pathOf(join(root, "bin")), OUT: join(root, "out"), UPGRADE: "true", UPGRADE_CHECK: "true" };
    const unconfigured = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: needs });
    assert.notEqual(unconfigured.status, 0);
    assert.match(unconfigured.stderr, /CONFIG: the file of the configuration/u);
    // A kubectl that reaches no cluster.
    mkdirSync(join(root, "bin"));
    writeFileSync(join(root, "bin", "kubectl"), "#!/bin/sh\nexit 1\n", { mode: 0o755 });
    const unread = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { ...needs, CONFIG: join(root, "none.json") } });
    assert.notEqual(unread.status, 0);
    assert.match(unread.stderr, /FAILED: CONFIG \S+none\.json cannot be read/u);
    writeFileSync(join(root, "config.json"), "{}");
    const unreached = spawnSync("bash", [SCRIPT], { encoding: "utf8", env: { ...needs, CONFIG: join(root, "config.json") } });
    assert.notEqual(unreached.status, 0);
    assert.match(unreached.stderr, /FAILED: kubectl does not reach the cluster/u);
    assert.ok(!existsSync(join(root, "out", "point-of-no-return")));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
