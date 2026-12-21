import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";

test("the runner's host object says its disk's O_DIRECT copy and read bandwidth and how long a small write made durable takes", () => {
  // On a disk, not tmpfs, which takes no O_DIRECT: the test's temporary directory, as TMPDIR says it.
  const dir = mkdtempSync(join(tmpdir(), "host-"));
  try {
    // sudo stood in for: swap stays as it is.
    const bin = join(dir, "bin");
    execFileSync("mkdir", [bin]);
    writeFileSync(join(bin, "sudo"), "#!/bin/sh\nexit 0\n");
    chmodSync(join(bin, "sudo"), 0o755);
    const printed = execFileSync("bash", [new URL("../host.sh", import.meta.url).pathname, join(dir, "staging")], {
      env: { ...process.env, PATH: `${bin}:${process.env["PATH"] ?? ""}`, HOST_PROBE_MIB: "32" },
      encoding: "utf8",
    });
    const host = JSON.parse(printed) as Record<string, unknown>;
    for (const name of ["copy_mib_s", "read_mib_s", "fsync_ms"]) {
      assert.equal(typeof host[name], "number", `${name}: ${printed}`);
      assert.ok((host[name] as number) > 0, `${name}: ${printed}`);
    }
    // Its probes gone.
    assert.deepEqual(execFileSync("ls", ["-A", join(dir, "staging")], { encoding: "utf8" }), "");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
