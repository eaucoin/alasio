/**
 * k3s on this machine (cli/src/cluster/host.ts): what it asks root for, by what alasio
 * installed, the files that set it, its service and the operator's kubeconfig; and up,
 * which waits for the node reported ready since k3s started anew, and its kubelet serving
 * its pods, and which, when root's work failed halfway, does the rest of it the next time.
 */
import type { V1Pod, V1RuntimeClass } from "@kubernetes/client-node";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, type TestContext } from "node:test";

import { NodeServices } from "@effect/platform-node";
import { Effect, Layer, Logger } from "effect";

import { BINDING_LABEL, KEY_ANNOTATION, POOL_LABEL } from "../../src/binder/names.ts";
import { untilHarnessesReleased } from "../src/bound-harnesses.ts";
import { HostCluster, kubeconfigState, planNode } from "../src/cluster/host.ts";
import { GVISOR_RELEASE_ANNOTATION, type UpOptions } from "../src/cluster/k3s.ts";
import { describeKept, keptReleases, releasesInUseOf, type SnapshotReleases, snapshotReleasesFrom } from "../src/kept-releases.ts";
import { Machine } from "../src/cluster/machine.ts";
import { gvisorReleases, NODE_PINS } from "../src/cluster/node.ts";
import { Root } from "../src/cluster/root.ts";
import { stargzConfig } from "../src/cluster/stargz.ts";
import type { Registries } from "../src/config.ts";
import { CERTIFICATE, serveFakeKube } from "./support/fake-kube.ts";
import { FakeMachine } from "./support/fake-machine.ts";
import { fakeReleases } from "./support/fake-releases.ts";

const INSTALLED = { k3s: NODE_PINS.k3s.version, gvisor: gvisorReleases(NODE_PINS), stargz: NODE_PINS.stargz.version, config: "digest" };
const RUNNING = { loaded: true, active: "active", enabled: true };
/** A cluster that runs nothing, as keptReleases reads it. */
const NOTHING_RUNS = { pods: new Map<string, readonly string[]>(), current: null };

test("planNode asks for nothing once all is as alasio installed it, and for what is not", () => {
  const plan = (changes: Partial<Parameters<typeof planNode>[1]>) =>
    planNode(NODE_PINS, { stamp: INSTALLED, config: "digest", unit: RUNNING, kubeconfig: "current", firewall: null, kept: gvisorReleases(NODE_PINS), ...changes });
  const none = { firewall: null, configure: false, gvisor: { install: [], remove: [] }, stargz: false, k3s: null, kubeconfig: false, renew: false };
  assert.deepEqual(plan({}), none);
  assert.deepEqual(plan({ stamp: null, unit: { loaded: false, active: "inactive", enabled: false } }), {
    firewall: null,
    configure: true,
    gvisor: { install: gvisorReleases(NODE_PINS), remove: [] },
    stargz: true,
    k3s: "install",
    kubeconfig: true,
    renew: false,
  });
  assert.deepEqual(plan({ config: "another" }), { ...none, configure: true, k3s: "restart", kubeconfig: true });
  assert.deepEqual(plan({ stamp: { ...INSTALLED, gvisor: ["20200101.0"] } }), { ...none, gvisor: { install: gvisorReleases(NODE_PINS), remove: ["20200101.0"] }, k3s: "restart", kubeconfig: true });
  assert.deepEqual(plan({ stamp: { ...INSTALLED, gvisor: [...INSTALLED.gvisor, "20200101.0"] } }), { ...none, gvisor: { install: [], remove: ["20200101.0"] }, k3s: "restart", kubeconfig: true });
  assert.deepEqual(plan({ stamp: { ...INSTALLED, gvisor: [] } }), { ...none, gvisor: { install: gvisorReleases(NODE_PINS), remove: [] }, k3s: "restart", kubeconfig: true });
  // A new stargz-snapshotter restarts k3s, and its daemon with it.
  assert.deepEqual(plan({ stamp: { ...INSTALLED, stargz: "v0.1.0" } }), { ...none, stargz: true, k3s: "restart", kubeconfig: true });
  assert.deepEqual(plan({ stamp: { ...INSTALLED, k3s: "v1.30.0+k3s1" } }), { ...none, k3s: "install", kubeconfig: true });
  assert.deepEqual(plan({ unit: { ...RUNNING, active: "inactive", enabled: false } }), { ...none, k3s: "start", kubeconfig: true });
  assert.deepEqual(plan({ unit: { ...RUNNING, active: "failed" } }), { ...none, k3s: "start", kubeconfig: true });
  assert.deepEqual(plan({ kubeconfig: "missing" }), { ...none, kubeconfig: true });
  assert.deepEqual(plan({ kubeconfig: "expiring" }), { ...none, kubeconfig: true, renew: true });
  // An active firewall lets the cluster's networks in once alasio has opened it, the same one, to them all.
  assert.deepEqual(plan({ firewall: "ufw" }), { ...none, firewall: "ufw" });
  const opened = { tool: "ufw" as const, networks: ["10.42.0.0/16", "10.43.0.0/16"], added: ["10.42.0.0/16"] };
  assert.deepEqual(plan({ firewall: "ufw", stamp: { ...INSTALLED, firewall: opened } }), none);
  assert.deepEqual(plan({ firewall: "firewalld", stamp: { ...INSTALLED, firewall: opened } }), { ...none, firewall: "firewalld" });
  assert.deepEqual(plan({ firewall: "ufw", stamp: { ...INSTALLED, firewall: { ...opened, networks: ["10.42.0.0/16"] } } }), { ...none, firewall: "ufw" });
  assert.deepEqual(plan({ stamp: { ...INSTALLED, firewall: opened } }), none);
  // A restart renews the certificates anyway.
  assert.deepEqual(plan({ kubeconfig: "expiring", config: "another" }), { ...none, configure: true, k3s: "restart", kubeconfig: true });
});

test("planNode installs a newly pinned gVisor release beside the one before it, and removes that once it is neither pinned nor named by a snapshot", () => {
  const plan = (releases: readonly string[], installed: readonly string[], named: SnapshotReleases | null = new Map()) =>
    planNode(fakeReleases({ gvisor: releases }).pins, {
      stamp: { ...INSTALLED, k3s: "v1.99.0+k3s1", gvisor: installed },
      config: "digest",
      unit: RUNNING,
      kubeconfig: "current",
      firewall: null,
      kept: keptReleases(releases, installed, named, NOTHING_RUNS),
    });
  assert.deepEqual(plan(["21000101.0", "20990101.0"], ["20990101.0"]).gvisor, { install: ["21000101.0"], remove: [] });
  assert.deepEqual(plan(["21000101.0", "20990101.0"], ["20990101.0", "21000101.0"]).gvisor, { install: [], remove: [] });
  assert.deepEqual(plan(["21010101.0", "21000101.0"], ["20990101.0", "21000101.0"]).gvisor, { install: ["21010101.0"], remove: ["20990101.0"] });
  assert.equal(plan(["21000101.0"], ["20990101.0", "21000101.0"]).k3s, "restart");
  // A release a snapshot names is kept, and every one where what they name is not known.
  assert.deepEqual(plan(["21010101.0", "21000101.0"], ["20990101.0", "21000101.0"], new Map([["20990101.0", ["alasio-sessions/fs-abc/s-1"]]])).gvisor, { install: ["21010101.0"], remove: [] });
  assert.deepEqual(plan(["21010101.0"], ["20990101.0", "21000101.0"], null).gvisor, { install: ["21010101.0"], remove: [] });
});

test("planNode, upgraded once where what the snapshots name is not known, keeps every release installed; upgraded again where it is known, removes the unnamed ones, restarting k3s once; and then plans nothing", () => {
  const pinned = ["21010101.0"];
  // As the node is once the first upgrade is through: the pinned release installed beside the ones before it.
  const installed = ["21010101.0", "20990101.0", "21000101.0"];
  const pins = fakeReleases({ gvisor: pinned }).pins;
  /** The plan against `gvisor` installed, its configuration that of the releases kept then, as up writes it, given what the snapshots name. */
  const plan = (gvisor: readonly string[], configured: readonly string[], named: SnapshotReleases | null) => {
    const kept = keptReleases(pinned, gvisor, named, NOTHING_RUNS);
    return planNode(pins, { stamp: { k3s: pins.k3s.version, stargz: pins.stargz.version, gvisor: [...gvisor], config: configured.join(",") }, config: kept.join(","), unit: RUNNING, kubeconfig: "current", firewall: null, kept });
  };
  const none = { firewall: null, configure: false, gvisor: { install: [], remove: [] }, stargz: false, k3s: null, kubeconfig: false, renew: false };
  // The gateway could not say, as one of a release before GET /snapshots/releases cannot: every release kept, nothing more to do.
  assert.deepEqual(plan(installed, installed, null), none);
  // It says now, naming none of the releases before: those removed, the configuration with them, k3s restarted once.
  assert.deepEqual(plan(installed, installed, new Map()), { ...none, configure: true, gvisor: { install: [], remove: ["20990101.0", "21000101.0"] }, k3s: "restart", kubeconfig: true });
  // Once that is through, nothing.
  assert.deepEqual(plan(pinned, pinned, new Map()), none);
});

test("the releases kept are the pinned ones first, then those installed that a snapshot names, as the sandbox gateway says, or a pod may run, and every one installed where either cannot be read", async () => {
  const read = (asked: Effect.Effect<unknown, { readonly message: string }>) => Effect.runPromise(snapshotReleasesFrom(asked).pipe(Effect.provide(Logger.layer([]))));
  const named = await read(Effect.succeed({ releases: { "20990101.0": ["alasio-sessions/fs-a/s-1", "alasio-sessions/fs-c/s-2"], "21000101.0": ["alasio-branch-one-sessions/fs-d/s-3"] } }));
  assert.deepEqual(named, new Map([["20990101.0", ["alasio-sessions/fs-a/s-1", "alasio-sessions/fs-c/s-2"]], ["21000101.0", ["alasio-branch-one-sessions/fs-d/s-3"]]]));
  // The gateway not reached, refusing, or answering what is not what it says: unknown, every release installed kept.
  for (const unread of [Effect.fail({ message: "no pod of sandbox-gateway runs" }), Effect.succeed({ releases: { "20990101.0": "fs-a" } }), Effect.succeed("not json")]) assert.equal(await read(unread), null);
  const used = new Map([["20970101.0", ["alasio-sessions/fs-e-restore-1"]]]);
  const runs = { pods: used, current: null };
  assert.deepEqual(keptReleases(["21010101.0"], ["20970101.0", "20980101.0", "20990101.0", "21010101.0"], named, NOTHING_RUNS), ["21010101.0", "20990101.0"]);
  // A release a pod runs, which no snapshot names, as a session restored and not saved since runs the release that took its snapshot.
  assert.deepEqual(keptReleases(["21010101.0"], ["20970101.0", "20980101.0", "20990101.0", "21010101.0"], named, runs), ["21010101.0", "20970101.0", "20990101.0"]);
  // And the release gvisor runs the pods made next with, as before this up makes it anew.
  assert.deepEqual(keptReleases(["21010101.0"], ["20970101.0", "20980101.0", "20990101.0", "21010101.0"], named, { ...runs, current: "20980101.0" }), ["21010101.0", "20970101.0", "20980101.0", "20990101.0"]);
  assert.deepEqual(keptReleases(["21010101.0"], ["20980101.0", "20990101.0"], null, runs), ["21010101.0", "20980101.0", "20990101.0"]);
  assert.deepEqual(keptReleases(["21010101.0"], ["20980101.0", "20990101.0"], named, null), ["21010101.0", "20980101.0", "20990101.0"]);
  // As status says them: each kept, with the snapshots naming it and the pods running it, then those named and not kept.
  assert.deepEqual(describeKept(["21010101.0", "20970101.0", "20990101.0"], named, used), [
    "gVisor 21010101.0, kept, which new sessions run: 0 snapshots name it",
    "gVisor 20970101.0, kept: 0 snapshots name it, and 1 pod runs it",
    "gVisor 20990101.0, kept: 2 snapshots name it",
    "gVisor 21000101.0, not kept: 1 snapshot names it, restored from bayma's checkpoints instead",
  ]);
  assert.deepEqual(describeKept(["21010101.0"], null, null), ["gVisor 21010101.0, kept, which new sessions run: what snapshots name it is not seen"]);
});

test("the releases pods may run are those of the RuntimeClasses of alasio's they name, made in a second before them, of the pods not ended, and gvisor's, which the pods made next run; a pod whose class is gone, newer than it or of its second may run any", () => {
  const at = (minute: number) => new Date(Date.UTC(2026, 10, 10, 12, minute));
  const runtimeClass = (name: string, release: string | null, made: number): V1RuntimeClass => ({
    metadata: { name, creationTimestamp: at(made), ...(release === null ? {} : { annotations: { [GVISOR_RELEASE_ANNOTATION]: release } }) },
    handler: name,
  });
  const pod = (name: string, runtimeClassName: string | undefined, made: number, phase = "Running"): V1Pod => ({
    metadata: { name, namespace: "alasio-sessions", creationTimestamp: at(made) },
    spec: { containers: [], ...(runtimeClassName === undefined ? {} : { runtimeClassName }) },
    status: { phase },
  });
  const classes = [runtimeClass("gvisor", "21010101.0", 10), runtimeClass("gvisor-21010101-0", "21010101.0", 10), runtimeClass("gvisor-20990101-0", "20990101.0", 0), runtimeClass("kata", null, 0)];
  assert.deepEqual(releasesInUseOf(classes, [
    pod("fresh", "gvisor", 11),
    pod("restored", "gvisor-20990101-0", 5),
    pod("pending", "gvisor-20990101-0", 6, "Pending"),
    pod("ended", "gvisor-21010101-0", 12, "Succeeded"),
    pod("failed", "gvisor-20990101-0", 12, "Failed"),
    pod("runc", undefined, 1),
    pod("kata", "kata", 1),
  ]), { pods: new Map([["21010101.0", ["alasio-sessions/fresh"]], ["20990101.0", ["alasio-sessions/restored", "alasio-sessions/pending"]]]), untold: [], current: "21010101.0" });
  // Made before its class was made anew, of another handler maybe, or within the same second, which the API server's times
  // cannot order; its class gone, as of a release removed before.
  assert.deepEqual(releasesInUseOf(classes, [pod("older", "gvisor", 9), pod("same", "gvisor", 10), pod("gone", "gvisor-20980101-0", 1)]), {
    pods: new Map(),
    untold: ["alasio-sessions/older", "alasio-sessions/same", "alasio-sessions/gone"],
    current: "21010101.0",
  });
  // No gvisor yet, as before the first up applies it.
  assert.equal(releasesInUseOf(classes.filter(({ metadata }) => metadata?.name !== "gvisor"), []).current, null);
});

/** A kubeconfig whose client certificate is `certificate`. */
const withCertificate = (certificate: string) => `apiVersion: v1
clusters:
- cluster:
    server: https://127.0.0.1:6443
  name: alasio
contexts:
- context:
    cluster: alasio
    user: alasio
  name: alasio
current-context: alasio
kind: Config
users:
- name: alasio
  user:
    client-certificate-data: ${Buffer.from(certificate).toString("base64")}
    client-key-data: S0VZ
`;

/** A certificate that ends on 7 October 2026 at 20:58:36. */
const ENDING = `-----BEGIN CERTIFICATE-----
MIIBgzCCASmgAwIBAgIUdjiZC+gm57VaB6v9xMFNf0wlNIswCgYIKoZIzj0EAwIw
FzEVMBMGA1UEAwwMc3lzdGVtOmFkbWluMB4XDTI2MTAwNjIwNTgzNloXDTI2MTAw
NzIwNTgzNlowFzEVMBMGA1UEAwwMc3lzdGVtOmFkbWluMFkwEwYHKoZIzj0CAQYI
KoZIzj0DAQcDQgAE4WTKEd965lwTbl522Vkx6/DIonQA63p4IL9WSUdRsb6id4FW
D1MBZC+oOv+CtnokSOOCZKt+HsKXEAlmABlBBKNTMFEwHQYDVR0OBBYEFNlQ8U+U
tdA8yP0iLQfwOCupnC9AMB8GA1UdIwQYMBaAFNlQ8U+UtdA8yP0iLQfwOCupnC9A
MA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSAAwRQIhAJ0BHoACtqVyPjY0
74Z0x5XosyidAIl3AoUGKODJIsnbAiB/MV+7m6Y5Aa7o7p//9yA0ZZj79DvDX/5z
fhPINBn2Bw==
-----END CERTIFICATE-----
`;

test("the operator's kubeconfig is read anew when it is missing, or its certificate ends within 30 days", () => {
  assert.equal(kubeconfigState(null, new Date()), "missing");
  assert.equal(kubeconfigState("not: [yaml", new Date()), "missing");
  assert.equal(kubeconfigState(withCertificate("not a certificate"), new Date()), "missing");
  assert.equal(kubeconfigState(withCertificate(ENDING), new Date("2026-09-01T00:00:00Z")), "current");
  assert.equal(kubeconfigState(withCertificate(ENDING), new Date("2026-09-20T00:00:00Z")), "expiring");
  assert.equal(kubeconfigState(withCertificate(ENDING), new Date("2027-01-01T00:00:00Z")), "expiring");
  assert.equal(kubeconfigState(withCertificate(CERTIFICATE), new Date()), "current");
});

/** k3s on a machine of the test's, from `releases`, its node in a fake API, which `ready` says whether it reports ready as k3s starts. */
async function rig(t: TestContext, ready: { since: boolean }, releases = fakeReleases()) {
  const kube = await serveFakeKube();
  const directory = mkdtempSync(join(tmpdir(), "alasio-host-"));
  t.after(async () => {
    await kube.close();
    rmSync(directory, { recursive: true, force: true });
  });
  const machine = new FakeMachine(join(directory, "machine"));
  machine.kubeconfig = kube.kubeconfig;
  const node = (heartbeat: string) => kube.put("nodes", { apiVersion: "v1", kind: "Node", metadata: { name: "machine" }, status: { conditions: [{ type: "Ready", status: "True", lastHeartbeatTime: heartbeat }] } });
  // Ready from before, as a node stopped while ready stays until its kubelet reports again.
  node("2026-01-01T00:00:00Z");
  machine.onStart = () => ready.since && node(new Date().toISOString());
  kube.put("configmaps", { apiVersion: "v1", kind: "ConfigMap", metadata: { name: "coredns", namespace: "kube-system" }, data: { NodeHosts: "" } });
  /** Brings it up, with `registries` and before a restart `beforeRestart`, where given: what it failed with, or null. */
  const up = ({ registries, beforeRestart, images }: { readonly registries?: typeof Registries.Type; readonly beforeRestart?: UpOptions<{ readonly message: string }>["beforeRestart"]; readonly images?: readonly string[] } = {}) =>
    Effect.runPromise(
      Effect.flatMap(HostCluster, (cluster) => cluster.up(join(directory, "kubeconfig"), { beforeRestart, ...(images ? { images: Effect.succeed(images) } : {}) })).pipe(
        Effect.match({ onFailure: (error) => error.message, onSuccess: () => null }),
        Effect.provide(
          HostCluster.layer({ storagePath: join(directory, "storage"), readyTimeout: "300 millis", poll: "5 millis", ...(registries ? { registries } : {}) }).pipe(
            Layer.provide(Root.inProcess),
            Layer.provideMerge(Layer.mergeAll(Layer.succeed(Machine, { platform: "linux", arch: "x64", root: machine.root }), machine.layer, machine.systemd, releases.layer)),
            Layer.provideMerge(NodeServices.layer),
          ),
        ),
        Effect.provide(Logger.layer([])),
      ),
    );
  return { kube, machine, up };
}

test("up waits for the node reported ready since k3s started anew, not before", async (t) => {
  const ready = { since: false };
  const { up } = await rig(t, ready);
  assert.match(await up() ?? "", /^k3s on this machine was not ready within 0\.3s, waiting for its node: not reported ready since started: machine$/u);
  ready.since = true;
  assert.equal(await up(), null);
});

test("up waits, once k3s started anew, for its node's kubelet to serve every pod bound to it that has not ended, as an exec of one is answered 404 until it does", async (t) => {
  /** k3s about to start anew, a pod bound to its node, Running as its status says from before k3s stopped, which its kubelet has not taken back, and one ended. */
  const rigged = async () => {
    const rigging = await rig(t, { since: true });
    const pod = (name: string, phase: string) =>
      rigging.kube.put("pods", { apiVersion: "v1", kind: "Pod", metadata: { name, namespace: "alasio", uid: `uid-${name}` }, spec: { nodeName: "machine" }, status: { phase } });
    pod("alasio-neon-controller-db-0", "Running");
    pod("ended", "Succeeded");
    rigging.kube.unserved.add("alasio/alasio-neon-controller-db-0");
    rigging.kube.unserved.add("alasio/ended");
    return rigging;
  };
  const never = await rigged();
  assert.match(await never.up() ?? "", /^k3s on this machine was not ready within 0\.3s, waiting for its node's pods: its kubelet serves 1 of its pods not yet: alasio\/alasio-neon-controller-db-0$/u);
  // Taken back as up waits.
  const later = await rigged();
  setTimeout(() => later.kube.unserved.delete("alasio/alasio-neon-controller-db-0"), 100);
  const asked = Date.now();
  assert.equal(await later.up(), null);
  assert.ok(Date.now() - asked >= 100, "up went on before the kubelet served the pod");
});

test("up applies gVisor's RuntimeClasses, deleting first alasio's of releases no longer kept, and one whose handler is another, which cannot change", async (t) => {
  const { kube, up } = await rig(t, { since: true }, fakeReleases({ gvisor: ["21000101.0", "20990101.0"] }));
  const labels = { "app.kubernetes.io/managed-by": "alasio", "app.kubernetes.io/component": "gvisor" };
  const runtimeClass = (name: string, handler: string, labelled = true) =>
    kube.put("runtimeclasses", { apiVersion: "node.k8s.io/v1", kind: "RuntimeClass", metadata: { name, ...(labelled ? { labels } : {}) }, handler });
  runtimeClass("gvisor", "runsc", false);
  runtimeClass("gvisor-20980101-0", "runsc-20980101-0");
  runtimeClass("kata", "kata", false);
  assert.equal(await up(), null);
  const handlers = [...kube.objects].filter(([path]) => path.startsWith("/apis/node.k8s.io/v1/runtimeclasses/")).map(([, { metadata, handler }]) => [metadata.name, handler]);
  assert.deepEqual(handlers.sort(), [["gvisor", "runsc-21000101-0"], ["gvisor-20990101-0", "runsc-20990101-0"], ["gvisor-21000101-0", "runsc-21000101-0"], ["kata", "kata"]]);
});

test("up has the node's stargz-snapshotter serve the session image's files through FUSE passthrough by default", async (t) => {
  const { machine, up } = await rig(t, { since: true });
  assert.equal(await up(), null);
  assert.equal(machine.read("/etc/containerd-stargz-grpc/config.toml"), stargzConfig(undefined, true));
});

test("what root's work did not do as it failed is done the next time, as alasio installed what it did", async (t) => {
  const { machine, up } = await rig(t, { since: true });
  machine.onRun = (ran) => (ran.command === "sh" ? "exited with 1" : machine.act(ran));
  assert.match(await up() ?? "", /^sh \/.*\/install\.sh exited with 1$/u);
  assert.deepEqual(Object.keys(JSON.parse(machine.read("/etc/rancher/k3s/alasio.json") ?? "")).sort(), ["config", "gvisor", "stargz"]);
  machine.onRun = (ran) => machine.act(ran);
  assert.equal(await up(), null);
  assert.deepEqual(machine.commands().map((command) => command.replace(/\/\S+\/install\.sh/u, "install.sh")), ["systemctl daemon-reload", "sh install.sh", "sh install.sh"]);
});

/** A registry k3s pulls through, so a config that names it changes k3s's files, and restarts it. */
const MIRRORED: typeof Registries.Type = { mirrors: { "docker.io": { endpoint: ["https://registry.internal"] } }, configs: {} };

test("up runs what it is given before it restarts a k3s that runs, saying whether that stops its pods, and nothing as it installs one or changes nothing", async (t) => {
  const { machine, up } = await rig(t, { since: true });
  /** The commands root had run as each run of it began. */
  const ranBefore: string[][] = [];
  const stopped: boolean[] = [];
  const beforeRestart = ({ stopsPods }: { readonly stopsPods: boolean }) => Effect.sync(() => {
    stopped.push(stopsPods);
    ranBefore.push(machine.commands());
  });
  assert.equal(await up({ beforeRestart }), null);
  assert.equal(await up({ beforeRestart }), null);
  assert.equal(ranBefore.length, 0);
  assert.equal(await up({ registries: MIRRORED, beforeRestart }), null);
  assert.equal(ranBefore.length, 1);
  // Its own configuration changed alone, which restarts it, its pods running on.
  assert.deepEqual(stopped, [false]);
  assert.ok(!ranBefore[0]!.includes("systemctl restart k3s"), "k3s restarted before it ran");
  assert.ok(machine.commands().includes("systemctl restart k3s"));
  // Failing, it stops the restart.
  const restarts = () => machine.commands().filter((command) => command === "systemctl restart k3s").length;
  const before = restarts();
  assert.equal(await up({ beforeRestart: () => Effect.fail({ message: "still bound" }) }), "still bound");
  assert.equal(restarts(), before);
});

test("up has a k3s that runs pull the images its pods run next, each it has not, before what it is given runs and k3s restarts, one it cannot pull keeping nothing back; and asks root for none where k3s does not run yet or there are none", async (t) => {
  const { machine, up } = await rig(t, { since: true });
  const crictl = () => machine.commands().filter((command) => command.includes("crictl")).map((command) => command.replace("timeout 600 /usr/local/bin/k3s crictl ", ""));
  assert.equal(await up({ images: ["example.com/a:1"] }), null);
  assert.equal(await up({ images: [] }), null);
  assert.deepEqual(crictl(), []);
  machine.images.add("example.com/there:1");
  machine.unpullable.add("example.com/gone:1");
  let pulled: string[] = [];
  assert.equal(await up({ registries: MIRRORED, images: ["example.com/a:1", "example.com/gone:1", "example.com/there:1"], beforeRestart: () => Effect.sync(() => void (pulled = crictl())) }), null);
  assert.deepEqual(pulled.filter((command) => command.startsWith("pull")).sort(), ["pull example.com/a:1", "pull example.com/gone:1"]);
  assert.ok(machine.commands().includes("systemctl restart k3s"));
});

test("an upgrade that may stop the cluster's pods waits for each conversation's harness bound on it to be released, every environment's, and refuses past its timeout, restarting nothing", async (t) => {
  const { kube, machine, up } = await rig(t, { since: true });
  assert.equal(await up(), null);
  const lease = (namespace: string, name: string, pool: string, holder: string | null) =>
    kube.put("leases", {
      apiVersion: "coordination.k8s.io/v1",
      kind: "Lease",
      metadata: { name, namespace, labels: { [POOL_LABEL]: pool, [BINDING_LABEL]: name }, annotations: { [KEY_ANNOTATION]: `telegram:${name}` } },
      spec: holder ? { holderIdentity: holder } : {},
    });
  lease("alasio", "a1", "harness-codex", "harness-codex-pod-1");
  lease("alasio-branch-one", "b1", "harness-claude", "harness-claude-pod-2");
  // Neither a sandbox's binding nor one under way, its pod not yet named, holds a harness.
  lease("alasio-sessions", "s1", "sessions", "sessions-pod-3");
  lease("alasio", "u1", "harness-codex", null);
  const restarts = () => machine.commands().filter((command) => command === "systemctl restart k3s").length;
  assert.match(
    await up({ registries: MIRRORED, beforeRestart: () => untilHarnessesReleased({ timeout: "200 millis", poll: "10 millis" }) }) ?? "",
    /^2 conversation harnesses stayed bound for 200ms, which restarting the cluster would stop, ending the turn in each: alasio-branch-one\/harness-claude-pod-2 \(telegram:b1\), alasio\/harness-codex-pod-1 \(telegram:a1\)\. .* or with --now to go on at once/u,
  );
  assert.equal(restarts(), 0);
  // Released as it waits, each in its turn.
  setTimeout(() => kube.objects.delete("/apis/coordination.k8s.io/v1/namespaces/alasio/leases/a1"), 50);
  setTimeout(() => kube.objects.delete("/apis/coordination.k8s.io/v1/namespaces/alasio-branch-one/leases/b1"), 150);
  const asked = Date.now();
  assert.equal(await up({ registries: MIRRORED, beforeRestart: () => untilHarnessesReleased({ timeout: "5 seconds", poll: "10 millis" }) }), null);
  assert.ok(Date.now() - asked >= 150, "k3s restarted before its harnesses were released");
  assert.equal(restarts(), 1);
});
