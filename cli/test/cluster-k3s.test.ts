/**
 * What the clusters alasio makes on this machine share of k3s (cli/src/cluster/k3s.ts):
 * the registries containerd pulls from, CoreDNS's host aliases, containerd's files, which
 * pull through stargz-snapshotter's daemon and keep gVisor's releases as runtimes, and their
 * RuntimeClasses, nodes ready since they started, and the kubeconfig k3s writes made the
 * operator's.
 */
import assert from "node:assert/strict";
import { test } from "node:test";

import { KubeConfig } from "@kubernetes/client-node";

import pins from "../../cluster/node/pins.json" with { type: "json" };
import { NODE_MEMORY_HARD_EVICTION_BYTES, NODE_MEMORY_RESERVED_BYTES, NODE_MEMORY_SOFT_EVICTION_BYTES, copiesOnWrite } from "../../src/node-agent/names.ts";
import { runscFlags } from "../../src/node-agent/runsc.ts";
import { clusterKubeconfig, containerdFiles, gvisorRuntimeClasses, KUBELET_ARGS, nodeHostsWith, normalizedReference, readySince, registriesYaml, SANDBOX_IMAGE, staleRuntimeClasses, unservedPods } from "../src/cluster/k3s.ts";
import { SNAPSHOTTER, STARGZ_ROOT, STARGZ_SOCKET } from "../src/cluster/stargz.ts";

/** The kubeconfig k3s writes. */
const K3S_YAML = `apiVersion: v1
clusters:
- cluster:
    certificate-authority-data: Q0E=
    server: https://127.0.0.1:6443
  name: default
contexts:
- context:
    cluster: default
    user: default
  name: default
current-context: default
kind: Config
users:
- name: default
  user:
    client-certificate-data: Q0VSVA==
    client-key-data: S0VZ
`;

test("an image's name is normalized as the CRI names it, so k3s's sandbox image is pinned by the name it is pulled by", () => {
  assert.deepEqual(["rancher/mirrored-pause:3.10.2", "busybox:1.37", "docker.io/library/busybox:1.37", "ghcr.io/eaucoin/alasio:9.0.0", "localhost:5000/alasio", "localhost/alasio", "registry:5000/a/b"].map(normalizedReference), [
    "docker.io/rancher/mirrored-pause:3.10.2",
    "docker.io/library/busybox:1.37",
    "docker.io/library/busybox:1.37",
    "ghcr.io/eaucoin/alasio:9.0.0",
    "localhost:5000/alasio",
    "localhost/alasio",
    "registry:5000/a/b",
  ]);
  assert.equal(SANDBOX_IMAGE, `docker.io/${pins.k3s.pauseImage}`);
});

test("registriesYaml says the registries in k3s's keys, leaving out what is not given", () => {
  assert.deepEqual(JSON.parse(registriesYaml({})), { mirrors: {}, configs: {} });
  assert.deepEqual(
    JSON.parse(registriesYaml({
      mirrors: { "*": { endpoint: ["https://mirror.example"], rewrite: { "^library/(.*)": "mirrored/$1" } } },
      configs: { "mirror.example": { tls: { caFile: "/etc/ssl/mirror-ca.pem", certFile: "/etc/ssl/node.pem", keyFile: "/etc/ssl/node-key.pem" } } },
    })),
    {
      mirrors: { "*": { endpoint: ["https://mirror.example"], rewrite: { "^library/(.*)": "mirrored/$1" } } },
      configs: { "mirror.example": { tls: { ca_file: "/etc/ssl/mirror-ca.pem", cert_file: "/etc/ssl/node.pem", key_file: "/etc/ssl/node-key.pem" } } },
    },
  );
});

test("nodeHostsWith keeps k3s's lines for the nodes and replaces every other with the aliases", () => {
  const nodeHosts = "172.31.252.250 otelcol.observability\n172.31.252.1 host.docker.internal\n172.31.252.3 dev-server-0";
  assert.equal(
    nodeHostsWith(nodeHosts, ["dev-server-0"], [{ ip: "172.31.252.251", hostnames: ["otelcol.observability", "otelcol"] }]),
    "172.31.252.3 dev-server-0\n172.31.252.251 otelcol.observability otelcol",
  );
  assert.equal(nodeHostsWith(nodeHosts, ["dev-server-0"], []), "172.31.252.3 dev-server-0");
});

const CONTAINERD = "/var/lib/rancher/k3s/agent/etc/containerd";

test("each gVisor release kept is a runtime of containerd's, after k3s's own configuration, running its own shim, with gVisor's pod annotations and its runsc options", () => {
  const files = containerdFiles(["20260921.0-eaucoin.4", "20260921.0-eaucoin.3"], { systemd: false });
  assert.deepEqual([...files.keys()], [`${CONTAINERD}/config-v3.toml.tmpl`, `${CONTAINERD}/runsc-20260921-0-eaucoin-4.toml`, `${CONTAINERD}/runsc-20260921-0-eaucoin-3.toml`]);
  const template = files.get(`${CONTAINERD}/config-v3.toml.tmpl`) ?? "";
  assert.match(template, /^\{\{ template "base" \. \}\}\n\n# /u);
  const runtime = (label: string, release: string) =>
    [
      "",
      `[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runsc-${label}]`,
      `  runtime_type = "io.containerd.runsc.v1"`,
      `  runtime_path = "/usr/local/lib/alasio/gvisor/${release}/containerd-shim-runsc-v1"`,
      `  pod_annotations = ["dev.gvisor.internal.restore.*", "dev.gvisor.internal.cpufeatures", "dev.gvisor.spec.mount.*"]`,
      "",
      `[plugins.'io.containerd.cri.v1.runtime'.containerd.runtimes.runsc-${label}.options]`,
      `  TypeUrl = "io.containerd.runsc.v1.options"`,
      `  ConfigPath = "${CONTAINERD}/runsc-${label}.toml"`,
    ].join("\n");
  assert.ok(template.endsWith(`${runtime("20260921-0-eaucoin-4", "20260921.0-eaucoin.4")}\n${runtime("20260921-0-eaucoin-3", "20260921.0-eaucoin.3")}\n`), template);
  const options = files.get(`${CONTAINERD}/runsc-20260921-0-eaucoin-3.toml`) ?? "";
  assert.match(options, /^# runsc's options for gVisor 20260921\.0-eaucoin\.3, /u);
  assert.match(options, /\nbinary_name = "\/usr\/local\/lib\/alasio\/gvisor\/20260921\.0-eaucoin\.3\/runsc"\nrestore_direct = true\nrestore_background = true\n\n\[runsc_config\]\n {2}restore-validate-files = "all"\n(?: {2}# [^\n]*\n)+ {2}dirty-tracking = "wp"\n {2}working-set-window = "3s"\n(?: {2}# [^\n]*\n)+ {2}allow-live-tcp-migration = "false"\n(?: {2}# [^\n]*\n)+ {2}app-huge-pages = "false"\n$/u);
  // As the node agent reads them, each the flag its shim passes runsc.
  assert.deepEqual(runscFlags(options), ["--restore-validate-files=all", "--dirty-tracking=wp", "--working-set-window=3s", "--allow-live-tcp-migration=false", "--app-huge-pages=false"]);
});

test("containerd's template, after k3s's, which says no snapshotter, has the CRI pull through stargz-snapshotter's daemon, the annotations it reads passed", () => {
  const template = containerdFiles(["20990101.0"], { systemd: false }).get(`${CONTAINERD}/config-v3.toml.tmpl`) ?? "";
  assert.match(template, new RegExp(`^\\[plugins\\.'io\\.containerd\\.cri\\.v1\\.images'\\]\\n {2}snapshotter = "${SNAPSHOTTER}"\\n {2}disable_snapshot_annotations = false\\n {2}use_local_image_pull = true\\n`, "mu"));
  assert.match(template, new RegExp(`^\\[proxy_plugins\\.${SNAPSHOTTER}\\]\\n {2}type = "snapshot"\\n {2}address = "${STARGZ_SOCKET}"\\n`, "mu"));
  assert.match(template, new RegExp(`^ {2}root = "${STARGZ_ROOT}/"\\n {2}enable_remote_snapshot_annotations = "true"\\n`, "mu"));
});

test("a single release kept is one runtime of containerd's, and nothing is rendered for a release before it", () => {
  const files = containerdFiles(["21000101.0"], { systemd: false });
  assert.deepEqual([...files.keys()], [`${CONTAINERD}/config-v3.toml.tmpl`, `${CONTAINERD}/runsc-21000101-0.toml`]);
  assert.equal((files.get(`${CONTAINERD}/config-v3.toml.tmpl`) ?? "").match(/^\[plugins\.'io\.containerd\.cri\.v1\.runtime'\.containerd\.runtimes\.runsc-[^.\]]+\]$/gmu)?.length, 1);
  assert.deepEqual(gvisorRuntimeClasses(["21000101.0"]).map(({ metadata, handler }) => [metadata?.name, handler]), [["gvisor", "runsc-21000101-0"], ["gvisor-21000101-0", "runsc-21000101-0"]]);
  // The classes of the releases kept before it go.
  assert.deepEqual(staleRuntimeClasses(gvisorRuntimeClasses(["20990101.0", "20980101.0"]), gvisorRuntimeClasses(["21000101.0"])), ["gvisor", "gvisor-20990101-0", "gvisor-20980101-0"]);
});

test("where systemd runs the machine, runsc places its sandboxes' cgroups through it, and only there", () => {
  const options = (systemd: boolean) => containerdFiles(["20990101.0"], { systemd }).get(`${CONTAINERD}/runsc-20990101-0.toml`) ?? "";
  assert.match(options(true), /\n {2}app-huge-pages = "false"\n {2}# [^\n]*\n {2}systemd-cgroup = "true"\n$/u);
  assert.doesNotMatch(options(false), /systemd/u);
});

test("runsc records a working set after a live checkpoint, where it holds none, from the release pinned as the first that does, and only from it", () => {
  const since = pins.gvisor.recordsWorkingSetAfterSaveSince;
  const flags = (release: string) => runscFlags([...containerdFiles([release], { systemd: false })].find(([path]) => path.endsWith(".toml"))?.[1] ?? "");
  const past = since.replace(/\d+$/u, (number) => `${Number(number) + 1}`);
  const before = since.replace(/\d+$/u, (number) => `${Number(number) - 1}`);
  for (const release of [since, past]) assert.deepEqual(flags(release), ["--restore-validate-files=all", "--restore-validate-files-exclude=/attach/token,/attach/env,/attach/binding.json,/attach/served", "--dirty-tracking=wp", "--working-set-window=3s", "--working-set-after-save=if-none", "--save-dentry-eviction=running", "--restore-file-parallelism=8", "--allow-live-tcp-migration=false", "--app-huge-pages=false"], release);
  for (const release of [before, "20990101.0"]) assert.ok(!flags(release).some((flag) => flag.startsWith("--working-set-after-save")), release);
});

test("a release at or past the first that evicts and reopens files outside the pause and in parallel has runsc do so, and one before it, which knows neither flag, does not", () => {
  const since = "20261102.0-eaucoin.11";
  const options = (release: string) => containerdFiles([release], { systemd: false, evictsAndReopensFilesSince: since }).get(`${CONTAINERD}/runsc-${release.replaceAll(".", "-")}.toml`) ?? "";
  for (const release of [since, "20261102.0-eaucoin.12", "20261109.0-eaucoin.1"]) {
    assert.match(options(release), /\n {2}save-dentry-eviction = "running"\n {2}restore-file-parallelism = "8"\n/u, release);
  }
  for (const release of ["20261102.0-eaucoin.10", "20260921.0-eaucoin.16", "20990101.0"]) {
    assert.doesNotMatch(options(release), /save-dentry-eviction|restore-file-parallelism/u, release);
  }
  // As pinned: the first release that does is past the releases alasio keeps until it is pinned.
  assert.equal(pins.gvisor.evictsAndReopensFilesSince, since);
});

test("a release at or past the first that holds back what a restored sandbox does not touch first has runsc do so, and one before it, which knows no such flag, does not", () => {
  const since = "20261102.0-eaucoin.16";
  const flags = (release: string) => runscFlags(containerdFiles([release], { systemd: false }).get(`${CONTAINERD}/runsc-${release.replaceAll(".", "-")}.toml`) ?? "");
  for (const release of [since, "20261102.0-eaucoin.17", "20261109.0-eaucoin.1"]) assert.ok(flags(release).includes("--restore-bulk-hold=5s"), release);
  for (const release of ["20261102.0-eaucoin.15", "20990101.0"]) assert.ok(!flags(release).some((flag) => flag.startsWith("--restore-bulk-hold")), release);
  assert.equal(pins.gvisor.holdsRestoreBulkSince, since);
});

test("a release at or past the first that takes copy-on-write checkpoints takes them where the installation asks, and none else does", () => {
  const since = "20261102.0-eaucoin.13";
  const flags = (release: string, copiesOnWriteSince?: string) =>
    runscFlags(containerdFiles([release], { systemd: false, ...(copiesOnWriteSince === undefined ? {} : { copiesOnWriteSince }) }).get(`${CONTAINERD}/runsc-${release.replaceAll(".", "-")}.toml`) ?? "");
  for (const release of [since, "20261102.0-eaucoin.14", "20261109.0-eaucoin.1"]) {
    assert.ok(flags(release, since).includes("--cow=on"), release);
    // Not asked for: the default names no release.
    assert.ok(!flags(release).some((flag) => flag.startsWith("--cow")), release);
  }
  for (const release of ["20261102.0-eaucoin.12", "20261102.0-eaucoin.11", "20990101.0"]) {
    assert.ok(!flags(release, since).some((flag) => flag.startsWith("--cow")), release);
  }
  // As pinned: the first release that takes them is at or before the release alasio runs now, which takes them, pinned or not.
  assert.equal(pins.gvisor.copiesOnWriteSince, since);
  const [current] = pins.gvisor.releases;
  assert.ok(current && copiesOnWrite(current.release, since), JSON.stringify(pins.gvisor.releases));
  assert.ok(flags(current?.release ?? "", since).includes("--cow=on"), current?.release);
  // A pinned release before it takes none.
  for (const { release } of pins.gvisor.releases.filter(({ release }) => !copiesOnWrite(release, since))) {
    assert.ok(!flags(release, since).some((flag) => flag.startsWith("--cow")), release);
  }
});

test("a release before the first that takes copy-on-write checkpoints is given no copy-on-write flag beside a release that takes them", () => {
  const since = pins.gvisor.copiesOnWriteSince;
  const before = "20261102.0-eaucoin.12";
  assert.ok(!copiesOnWrite(before, since));
  const files = containerdFiles([pins.gvisor.releases[0]?.release ?? "", before], { systemd: false, copiesOnWriteSince: since });
  const of = (release: string) => runscFlags(files.get(`${CONTAINERD}/runsc-${release.replaceAll(".", "-")}.toml`) ?? "");
  assert.ok(!of(before).some((flag) => flag.startsWith("--cow")), before);
  assert.ok(of(pins.gvisor.releases[0]?.release ?? "").includes("--cow=on"));
});

test("a release at or past the first that spares chosen files from a restore's checks has runsc check none of the files an attach writes, and one before it, which knows no such flag, checks every file", () => {
  const since = "20261102.0-eaucoin.11";
  const options = (release: string) => containerdFiles([release], { systemd: false, excludesFromRestoreValidationSince: since }).get(`${CONTAINERD}/runsc-${release.replaceAll(".", "-")}.toml`) ?? "";
  for (const release of [since, "20261102.0-eaucoin.12", "20261109.0-eaucoin.1"]) {
    assert.match(options(release), /\n {2}restore-validate-files = "all"\n(?: {2}# [^\n]*\n)+ {2}restore-validate-files-exclude = "\/attach\/token,\/attach\/env,\/attach\/binding\.json,\/attach\/served"\n/u, release);
    // As the node agent reads them: the workspace attached under /attach is checked still.
    assert.ok(runscFlags(options(release)).includes("--restore-validate-files-exclude=/attach/token,/attach/env,/attach/binding.json,/attach/served"), release);
  }
  for (const release of ["20261102.0-eaucoin.10", "20260921.0-eaucoin.16", "20990101.0"]) {
    assert.doesNotMatch(options(release), /restore-validate-files-exclude/u, release);
  }
  // As pinned: the first release that does is past the releases alasio keeps until it is pinned.
  assert.equal(pins.gvisor.excludesFromRestoreValidationSince, since);
});

test("the gvisor RuntimeClass runs the current release, and each release kept has one of its own, labelled as alasio's", () => {
  const labels = { "app.kubernetes.io/managed-by": "alasio", "app.kubernetes.io/component": "gvisor" };
  assert.deepEqual(gvisorRuntimeClasses(["21000101.0", "20990101.0"]).map(({ apiVersion, kind, metadata, handler }) => [apiVersion, kind, metadata?.name, metadata?.labels, handler]), [
    ["node.k8s.io/v1", "RuntimeClass", "gvisor", labels, "runsc-21000101-0"],
    ["node.k8s.io/v1", "RuntimeClass", "gvisor-21000101-0", labels, "runsc-21000101-0"],
    ["node.k8s.io/v1", "RuntimeClass", "gvisor-20990101-0", labels, "runsc-20990101-0"],
  ]);
});

test("the releases pinned, the fork's own numbers starting again on each base, are each a runtime and a RuntimeClass of a name of its own, a DNS label", () => {
  const releases = pins.gvisor.releases.map(({ release }) => release);
  const classes = gvisorRuntimeClasses(releases);
  const names = classes.map(({ metadata }) => metadata?.name ?? "");
  const handlers = [...new Set(classes.map(({ handler }) => handler))];
  assert.equal(new Set(names).size, releases.length + 1);
  assert.equal(handlers.length, releases.length);
  for (const name of [...names, ...handlers]) assert.match(name, /^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$/u);
  // Of a base after the one before it, whose number is higher: told apart by the base, not the number.
  assert.deepEqual(gvisorRuntimeClasses(["20261102.0-eaucoin.1", "20260921.0-eaucoin.16"]).map(({ metadata, handler }) => [metadata?.name, handler]), [
    ["gvisor", "runsc-20261102-0-eaucoin-1"],
    ["gvisor-20261102-0-eaucoin-1", "runsc-20261102-0-eaucoin-1"],
    ["gvisor-20260921-0-eaucoin-16", "runsc-20260921-0-eaucoin-16"],
  ]);
});

test("the RuntimeClasses deleted are alasio's of releases no longer kept, and any desired with another handler, which cannot change", () => {
  const desired = gvisorRuntimeClasses(["21000101.0", "20990101.0"]);
  const others = { metadata: { name: "kata" }, handler: "kata" };
  assert.deepEqual(staleRuntimeClasses([...gvisorRuntimeClasses(["20990101.0", "20980101.0"]), others], desired), ["gvisor", "gvisor-20980101-0"]);
  // One not labelled as alasio's, of a name alasio's has.
  assert.deepEqual(staleRuntimeClasses([{ metadata: { name: "gvisor" }, handler: "runsc" }, others], desired), ["gvisor"]);
  assert.deepEqual(staleRuntimeClasses(desired, desired), []);
});

test("unservedPods names the pods bound to a node that its kubelet does not list, but those ended or being deleted", () => {
  const pod = (name: string, extra: { phase?: string; deleting?: boolean } = {}) => ({
    metadata: { name, namespace: "alasio", uid: `uid-${name}`, ...(extra.deleting ? { deletionTimestamp: new Date() } : {}) },
    status: { phase: extra.phase ?? "Running" },
  });
  const bound = [pod("served"), pod("taken-back-not-yet"), pod("pending", { phase: "Pending" }), pod("ended", { phase: "Failed" }), pod("deleting", { deleting: true })];
  assert.deepEqual(unservedPods(bound, [pod("served")]), ["alasio/taken-back-not-yet", "alasio/pending"]);
  assert.deepEqual(unservedPods(bound, bound), []);
});

test("readySince takes a Ready condition reported since the node started, to the second, and no other", () => {
  const node = (status: string, heartbeat: string) => ({ status: { conditions: [{ type: "Ready", status, lastHeartbeatTime: heartbeat as unknown as Date }] } });
  const started = Date.parse("2026-10-06T10:00:00.700Z");
  assert.equal(readySince(node("True", "2026-10-06T10:00:00Z"), started), true);
  assert.equal(readySince(node("True", "2026-10-06T09:59:59Z"), started), false);
  assert.equal(readySince(node("False", "2026-10-06T10:00:05Z"), started), false);
  assert.equal(readySince({}, started), false);
});

test("clusterKubeconfig names k3s's kubeconfig after the cluster, at the server given or its own, and is null for what is not yet one", () => {
  const read = (text: string | null) => {
    const config = new KubeConfig();
    config.loadFromString(text ?? "");
    return config;
  };
  const moved = read(clusterKubeconfig(K3S_YAML, "dev", "https://127.0.0.1:7443"));
  assert.equal(moved.currentContext, "dev");
  assert.equal(moved.getCurrentCluster()?.server, "https://127.0.0.1:7443");
  assert.equal(moved.getCurrentUser()?.certData, "Q0VSVA==");
  assert.equal(read(clusterKubeconfig(K3S_YAML, "alasio")).getCurrentCluster()?.server, "https://127.0.0.1:6443");
  assert.equal(clusterKubeconfig("", "dev"), null);
  assert.equal(clusterKubeconfig("apiVersion: v1\nclusters: [", "dev"), null);
});

test("the node agent's memory budget and guard leave aside what kubelet reserves and its eviction thresholds, as alasio's nodes run kubelet", () => {
  // The memory quantity kubelet's argument `name` gives right after `key`: `memory=1Gi`, `memory.available<1536Mi`.
  const memoryOf = (name: string, key: string): number => {
    const argument = KUBELET_ARGS.find((each) => each.startsWith(`${name}=`)) ?? "";
    const [, count = "", unit = ""] = new RegExp(`${key.replace(/[.*+?^${}()|[\]\\]/gu, "\\$&")}([0-9]+)(Gi|Mi)\\b`, "u").exec(argument) ?? [];
    assert.ok(count !== "", `kubelet's ${name} gives no ${key}`);
    return Number(count) * (unit === "Gi" ? 1024 ** 3 : 1024 ** 2);
  };
  assert.equal(NODE_MEMORY_RESERVED_BYTES, memoryOf("kube-reserved", "memory=") + memoryOf("system-reserved", "memory="));
  assert.equal(NODE_MEMORY_SOFT_EVICTION_BYTES, memoryOf("eviction-soft", "memory.available<"));
  assert.equal(NODE_MEMORY_HARD_EVICTION_BYTES, memoryOf("eviction-hard", "memory.available<"));
});
