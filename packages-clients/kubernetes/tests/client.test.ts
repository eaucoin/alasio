/** What a cluster is asked for each thing alasio asks of it, and what is made of its answers. */
import { expect, test } from "@alasio/testing";
import { Duration, Effect, Fiber, Option, Schema, Stream } from "effect";
import { TestClock } from "effect/testing";

import {
  hasStatus,
  KINDS,
  Kubernetes,
  type KubernetesError,
  type WatchEvent,
} from "../src/index.ts";
import { answering } from "./cluster.ts";

const NAME = { namespace: "sessions", name: "one" };
const MAP = { metadata: NAME, data: { key: "value" } };
const ANSWERED = { apiVersion: "v1", kind: "ConfigMap", ...MAP };

for (const [what, ask, call, body] of [
  [
    "reads one",
    (kube) => kube.read(KINDS.ConfigMap, NAME),
    "GET /api/v1/namespaces/sessions/configmaps/one",
  ],
  [
    "reads one of no namespace, of a group",
    (kube) => kube.read(KINDS.PriorityClass, { name: "high" }),
    "GET /apis/scheduling.k8s.io/v1/priorityclasses/high",
  ],
  [
    "makes one",
    (kube) => kube.create(KINDS.ConfigMap, MAP),
    "POST /api/v1/namespaces/sessions/configmaps",
    { "application/json": ANSWERED },
  ],
  [
    "makes one what it is given",
    (kube) => kube.replace(KINDS.ConfigMap, MAP),
    "PUT /api/v1/namespaces/sessions/configmaps/one",
    { "application/json": ANSWERED },
  ],
  [
    "applies one",
    (kube) => kube.apply(KINDS.ConfigMap, MAP),
    "PATCH /api/v1/namespaces/sessions/configmaps/one?fieldManager=alasio&force=true",
    { "application/apply-patch+yaml": ANSWERED },
  ],
  [
    "says what would come of applying one",
    (kube) =>
      kube.apply(KINDS.ConfigMap, MAP, { fieldManager: "me", dryRun: true }),
    "PATCH /api/v1/namespaces/sessions/configmaps/one?fieldManager=me&force=true&dryRun=All",
    { "application/apply-patch+yaml": ANSWERED },
  ],
  [
    "patches one",
    (kube) => kube.patch(KINDS.ConfigMap, NAME, { data: { key: null } }),
    "PATCH /api/v1/namespaces/sessions/configmaps/one?fieldManager=alasio",
    { "application/merge-patch+json": { data: { key: null } } },
  ],
  [
    "patches one's status, its lists by their keys",
    (kube) =>
      kube.patch(
        KINDS.Pod,
        NAME,
        { status: { conditions: [{ type: "Ready", status: "True" }] } },
        { status: true, strategic: true },
      ),
    "PATCH /api/v1/namespaces/sessions/pods/one/status?fieldManager=alasio",
    {
      "application/strategic-merge-patch+json": {
        status: { conditions: [{ type: "Ready", status: "True" }] },
      },
    },
  ],
  [
    "removes one",
    (kube) => kube.remove(KINDS.ConfigMap, NAME),
    "DELETE /api/v1/namespaces/sessions/configmaps/one?propagationPolicy=Background",
  ],
  [
    "removes one as it is, giving it time",
    (kube) =>
      kube.remove(KINDS.Pod, NAME, { resourceVersion: "7", graceSeconds: 0 }),
    "DELETE /api/v1/namespaces/sessions/pods/one?propagationPolicy=Background&gracePeriodSeconds=0",
    { "application/json": { preconditions: { resourceVersion: "7" } } },
  ],
  [
    "asks a kubelet",
    (kube) => kube.ask("/api/v1/nodes/n/proxy/configz", Schema.Json),
    "GET /api/v1/nodes/n/proxy/configz",
  ],
  [
    "reads a log",
    (kube) =>
      Stream.runDrain(
        kube.logs(
          { namespace: "sessions", pod: "one" },
          { container: "main", follow: false, tailLines: 5 },
        ),
      ),
    "GET /api/v1/namespaces/sessions/pods/one/log?container=main&follow=false&tailLines=5",
  ],
] as ReadonlyArray<
  readonly [
    what: string,
    ask: (
      kube: Kubernetes["Service"],
    ) => Effect.Effect<unknown, KubernetesError>,
    call: string,
    body?: Readonly<Record<string, Schema.Json>>,
  ]
>) {
  test(
    `${what}: ${call}`,
    Effect.gen(function* () {
      const { asked, layer } = answering([[200, { metadata: NAME }]]);
      yield* Effect.provide(Effect.flatMap(Kubernetes, ask), layer);
      const [contentType, content] = Object.entries(body ?? {})[0] ?? [];
      expect(asked).toEqual([
        {
          call,
          ...(contentType !== undefined && {
            contentType,
            body: JSON.stringify(content),
          }),
        },
      ]);
    }),
  );
}

test(
  "one that is not there is none, and one that is gone already is removed",
  Effect.gen(function* () {
    const { layer } = answering([[404, { message: "not found" }]]);
    const read = yield* Effect.provide(
      Effect.gen(function* () {
        const kube = yield* Kubernetes;
        yield* kube.remove(KINDS.ConfigMap, NAME);
        return yield* kube.read(KINDS.ConfigMap, NAME);
      }),
      layer,
    );
    expect(read).toEqual(Option.none());
  }),
);

/** What an API newer than its types are of may say. */
const LATER = Object.assign({ name: "a" }, { later: 1 });

test(
  "a list says of each what it is, keeps what no type names, and takes what is null for what is not there",
  Effect.gen(function* () {
    const { asked, layer } = answering([
      [
        200,
        {
          items: [
            {
              metadata: { name: "a", creationTimestamp: null, later: 1 },
              rules: null,
            },
          ],
        },
      ],
      [200, { items: null }],
    ]);
    const lists = yield* Effect.provide(
      Effect.gen(function* () {
        const kube = yield* Kubernetes;
        const all = yield* kube.list(KINDS.Role, { labelSelector: "a=b,c" });
        const none = yield* kube.list(KINDS.Role, { namespace: "x" });
        return [all, none];
      }),
      layer,
    );
    expect(lists).toEqual([
      [
        {
          apiVersion: "rbac.authorization.k8s.io/v1",
          kind: "Role",
          metadata: LATER,
          rules: [],
        },
      ],
      [],
    ]);
    expect(asked.map(({ call }) => call)).toEqual([
      "GET /apis/rbac.authorization.k8s.io/v1/roles?labelSelector=a%3Db%2Cc",
      "GET /apis/rbac.authorization.k8s.io/v1/namespaces/x/roles",
    ]);
  }),
);

test(
  "what the API refuses says the call, the status and why",
  Effect.gen(function* () {
    const { layer } = answering([
      [409, { message: "it has changed" }],
      [500, "broken"],
      [200, { metadata: { name: 1 } }],
    ]);
    const said = yield* Effect.provide(
      Effect.gen(function* () {
        const kube = yield* Kubernetes;
        const failing = Effect.flip(kube.replace(KINDS.ConfigMap, MAP));
        const errors = [yield* failing, yield* failing, yield* failing];
        return errors.map((error) => ({
          conflict: hasStatus(409)(error),
          message: error.message,
        }));
      }),
      layer,
    );
    const call = "PUT /api/v1/namespaces/sessions/configmaps/one";
    expect(said).toEqual([
      {
        conflict: true,
        message: `Kubernetes answered 409 to ${call}: it has changed`,
      },
      {
        conflict: false,
        message: `Kubernetes answered 500 to ${call}: broken`,
      },
      {
        conflict: false,
        message: `Kubernetes' answer to ${call} cannot be read: Expected string
  at ["metadata"]["name"]`,
      },
    ]);
  }),
);

test(
  "a cluster too busy to answer is asked again after as long as it says, or longer each time, until patience ends",
  Effect.gen(function* () {
    const busy: [number, string] = [503, "busy"];
    const { asked, layer } = answering(
      [
        [429, "busy", { "retry-after": "3" }],
        busy,
        busy,
        [200, ANSWERED],
        busy,
      ],
      { patience: { withinMs: 10_000 } },
    );
    yield* Effect.gen(function* () {
      const kube = yield* Kubernetes;
      const reading = yield* Effect.forkChild(kube.read(KINDS.ConfigMap, NAME));
      const counts: Array<number> = [];
      for (const wait of [1, 2, 2, 4]) {
        yield* TestClock.adjust(Duration.seconds(wait));
        counts.push(asked.length);
      }
      expect(counts).toEqual([1, 2, 3, 4]);
      expect(Option.isSome(yield* Fiber.join(reading))).toBe(true);

      const failing = yield* Effect.forkChild(
        Effect.flip(kube.read(KINDS.ConfigMap, NAME)),
      );
      yield* TestClock.adjust("10 seconds");
      expect((yield* Fiber.join(failing)).message).toBe(
        "Kubernetes answered 503 to GET /api/v1/namespaces/sessions/configmaps/one: busy",
      );
      expect(asked.length).toBe(8);

      // What may have been done is not done again.
      yield* Effect.flip(kube.create(KINDS.ConfigMap, MAP));
      expect(asked.length).toBe(9);
    }).pipe(Effect.provide(layer));
  }),
);

const line = (type: string, object: unknown): string =>
  `${JSON.stringify({ type, object })}\n`;
const bookmark = (annotations?: unknown) =>
  line("BOOKMARK", {
    metadata: { resourceVersion: "9", annotations, creationTimestamp: null },
    data: null,
  });

test(
  "a watch says each object there is, that it has said them, and each change, until the API ends it",
  Effect.gen(function* () {
    const { asked, layer } = answering([
      [
        200,
        [
          line("ADDED", ANSWERED),
          bookmark({ "k8s.io/initial-events-end": "true" }),
          line("DELETED", ANSWERED),
          bookmark(),
        ].join(""),
      ],
      [200, line("ERROR", { code: 410, message: "too old" })],
    ]);
    yield* Effect.gen(function* () {
      const kube = yield* Kubernetes;
      const events = yield* Stream.runCollect(
        kube.watch(KINDS.ConfigMap, { namespace: "sessions" }),
      );
      expect(events).toEqual([
        { type: "ADDED", object: MAP_AS_ANSWERED },
        { type: "BOOKMARK", resourceVersion: "9", caughtUp: true },
        { type: "DELETED", object: MAP_AS_ANSWERED },
        { type: "BOOKMARK", resourceVersion: "9", caughtUp: false },
      ] satisfies ReadonlyArray<WatchEvent<typeof MAP_AS_ANSWERED>>);
      const old = yield* Effect.flip(
        Stream.runDrain(
          kube.watch(KINDS.ConfigMap, { namespace: "sessions" }, "3"),
        ),
      );
      expect(hasStatus(410)(old)).toBe(true);
    }).pipe(Effect.provide(layer));
    expect(asked.map(({ call }) => call)).toEqual([
      "GET /api/v1/namespaces/sessions/configmaps?watch=true&allowWatchBookmarks=true&sendInitialEvents=true&resourceVersionMatch=NotOlderThan",
      "GET /api/v1/namespaces/sessions/configmaps?watch=true&allowWatchBookmarks=true&resourceVersion=3",
    ]);
  }),
);
const MAP_AS_ANSWERED = {
  ...ANSWERED,
  apiVersion: "v1",
  kind: "ConfigMap",
} as const;

test(
  "a watch that hears nothing for its silence, its connection open, is taken for lost",
  Effect.gen(function* () {
    const open = new ReadableStream({
      start: (controller) => {
        controller.enqueue(new TextEncoder().encode(bookmark()));
      },
    });
    const { layer } = answering([[200, open]], { watchSilence: "90 seconds" });
    yield* Effect.gen(function* () {
      const kube = yield* Kubernetes;
      const watching = yield* Effect.forkChild(
        Effect.flip(Stream.runDrain(kube.watch(KINDS.Lease))),
      );
      yield* TestClock.adjust("89 seconds");
      expect(watching.pollUnsafe()).toBeUndefined();
      yield* TestClock.adjust("91 seconds");
      expect((yield* Fiber.join(watching)).message).toBe(
        "Kubernetes could not be reached for GET /apis/coordination.k8s.io/v1/leases: the watch heard nothing for 1m 30s",
      );
    }).pipe(Effect.provide(layer));
  }),
);
