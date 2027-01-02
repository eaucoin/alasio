/** A cluster for tests, which answers what it is told to and keeps what it was asked. */
import { Effect, Layer, Option, Predicate, Redacted } from "effect";
import { HttpClient, HttpClientResponse } from "effect/http";

import {
  type Cluster,
  type Kubernetes,
  type KubernetesOptions,
  layerOver,
} from "../src/index.ts";

export const CLUSTER: Cluster = {
  server: "https://cluster:6443",
  tls: {},
  authorization: Effect.succeed(Option.some(Redacted.make("Bearer secret"))),
};

/** A call, as it came. */
export interface Asked {
  readonly call: string;
  readonly contentType?: string;
  readonly body?: string;
}

/** What a call is answered with: a status, and what is said. */
export type Answer = readonly [
  status: number,
  body: unknown,
  headers?: Readonly<Record<string, string>>,
];

const isStream = (body: unknown): body is ReadableStream =>
  Predicate.hasProperty(body, "getReader");

const responseOf = ([status, body, headers = {}]: Answer): Response =>
  new Response(
    typeof body === "string" || isStream(body) ? body : JSON.stringify(body),
    { status, headers },
  );

/** A cluster that gives `answers` in turn, the last again and again; and what it was asked. */
export const answering = (
  answers: ReadonlyArray<Answer>,
  options?: KubernetesOptions,
): {
  readonly asked: ReadonlyArray<Asked>;
  readonly layer: Layer.Layer<Kubernetes>;
} => {
  const asked: Array<Asked> = [];
  const http = HttpClient.make((request, url) =>
    Effect.sync(() => {
      const answer = answers[asked.length] ?? answers.at(-1) ?? [500, ""];
      const { body } = request;
      asked.push({
        call: `${request.method} ${url.pathname}${url.search}`,
        ...(Predicate.isTagged(body, "Uint8Array") && {
          contentType: body.contentType,
          body: new TextDecoder().decode(body.body),
        }),
      });
      return HttpClientResponse.fromWeb(request, responseOf(answer));
    }),
  );
  return {
    asked,
    layer: Layer.provide(
      layerOver(CLUSTER, options),
      Layer.succeed(HttpClient.HttpClient, http),
    ),
  };
};
