/**
 * What the rest of alasio uses to record telemetry. Everything here is the
 * OpenTelemetry API, which does nothing until ./start.ts registers the SDK, so alasio
 * records the same way whether or not anything is exported.
 */
import {
  type Attributes,
  context,
  type Context as OtelContext,
  INVALID_SPAN_CONTEXT,
  isSpanContextValid,
  metrics,
  propagation,
  ROOT_CONTEXT,
  type Span,
  SpanKind,
  trace,
} from "@opentelemetry/api";
// By module: the package's index also loads its browser SDK, which alasio has not.
import * as OtelTracer from "@effect/opentelemetry/OtelTracer";
import { Cause, Context, Effect, Exit, type Fiber, Layer, Tracer } from "effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpMiddleware from "effect/http/HttpMiddleware";

export type { Attributes } from "@opentelemetry/api";
export { SpanKind } from "@opentelemetry/api";
export {
  conversationTelemetryEnv,
  parseKeyValueList,
  resolveTelemetry,
  sharedResourceAttributes,
  SIGNALS,
  signalHeaders,
  signalSetting,
  telemetryEnabled,
  withoutTelemetry,
} from "./config.ts";
export type { Signal, SignalExporter, Telemetry } from "./config.ts";

/**
 * OtelTracer's tracer, except for where an effect runs outside every span of its own:
 * - under a span whose propagation is disabled (as outsideTraces makes), in the root
 *   context, where OtelTracer would put the no-op span Effect gives it, which
 *   instrumentation takes for a parent;
 * - under none, in the context its fiber started in, where OtelTracer would leave
 *   whatever it resumed in: a promise's callback resumes it in the context the promise
 *   was awaited in, an ended span's.
 */
const alasioTracer = Effect.map(OtelTracer.make, (otel) => {
  const evaluate = <X>(primitive: Tracer.EffectPrimitive<X>, fiber: Fiber.Fiber<unknown, unknown>): X => primitive["~effect/Effect/evaluate"](fiber);
  const inSpan = otel.context ?? evaluate;
  const startedIn = new WeakMap<Fiber.Fiber<unknown, unknown>, OtelContext>();
  return Tracer.make({
    span: (options) => otel.span(options),
    context: (primitive, fiber) => {
      let started = startedIn.get(fiber);
      if (started === undefined) startedIn.set(fiber, started = context.active());
      const span = fiber.cache.span;
      if (span === undefined) return context.with(started, () => evaluate(primitive, fiber));
      return Context.get(span.annotations, Tracer.DisablePropagation)
        ? context.with(ROOT_CONTEXT, () => evaluate(primitive, fiber))
        : inSpan(primitive, fiber);
    },
  });
});

/**
 * Effects' spans as OpenTelemetry spans of the SDK ./start.ts registers (none, when it
 * registers none): they nest under the active span and become it, so the
 * instrumented modules' spans nest under theirs. Their tracer is alasio's, named "alasio":
 * a tracer without a name is one OTLP cannot encode, which drops the batch its spans are in.
 * Effect's own spans of requests are named as alasio's always were, by which they are looked for.
 */
export const TracingLayer: Layer.Layer<OtelTracer.OtelTracer> = Layer.effect(Tracer.Tracer, alasioTracer).pipe(
  Layer.provideMerge(Layer.sync(OtelTracer.OtelTracer, () => trace.getTracer("alasio"))),
  Layer.provideMerge(Layer.mergeAll(
    Layer.succeed(HttpMiddleware.SpanNameGenerator, (request) => `http.server ${request.method}`),
    Layer.succeed(HttpClient.SpanNameGenerator, (request) => `http.client ${request.method}`),
  )),
);

/** Where withAlasioSpan puts a span, and what it records on it at the start. */
export interface AlasioSpanOptions {
  readonly kind?: SpanKind;
  readonly attributes?: Attributes;
  /**
   * A trace to continue, its traceparent or the W3C trace context it is with its tracestate,
   * or null to start a trace of its own; the active span when absent.
   */
  readonly parent?: string | TraceCarrier | null | undefined;
  /** The spans it is linked to, by their traceparents: those of the work it was begun by, which it outlives. */
  readonly links?: readonly string[] | undefined;
}

/** A call withRpcCall records. */
export interface RpcCallOptions {
  readonly system: string;
  readonly service: string;
  readonly method: string;
  readonly attributes?: Attributes;
}

/** The W3C trace context of a span, as propagated. */
export interface TraceCarrier {
  traceparent?: string;
  tracestate?: string;
}

/** The meter alasio's own metrics are created on. */
export const meter = metrics.getMeter("alasio");

const rpcDuration = meter.createHistogram("rpc.client.call.duration", {
  description: "Duration of the calls alasio makes to the Telegram Bot API and the Codex app-server",
  unit: "s",
});

/** The context a trace's traceparent, or its W3C trace context, continues, or the root context for none. */
function contextOf(trace: string | TraceCarrier | null): OtelContext {
  if (trace === null) return ROOT_CONTEXT;
  return propagation.extract(ROOT_CONTEXT, typeof trace === "string" ? { traceparent: trace } : trace);
}

/** The links to the spans `traceparents` name, as Effect makes them: none of one that names no span. */
function linksOf(traceparents: readonly string[]): Tracer.SpanLink[] {
  return traceparents.flatMap((traceparent) => {
    const linked = trace.getSpanContext(contextOf(traceparent));
    return linked && isSpanContextValid(linked) ? [{ span: OtelTracer.makeExternalSpan(linked), attributes: {} }] : [];
  });
}

/** The `error.type` of what an effect failed with. */
function errorType(error: unknown): string {
  return error instanceof Error ? error.name : "Error";
}

/** Effect's name for an OpenTelemetry span kind. */
function effectSpanKind(kind: SpanKind): Tracer.SpanKind {
  switch (kind) {
    case SpanKind.SERVER:
      return "server";
    case SpanKind.CLIENT:
      return "client";
    case SpanKind.PRODUCER:
      return "producer";
    case SpanKind.CONSUMER:
      return "consumer";
    case SpanKind.INTERNAL:
      return "internal";
  }
}

/** Labels the active span with the type of what `cause` failed with. */
const labelFailure = <E>(cause: Cause.Cause<E>): Effect.Effect<void> =>
  OtelTracer.currentOtelSpan.pipe(
    Effect.flatMap((span) => Effect.sync(() => span.setAttribute("error.type", errorType(Cause.squash(cause))))),
    Effect.ignore,
  );

/**
 * `effect` in a span of alasio's: its parent the active span, unless `parent` is given (a
 * trace to continue, or null to start a trace of its own), linked to the spans `links` name,
 * and what it fails with recorded on it and labelling it (`error.type`).
 */
export const withAlasioSpan = (name: string, { kind = SpanKind.INTERNAL, attributes = {}, parent, links = [] }: AlasioSpanOptions = {}) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> => {
    const spanned = effect.pipe(
      Effect.tapCause(labelFailure),
      Effect.withSpan(name, { kind: effectSpanKind(kind), attributes, links: linksOf(links), ...(parent === null ? { root: true } : {}) }),
    );
    if (parent === null) return spanned;
    // Effect makes a span with no parent of its own a root, so the active span (the
    // caller's, or the effect's own as the tracer keeps it active) is made its parent;
    // outside every trace (outsideTraces) there is none to continue.
    return Effect.suspend(() => {
      const continued = trace.getSpanContext(parent === undefined ? context.active() : contextOf(parent));
      return continued && isSpanContextValid(continued) ? spanned.pipe(OtelTracer.withSpanContext(continued)) : spanned;
    });
  };

/**
 * A call alasio makes to `service` (`system` names its protocol): a client span named
 * `<service>/<method>` and its duration, labelled with the error it failed with.
 */
export const withRpcCall = ({ system, service, method, attributes = {} }: RpcCallOptions) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.suspend(() => {
      const startedAt = performance.now();
      return effect.pipe(
        withAlasioSpan(`${service}/${method}`, {
          kind: SpanKind.CLIENT,
          attributes: { "rpc.system.name": system, "rpc.service": service, "rpc.method": method, ...attributes },
        }),
        Effect.onExit((exit) => Effect.sync(() => {
          const failure = Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause) ? errorType(Cause.squash(exit.cause)) : null;
          rpcDuration.record((performance.now() - startedAt) / 1000, {
            "rpc.system.name": system,
            "rpc.service": service,
            "rpc.method": method,
            ...(failure ? { "error.type": failure } : {}),
          });
        })),
      );
    });

/** The active span, or a span that records nothing when none is. */
export function currentSpan(): Span {
  return trace.getActiveSpan() ?? trace.wrapSpanContext(INVALID_SPAN_CONTEXT);
}

/** The W3C trace context of the active span (`{ traceparent, tracestate? }`), or null. */
export function traceCarrier(): TraceCarrier | null {
  const carrier: TraceCarrier = {};
  propagation.inject(context.active(), carrier);
  return carrier.traceparent ? carrier : null;
}

/** The traceparent of the active span, kept with work that runs later, or null. */
export function currentTraceparent(): string | null {
  return traceCarrier()?.traceparent ?? null;
}

/**
 * The trace a request served continues: the active span's, as HTTP instrumentation makes one
 * for each request it serves, continuing the one the request carries; else the W3C trace
 * context the request carries itself; null where it is of none.
 */
export function requestTrace(headers: Readonly<Record<string, string | readonly string[] | undefined>>): TraceCarrier | null {
  const active = traceCarrier();
  if (active) return active;
  const carrier: TraceCarrier = {};
  propagation.inject(propagation.extract(ROOT_CONTEXT, headers), carrier);
  return carrier.traceparent ? carrier : null;
}

/** Records on the active span of alasio's that `name` happened now, as `attributes` say; nothing outside every span. */
export const spanEvent = (name: string, attributes: Attributes = {}): Effect.Effect<void> =>
  Effect.currentSpan.pipe(
    Effect.flatMap((span) => Effect.clockWith((clock) => Effect.sync(() => span.event(name, clock.currentTimeNanosUnsafe(), attributes)))),
    Effect.ignore,
  );

/**
 * What `hold` comes to, which runs `held` once it holds what it waits for, as a lock: its wait
 * in a span of alasio's, `name`, under the active span, from its start until `held` begins, or
 * until it ends without it, as one given up waiting does; `held` runs under the active span.
 */
export const withWaitSpan = (name: string, attributes: Attributes = {}) =>
  <A, E, R, B, F, S>(hold: (held: Effect.Effect<A, E, R>) => Effect.Effect<B, F, S>, held: Effect.Effect<A, E, R>): Effect.Effect<B, F, S> =>
    Effect.flatMap(Effect.makeSpan(name, { attributes }), (span) => {
      let ended = false;
      const end = (exit: Exit.Exit<unknown, unknown>) =>
        Effect.clockWith((clock) =>
          Effect.sync(() => {
            if (ended) return;
            ended = true;
            span.end(clock.currentTimeNanosUnsafe(), exit);
          })
        );
      return hold(Effect.andThen(end(Exit.void), held)).pipe(Effect.onExit((exit: Exit.Exit<B, F>) => end(exit)));
    });

/**
 * `effect` outside every trace, for work that outlives the span it starts in. Its parent
 * span is one that records nothing and propagates nothing: the spans it makes start
 * traces of their own, and what it runs sees an OpenTelemetry context with no span, so
 * nothing it starts (a process given a TRACEPARENT, an instrumented call) continues the
 * trace it was started in, and instrumentation that records only inside a trace (pg's)
 * records nothing.
 */
export const outsideTraces = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
  Effect.withSpan(effect, "alasio.outside-traces", { root: true, annotations: Context.make(Tracer.DisablePropagation, true) });
