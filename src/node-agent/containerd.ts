/**
 * containerd's task API, as the node agent calls it over containerd's socket, in the namespace
 * kubelet's containers are in (k8s.io): a task paused and resumed (`Tasks.Pause`,
 * `Tasks.Resume`), as `ctr task pause` asks it but without its CLI, and the events containerd
 * tells of them (`Events.Subscribe`, `/tasks/paused` and `/tasks/resumed`). A gVisor sandbox's
 * shim pauses its task as runsc pauses its sandbox, so containerd and runsc both call it paused,
 * where kubelet still calls its pod running and Ready.
 *
 * The messages are containerd's own (api/services/tasks/v1, api/services/events/v1, api/types,
 * api/events), of a few string fields each, which are written and read here as protobuf lays
 * them out, rather than from their .proto files: the agent reads nothing else of them.
 */
import { Client as GrpcClient, credentials, Metadata, type ServiceError } from "@grpc/grpc-js";
import { Effect, Schema, type Scope } from "effect";

/** The namespace of containerd's kubelet's containers are in, as its CRI plugin names it. */
export const KUBELET_NAMESPACE = "k8s.io";

/** The topics of the events containerd tells of a task paused and resumed. */
export const PAUSED_TOPIC = "/tasks/paused";
export const RESUMED_TOPIC = "/tasks/resumed";

/**
 * How long a call of the task API may take: a pause or resume of a sandbox's, through its shim, takes some hundreds of ms.
 * Short, so a freeze of a pod's two containers, and its events' wait, are through well within the gateway's call of it
 * (../sandbox/node-agents.ts FREEZE_CALL): one that is not is undone (./freeze.ts).
 */
export const CALL_TIMEOUT_MS = 5_000;

/** What containerd was asked and could not do, and what it said. */
export class ContainerdError extends Schema.TaggedError<ContainerdError>()("ContainerdError", {
  call: Schema.String,
  reason: Schema.String,
}) {
  override get message(): string {
    return `containerd's ${this.call} failed: ${this.reason}`;
  }
}

/** `value` as a protobuf varint. */
const varint = (value: number): number[] => {
  const bytes: number[] = [];
  let left = value;
  while (left > 0x7f) {
    bytes.push((left & 0x7f) | 0x80);
    left = Math.floor(left / 128);
  }
  bytes.push(left);
  return bytes;
};

/** The protobuf field `number` of length-delimited `value`, a string as its UTF-8. */
export const fieldOf = (number: number, value: string | Uint8Array): Buffer => {
  const bytes = typeof value === "string" ? Buffer.from(value, "utf8") : Buffer.from(value);
  return Buffer.concat([Buffer.from(varint(number * 8 + 2)), Buffer.from(varint(bytes.length)), bytes]);
};

/** The length-delimited fields of the protobuf message `message`, by their numbers, in order; fields of other wire types skipped. Throws on a message cut short. */
export function fieldsOf(message: Uint8Array): ReadonlyMap<number, readonly Buffer[]> {
  const bytes = Buffer.from(message);
  const fields = new Map<number, Buffer[]>();
  let at = 0;
  const readVarint = (): number => {
    let value = 0;
    for (let shift = 1; ; shift *= 128) {
      if (at >= bytes.length) throw new Error("a varint is cut short");
      const byte = bytes[at++] ?? 0;
      value += (byte & 0x7f) * shift;
      if (byte < 0x80) return value;
    }
  };
  while (at < bytes.length) {
    const key = readVarint();
    const [number, wire] = [Math.floor(key / 8), key % 8];
    if (wire === 0) readVarint();
    else if (wire === 1) at += 8;
    else if (wire === 5) at += 4;
    else if (wire === 2) {
      const length = readVarint();
      if (at + length > bytes.length) throw new Error("a field is cut short");
      fields.set(number, [...(fields.get(number) ?? []), bytes.subarray(at, at + length)]);
      at += length;
    } else throw new Error(`a field of wire type ${wire} is none the agent reads`);
  }
  return fields;
}

/** The first string field `number` of `message`, or "". */
const stringOf = (fields: ReadonlyMap<number, readonly Buffer[]>, number: number): string => fields.get(number)?.[0]?.toString("utf8") ?? "";

/** An event containerd told of: its topic, and the container it is of, as its event says it (its `container_id`, field 1). */
export interface TaskEvent {
  readonly namespace: string;
  readonly topic: string;
  readonly containerId: string;
}

/** The event an Envelope (containerd.types.Envelope) holds: its namespace (2), topic (3), and its event (4, an Any), whose value's first field is its container's id. */
export function envelopeOf(message: Uint8Array): TaskEvent {
  const envelope = fieldsOf(message);
  const any = envelope.get(4)?.[0];
  const event = any === undefined ? new Map<number, readonly Buffer[]>() : fieldsOf(fieldsOf(any).get(2)?.[0] ?? Buffer.alloc(0));
  return { namespace: stringOf(envelope, 2), topic: stringOf(envelope, 3), containerId: stringOf(event, 1) };
}

/** The events of a subscription, as they come: whether one of `topic` of the container `containerId` came, within `withinMs`. */
export interface TaskEvents {
  readonly seen: (topic: string, containerId: string, withinMs: number) => Effect.Effect<boolean>;
}

/** containerd's tasks, as the module says. */
export interface ContainerdTasks {
  /** Pauses the task of the container `containerId`. */
  readonly pause: (containerId: string) => Effect.Effect<void, ContainerdError>;
  /** Resumes the task of the container `containerId`. */
  readonly resume: (containerId: string) => Effect.Effect<void, ContainerdError>;
  /** The events of `topics` containerd tells of from now on, for as long as the scope is open. */
  readonly events: (topics: readonly string[]) => Effect.Effect<TaskEvents, never, Scope.Scope>;
}

const identity = (bytes: Buffer): Buffer => bytes;

/** containerd's tasks of `namespace`, over its socket `socket`, each call given `callTimeoutMs`, its connection closed as the scope closes. */
export const makeContainerdTasks = ({ socket, namespace = KUBELET_NAMESPACE, callTimeoutMs = CALL_TIMEOUT_MS }: { readonly socket: string; readonly namespace?: string; readonly callTimeoutMs?: number }): Effect.Effect<ContainerdTasks, never, Scope.Scope> =>
  Effect.gen(function*() {
    const client = yield* Effect.acquireRelease(
      Effect.sync(() => new GrpcClient(`unix://${socket}`, credentials.createInsecure())),
      (made) => Effect.sync(() => made.close()),
    );
    const metadata = () => {
      const made = new Metadata();
      made.set("containerd-namespace", namespace);
      return made;
    };
    /** The unary call `method` of the tasks service, of the container `containerId`, its answer (Empty) ignored. */
    const task = (method: "Pause" | "Resume") => (containerId: string): Effect.Effect<void, ContainerdError> =>
      Effect.callback<void, ContainerdError>((resume) => {
        const call = client.makeUnaryRequest(
          `/containerd.services.tasks.v1.Tasks/${method}`,
          identity,
          identity,
          fieldOf(1, containerId),
          metadata(),
          { deadline: Date.now() + callTimeoutMs },
          (error: ServiceError | null) => resume(error ? Effect.fail(new ContainerdError({ call: `${method} of ${containerId}`, reason: error.details || error.message })) : Effect.void),
        );
        return Effect.sync(() => call.cancel());
      });
    const events = (topics: readonly string[]): Effect.Effect<TaskEvents, never, Scope.Scope> =>
      Effect.gen(function*() {
        const told = new Set<string>();
        const waiting = new Set<() => void>();
        const filters = topics.map((topic) => fieldOf(1, `topic=="${topic}",namespace=="${namespace}"`));
        const stream = yield* Effect.acquireRelease(
          Effect.sync(() => client.makeServerStreamRequest("/containerd.services.events.v1.Events/Subscribe", identity, identity, Buffer.concat(filters), metadata())),
          (made) => Effect.sync(() => made.cancel()),
        );
        stream.on("data", (message: Buffer) => {
          try {
            const event = envelopeOf(message);
            told.add(`${event.topic} ${event.containerId}`);
            for (const wake of waiting) wake();
          } catch {
            // An envelope the agent cannot read tells it nothing.
          }
        });
        // One that ends, as containerd restarts, or is cancelled, tells nothing more; waits on it end at their bound.
        stream.on("error", () => {});
        const seen = (topic: string, containerId: string, withinMs: number): Effect.Effect<boolean> =>
          Effect.callback<boolean>((resume) => {
            const key = `${topic} ${containerId}`;
            if (told.has(key)) return resume(Effect.succeed(true));
            const timer = setTimeout(() => (waiting.delete(wake), resume(Effect.succeed(false))), withinMs);
            const wake = () => {
              if (!told.has(key)) return;
              clearTimeout(timer);
              waiting.delete(wake);
              resume(Effect.succeed(true));
            };
            waiting.add(wake);
            return Effect.sync(() => (clearTimeout(timer), waiting.delete(wake)));
          });
        return { seen };
      });
    return { pause: task("Pause"), resume: task("Resume"), events };
  });
