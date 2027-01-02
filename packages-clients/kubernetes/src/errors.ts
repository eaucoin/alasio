/** Why Kubernetes did not do what it was asked. */
import { Schema } from "effect";

/** Kubernetes answered, and refused. */
export class KubernetesRefused extends Schema.TaggedError<KubernetesRefused>()(
  "KubernetesRefused",
  {
    /** The call, as its method and path. */
    call: Schema.String,
    /** What it was answered with: 404 for what is not there, 409 for a conflict. */
    status: Schema.Number,
    reason: Schema.String,
    /** How long to wait before asking again, where the answer says. */
    retryAfterSeconds: Schema.optionalKey(Schema.Number),
  },
) {
  override get message(): string {
    return `Kubernetes answered ${this.status} to ${this.call}: ${this.reason}`;
  }
}

/** Kubernetes could not be reached, or was lost before it had answered in full. */
export class KubernetesUnreachable extends Schema.TaggedError<KubernetesUnreachable>()(
  "KubernetesUnreachable",
  { call: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `Kubernetes could not be reached for ${this.call}: ${this.reason}`;
  }
}

/** Kubernetes answered with what its API does not describe. */
export class KubernetesUnreadable extends Schema.TaggedError<KubernetesUnreadable>()(
  "KubernetesUnreadable",
  { call: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `Kubernetes' answer to ${this.call} cannot be read: ${this.reason}`;
  }
}

export const KubernetesError = Schema.Union([
  KubernetesRefused,
  KubernetesUnreachable,
  KubernetesUnreadable,
]);
export type KubernetesError = typeof KubernetesError.Type;

const isRefusal = Schema.is(KubernetesRefused);

/** Whether an error is Kubernetes' answer `status`. */
export const hasStatus =
  (status: number) =>
  (error: KubernetesError): boolean =>
    isRefusal(error) && error.status === status;

/** A command run in a container came to no exit code. */
export class CommandLost extends Schema.TaggedError<CommandLost>()(
  "CommandLost",
  { command: Schema.String, pod: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `${JSON.stringify(this.command)} in ${this.pod}: ${this.reason}`;
  }
}

/** A kubeconfig that reaches no cluster: it cannot be read, or lacks what is asked of it. */
export class KubeconfigUnusable extends Schema.TaggedError<KubeconfigUnusable>()(
  "KubeconfigUnusable",
  { kubeconfig: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `the kubeconfig ${this.kubeconfig} cannot be used: ${this.reason}`;
  }
}
