/** Why Telegram did not do what it was asked. */
import { Schema } from "effect";

/** Telegram answered, and refused. */
export class TelegramRefused extends Schema.TaggedError<TelegramRefused>()(
  "TelegramRefused",
  {
    method: Schema.String,
    /** The HTTP status it was answered with. */
    status: Schema.Number,
    /** What Telegram says of why, where it says. */
    description: Schema.optionalKey(Schema.String),
    /** How long to wait before asking again, where it was asked too often. */
    retryAfterSeconds: Schema.optionalKey(Schema.Number),
  },
) {
  override get message(): string {
    return `Telegram answered ${this.status} to ${this.method}: ${this.description ?? "no reason"}`;
  }
}

/**
 * Telegram could not be reached, or was lost before it had answered in full: it may have done what
 * it was asked. Of the address no more is said than the method, as it holds the bot's token.
 */
export class TelegramUnreachable extends Schema.TaggedError<TelegramUnreachable>()(
  "TelegramUnreachable",
  { method: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `Telegram could not be reached for ${this.method}: ${this.reason}`;
  }
}

/** Telegram did what it was asked, and answered with what its API does not describe. */
export class TelegramUnreadable extends Schema.TaggedError<TelegramUnreadable>()(
  "TelegramUnreadable",
  { method: Schema.String, reason: Schema.String },
) {
  override get message(): string {
    return `Telegram's answer to ${this.method} cannot be read: ${this.reason}`;
  }
}

export const TelegramError = Schema.Union([
  TelegramRefused,
  TelegramUnreachable,
  TelegramUnreadable,
]);
export type TelegramError = typeof TelegramError.Type;
