/** Telegram's Bot API: its calls, what they are told and answer, and why one came to nothing. */
export * from "@alasio/telegram-generated";

export {
  type Answer,
  type Bot,
  layer,
  type Method,
  type Parameters,
  Telegram,
  TELEGRAM,
  type Upload,
} from "./client.ts";
export {
  TelegramError,
  TelegramRefused,
  TelegramUnreachable,
  TelegramUnreadable,
} from "./errors.ts";
