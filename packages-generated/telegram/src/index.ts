/**
 * Telegram's Bot API 10.5, as much of it as alasio says and reads. Written by
 * bun run generate from description.json, and not by hand.
 */
import { Schema } from "effect";

export const User = Schema.Struct({
  id: Schema.Number,
  is_bot: Schema.Boolean,
  first_name: Schema.String,
  last_name: Schema.optionalKey(Schema.String),
  username: Schema.optionalKey(Schema.String),
  language_code: Schema.optionalKey(Schema.String),
});
export interface User extends Schema.Schema.Type<typeof User> {}

export const Chat = Schema.Struct({
  id: Schema.Number,
  type: Schema.String,
  title: Schema.optionalKey(Schema.String),
  username: Schema.optionalKey(Schema.String),
  first_name: Schema.optionalKey(Schema.String),
  last_name: Schema.optionalKey(Schema.String),
});
export interface Chat extends Schema.Schema.Type<typeof Chat> {}

export const Animation = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  file_name: Schema.optionalKey(Schema.String),
  mime_type: Schema.optionalKey(Schema.String),
});
export interface Animation extends Schema.Schema.Type<typeof Animation> {}

export const Audio = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  file_name: Schema.optionalKey(Schema.String),
  mime_type: Schema.optionalKey(Schema.String),
  file_size: Schema.optionalKey(Schema.Number),
});
export interface Audio extends Schema.Schema.Type<typeof Audio> {}

export const Document = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  file_name: Schema.optionalKey(Schema.String),
  mime_type: Schema.optionalKey(Schema.String),
  file_size: Schema.optionalKey(Schema.Number),
});
export interface Document extends Schema.Schema.Type<typeof Document> {}

export const PhotoSize = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  width: Schema.Number,
  height: Schema.Number,
  file_size: Schema.optionalKey(Schema.Number),
});
export interface PhotoSize extends Schema.Schema.Type<typeof PhotoSize> {}

export const Video = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  file_name: Schema.optionalKey(Schema.String),
  mime_type: Schema.optionalKey(Schema.String),
  file_size: Schema.optionalKey(Schema.Number),
});
export interface Video extends Schema.Schema.Type<typeof Video> {}

export const Voice = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  mime_type: Schema.optionalKey(Schema.String),
  file_size: Schema.optionalKey(Schema.Number),
});
export interface Voice extends Schema.Schema.Type<typeof Voice> {}

export const Message = Schema.Struct({
  message_id: Schema.Number,
  from: Schema.optionalKey(User),
  date: Schema.Number,
  chat: Chat,
  media_group_id: Schema.optionalKey(Schema.String),
  text: Schema.optionalKey(Schema.String),
  caption: Schema.optionalKey(Schema.String),
  animation: Schema.optionalKey(Animation),
  audio: Schema.optionalKey(Audio),
  document: Schema.optionalKey(Document),
  photo: Schema.optionalKey(Schema.Array(PhotoSize)),
  video: Schema.optionalKey(Video),
  voice: Schema.optionalKey(Voice),
});
export interface Message extends Schema.Schema.Type<typeof Message> {}

export const InaccessibleMessage = Schema.Struct({
  chat: Chat,
  message_id: Schema.Number,
  date: Schema.Number,
});
export interface InaccessibleMessage extends Schema.Schema.Type<typeof InaccessibleMessage> {}

export const CallbackQuery = Schema.Struct({
  id: Schema.String,
  from: User,
  message: Schema.optionalKey(Schema.Union([Message, InaccessibleMessage])),
  data: Schema.optionalKey(Schema.String),
});
export interface CallbackQuery extends Schema.Schema.Type<typeof CallbackQuery> {}

export const Update = Schema.Struct({
  update_id: Schema.Number,
  message: Schema.optionalKey(Message),
  callback_query: Schema.optionalKey(CallbackQuery),
});
export interface Update extends Schema.Schema.Type<typeof Update> {}

export const BotFullInfo = Schema.Struct({
  id: Schema.Number,
  is_bot: Schema.Boolean,
  first_name: Schema.String,
  username: Schema.optionalKey(Schema.String),
});
export interface BotFullInfo extends Schema.Schema.Type<typeof BotFullInfo> {}

export const File = Schema.Struct({
  file_id: Schema.String,
  file_unique_id: Schema.String,
  file_size: Schema.optionalKey(Schema.Number),
  file_path: Schema.optionalKey(Schema.String),
});
export interface File extends Schema.Schema.Type<typeof File> {}

export const WebhookInfo = Schema.Struct({
  url: Schema.String,
  pending_update_count: Schema.Number,
  last_error_date: Schema.optionalKey(Schema.Number),
  last_error_message: Schema.optionalKey(Schema.String),
});
export interface WebhookInfo extends Schema.Schema.Type<typeof WebhookInfo> {}

export const ResponseParameters = Schema.Struct({
  retry_after: Schema.optionalKey(Schema.Number),
});
export interface ResponseParameters extends Schema.Schema.Type<typeof ResponseParameters> {}

export const LinkPreviewOptions = Schema.Struct({
  is_disabled: Schema.optionalKey(Schema.Boolean),
});
export interface LinkPreviewOptions extends Schema.Schema.Type<typeof LinkPreviewOptions> {}

export const InlineKeyboardButton = Schema.Struct({
  text: Schema.String,
  callback_data: Schema.optionalKey(Schema.String),
  url: Schema.optionalKey(Schema.String),
});
export interface InlineKeyboardButton extends Schema.Schema.Type<typeof InlineKeyboardButton> {}

export const InlineKeyboardMarkup = Schema.Struct({
  inline_keyboard: Schema.Array(Schema.Array(InlineKeyboardButton)),
});
export interface InlineKeyboardMarkup extends Schema.Schema.Type<typeof InlineKeyboardMarkup> {}

export const InputMediaAnimation = Schema.Struct({
  type: Schema.Literal("animation"),
  media: Schema.String,
});
export interface InputMediaAnimation extends Schema.Schema.Type<typeof InputMediaAnimation> {}

export const InputMediaPhoto = Schema.Struct({
  type: Schema.Literal("photo"),
  media: Schema.String,
});
export interface InputMediaPhoto extends Schema.Schema.Type<typeof InputMediaPhoto> {}

export const InputMediaVideo = Schema.Struct({
  type: Schema.Literal("video"),
  media: Schema.String,
});
export interface InputMediaVideo extends Schema.Schema.Type<typeof InputMediaVideo> {}

export const InputRichMessageMedia = Schema.Struct({
  id: Schema.String,
  media: Schema.Union([InputMediaAnimation, InputMediaPhoto, InputMediaVideo]),
});
export interface InputRichMessageMedia extends Schema.Schema.Type<typeof InputRichMessageMedia> {}

export const InputRichMessage = Schema.Struct({
  markdown: Schema.optionalKey(Schema.String),
  media: Schema.optionalKey(Schema.Array(InputRichMessageMedia)),
});
export interface InputRichMessage extends Schema.Schema.Type<typeof InputRichMessage> {}

export const BotCommand = Schema.Struct({
  command: Schema.String,
  description: Schema.String,
});
export interface BotCommand extends Schema.Schema.Type<typeof BotCommand> {}

export const MenuButtonCommands = Schema.Struct({
  type: Schema.Literal("commands"),
});
export interface MenuButtonCommands extends Schema.Schema.Type<typeof MenuButtonCommands> {}

/** The methods called, by name: what each is told, and what it answers. */
export const METHODS = {
  answerCallbackQuery: { parameters: Schema.Struct({
  callback_query_id: Schema.String,
  text: Schema.optionalKey(Schema.String),
}), result: Schema.Boolean },
  deleteMessage: { parameters: Schema.Struct({
  chat_id: Schema.Union([Schema.Number, Schema.String]),
  message_id: Schema.Number,
}), result: Schema.Boolean },
  deleteWebhook: { parameters: Schema.Struct({
  drop_pending_updates: Schema.optionalKey(Schema.Boolean),
}), result: Schema.Boolean },
  editMessageText: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  message_id: Schema.optionalKey(Schema.Number),
  text: Schema.optionalKey(Schema.String),
  parse_mode: Schema.optionalKey(Schema.String),
  link_preview_options: Schema.optionalKey(LinkPreviewOptions),
  reply_markup: Schema.optionalKey(InlineKeyboardMarkup),
}), result: Schema.Union([Message, Schema.Boolean]) },
  getFile: { parameters: Schema.Struct({
  file_id: Schema.String,
}), result: File },
  getMe: { parameters: Schema.Struct({
}), result: BotFullInfo },
  getWebhookInfo: { parameters: Schema.Struct({
}), result: WebhookInfo },
  sendAnimation: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  animation: Schema.String,
  disable_notification: Schema.optionalKey(Schema.Boolean),
}), result: Message },
  sendDocument: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  document: Schema.String,
  caption: Schema.optionalKey(Schema.String),
  disable_notification: Schema.optionalKey(Schema.Boolean),
}), result: Message },
  sendMediaGroup: { parameters: Schema.Struct({
  chat_id: Schema.Union([Schema.Number, Schema.String]),
  media: Schema.Array(Schema.Union([InputMediaPhoto, InputMediaVideo])),
  disable_notification: Schema.optionalKey(Schema.Boolean),
}), result: Schema.Array(Message) },
  sendMessage: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  text: Schema.String,
  parse_mode: Schema.optionalKey(Schema.String),
  link_preview_options: Schema.optionalKey(LinkPreviewOptions),
  reply_markup: Schema.optionalKey(InlineKeyboardMarkup),
}), result: Message },
  sendPhoto: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  photo: Schema.String,
  disable_notification: Schema.optionalKey(Schema.Boolean),
}), result: Message },
  sendRichMessage: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  rich_message: InputRichMessage,
  reply_markup: Schema.optionalKey(InlineKeyboardMarkup),
}), result: Message },
  sendVideo: { parameters: Schema.Struct({
  chat_id: Schema.optionalKey(Schema.Union([Schema.Number, Schema.String])),
  video: Schema.String,
  disable_notification: Schema.optionalKey(Schema.Boolean),
}), result: Message },
  setChatMenuButton: { parameters: Schema.Struct({
  menu_button: Schema.optionalKey(MenuButtonCommands),
}), result: Schema.Boolean },
  setMyCommands: { parameters: Schema.Struct({
  commands: Schema.Array(BotCommand),
}), result: Schema.Boolean },
  setWebhook: { parameters: Schema.Struct({
  url: Schema.String,
  ip_address: Schema.optionalKey(Schema.String),
  max_connections: Schema.optionalKey(Schema.Number),
  allowed_updates: Schema.optionalKey(Schema.Array(Schema.String)),
  drop_pending_updates: Schema.optionalKey(Schema.Boolean),
  secret_token: Schema.optionalKey(Schema.String),
}), result: Schema.Boolean },
} as const;
