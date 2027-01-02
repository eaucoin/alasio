/**
 * The package of Telegram's Bot API: of a description of the whole of it, a Schema and a type of
 * what alasio says to it and reads of what it says, and of no more, so that what it comes to say
 * otherwise of the rest is nothing to alasio.
 */
import { Effect, Result, Schema } from "effect";

import { type Generated } from "./generated.ts";

/** The types used, and what is of each: every other field is another's. */
const TYPES: Readonly<Record<string, ReadonlyArray<string>>> = {
  Update: ["update_id", "message", "callback_query"],
  CallbackQuery: ["id", "from", "message", "data"],
  InaccessibleMessage: ["chat", "message_id", "date"],
  Message: [
    "message_id",
    "from",
    "date",
    "chat",
    "media_group_id",
    "text",
    "caption",
    "animation",
    "audio",
    "document",
    "photo",
    "video",
    "voice",
  ],
  Chat: ["id", "type", "title", "username", "first_name", "last_name"],
  User: [
    "id",
    "is_bot",
    "first_name",
    "last_name",
    "username",
    "language_code",
  ],
  BotFullInfo: ["id", "is_bot", "first_name", "username"],
  Animation: ["file_id", "file_unique_id", "file_name", "mime_type"],
  Audio: ["file_id", "file_unique_id", "file_name", "mime_type", "file_size"],
  Document: [
    "file_id",
    "file_unique_id",
    "file_name",
    "mime_type",
    "file_size",
  ],
  PhotoSize: ["file_id", "file_unique_id", "width", "height", "file_size"],
  Video: ["file_id", "file_unique_id", "file_name", "mime_type", "file_size"],
  Voice: ["file_id", "file_unique_id", "mime_type", "file_size"],
  File: ["file_id", "file_unique_id", "file_size", "file_path"],
  WebhookInfo: [
    "url",
    "pending_update_count",
    "last_error_date",
    "last_error_message",
  ],
  ResponseParameters: ["retry_after"],
  LinkPreviewOptions: ["is_disabled"],
  InlineKeyboardMarkup: ["inline_keyboard"],
  InlineKeyboardButton: ["text", "callback_data", "url"],
  InputRichMessage: ["markdown", "media"],
  InputRichMessageMedia: ["id", "media"],
  InputMediaAnimation: ["type", "media"],
  InputMediaPhoto: ["type", "media"],
  InputMediaVideo: ["type", "media"],
  BotCommand: ["command", "description"],
  MenuButtonCommands: ["type"],
};

/** The methods called, and what each is told. */
const METHODS: Readonly<Record<string, ReadonlyArray<string>>> = {
  answerCallbackQuery: ["callback_query_id", "text"],
  deleteMessage: ["chat_id", "message_id"],
  deleteWebhook: ["drop_pending_updates"],
  editMessageText: [
    "chat_id",
    "message_id",
    "text",
    "parse_mode",
    "link_preview_options",
    "reply_markup",
  ],
  getFile: ["file_id"],
  getMe: [],
  getWebhookInfo: [],
  sendAnimation: ["chat_id", "animation", "disable_notification"],
  sendDocument: ["chat_id", "document", "caption", "disable_notification"],
  sendMediaGroup: ["chat_id", "media", "disable_notification"],
  sendMessage: [
    "chat_id",
    "text",
    "parse_mode",
    "link_preview_options",
    "reply_markup",
  ],
  sendPhoto: ["chat_id", "photo", "disable_notification"],
  sendRichMessage: ["chat_id", "rich_message", "reply_markup"],
  sendVideo: ["chat_id", "video", "disable_notification"],
  setChatMenuButton: ["menu_button"],
  setMyCommands: ["commands"],
  setWebhook: [
    "url",
    "ip_address",
    "max_connections",
    "allowed_updates",
    "drop_pending_updates",
    "secret_token",
  ],
};

const Field = Schema.Struct({
  name: Schema.String,
  types: Schema.Array(Schema.String),
  required: Schema.Boolean,
  description: Schema.String,
});
type Field = typeof Field.Type;

const Type = Schema.Struct({
  fields: Schema.optionalKey(Schema.Array(Field)),
  subtypes: Schema.optionalKey(Schema.Array(Schema.String)),
});

const Method = Schema.Struct({
  fields: Schema.optionalKey(Schema.Array(Field)),
  returns: Schema.Array(Schema.String),
});

/** As much of the Bot API's description as is read. */
const Source = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.String,
    types: Schema.Record(Schema.String, Type),
    methods: Schema.Record(Schema.String, Method),
  }),
);
type Source = typeof Source.Type;

/** A field that is used: the one thing it may be, where it may be only one, or its types. */
const Used = Schema.Struct({
  name: Schema.String,
  types: Schema.Array(Schema.String),
  required: Schema.Boolean,
  literal: Schema.optionalKey(Schema.String),
});
type Used = typeof Used.Type;

/** What of the description is kept: what is used. */
const Description = Schema.Struct({
  version: Schema.String,
  types: Schema.Record(Schema.String, Schema.Array(Used)),
  methods: Schema.Record(
    Schema.String,
    Schema.Struct({
      parameters: Schema.Array(Used),
      returns: Schema.Array(Schema.String),
    }),
  ),
});
type Description = typeof Description.Type;

/** The Bot API's description lacks something used. */
export class BotApiLacks extends Schema.TaggedError<BotApiLacks>()(
  "BotApiLacks",
  { missing: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `Telegram's Bot API has no ${this.missing.join(", ")}`;
  }
}

/** What is a value of no type of the Bot API's own. */
const SCALARS: Readonly<Record<string, string>> = {
  Boolean: "Schema.Boolean",
  Float: "Schema.Number",
  Integer: "Schema.Number",
  String: "Schema.String",
};

/** A file that is uploaded, which is named where one is: by its part, or by where it is. */
const FILE = "InputFile";

const LIST = "Array of ";

/** The name of what `type` is, or is a list of. */
const elementOf = (type: string): string =>
  type.startsWith(LIST) ? elementOf(type.slice(LIST.length)) : type;

/** What a field that tells one type from those it is among always is. */
const literalOf = ({ name, description }: Field): string | undefined =>
  name === "type"
    ? /(?:must be|always) [“"]?(\w+)[”"]?\.?$/u.exec(description)?.[1]
    : undefined;

const describeUsed = (
  source: Source,
): Result.Result<Description, BotApiLacks> => {
  const missing: Array<string> = [];

  const isUsed = (type: string): boolean => {
    const element = elementOf(type);
    return element in SCALARS || element in TYPES;
  };
  /** The types used of those a value may be: of a type that is one of several, those. */
  const narrowed = (types: ReadonlyArray<string>): ReadonlyArray<string> =>
    types
      .flatMap((type) =>
        type === FILE
          ? ["String"]
          : (source.types[type]?.subtypes ??
            source.types[elementOf(type)]?.subtypes?.map((each) =>
              type.replace(elementOf(type), each),
            ) ?? [type]),
      )
      .filter((type, at, all) => isUsed(type) && all.indexOf(type) === at);
  const usedOf = (
    of: string,
    names: ReadonlyArray<string>,
    fields: ReadonlyArray<Field> = [],
  ): ReadonlyArray<Used> =>
    names.flatMap((name) => {
      const field = fields.find((each) => each.name === name);
      const types = narrowed(field?.types ?? []);
      if (field === undefined || types.length === 0) {
        missing.push(`${name} of ${of}, or nothing of what it is`);
        return [];
      }
      const literal = literalOf(field);
      const used = { name, types, required: field.required };
      return [literal === undefined ? used : { ...used, literal }];
    });

  const described: Description = {
    version: source.version,
    types: Object.fromEntries(
      Object.entries(TYPES).map(([type, names]) => [
        type,
        usedOf(type, names, source.types[type]?.fields),
      ]),
    ),
    methods: Object.fromEntries(
      Object.entries(METHODS).map(([method, names]) => {
        const { fields, returns = [] } = source.methods[method] ?? {};
        if (returns.length === 0) {
          missing.push(method);
        }
        return [
          method,
          {
            parameters: usedOf(method, names, fields),
            returns: narrowed(returns),
          },
        ];
      }),
    ),
  };
  return missing.length > 0
    ? Result.fail(new BotApiLacks({ missing }))
    : Result.succeed(described);
};

/** The source of the package's index, from what is kept of the description. */
const sourceOf = ({ types, methods }: Description): string => {
  const sources: Array<string> = [];
  const begun = new Set<string>();

  const schemaOfType = (type: string): string => {
    if (type.startsWith(LIST)) {
      return `Schema.Array(${schemaOfType(type.slice(LIST.length))})`;
    }
    const scalar = SCALARS[type];
    if (scalar !== undefined) {
      return scalar;
    }
    write(type);
    return type;
  };
  const schemaOf = (among: ReadonlyArray<string>): string => {
    // A list of one or of another is described as lists of each, which it may hold both of.
    if (among.every((type) => type.startsWith(LIST))) {
      return `Schema.Array(${schemaOf(among.map((type) => type.slice(LIST.length)))})`;
    }
    const schemas = among.map(schemaOfType);
    const [only] = schemas;
    return schemas.length === 1 && only !== undefined
      ? only
      : `Schema.Union([${schemas.join(", ")}])`;
  };
  const structOf = (fields: ReadonlyArray<Used>): string =>
    `Schema.Struct({${fields
      .map(({ name, types: among, required, literal }) => {
        const schema =
          literal === undefined
            ? schemaOf(among)
            : `Schema.Literal(${JSON.stringify(literal)})`;
        return `\n  ${name}: ${required ? schema : `Schema.optionalKey(${schema})`},`;
      })
      .join("")}\n})`;
  const write = (type: string): void => {
    if (begun.has(type)) {
      return;
    }
    begun.add(type);
    const struct = structOf(types[type] ?? []);
    sources.push(
      `export const ${type} = ${struct};\nexport interface ${type} extends Schema.Schema.Type<typeof ${type}> {}`,
    );
  };

  for (const type of Object.keys(types)) {
    write(type);
  }
  const called = Object.entries(methods).map(
    ([method, { parameters, returns }]) =>
      `\n  ${method}: { parameters: ${structOf(parameters)}, result: ${schemaOf(returns)} },`,
  );
  return [
    ...sources,
    `/** The methods called, by name: what each is told, and what it answers. */\nexport const METHODS = {${called.join("")}\n} as const;`,
  ].join("\n\n");
};

const Kept = Schema.fromJsonString(Description);

export const telegramPackage: Generated = {
  directory: "packages-generated/telegram",
  // Telegram describes its API in prose alone, which this is a description made of.
  source: {
    url: "https://raw.githubusercontent.com/PaulSonOfLars/telegram-bot-api-spec/dec1bc21faace4d2b34469f0a1d72fe730c8bb8a/api.json",
    sha256: "bfa2345bbdcd2147b30efb3fbc478e1fc688ee613393dd25d43269967ce9d7f3",
  },
  describe: Effect.fnUntraced(function* (source) {
    const read = yield* Schema.decodeUnknownEffect(Source)(source);
    const used = yield* Effect.fromResult(describeUsed(read));
    return yield* Schema.encodeUnknownEffect(Description)(used).pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(Schema.Json)),
    );
  }),
  write: (described) =>
    Effect.map(
      Schema.decodeUnknownEffect(Kept)(described),
      (description) => `/**
 * Telegram's ${description.version}, as much of it as alasio says and reads. Written by
 * bun run generate from description.json, and not by hand.
 */
import { Schema } from "effect";

${sourceOf(description)}
`,
    ),
};
