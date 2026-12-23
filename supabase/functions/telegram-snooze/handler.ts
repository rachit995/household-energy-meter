// Handles taps on the snooze buttons under the Telegram power alerts.
// Runtime wiring is in index.ts, so this file can be tested without Deno.
import { Buffer } from "node:buffer";
import { timingSafeEqual } from "node:crypto";

export type Deps = {
  secret: string; // sent by Telegram with every call, set in setWebhook
  chatId: string; // the only chat allowed to snooze
  // Stores the snooze and returns its end, or null for "until switched off".
  snooze: (alertType: string, minutes: number | null) => Promise<Date | null>;
  undo: (alertType: string) => Promise<void>;
  telegram: (method: string, body: unknown) => Promise<void>;
};

const TAP = /^snooze:(high_power|sustained_load|night_anomaly|left_on):(60|240|480|720|off|undo)$/;
const NOTE = "\n\n😴 ";

// Same buttons as _snooze_buttons in scraper/scraper.py: change both together.
export function snoozeButtons(alertType: string) {
  const button = (label: string, value: string | number) => ({
    text: `😴 ${label}`,
    callback_data: `snooze:${alertType}:${value}`,
  });
  const rows = [
    [button("1 hour", 60), button("4 hours", 240)],
    [button("8 hours", 480), button("12 hours", 720)],
  ];
  if (alertType === "left_on") rows.push([button("Until it's switched off", "off")]);
  return rows;
}

export function describeEnd(until: Date | null, now = new Date()) {
  if (!until) return "Snoozed until it's switched off";
  const india = (d: Date, o: Intl.DateTimeFormatOptions) =>
    new Intl.DateTimeFormat("en-US", { timeZone: "Asia/Kolkata", ...o }).format(d);
  const time = india(until, { hour: "numeric", minute: "2-digit" }).replace(/\s/g, " ");
  const sameDay = india(until, { dateStyle: "short" }) === india(now, { dateStyle: "short" });
  return `Snoozed until ${time}${sameDay ? "" : " tomorrow"}`;
}

function sameSecret(given: string | null, expected: string) {
  const a = Buffer.from(given ?? ""), b = Buffer.from(expected);
  return b.length > 0 && a.length === b.length && timingSafeEqual(a, b);
}

export async function handle(req: Request, deps: Deps): Promise<Response> {
  if (!sameSecret(req.headers.get("x-telegram-bot-api-secret-token"), deps.secret)) {
    return new Response("unauthorized", { status: 401 });
  }
  // From here on always answer 200: Telegram repeats a call that fails, and the
  // user can simply tap again.
  const done = new Response("ok");
  const tap = (await req.json().catch(() => null))?.callback_query;
  if (!tap || String(tap.from?.id) !== deps.chatId || String(tap.message?.chat?.id) !== deps.chatId) {
    return done;
  }

  const reply = (text: string, show_alert = false) =>
    deps.telegram("answerCallbackQuery", { callback_query_id: tap.id, text, show_alert });

  const match = TAP.exec(tap.data ?? "");
  if (!match) {
    await reply("This button no longer works.");
    return done;
  }
  const [, alertType, choice] = match;

  let status: string | null = null;
  try {
    if (choice === "undo") await deps.undo(alertType);
    else status = describeEnd(await deps.snooze(alertType, choice === "off" ? null : Number(choice)));
  } catch (e) {
    console.error("saving failed:", (e as Error).name);
    await reply("That didn't work. Please tap again.", true);
    return done;
  }

  await reply(status ?? "Snooze removed");
  if (tap.message.text) { // missing when the message is too old for Telegram to include
    const text = tap.message.text.split(NOTE)[0];
    await deps.telegram("editMessageText", {
      chat_id: tap.message.chat.id,
      message_id: tap.message.message_id,
      text: status ? text + NOTE + status : text,
      entities: tap.message.entities, // keeps the bold text; the note is after all of them
      reply_markup: {
        inline_keyboard: status
          ? [[{ text: "Undo", callback_data: `snooze:${alertType}:undo` }]]
          : snoozeButtons(alertType),
      },
    });
  }
  return done;
}
