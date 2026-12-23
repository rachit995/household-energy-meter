import postgres from "npm:postgres@3.4.7";
import { handle } from "./handler.ts";

const env = (name: string) => {
  const value = Deno.env.get(name);
  if (!value) throw new Error(`${name} is not set`);
  return value;
};

const token = env("ENERGY_TELEGRAM_BOT_TOKEN");
const sql = postgres(env("ENERGY_DB_URL"), { max: 1, prepare: false, idle_timeout: 20, connect_timeout: 10 });

const deps = {
  secret: env("ENERGY_WEBHOOK_SECRET"),
  chatId: env("ENERGY_TELEGRAM_CHAT_ID"),
  async snooze(alertType: string, minutes: number | null) {
    const [row] = await sql`
      insert into alert_snoozes (alert_type, snoozed_at, snoozed_until)
      values (${alertType}, now(), now() + ${minutes}::int * interval '1 minute')
      on conflict (alert_type) do update
        set snoozed_at = excluded.snoozed_at, snoozed_until = excluded.snoozed_until
      returning snoozed_until`;
    return row.snoozed_until as Date | null;
  },
  async undo(alertType: string) {
    await sql`delete from alert_snoozes where alert_type = ${alertType}`;
  },
  async telegram(method: string, body: unknown) {
    // Errors can hold the URL, and so the token: log the status or name only.
    try {
      const res = await fetch(`https://api.telegram.org/bot${token}/${method}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(10_000),
      });
      if (!res.ok) console.error(method, res.status);
      await res.body?.cancel();
    } catch (e) {
      console.error(method, (e as Error).name);
    }
  },
};

Deno.serve((req) => handle(req, deps));
