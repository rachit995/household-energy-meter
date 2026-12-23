#!/usr/bin/env python3
"""Turn the snooze buttons on, or off again.

    uv run python scripts/setup_snooze.py --project-ref <supabase project>
    uv run python scripts/setup_snooze.py --off

Needs the Supabase CLI (logged in), migration 005, and DATABASE_URL,
TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID in .env. It

  1. creates a database role that can only touch alert_snoozes,
  2. stores the function's secrets in Supabase,
  3. deploys supabase/functions/telegram-snooze,
  4. tells Telegram to send button taps there.

Safe to re-run: each run makes a new password and webhook secret. No secret is
printed.
"""
import argparse
import os
import secrets
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import psycopg2
import requests
from dotenv import load_dotenv
from psycopg2 import sql

ROOT = Path(__file__).resolve().parent.parent
FUNCTION = "telegram-snooze"
ROLE = "snooze_writer"


def telegram(method, **params):
    url = f"https://api.telegram.org/bot{os.environ['TELEGRAM_BOT_TOKEN']}/{method}"
    try:
        resp = requests.post(url, json=params, timeout=15)
    except requests.RequestException as e:
        sys.exit(f"Telegram {method} failed: {type(e).__name__}")  # str(e) holds the token
    if not resp.ok:
        sys.exit(f"Telegram {method} failed: HTTP {resp.status_code}")
    return resp.json()["result"]


def supabase(*args):
    try:
        result = subprocess.run(["supabase", *args], cwd=ROOT, capture_output=True, text=True)
    except FileNotFoundError:
        sys.exit("The Supabase CLI is not installed")
    if result.returncode:
        sys.exit(f"supabase {args[0]} {args[1]} failed:\n{result.stderr.strip()}")


def create_role(password):
    """Create or update the restricted role and return its connection string."""
    with psycopg2.connect(os.environ["DATABASE_URL"], sslmode="require", connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.alert_snoozes')")
            if cur.fetchone()[0] is None:
                sys.exit("Run migrations/migrate.py first: alert_snoozes is missing")
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (ROLE,))
            verb = "ALTER" if cur.fetchone() else "CREATE"
            role = sql.Identifier(ROLE)
            cur.execute(sql.SQL(verb + " ROLE {} LOGIN PASSWORD {}").format(role, sql.Literal(password)))
            cur.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role))
            cur.execute(sql.SQL("GRANT SELECT, INSERT, UPDATE, DELETE ON alert_snoozes TO {}").format(role))
    url = urlsplit(os.environ["DATABASE_URL"])
    return f"postgresql://{ROLE}:{password}@{url.hostname}:{url.port or 5432}{url.path}?sslmode=verify-full"


def main():
    parser = argparse.ArgumentParser(description="Turn the Telegram snooze buttons on or off")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--project-ref", help="Supabase project to deploy to")
    group.add_argument("--off", action="store_true", help="stop sending button taps to Supabase")
    args = parser.parse_args()

    load_dotenv(ROOT / ".env")
    missing = [k for k in ("DATABASE_URL", "TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID") if not os.environ.get(k)]
    if missing:
        sys.exit(f"Missing in .env: {', '.join(missing)}")

    if args.off:
        telegram("deleteWebhook")
        print("Off. Button taps no longer reach Supabase.")
        return

    webhook_secret = secrets.token_urlsafe(32)
    db_url = create_role(secrets.token_urlsafe(32))
    print("1/4 Database role ready")

    with tempfile.NamedTemporaryFile("w", suffix=".env") as f:  # readable by this user only
        f.write(f"ENERGY_DB_URL={db_url}\n"
                f"ENERGY_WEBHOOK_SECRET={webhook_secret}\n"
                f"ENERGY_TELEGRAM_BOT_TOKEN={os.environ['TELEGRAM_BOT_TOKEN']}\n"
                f"ENERGY_TELEGRAM_CHAT_ID={os.environ['TELEGRAM_CHAT_ID']}\n")
        f.flush()
        supabase("secrets", "set", "--env-file", f.name, "--project-ref", args.project_ref)
    print("2/4 Secrets stored in Supabase")

    # Telegram can't send a Supabase login; the function checks its own secret.
    supabase("functions", "deploy", FUNCTION, "--no-verify-jwt", "--use-api", "--project-ref", args.project_ref)
    print("3/4 Function deployed")

    telegram("setWebhook", url=f"https://{args.project_ref}.supabase.co/functions/v1/{FUNCTION}",
             secret_token=webhook_secret, allowed_updates=["callback_query"], drop_pending_updates=True)
    print("4/4 Telegram connected. Snooze buttons are on.")


if __name__ == "__main__":
    main()
