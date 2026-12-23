# Energy Monitor

A self-hosted energy meter monitoring system that reads a prepaid electricity meter via the vendor's mobile-app JSON API and sends reports via Telegram.

## Stack

| Component | Technology | Hosting |
|-----------|------------|---------|
| Scraper | Python + requests (undocumented vendor JSON API) | GitHub Actions |
| Clock | `pg_cron` starting the workflow | Supabase free tier |
| Notifications | Telegram Bot API | — |
| Error Monitoring | Sentry (cron monitors + exception capture) | Sentry free tier |
| Data Storage | Neon Postgres | Neon free tier |
| Python Deps | uv | Local / CI |

**Total cost: $0/month** — GitHub Actions free tier (unlimited for public repos) + Neon free tier + Supabase free tier.

## Reports

| Mode | Schedule | Content |
|------|----------|---------|
| Snapshot | Every 20 min (`:05,:25,:45`) | Saves instantaneous power + balance to `readings`; runs real-time alerts; no Telegram unless an alert fires |
| Morning | 6:30 AM IST daily | Balance, yesterday's deductions vs 7d avg & last week, current month, balance runway |
| Afternoon | 5:30 PM IST daily | Live power draw, DG/EB source, today's spend + projection, budget pace |
| Evening | 10:00 PM IST daily | Balance, today's deductions, coarse-bucket cost breakdown (baseline / major loads / other), balance runway, 14-day spend trend chart, 24h power profile chart |
| Weekly | Monday morning | Week total, highest/lowest day, WoW comparison, DG days |
| Monthly | 1st of month | Full month stats, weekday pattern, recharges, 6-month history |

## Alerts

**Daily alerts** (run during scheduled reports):

| Alert | Trigger | When |
|-------|---------|------|
| Rate Change | EB/DG/fix rate changes | Every run |
| Grace Period | Balance goes negative | Every run |
| Recharge Prediction | Balance < 7 days of spend | Every run |
| Budget | 50/75/90% of monthly budget | Every run (in message) |
| Consumption Spike | Today > 150% of 7-day avg | Evening |
| DG Usage | DG cost > 0 today | Evening |
| Fix Charge Anomaly | Fix charge > 120% of daily rate | Evening |
| Recharge Analysis | New recharge detected in portal | Evening |
| Spending Trend | Periodic trend check (days 7/14/21/28) | Evening |
| Partial Day Spike | Today's partial spend already exceeds yesterday | Afternoon |

**Real-time alerts** (run every 20-min snapshot — edge-triggered with cooldowns):

| Alert | Trigger | Cooldown |
|-------|---------|----------|
| Heavy Power Draw | Power crosses 3.5 kW | 1 hour |
| Sustained Load | Power ≥ 3.0 kW for 2+ hours | 4 hours |
| Night Anomaly | Power > 2.5 kW between 00:00–05:00 IST | 2 hours |
| Left On | One large appliance: power ≥ 1.5 kW for about 20 minutes | Every 2 hours while on; no reminders 00:00–06:00 IST |

Each real-time alert has snooze buttons (1, 4, 8 or 12 hours; Left On also has "until it's switched off"). A snooze covers that alert type only. When a timed snooze ends and power is still high, the alert is sent again.

Thresholds are derived from the household's appliance catalog (`scraper/appliances.py`) so each number has a narrative justification (e.g. "two major loads overlapping") rather than a magic constant. Update the catalog when appliances change and thresholds follow.

## Setup

### 1. Create a Neon Postgres Database

1. Sign up at [neon.tech](https://neon.tech) (free tier)
2. Create a new project
3. Copy the connection string (ends with `?sslmode=require`)

### 2. Create a Telegram Bot

1. Message [@BotFather](https://t.me/BotFather) on Telegram
2. Create a new bot and copy the token
3. Start a chat with your bot and get your chat ID via [@userinfobot](https://t.me/userinfobot)

### 3. Initialize the Database

```bash
uv sync                              # Install deps
cp .env.example .env                 # Fill in IDs + DATABASE_URL

uv run python migrations/migrate.py  # Create tables
```

### 4. Bootstrap the Site ID

The vendor's v2 API authenticates with your mobile-app username and password plus a `SMARTGRID_SITE_ID`. The site ID is static per society and only needs resolving once:

```bash
uv run python scripts/bootstrap_ids.py --society "<your society>"
```

Copy the `SMARTGRID_*` lines it prints into `.env` and into the GitHub secrets below, then add your app credentials as `SMARTGRID_USERNAME` and `SMARTGRID_PASSWORD`.

`SMARTGRID_UNIT_ID` and `SMARTGRID_METER_ID` are optional — the login response carries both. Add `--login` to the command above to print them anyway.

> **Upgrading from the v1 API?** The v2 host uses its own site numbering, so your existing `SMARTGRID_SITE_ID` will not authenticate. Re-run the bootstrap script to get the new value.

### 5. Configure GitHub Repository

Public repos have public Action logs. To avoid leaking identifying values, every secret below is stored as an **encrypted Secret** (auto-masked in logs) rather than a Variable (plaintext in logs).

Go to **Settings** > **Secrets and variables** > **Actions** and add these under **Secrets**:

| Secret | Value |
|--------|-------|
| `SMARTGRID_USERNAME` | Mobile-app username |
| `SMARTGRID_PASSWORD` | Mobile-app password |
| `SMARTGRID_SITE_ID` | Site ID from `bootstrap_ids.py` |
| `TELEGRAM_BOT_TOKEN` | Telegram bot token |
| `TELEGRAM_CHAT_ID` | Telegram chat ID |
| `DATABASE_URL` | Neon Postgres connection string |
| `SENTRY_DSN` | *(optional)* Sentry project DSN for private error monitoring + cron health |

### 6. Start Runs on Time

GitHub delays and drops frequent scheduled runs, so a Supabase project keeps the time and starts the workflow.

1. Create a fine-grained GitHub token limited to this repository, with **Actions: Read and write**. Note its expiry date: runs stop when it expires
2. In Supabase, enable `pg_cron` and `pg_net`, then add the token under **Vault** as `energy_github_token`
3. In the SQL editor, run `scheduler/01_dispatch_function.sql` (set your own repository in the URL)
4. Test with `select energy_monitor.dispatch('snapshot');` and check that a run appears in the **Actions** tab
5. Run `scheduler/02_enable_jobs.sql`

### 7. Snooze Buttons (optional)

Lets you snooze a power alert from Telegram. Uses the same Supabase project; needs the [Supabase CLI](https://supabase.com/docs/guides/local-development), logged in.

```bash
uv run python migrations/migrate.py
uv run python scripts/setup_snooze.py --project-ref <your-project-ref>
```

It creates a database role limited to one table, stores the function's secrets in Supabase, deploys the function and connects Telegram to it. `--off` disconnects Telegram.

### Start a Run by Hand

1. Go to **Actions** tab
2. Click **Energy Meter Scraper**
3. Click **Run workflow** and select a mode (morning/afternoon/evening)

## Local Development

```bash
uv sync                                      # Install deps
cp .env.example .env                         # Configure credentials + DATABASE_URL

uv run python migrations/migrate.py          # Create/update tables
uv run python scraper/scraper.py             # Morning report
uv run python scraper/scraper.py --afternoon # Afternoon check-in
uv run python scraper/scraper.py --evening   # Evening report (includes 24h power profile chart)
uv run python scraper/scraper.py --snapshot  # 20-min snapshot + edge-triggered alerts
uv run python scraper/scraper.py --weekly    # + Weekly report
uv run python scraper/scraper.py --monthly   # + Monthly report

uv run python scraper/test_messages.py       # Send all message types
```

## Project Structure

```
energy-monitor/
├── .github/workflows/
│   └── scraper.yml           # Started by scheduler/ or by hand
├── scheduler/                # SQL for the Supabase clock
├── supabase/functions/
│   └── telegram-snooze/      # Handles taps on the alert snooze buttons
├── migrations/
│   ├── 001_initial_schema.sql
│   ├── 002_readings_and_alert_state.sql
│   ├── 003_delete_bootstrap_rows.sql
│   └── migrate.py            # Run pending migrations against DATABASE_URL
├── scripts/
│   ├── bootstrap_ids.py      # One-shot: society name → v2 SITE_ID (+ optional login)
│   ├── setup_snooze.py       # Turns the snooze buttons on or off
│   └── probe_api.py          # Dump raw API responses for fixture capture
├── scraper/
│   ├── scraper.py            # Orchestrator + Telegram messages + alert engine
│   ├── api_client_v2.py      # Vendor v2 API client (JWT auth, 4 endpoints)
│   ├── normalizer_v2.py      # v2 API → internal contract adapter
│   ├── api_client.py         # v1 client (retired host, kept for reference)
│   ├── normalizer.py         # v1 adapter; supplies shared helpers to v2
│   ├── storage.py            # Postgres persistence layer
│   ├── charts.py             # Matplotlib chart/table image generators
│   ├── appliances.py         # Appliance catalog + derived alert thresholds
│   └── test_messages.py      # Live-integration harness for all message types
├── pyproject.toml            # Python project config (uv)
├── uv.lock
└── .python-version           # Python version pin (3.11)
```

## Data Storage

Data lives in Neon Postgres across 8 tables plus a migration tracker.

### `daily_readings`

One row per day. Meter readings, consumption, balance, and cost breakdown.

| Column | Type | Description |
|--------|------|-------------|
| `date` | DATE (PK) | Calendar date |
| `eb_reading` | NUMERIC(10,2) | EB cumulative meter reading (kWh) |
| `eb_consume` | NUMERIC(10,2) | EB consumption for the day (kWh) |
| `dg_reading` | NUMERIC(10,2) | DG cumulative meter reading (kWh) |
| `dg_consume` | NUMERIC(10,2) | DG consumption for the day (kWh) |
| `balance` | NUMERIC(10,2) | Account balance at last scrape (₹) |
| `eb_cost` | NUMERIC(10,2) | EB electricity cost for the day (₹) |
| `dg_cost` | NUMERIC(10,2) | DG electricity cost for the day (₹) |
| `fix_charge_cost` | NUMERIC(10,2) | Daily fixed charge (₹) |
| `updated_at` | TIMESTAMPTZ | Last write timestamp |

**Upsert rules**: meter readings use max-preserve (portal resets to 0 at midnight, never overwrite non-zero with lower value). Balance always updates to latest. Cost fields are replaced by the vendor's dated values for days that report a total.

### `monthly_summaries`

One row per completed month. Write-once; never overwritten.

### `recharges`

Unified recharge history with tolerance-based deduplication (±₹1). Portal-sourced entries shadow balance-jump detections within ±2 days.

### `portal_recharges`

Snapshot of the portal's "Last 10 Recharges" table. Full replace on each run.

### `rates`

Rate card history (EB rate, DG rate, daily fix charge). Append-only, only when rates change.

### `readings` (Phase 2)

Instantaneous snapshots — one row per 20-minute scrape. Columns include `recorded_at`, `active_power_kw`, `apparent_power_kva`, `current_amp`, `voltage_ln`/`voltage_ll`, `power_factor`, `frequency_hz`, `source`, and `balance`. Electrical parameters are NULL when the portal hasn't reported — stored as NULL rather than 0 (the alert engine skips NULL readings instead of treating them as "no draw"). Append-only. Indexed on `recorded_at DESC`.

### `alert_state` (Phase 2)

One row per alert type. Stores `last_fired_at` and a JSONB `context` (e.g., last-fired power level). Used by the edge-triggered alert engine to enforce per-type cooldowns across independent GHA runs.

### `alert_snoozes`

One row per snoozed alert type: `snoozed_at`, and `snoozed_until` (NULL means until it's switched off). Written by the `telegram-snooze` function, read by the alert engine.

### Migrations

New schema changes go into `migrations/NNN_description.sql`. Run `uv run python migrations/migrate.py` to apply pending migrations. Applied versions are tracked in the `schema_migrations` table.

## License

MIT
