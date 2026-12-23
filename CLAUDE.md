# Energy Monitor - Claude Code Guide

## Project Overview

This is an energy meter monitoring system that:
1. **Fetches** data from the SmartGridSoft prepaid-meter vendor's undocumented JSON API (reverse-engineered from their Android app; **v2 API requires a username/password login** — see "SmartGridSoft API" below)
2. **Snapshots** instantaneous power draw every 20 minutes (Phase 2)
3. **Notifies** via Telegram bot (morning, afternoon, evening, weekly, monthly reports)
4. **Alerts** on anomalies — daily (spikes, DG usage, rate changes, low balance) and real-time (heavy draw, sustained load, night anomalies)
5. **Stores** historical data in Neon Postgres
6. **Runs** on GitHub Actions (free for public repos), started on time by a Supabase `pg_cron` job

## Tech Stack

| Component | Technology | Hosting |
|-----------|------------|---------|
| Scraper | Python + requests (JSON API client) + Sentry | GitHub Actions |
| Clock | `pg_cron` + `pg_net` + Vault | Supabase free tier |
| Notifications | Telegram Bot API | — |
| Data Storage | Neon Postgres | Neon free tier |
| Python Deps | uv | Local / CI |

## Project Structure

```
energy-monitor/
├── .github/workflows/
│   └── scraper.yml             # workflow_dispatch only; started by scheduler/
├── scheduler/                  # SQL applied to Supabase, not to Neon
│   ├── 01_dispatch_function.sql # Function that starts the workflow
│   └── 02_enable_jobs.sql      # The four pg_cron jobs
├── supabase/functions/
│   └── telegram-snooze/        # Handles taps on the alert snooze buttons
├── migrations/
│   ├── 001_initial_schema.sql  # Schema definitions (numbered SQL files)
│   └── migrate.py              # Runs pending migrations against DATABASE_URL
├── scripts/
│   ├── bootstrap_ids.py        # One-shot: society name → v2 SITE_ID (+ optional login)
│   ├── backfill_v2.py          # Replay the v2 60-day window into Postgres (idempotent)
│   ├── setup_snooze.py         # Turns the snooze buttons on or off
│   ├── repair_monthly.py       # Rebuild wrong/missing monthly_summaries rows (backs up first)
│   └── probe_api.py            # Dump raw API responses to tests/fixtures/
├── scraper/
│   ├── scraper.py              # Main orchestrator + Telegram messages + alerts
│   ├── api_client_v2.py        # SmartGridSoft v2 API client (JWT auth, 4 endpoints) — ACTIVE
│   ├── normalizer_v2.py        # v2 API → 13-tuple adapter — ACTIVE
│   ├── api_client.py           # v1 client (retired host, kept for reference)
│   ├── normalizer.py           # v1 adapter; still supplies shared helpers to v2
│   ├── clock.py                # today_ist() — use instead of date.today()
│   ├── storage.py              # Postgres persistence layer (psycopg2)
│   ├── power_factor.py         # Reactive-overhead KPI (kVAh billed vs kWh used)
│   ├── charts.py               # Matplotlib chart/table image generators
│   └── test_messages.py        # Live-integration harness for all message types
├── tests/
│   ├── fixtures/               # Captured API responses (21 endpoints)
│   ├── golden/                 # Pinned Telegram message strings
│   ├── test_api_client.py
│   ├── test_normalizer.py
│   └── test_messages_golden.py
├── pyproject.toml              # Python project config (uv)
├── uv.lock                     # Python dependency lockfile
├── .python-version             # Python version pin (3.11)
└── .env.example                # Environment template
```

## SmartGridSoft API (v2)

Base: `https://sgsapi.krutigroup.in/api/v1` — reverse-engineered from
`com.SmartGridSoft.app` v1.0.8, a Capacitor/Ionic rewrite. The API surface lives in
the bundled Angular JS under `assets/public/`, **not** in the dex, so a Java
decompile finds nothing; grep the JS bundles instead. Checked again against
v1.0.19: same host and login, every endpoint below still present.

**Auth is mandatory** (this is the main break from v1). `POST Auth/CustomerLogin`
with `{userName, password, site_Id, deviceType:"APP"}` returns `token` +
`refreshtoken`; requests carry `Authorization: Bearer <token>`. On 401 the client
refreshes via `Auth/RefreshToken`, then falls back to a full re-login.

Every response uses one envelope: `{status, message, timestamp, generatedId, token,
refreshtoken, objResponse}`. `status` is 200 Success / 201 Duplicate / 400 Failure /
401 UnAuthorized / 404 NotFound / 500 Exception — note it is in the **body**, so a
200 HTTP status does not by itself mean success.

| Endpoint | Params | Rows | Purpose |
|----------|--------|------|---------|
| `MeterMaster/Get_tbl_ResponseBreak_By_Meter_Id` | `Meter_Id` | 1 | **192 fields.** Balance, live electrical params, day/month deductions, rate card, 11 months of history |
| `DataEntry/tbl_ProfileDailyGetBy_Meter_Id` | `Meter_Id` | ~60 | Daily log — midnight opening snapshots |
| `DataEntry/tbl_RechargeGetBy_Meter_Id` | `Meter_Id` | all | Full recharge history (v1 gave only the last 10) |
| `DataEntry/tbl_ForcefullDeductionGetBy_Meter_Id` | `Meter_Id` | all | Manual adjustments |
| `AdminPortal/tbl_SiteDetailsGetAll` | `IsActive` | 21 | Site list — **no auth** (used by the login screen) |

Added in v1.0.19, **not used by the scraper yet**:

| Endpoint | Params | Purpose |
|----------|--------|---------|
| `Billing/GetNewBillingReportByMeterId` | `meterId`, `month`, `year` | Itemised monthly bill as `{message, fileName, pdfBase64}` — no envelope. The PDF names the account holder: never commit one |
| `DataEntry/GetMeterArrerAmountByMeter_ID` | `Meter_Id` | Arrears |
| `Notification/GetAllByUnitAndSite` | `site_Id`, `unit_Id`, `cluster_Id` | Vendor's own low-balance and recharge notices |

`ICICI/*` (payments) and `Auth/GetLoginCredentials` change state or send
credentials: do not call them. `Accusleek/*` is for a different meter type.

Gotchas that are load-bearing in `normalizer_v2.py`:

- **Billing is on apparent power (kVAh), not active power.** `previousDayDuductionEB / electricityChargesPerUnitS1` reproduces the day-over-day delta of `apprantPowerConsumedEB` to the whole unit. Use the `apprant*` fields as meter readings.
- **Vendor typos are load-bearing**: `currentDayDeductionFixChrages` and `currentMonthDeductionFixChrages` are misspelled, but `previousDayDeductionFixCharges` is not. ProfileDaily uses `Duduction` and `apprantPowerConsumeDG` (no `d`). `normalizer_v2._pick` tries every spelling.
- `monthDeductionTotal_3rd` … `_11th` mean "N months back" (verified against `monthly_summaries`).
- `sourceRunning` widened to `0`=EB, `1`=DG, `2`=Solar, `3`=Wind, and is now an **int** (v1 sent strings).
- `date_Time` (last sync) has arrived both as `05-01-2030 09:21:27` and `5/1/2030 9:21:7`. `parse_last_sync` accepts either; if it returns None the stall alerts go silent.
- A `ProfileDaily` row dated X carries `previousDayDuduction*` for day **X-1**. Costs are stored from these dated rows, never from "yesterday" by the clock.
- One recharge entry holds at most 9,999, so 10,000 arrives as 9,999 + 1 on the same day. `combine_split_recharges` joins them for messages and charts; the tables keep the vendor's entries.
- `ProfileDaily` rows are midnight *opening* snapshots, same as v1's `CurrentMonthAllUnitView`: consume during day X is `reading[X+1] - reading[X]`.

⚠️ Some vendor endpoints return far more than the app displays, including fields
that are clearly not meant to be public. Treat every raw response as sensitive:
never commit a captured payload, and use only the fields the scraper needs.

## Reports & Snapshots

Times are kept from outside GitHub: a Supabase `pg_cron` job calls the workflow's `workflow_dispatch` at each time below (see `scheduler/`). GitHub's own `schedule:` trigger is not used because it delays and drops frequent runs. A change of time must be made in `scheduler/02_enable_jobs.sql` and `_CRON_CONFIGS` in `scraper.py` together. Runners use UTC, so take "today" from `clock.today_ist()`.

| Mode | Schedule | Content |
|------|----------|---------|
| Snapshot | Every 20 min (`:05,:25,:45`) | Saves instantaneous power draw + balance to `readings` table; runs edge-triggered alerts; no Telegram unless an alert fires |
| Morning | 6:30 AM IST daily | Balance, yesterday's deductions vs 7d avg & last week, current month, balance runway |
| Afternoon | 5:30 PM IST daily | Live power draw, DG/EB source, today's spend + projection, budget pace |
| Evening | 10:00 PM IST daily | Balance, today's deductions, balance runway, 14-day spend trend chart, **24h power profile chart** (Phase 2) |
| Weekly | Monday morning | Week total, highest/lowest day, WoW comparison, DG days |
| Monthly | 1st of month | Full month stats, weekday pattern, recharges, 6-month history |

## Alerts

**Daily alerts** (run during scheduled reports):

| Alert | Trigger | Frequency |
|-------|---------|-----------|
| Recharge Prediction | Balance < 7 days of spend | Every run |
| Grace Period | Balance goes negative | Every run |
| Consumption Spike | Today > 150% of 7-day avg | Evening |
| DG Usage | DG cost > 0 today | Evening |
| Rate Change | EB/DG/fix rate changes | Every run |
| Data Stale | Vendor's newest reported day > 2 days behind today | 12h cooldown |
| Fix Charge Anomaly | Fix charge > 120% of daily rate | Evening |
| Recharge Analysis | New recharge detected in portal | Evening |
| Budget | 50/75/90% of monthly budget | Morning + Evening |

**Real-time alerts** (Phase 2 — edge-triggered, run every snapshot):

| Alert | Trigger | Cooldown |
|-------|---------|----------|
| High Power Draw | Power crosses 3.5 kW from below | 1 hour |
| Sustained Load | Power ≥ 3.0 kW continuously for 2+ hours (≥ 5 of 6 samples valid) | 4 hours |
| Night Anomaly | Power > 2.5 kW between 00:00 and 05:00 IST | 2 hours |
| Left On | One large appliance: power ≥ 1.5 kW for about 20 minutes | Every 2 hours while on; no reminders 00:00–06:00 IST |

Each real-time alert has snooze buttons (1, 4, 8 or 12 hours; Left On also has "until it's switched off"). A snooze covers that alert type only. When a timed snooze ends and power is still high, the alert is sent again.

Taps go Telegram → `supabase/functions/telegram-snooze` → `alert_snoozes`. The function checks Telegram's secret header and the chat ID, and its database role (`snooze_writer`) can use that table only. `scripts/setup_snooze.py` sets it all up; re-run it after changing the bot token. The buttons are built in both `scraper.py` and `handler.ts`: change both together. While the webhook is set, `getUpdates` does not work for this bot.

Cooldowns are stored in `alert_state` table so re-firing is suppressed across independent GHA runs. Power thresholds live in `scraper/appliances.py`; cooldowns and timings are constants at the top of `scraper.py`'s Phase 2 section.

## Data Storage

Data lives in Neon Postgres. 8 tables plus a `schema_migrations` tracker.

### Tables

**Phase 1 (daily-level aggregates):**
- **`daily_readings`** (PK `date`) — meter readings, consumption, balance, cost breakdown per day. Carries **two energy series**: `eb_reading`/`dg_reading` are *apparent* (kVAh, what the meter bills on) and `eb_active_reading`/`dg_active_reading` are *active* (kWh, what's actually used). The ratio is power factor — see `power_factor.py`. Active columns are NULL for rows predating the v2 cutover.
- **`monthly_summaries`** (PK `month`) — write-once per completed month
- **`recharges`** (UNIQUE `(date, amount)`) — unified recharge history (balance-jump + portal-sourced), ±₹1 tolerance dedup
- **`portal_recharges`** — snapshot of portal's "Last 10 Recharges", full replace each run
- **`rates`** — rate card history, append-only on change

**Phase 2 (20-min high-frequency data):**
- **`readings`** (BIGSERIAL PK, indexed on `recorded_at DESC`) — one row per snapshot run with instantaneous power, voltage, current, PF, frequency, source, balance. NULL power values are preserved (not defaulted to 0).
- **`alert_state`** (PK `alert_type`) — last-fire timestamp + JSONB context per alert type; used by the edge-triggered alert engine to enforce cooldowns across stateless GHA runs.
- **`alert_snoozes`** (PK `alert_type`) — written by the `telegram-snooze` function, only read by the scraper. NULL `snoozed_until` = until power drops below the alert's limit.

### Integrity Rules (enforced in `storage.py`)

- `daily_readings`: max-preserve for all 4 meter fields (portal resets to 0 at midnight, never overwrite non-zero with lower value). Balance uses midnight-reset guard: existing balance is kept if the new value is NULL, 0, or < 10% of existing. Cost fields are replaced by the vendor's dated values (zeros included) for every day in the 60-day window that reports a total; other days are left alone.
- `monthly_summaries`: `ON CONFLICT DO NOTHING` on month — write-once.
- `recharges`: ±₹1 tolerance dedup, portal entries shadow balance-jump within ±2 days.
- `portal_recharges`: full replace in a single transaction (atomic DELETE + INSERTs).
- `rates`: SELECT-compare-INSERT (SERIAL PK — `ON CONFLICT DO NOTHING` would never fire).
- `readings`: append-only. Electrical params preserved as NULL when the portal hasn't reported (common — the alert engine treats NULL as "skip", not zero).
- `alert_state`: upsert by `alert_type`. JSONB context stored via `psycopg2.extras.Json()` wrapper. Truncate the table to force-re-enable all alerts.

### Migrations

New schema changes go into `migrations/NNN_description.sql`. Run `uv run python migrations/migrate.py` to apply pending migrations. Applied versions are tracked in `schema_migrations`.

## Environment Variables

### GitHub Secrets (PROD environment)

All identifying values go in **Secrets** (auto-masked in public action logs) — not Variables, which render as plaintext. This matters because the repo is public. The API itself has no auth; the three IDs below effectively identify a meter publicly on the vendor's server, but as secrets they at least stay out of action logs.

Runtime secrets:
- `SMARTGRID_USERNAME` / `SMARTGRID_PASSWORD` — mobile-app credentials; the v2 API returns 401 on every data endpoint without them
- `SMARTGRID_SITE_ID` — site identifier for the login call. **v2 uses its own site numbering**, so a `SITE_ID` carried over from v1 will not authenticate. Re-resolve it with `scripts/bootstrap_ids.py`
- `TELEGRAM_BOT_TOKEN`
- `TELEGRAM_CHAT_ID`
- `DATABASE_URL` — Neon Postgres connection string

Optional (the login response carries both; pin only if one account covers several units):
- `SMARTGRID_UNIT_ID` / `SMARTGRID_METER_ID`

The society name is **not** an environment variable and is never needed at
runtime — pass it once as a CLI flag to `scripts/bootstrap_ids.py --society` to
resolve `SMARTGRID_SITE_ID`, and it plays no further part.

### Optional (env vars or .env)

- `LOG_LEVEL` - Logging verbosity (default: INFO). Set to `DEBUG` locally to see balance/power values in logs; leave at INFO for CI since those values would land in public logs.
- `SENTRY_DSN` - Sentry project DSN for private error monitoring (leave empty to disable; free tier at sentry.io, 5K errors/month)
- `SENTRY_ENVIRONMENT` - Sentry environment tag (default: `production`)
- `MONTHLY_BUDGET` - Monthly budget for tracking (default: 8000)
- `SPIKE_THRESHOLD` - Consumption spike multiplier (default: 1.5)

## Local Development

```bash
uv sync --extra dev                          # Install runtime + test deps
cp .env.example .env                         # Configure IDs + DATABASE_URL + Telegram

# First-time only: resolve the v2 site_Id from the society name.
# Add --login to also print unit_Id / meter_Id.
uv run python scripts/bootstrap_ids.py --society "Your Society"

uv run python migrations/migrate.py          # Create/update tables
uv run python scraper/scraper.py             # Morning report
uv run python scraper/scraper.py --afternoon # Afternoon check-in
uv run python scraper/scraper.py --evening   # Evening report (includes 24h power profile chart)
uv run python scraper/scraper.py --snapshot  # 20-min snapshot + edge-triggered alert check
uv run python scraper/scraper.py --weekly    # + Weekly report
uv run python scraper/scraper.py --monthly   # + Monthly report

uv run python scraper/test_messages.py       # Send all message types
uv run pytest tests/ -v                      # Unit + contract + golden tests
```

## Troubleshooting

### Scraper fails
- Check GitHub Actions logs
- Verify credentials in GitHub secrets/variables, including `DATABASE_URL`
- Test locally with `uv run python scraper/scraper.py`

### Runs stop or arrive late
- In Supabase, `select created, status_code, content from net._http_response order by created desc limit 10;` shows GitHub's answers. 401 means the token in Vault (`energy_github_token`) expired: create a new one and update the secret
- `select * from cron.job_run_details order by start_time desc limit 10;` shows whether the jobs fired

### Telegram not sending
- Verify `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID` are set
- Ensure the bot has been started (send /start to it)

### Database errors
- Check Neon dashboard for project status (free tier suspends compute after 5 min idle; cold start adds ~1s)
- Verify `DATABASE_URL` ends with `?sslmode=require`
- Run `uv run python migrations/migrate.py` — it's idempotent and will apply any pending schema changes

### Data shows zero
- Portal resets values around midnight — morning run at 6:30 AM should have correct data
- Storage layer uses max-preserve on all meter fields, protecting against midnight resets
