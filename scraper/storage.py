"""
Historical data storage — Neon Postgres backend.

Function signatures and return shapes are preserved from the JSON era so
scraper.py and test_messages.py work unchanged.
"""

import logging
import os
from datetime import date, datetime, timedelta
from decimal import Decimal

import psycopg2
from psycopg2.extras import Json, RealDictCursor, execute_values

from clock import today_ist

logger = logging.getLogger(__name__)

_conn = None


def _get_conn():
    """Module-level lazy singleton. One connection per process."""
    global _conn
    if _conn is None or _conn.closed:
        database_url = os.environ.get("DATABASE_URL")
        if not database_url:
            raise RuntimeError("DATABASE_URL environment variable is not set")
        _conn = psycopg2.connect(
            database_url,
            sslmode="require",
            connect_timeout=10,
        )
    return _conn


def _to_iso(d):
    """Coerce date/datetime/str → ISO date string."""
    if d is None:
        return None
    if isinstance(d, (date, datetime)):
        return d.isoformat() if isinstance(d, date) and not isinstance(d, datetime) else d.date().isoformat()
    return str(d)


def _as_float(v):
    """Coerce Decimal/None/number → float or None."""
    if v is None:
        return None
    return float(v)


# -----------------------------------------------------------------------------
# Daily readings
# -----------------------------------------------------------------------------

def save_daily(daily_readings):
    """Upsert daily readings.

    Rules (enforced in the ON CONFLICT clause):
      - eb_reading, eb_consume, dg_reading, dg_consume: max-preserve.
        Portal resets these to 0 at midnight, so a fresh 0 must never clobber
        the real end-of-day value we captured earlier.
      - balance: updated to latest EXCEPT when the new value is NULL, or
        an exact 0 while the existing value is non-zero. Only these two
        specific cases are midnight-reset artefacts. We deliberately do
        NOT guard against "large drops" — a legitimate grace-period
        activation (e.g. 150 → -1500) or DG-heavy day (5000 → 100) must
        pass through, otherwise `check_grace_period` and the recharge
        runway alerts both misfire.
      - updated_at: set to now() on every upsert for audit/debug.
    """
    if not daily_readings:
        return

    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            for r in daily_readings:
                d = r["date"] if isinstance(r["date"], date) else datetime.strptime(r["date"], "%Y-%m-%d").date()
                cur.execute(
                    """
                    INSERT INTO daily_readings
                        (date, eb_reading, eb_consume, dg_reading, dg_consume, balance,
                         eb_active_reading, eb_active_consume,
                         dg_active_reading, dg_active_consume, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                    ON CONFLICT (date) DO UPDATE SET
                        eb_reading = CASE
                            WHEN daily_readings.eb_reading IS NULL THEN EXCLUDED.eb_reading
                            WHEN EXCLUDED.eb_reading IS NULL THEN daily_readings.eb_reading
                            ELSE GREATEST(daily_readings.eb_reading, EXCLUDED.eb_reading)
                        END,
                        eb_consume = CASE
                            WHEN daily_readings.eb_consume IS NULL THEN EXCLUDED.eb_consume
                            WHEN EXCLUDED.eb_consume IS NULL THEN daily_readings.eb_consume
                            ELSE GREATEST(daily_readings.eb_consume, EXCLUDED.eb_consume)
                        END,
                        dg_reading = CASE
                            WHEN daily_readings.dg_reading IS NULL THEN EXCLUDED.dg_reading
                            WHEN EXCLUDED.dg_reading IS NULL THEN daily_readings.dg_reading
                            ELSE GREATEST(daily_readings.dg_reading, EXCLUDED.dg_reading)
                        END,
                        dg_consume = CASE
                            WHEN daily_readings.dg_consume IS NULL THEN EXCLUDED.dg_consume
                            WHEN EXCLUDED.dg_consume IS NULL THEN daily_readings.dg_consume
                            ELSE GREATEST(daily_readings.dg_consume, EXCLUDED.dg_consume)
                        END,
                        -- Balance preserve rule: reject only the two
                        -- specific midnight-reset artefacts — NULL from
                        -- portal, or exact 0 while we have a non-zero
                        -- value stored. Large legitimate drops (grace
                        -- period, heavy DG day) must pass through.
                        balance = CASE
                            WHEN EXCLUDED.balance IS NULL THEN daily_readings.balance
                            WHEN EXCLUDED.balance = 0
                                 AND daily_readings.balance IS NOT NULL
                                 AND daily_readings.balance <> 0
                                THEN daily_readings.balance
                            ELSE EXCLUDED.balance
                        END,
                        -- Active-energy series: same max-preserve rule as the
                        -- apparent columns above, for the same reason (the
                        -- portal zeroes cumulative reads at midnight).
                        eb_active_reading = CASE
                            WHEN daily_readings.eb_active_reading IS NULL THEN EXCLUDED.eb_active_reading
                            WHEN EXCLUDED.eb_active_reading IS NULL THEN daily_readings.eb_active_reading
                            ELSE GREATEST(daily_readings.eb_active_reading, EXCLUDED.eb_active_reading)
                        END,
                        eb_active_consume = CASE
                            WHEN daily_readings.eb_active_consume IS NULL THEN EXCLUDED.eb_active_consume
                            WHEN EXCLUDED.eb_active_consume IS NULL THEN daily_readings.eb_active_consume
                            ELSE GREATEST(daily_readings.eb_active_consume, EXCLUDED.eb_active_consume)
                        END,
                        dg_active_reading = CASE
                            WHEN daily_readings.dg_active_reading IS NULL THEN EXCLUDED.dg_active_reading
                            WHEN EXCLUDED.dg_active_reading IS NULL THEN daily_readings.dg_active_reading
                            ELSE GREATEST(daily_readings.dg_active_reading, EXCLUDED.dg_active_reading)
                        END,
                        dg_active_consume = CASE
                            WHEN daily_readings.dg_active_consume IS NULL THEN EXCLUDED.dg_active_consume
                            WHEN EXCLUDED.dg_active_consume IS NULL THEN daily_readings.dg_active_consume
                            ELSE GREATEST(daily_readings.dg_active_consume, EXCLUDED.dg_active_consume)
                        END,
                        updated_at = now()
                    """,
                    (
                        d,
                        r.get("eb_reading"),
                        r.get("eb_consume"),
                        r.get("dg_reading"),
                        r.get("dg_consume"),
                        r.get("balance"),
                        r.get("eb_active_reading"),
                        r.get("eb_active_consume"),
                        r.get("dg_active_reading"),
                        r.get("dg_active_consume"),
                    ),
                )
    logger.info(f"Saved {len(daily_readings)} daily readings")


def save_daily_costs(daily_readings):
    """Store the vendor's dated cost split for each day that carries one.

    Days without a cost split are left alone. Where there is one it replaces
    what is stored, zeros included: a day with no DG use really cost 0, and
    keeping an older non-zero value would preserve a misfiled cost.
    """
    rows = [
        (r["date"], r.get("eb_cost"), r.get("dg_cost"), r.get("fix_charge_cost"))
        for r in daily_readings
        if r.get("eb_cost") is not None
    ]
    if not rows:
        return 0

    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            updated = execute_values(
                cur,
                """
                UPDATE daily_readings AS d SET
                    eb_cost = v.eb,
                    dg_cost = COALESCE(v.dg, d.dg_cost),
                    fix_charge_cost = COALESCE(v.fix, d.fix_charge_cost),
                    updated_at = now()
                FROM (VALUES %s) AS v (date, eb, dg, fix)
                WHERE d.date = v.date
                  AND (d.eb_cost, d.dg_cost, d.fix_charge_cost) IS DISTINCT FROM
                      (v.eb, COALESCE(v.dg, d.dg_cost), COALESCE(v.fix, d.fix_charge_cost))
                RETURNING d.date
                """,
                rows,
                template="(%s::date, %s::numeric(10,2), %s::numeric(10,2), %s::numeric(10,2))",
                page_size=len(rows),
                fetch=True,
            )
    logger.info(f"Daily costs: {len(updated)} of {len(rows)} days changed")
    return len(updated)


def load_daily_readings(year_month):
    """Load daily readings for a given month (e.g., '2026-03').
    Returns list of dicts with ISO string dates and float values, or None if no rows.
    """
    try:
        start = datetime.strptime(year_month + "-01", "%Y-%m-%d").date()
    except ValueError:
        return None

    # End = first day of next month
    if start.month == 12:
        end = start.replace(year=start.year + 1, month=1)
    else:
        end = start.replace(month=start.month + 1)

    conn = _get_conn()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT date, eb_reading, eb_consume, dg_reading, dg_consume,
                   balance, eb_cost, dg_cost, fix_charge_cost
            FROM daily_readings
            WHERE date >= %s AND date < %s
            ORDER BY date
            """,
            (start, end),
        )
        rows = cur.fetchall()

    if not rows:
        return None

    return [
        {
            "date": row["date"].isoformat(),
            "eb_reading": _as_float(row["eb_reading"]),
            "eb_consume": _as_float(row["eb_consume"]),
            "dg_reading": _as_float(row["dg_reading"]),
            "dg_consume": _as_float(row["dg_consume"]),
            "balance": _as_float(row["balance"]),
            "eb_cost": _as_float(row["eb_cost"]),
            "dg_cost": _as_float(row["dg_cost"]),
            "fix_charge_cost": _as_float(row["fix_charge_cost"]),
        }
        for row in rows
    ]


# -----------------------------------------------------------------------------
# Monthly summaries
# -----------------------------------------------------------------------------

# A month's API-reported total must land within this percentage of the total
# we computed locally from daily_readings, or we refuse to persist it.
MONTHLY_TOTAL_DRIFT_PCT = 20


def save_monthly(stats, prev_month_deductions):
    """Save monthly summary. Write-once per month.

    Guards against a vendor rollover lag. ``prev_month_deductions`` comes from
    the API's "previous month" block, but the vendor does not always roll that
    block over on the 1st. A month-start run can therefore receive the previous
    month's figures and persist them under the wrong month — permanently, since
    this table is write-once. This has happened in production.

    ``stats["total"]`` is computed independently from local ``daily_readings``,
    so it is a usable sanity check. If the two disagree by more than
    MONTHLY_TOTAL_DRIFT_PCT the API block is presumed to describe a different
    month and we refuse to write. A missing row is recoverable later
    (``scripts/repair_monthly.py``); a wrong row in a write-once table is not.
    """
    month_key = f"{stats['year']}-{stats['month']:02d}"
    pm = prev_month_deductions or {}

    api_total = pm.get("total")
    local_total = stats.get("total")
    if api_total and local_total and float(local_total) > 0:
        drift = abs(float(api_total) - float(local_total)) / float(local_total) * 100
        if drift > MONTHLY_TOTAL_DRIFT_PCT:
            logger.error(
                "REFUSING to save monthly summary for %s: API total %.2f differs from "
                "locally computed %.2f by %.1f%% (limit %d%%). The vendor's previous-month "
                "block likely has not rolled over yet. Re-run scripts/repair_monthly.py "
                "once it does.",
                month_key, float(api_total), float(local_total), drift, MONTHLY_TOTAL_DRIFT_PCT,
            )
            return

    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO monthly_summaries
                    (month, total, eb, dg, fix_charge, avg_daily,
                     highest_date, highest_amount, lowest_date, lowest_amount,
                     dg_days, days_count, weekday_avg, weekend_avg)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (month) DO NOTHING
                """,
                (
                    month_key,
                    float(pm.get("total") or stats["total"]),
                    float(pm.get("eb") or 0),
                    float(pm.get("dg") or 0),
                    float(pm.get("fix_charge") or 0),
                    float(stats["avg"]),
                    stats["highest"]["date"],
                    float(stats["highest"]["spend"]),
                    stats["lowest"]["date"],
                    float(stats["lowest"]["spend"]),
                    stats["dg_days"],
                    stats["days_count"],
                    float(stats.get("weekday_avg", 0)),
                    float(stats.get("weekend_avg", 0)),
                ),
            )
            if cur.rowcount:
                logger.info(f"Saved monthly summary for {month_key}")
            else:
                logger.info(f"Monthly summary already exists for {month_key}, skipping")


# -----------------------------------------------------------------------------
# Recharges (balance-jump + portal-sourced, unified table)
# -----------------------------------------------------------------------------

def save_recharge(recharge_date, amount, balance_before, balance_after):
    """Append a balance-jump recharge. ₹1 tolerance dedup, cross-match portal ±2 days."""
    if isinstance(recharge_date, str):
        d = datetime.strptime(recharge_date, "%Y-%m-%d").date()
    else:
        d = recharge_date
    amt = float(amount)

    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            # Exact-day dedup with ₹1 tolerance
            cur.execute(
                "SELECT 1 FROM recharges WHERE date = %s AND abs(amount - %s) < 1 LIMIT 1",
                (d, amt),
            )
            if cur.fetchone():
                logger.info(f"Recharge on {d} already recorded, skipping")
                return

            # Cross-match: skip if a portal recharge within ±2 days shadows
            # this balance jump.
            #
            # Note the ASYMMETRIC tolerance (`amount >= jump - 1`, not
            # `abs(diff) < 1`). This is intentional: balance-jump detection
            # is fuzzy (underestimates recharge amount when consumption
            # happens on the same day), while portal recharges are
            # authoritative. If a portal recharge of ₹5000 happened within
            # ±2 days of a detected balance jump of ₹4500, the jump is
            # almost certainly the same recharge minus some consumption.
            # A symmetric ±₹1 rule would create duplicate entries.
            cur.execute(
                """
                SELECT date, amount FROM recharges
                WHERE source = 'portal'
                  AND abs(date - %s) <= 2
                  AND amount >= %s - 1
                LIMIT 1
                """,
                (d, amt),
            )
            shadow = cur.fetchone()
            if shadow:
                logger.info(
                    f"Recharge on {d} (₹{amt:.0f}) shadowed by portal recharge on {shadow[0]} (₹{float(shadow[1]):.0f}), skipping"
                )
                return

            cur.execute(
                """
                INSERT INTO recharges (date, amount, balance_before, balance_after, source)
                VALUES (%s, %s, %s, %s, NULL)
                ON CONFLICT (date, amount) DO NOTHING
                """,
                (d, amt, float(balance_before), float(balance_after)),
            )
    logger.debug(f"Saved recharge: ₹{amt} on {d}")


def last_recharge_date():
    """Return the most recent recharge date in the unified ``recharges``
    table, or None if the table is empty. Used by callers that want to
    suppress advisory messaging right after a top-up (e.g., the Smart
    Recharge Advisor)."""
    conn = _get_conn()
    with conn.cursor() as cur:
        cur.execute("SELECT MAX(date) FROM recharges")
        row = cur.fetchone()
    if not row or row[0] is None:
        return None
    return row[0]


def claim_portal_recharge_notification(recharge):
    """Atomic single-run claim for sending a portal recharge notification.

    Concurrency context: GitHub Actions cron can fire snapshot workflows
    back-to-back (observed seconds apart after throttling catches up). Each
    run independently pulls ``BindRecharge``, detects the newest entry as
    ``new``, and would otherwise send duplicate Telegram messages + chart
    images. The previous design (save-after-send) left a 10-15s race window
    covering the two photo uploads.

    This helper races a single atomic INSERT with ``ON CONFLICT DO NOTHING``
    on the ``recharges`` table's ``UNIQUE (date, amount)`` constraint. The
    winner gets back the new row id and proceeds to send. Losers get None
    and skip the notification, still letting the rest of the merge/cleanup/
    save pipeline run idempotently.

    Takes the raw portal recharge dict (``{date, amount, type, ...}``). Date
    is normalized to a ``date`` object. Source is tagged ``'portal'`` to
    match the subsequent ``merge_portal_recharges_to_history`` path — which
    will see the row already present and skip it on its own run.
    """
    rdate = recharge["date"]
    if isinstance(rdate, str):
        rdate = datetime.strptime(rdate, "%Y-%m-%d").date()
    amount = float(recharge["amount"])

    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO recharges (date, amount, balance_before, balance_after, source)
                VALUES (%s, %s, NULL, NULL, 'portal')
                ON CONFLICT (date, amount) DO NOTHING
                RETURNING id
                """,
                (rdate, amount),
            )
            row = cur.fetchone()
    return row is not None


def merge_portal_recharges_to_history(portal_recharges):
    """Append portal recharges into the unified recharges table.
    ₹1 tolerance dedup. Sets source='portal', balance_before/after=NULL."""
    if not portal_recharges:
        logger.info("No portal recharges to merge")
        return

    conn = _get_conn()
    added = 0
    with conn:
        with conn.cursor() as cur:
            for r in portal_recharges:
                r_date = r["date"]
                if isinstance(r_date, str):
                    r_date = datetime.strptime(r_date, "%Y-%m-%d").date()
                r_amount = float(r["amount"])

                cur.execute(
                    """
                    INSERT INTO recharges (date, amount, balance_before, balance_after, source)
                    SELECT %s, %s, NULL, NULL, 'portal'
                    WHERE NOT EXISTS (
                        SELECT 1 FROM recharges
                        WHERE date = %s AND abs(amount - %s) < 1
                    )
                    ON CONFLICT (date, amount) DO NOTHING
                    """,
                    (r_date, r_amount, r_date, r_amount),
                )
                if cur.rowcount:
                    added += 1

    if added > 0:
        logger.info(f"Merged {added} portal recharges into recharges history")
    else:
        logger.info("No new portal recharges to merge")


def cleanup_duplicate_recharges():
    """Remove balance-jump recharges (source IS NULL) shadowed by a portal
    entry within ±2 days.

    Same asymmetric tolerance as save_recharge's cross-match: a portal
    recharge with amount >= (balance-jump - ₹1) shadows the jump. Portal
    is authoritative; balance-jump detection under-estimates when
    consumption occurs on the recharge day.
    """
    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                DELETE FROM recharges r
                WHERE r.source IS NULL
                  AND EXISTS (
                      SELECT 1 FROM recharges p
                      WHERE p.source = 'portal'
                        AND abs(p.date - r.date) <= 2
                        AND p.amount >= r.amount - 1
                  )
                """
            )
            removed = cur.rowcount
    if removed:
        logger.info(f"Cleaned up {removed} duplicate recharge(s)")
    else:
        logger.info("No duplicate recharges to clean up")


# -----------------------------------------------------------------------------
# Portal recharges (last-10 snapshot, full replace on each run)
# -----------------------------------------------------------------------------

def save_portal_recharges(recharges):
    """Full replace of portal_recharges table. Atomic DELETE + INSERTs."""
    today = today_ist()
    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM portal_recharges")
            for r in recharges:
                r_date = r["date"]
                if isinstance(r_date, str):
                    r_date = datetime.strptime(r_date, "%Y-%m-%d").date()
                cur.execute(
                    """
                    INSERT INTO portal_recharges (date, amount, type, last_updated)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (r_date, float(r["amount"]), r.get("type", ""), today),
                )
    logger.info(f"Saved {len(recharges)} portal recharges")


def load_portal_recharges():
    """Load stored portal recharges.

    Returns None when table is empty (first-run sentinel — prevents
    detect_new_recharges from flagging every row as new).
    Otherwise returns list of dicts with ISO string dates and float amounts.
    """
    conn = _get_conn()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT date, amount, type FROM portal_recharges ORDER BY date DESC")
        rows = cur.fetchall()

    if not rows:
        return None

    return [
        {
            "date": row["date"].isoformat(),
            "amount": float(row["amount"]),
            "type": row["type"] or "",
        }
        for row in rows
    ]


# -----------------------------------------------------------------------------
# Rates (append-only on change)
# -----------------------------------------------------------------------------

def save_rates(rates):
    """Append rate card entry only if rates differ from the latest stored row."""
    new_eb = float(rates.get("eb_rate") or 0)
    new_dg = float(rates.get("dg_rate") or 0)
    new_fix = float(rates.get("fix_charge") or 0)

    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT eb_rate, dg_rate, fix_charge FROM rates ORDER BY id DESC LIMIT 1"
            )
            last = cur.fetchone()
            if last:
                if (float(last[0]) == new_eb and
                        float(last[1]) == new_dg and
                        float(last[2]) == new_fix):
                    return  # No change

            cur.execute(
                """
                INSERT INTO rates (date, eb_rate, dg_rate, fix_charge)
                VALUES (%s, %s, %s, %s)
                """,
                (today_ist(), new_eb, new_dg, new_fix),
            )
    logger.debug(f"Saved rate change: eb={new_eb} dg={new_dg} fix={new_fix}")


def load_rates():
    """Return the latest rates as a dict, or None if the table is empty.
    Values are floats, compatible with Decimal(str(v)) in scraper.py."""
    conn = _get_conn()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            "SELECT date, eb_rate, dg_rate, fix_charge FROM rates ORDER BY id DESC LIMIT 1"
        )
        row = cur.fetchone()

    if not row:
        return None
    return {
        "date": row["date"].isoformat(),
        "eb_rate": float(row["eb_rate"]),
        "dg_rate": float(row["dg_rate"]),
        "fix_charge": float(row["fix_charge"]),
    }


# -----------------------------------------------------------------------------
# Pure functions (no I/O) — unchanged from JSON era
# -----------------------------------------------------------------------------

def detect_new_recharges(current, stored):
    """Find recharges in current that aren't in stored. Uses ±₹1 tolerance."""
    if stored is None:
        return []  # First run — don't treat all as new
    current_normalized = [
        {
            **r,
            "date": r["date"].isoformat() if isinstance(r["date"], date) else r["date"],
            "amount": float(r["amount"]),
        }
        for r in current
    ]
    new = []
    for r in current_normalized:
        already = any(
            s["date"] == r["date"] and abs(s["amount"] - r["amount"]) < 1
            for s in stored
        )
        if not already:
            new.append(r)
    return new


def extract_recharges(daily_readings):
    """Detect recharge events from daily readings (balance jumps up)."""
    readings = sorted(daily_readings, key=lambda r: r["date"])
    recharges = []

    for i in range(len(readings) - 1):
        curr = readings[i]
        nxt = readings[i + 1]
        if curr["balance"] is not None and nxt["balance"] is not None:
            diff = curr["balance"] - nxt["balance"]
            if diff < 0:  # Balance went up = recharge
                recharges.append({
                    "date": nxt["date"],
                    "amount": abs(diff),
                    "balance_before": nxt["balance"] - abs(diff),
                    "balance_after": nxt["balance"],
                })

    return recharges


_MONTH_NAMES_FOR_LABEL = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)


def load_historical_months(older_than_month, count=4):
    """Read the ``monthly_summaries`` table for months strictly older than
    ``older_than_month`` (format ``YYYY-MM``), newest-first, up to ``count``
    rows. Returns ``[{"month": "<Month-YYYY>", "amount": Decimal|None}, ...]``
    formatted for the monthly-consumption chart.

    Used by the API-era scraper to pad the ``monthly_consumption`` list from
    2 (prev + prev-prev, API-sourced) up to 6 months for the trend chart.
    """
    conn = _get_conn()
    with conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT month, total
                FROM monthly_summaries
                WHERE month < %s
                ORDER BY month DESC
                LIMIT %s
                """,
                (older_than_month, count),
            )
            rows = cur.fetchall()
    out = []
    for r in rows:
        year_str, month_str = r["month"].split("-")
        label = f"{_MONTH_NAMES_FOR_LABEL[int(month_str) - 1]}-{year_str}"
        out.append({"month": label, "amount": r["total"]})
    return out


# =============================================================================
# Phase 2: High-frequency readings + edge-triggered alert cooldowns
# =============================================================================
#
# The functions below support 10-minute snapshot polling. Each snapshot writes
# one row to `readings` with the live electrical parameters and balance. The
# alert engine reads recent rows to detect edges (false→true transitions) and
# records cooldowns in `alert_state` to avoid re-firing alerts while a
# condition persists.
#
# See migrations/002_readings_and_alert_state.sql for table definitions.


def save_reading(recorded_at, last_sync, last_sync_raw, electrical_params, balance):
    """Insert one row into `readings`.

    Every field is persisted as-is — including NULLs. Electrical parameters
    are NULL when the portal hasn't reported them (common); the alert engine
    must skip NULL readings, not treat them as 0.

    Args:
        recorded_at: timezone-aware datetime, scrape wall-clock time.
        last_sync: parsed datetime of portal's meter-sync time, or None if
                   unparseable (raw value still saved in last_sync_raw).
        last_sync_raw: original portal string (e.g., "16-04-2026 09:21:27"),
                       kept for debugging format drift.
        electrical_params: dict returned by scrape_electrical_params() with
                           keys: active_power_kw, apparent_power_kva,
                           current_amp, voltage_ln, voltage_ll, power_factor,
                           frequency_hz, source. Any value may be None.
        balance: Decimal/float/None — account balance at scrape time.
    """
    ep = electrical_params or {}
    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO readings (
                    recorded_at, last_sync, last_sync_raw,
                    active_power_kw, apparent_power_kva, current_amp,
                    voltage_ln, voltage_ll, power_factor, frequency_hz,
                    source, balance
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    recorded_at,
                    last_sync,
                    last_sync_raw,
                    ep.get("active_power_kw"),
                    ep.get("apparent_power_kva"),
                    ep.get("current_amp"),
                    ep.get("voltage_ln"),
                    ep.get("voltage_ll"),
                    ep.get("power_factor"),
                    ep.get("frequency_hz"),
                    ep.get("source"),
                    balance,
                ),
            )
    # Balance + power values are private; emit at DEBUG so they never leak
    # into public GitHub Actions logs.
    logger.debug(f"Saved reading @ {recorded_at.isoformat()} (power={ep.get('active_power_kw')}kW, balance={balance})")
    logger.info("Saved reading")


def load_readings(start, end):
    """Fetch readings in [start, end) ordered by recorded_at ASC.

    Used by:
      - Evening report's 24h power-profile chart
      - Sustained-load alert check (last 2h window)

    Returns:
        list of dicts with keys matching readings columns. Decimal/date values
        are returned as-is (caller decides whether to coerce to float/str).
        Empty list when no rows match.
    """
    conn = _get_conn()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT id, recorded_at, last_sync, active_power_kw, apparent_power_kva,
                   current_amp, voltage_ln, voltage_ll, power_factor, frequency_hz,
                   source, balance
            FROM readings
            WHERE recorded_at >= %s AND recorded_at < %s
            ORDER BY recorded_at ASC
            """,
            (start, end),
        )
        return [dict(r) for r in cur.fetchall()]


def load_previous_reading(before_ts, max_age=timedelta(minutes=25)):
    """Return the most recent reading strictly before `before_ts`,
    but only if it is within `max_age` of `before_ts`. Returns None
    otherwise.

    The max_age guard is critical for edge detection: if the previous
    reading is too old (e.g., GHA cron skipped a run, or DB was down
    briefly), we should NOT treat the current reading as a continuation
    of that stale sample. Instead we treat it as a fresh edge — better
    to potentially re-fire an alert than to silently suppress after a
    data gap.

    Args:
        before_ts: timezone-aware datetime — we want readings strictly
                   earlier than this.
        max_age: timedelta — max gap allowed. Default 25 min tolerates
                 one missed 10-min cron slot plus GitHub Actions'
                 well-documented 5-15 min schedule-trigger jitter.

    Returns:
        dict (same shape as load_readings rows), or None.
    """
    conn = _get_conn()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT id, recorded_at, last_sync, active_power_kw, apparent_power_kva,
                   current_amp, voltage_ln, voltage_ll, power_factor, frequency_hz,
                   source, balance
            FROM readings
            WHERE recorded_at < %s
              AND recorded_at >= %s
            ORDER BY recorded_at DESC
            LIMIT 1
            """,
            (before_ts, before_ts - max_age),
        )
        row = cur.fetchone()
    return dict(row) if row else None


def get_alert_state(alert_type):
    """Return the last-fire record for an alert type, or None.

    Args:
        alert_type: one of 'high_power', 'sustained_load', 'night_anomaly'.

    Returns:
        dict with keys `last_fired_at` (datetime) and `context` (dict or
        None), or None if this alert has never fired.
    """
    conn = _get_conn()
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            "SELECT alert_type, last_fired_at, context FROM alert_state WHERE alert_type = %s",
            (alert_type,),
        )
        row = cur.fetchone()
    return dict(row) if row else None


def get_alert_snooze(alert_type):
    """Return {snoozed_at, snoozed_until} for an alert type, or None.

    A NULL ``snoozed_until`` means "until it's switched off".
    """
    conn = _get_conn()
    with conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                "SELECT snoozed_at, snoozed_until FROM alert_snoozes WHERE alert_type = %s",
                (alert_type,),
            )
            row = cur.fetchone()
    return dict(row) if row else None


def set_alert_state(alert_type, fired_at, context=None):
    """Upsert the last-fire record for an alert type.

    The JSONB column requires psycopg2's Json adapter — passing a raw dict
    would raise 'can't adapt type dict'. We wrap here so callers don't
    need to know.

    Args:
        alert_type: one of 'high_power', 'sustained_load', 'night_anomaly'.
        fired_at: timezone-aware datetime when the alert fired.
        context: optional dict of metadata (e.g., {'power_kw': 3.1}). Stored
                 as JSONB. None stores SQL NULL.
    """
    json_context = Json(context) if context is not None else None
    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO alert_state (alert_type, last_fired_at, context)
                VALUES (%s, %s, %s)
                ON CONFLICT (alert_type) DO UPDATE SET
                    last_fired_at = EXCLUDED.last_fired_at,
                    context       = EXCLUDED.context
                """,
                (alert_type, fired_at, json_context),
            )
    # Context contains power/balance values — emit at DEBUG only.
    logger.debug(f"alert_state[{alert_type}] fired @ {fired_at.isoformat()} context={context}")


def clear_alert_state(alert_type):
    """Remove the last-fire record for an alert type. Used when an
    edge-triggered condition clears (e.g., sync_stuck resumes) so the
    next occurrence fires a fresh first-alert instead of continuing
    the exponential backoff."""
    conn = _get_conn()
    with conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM alert_state WHERE alert_type = %s", (alert_type,))
    logger.info(f"alert_state[{alert_type}] cleared")
