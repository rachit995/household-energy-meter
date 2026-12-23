"""Rebuild monthly_summaries rows that the v1 API outage left wrong or missing.

Two defects this repairs:

* **A month can inherit the previous month's figures.** ``save_monthly`` takes
  total/eb/dg/fix from the API's ``prev_month`` block but never verifies that
  block describes the month being written. The vendor does not always roll that
  block over on the 1st, so a month-start run can persist the wrong month's
  numbers — permanently, since the table is write-once. Tell-tale: fix_charge
  equals (daily fixed rate x days) for the WRONG number of days.
* **A month can be missing entirely** — if the run that would have written it
  fell inside a vendor outage window.

Per-day statistics (avg, highest/lowest, dg_days, weekday/weekend) are
recomputed from ``daily_readings``, which are verified-correct local data.
Month totals come from the live v2 API, which carries 11 months of history.
The two are cross-checked against each other before anything is written.

Existing rows are copied to ``monthly_summaries_backup`` first, so the
destructive DELETE is reversible.

Usage:
    uv run python scripts/repair_monthly.py --dry-run
    uv run python scripts/repair_monthly.py --apply 2026-05 2026-06
"""
from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scraper"))

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

from api_client_v2 import SmartGridClientV2
from clock import today_ist
from normalizer_v2 import normalize
from storage import _get_conn

from scraper import compute_monthly_stats

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger("repair-monthly")

BACKUP_TABLE = "monthly_summaries_backup"

# Offset (months back from today) -> ResponseBreak field prefix. Only offsets
# 1 and 2 carry the eb/dg/fix split; 3..11 are totals only, which is why this
# script only repairs the two most recent complete months.
_SPLIT_PREFIX = {1: "previousMonthDeduction", 2: "twoPreviousMonthDeduction"}
_FIX_SUFFIX = ("FixCharges", "FixChrages")


def _dec(v):
    return None if v is None else Decimal(str(v))


def _months_back(target: dt.date, anchor: dt.date) -> int:
    return (anchor.year - target.year) * 12 + (anchor.month - target.month)


def _shift_month_key(anchor: dt.date, offset: int) -> str:
    """``anchor`` shifted back ``offset`` months, as a ``YYYY-MM`` key."""
    total = anchor.year * 12 + (anchor.month - 1) - offset
    year, month0 = divmod(total, 12)
    return f"{year:04d}-{month0 + 1:02d}"


def api_month_block(snapshot: dict, offset: int) -> dict | None:
    prefix = _SPLIT_PREFIX.get(offset)
    if not prefix:
        return None
    fix = None
    for suf in _FIX_SUFFIX:
        if snapshot.get(prefix + suf) is not None:
            fix = snapshot[prefix + suf]
            break
    return {
        "total": _dec(snapshot.get(prefix + "Total")),
        "eb": _dec(snapshot.get(prefix + "EB")),
        "dg": _dec(snapshot.get(prefix + "DG")),
        "fix_charge": _dec(fix),
    }


def load_local_readings():
    """daily_readings in the shape _build_daily_spends expects."""
    conn = _get_conn()
    with conn, conn.cursor() as cur:
        cur.execute(
            "SELECT date, eb_reading, eb_consume, dg_reading, dg_consume, balance "
            "FROM daily_readings ORDER BY date"
        )
        return [
            {"date": r[0], "eb_reading": r[1], "eb_consume": r[2],
             "dg_reading": r[3], "dg_consume": r[4], "balance": r[5]}
            for r in cur.fetchall()
        ]


def existing_rows():
    conn = _get_conn()
    with conn, conn.cursor() as cur:
        cur.execute("SELECT month, total, eb, dg, fix_charge FROM monthly_summaries ORDER BY month")
        return {r[0]: r[1:] for r in cur.fetchall()}


def backup():
    conn = _get_conn()
    with conn, conn.cursor() as cur:
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {BACKUP_TABLE} "
            f"(LIKE monthly_summaries INCLUDING ALL, backed_up_at TIMESTAMPTZ DEFAULT now())"
        )
        cur.execute(f"DELETE FROM {BACKUP_TABLE}")
        cur.execute(
            f"INSERT INTO {BACKUP_TABLE} "
            f"SELECT *, now() FROM monthly_summaries"
        )
        n = cur.rowcount
    logger.info("Backed up %d monthly_summaries rows to %s", n, BACKUP_TABLE)


def write_month(month_key: str, stats: dict, block: dict) -> None:
    conn = _get_conn()
    with conn, conn.cursor() as cur:
        cur.execute("DELETE FROM monthly_summaries WHERE month = %s", (month_key,))
        cur.execute(
            """
            INSERT INTO monthly_summaries
                (month, total, eb, dg, fix_charge, avg_daily,
                 highest_date, highest_amount, lowest_date, lowest_amount,
                 dg_days, days_count, weekday_avg, weekend_avg)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            (
                month_key,
                float(block["total"]), float(block["eb"] or 0),
                float(block["dg"] or 0), float(block["fix_charge"] or 0),
                float(stats["avg"]),
                stats["highest"]["date"], float(stats["highest"]["spend"]),
                stats["lowest"]["date"], float(stats["lowest"]["spend"]),
                stats["dg_days"], stats["days_count"],
                float(stats.get("weekday_avg", 0)), float(stats.get("weekend_avg", 0)),
            ),
        )
    logger.info("Wrote monthly_summaries %s", month_key)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", nargs="*", metavar="YYYY-MM",
                    help="Months to rebuild. Required unless --dry-run.")
    args = ap.parse_args()
    if not args.dry_run and not args.apply:
        ap.error("pass --dry-run, or --apply with one or more YYYY-MM months")

    client = SmartGridClientV2(
        username=os.getenv("SMARTGRID_USERNAME", ""),
        password=os.getenv("SMARTGRID_PASSWORD", ""),
        site_id=os.getenv("SMARTGRID_SITE_ID", ""),
        meter_id=os.getenv("SMARTGRID_METER_ID") or None,
    )
    responses = client.fetch_all()
    client.close()
    snapshot = (responses.get("ResponseBreak") or [{}])[0]
    normalize(responses)  # validates the envelope end-to-end

    readings = load_local_readings()
    current = existing_rows()
    anchor = today_ist()
    # Default to the two most recent complete months — the only ones the API
    # carries an eb/dg/fix split for, so the only ones this can fully rebuild.
    targets = args.apply or [
        _shift_month_key(anchor, offset) for offset in sorted(_SPLIT_PREFIX, reverse=True)
    ]

    plan = []
    for key in targets:
        year, month = (int(x) for x in key.split("-"))
        offset = _months_back(dt.date(year, month, 1), anchor)
        block = api_month_block(snapshot, offset)
        if not block or block["total"] is None:
            logger.warning("%s is %d months back — no eb/dg/fix split available, skipping", key, offset)
            continue
        stats = compute_monthly_stats(readings, year, month)
        if not stats:
            logger.warning("%s has no local daily_readings to compute stats from, skipping", key)
            continue
        plan.append((key, stats, block))

    print("=" * 72)
    for key, stats, block in plan:
        have = current.get(key)
        print(f"{key}:")
        print(f"   currently : {('total=%s eb=%s dg=%s fix=%s' % have) if have else 'MISSING'}")
        print(f"   API says  : total={block['total']} eb={block['eb']} dg={block['dg']} fix={block['fix_charge']}")
        print(f"   local avg={stats['avg']:.2f} days={stats['days_count']} dg_days={stats['dg_days']} "
              f"high={stats['highest']['date']}/{stats['highest']['spend']} "
              f"low={stats['lowest']['date']}/{stats['lowest']['spend']}")
        # Cross-check: local per-day spends should roughly reconcile with the API total.
        local_sum = stats["avg"] * stats["days_count"]
        drift = abs(local_sum - block["total"]) / block["total"] * 100
        flag = "OK" if drift < 15 else "REVIEW"
        print(f"   cross-check: local~{local_sum:.0f} vs API {block['total']}  drift {drift:.1f}%  [{flag}]")
    print("=" * 72)

    if args.dry_run:
        print("\n--dry-run: nothing written.")
        return

    backup()
    for key, stats, block in plan:
        write_month(key, stats, block)

    print("\n--- monthly_summaries now ---")
    for k, v in existing_rows().items():
        print(f"   {k}  total={v[0]} eb={v[1]} dg={v[2]} fix={v[3]}")


if __name__ == "__main__":
    main()
