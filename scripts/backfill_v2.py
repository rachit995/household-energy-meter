"""Backfill daily_readings and per-day costs from the v2 API.

Why this exists: the v1 API stopped advancing on 2026-06-30 but kept serving
*stale June data* rather than failing, so the scraper ran for 26 days
re-writing June rows while July never landed. ``daily_readings`` froze at
2026-06-30 and the 20-min ``readings`` rows went all-NULL.

v2's ``ProfileDaily`` returns 60 days, which covers the whole gap. This script
replays that window into Postgres:

  1. ``save_daily``      — readings + balance for every day in the window
  2. ``save_daily_costs``— exact per-day cost split (see attribution note below)
  3. recharges           — balance-jump detection + portal reconciliation

**Date attribution**: a ProfileDaily row is a midnight opening snapshot, so the
row dated X carries ``previousDayDuduction*`` for day **X-1**. Verified against
``ResponseBreak.previousDayDeductionTotal``. Getting this off by one would
silently shift every cost by a day, so it is asserted below.

Safe to re-run. ``save_daily`` max-preserves readings and ``save_daily_costs``
never overwrites a non-zero cost with zero/NULL, so replaying is idempotent.

Usage:
    uv run python scripts/backfill_v2.py --dry-run   # report only, writes nothing
    uv run python scripts/backfill_v2.py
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
from normalizer_v2 import normalize
from storage import (
    _get_conn,
    cleanup_duplicate_recharges,
    extract_recharges,
    merge_portal_recharges_to_history,
    save_daily,
    save_daily_costs,
    save_portal_recharges,
    save_recharge,
)

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger("backfill")

# ProfileDaily deduction fields -> (vendor spelling, our column meaning).
# "Duduction" is the vendor's typo and is load-bearing.
_DED_EB = "previousDayDuductionEB"
_DED_DG = "previousDayDuductionDG"
_DED_FIX = "previousDayDuductionFixCharges"
_DED_TOTAL = "previousDayDuductionTotal"


def _dec(v):
    return None if v is None else Decimal(str(v))


def _profile_date(row) -> dt.date | None:
    raw = row.get("profileDateInt")
    if not raw:
        return None
    try:
        return dt.datetime.strptime(str(int(raw)), "%Y%m%d").date()
    except (ValueError, TypeError):
        return None


def build_cost_rows(profile_daily):
    """Map ProfileDaily rows to (date, eb, dg, fix) for the day they describe.

    Row X reports the deductions for day X-1, so the cost is attributed to
    ``date(X) - 1 day``. Rows with a zero/absent total are skipped: the vendor
    only began populating these fields at the v2 cutover (2026-06-30), and a
    zero there means "not reported", not "spent nothing".
    """
    out = []
    for row in profile_daily or []:
        d = _profile_date(row)
        if d is None:
            continue
        total = row.get(_DED_TOTAL)
        if not total:
            continue
        out.append({
            "date": d - dt.timedelta(days=1),
            "eb": _dec(row.get(_DED_EB)),
            "dg": _dec(row.get(_DED_DG)),
            "fix": _dec(row.get(_DED_FIX)),
            "total": _dec(total),
        })
    return out


def assert_attribution(profile_daily, meter_snapshot):
    """Guard the off-by-one: the newest ProfileDaily row must agree with
    ResponseBreak's previousDayDeductionTotal, which describes yesterday."""
    if not profile_daily or not meter_snapshot:
        return
    newest = max(profile_daily, key=lambda r: r.get("profileDateInt") or 0)
    live = meter_snapshot.get("previousDayDeductionTotal")
    row = newest.get(_DED_TOTAL)
    if live is None or row is None:
        return
    if abs(Decimal(str(live)) - Decimal(str(row))) > Decimal("0.01"):
        raise SystemExit(
            f"Attribution check FAILED: newest ProfileDaily {_DED_TOTAL}={row} "
            f"but ResponseBreak.previousDayDeductionTotal={live}. "
            "Refusing to backfill with an uncertain date mapping."
        )
    logger.info("Attribution check passed (newest row %s == live previous-day %s)", row, live)


def db_state():
    conn = _get_conn()
    with conn, conn.cursor() as cur:
        cur.execute("SELECT date, eb_cost FROM daily_readings")
        rows = cur.fetchall()
    return {r[0]: r[1] for r in rows}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="Report only; write nothing.")
    args = ap.parse_args()

    client = SmartGridClientV2(
        username=os.getenv("SMARTGRID_USERNAME", ""),
        password=os.getenv("SMARTGRID_PASSWORD", ""),
        site_id=os.getenv("SMARTGRID_SITE_ID", ""),
        meter_id=os.getenv("SMARTGRID_METER_ID") or None,
        unit_id=os.getenv("SMARTGRID_UNIT_ID") or None,
    )
    responses = client.fetch_all()
    client.close()

    profile_daily = responses.get("ProfileDaily") or []
    snapshot = (responses.get("ResponseBreak") or [{}])[0]
    assert_attribution(profile_daily, snapshot)

    tup = normalize(responses)
    daily_readings, portal_recharges = tup[6], tup[11]
    cost_rows = build_cost_rows(profile_daily)

    before = db_state()
    api_days = {r["date"] for r in daily_readings}
    new_days = sorted(api_days - set(before))
    overlap = sorted(api_days & set(before))
    cost_new = [c for c in cost_rows if before.get(c["date"]) is None]

    print("=" * 64)
    print(f"API window        : {min(api_days)} .. {max(api_days)}  ({len(api_days)} days)")
    print(f"Already in DB     : {len(overlap)} days (upsert is a no-op where values match)")
    print(f"NEW rows to insert: {len(new_days)}"
          + (f"  {new_days[0]} .. {new_days[-1]}" if new_days else ""))
    print(f"Cost rows to write: {len(cost_rows)} total, {len(cost_new)} for days lacking eb_cost")
    print(f"Portal recharges  : {len(portal_recharges)}")
    print("=" * 64)

    if args.dry_run:
        print("\n--dry-run: nothing written.")
        for c in cost_rows[:5]:
            print(f"   would set {c['date']}  eb={c['eb']} dg={c['dg']} fix={c['fix']} (total {c['total']})")
        return

    save_daily(daily_readings)

    written = 0
    for c in cost_rows:
        if save_daily_costs(c["date"], c["eb"], c["dg"], c["fix"]):
            written += 1
    logger.info("Wrote cost breakdown for %d/%d days", written, len(cost_rows))

    # Order matters: portal entries are authoritative and must land BEFORE
    # balance-jump detection, otherwise save_recharge's ±2-day shadow check
    # has nothing to match against and inserts a duplicate for each portal
    # recharge. cleanup_duplicate_recharges() is the belt-and-braces pass the
    # main scraper flow also runs.
    if portal_recharges:
        save_portal_recharges(portal_recharges)
        merge_portal_recharges_to_history(portal_recharges)
    for r in extract_recharges(daily_readings):
        save_recharge(r["date"], r["amount"], r["balance_before"], r["balance_after"])
    cleanup_duplicate_recharges()

    after = db_state()
    print(f"\ndaily_readings: {len(before)} -> {len(after)} rows (+{len(after) - len(before)})")


if __name__ == "__main__":
    main()
