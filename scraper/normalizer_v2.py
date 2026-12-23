"""Adapt SmartGridSoft v2 API responses into the same 13-tuple that
``normalizer.py`` produces from the v1 API.

The point of this module is that ``storage.py``, ``charts.py``, the alert
engine and the Telegram message builders stay untouched: swapping the vendor
API is an import change in ``scraper.py``, not a rewrite.

Contract of the 13-tuple (positional, unpacked at scraper.py:2044):
    balance, current_month, prev_day, prev_month, monthly_consumption, today,
    daily_readings, prev_prev_month, last_sync, rate_card, grace_credit,
    portal_recharges, electrical_params

Source mapping (v1 endpoint -> v2 field), all verified against live responses:

===========================  =========================================
13-tuple slot                v2 source
===========================  =========================================
balance                      ResponseBreak.currentBalance
current_month                ResponseBreak.currentMonthDeduction*
prev_day                     ResponseBreak.previousDayDeduction*
prev_month                   ResponseBreak.previousMonthDeduction*
prev_prev_month              ResponseBreak.twoPreviousMonthDeduction*
monthly_consumption          ResponseBreak.previousMonthDeductionTotal,
                             twoPreviousMonthDeductionTotal,
                             monthDeductionTotal_3rd .. _6th
today                        ResponseBreak.currentDayDeduction*
daily_readings               ProfileDaily rows
last_sync                    ResponseBreak.date_Time
rate_card                    ResponseBreak.electricityChargesPerUnitS1/S2,
                             chargesPerDayFixed
grace_credit                 ResponseBreak.graceCredit
portal_recharges             Recharge rows
electrical_params            ResponseBreak.fwd*/currentAverage/*Voltage/
                             powerFactorAverage/frequency/sourceRunning
===========================  =========================================

Two vendor quirks are load-bearing here:

* **Billing is on apparent power (kVAh), not active power.** Verified against
  27 days of live data: ``previousDayDuductionEB / electricityChargesPerUnitS1``
  reproduces the day-over-day delta of ``apprantPowerConsumedEB`` to the whole
  unit, and clearly diverges from ``activePowerConsumedEB``. So the ``apprant*``
  fields are the ones that map to the v1 ``unit_s1`` / ``unit_s2`` readings.
* **The vendor misspells "Charges" as "Chrages"** on the ``current*`` deduction
  fields but not the ``previous*`` ones, and "Deduction" as "Duduction" in the
  ProfileDaily rows. ``_pick`` tries every spelling rather than guessing.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any

from normalizer import (
    _DEDUCTION_OUTPUT,
    IST,
    _diff,
    _month_label,
    _parse_decimal,
    _shift_month,
)

# Suffix variants per deduction slot, in the order the vendor spells them.
_DEDUCTION_SUFFIXES = (
    ("Total",),
    ("EB",),
    ("DG",),
    ("FixChrages", "FixCharges"),  # typo'd on current*, correct on previous*
)

# ``sourceRunning`` widened from EB/DG in v1 to four sources in v2. The first
# two strings are the exact literals ``_source_display()`` (scraper.py:1609)
# already keys off: "Full Load" hits its EB branch, anything else renders as
# ``DG (<text>)``. Solar/Wind therefore render as DG-ish until that helper
# learns about them — harmless here, since this meter reports source 0/1 only.
_SOURCE_RUNNING_LABEL = {
    "0": "Full Load",
    "1": "Generator",
    "2": "Solar",
    "3": "Wind",
}


def _first(rows: Any) -> dict | None:
    """v2 ``objResponse`` is a list for table endpoints and occasionally a bare
    dict; normalise both to a single row."""
    if not rows:
        return None
    if isinstance(rows, dict):
        return rows
    return rows[0] if rows else None


def _pick(row: dict, *names: str) -> Any:
    """First present, non-None value among ``names`` — covers the vendor's
    inconsistent spellings without silently defaulting to zero."""
    for name in names:
        if row.get(name) is not None:
            return row[name]
    return None


def _extract_deduction(row: dict | None, prefix: str) -> dict:
    """Map ``{prefix}Total/EB/DG/Fix*`` into the ``{total, eb, dg, fix_charge}``
    contract used by every downstream consumer."""
    out: dict[str, Decimal | None] = {k: None for k in _DEDUCTION_OUTPUT}
    if not row:
        return out
    for variants, dst_key in zip(_DEDUCTION_SUFFIXES, _DEDUCTION_OUTPUT):
        out[dst_key] = _parse_decimal(_pick(row, *(f"{prefix}{v}" for v in variants)))
    return out


def _parse_profile_date(row: dict) -> date | None:
    """Prefer ``profileDateInt`` (20260726) — it is unambiguous and sorts
    correctly. Fall back to ``meterDate`` (DD/MM/YY) if the int is absent."""
    raw = row.get("profileDateInt")
    if raw:
        try:
            return datetime.strptime(str(int(raw)), "%Y%m%d").date()
        except (ValueError, TypeError):
            pass
    md = row.get("meterDate")
    if isinstance(md, str) and md.strip():
        try:
            return datetime.strptime(md.strip(), "%d/%m/%y").date()
        except ValueError:
            return None
    return None


def _parse_iso_date(value: Any) -> date | None:
    """Parse the ISO-ish timestamps v2 uses (``2026-07-16T09:45:44.397``)."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return datetime.fromisoformat(value.strip()).date()
    except ValueError:
        return None


def extract_balance(meter: dict | None) -> Decimal | None:
    return _parse_decimal(meter.get("currentBalance")) if meter else None


def extract_last_sync(meter: dict | None) -> str | None:
    """Passed through as a raw string, matching the v1 contract."""
    return meter.get("date_Time") if meter else None


def extract_grace_credit(meter: dict | None) -> Decimal | None:
    """v1 returned ``"1500 INR"``; v2 returns a bare number. Strip the unit
    defensively so either shape works."""
    if not meter:
        return None
    raw = meter.get("graceCredit")
    if isinstance(raw, str):
        raw = raw.replace("INR", "").strip()
    return _parse_decimal(raw)


def extract_rate_card(meter: dict | None) -> dict:
    if not meter:
        return {"eb_rate": None, "dg_rate": None, "fix_charge": None}
    return {
        "eb_rate": _parse_decimal(meter.get("electricityChargesPerUnitS1")),
        "dg_rate": _parse_decimal(meter.get("electricityChargesPerUnitS2")),
        "fix_charge": _parse_decimal(meter.get("chargesPerDayFixed")),
    }


def extract_electrical_params(meter: dict | None) -> dict:
    """Live power snapshot + real-time source, from the same row as everything
    else — v1 needed two endpoints (BindElectricParameter + BindSourceRunning)."""
    out: dict[str, Any] = {
        "active_power_kw": None,
        "apparent_power_kva": None,
        "current_amp": None,
        "voltage_ln": None,
        "voltage_ll": None,
        "power_factor": None,
        "frequency_hz": None,
        "source": None,
    }
    if not meter:
        return out
    out["active_power_kw"] = _parse_decimal(meter.get("fwdActivePower"))
    out["apparent_power_kva"] = _parse_decimal(meter.get("fwdApparentPower"))
    out["current_amp"] = _parse_decimal(meter.get("currentAverage"))
    out["voltage_ln"] = _parse_decimal(meter.get("lineToNeutralAverageVoltage"))
    out["voltage_ll"] = _parse_decimal(meter.get("linetoLineAverageVoltage"))
    out["power_factor"] = _parse_decimal(meter.get("powerFactorAverage"))
    out["frequency_hz"] = _parse_decimal(meter.get("frequency"))
    raw = meter.get("sourceRunning")
    if raw is not None:
        # v1 sent strings, v2 sends ints — normalise before lookup.
        out["source"] = _SOURCE_RUNNING_LABEL.get(str(raw).strip())
    return out


def extract_portal_recharges(recharges: list | None) -> list[dict]:
    """Newest-first, matching the v1 contract. v2 returns the full recharge
    history rather than the portal's 'Last 10'."""
    out: list[dict] = []
    for row in recharges or []:
        amt = _parse_decimal(row.get("amount"))
        dt = _parse_iso_date(row.get("rechargeDate"))
        if amt is None or dt is None:
            continue
        out.append({
            "date": dt,
            "amount": amt,
            "type": (row.get("transactionType") or "").strip(),
        })
    out.sort(key=lambda r: r["date"], reverse=True)
    return out


def extract_daily_readings(profile_daily: list | None) -> list[dict]:
    """Merge ProfileDaily rows into the v1 daily-readings shape.

    **Consume semantics** are identical to v1: each row is an *opening*
    snapshot taken just after midnight, so ``reading[X]`` is the cumulative
    read at the START of day X and consume DURING day X is
    ``reading[X+1] - reading[X]``. The newest row has no next-day baseline, so
    its consume is None.

    Readings come from the ``apprant*`` (apparent, kVAh) fields because that is
    what the meter bills on — see the module docstring.
    """
    staged: dict[date, dict] = {}
    for row in profile_daily or []:
        d = _parse_profile_date(row)
        if d is None:
            continue
        staged[d] = {
            "date": d,
            "eb_reading": _parse_decimal(row.get("apprantPowerConsumedEB")),
            "dg_reading": _parse_decimal(row.get("apprantPowerConsumeDG")),
            "balance": _parse_decimal(row.get("balance")),
            # Active (kWh) series, carried alongside the apparent (kVAh) one
            # that billing uses. The difference between them is reactive
            # overhead — see scraper/power_factor.py. v1 had no equivalent.
            "eb_active_reading": _parse_decimal(row.get("activePowerConsumedEB")),
            "dg_active_reading": _parse_decimal(row.get("activePowerConsumedDG")),
        }
    # A row's previousDay* deductions describe the day before it.
    for row in profile_daily or []:
        d = _parse_profile_date(row)
        prev = staged.get(d - timedelta(days=1)) if d else None
        cost = _extract_deduction(row, "previousDayDuduction")
        # A zero/absent total means "not reported", not "spent nothing".
        if prev is not None and cost["total"]:
            prev["eb_cost"] = cost["eb"]
            prev["dg_cost"] = cost["dg"]
            prev["fix_charge_cost"] = cost["fix_charge"]
    ordered = sorted(staged.values(), key=lambda r: r["date"])
    out: list[dict] = []
    for i, row in enumerate(ordered):
        nxt = ordered[i + 1] if i + 1 < len(ordered) else None
        if nxt is None:
            eb_consume, dg_consume = None, None
            eb_active_consume, dg_active_consume = None, None
        else:
            eb_consume = _diff(nxt["eb_reading"], row["eb_reading"])
            dg_consume = _diff(nxt["dg_reading"], row["dg_reading"])
            eb_active_consume = _diff(nxt["eb_active_reading"], row["eb_active_reading"])
            dg_active_consume = _diff(nxt["dg_active_reading"], row["dg_active_reading"])
        out.append({
            "date": row["date"],
            "eb_reading": row["eb_reading"],
            "eb_consume": eb_consume,
            "dg_reading": row["dg_reading"],
            "dg_consume": dg_consume,
            "balance": row["balance"],
            "eb_active_reading": row["eb_active_reading"],
            "eb_active_consume": eb_active_consume,
            "dg_active_reading": row["dg_active_reading"],
            "dg_active_consume": dg_active_consume,
            "eb_cost": row.get("eb_cost"),
            "dg_cost": row.get("dg_cost"),
            "fix_charge_cost": row.get("fix_charge_cost"),
        })
    return out


# Month offset -> ResponseBreak field holding that month's total deduction.
# ``_Nth`` means N months back, confirmed by cross-checking the API's values
# against independently computed totals in `monthly_summaries`.
_MONTH_TOTAL_FIELDS = {
    1: "previousMonthDeductionTotal",
    2: "twoPreviousMonthDeductionTotal",
    3: "monthDeductionTotal_3rd",
    4: "monthDeductionTotal_4th",
    5: "monthDeductionTotal_5th",
    6: "monthDeductionTotal_6th",
}


def extract_monthly_consumption(
    meter: dict | None,
    now: datetime | None = None,
    historical: list[dict] | None = None,
) -> list[dict]:
    """Newest-first ``{"month": str, "amount": Decimal|None}``, excluding the
    current month and starting at the previous complete month.

    v2 covers all 6 months directly (and carries 11 in total), so unlike v1
    this does not depend on the ``monthly_summaries`` table. ``historical`` is
    still accepted and is used only to fill months the API returned as None,
    keeping the signature and fallback behaviour compatible with v1.
    """
    anchor = (now or datetime.now(IST)).date()
    by_label: dict[str, Decimal | None] = {}
    order: list[str] = []
    for offset in range(1, 7):
        label = _month_label(_shift_month(anchor, -offset))
        amount = None
        if meter:
            amount = _parse_decimal(meter.get(_MONTH_TOTAL_FIELDS[offset]))
        by_label[label] = amount
        order.append(label)

    for row in historical or []:
        label = row.get("month")
        if label in by_label and by_label[label] is None:
            by_label[label] = row.get("amount")

    return [{"month": label, "amount": by_label[label]} for label in order]


def normalize(
    responses: dict[str, Any],
    *,
    now: datetime | None = None,
    historical_months: list[dict] | None = None,
) -> tuple:
    """Transform fetched v2 API responses into the 13-tuple that
    ``scrape_meter_data()`` returns. Field order, types (Decimal / str / date /
    None) and list ordering match ``normalizer.normalize`` exactly.
    """
    meter = _first(responses.get("ResponseBreak"))
    profile_daily = responses.get("ProfileDaily")
    recharges = responses.get("Recharge")

    balance = extract_balance(meter)
    last_sync = extract_last_sync(meter)
    current_month = _extract_deduction(meter, "currentMonthDeduction")
    prev_day = _extract_deduction(meter, "previousDayDeduction")
    prev_month = _extract_deduction(meter, "previousMonthDeduction")
    prev_prev_month = _extract_deduction(meter, "twoPreviousMonthDeduction")
    today = _extract_deduction(meter, "currentDayDeduction")
    monthly_consumption = extract_monthly_consumption(
        meter, now=now, historical=historical_months
    )
    daily_readings = extract_daily_readings(profile_daily)
    rate_card = extract_rate_card(meter)
    grace_credit = extract_grace_credit(meter)
    portal_recharges = extract_portal_recharges(recharges)
    electrical_params = extract_electrical_params(meter)

    return (
        balance,
        current_month,
        prev_day,
        prev_month,
        monthly_consumption,
        today,
        daily_readings,
        prev_prev_month,
        last_sync,
        rate_card,
        grace_credit,
        portal_recharges,
        electrical_params,
    )
