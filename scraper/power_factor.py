"""Power-factor / reactive-overhead KPI.

The meter bills on **apparent** energy (kVAh) — ``perUnitSelectionS1 = 1`` — not
active energy (kWh). Every kVAh of reactive overhead is charged at the full
tariff, so a poor power factor is a direct, recurring cash cost rather than an
abstract efficiency metric.

    PF = active energy consumed / apparent energy billed
    overhead units = apparent - active
    overhead cost  = overhead units x tariff

On a typical residential supply with inductive loads the effective PF sits well
below unity, so a meaningful share of the electricity charge is reactive
overhead that a correction capacitor could recover.

Two traps this module is written to avoid:

* **The instantaneous reading lies.** ``readings.power_factor`` looks close to
  unity because snapshots mostly land at near-idle load, where PF is naturally
  excellent. Only energy-weighting over whole days reflects what is actually
  billed — and PF tends to be *worse* on high-load days, since the culprit is
  inductive motor load (compressors, air conditioning).
* **Daily PF is noisy.** Day-to-day values swing widely. Report it weekly or
  monthly; a single day is not decision-grade.

Rows lacking the active-energy series (anything predating the v2 API cutover)
are skipped rather than treated as zero.
"""
from __future__ import annotations

from decimal import Decimal

# Below this, reactive overhead is worth acting on. Indian residential supply is
# typically expected to hold ~0.95; 0.90 is a conservative floor that avoids
# firing on normal seasonal variation.
PF_ALERT_FLOOR = Decimal("0.90")

# Ignore windows with less than this much billed energy — short or sparse
# windows produce wild ratios that mean nothing.
MIN_APPARENT_KVAH = Decimal(20)

# Don't clutter reports with a recoverable-saving line worth less than this per
# year; below it the intervention isn't worth the reader's attention.
MATERIAL_ANNUAL_SAVING = Decimal(1000)

# Shortest window we'll extrapolate to a year from. Below roughly a month, the
# window's seasonal consumption rate dominates the projection.
MIN_DAYS_FOR_ANNUAL = 28


def _usable(row) -> bool:
    """A row contributes only if both series are present and the apparent
    figure is positive. Zero/negative apparent means a meter reset artefact."""
    ap = row.get("eb_consume")
    ac = row.get("eb_active_consume")
    return ap is not None and ac is not None and ap > 0


def compute_pf(daily_readings, start=None, end=None, eb_rate=None) -> dict | None:
    """Energy-weighted power factor over a date window.

    Weighted by construction: totals are summed first and divided once, so
    heavy days dominate — which is what determines the bill. Averaging
    per-day ratios would wrongly give a 5 kVAh day the same weight as a 50.

    Returns None when the window has too little usable data to be meaningful,
    so callers can omit the block entirely rather than print a spurious figure.
    """
    rows = [
        r for r in (daily_readings or [])
        if _usable(r)
        and (start is None or r["date"] >= start)
        and (end is None or r["date"] <= end)
    ]
    if not rows:
        return None

    apparent = sum((r["eb_consume"] for r in rows), Decimal(0))
    active = sum((r["eb_active_consume"] for r in rows), Decimal(0))
    if apparent < MIN_APPARENT_KVAH or active <= 0:
        return None

    pf = active / apparent
    overhead_units = apparent - active
    overhead_cost = overhead_units * Decimal(str(eb_rate)) if eb_rate else None

    return {
        "power_factor": pf,
        "apparent_kvah": apparent,
        "active_kwh": active,
        "overhead_units": overhead_units,
        "overhead_pct": (apparent / active - 1) * 100 if active else None,
        "overhead_cost": overhead_cost,
        "days": len(rows),
    }


def project_annual_saving(result, target_pf=Decimal("0.98")) -> Decimal | None:
    """Rupees per year recoverable by lifting PF to ``target_pf``.

    Deliberately not the full overhead: correction realistically reaches ~0.98,
    not unity, so quoting the whole gap would overstate the case. Returns None
    if PF is already at or above target.

    **Always pass the longest window available, not the report's window.**
    Annualising a short window extrapolates that window's consumption rate over
    a full year. A peak-summer week and a mild shoulder-season month can have
    near-identical PF yet project to wildly different rupees — the difference is
    season, not power factor. ``_build_power_factor_block`` therefore reports the
    window's PF and actual overhead, but sources this projection from all stored
    history.

    Even that is summer-weighted until a full year accumulates; the figure will
    tighten as history grows. Returns None below MIN_DAYS_FOR_ANNUAL rather
    than publishing a number a short window cannot support.
    """
    if not result or result.get("overhead_cost") is None:
        return None
    if result.get("days", 0) < MIN_DAYS_FOR_ANNUAL:
        return None
    pf = result["power_factor"]
    if pf >= target_pf:
        return None
    active = result["active_kwh"]
    days = result["days"] or 1
    # Apparent energy that would be billed at the target PF, vs today.
    saved_units = (active / pf) - (active / target_pf)
    per_unit = result["overhead_cost"] / result["overhead_units"]
    return saved_units * per_unit / days * Decimal(365)


def format_block(result, annual_saving=None) -> str | None:
    """Telegram block. Returns None when there is nothing worth showing."""
    if not result:
        return None
    pf = result["power_factor"]
    lines = [
        "⚙️ <b>Power Factor</b>",
        f"  PF: <b>{pf:.3f}</b> over {result['days']} days",
        f"  Billed {result['apparent_kvah']:.0f} kVAh for {result['active_kwh']:.0f} kWh used",
    ]
    if result.get("overhead_cost") is not None:
        lines.append(
            f"  Reactive overhead: ₹{result['overhead_cost']:.0f} "
            f"({result['overhead_pct']:.1f}%)"
        )
    # The recoverable annual figure is the decision-grade number, so show it
    # whenever it is material — not only once PF has degraded past the floor.
    # By then the money has been leaking for months.
    if annual_saving and annual_saving >= MATERIAL_ANNUAL_SAVING:
        prefix = "  ⚠️ " if pf < PF_ALERT_FLOOR else "  "
        lines.append(f"{prefix}PF correction could save ~₹{annual_saving:.0f}/yr")
    return "\n".join(lines)
