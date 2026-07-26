-- Migration 004: Store the active-energy series alongside the apparent one.
--
-- The meter bills on APPARENT energy (kVAh) — `perUnitSelectionS1 = 1` — which
-- is what `eb_reading` / `dg_reading` already hold. The v1 API exposed only
-- that single series (`unit_s1` / `unit_s2`), so the gap between energy billed
-- and energy actually used was invisible.
--
-- The v2 API's ProfileDaily returns BOTH `apprantPowerConsumed*` (apparent,
-- billed) and `activePowerConsumed*` (active, consumed). Storing the active
-- series lets us derive an energy-weighted power factor per day:
--
--     PF = active_consume / eb_consume
--
-- On a residential supply with inductive loads this runs well below unity, so a
-- meaningful share of the bill is reactive-power overhead. The instantaneous
-- `power_factor` already captured in `readings` reads close to unity because it
-- is sampled at near-idle load, so it does NOT surface this.
--
-- Nullable with no default: rows predating the v2 cutover have no active-energy
-- figure, and 0 would read as "perfect inefficiency" rather than "unknown".

ALTER TABLE daily_readings ADD COLUMN IF NOT EXISTS eb_active_reading NUMERIC(10,2);
ALTER TABLE daily_readings ADD COLUMN IF NOT EXISTS eb_active_consume NUMERIC(10,2);
ALTER TABLE daily_readings ADD COLUMN IF NOT EXISTS dg_active_reading NUMERIC(10,2);
ALTER TABLE daily_readings ADD COLUMN IF NOT EXISTS dg_active_consume NUMERIC(10,2);
