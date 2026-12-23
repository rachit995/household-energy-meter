-- Migration 005: Snoozes set from the buttons under Telegram power alerts.
--
-- One row per alert type, written by supabase/functions/telegram-snooze and
-- read by the alert checks. Kept apart from alert_state so that the function's
-- database role needs access to this table only.

CREATE TABLE IF NOT EXISTS alert_snoozes (
    alert_type    TEXT        PRIMARY KEY,              -- same names as alert_state.alert_type
    snoozed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    snoozed_until TIMESTAMPTZ                           -- NULL = until power drops below the alert's limit
);
