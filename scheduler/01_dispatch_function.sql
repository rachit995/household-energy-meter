-- Lets a Supabase project start this repository's GitHub Actions workflow.
--
-- GitHub's own `schedule:` trigger is best-effort and drops or delays most
-- frequent runs. `workflow_dispatch` starts within seconds, so pg_cron keeps
-- the time and GitHub only runs the code.
--
-- Needs pg_cron, pg_net and Vault, plus one Vault secret named
-- `energy_github_token`: a fine-grained GitHub token limited to this
-- repository with Actions read/write. Add it in the Supabase dashboard; never
-- put it in this file. When it expires, every run stops.
--
-- Safe to re-run. It starts nothing until 02_enable_jobs.sql is applied.

create schema if not exists energy_monitor;
revoke all on schema energy_monitor from public;

create or replace function energy_monitor.dispatch(p_mode text)
returns bigint
language plpgsql
set search_path = ''
as $$
declare
  v_token text;
  v_today date := (now() at time zone 'Asia/Kolkata')::date;
  v_request_id bigint;
begin
  if p_mode is null or p_mode not in ('snapshot', 'morning', 'afternoon', 'evening') then
    raise exception 'unknown mode: %', p_mode;
  end if;

  select decrypted_secret into v_token
  from vault.decrypted_secrets
  where name = 'energy_github_token';
  if coalesce(v_token, '') = '' then
    raise exception 'Vault secret energy_github_token is missing';
  end if;

  select net.http_post(
    url := 'https://api.github.com/repos/rachit995/household-energy-meter/actions/workflows/scraper.yml/dispatches',
    headers := jsonb_build_object(
      'Authorization', 'Bearer ' || v_token,
      'Accept', 'application/vnd.github+json',
      'Content-Type', 'application/json',
      'User-Agent', 'energy-monitor-clock',
      'X-GitHub-Api-Version', '2022-11-28'
    ),
    body := jsonb_build_object(
      'ref', 'main',
      'inputs', jsonb_build_object(
        'mode', p_mode,
        'weekly', (p_mode = 'morning' and extract(isodow from v_today) = 1)::text,
        'monthly', (p_mode = 'morning' and extract(day from v_today) = 1)::text
      )
    ),
    timeout_milliseconds := 15000
  ) into v_request_id;

  return v_request_id;
end;
$$;

revoke all on function energy_monitor.dispatch(text) from public;
