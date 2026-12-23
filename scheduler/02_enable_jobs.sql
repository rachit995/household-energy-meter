-- Turns the clock on. Apply only after a test dispatch has worked and the
-- workflow on `main` no longer has a `schedule:` block, otherwise both clocks
-- run and every report arrives twice.
--
-- Times are UTC. Keep them in step with _CRON_CONFIGS in scraper/scraper.py,
-- which Sentry uses to report missed runs. Safe to re-run: a job with the
-- same name is replaced.

select cron.schedule('energy-snapshot',  '5,25,45 * * * *', $$select energy_monitor.dispatch('snapshot')$$);
select cron.schedule('energy-morning',   '0 1 * * *',       $$select energy_monitor.dispatch('morning')$$);   -- 06:30 IST
select cron.schedule('energy-afternoon', '0 12 * * *',      $$select energy_monitor.dispatch('afternoon')$$); -- 17:30 IST
select cron.schedule('energy-evening',   '30 16 * * *',     $$select energy_monitor.dispatch('evening')$$);   -- 22:00 IST

-- To turn it off:
--   select cron.unschedule(jobname) from cron.job where jobname like 'energy-%';
-- To see what GitHub answered (kept for 6 hours; 2xx is success, 401 means the
-- token expired):
--   select created, status_code, content from net._http_response order by created desc limit 10;
