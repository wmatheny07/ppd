-- Home Assistant "Morning Report" access to the analytics database.
-- The ha_report_reader login can read no tables. It can only run
-- ha_report.morning_health(), which returns one summary row per person.
-- The password is set separately and is kept only in Home Assistant's
-- /config/.ha_report_pgpass file. Safe to re-run.
--
-- marts tables are dropped and rebuilt by dbt, which would remove grants and
-- dependent views. A function with a text body survives that.

\set ON_ERROR_STOP on
begin;

do $$ begin
  if not exists (select 1 from pg_roles where rolname = 'ha_report_reader') then
    create role ha_report_reader login nosuperuser nocreatedb nocreaterole noinherit;
  end if;
end $$;
alter role ha_report_reader connection limit 3;
alter role ha_report_reader set default_transaction_read_only = on;
alter role ha_report_reader set statement_timeout = '10s';

create schema if not exists ha_report;
revoke all on schema ha_report from public;

drop function if exists ha_report.morning_health();
create function ha_report.morning_health()
returns table (
  person text,
  last_sleep date,          -- wake date of the latest sleep record
  slept_hours numeric,      -- last night, time asleep only (total_sleep includes time awake)
  slept_avg numeric,        -- prior 7 nights, needs at least 3
  hrv numeric,              -- last night, overnight average
  hrv_avg numeric,          -- prior 28 days, needs at least 7
  hrv_sd numeric,
  resting_hr numeric,       -- today's, or yesterday's if today's is not in yet
  resting_hr_avg numeric,   -- prior 28 days, needs at least 7
  steps numeric,            -- yesterday
  steps_avg numeric,        -- the 7 days before that, needs at least 3
  steps_final boolean,      -- false if the phone has not uploaded since midnight
  workouts text             -- yesterday, 10 minutes or longer
)
language sql stable security definer
set search_path = pg_catalog, pg_temp
as $fn$
  with d as (
    select (now() at time zone 'America/New_York')::date as today
  ), p as (
    select distinct s.person
    from marts.fct_step_count_summary s, d
    where s.record_date between d.today - 30 and d.today and s.person is not null
  ), sleep as (
    select m.person, m.record_date,
           (coalesce(m.rem, 0) + coalesce(m.core, 0) + coalesce(m.deep, 0) + coalesce(m.asleep, 0))::numeric as hours
    from marts.fct_sleep_metrics m, d
    where m.record_date between d.today - 30 and d.today
  ), hr as (
    select r.person, r.record_date::date as record_date, r.resting_heart_rate::numeric as bpm
    from marts.fct_resting_hr r, d
    where r.record_date::date between d.today - 30 and d.today
  ), latest_hr as (
    select distinct on (hr.person) hr.person, hr.record_date, hr.bpm
    from hr, d where hr.record_date >= d.today - 1
    order by hr.person, hr.record_date desc
  ), w as (
    select distinct f.person, f.workout_type, f.workout_start, round(f.duration_mins) as mins
    from marts.fct_workout_summary f, d
    where f.workout_start::date = d.today - 1 and f.duration_mins >= 10
  )
  select
    p.person,
    (select max(s.record_date) from sleep s where s.person = p.person and s.hours > 0),
    (select round(max(s.hours), 1) from sleep s where s.person = p.person and s.record_date = d.today and s.hours > 0),
    (select case when count(*) >= 3 then round(avg(s.hours), 1) end from sleep s
      where s.person = p.person and s.hours > 0 and s.record_date between d.today - 7 and d.today - 1),
    (select round(max(h.overnight_avg_hrv)) from marts.fct_hrv_daily h
      where h.person = p.person and h.record_date = d.today),
    (select case when count(h.overnight_avg_hrv) >= 7 then round(avg(h.overnight_avg_hrv)) end from marts.fct_hrv_daily h
      where h.person = p.person and h.record_date between d.today - 28 and d.today - 1),
    (select case when count(h.overnight_avg_hrv) >= 7 then round(stddev_samp(h.overnight_avg_hrv), 1) end from marts.fct_hrv_daily h
      where h.person = p.person and h.record_date between d.today - 28 and d.today - 1),
    (select round(l.bpm) from latest_hr l where l.person = p.person),
    (select case when count(*) >= 7 then round(avg(hr.bpm)) end from hr
      where hr.person = p.person and hr.record_date between d.today - 29 and d.today - 2),
    (select round(sum(s.step_count)::numeric) from marts.fct_step_count_summary s
      where s.person = p.person and s.record_date = d.today - 1),
    (select case when count(*) >= 3 then round(avg(s.step_count)::numeric) end from marts.fct_step_count_summary s
      where s.person = p.person and s.record_date between d.today - 8 and d.today - 2),
    exists (select 1 from marts.fct_step_count_summary s where s.person = p.person and s.record_date = d.today),
    (select string_agg(w.mins || ' minutes of ' || lower(w.workout_type), '; ' order by w.workout_start) from w where w.person = p.person)
  from p, d
  order by p.person desc
$fn$;

revoke all on function ha_report.morning_health() from public;
grant connect on database analytics to ha_report_reader;
grant usage on schema ha_report to ha_report_reader;
grant execute on function ha_report.morning_health() to ha_report_reader;

commit;
