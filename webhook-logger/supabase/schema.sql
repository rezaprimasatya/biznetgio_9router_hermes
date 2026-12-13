-- Run once in the Supabase SQL editor (Project -> SQL Editor -> New query).
-- Mirrors the local SQLite schema; `id` is the local AUTOINCREMENT id, which is
-- monotonic and never reset, so the upsert on id is idempotent.
--
-- RLS is enabled with no policies: anon/authenticated clients cannot read the
-- data. The sync job uses the service_role key, which bypasses RLS.
-- To expose read-only analytics to a dashboard later, add an explicit policy.

create table if not exists public.webhook_events (
    id            bigint primary key,              -- local SQLite id (monotonic)
    ts            double precision not null,
    ts_hour       text not null,                   -- 'YYYY-MM-DD HH:00:00' local
    route         text not null,
    path          text not null,
    method        text not null,
    source_ip     text,
    delivery_id   text,
    event_type    text,
    content_type  text,
    payload_bytes bigint not null default 0,
    payload_hash  text,                            -- sha256 hex
    http_status   bigint,
    outcome       text not null,
    latency_ms    double precision,
    is_duplicate  bigint not null default 0,
    payload       text,
    synced_at     timestamptz not null default now()
);

create index if not exists idx_webhook_events_ts         on public.webhook_events (ts);
create index if not exists idx_webhook_events_route_hour on public.webhook_events (route, ts_hour);
create index if not exists idx_webhook_events_delivery   on public.webhook_events (delivery_id);
create index if not exists idx_webhook_events_outcome    on public.webhook_events (outcome);

alter table public.webhook_events enable row level security;

-- Same rollups as the local SQLite views, for analytics directly in Supabase.
create or replace view public.v_route_summary as
select route,
       count(*) as total,
       sum(case when outcome = 'accepted' then 1 else 0 end) as accepted,
       sum(case when outcome = 'accepted' then 0 else 1 end) as rejected,
       round(100.0 * sum(case when outcome = 'accepted' then 1 else 0 end) / count(*), 1) as accept_pct,
       round(avg(latency_ms)::numeric, 1) as avg_ms,
       round(max(latency_ms)::numeric, 1) as max_ms,
       sum(payload_bytes) as total_bytes,
       sum(is_duplicate) as duplicates,
       max(ts) as last_seen
from public.webhook_events
where route != '(non-webhook)'
group by route;

create or replace view public.v_hourly as
select ts_hour, route, outcome,
       count(*) as n,
       sum(payload_bytes) as bytes,
       round(avg(latency_ms)::numeric, 1) as avg_ms
from public.webhook_events
where route != '(non-webhook)'
group by ts_hour, route, outcome;

create or replace view public.v_rejections as
select route, http_status, outcome, count(*) as n,
       min(ts) as first_seen, max(ts) as last_seen
from public.webhook_events
where route != '(non-webhook)' and outcome != 'accepted'
group by route, http_status, outcome;

create or replace view public.v_top_probes as
select path, count(*) as n, min(ts) as first_seen, max(ts) as last_seen
from public.webhook_events
where route = '(non-webhook)'
group by path
order by n desc;
