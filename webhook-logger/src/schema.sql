-- Kept byte-for-byte compatible with the Python logger / live VPS database.
CREATE TABLE IF NOT EXISTS webhook_events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    ts            REAL    NOT NULL,
    ts_hour       TEXT    NOT NULL,              -- 'YYYY-MM-DD HH:00:00' local, for fast GROUP BY
    route         TEXT    NOT NULL,              -- 'github'|'supabase'|'generic'|'(non-webhook)'
    path          TEXT    NOT NULL,              -- full request path (probe/security analysis)
    method        TEXT    NOT NULL,
    source_ip     TEXT,
    delivery_id   TEXT,                          -- X-GitHub-Delivery / webhook-id / X-Request-ID
    event_type    TEXT,                          -- X-GitHub-Event / X-GitLab-Event / X-Webhook-Event
    content_type  TEXT,
    payload_bytes INTEGER NOT NULL DEFAULT 0,
    payload_hash  TEXT,                          -- sha256 hex (dedup / analytics without full body)
    http_status   INTEGER,
    outcome       TEXT    NOT NULL,              -- accepted|rejected|rate_limited|upstream_error|other
    latency_ms    REAL,
    is_duplicate  INTEGER NOT NULL DEFAULT 0,    -- 1 when delivery_id seen again within 24h
    payload       TEXT,                           -- full body (UTF-8, best effort); purge for retention
    synced        INTEGER NOT NULL DEFAULT 0     -- 1 after a confirmed Supabase upsert (local queue marker)
);

CREATE INDEX IF NOT EXISTS idx_events_ts          ON webhook_events(ts);
CREATE INDEX IF NOT EXISTS idx_events_route_hour  ON webhook_events(route, ts_hour);
CREATE INDEX IF NOT EXISTS idx_events_delivery    ON webhook_events(delivery_id);
CREATE INDEX IF NOT EXISTS idx_events_outcome     ON webhook_events(outcome);

-- Per-route rollup (real webhook routes only): volume, accept rate, latency.
CREATE VIEW IF NOT EXISTS v_route_summary AS
SELECT route,
       COUNT(*)                                              AS total,
       SUM(CASE WHEN outcome='accepted' THEN 1 ELSE 0 END)   AS accepted,
       SUM(CASE WHEN outcome='accepted' THEN 0 ELSE 1 END)   AS rejected,
       ROUND(100.0 * SUM(CASE WHEN outcome='accepted' THEN 1 ELSE 0 END) / COUNT(*), 1) AS accept_pct,
       ROUND(AVG(latency_ms), 1)                             AS avg_ms,
       ROUND(MAX(latency_ms), 1)                             AS max_ms,
       SUM(payload_bytes)                                    AS total_bytes,
       SUM(is_duplicate)                                     AS duplicates,
       MAX(ts)                                               AS last_seen
FROM webhook_events
WHERE route != '(non-webhook)'
GROUP BY route;

-- Hourly volume/latency/bytes per route and outcome (real routes only).
CREATE VIEW IF NOT EXISTS v_hourly AS
SELECT ts_hour, route, outcome,
       COUNT(*)                 AS n,
       SUM(payload_bytes)       AS bytes,
       ROUND(AVG(latency_ms),1) AS avg_ms
FROM webhook_events
WHERE route != '(non-webhook)'
GROUP BY ts_hour, route, outcome;

-- Rejection reasons (real routes only).
CREATE VIEW IF NOT EXISTS v_rejections AS
SELECT route, http_status, outcome, COUNT(*) AS n, MIN(ts) AS first_seen, MAX(ts) AS last_seen
FROM webhook_events
WHERE route != '(non-webhook)' AND outcome != 'accepted'
GROUP BY route, http_status, outcome;

-- Bot-scanner probes: non-webhook paths that hit the public URL.
CREATE VIEW IF NOT EXISTS v_top_probes AS
SELECT path, COUNT(*) AS n, MIN(ts) AS first_seen, MAX(ts) AS last_seen
FROM webhook_events
WHERE route = '(non-webhook)'
GROUP BY path
ORDER BY n DESC;
