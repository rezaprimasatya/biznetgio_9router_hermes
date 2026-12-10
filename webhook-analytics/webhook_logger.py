#!/usr/bin/env python3
"""Webhook analytics logging proxy.

Sits between Caddy and the Hermes webhook platform. For every inbound request it
records a structured row into a dedicated SQLite DB (route, path, delivery id,
event type, source IP, payload size + sha256, upstream status, outcome, latency),
then transparently forwards the request to Hermes (127.0.0.1:8644) and relays
the response back. Pure stdlib — no dependencies, independent of Hermes, survives
`hermes update`.

Flow:  internet -> Caddy:443 -> 127.0.0.1:8645 (this) -> 127.0.0.1:8644 (Hermes)

Non-webhook paths (bots probing /.env, /phpinfo.php, etc.) are recorded too, but
classified as route='(non-webhook)' with the full path in `path` so they don't
pollute webhook-route analytics — they surface separately via v_top_probes.
"""

import hashlib
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

UPSTREAM = "http://127.0.0.1:8644"
DB_PATH = "/home/homealone/webhook-analytics/webhook_analytics.db"
ROUTE_PREFIX = "/webhooks/"
NON_WEBHOOK = "(non-webhook)"

# Headers we never forward (hop-by-hop / managed by the proxy).
_SKIP_FWD = {
    "host", "content-length", "connection", "accept-encoding",
    "transfer-encoding", "keep-alive", "proxy-connection", "upgrade",
}
# Headers we never relay back to the client (managed by BaseHTTPRequestHandler).
_SKIP_RESP = {"content-length", "transfer-encoding", "connection"}

# Paths that are synthetic liveness probes, forwarded but not stored.
_SKIP_LOG_PATHS = {"/health", "/", ""}

_lock = threading.Lock()

SCHEMA = """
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
    payload       TEXT                            -- full body (UTF-8, best effort); purge for retention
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
"""


def init_db() -> None:
    Path(DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)


def classify(status: int) -> str:
    if status in (200, 202):
        # 202 = dispatched; 200 = duplicate delivery Hermes deduped. Both are
        # valid, accepted webhooks — the dedup dimension lives in is_duplicate.
        return "accepted"
    if status == 404:
        return "rejected"
    if status == 429:
        return "rate_limited"
    if status is not None and status >= 500:
        return "upstream_error"
    return "other"


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "webhook-logger/1.0"

    def _handle(self) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length > 0 else b""

        path = self.path.split("?", 1)[0]
        if path.startswith(ROUTE_PREFIX):
            route = path[len(ROUTE_PREFIX):].strip("/") or "(root)"
        else:
            route = NON_WEBHOOK

        delivery_id = (self.headers.get("X-GitHub-Delivery")
                       or self.headers.get("webhook-id")
                       or self.headers.get("X-Request-ID"))
        event_type = (self.headers.get("X-GitHub-Event")
                      or self.headers.get("X-GitLab-Event")
                      or self.headers.get("X-Webhook-Event")
                      or self.headers.get("X-Webhook-Event-Type"))
        source_ip = self.headers.get("X-Forwarded-For", "").split(",")[0].strip() \
            or self.client_address[0]

        # Forward to Hermes.
        status, resp_body, resp_headers = self._forward(body, path)

        if path not in _SKIP_LOG_PATHS:
            self._log(route, path, delivery_id, event_type, source_ip, body,
                      status, classify(status))

        self._relay(status, resp_body, resp_headers)

    def _forward(self, body: bytes, path: str):
        t0 = time.time()
        req = Request(UPSTREAM + self.path, data=body if body else None, method=self.command)
        for k, v in self.headers.items():
            if k.lower() in _SKIP_FWD:
                continue
            req.add_header(k, v)
        try:
            resp = urlopen(req, timeout=120)
            return resp.status, resp.read(), resp.getheaders()
        except HTTPError as e:
            return e.code, e.read(), e.headers.items()
        except (URLError, OSError) as e:
            print(f"[webhook-logger] upstream unreachable: {e}", file=sys.stderr, flush=True)
            return 502, b'{"error":"upstream unreachable"}', [("Content-Type", "application/json")]
        finally:
            self._last_latency_ms = (time.time() - t0) * 1000.0

    def _relay(self, status: int, body: bytes, headers) -> None:
        self.send_response(status)
        for k, v in headers:
            if k.lower() in _SKIP_RESP:
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def _log(self, route, path, delivery_id, event_type, source_ip, body,
             status, outcome) -> None:
        payload_hash = hashlib.sha256(body).hexdigest() if body else ""
        ts = time.time()
        ts_hour = time.strftime("%Y-%m-%d %H:00:00", time.localtime(ts))
        latency_ms = round(getattr(self, "_last_latency_ms", 0.0), 2)
        try:
            with _lock:
                conn = sqlite3.connect(DB_PATH, timeout=30)
                try:
                    conn.execute("PRAGMA busy_timeout=5000")
                    dup = 0
                    if delivery_id:
                        row = conn.execute(
                            "SELECT 1 FROM webhook_events WHERE delivery_id=? AND ts>? LIMIT 1",
                            (delivery_id, ts - 86400),
                        ).fetchone()
                        dup = 1 if row else 0
                    conn.execute(
                        "INSERT INTO webhook_events "
                        "(ts, ts_hour, route, path, method, source_ip, delivery_id, event_type, "
                        " content_type, payload_bytes, payload_hash, http_status, outcome, "
                        " latency_ms, is_duplicate, payload) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (ts, ts_hour, route, path, self.command, source_ip, delivery_id, event_type,
                         self.headers.get("Content-Type"), len(body), payload_hash,
                         status, outcome, latency_ms, dup,
                         body.decode("utf-8", "replace") if body else None),
                    )
                    conn.commit()
                finally:
                    conn.close()
        except Exception as e:  # logging must never break the request path
            print(f"[webhook-logger] db write failed: {e}", file=sys.stderr, flush=True)

    do_GET = _handle
    do_POST = _handle
    do_PUT = _handle
    do_PATCH = _handle
    do_DELETE = _handle

    def log_message(self, *args):
        pass  # silence per-request stderr spam


def main() -> None:
    init_db()
    server = ThreadingHTTPServer(("127.0.0.1", 8645), Handler)
    print(f"[webhook-logger] 127.0.0.1:8645 -> {UPSTREAM} | db={DB_PATH}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
