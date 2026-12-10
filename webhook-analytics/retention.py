#!/usr/bin/env python3
"""Payload retention for the webhook analytics DB.

Nullls the full-body `payload` column for rows older than RETENTION_DAYS (default
30). All metadata (route, status, outcome, latency, payload hash/bytes, ...) is
kept, matching the manual retention query documented in README. Run by
webhook-retention.timer (daily); safe to run by hand too.

Pure stdlib — runs with the system python3, no dependencies.
"""

import os
import sqlite3
import time

DB_PATH = os.environ.get(
    "WEBHOOK_DB", "/home/homealone/webhook-analytics/webhook_analytics.db"
)
RETENTION_DAYS = int(os.environ.get("RETENTION_DAYS", "30"))


def main() -> None:
    cutoff = time.time() - RETENTION_DAYS * 86400
    conn = sqlite3.connect(DB_PATH, timeout=30)
    try:
        conn.execute("PRAGMA busy_timeout=5000")
        cur = conn.execute(
            "UPDATE webhook_events SET payload=NULL WHERE payload IS NOT NULL AND ts < ?",
            (cutoff,),
        )
        conn.commit()
        print(
            f"[webhook-retention] purged payload for {cur.rowcount} row(s) "
            f"older than {RETENTION_DAYS}d (db={DB_PATH})",
            flush=True,
        )
    finally:
        conn.close()


if __name__ == "__main__":
    main()
