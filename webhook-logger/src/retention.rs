use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use rusqlite::params;

use crate::config::Config;
use crate::db;

/// Purge full request bodies older than `days`, keeping all metadata.
/// Run by `webhook-retention.timer` (daily) via `webhook-logger retain`.
pub fn run(cfg: &Config, days: i64) -> Result<()> {
    if days <= 0 {
        bail!("retention days must be positive");
    }
    let cutoff = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the epoch")?
        .as_secs_f64()
        - days as f64 * 86_400.0;

    let conn = db::open(&cfg.db_path)?;
    let purged = conn.execute(
        "UPDATE webhook_events SET payload = NULL WHERE payload IS NOT NULL AND ts < ?1",
        params![cutoff],
    )?;
    println!(
        "[webhook-retention] purged payload for {purged} row(s) older than {days}d (db={})",
        cfg.db_path.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    fn insert(conn: &Connection, ts: f64, payload: &str) {
        conn.execute(
            "INSERT INTO webhook_events
                (ts, ts_hour, route, path, method, payload_bytes, outcome, payload)
             VALUES (?1, '2026-01-01 00:00:00', 'github', '/webhooks/github', 'POST', ?2, 'accepted', ?3)",
            params![ts, payload.len() as i64, payload],
        )
        .unwrap();
    }

    #[test]
    fn purges_only_old_payloads_and_keeps_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            upstream: "http://127.0.0.1:8644".to_string(),
            db_path: dir.path().join("analytics.db"),
            max_body: 1024,
            payload_store_max: 1024,
        };
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();

        let conn = db::open(&cfg.db_path).unwrap();
        insert(&conn, now - 31.0 * 86_400.0, "old payload");
        insert(&conn, now - 86_400.0, "new payload");
        drop(conn);

        run(&cfg, 30).unwrap();

        let conn = Connection::open(&cfg.db_path).unwrap();
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM webhook_events", [], |r| r.get(0))
            .unwrap();
        let old: Option<String> = conn
            .query_row(
                "SELECT payload FROM webhook_events WHERE ts < ?1",
                params![now - 10.0 * 86_400.0],
                |r| r.get(0),
            )
            .unwrap();
        let kept: String = conn
            .query_row(
                "SELECT payload FROM webhook_events WHERE ts > ?1",
                params![now - 10.0 * 86_400.0],
                |r| r.get(0),
            )
            .unwrap();

        assert_eq!(rows, 2, "metadata rows must be kept");
        assert_eq!(old, None, "old payload must be purged");
        assert_eq!(kept, "new payload");
    }
}
