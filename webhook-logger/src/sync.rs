//! Periodic export of the local SQLite analytics queue to Supabase.
//!
//! SQLite is the durable buffer: rows are read in id order, upserted into the
//! PostgREST table, and only after a 2xx response are they marked `synced=1`
//! and deleted locally in the same transaction. A failed or interrupted sync
//! never deletes anything, so the next timer run simply retries.
//!
//! `truncate_synced` is the daily safety net: it removes any row that was
//! confirmed by Supabase but whose immediate delete failed (crash between
//! commit points, etc.). It never touches unsynced rows.

use std::path::Path;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use rusqlite::{params_from_iter, Connection};
use serde::Serialize;

use crate::db;

#[derive(Clone, Debug)]
pub struct SyncConfig {
    /// Supabase project URL, e.g. `https://abcdefgh.supabase.co`.
    pub url: String,
    /// Service-role key. Bypasses RLS, so it must stay server-side only.
    pub key: String,
    /// PostgREST table name (simple identifier).
    pub table: String,
    /// Rows per upsert request.
    pub batch: usize,
    /// Soft cap for one request body (payloads can dominate row count).
    pub max_bytes: usize,
}

impl SyncConfig {
    pub fn from_env() -> Result<Self> {
        let url = std::env::var("SUPABASE_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .context("SUPABASE_URL is required (e.g. https://project.supabase.co)")?
            .trim_end_matches('/')
            .to_string();
        // Accept both the current Supabase naming (`sb_secret_...`) and the
        // legacy service_role JWT variable names.
        let key = [
            "SUPABASE_SERVICE_KEY",
            "SUPABASE_SECRET_KEY",
            "SUPABASE_SERVICE_ROLE_KEY",
            "SUPABASE_KEY",
        ]
        .iter()
        .find_map(|name| std::env::var(name).ok())
        .filter(|v| !v.trim().is_empty())
        .context(
            "SUPABASE_SERVICE_KEY (or SUPABASE_SECRET_KEY / SUPABASE_SERVICE_ROLE_KEY) is required",
        )?;
        let table =
            std::env::var("SUPABASE_TABLE").unwrap_or_else(|_| "webhook_events".to_string());
        if table.is_empty() || !table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            bail!("SUPABASE_TABLE must be a simple SQL identifier");
        }
        let batch = match std::env::var("SUPABASE_SYNC_BATCH") {
            Ok(value) if !value.trim().is_empty() => value
                .parse()
                .context("SUPABASE_SYNC_BATCH must be an integer")?,
            _ => 200usize,
        };
        if batch == 0 {
            bail!("SUPABASE_SYNC_BATCH must be greater than zero");
        }
        let max_bytes = match std::env::var("SUPABASE_SYNC_MAX_BYTES") {
            Ok(value) if !value.trim().is_empty() => value
                .parse()
                .context("SUPABASE_SYNC_MAX_BYTES must be an integer")?,
            _ => 8 * 1024 * 1024usize,
        };
        if max_bytes < 1024 {
            bail!("SUPABASE_SYNC_MAX_BYTES must be at least 1024");
        }
        Ok(Self {
            url,
            key,
            table,
            batch: batch.min(1000),
            max_bytes,
        })
    }
}

#[derive(Debug, Serialize)]
struct EventRow {
    id: i64,
    ts: f64,
    ts_hour: String,
    route: String,
    path: String,
    method: String,
    source_ip: Option<String>,
    delivery_id: Option<String>,
    event_type: Option<String>,
    content_type: Option<String>,
    payload_bytes: i64,
    payload_hash: Option<String>,
    http_status: Option<i64>,
    outcome: String,
    latency_ms: Option<f64>,
    is_duplicate: i64,
    payload: Option<String>,
}

/// Upsert unsynced rows and clear exactly the rows that Supabase acknowledged.
pub async fn run(db_path: &Path, cfg: &SyncConfig) -> Result<usize> {
    let conn = db::open(db_path)?;
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .build()
        .context("building Supabase HTTP client")?;

    let mut total = 0usize;
    loop {
        let mut rows = fetch_batch(&conn, cfg.batch)?;
        if rows.is_empty() {
            break;
        }
        clamp_batch(&mut rows, cfg.max_bytes);
        let ids: Vec<i64> = rows.iter().map(|r| r.id).collect();
        upsert(&client, cfg, &rows).await?;
        mark_and_clear(&conn, &ids)?;
        total += ids.len();
    }

    println!(
        "[webhook-sync] upserted {total} row(s) to {}/{} and cleared them locally",
        cfg.url, cfg.table
    );
    Ok(total)
}

/// Daily safety net: drop rows already confirmed by a previous upsert.
pub fn truncate_synced(db_path: &Path) -> Result<usize> {
    let conn = db::open(db_path)?;
    let deleted = conn.execute("DELETE FROM webhook_events WHERE synced = 1", [])?;
    println!("[webhook-sync] truncated {deleted} synced row(s) from the local queue");
    Ok(deleted)
}

fn fetch_batch(conn: &Connection, limit: usize) -> Result<Vec<EventRow>> {
    let mut stmt = conn.prepare(
        "SELECT id, ts, ts_hour, route, path, method, source_ip, delivery_id, event_type,
                content_type, payload_bytes, payload_hash, http_status, outcome,
                latency_ms, is_duplicate, payload
         FROM webhook_events
         WHERE synced = 0
         ORDER BY id
         LIMIT ?1",
    )?;
    let rows = stmt
        .query_map([limit as i64], |row| {
            Ok(EventRow {
                id: row.get(0)?,
                ts: row.get(1)?,
                ts_hour: row.get(2)?,
                route: row.get(3)?,
                path: row.get(4)?,
                method: row.get(5)?,
                source_ip: row.get(6)?,
                delivery_id: row.get(7)?,
                event_type: row.get(8)?,
                content_type: row.get(9)?,
                payload_bytes: row.get(10)?,
                payload_hash: row.get(11)?,
                http_status: row.get(12)?,
                outcome: row.get(13)?,
                latency_ms: row.get(14)?,
                is_duplicate: row.get(15)?,
                payload: row.get(16)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Keep at least one row, then stop before the request body exceeds the cap.
/// Payload text is the dominant term; metadata gets a small fixed allowance.
fn clamp_batch(rows: &mut Vec<EventRow>, max_bytes: usize) {
    let mut approx = 0usize;
    let mut keep = 0usize;
    for row in rows.iter() {
        approx = approx
            .saturating_add(row.payload.as_ref().map_or(0, String::len))
            .saturating_add(512);
        if approx > max_bytes && keep > 0 {
            break;
        }
        keep += 1;
    }
    rows.truncate(keep);
}

async fn upsert(client: &reqwest::Client, cfg: &SyncConfig, rows: &[EventRow]) -> Result<()> {
    let body = serde_json::to_vec(rows).context("serializing rows")?;
    let url = format!(
        "{}/rest/v1/{}?on_conflict=id",
        cfg.url.trim_end_matches('/'),
        cfg.table
    );
    let response = client
        .post(&url)
        .header("apikey", &cfg.key)
        .header(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {}", cfg.key),
        )
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header("prefer", "resolution=merge-duplicates,return=minimal")
        .body(body)
        .send()
        .await
        .with_context(|| format!("POST {url}"))?;

    let status = response.status();
    if !status.is_success() {
        let text: String = response
            .text()
            .await
            .unwrap_or_default()
            .chars()
            .take(500)
            .collect();
        bail!("Supabase upsert failed ({status}): {text}");
    }
    Ok(())
}

fn mark_and_clear(conn: &Connection, ids: &[i64]) -> Result<()> {
    if ids.is_empty() {
        return Ok(());
    }
    // Delete only ids that were in this acknowledged batch; rows inserted by
    // the live writer while the request was in flight are left untouched.
    let placeholders = vec!["?"; ids.len()].join(",");
    let tx = conn.unchecked_transaction()?;
    tx.execute(
        &format!("UPDATE webhook_events SET synced = 1 WHERE id IN ({placeholders})"),
        params_from_iter(ids.iter()),
    )?;
    tx.execute("DELETE FROM webhook_events WHERE synced = 1", [])?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Bytes;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
    use axum::Router;
    use rusqlite::params;
    use serde_json::Value;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    #[derive(Clone)]
    struct Mock {
        status: StatusCode,
        bodies: Arc<Mutex<Vec<Vec<u8>>>>,
        headers: Arc<Mutex<Vec<HeaderMap>>>,
    }

    async fn mock_upsert(State(mock): State<Mock>, headers: HeaderMap, body: Bytes) -> StatusCode {
        mock.headers.lock().await.push(headers);
        mock.bodies.lock().await.push(body.to_vec());
        mock.status
    }

    async fn mock_server(status: StatusCode) -> (String, Mock) {
        let mock = Mock {
            status,
            bodies: Arc::new(Mutex::new(Vec::new())),
            headers: Arc::new(Mutex::new(Vec::new())),
        };
        let app = Router::new()
            .route("/rest/v1/webhook_events", post(mock_upsert))
            .with_state(mock.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), mock)
    }

    fn insert(conn: &Connection, delivery_id: &str) {
        conn.execute(
            "INSERT INTO webhook_events
                (ts, ts_hour, route, path, method, payload_bytes, outcome, delivery_id)
             VALUES (1.5, '2026-01-01 00:00:00', 'github', '/webhooks/github', 'POST', 7, 'accepted', ?1)",
            params![delivery_id],
        )
        .unwrap();
    }

    fn count(db_path: &Path) -> i64 {
        let conn = Connection::open(db_path).unwrap();
        conn.query_row("SELECT COUNT(*) FROM webhook_events", [], |r| r.get(0))
            .unwrap()
    }

    #[tokio::test]
    async fn upserts_then_clears_local_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("analytics.db");
        {
            let conn = db::open(&db_path).unwrap();
            insert(&conn, "a");
            insert(&conn, "b");
            insert(&conn, "c");
        }

        let (url, mock) = mock_server(StatusCode::CREATED).await;
        let cfg = SyncConfig {
            url,
            key: "test-key".to_string(),
            table: "webhook_events".to_string(),
            batch: 2,
            max_bytes: 8 * 1024 * 1024,
        };
        let synced = run(&db_path, &cfg).await.unwrap();

        assert_eq!(synced, 3);
        assert_eq!(count(&db_path), 0, "acknowledged rows are deleted locally");

        let bodies = mock.bodies.lock().await;
        assert_eq!(bodies.len(), 2, "batch size 2 then the final row");
        let mut ids = Vec::new();
        for body in bodies.iter() {
            let rows: Vec<Value> = serde_json::from_slice(body).unwrap();
            ids.extend(rows.iter().map(|r| r["id"].as_i64().unwrap()));
        }
        assert_eq!(ids, vec![1, 2, 3]);

        let headers = mock.headers.lock().await;
        assert_eq!(headers[0].get("apikey").unwrap(), "test-key");
        assert_eq!(headers[0].get("authorization").unwrap(), "Bearer test-key");
        assert!(headers[0]
            .get("prefer")
            .unwrap()
            .to_str()
            .unwrap()
            .contains("merge-duplicates"));
    }

    #[tokio::test]
    async fn failed_upsert_keeps_rows_for_retry() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("analytics.db");
        {
            let conn = db::open(&db_path).unwrap();
            insert(&conn, "a");
            insert(&conn, "b");
        }

        let (url, _mock) = mock_server(StatusCode::INTERNAL_SERVER_ERROR).await;
        let cfg = SyncConfig {
            url,
            key: "test-key".to_string(),
            table: "webhook_events".to_string(),
            batch: 10,
            max_bytes: 8 * 1024 * 1024,
        };
        let err = run(&db_path, &cfg).await.unwrap_err();

        assert!(
            format!("{err:#}").contains("500"),
            "error should surface status"
        );
        assert_eq!(count(&db_path), 2, "nothing may be deleted on failure");
    }

    fn event(id: i64, payload: Option<&str>) -> EventRow {
        EventRow {
            id,
            ts: 0.0,
            ts_hour: String::new(),
            route: "github".to_string(),
            path: "/webhooks/github".to_string(),
            method: "POST".to_string(),
            source_ip: None,
            delivery_id: None,
            event_type: None,
            content_type: None,
            payload_bytes: payload.map_or(0, |p| p.len() as i64),
            payload_hash: None,
            http_status: Some(202),
            outcome: "accepted".to_string(),
            latency_ms: Some(1.0),
            is_duplicate: 0,
            payload: payload.map(str::to_string),
        }
    }

    #[test]
    fn clamps_request_by_payload_bytes_but_keeps_one_row() {
        let big = "a".repeat(600);
        let mut rows = vec![event(1, Some(&big)), event(2, Some(&big)), event(3, None)];
        clamp_batch(&mut rows, 1024);
        assert_eq!(rows.len(), 1, "one row always goes through");
        assert_eq!(rows[0].id, 1);

        let mut rows = vec![event(1, None), event(2, None), event(3, None)];
        clamp_batch(&mut rows, 8 * 1024 * 1024);
        assert_eq!(rows.len(), 3);
    }

    #[test]
    fn truncate_only_deletes_synced_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("analytics.db");
        {
            let conn = db::open(&db_path).unwrap();
            insert(&conn, "a");
            insert(&conn, "b");
            conn.execute(
                "UPDATE webhook_events SET synced = 1 WHERE delivery_id = 'a'",
                [],
            )
            .unwrap();
        }

        assert_eq!(truncate_synced(&db_path).unwrap(), 1);
        assert_eq!(count(&db_path), 1, "unsynced rows are never truncated");
    }
}
