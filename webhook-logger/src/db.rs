use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::Receiver;
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use rusqlite::{params, Connection, OptionalExtension};

pub const SCHEMA: &str = include_str!("schema.sql");

/// One event, handed from the request path to the dedicated writer thread.
/// The request path never touches SQLite; it only does a bounded `try_send`.
#[derive(Debug)]
pub struct LogRecord {
    pub ts: f64,
    pub ts_hour: String,
    pub route: String,
    pub path: String,
    pub method: String,
    pub source_ip: Option<String>,
    pub delivery_id: Option<String>,
    pub event_type: Option<String>,
    pub content_type: Option<String>,
    pub payload_bytes: i64,
    pub payload_hash: Option<String>,
    pub http_status: i64,
    pub outcome: String,
    pub latency_ms: f64,
    pub payload: Option<String>,
}

const INSERT: &str = "
INSERT INTO webhook_events
    (ts, ts_hour, route, path, method, source_ip, delivery_id, event_type,
     content_type, payload_bytes, payload_hash, http_status, outcome,
     latency_ms, is_duplicate, payload)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)";

/// Open the analytics DB, apply pragmas, and ensure the schema/views exist.
pub fn open(path: &Path) -> Result<Connection> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("creating DB directory {}", parent.display()))?;
    }
    let conn = Connection::open(path)
        .with_context(|| format!("opening analytics DB {}", path.display()))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.execute_batch(SCHEMA)?;
    migrate(&conn)?;
    Ok(conn)
}

/// Additive migrations for databases created by the Python logger or an older
/// Rust build. `CREATE TABLE IF NOT EXISTS` never adds columns, so the queue
/// marker is added explicitly and the index is only created once it exists.
fn migrate(conn: &Connection) -> Result<()> {
    let columns: Vec<String> = conn
        .prepare("PRAGMA table_info(webhook_events)")?
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<_>>()?;
    if !columns.iter().any(|name| name == "synced") {
        conn.execute_batch(
            "ALTER TABLE webhook_events ADD COLUMN synced INTEGER NOT NULL DEFAULT 0;",
        )?;
    }
    conn.execute_batch("CREATE INDEX IF NOT EXISTS idx_events_synced ON webhook_events(synced);")?;
    Ok(())
}

/// Spawn the single writer thread. All writes are serialized through one
/// connection, so request handling stays lock-free and SQLite never contends
/// with itself; a slow disk only fills the bounded queue.
pub fn spawn_writer(path: PathBuf, rx: Receiver<LogRecord>) -> Result<thread::JoinHandle<()>> {
    let conn = open(&path)?;
    thread::Builder::new()
        .name("db-writer".to_string())
        .spawn(move || writer_loop(conn, rx))
        .context("spawning DB writer thread")
}

fn writer_loop(conn: Connection, rx: Receiver<LogRecord>) {
    let mut dup_stmt = match conn
        .prepare_cached("SELECT 1 FROM webhook_events WHERE delivery_id = ?1 AND ts > ?2 LIMIT 1")
    {
        Ok(stmt) => stmt,
        Err(e) => {
            eprintln!("[webhook-logger] cannot prepare dedup query, writer disabled: {e}");
            return;
        }
    };
    let mut insert_stmt = match conn.prepare_cached(INSERT) {
        Ok(stmt) => stmt,
        Err(e) => {
            eprintln!("[webhook-logger] cannot prepare insert, writer disabled: {e}");
            return;
        }
    };

    for rec in rx {
        let is_duplicate = match rec.delivery_id.as_deref() {
            Some(id) if !id.is_empty() => {
                match dup_stmt
                    .query_row(params![id, rec.ts - 86_400.0], |_| Ok(()))
                    .optional()
                {
                    Ok(seen) => i64::from(seen.is_some()),
                    Err(e) => {
                        eprintln!("[webhook-logger] dedup query failed: {e}");
                        0
                    }
                }
            }
            _ => 0,
        };

        if let Err(e) = insert_stmt.execute(params![
            rec.ts,
            rec.ts_hour,
            rec.route,
            rec.path,
            rec.method,
            rec.source_ip,
            rec.delivery_id,
            rec.event_type,
            rec.content_type,
            rec.payload_bytes,
            rec.payload_hash,
            rec.http_status,
            rec.outcome,
            rec.latency_ms,
            is_duplicate,
            rec.payload,
        ]) {
            // Logging failures must never propagate to the request path.
            eprintln!("[webhook-logger] db write failed: {e}");
        }
    }
}
