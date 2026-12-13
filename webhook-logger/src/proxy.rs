use std::net::SocketAddr;
use std::sync::{mpsc::SyncSender, Arc};
use std::time::Instant;

use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use axum::routing::any;
use axum::Router;
use chrono::Local;
use sha2::{Digest, Sha256};

use crate::classify::{classify, route_for_path};
use crate::config::Config;
use crate::db::LogRecord;

/// Headers not forwarded upstream (hop-by-hop or rewritten by reqwest).
const SKIP_FWD: [&str; 8] = [
    "host",
    "content-length",
    "connection",
    "accept-encoding",
    "transfer-encoding",
    "keep-alive",
    "proxy-connection",
    "upgrade",
];
/// Headers not relayed back to the client (hyper manages framing).
const SKIP_RESP: [&str; 4] = [
    "content-length",
    "transfer-encoding",
    "connection",
    "keep-alive",
];
/// Synthetic liveness probes: forwarded, but not stored.
const SKIP_LOG_PATHS: [&str; 3] = ["/health", "/", ""];

const UPSTREAM_ERROR_BODY: &[u8] = b"{\"error\":\"upstream unreachable\"}";

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub tx: SyncSender<LogRecord>,
    pub client: reqwest::Client,
}

pub fn router(state: AppState) -> Router {
    let limit = state.cfg.max_body;
    Router::new()
        .fallback(any(handle))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(state)
}

async fn handle(
    State(st): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    req: Request<Body>,
) -> Response<Body> {
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, st.cfg.max_body).await {
        Ok(bytes) => bytes,
        Err(_) => return error_response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large"),
    };

    let path = parts.uri.path().to_string();
    let route = route_for_path(&path);
    let delivery_id = first_header(
        &parts.headers,
        &["x-github-delivery", "webhook-id", "x-request-id"],
    );
    let event_type = first_header(
        &parts.headers,
        &[
            "x-github-event",
            "x-gitlab-event",
            "x-webhook-event",
            "x-webhook-event-type",
        ],
    );
    let content_type = first_header(&parts.headers, &["content-type"]);
    let source_ip = client_ip(&parts.headers, peer);
    let method = parts.method.clone();
    let target = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    let started = Instant::now();
    let (status, resp_headers, resp_body) =
        forward(&st, &parts.method, &parts.headers, &body, &target).await;
    let latency_ms = started.elapsed().as_secs_f64() * 1000.0;

    if !SKIP_LOG_PATHS.contains(&path.as_str()) {
        record(
            &st,
            RecordInput {
                route,
                path,
                method,
                source_ip,
                delivery_id,
                event_type,
                content_type,
                body: &body,
                status,
                latency_ms,
            },
        );
    }

    relay(status, &resp_headers, resp_body)
}

async fn forward(
    st: &AppState,
    method: &Method,
    headers: &HeaderMap,
    body: &Bytes,
    target: &str,
) -> (StatusCode, HeaderMap, Bytes) {
    let url = format!("{}{}", st.cfg.upstream, target);
    let mut request = st.client.request(method.clone(), url);
    for (name, value) in headers {
        if SKIP_FWD.contains(&name.as_str()) {
            continue;
        }
        request = request.header(name.clone(), value.clone());
    }
    request = request.body(body.clone());

    match request.send().await {
        Ok(resp) => {
            let status = resp.status();
            let resp_headers = resp.headers().clone();
            match resp.bytes().await {
                Ok(bytes) => (status, resp_headers, bytes),
                Err(e) => {
                    eprintln!("[webhook-logger] upstream body read failed: {e}");
                    (
                        StatusCode::BAD_GATEWAY,
                        json_headers(),
                        Bytes::from_static(UPSTREAM_ERROR_BODY),
                    )
                }
            }
        }
        Err(e) => {
            eprintln!("[webhook-logger] upstream unreachable: {e}");
            (
                StatusCode::BAD_GATEWAY,
                json_headers(),
                Bytes::from_static(UPSTREAM_ERROR_BODY),
            )
        }
    }
}

struct RecordInput<'a> {
    route: String,
    path: String,
    method: Method,
    source_ip: String,
    delivery_id: Option<String>,
    event_type: Option<String>,
    content_type: Option<String>,
    body: &'a [u8],
    status: StatusCode,
    latency_ms: f64,
}

fn record(st: &AppState, input: RecordInput<'_>) {
    let now = Local::now();
    let ts = now.timestamp() as f64 + f64::from(now.timestamp_subsec_nanos()) / 1e9;
    let ts_hour = now.format("%Y-%m-%d %H:00:00").to_string();
    let payload_hash = if input.body.is_empty() {
        None
    } else {
        Some(hex::encode(Sha256::digest(input.body)))
    };
    let payload = if input.body.is_empty() {
        None
    } else {
        let n = input.body.len().min(st.cfg.payload_store_max);
        Some(String::from_utf8_lossy(&input.body[..n]).into_owned())
    };

    let rec = LogRecord {
        ts,
        ts_hour,
        route: input.route,
        path: input.path,
        method: input.method.as_str().to_string(),
        source_ip: Some(input.source_ip),
        delivery_id: input.delivery_id,
        event_type: input.event_type,
        content_type: input.content_type,
        payload_bytes: input.body.len() as i64,
        payload_hash,
        http_status: input.status.as_u16() as i64,
        outcome: classify(input.status.as_u16()).to_string(),
        latency_ms: (input.latency_ms * 100.0).round() / 100.0,
        payload,
    };

    // Bounded queue: if the writer cannot keep up, drop the record (with a
    // warning) instead of ever slowing down or blocking a webhook request.
    if let Err(e) = st.tx.try_send(rec) {
        eprintln!("[webhook-logger] log queue full/closed, dropping record: {e}");
    }
}

fn relay(status: StatusCode, headers: &HeaderMap, body: Bytes) -> Response<Body> {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        if SKIP_RESP.contains(&name.as_str()) {
            continue;
        }
        builder = builder.header(name.clone(), value.clone());
    }
    builder.body(Body::from(body)).unwrap_or_else(|_| {
        error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid upstream response",
        )
    })
}

fn error_response(status: StatusCode, message: &str) -> Response<Body> {
    let body = format!("{{\"error\":\"{message}\"}}");
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| Response::new(Body::empty()))
}

fn json_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    headers
}

fn first_header(headers: &HeaderMap, names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| {
        headers
            .get(*name)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
    })
}

fn client_ip(headers: &HeaderMap, peer: SocketAddr) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(',').next())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| peer.ip().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::sync::{mpsc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use tempfile::TempDir;
    use tower::ServiceExt;

    #[derive(Clone)]
    struct MockState {
        seen: Arc<Mutex<Vec<(String, String)>>>,
    }

    async fn mock_handler(State(st): State<MockState>, req: Request<Body>) -> StatusCode {
        let (parts, body) = req.into_parts();
        let bytes = axum::body::to_bytes(body, usize::MAX)
            .await
            .unwrap_or_default();
        let mut seen = st.seen.lock().unwrap();
        for (name, value) in &parts.headers {
            seen.push((
                name.as_str().to_string(),
                value.to_str().unwrap_or("<binary>").to_string(),
            ));
        }
        seen.push((
            ":path".to_string(),
            parts
                .uri
                .path_and_query()
                .map(|pq| pq.as_str().to_string())
                .unwrap_or_default(),
        ));
        seen.push((
            ":body".to_string(),
            String::from_utf8_lossy(&bytes).into_owned(),
        ));
        StatusCode::ACCEPTED
    }

    async fn mock_upstream() -> (String, Arc<Mutex<Vec<(String, String)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .fallback(mock_handler)
            .with_state(MockState { seen: seen.clone() });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), seen)
    }

    struct Env {
        _dir: TempDir,
        db: PathBuf,
        state: AppState,
        seen: Arc<Mutex<Vec<(String, String)>>>,
    }

    async fn env(max_body: usize) -> Env {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("analytics.db");
        let (upstream, seen) = mock_upstream().await;
        let cfg = Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            upstream,
            db_path: db.clone(),
            max_body,
            payload_store_max: max_body.min(2 * 1024 * 1024),
        };
        let (tx, rx) = mpsc::sync_channel(64);
        crate::db::spawn_writer(db.clone(), rx).unwrap();
        let state = AppState {
            cfg: Arc::new(cfg),
            tx,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
        };
        Env {
            _dir: dir,
            db,
            state,
            seen,
        }
    }

    async fn send(
        state: &AppState,
        method: &str,
        uri: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Response<Body> {
        let mut builder = Request::builder().method(method).uri(uri);
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        let mut request = builder.body(Body::from(body.to_string())).unwrap();
        request
            .extensions_mut()
            .insert(ConnectInfo(SocketAddr::from(([127, 0, 0, 1], 4444))));
        router(state.clone()).oneshot(request).await.unwrap()
    }

    #[derive(Debug)]
    struct Row {
        route: String,
        path: String,
        method: String,
        source_ip: Option<String>,
        delivery_id: Option<String>,
        event_type: Option<String>,
        payload_bytes: i64,
        payload_hash: Option<String>,
        http_status: i64,
        outcome: String,
        is_duplicate: i64,
        payload: Option<String>,
    }

    fn rows(db: &Path) -> Vec<Row> {
        let conn = rusqlite::Connection::open(db).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT route, path, method, source_ip, delivery_id, event_type,
                        payload_bytes, payload_hash, http_status, outcome,
                        is_duplicate, payload
                 FROM webhook_events ORDER BY id",
            )
            .unwrap();
        stmt.query_map([], |row| {
            Ok(Row {
                route: row.get(0)?,
                path: row.get(1)?,
                method: row.get(2)?,
                source_ip: row.get(3)?,
                delivery_id: row.get(4)?,
                event_type: row.get(5)?,
                payload_bytes: row.get(6)?,
                payload_hash: row.get(7)?,
                http_status: row.get(8)?,
                outcome: row.get(9)?,
                is_duplicate: row.get(10)?,
                payload: row.get(11)?,
            })
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
    }

    async fn wait_rows(db: &Path, n: usize) -> Vec<Row> {
        for _ in 0..300 {
            let rows = rows(db);
            if rows.len() >= n {
                return rows;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timed out waiting for {n} row(s)");
    }

    #[tokio::test]
    async fn forwards_and_records_with_dedup() {
        let env = env(64 * 1024).await;
        let headers = [
            ("content-type", "application/json"),
            ("x-github-delivery", "delivery-1"),
            ("x-github-event", "push"),
            ("x-forwarded-for", "203.0.113.9, 10.0.0.1"),
        ];

        let resp = send(
            &env.state,
            "POST",
            "/webhooks/github?x=1",
            &headers,
            "{\"hello\":\"world\"}",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);

        let found = wait_rows(&env.db, 1).await;
        let row = &found[0];
        assert_eq!(row.route, "github");
        assert_eq!(row.path, "/webhooks/github");
        assert_eq!(row.method, "POST");
        assert_eq!(row.source_ip.as_deref(), Some("203.0.113.9"));
        assert_eq!(row.delivery_id.as_deref(), Some("delivery-1"));
        assert_eq!(row.event_type.as_deref(), Some("push"));
        assert_eq!(row.payload_bytes, 17);
        assert_eq!(row.payload_hash.as_deref().map(str::len), Some(64));
        assert_eq!(row.http_status, 202);
        assert_eq!(row.outcome, "accepted");
        assert_eq!(row.is_duplicate, 0);
        assert_eq!(row.payload.as_deref(), Some("{\"hello\":\"world\"}"));

        {
            let seen = env.seen.lock().unwrap();
            assert!(seen
                .iter()
                .any(|(k, v)| k == "x-github-delivery" && v == "delivery-1"));
            assert!(seen
                .iter()
                .any(|(k, v)| k == ":path" && v == "/webhooks/github?x=1"));
        }

        // Same delivery id again -> recorded as a duplicate.
        let resp = send(
            &env.state,
            "POST",
            "/webhooks/github?x=1",
            &headers,
            "{\"hello\":\"world\"}",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        let found = wait_rows(&env.db, 2).await;
        assert_eq!(found[1].is_duplicate, 1);

        // Liveness probe is forwarded but not stored.
        let resp = send(&env.state, "GET", "/health", &[], "").await;
        assert_eq!(resp.status(), StatusCode::ACCEPTED);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(rows(&env.db).len(), 2);
    }

    #[tokio::test]
    async fn upstream_down_returns_502_and_is_recorded() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_port = listener.local_addr().unwrap().port();
        drop(listener);

        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("analytics.db");
        let cfg = Config {
            bind: "127.0.0.1:0".parse().unwrap(),
            upstream: format!("http://127.0.0.1:{dead_port}"),
            db_path: db.clone(),
            max_body: 64 * 1024,
            payload_store_max: 64 * 1024,
        };
        let (tx, rx) = mpsc::sync_channel(64);
        crate::db::spawn_writer(db.clone(), rx).unwrap();
        let state = AppState {
            cfg: Arc::new(cfg),
            tx,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
        };

        let resp = send(
            &state,
            "POST",
            "/webhooks/generic",
            &[("webhook-id", "abc")],
            "payload",
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);

        let rows = wait_rows(&db, 1).await;
        assert_eq!(rows[0].http_status, 502);
        assert_eq!(rows[0].outcome, "upstream_error");
        assert_eq!(rows[0].route, "generic");
    }

    #[tokio::test]
    async fn oversized_body_is_rejected_and_not_logged() {
        let env = env(8).await;
        let resp = send(&env.state, "POST", "/webhooks/generic", &[], "0123456789").await;
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(rows(&env.db).is_empty());
    }
}
