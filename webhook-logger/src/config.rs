use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Context, Result};

/// Runtime configuration, entirely env-driven so the systemd unit is the
/// single source of truth. Defaults match the Python logger's deployment.
#[derive(Clone, Debug)]
pub struct Config {
    pub bind: SocketAddr,
    pub upstream: String,
    pub db_path: PathBuf,
    /// Hard cap on inbound request bodies (bytes). Larger bodies get 413.
    pub max_body: usize,
    /// Only this many leading bytes of a body are stored in the `payload`
    /// column; the hash/size always cover the full body.
    pub payload_store_max: usize,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let bind = env("WEBHOOK_BIND", "127.0.0.1:8645")
            .parse()
            .context("WEBHOOK_BIND must be a socket address")?;
        let upstream = env("WEBHOOK_UPSTREAM", "http://127.0.0.1:8644")
            .trim_end_matches('/')
            .to_string();
        let db_path = PathBuf::from(env(
            "WEBHOOK_DB",
            "/home/homealone/webhook-analytics/webhook_analytics.db",
        ));
        let max_body = env_usize("WEBHOOK_MAX_BODY", 16 * 1024 * 1024)?;
        let payload_store_max = env_usize("WEBHOOK_PAYLOAD_STORE_MAX", 2 * 1024 * 1024)?;

        if payload_store_max > max_body {
            anyhow::bail!("WEBHOOK_PAYLOAD_STORE_MAX must not exceed WEBHOOK_MAX_BODY");
        }

        Ok(Self {
            bind,
            upstream,
            db_path,
            max_body,
            payload_store_max,
        })
    }
}

fn env(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_usize(key: &str, default: usize) -> Result<usize> {
    match std::env::var(key) {
        Ok(v) if !v.trim().is_empty() => v
            .parse()
            .with_context(|| format!("{key} must be a byte count")),
        _ => Ok(default),
    }
}
