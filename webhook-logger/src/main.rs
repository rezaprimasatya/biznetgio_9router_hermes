use std::net::SocketAddr;
use std::sync::{mpsc, Arc};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use webhook_logger::config::Config;
use webhook_logger::db;
use webhook_logger::proxy::{self, AppState};
use webhook_logger::retention;
use webhook_logger::sync::{self, SyncConfig};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("retain") => {
            let cfg = Config::from_env()?;
            retention::run(&cfg, retention_days(args)?)
        }
        Some("sync-supabase") => {
            let cfg = Config::from_env()?;
            let supabase = SyncConfig::from_env()?;
            block_on_current(sync::run(&cfg.db_path, &supabase)).map(|_| ())
        }
        Some("truncate-synced") => {
            let cfg = Config::from_env()?;
            sync::truncate_synced(&cfg.db_path).map(|_| ())
        }
        Some("serve") | None => serve(),
        Some("--help") | Some("-h") => {
            println!("{}", usage());
            Ok(())
        }
        Some(other) => bail!("unknown command {other:?}\n\n{}", usage()),
    }
}

fn serve() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(serve_async())
}

fn block_on_current<F, T>(future: F) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(future)
}

async fn serve_async() -> Result<()> {
    let cfg = Arc::new(Config::from_env()?);
    db::open(&cfg.db_path)?;

    // Bounded queue: the request path only ever does a non-blocking send.
    let (tx, rx) = mpsc::sync_channel(1024);
    let writer = db::spawn_writer(cfg.db_path.clone(), rx)?;

    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(120))
        .pool_max_idle_per_host(32)
        .build()
        .context("building upstream HTTP client")?;

    let listener = tokio::net::TcpListener::bind(cfg.bind)
        .await
        .with_context(|| format!("binding {}", cfg.bind))?;

    println!(
        "[webhook-logger] {} -> {} | db={} | max_body={}B payload_store={}B",
        cfg.bind,
        cfg.upstream,
        cfg.db_path.display(),
        cfg.max_body,
        cfg.payload_store_max
    );

    let state = AppState {
        cfg: cfg.clone(),
        tx,
        client,
    };
    axum::serve(
        listener,
        proxy::router(state).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .context("serving proxy")?;

    // Router (and the last sender) dropped: drain queued records, then exit.
    let _ = writer.join();
    Ok(())
}

fn retention_days(mut args: impl Iterator<Item = String>) -> Result<i64> {
    let mut days = match std::env::var("RETENTION_DAYS") {
        Ok(value) if !value.trim().is_empty() => value
            .parse()
            .context("RETENTION_DAYS must be an integer number of days")?,
        _ => 30,
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--days" => {
                days = args
                    .next()
                    .context("--days needs a value")?
                    .parse()
                    .context("--days must be an integer")?;
            }
            other => bail!("unknown retain argument {other:?}"),
        }
    }
    Ok(days)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    println!("[webhook-logger] shutting down");
}

fn usage() -> &'static str {
    "usage: webhook-logger [serve|retain [--days N]|sync-supabase|truncate-synced]\n\n\
     serve            run the analytics proxy (default)\n\
     retain           purge stored payloads older than N days (default 30, or RETENTION_DAYS)\n\
     sync-supabase    upsert unsynced rows to Supabase and delete them locally on success\n\
     truncate-synced  delete rows already confirmed by Supabase (daily safety net)\n\n\
     env: WEBHOOK_BIND, WEBHOOK_UPSTREAM, WEBHOOK_DB,\n\
          WEBHOOK_MAX_BODY, WEBHOOK_PAYLOAD_STORE_MAX\n\
          SUPABASE_URL, SUPABASE_SECRET_KEY (or SUPABASE_SERVICE_KEY), SUPABASE_TABLE,\n\
          SUPABASE_SYNC_BATCH, SUPABASE_SYNC_MAX_BYTES"
}
