# webhook-logger (Rust)

Rust rewrite of `webhook-analytics/webhook_logger.py`: a transparent logging proxy
between Caddy and the Hermes webhook platform.

```
internet → Caddy:443 → 127.0.0.1:8645 (webhook-logger serve) → 127.0.0.1:8644 (Hermes)
                                            └→ webhook_analytics.db (SQLite, WAL)
```

## Design

- **Async proxy** (axum/tokio) with a reused, pooled reqwest client to Hermes.
  Request/response bodies, headers, status and query strings are relayed
  unchanged; hop-by-hop headers are dropped in both directions.
- **Logging never blocks or breaks the request path.** Each request only does a
  non-blocking `try_send` into a bounded channel (1024). A single dedicated
  writer thread owns the only SQLite connection (WAL + `synchronous=NORMAL`),
  computes delivery-id duplicates in the last 24h, and inserts. If the queue or
  DB fails, the request still completes and a warning goes to the journal.
- **Bounded memory**: `WEBHOOK_MAX_BODY` caps accepted bodies (413 beyond it);
  `WEBHOOK_PAYLOAD_STORE_MAX` truncates only the stored `payload` text (the
  hash and byte count always cover the full body). Defaults 8 MiB / 2 MiB.
- **Schema-compatible**: DDL (`src/schema.sql`) and views are byte-identical to
  the Python version, so the existing DB, retention, and analytics queries keep
  working. Migration is a binary swap.
- **Retention is built in**: `webhook-logger retain --days 30` NULLs old payloads
  while keeping metadata (driven by the daily systemd timer).
- **Ops friendly**: graceful SIGTERM/SIGINT shutdown (drains the writer queue),
  exponential-free `Restart=always` under systemd, hardened unit with
  `MemoryMax=256M`, `ProtectSystem=strict`, and loopback-only binding.

## Build

Static `x86_64-unknown-linux-musl` binary, cross-compiled via Docker (works from
Apple Silicon; the build runs as `linux/amd64`):

```bash
./webhook-logger/build.sh
# → target/x86_64-unknown-linux-musl/release/webhook-logger
```

## Test

```bash
DEVELOPER_DIR=/Library/Developer/CommandLineTools cargo test --all-targets
DEVELOPER_DIR=/Library/Developer/CommandLineTools cargo clippy --all-targets -- -D warnings
```

(`DEVELOPER_DIR` is only needed on this Mac because the selected Xcode toolchain
is broken; it points at CommandLineTools.)

The test suite spins up a mock Hermes upstream and asserts: forwarding
(path/query/headers/body), SQLite row contents, 24h duplicate detection,
`/health` forwarded-but-not-stored, upstream-down → 502 + `upstream_error` row,
and oversized body → 413 with no row.

## Run

```bash
webhook-logger serve     # default
webhook-logger retain [--days N]
```

| Env | Default | Meaning |
|-----|---------|---------|
| `WEBHOOK_BIND` | `127.0.0.1:8645` | listen address (loopback only) |
| `WEBHOOK_UPSTREAM` | `http://127.0.0.1:8644` | Hermes webhook base URL |
| `WEBHOOK_DB` | `/home/homealone/webhook-analytics/webhook_analytics.db` | SQLite path |
| `WEBHOOK_MAX_BODY` | `8388608` (8 MiB) | inbound body cap |
| `WEBHOOK_PAYLOAD_STORE_MAX` | `2097152` (2 MiB) | stored payload prefix cap |
| `RETENTION_DAYS` | `30` | default for `retain` |

## Deploy

`../webhook-analytics/deploy.sh` builds the binary, uploads it to the VPS,
installs `systemd/` units, restarts the service, and smoke-tests health. The DB
is never recreated or migrated destructively.
