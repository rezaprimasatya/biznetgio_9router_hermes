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
  the Python version, plus one additive `synced` column. Existing DBs are
  migrated in place on startup; the binary swap keeps all 640+ baseline rows.
- **SQLite is a durable queue, Supabase is history**: a timer upserts unsynced
  rows via PostgREST and deletes only the rows Supabase acknowledged. Local
  views therefore show only the still-unsynced window (≤ 5 minutes normally).
  If Supabase is down, nothing is deleted and the next run retries.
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
webhook-logger serve             # default
webhook-logger retain [--days N]
webhook-logger sync-supabase     # upsert queue, delete acknowledged rows
webhook-logger truncate-synced   # daily safety net for already-synced rows
```

| Env | Default | Meaning |
|-----|---------|---------|
| `WEBHOOK_BIND` | `127.0.0.1:8645` | listen address (loopback only) |
| `WEBHOOK_UPSTREAM` | `http://127.0.0.1:8644` | Hermes webhook base URL |
| `WEBHOOK_DB` | `/home/homealone/webhook-analytics/webhook_analytics.db` | SQLite path |
| `WEBHOOK_MAX_BODY` | `8388608` (8 MiB) | inbound body cap |
| `WEBHOOK_PAYLOAD_STORE_MAX` | `2097152` (2 MiB) | stored payload prefix cap |
| `RETENTION_DAYS` | `30` | default for `retain` |
| `SUPABASE_URL` | — | project URL, required by `sync-supabase` |
| `SUPABASE_SECRET_KEY` / `SUPABASE_SERVICE_KEY` | — | secret/service-role key (server-side only; either name works) |
| `SUPABASE_TABLE` | `webhook_events` | target PostgREST table |
| `SUPABASE_SYNC_BATCH` | `200` | rows per upsert request (max 1000) |
| `SUPABASE_SYNC_MAX_BYTES` | `8388608` (8 MiB) | soft cap per request body; large payloads shrink the batch |

## Supabase sync (one-time setup)

1. Run `supabase/schema.sql` in the Supabase SQL editor. It creates
   `public.webhook_events` (same columns/views as SQLite), indexes, RLS with no
   policies, and `v_route_summary` / `v_hourly` / `v_rejections` /
   `v_top_probes`.
2. On the VPS, create the 600 env file (never commit it):

   ```bash
   umask 077
   cat >/home/homealone/webhook-analytics/supabase.env <<'EOF'
   SUPABASE_URL=https://YOUR-PROJECT-REF.supabase.co
   SUPABASE_SECRET_KEY=sb_secret_...        # or SUPABASE_SERVICE_KEY=<legacy JWT>
   EOF
   chmod 600 /home/homealone/webhook-analytics/supabase.env
   ```

3. `sudo systemctl enable --now webhook-supabase-sync.timer` (deploy.sh does
   this automatically once the env file exists).

Every 5 minutes `sync-supabase` reads `synced = 0` rows in id order, POSTs them
to `/rest/v1/webhook_events?on_conflict=id` with
`Prefer: resolution=merge-duplicates,return=minimal`, and only on 2xx marks +
deletes exactly that batch. A crash or HTTP error leaves the queue intact for
the next run. The daily retention service additionally runs `truncate-synced`,
which deletes rows marked synced whose immediate delete was interrupted — it
never deletes unsynced rows.

**ID caveat:** Supabase's primary key is the local `AUTOINCREMENT` id. Values
are monotonic because `DELETE` never resets `sqlite_sequence`. Never recreate
the SQLite DB (or reset that sequence) while the Supabase table is populated,
or new ids would overwrite historical rows. Keeping the DB file across
deploys (as `deploy.sh` does) is required.

## Deploy

`../webhook-analytics/deploy.sh` builds the binary, uploads it to the VPS,
installs `systemd/` units, restarts the service, and smoke-tests health. It
enables the Supabase sync timer only when `supabase.env` already exists. The DB
is never recreated or migrated destructively.
