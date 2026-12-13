# Webhook Analytics

Logging proxy + SQLite store untuk semua aktivitas webhook inbound di VPS.
Implementasi aktif: **Rust** (`webhook-logger/`), binary statis tunggal.

## Arsitektur

```
internet → Caddy:443 → 127.0.0.1:8645 (webhook-logger serve) → 127.0.0.1:8644 (Hermes webhook)
                                            │
                                            └─→ webhook_analytics.db (SQLite = queue lokal)
                                                     │  tiap 5 menit (systemd timer)
                                                     └─→ Supabase (history, views)
```

- `webhook-logger` — Rust (axum + tokio + reqwest + rusqlite), static x86_64-musl,
  satu binary tanpa dependency runtime. Independent dari Hermes, survive `hermes update`.
  Bind loopback `127.0.0.1:8645`. Request path hanya `try_send` ke bounded queue; DB
  ditulis satu thread writer (WAL, `synchronous=NORMAL`), jadi disk lambat tidak
  pernah memblokir webhook.
- **Supabase sync** — `webhook-logger sync-supabase` (`webhook-supabase-sync.timer`,
  tiap 5 menit) meng-upsert baris `synced=0` via PostgREST, lalu menghapus baris
  yang **sudah dikonfirmasi 2xx** dari SQLite. Kalau Supabase down, tidak ada yang
  dihapus dan run berikutnya retry. SQLite jadi antrean; history ada di Supabase.
- `webhook-logger retain --days 30` — purge kolom `payload` (metadata tetap),
  dijalankan `webhook-retention.timer` tiap hari 03:17 WIB, bersama
  `truncate-synced` (safety net baris yang sudah synced tapi gagal terhapus).
- Systemd unit (repo: `webhook-logger/systemd/`): `webhook-logger.service`
  (`Restart=always`, `MemoryMax=256M`, `ProtectSystem=strict`),
  `webhook-retention.timer`, `webhook-supabase-sync.timer`.
- Caddy `reverse_proxy` diarahkan ke `8645`, bukan `8644`.
- Skema & views sama dengan versi Python, plus satu kolom aditif `synced`
  (migrasi in-place saat startup; baris lama tidak hilang).
- `webhook_logger.py` / `retention.py` disimpan sebagai implementasi legacy untuk
  rollback; **tidak lagi di-deploy** oleh `deploy.sh`.

## Yang direkam (tabel `webhook_events`)

| Kolom | Isi |
|-------|-----|
| `ts`, `ts_hour` | waktu terima (epoch + jam, buat GROUP BY cepat) |
| `route` | `github` / `supabase` / `generic` — atau `(non-webhook)` untuk path di luar `/webhooks/*` |
| `path` | path request lengkap (buat analisis probe/scanner) |
| `method`, `source_ip` | metode + IP pengirim (via `X-Forwarded-For`) |
| `delivery_id` | `X-GitHub-Delivery` / `webhook-id` / `X-Request-ID` |
| `event_type` | `X-GitHub-Event` / `X-GitLab-Event` dll |
| `payload_bytes`, `payload_hash` | ukuran + sha256 body (dedup tanpa simpan full) |
| `http_status`, `outcome` | kode upstream + klasifikasi (`accepted`/`rejected`/…) |
| `latency_ms` | waktu proses upstream |
| `is_duplicate` | 1 bila `delivery_id` terulang dalam 24 jam (retry provider) |
| `payload` | body penuh (UTF-8, best effort) — purge untuk retensi |

`outcome` mapping: `202→accepted`, `404→rejected`, `429→rate_limited`, `≥500→upstream_error`.

## Analytics queries (sudah jadi view)

> Setelah Supabase sync aktif, SQLite lokal hanya berisi event yang belum
> tersinkron (biasanya ≤5 menit). Untuk analitik historis, jalankan query yang
> sama di **Supabase SQL editor** — `supabase/schema.sql` membuat tabel dan
> keempat view identik. Contoh di bawah tetap valid untuk DB lokal/legacy.

```sql
-- Ringkasan per route (volume, accept rate, latency, dupes)
SELECT * FROM v_route_summary;

-- Volume per jam per route/outcome
SELECT * FROM v_hourly ORDER BY ts_hour DESC LIMIT 40;

-- Alasan penolakan (auth vs route vs rate-limit)
SELECT * FROM v_rejections;

-- Probe scanner: path non-webhook yang kena scan bot (/.env, /phpinfo.php, dll)
SELECT * FROM v_top_probes LIMIT 20;
```

> View route analytics (`v_route_summary`, `v_hourly`, `v_rejections`) otomatis mengecualikan
> `route='(non-webhook)'`, jadi probe bot internet **tidak** mengotori metrik webhook.
> Probe tetap terekam (semua aktivitas tersimpan) dan bisa dipantau lewat `v_top_probes`.

Contoh query ad-hoc:

```sql
-- 10 event terakhir
SELECT ts, route, outcome, http_status, latency_ms, delivery_id
FROM webhook_events ORDER BY id DESC LIMIT 10;

-- Success rate 24 jam terakhir per route
SELECT route,
       COUNT(*) total,
       SUM(outcome='accepted') accepted,
       ROUND(100.0*SUM(outcome='accepted')/COUNT(*),1) pct
FROM webhook_events
WHERE ts > strftime('%s','now','-1 day')
GROUP BY route;

-- Latency p50/p95 per route
SELECT route,
       ROUND(AVG(latency_ms),1) avg_ms,
       MAX(latency_ms) max_ms
FROM webhook_events GROUP BY route;

-- Sumber IP teratas (butuh X-Forwarded-For dari Caddy)
SELECT source_ip, COUNT(*) n FROM webhook_events GROUP BY source_ip ORDER BY n DESC LIMIT 10;
```

## Operasi

```bash
# status
systemctl status webhook-logger.service

# restart
sudo systemctl restart webhook-logger

# lihat DB langsung (sqlite3 CLI tidak terpasang; pakai python3)
python3 -c "import sqlite3; c=sqlite3.connect('/home/homealone/webhook-analytics/webhook_analytics.db'); \
[print(r) for r in c.execute('SELECT * FROM v_route_summary')]"

# retensi otomatis: timer harian (lihat di bawah)
systemctl list-timers webhook-retention.timer --no-pager
sudo systemctl start webhook-retention.service   # jalankan manual sekali
sudo journalctl -u webhook-retention.service -n 5 --no-pager

# Supabase sync: cek timer, jalankan manual, lihat hasil
systemctl status webhook-supabase-sync.timer
sudo systemctl start webhook-supabase-sync.service
sudo journalctl -u webhook-supabase-sync.service -n 20 --no-pager
```

### Supabase sync

Setup sekali:

1. Jalankan `webhook-logger/supabase/schema.sql` di Supabase SQL editor.
2. Buat `/home/homealone/webhook-analytics/supabase.env` (mode `600`) berisi
   `SUPABASE_URL` dan secret key — `SUPABASE_SECRET_KEY` (`sb_secret_...`, format
   baru Supabase) atau `SUPABASE_SERVICE_KEY` (JWT service_role legacy); contoh di
   `webhook-logger/supabase.env.example`. Key **tidak boleh** dicommit atau
   dipakai di client.
3. `sudo systemctl enable --now webhook-supabase-sync.timer`.

Env opsional: `SUPABASE_TABLE` (default `webhook_events`),
`SUPABASE_SYNC_BATCH` (default 200, max 1000) dan `SUPABASE_SYNC_MAX_BYTES`
(default 8 MiB; payload besar otomatis memperkecil batch). Upsert memakai
`on_conflict=id` + `Prefer: resolution=merge-duplicates`, jadi retry aman.
Jangan pernah recreate/reset DB SQLite selama tabel Supabase terisi: id lokal
(`AUTOINCREMENT`, monoton) adalah primary key di Supabase.

### Retensi otomatis

`webhook-retention.timer` menjalankan `webhook-logger retain --days 30` tiap hari
03:17 WIB (`Persistent=true`, jadi tetap jalan setelah reboot/downtime). Default:
`payload` di-`NULL` untuk baris >30 hari; metadata (route, status, latency, hash,
dll.) tetap. Override lewat flag `--days` atau env `RETENTION_DAYS`.

Unit yang sama juga menjalankan `truncate-synced`: menghapus baris yang sudah
ditandai synced bila penghapusan langsung setelah upsert sempat gagal (mis.
proses terhenti). Baris yang belum synced **tidak pernah** disentuh.

### Deploy (dari repo ini)

```bash
# build static musl (Docker) + upload binary/unit + enable timer + restart + smoke test
./webhook-analytics/deploy.sh

# pakai binary hasil build terakhir (tanpa rebuild)
SKIP_BUILD=1 ./webhook-analytics/deploy.sh

# override target/key bila perlu
VPS=homealone@139.190.99.133 KEY=./homealone.pem ./webhook-analytics/deploy.sh
```

## Lokasi file

- VPS: `/home/homealone/webhook-analytics/{webhook-logger,webhook_analytics.db,supabase.env}`
  (legacy: `webhook_logger.py`, `retention.py`)
- Unit: `/etc/systemd/system/webhook-{logger.service,retention.service,retention.timer,supabase-sync.service,supabase-sync.timer}`
- Repo: `webhook-logger/` (crate Rust + unit + build script + `supabase/schema.sql`),
  `webhook-analytics/` (docs + deploy)
- Build artefak: `webhook-logger/target/x86_64-unknown-linux-musl/release/webhook-logger`
