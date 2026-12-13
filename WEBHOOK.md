# Hermes Webhook Platform (VPS)

Generic inbound webhook receiver milik Hermes gateway, aktif di VPS `139.190.99.133`.

## Status

- **URL publik**: `https://dolphinpapayas.duckdns.org` (HTTPS via Caddy + Let's Encrypt)
- **Listener**: `127.0.0.1:8644` (loopback; Hermes webhook)
- **Analytics layer**: `127.0.0.1:8645` (`webhook-logger.service`, Rust static binary) → log ke SQLite (queue) → forward ke 8644; `webhook-supabase-sync.timer` meng-upsert tiap 5 menit ke Supabase lalu menghapus baris lokal yang sudah dikonfirmasi
- **Flow**: internet → Caddy:443 → `8645` (logger) → `8644` (Hermes)
- **Config**: `/home/homealone/.hermes/config.yaml` → blok `platforms.webhook`
- **Service**: `hermes-gateway.service` + `caddy.service` + `webhook-logger.service` (semua `Restart=always`) + `webhook-retention.timer` (harian: purge payload >30d + truncate baris synced) + `webhook-supabase-sync.timer` (tiap 5 menit)
- **Endpoint tiap route**: `POST https://dolphinpapayas.duckdns.org/webhooks/<route>`

## Route (multi-listener)

Tiap key di bawah `routes` = satu listener. Saat ini ada 3:

| Route | Signature scheme | Sumber |
|-------|------------------|--------|
| `github` | `github` (X-Hub-Signature-256) | push, pull_request, issues, issue_comment |
| `supabase` | auto-detect | webhook Database Supabase |
| `generic` | auto-detect (standard webhooks V2) | service custom apa pun |

## Robustness bawaan (semua ON by default)

- HMAC signature (V2 + replay-protection via timestamp window)
- Per-route rate limit
- Idempotency / dedup (delivery-id)
- Body-size cap
- Fail-closed: request invalid → **404** (tidak membocorkan keberadaan route), valid → **202**

## Tambah route baru

Edit `platforms.webhook.extra.routes` di `config.yaml`, lalu:

```bash
systemctl restart hermes-gateway.service
```

Contoh route custom:

```yaml
routes:
  stripe:
    secret: "<hmac-secret>"
    prompt: "Stripe event:\n{body}"
    deliver: telegram          # opsional: kirim ke chat platform
    deliver_extra:
      chat_id: "-100123"
```

Field route yang tersedia: `signature` (github/gitlab/linear/generic), `events` (filter header),
`prompt` (template dot-notation `{body}`, `{action}`, `{payload.x}`), `deliver`, `deliver_extra`,
`deliver_only`, `cron_job`, `skills`, `mirror_to_session`, `rate_limit`.

## Expose publik (DONE — 2026-12-09)

Caddy reverse proxy aktif:

- Domain DuckDNS: `dolphinpapayas.duckdns.org` → `139.190.99.133`
- Caddy di `/etc/caddy/Caddyfile`: `reverse_proxy 127.0.0.1:8645`, auto-HTTPS (Let's Encrypt)
- Listener Hermes tetap loopback `127.0.0.1:8644` — Caddy yang menghadap internet (jangan ubah `host` ke `0.0.0.0`)
- Logger analytics: `/home/homealone/webhook-analytics/webhook-logger` (Rust static, bind 8645), DB `webhook_analytics.db`
- Retensi otomatis: `webhook-logger retain --days 30` + `webhook-retention.timer` (payload >30d → NULL, metadata tetap)
- Deploy/update: `./webhook-analytics/deploy.sh` (scp + enable timer + restart + smoke test)
- Detail analytics lihat `webhook-analytics/README.md`
- Reload: `sudo systemctl reload caddy` / restart: `sudo systemctl restart caddy`

## Test (di VPS)

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8644/health   # 200
```

Untuk test signed, lihat contoh script HMAC di log setup / history Claude.

## Note

- Secret tiap route tersimpan di `config.yaml` (VPS), tidak dicommit.
- Backup config sebelum edit terakhir: `/home/homealone/.hermes/config.yaml.bak-20261207-213111`.
