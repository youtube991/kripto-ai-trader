# Stage 7 — infrastructure durability and operations

## Verified Render state (2026-12-07)
- Main web service: Free plan, Frankfurt, one instance, Docker. Free services can spin down after 15 minutes without inbound traffic and use an ephemeral filesystem.
- PostgreSQL: Free plan, Frankfurt, PostgreSQL 18, available. Render reports expiry at **2027-01-03 08:21 UTC**. HA, PITR and Render-managed automatic backups are not enabled for this Free database.
- The app uses PostgreSQL when DATABASE_URL is present. Local SQLite remains a fallback; its file is not durable on a Render Free web service.
- No Render plan, database, environment variable, network allowlist or live deployment was changed by this branch.

## Safety rules
1. PostgreSQL is the source of truth for trades, balances, candles, equity and the simulated-order ledger. Never copy a live SQLite file over PostgreSQL.
2. Do not run schema migrations, restore commands, database recreation or cutovers as part of routine deploys.
3. A backup is not successful until it is created, validated with pg_restore --list, uploaded off-platform, and restored successfully into a separate disposable database.
4. Keep daily backups plus a longer retention tier (e.g. 30 daily + 12 monthly) using the bucket lifecycle policy. The job does not delete older backups.
5. Store credentials only as secret environment variables on the backup job. Never commit DATABASE_URL, S3 keys, Binance keys or backup contents.

## Off-platform backup job
ops/backup_postgres.py creates a PostgreSQL custom-format dump, validates it, computes SHA-256 and uploads it to S3-compatible object storage with server-side encryption. It does not modify the source database.
Build the separate image with ops/Dockerfile.backup. Schedule daily using a Render Cron Job or external scheduler. Render Cron Jobs and non-Free compute incur charges; this repository deliberately does not add a live Cron resource to render.yaml. Do not enable until provider, retention, access policy and budget are approved.

Required secrets/config:
- DATABASE_URL (same-region Render internal URL if job runs in Frankfurt on Render)
- BACKUP_S3_BUCKET, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
- Optional BACKUP_S3_ENDPOINT_URL, BACKUP_S3_REGION, BACKUP_S3_PREFIX, BACKUP_TIMEOUT_SECONDS

## Restore drill — manual, never against production
1. Create a separate disposable PostgreSQL database.
2. Download an archive and inspect with pg_restore --list.
3. Restore into the disposable DB using pg_restore --no-owner --no-acl --dbname "$TEST_DATABASE_URL" backup.dump.
4. Compare row counts for trades, settings, equity and market_candles; validate sample open positions and simulated-order ledger consistency.
5. Record duration, archive SHA-256, source timestamp and verification result. Never point the live app at the test DB.

## Fixed outbound IP
Render ordinary outbound IPs are shared CIDR ranges per region. A dedicated outbound IP set includes three IPv4 addresses, is region-scoped, and requires a Pro workspace plus an additional monthly fee. For this Frankfurt service, evaluate the exact ranges in Render Dashboard → service → Connect → Outbound before adding any Binance allowlist. Do not guess or add IPs from another service/region. Dedicated IPs are not enabled.

## Persistence and recovery
- Durable records belong in PostgreSQL, not container files or process memory.
- In-process WebSocket counters and worker state reset on restart; they are diagnostics, not durable business records.
- Keep the app single-instance / single Gunicorn worker. Do not add a persistent disk or multiple instances as a shortcut: a disk prevents multi-instance scaling and deploys can cause a brief interruption.
- Readiness should fail when PostgreSQL is unavailable; liveness should report process status only.
- /api/infra/diagnostics (authenticated) inspects backend type, table row counts, DB size and process uptime. It never returns credentials or trade details.

## Monitoring and alerts
Use Render metrics and logs for CPU, memory, HTTP latency, request counts and errors. Configure Render notification preferences for deploy failures. Add an external alert route only after a secret destination is approved. Do not send credentials, request headers, balances or raw trade payloads to alert channels.

## Acceptance tests still required
- Daily backup completes and object is stored outside Render.
- Archive integrity validation succeeds.
- Restore drill into disposable DB succeeds.
- Restart/redeploy preserves all PostgreSQL-backed records and balances.
- Simulated order ledger restores consistently.
- Alert delivery is tested with a non-sensitive synthetic event.
- Confirm Postgres plan/expiry before 2027-01-03; do not wait until expiry day.

## Optional runtime error webhook
Set OPS_ALERT_WEBHOOK_URL as a secret environment variable only after selecting and testing a trusted alert receiver. The application sends asynchronous, rate-limited ERROR summaries; it omits tracebacks and request headers and redacts common credential patterns. The queue is in-process and resets on restart; it is a notification aid, not a durable event log. Leave unset to keep outbound alerting disabled. Never put the webhook URL in Git.
