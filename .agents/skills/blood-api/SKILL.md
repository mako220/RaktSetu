---
name: blood-api
description: >-
  Guide for developing and testing Blood.Api (ASP.NET Core Minimal API).
  Use this skill when adding or modifying HTTP endpoints, transactional outbox
  writes, or donor acceptance locking in src/Blood.Api.
---

# Blood.Api Skill

`src/Blood.Api` is the ASP.NET Core 8 Minimal API for RaktSetu (`src/Blood.Api/Program.cs`).

## Endpoints

- `GET /health` — checks Postgres (`SELECT 1`) and Redis (`PING`).
- `POST /requests` — writes `requests` + `outbox` (`requests.created`) + `audit_log` in one Postgres transaction; returns `202 Accepted`.
- `GET /requests` & `GET /requests/{id}` — reads requests and `request_matches`.
- `POST /requests/{id}/accept` — acquires `lock:request:{id}` via `RedisDistributedLock`, checks `DonorEligibility`, atomically decrements `units_remaining` (`WHERE units_remaining > 0`), inserts `request_matches`, and writes `requests.matched` / `requests.fulfilled` to `outbox`.
- `POST /donors` — inserts donor (PostGIS point) and updates `donors:geo:{group}` in Redis.
- `POST /donations` — inserts `blood_units`, writes `donations.completed` + `stock.changed` to `outbox`, and increments Redis stock.
- `GET /banks/{bankId}/stock` — reads live Redis stock counts per blood group.
- `POST /admin/cache/rebuild` — rebuilds Redis `stock:*` and `donors:geo:*` from Postgres.
- `WS /hub` (`BloodHub`) + `DashboardBroadcastWorker` — consumes `requests.matched`, `requests.fulfilled`, `alerts.shortage`, and `alerts.expiry` from Kafka and broadcasts `"Event"` payloads to `wwwroot/index.html`.

## Rules

1. Never publish to Kafka directly from `Blood.Api`; write domain changes and `outbox` rows in the **same PostgreSQL transaction**.
2. Keep `POST /requests/{id}/accept` guarded by both `RedisDistributedLock` and the conditional SQL `WHERE units_remaining > 0`.
3. Update `src/Blood.Api/Blood.Api.http` when adding new endpoints.

## Run & Verify

```bash
dotnet run --project src/Blood.Api
curl http://localhost:5000/health
```
