---
name: blood-stock-monitor
description: >-
  Guide for Blood.StockMonitor, the worker that consumes stock.changed events
  from Kafka and fires shortage alerts when a blood group at any bank falls
  below the configured threshold. Use this skill when modifying shortage
  detection, alert debouncing, or the StockMonitor Kafka consumer.
---

# Blood.StockMonitor Skill

`src/Blood.StockMonitor` is a .NET Worker Service with one hosted service.

## Key Files

- `src/Blood.StockMonitor/StockMonitorWorker.cs` — subscribes to `stock.changed` and `donations.completed`, reads Redis `stock:{bankId}:{group}`, debounces alerts per bank+group (5-minute Redis TTL key), publishes `alerts.shortage` directly to Kafka, and writes to `audit_log`.
- `src/Blood.StockMonitor/appsettings.json` — `Stock:ShortageThreshold` (default `10`).

## Rules

1. Always debounce shortage alerts with a Redis `shortage-alerted:{bankId}:{group}` key so the same bank+group does not spam alerts within the debounce window.
2. Publish `alerts.shortage` via `IKafkaProducer` directly (not via outbox) since StockMonitor has no Postgres writes that need atomicity.

## Run & Verify

```bash
dotnet run --project src/Blood.StockMonitor
```
