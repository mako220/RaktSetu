---
name: blood-expiry-scanner
description: >-
  Guide for Blood.ExpiryScanner, the worker that periodically scans
  blood_units for expired and near-expiry units, decrements Redis stock,
  and publishes alerts.expiry events. Use this skill when modifying expiry
  detection, the scan interval, or the warning window.
---

# Blood.ExpiryScanner Skill

`src/Blood.ExpiryScanner` is a .NET Worker Service with one hosted service.

## Key Files

- `src/Blood.ExpiryScanner/ExpiryScannerWorker.cs` — on startup runs `RebuildFromDatabaseAsync`, then every 60s: (1) UPDATE `blood_units SET status = 'expired'` WHERE past expiry and decrement Redis `stock:{bankId}:{group}`; (2) SELECT near-expiry units and publish `alerts.expiry` to Kafka.
- `src/Blood.ExpiryScanner/appsettings.json` — `Expiry:WarningHours` (default `48`).

## Rules

1. Always run `RebuildFromDatabaseAsync` on startup to self-heal Redis after a restart.
2. Mark units as `expired` in Postgres AND decrement Redis stock in the same scan step so they stay in sync.

## Run & Verify

```bash
dotnet run --project src/Blood.ExpiryScanner
```
