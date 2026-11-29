---
name: blood-notifier
description: >-
  Guide for Blood.Notifier, the worker that delivers donor notifications with
  retry topics, a dead-letter queue, and a Redis-backed circuit breaker. Use
  this skill when modifying delivery channels, retry backoff, DLQ behavior,
  or the circuit breaker configuration.
---

# Blood.Notifier Skill

`src/Blood.Notifier` is a .NET Worker Service with one hosted service.

## Key Files

- `src/Blood.Notifier/NotifierWorker.cs` — consumes `notifications.donor` and `notifications.donor.retry`; checks circuit breaker before delivery; on failure increments breaker failure count and re-publishes to retry topic (up to `Notifier:MaxAttempts`) or DLQ.
- `src/Blood.Notifier/CircuitBreakerService.cs` — Redis-backed circuit breaker (`breaker:notifier:{channel}:state` / `:failures`). Opens after 5 consecutive failures for 2 minutes.
- `src/Blood.Notifier/DonorNotificationChannel.cs` — mock SMS/webhook delivery; replace with Twilio or real provider.
- `src/Blood.Notifier/appsettings.json` — `Notifier:MaxAttempts` (default `3`).

## Retry & DLQ Flow

```
notifications.donor → Notifier → [success] done
                               → [fail, attempt < max] notifications.donor.retry (attempt++)
                               → [fail, attempt >= max] notifications.donor.dlq
```

## Rules

1. Never call delivery directly when the circuit breaker is open; route to retry topic instead.
2. Use `evt with { Attempt = evt.Attempt + 1 }` (record `with` expression) to increment attempt count on retry.

## Run & Verify

```bash
dotnet run --project src/Blood.Notifier
```
