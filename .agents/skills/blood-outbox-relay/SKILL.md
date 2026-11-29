---
name: blood-outbox-relay
description: >-
  Guide for Blood.OutboxRelay, the worker service that polls PostgreSQL outbox
  rows and publishes them to Apache Kafka. Use this skill when modifying outbox
  polling, batching, or Kafka publishing behavior.
---

# Blood.OutboxRelay Skill

`src/Blood.OutboxRelay` is a .NET Worker Service that bridges PostgreSQL's `outbox` table to Kafka.

## Key Files

- `src/Blood.OutboxRelay/Program.cs` — registers `AddBloodInfrastructure(includeKafkaProducer: true)` and `OutboxRelayWorker`.
- `src/Blood.OutboxRelay/OutboxRelayWorker.cs` — polls `outbox WHERE published_at IS NULL ORDER BY created_at ASC LIMIT 50 FOR UPDATE SKIP LOCKED`, publishes each row via `IKafkaProducer`, and sets `published_at = NOW()` before committing.
- `src/Blood.OutboxRelay/appsettings.json` — Postgres, Redis, and Kafka connection settings.

## Rules

1. Always keep `FOR UPDATE SKIP LOCKED` so multiple relay instances never double-publish the same outbox batch.
2. Only mark `published_at = NOW()` after `IKafkaProducer.PublishAsync` succeeds.

## Run & Verify

```bash
dotnet run --project src/Blood.OutboxRelay
```
