---
name: blood-infrastructure
description: >-
  Guide for working with Blood.Infrastructure (PostgreSQL/Npgsql/Dapper,
  Redis cache/geo/distributed locks, and Kafka producer/consumer helpers).
  Use this skill when adding Kafka event contracts, Redis keys, or shared data access.
---

# Blood.Infrastructure Skill

`src/Blood.Infrastructure` provides shared Postgres, Redis, and Kafka integrations registered via `AddBloodInfrastructure(configuration, includeKafkaProducer)`.

## Key Files

- `src/Blood.Infrastructure/ServiceCollectionExtensions.cs` — DI setup for `NpgsqlDataSource`, `IConnectionMultiplexer`, `RedisCacheService`, and optional `IKafkaProducer`.
- `src/Blood.Infrastructure/Events/KafkaTopics.cs` — topic name constants, `KafkaTopics.JsonOptions`, and event payload records (`RequestCreatedEvent`, `RequestMatchedEvent`, `RequestFulfilledEvent`, `DonationCompletedEvent`, `StockChangedEvent`, `NotificationDonorEvent`).
- `src/Blood.Infrastructure/Kafka/KafkaProducerService.cs` — idempotent producer (`Acks.All`, `EnableIdempotence = true`).
- `src/Blood.Infrastructure/Kafka/KafkaConsumerFactory.cs` — manual-commit consumer factory (`EnableAutoCommit = false`, `AutoOffsetReset.Earliest`).
- `src/Blood.Infrastructure/Redis/RedisKeys.cs` — canonical key builders (`stock:*`, `donors:geo:*`, `donor:cooldown:*`, `lock:request:*`, `idem:*`, `breaker:notifier:*`).
- `src/Blood.Infrastructure/Redis/RedisCacheService.cs` — stock counters, `GEOSEARCH`, idempotency, cooldowns, and `RebuildFromDatabaseAsync`.
- `src/Blood.Infrastructure/Redis/RedisDistributedLock.cs` — `SET NX PX` lock with Lua-safe token release.

## Rules

1. PostgreSQL is the source of truth; anything in Redis must be rebuildable from Postgres via `RebuildFromDatabaseAsync`.
2. Always define new Redis keys in `RedisKeys.cs` rather than inline string interpolation.
3. Always serialize Kafka events with `KafkaTopics.JsonOptions`.

## Verification

```bash
dotnet build src/Blood.Infrastructure/Blood.Infrastructure.csproj
```
