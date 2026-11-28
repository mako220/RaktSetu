# RaktSetu: Blood Bank & Donor Matching Network

> *Rakt* (blood) + *Setu* (bridge). A real-time, event-driven platform that connects hospitals in urgent need of blood with nearby blood banks and eligible donors.

Built with **.NET 8**, **Apache Kafka**, **Redis** and **PostgreSQL**.

> **Disclaimer:** This is a learning and portfolio project. It uses synthetic data only and is **not** a clinical system. Do not use it with real patient or donor data.

---

## Table of Contents

1. [Overview](#overview)
2. [Features](#features)
3. [System Architecture](#system-architecture)
4. [Request Lifecycle](#request-lifecycle)
5. [Technology Roles](#technology-roles)
6. [Data Model](#data-model)
7. [Kafka Topics](#kafka-topics)
8. [Redis Key Design](#redis-key-design)
9. [Blood Compatibility Rules](#blood-compatibility-rules)
10. [Reliability Patterns](#reliability-patterns)
11. [Solution Structure](#solution-structure)
12. [Getting Started](#getting-started)
13. [Simulator & Demo](#simulator--demo)
14. [Roadmap](#roadmap)

---

## Overview

When a hospital urgently needs blood, time is the scarcest resource. RaktSetu automates the search:

1. A hospital posts an urgent request (blood group, units, urgency, location).
2. The system looks at **blood bank stock** first.
3. If stock is insufficient, it finds **compatible, eligible donors nearby** and notifies them.
4. It tracks **unit expiry** and raises **shortage alerts** so supply is rebalanced before it is too late.

Every step is an event, so each part of the system can scale, fail and recover independently.

## Features

- **Urgent request intake** with urgency tiers (`critical`, `high`, `routine`)
- **Bank-first matching** using live stock counters
- **Geo-based donor search** filtered by compatibility, eligibility and availability
- **First-come acceptance** that never over-fulfils a request
- **Expiry tracking** with early warnings and transfer suggestions
- **Shortage alerts** per blood group and per bank
- **Escalation**: the search radius widens automatically if nobody accepts in time
- **Reliable notifications** with retries and a dead-letter queue
- **Live dashboard** (SignalR) showing requests, stock and alerts in real time
- **Full audit trail** of every match, notification and state change

## System Architecture

```mermaid
flowchart LR
    subgraph Clients
        H[Hospital Portal / API Client]
        D[Dashboard - SignalR]
        SIM[Simulator]
    end

    subgraph API["Blood.Api (ASP.NET Core)"]
        EP[Request / Donor / Stock Endpoints]
        HUB[SignalR Hub]
    end

    subgraph Data["Data Stores"]
        PG[(PostgreSQL<br/>source of truth)]
        RD[(Redis<br/>live state)]
    end

    subgraph Bus["Apache Kafka"]
        T1[[requests.created]]
        T2[[requests.matched]]
        T3[[requests.fulfilled]]
        T4[[donations.completed]]
        T5[[stock.changed]]
        T6[[alerts.shortage / alerts.expiry]]
        T7[[notifications.donor + retry + dlq]]
    end

    subgraph Workers["Background Workers (.NET)"]
        OR[Outbox Relay]
        MT[Matcher]
        SM[Stock Monitor]
        EX[Expiry Scanner]
        NT[Notifier]
    end

    H --> EP
    SIM --> EP
    EP -->|"request + outbox row (one transaction)"| PG
    OR -->|poll outbox| PG
    OR --> T1
    T1 --> MT
    MT <-->|stock counters, geo search, locks| RD
    MT <-->|reserve units, record matches| PG
    MT --> T2
    MT --> T7
    T7 --> NT
    NT -->|SMS / webhook mock| EXT[Donor Channels]
    T4 --> SM
    T5 --> SM
    SM <--> RD
    SM --> T6
    EX -->|scan expiring units| PG
    EX --> T6
    T2 --> HUB
    T3 --> HUB
    T6 --> HUB
    HUB --> D
```

**Design principle:** PostgreSQL is the source of truth, Kafka carries state changes, and Redis holds fast, rebuildable state. Anything in Redis can be reconstructed from Postgres.

## Request Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant Hosp as Hospital
    participant API as Blood.Api
    participant PG as PostgreSQL
    participant Relay as Outbox Relay
    participant K as Kafka
    participant M as Matcher
    participant R as Redis
    participant N as Notifier
    participant Don as Donor

    Hosp->>API: POST /requests (O-, 2 units, critical)
    API->>PG: INSERT request + outbox row (single transaction)
    API-->>Hosp: 202 Accepted (requestId)
    Relay->>PG: Read unpublished outbox rows
    Relay->>K: Publish requests.created
    K->>M: Consume requests.created
    M->>R: Check compatible stock near hospital
    alt Banks can fulfil
        M->>PG: Reserve units
        M->>K: Publish requests.matched (source = bank)
    else Shortfall
        M->>R: GEOSEARCH eligible donors in radius
        M->>K: Publish notifications.donor (per donor)
        K->>N: Consume
        N->>Don: Notify (SMS / webhook)
        Don->>API: Accept
        API->>R: Acquire lock:request:{id}
        API->>PG: Conditional update (units_remaining > 0)
        API->>K: Publish requests.matched (source = donor)
    end
    Note over M,K: If nobody accepts within the SLA, radius widens and more donors are notified
    K-->>API: requests.fulfilled
    API-->>Hosp: Push update via SignalR
```

## Technology Roles

| Technology | Responsibility |
|---|---|
| **PostgreSQL** | Durable source of truth: donors, banks, hospitals, units, requests, matches, outbox, audit log |
| **Apache Kafka** | Event backbone: request, match, donation, stock and alert events; retry and dead-letter topics |
| **Redis** | Live stock counters, donor geo index, cooldowns, distributed locks, idempotency keys |
| **ASP.NET Core 8** | REST API and SignalR hub |
| **.NET Worker Services** | Outbox relay, matcher, stock monitor, expiry scanner, notifier |
| **Docker Compose** | One-command local infrastructure |

## Data Model

```mermaid
erDiagram
    HOSPITALS ||--o{ REQUESTS : posts
    BLOOD_BANKS ||--o{ BLOOD_UNITS : holds
    REQUESTS ||--o{ REQUEST_MATCHES : has
    DONORS ||--o{ REQUEST_MATCHES : "may fulfil"
    BLOOD_UNITS ||--o{ REQUEST_MATCHES : "may fulfil"

    HOSPITALS {
        uuid id PK
        text name
        geography location
    }
    BLOOD_BANKS {
        uuid id PK
        text name
        geography location
    }
    DONORS {
        uuid id PK
        text name
        text blood_group
        timestamptz last_donation_at
        geography location
        bool available
        text phone
    }
    BLOOD_UNITS {
        uuid id PK
        uuid bank_id FK
        text blood_group
        text component
        timestamptz collected_at
        timestamptz expires_at
        text status
    }
    REQUESTS {
        uuid id PK
        uuid hospital_id FK
        text blood_group
        int units_needed
        int units_remaining
        text urgency
        text status
        timestamptz created_at
    }
    REQUEST_MATCHES {
        uuid id PK
        uuid request_id FK
        uuid donor_id FK
        uuid unit_id FK
        text status
    }
```

Supporting tables: `outbox` (id, topic, key, payload, created_at, published_at) and `audit_log` (entity, entity_id, action, actor, at, details).

**Unit status:** `available` → `reserved` → `used`, or `available` → `expired`.
**Request status:** `open` → `matching` → `partially_fulfilled` → `fulfilled`, or `cancelled` / `expired`.

## Kafka Topics

| Topic | Key | Producer | Consumers |
|---|---|---|---|
| `requests.created` | `requestId` | Outbox Relay | Matcher |
| `requests.matched` | `requestId` | Matcher / API | API (SignalR), Audit |
| `requests.fulfilled` | `requestId` | Matcher | API (SignalR), Audit |
| `donations.completed` | `bankId` | API | Stock Monitor |
| `stock.changed` | `bankId` | Matcher / API | Stock Monitor |
| `alerts.shortage` | `bankId` | Stock Monitor | Dashboard, Notifier |
| `alerts.expiry` | `bankId` | Expiry Scanner | Dashboard, Notifier |
| `notifications.donor` | `donorId` | Matcher | Notifier |
| `notifications.donor.retry` | `donorId` | Notifier | Notifier |
| `notifications.donor.dlq` | `donorId` | Notifier | Manual review |

Keying by `requestId` keeps all events for one request in order. Keying by `bankId` keeps a bank's stock changes in order.

## Redis Key Design

| Key | Type | Purpose |
|---|---|---|
| `stock:{bankId}:{group}` | String (counter) | Live count of available units |
| `donors:geo:{group}` | GEO set | Nearest-donor search with `GEOSEARCH` |
| `donor:cooldown:{donorId}` | String + TTL | Prevents notifying the same donor repeatedly |
| `lock:request:{requestId}` | String + TTL | Serialises donor acceptance |
| `idem:{eventId}` | String + TTL | Idempotent event consumption |
| `breaker:notifier:{channel}` | Hash | Circuit-breaker state for notification channels |

On startup, a **cache rebuild job** repopulates `stock:*` and `donors:geo:*` from Postgres, so drift between cache and database is self-healing.

## Blood Compatibility Rules

Red blood cell compatibility (recipient on the left, acceptable donor groups on the right):

| Recipient | Can receive from |
|---|---|
| **O-** | O- |
| **O+** | O-, O+ |
| **A-** | O-, A- |
| **A+** | O-, O+, A-, A+ |
| **B-** | O-, B- |
| **B+** | O-, O+, B-, B+ |
| **AB-** | O-, A-, B-, AB- |
| **AB+** | All groups |

The matcher prefers an **exact group match first** and falls back to compatible groups, so universal-donor O- stock is preserved for those who need it most.

Donor eligibility is configurable (default: at least 90 days since the last whole-blood donation, and marked available). Shelf life also varies by component (for example, red cells last about 42 days while platelets last about 5), which is why expiry is tracked per unit.

## Reliability Patterns

| Pattern | Where | Why |
|---|---|---|
| **Transactional outbox** | API → Kafka | Request is never saved without being published, or published without being saved |
| **Idempotent consumers** | All workers | Kafka is at-least-once, so duplicate events must be harmless |
| **Distributed lock + conditional update** | Donor acceptance | Prevents over-fulfilling a request or double-booking a donor |
| **Retry topics with backoff** | Notifier | Transient delivery failures are retried without blocking the main topic |
| **Dead-letter queue** | Notifier | Permanently failing messages are parked for review |
| **Circuit breaker** | Notification channels | A failing channel is paused instead of hammered |
| **Escalation timers** | Matcher | Unanswered requests widen the search radius automatically |
| **Cache rebuild** | Startup | Redis state is always recoverable from Postgres |

## Solution Structure

```
RaktSetu/
├── docker-compose.yml
├── README.md
├── src/
│   ├── Blood.Api/              # Minimal API + SignalR hub
│   ├── Blood.Domain/           # Compatibility, eligibility, urgency rules (no I/O)
│   ├── Blood.Infrastructure/   # EF Core (Npgsql), StackExchange.Redis, Confluent.Kafka
│   ├── Blood.OutboxRelay/      # Publishes outbox rows to Kafka
│   ├── Blood.Matcher/          # Bank-first, then donor matching + escalation
│   ├── Blood.StockMonitor/     # Shortage detection from stock events
│   ├── Blood.ExpiryScanner/    # Scheduled scan for units nearing expiry
│   ├── Blood.Notifier/         # Donor notifications with retry + DLQ
│   └── Blood.Simulator/        # Synthetic traffic for demos and load tests
├── tests/
│   ├── Blood.Domain.Tests/     # Compatibility matrix, eligibility
│   └── Blood.Integration.Tests/# Testcontainers: Postgres, Redis, Kafka
└── db/
    ├── schema.sql
    └── seed.sql
```

## Getting Started

### Prerequisites

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine + Compose)

### Run

```bash
# 1. Start infrastructure (Kafka in KRaft mode, Redis, Postgres)
docker compose up -d

# 2. Apply schema and seed data
psql "Host=localhost;Username=postgres;Password=postgres;Database=raktsetu" -f db/schema.sql -f db/seed.sql

# 3. Run the services (separate terminals)
dotnet run --project src/Blood.Api
dotnet run --project src/Blood.OutboxRelay
dotnet run --project src/Blood.Matcher
dotnet run --project src/Blood.StockMonitor
dotnet run --project src/Blood.ExpiryScanner
dotnet run --project src/Blood.Notifier
```

### Try it

```bash
curl -X POST http://localhost:5000/requests \
  -H "Content-Type: application/json" \
  -d '{
        "hospitalId": "<hospital-guid>",
        "bloodGroup": "O-",
        "unitsNeeded": 2,
        "urgency": "critical"
      }'
```

Then open the dashboard at `http://localhost:5000` to watch the request move through matching.

### Configuration

| Setting | Default | Description |
|---|---|---|
| `Matching:InitialRadiusKm` | `5` | First donor search radius |
| `Matching:EscalationStepKm` | `5` | Radius added on each escalation |
| `Matching:AcceptanceSlaMinutes` | `5` (critical) | Wait before escalating |
| `Donor:MinDaysBetweenDonations` | `90` | Eligibility interval |
| `Stock:ShortageThreshold` | `10` units | Per group, per bank |
| `Expiry:WarningHours` | `48` | Flag units expiring within this window |

## Simulator & Demo

`Blood.Simulator` generates synthetic hospitals, banks, donors, donations and a stream of random requests. A good demo script:

1. Seed 5 banks, 500 donors, 10 hospitals around one city.
2. Run the simulator at ~20 requests/minute with a skewed blood-group distribution.
3. Drain O- stock at one bank and watch a **shortage alert** fire.
4. Watch **expiry warnings** appear for near-expiry platelet units.
5. Stop the notifier mid-run, then restart it and observe **retries and DLQ** behaviour.

## Roadmap

- [x] Architecture and data model
- [ ] Docker Compose stack, schema and seed data
- [ ] Domain rules with unit tests (compatibility, eligibility)
- [ ] Request API with transactional outbox
- [ ] Bank-stock matching with Redis counters
- [ ] Donor geo matching and acceptance flow
- [ ] Expiry scanner and shortage monitor
- [ ] Notifier with retry topics, DLQ and circuit breaker
- [ ] SignalR live dashboard
- [ ] Simulator and load test
- [ ] Observability: structured logging, OpenTelemetry traces, health checks

## License

MIT (or your preferred license).
# RaktSetu
