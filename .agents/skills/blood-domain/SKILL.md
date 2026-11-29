---
name: blood-domain
description: >-
  Guide for modifying and testing Blood.Domain and Blood.Domain.Tests.
  Use this skill when adding or updating blood compatibility rules, donor
  eligibility, component shelf-life, urgency policies, or domain entities.
---

# Blood.Domain Skill

`src/Blood.Domain` is a pure .NET 8 class library with **zero I/O and zero external NuGet dependencies**.

## Key Files

- `src/Blood.Domain/BloodGroup.cs` — `BloodGroup` enum (`ONegative`..`ABPositive`) and `BloodGroupExtensions` (`ToCode`, `ParseCode`, `TryParseCode`).
- `src/Blood.Domain/Enums.cs` — `BloodComponent`, `UrgencyLevel`, `UnitStatus`, `RequestStatus`, `MatchStatus`, `MatchSource`.
- `src/Blood.Domain/BloodCompatibility.cs` — `GetCompatibleDonorGroups(recipient)` (exact match first, universal donor `O-` last) and `IsCompatible(donor, recipient)`.
- `src/Blood.Domain/DonorEligibility.cs` — `IsEligible(...)` and `DaysUntilEligible(...)` (default 90-day cooldown).
- `src/Blood.Domain/ComponentShelfLife.cs` — `GetShelfLife(...)`, `CalculateExpiry(...)`, `IsExpired(...)`, `IsExpiringSoon(...)`.
- `src/Blood.Domain/UrgencyPolicy.cs` — `GetAcceptanceSla(...)` and `GetSearchRadiusKm(...)`.
- `src/Blood.Domain/Entities.cs` — immutable domain records (`Hospital`, `BloodBank`, `Donor`, `BloodUnit`, `BloodRequest`, `RequestMatch`, `OutboxMessage`, `AuditEntry`).

## Rules

1. Keep `Blood.Domain` completely free of database, Redis, Kafka, or HTTP dependencies.
2. Preserve exact-match-first, `O-`-last ordering in `BloodCompatibility`.
3. Add or update unit tests in `tests/Blood.Domain.Tests/` for every rule change.

## Verification

```bash
dotnet test tests/Blood.Domain.Tests/Blood.Domain.Tests.csproj
```
