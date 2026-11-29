---
name: blood-matcher
description: >-
  Guide for Blood.Matcher, the worker service that consumes requests.created,
  reserves compatible bank stock, searches nearby eligible donors via Redis GEO,
  and escalates unanswered requests. Use this skill when modifying matching or escalation logic.
---

# Blood.Matcher Skill

`src/Blood.Matcher` runs two background workers sharing `MatcherService`:

- `src/Blood.Matcher/MatcherConsumerWorker.cs` — consumes `requests.created` (consumer group `blood-matcher`), enforces Redis idempotency (`idem:{eventId}`), and commits offsets after processing.
- `src/Blood.Matcher/EscalationWorker.cs` — polls every 15s for open/matching requests past their `UrgencyPolicy.GetAcceptanceSla(...)` window and widens the search radius.
- `src/Blood.Matcher/MatcherService.cs` — core bank-first FEFO reservation + donor geo fallback logic.
- `src/Blood.Matcher/appsettings.json` — `Matching` (`InitialRadiusKm`, `EscalationStepKm`, `MaxRadiusKm`, `DonorCooldownMinutes`) and `Donor` (`MinDaysBetweenDonations`) settings.

## Matching Flow

1. **Bank-first**: iterates `BloodCompatibility.GetCompatibleDonorGroups(recipient)` (exact match first, `O-` last) across banks ordered by PostGIS `ST_Distance`, reserving earliest-expiring units (`FOR UPDATE SKIP LOCKED`), writing `request_matches` + `outbox` (`requests.matched`, `stock.changed`, `requests.fulfilled`), and decrementing Redis `stock:{bankId}:{group}`.
2. **Donor fallback**: if `units_remaining > 0`, runs `GeoSearchDonorsAsync`, skips donors on `donor:cooldown:{donorId}`, checks `DonorEligibility.IsEligible(...)`, queues `notifications.donor` in `outbox`, and sets cooldown.

## Run & Verify

```bash
dotnet run --project src/Blood.Matcher
```
