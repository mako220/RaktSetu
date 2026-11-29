using System.Text.Json;
using Blood.Domain;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Redis;
using Dapper;
using Npgsql;

namespace Blood.Matcher;

public sealed class MatcherService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly RedisCacheService _cache;
    private readonly IConfiguration _config;
    private readonly ILogger<MatcherService> _logger;

    public MatcherService(
        NpgsqlDataSource dataSource,
        RedisCacheService cache,
        IConfiguration config,
        ILogger<MatcherService> logger)
    {
        _dataSource = dataSource;
        _cache = cache;
        _config = config;
        _logger = logger;
    }

    public async Task MatchRequestAsync(Guid requestId, CancellationToken ct)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        var req = await conn.QuerySingleOrDefaultAsync<RequestWithHospitalRow>(
            """
            SELECT r.id AS Id,
                   r.hospital_id AS HospitalId,
                   r.blood_group AS BloodGroup,
                   r.units_remaining AS UnitsRemaining,
                   r.urgency AS Urgency,
                   r.status AS Status,
                   r.escalation_step AS EscalationStep,
                   ST_Y(h.location::geometry) AS HospitalLat,
                   ST_X(h.location::geometry) AS HospitalLon
            FROM requests r
            JOIN hospitals h ON h.id = r.hospital_id
            WHERE r.id = @RequestId
            """,
            new { RequestId = requestId });

        if (req is null || req.UnitsRemaining <= 0 || req.Status is "fulfilled" or "cancelled" or "expired")
        {
            return;
        }

        var recipientGroup = BloodGroupExtensions.ParseCode(req.BloodGroup);
        var compatibleGroups = BloodCompatibility.GetCompatibleDonorGroups(recipientGroup);
        var unitsRemaining = req.UnitsRemaining;

        // 1. Bank-first matching: check nearby banks ordered by distance, exact blood group first
        var nearbyBanks = (await conn.QueryAsync<Guid>(
            """
            SELECT id
            FROM blood_banks
            ORDER BY ST_Distance(location, ST_SetSRID(ST_MakePoint(@Lon, @Lat), 4326)::geography) ASC
            """,
            new { Lon = req.HospitalLon, Lat = req.HospitalLat })).ToList();

        foreach (var group in compatibleGroups)
        {
            if (unitsRemaining <= 0) break;

            foreach (var bankId in nearbyBanks)
            {
                if (unitsRemaining <= 0) break;

                var cachedStock = await _cache.GetStockCountAsync(bankId, group);
                if (cachedStock <= 0) continue;

                var reserved = await TryReserveUnitsFromBankAsync(
                    conn, req.Id, req.HospitalId, req.BloodGroup, bankId, group, unitsRemaining, ct);

                if (reserved > 0)
                {
                    unitsRemaining -= reserved;
                    await _cache.IncrementStockAsync(bankId, group, -reserved);
                    _logger.LogInformation(
                        "Reserved {Count} {Group} unit(s) from bank {BankId} for request {RequestId}. Remaining: {Remaining}",
                        reserved, group.ToCode(), bankId, req.Id, unitsRemaining);
                }
            }
        }

        if (unitsRemaining <= 0)
        {
            return;
        }

        // 2. Donor geo fallback
        await NotifyEligibleDonorsAsync(conn, req, compatibleGroups, ct);
    }

    public async Task EscalateStaleRequestsAsync(CancellationToken ct)
    {
        var initialRadius = _config.GetValue("Matching:InitialRadiusKm", UrgencyPolicy.DefaultInitialRadiusKm);
        var stepKm = _config.GetValue("Matching:EscalationStepKm", UrgencyPolicy.DefaultEscalationStepKm);
        var maxRadius = _config.GetValue("Matching:MaxRadiusKm", UrgencyPolicy.DefaultMaxRadiusKm);

        await using var conn = await _dataSource.OpenConnectionAsync(ct);
        var openRequests = (await conn.QueryAsync<EscalationCandidateRow>(
            """
            SELECT r.id AS Id,
                   r.hospital_id AS HospitalId,
                   r.blood_group AS BloodGroup,
                   r.units_remaining AS UnitsRemaining,
                   r.urgency AS Urgency,
                   r.status AS Status,
                   r.escalation_step AS EscalationStep,
                   COALESCE(r.last_escalated_at, r.created_at) AS LastActivityAt,
                   ST_Y(h.location::geometry) AS HospitalLat,
                   ST_X(h.location::geometry) AS HospitalLon
            FROM requests r
            JOIN hospitals h ON h.id = r.hospital_id
            WHERE r.units_remaining > 0
              AND r.status IN ('matching', 'partially_fulfilled')
            """)).ToList();

        var now = DateTimeOffset.UtcNow;
        foreach (var req in openRequests)
        {
            if (!Enum.TryParse<UrgencyLevel>(req.Urgency, ignoreCase: true, out var urgency))
                continue;

            var sla = UrgencyPolicy.GetAcceptanceSla(urgency);
            if (now - req.LastActivityAt < sla)
                continue;

            var currentRadius = UrgencyPolicy.GetSearchRadiusKm(req.EscalationStep, initialRadius, stepKm, maxRadius);
            if (currentRadius >= maxRadius)
                continue;

            var nextStep = req.EscalationStep + 1;
            await conn.ExecuteAsync(
                "UPDATE requests SET escalation_step = @Step, last_escalated_at = @Now WHERE id = @Id",
                new { Step = nextStep, Now = now, req.Id });

            var recipientGroup = BloodGroupExtensions.ParseCode(req.BloodGroup);
            var compatibleGroups = BloodCompatibility.GetCompatibleDonorGroups(recipientGroup);
            var updated = new RequestWithHospitalRow(
                req.Id, req.HospitalId, req.BloodGroup, req.UnitsRemaining,
                req.Urgency, req.Status, nextStep, req.HospitalLat, req.HospitalLon);

            await NotifyEligibleDonorsAsync(conn, updated, compatibleGroups, ct);
            _logger.LogInformation("Escalated request {RequestId} to step {Step}.", req.Id, nextStep);
        }
    }

    private static async Task<int> TryReserveUnitsFromBankAsync(
        NpgsqlConnection conn,
        Guid requestId,
        Guid hospitalId,
        string recipientBloodGroup,
        Guid bankId,
        BloodGroup unitGroup,
        int maxToTake,
        CancellationToken ct)
    {
        var groupCode = unitGroup.ToCode();
        var now = DateTimeOffset.UtcNow;

        await using var tx = await conn.BeginTransactionAsync(ct);

        var unitIds = (await conn.QueryAsync<Guid>(
            """
            SELECT id
            FROM blood_units
            WHERE bank_id = @BankId
              AND blood_group = @Group
              AND status = 'available'
              AND expires_at > NOW()
            ORDER BY expires_at ASC
            LIMIT @Take
            FOR UPDATE SKIP LOCKED
            """,
            new { BankId = bankId, Group = groupCode, Take = maxToTake },
            tx)).ToList();

        if (unitIds.Count == 0)
        {
            await tx.CommitAsync(ct);
            return 0;
        }

        await conn.ExecuteAsync(
            "UPDATE blood_units SET status = 'reserved' WHERE id = ANY(@Ids)",
            new { Ids = unitIds.ToArray() },
            tx);

        var updatedRemaining = await conn.ExecuteScalarAsync<int>(
            """
            UPDATE requests
            SET units_remaining = units_remaining - @Count,
                status = CASE WHEN units_remaining - @Count = 0 THEN 'fulfilled' ELSE 'partially_fulfilled' END
            WHERE id = @RequestId AND units_remaining >= @Count
            RETURNING units_remaining
            """,
            new { Count = unitIds.Count, RequestId = requestId },
            tx);

        foreach (var unitId in unitIds)
        {
            var matchId = Guid.NewGuid();
            await conn.ExecuteAsync(
                """
                INSERT INTO request_matches (id, request_id, unit_id, source, status, created_at)
                VALUES (@Id, @RequestId, @UnitId, 'bank', 'confirmed', @Now)
                """,
                new { Id = matchId, RequestId = requestId, UnitId = unitId, Now = now },
                tx);

            var matchedEvt = new RequestMatchedEvent(
                Guid.NewGuid(), requestId, matchId, "bank", bankId, unitId, null, updatedRemaining, now);

            await InsertOutboxAsync(conn, tx, KafkaTopics.RequestsMatched, requestId.ToString(), matchedEvt, now);
        }

        var stockEvt = new StockChangedEvent(
            Guid.NewGuid(), bankId, groupCode, -unitIds.Count, "reserved_for_request", now);
        await InsertOutboxAsync(conn, tx, KafkaTopics.StockChanged, bankId.ToString(), stockEvt, now);

        if (updatedRemaining == 0)
        {
            var fulfilledEvt = new RequestFulfilledEvent(
                Guid.NewGuid(), requestId, hospitalId, recipientBloodGroup, now);
            await InsertOutboxAsync(conn, tx, KafkaTopics.RequestsFulfilled, requestId.ToString(), fulfilledEvt, now);
        }

        await tx.CommitAsync(ct);
        return unitIds.Count;
    }

    private async Task NotifyEligibleDonorsAsync(
        NpgsqlConnection conn,
        RequestWithHospitalRow req,
        IReadOnlyList<BloodGroup> compatibleGroups,
        CancellationToken ct)
    {
        var initialRadius = _config.GetValue("Matching:InitialRadiusKm", UrgencyPolicy.DefaultInitialRadiusKm);
        var stepKm = _config.GetValue("Matching:EscalationStepKm", UrgencyPolicy.DefaultEscalationStepKm);
        var maxRadius = _config.GetValue("Matching:MaxRadiusKm", UrgencyPolicy.DefaultMaxRadiusKm);
        var cooldownMinutes = _config.GetValue("Matching:DonorCooldownMinutes", 30);
        var minDays = _config.GetValue("Donor:MinDaysBetweenDonations", DonorEligibility.DefaultMinDaysBetweenDonations);

        var radiusKm = UrgencyPolicy.GetSearchRadiusKm(req.EscalationStep, initialRadius, stepKm, maxRadius);
        var now = DateTimeOffset.UtcNow;

        var candidates = new List<(Guid DonorId, double DistanceKm)>();
        foreach (var group in compatibleGroups)
        {
            var hits = await _cache.GeoSearchDonorsAsync(group, req.HospitalLat, req.HospitalLon, radiusKm);
            foreach (var hit in hits)
            {
                if (!await _cache.IsDonorOnCooldownAsync(hit.DonorId))
                {
                    candidates.Add((hit.DonorId, hit.DistanceKm));
                }
            }
        }

        await using var tx = await conn.BeginTransactionAsync(ct);

        await conn.ExecuteAsync(
            """
            UPDATE requests
            SET status = CASE WHEN status = 'open' THEN 'matching' ELSE status END,
                last_escalated_at = @Now
            WHERE id = @Id
            """,
            new { req.Id, Now = now },
            tx);

        if (candidates.Count > 0)
        {
            var donorIds = candidates.Select(c => c.DonorId).Distinct().ToArray();
            var donorRows = (await conn.QueryAsync<DonorEligibilityRow>(
                """
                SELECT id AS Id, available AS Available, last_donation_at AS LastDonationAt
                FROM donors
                WHERE id = ANY(@Ids)
                """,
                new { Ids = donorIds },
                tx)).ToDictionary(d => d.Id);

            var notified = 0;
            foreach (var (donorId, distanceKm) in candidates.OrderBy(c => c.DistanceKm))
            {
                if (!donorRows.TryGetValue(donorId, out var donor)) continue;
                if (!DonorEligibility.IsEligible(donor.Available, donor.LastDonationAt, now, minDays)) continue;

                var evt = new NotificationDonorEvent(
                    Guid.NewGuid(), req.Id, donorId, req.HospitalId, req.BloodGroup,
                    req.Urgency, Math.Round(distanceKm, 2), Attempt: 1, now);

                await InsertOutboxAsync(conn, tx, KafkaTopics.NotificationsDonor, donorId.ToString(), evt, now);
                await _cache.SetDonorCooldownAsync(donorId, TimeSpan.FromMinutes(cooldownMinutes));
                notified++;
            }

            _logger.LogInformation(
                "Queued {Count} donor notification(s) within {RadiusKm} km for request {RequestId}.",
                notified, radiusKm, req.Id);
        }

        await tx.CommitAsync(ct);
    }

    private static Task InsertOutboxAsync<T>(
        NpgsqlConnection conn,
        NpgsqlTransaction tx,
        string topic,
        string key,
        T payloadObj,
        DateTimeOffset now)
    {
        var payload = JsonSerializer.Serialize(payloadObj, KafkaTopics.JsonOptions);
        return conn.ExecuteAsync(
            """
            INSERT INTO outbox (id, topic, key, payload, created_at)
            VALUES (@Id, @Topic, @Key, @Payload::jsonb, @Now)
            """,
            new { Id = Guid.NewGuid(), Topic = topic, Key = key, Payload = payload, Now = now },
            tx);
    }

    private sealed record RequestWithHospitalRow(
        Guid Id, Guid HospitalId, string BloodGroup, int UnitsRemaining,
        string Urgency, string Status, int EscalationStep, double HospitalLat, double HospitalLon);

    private sealed record EscalationCandidateRow(
        Guid Id, Guid HospitalId, string BloodGroup, int UnitsRemaining,
        string Urgency, string Status, int EscalationStep, DateTimeOffset LastActivityAt,
        double HospitalLat, double HospitalLon);

    private sealed record DonorEligibilityRow(Guid Id, bool Available, DateTimeOffset? LastDonationAt);
}
