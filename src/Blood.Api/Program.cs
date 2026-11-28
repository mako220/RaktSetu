using System.Text.Json;
using Blood.Domain;
using Blood.Infrastructure;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Redis;
using Dapper;
using Npgsql;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();
builder.Services.AddBloodInfrastructure(builder.Configuration, includeKafkaProducer: false);

var app = builder.Build();

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.MapGet("/health", async (NpgsqlDataSource db, IConnectionMultiplexer redis, CancellationToken ct) =>
{
    await using var conn = await db.OpenConnectionAsync(ct);
    var pgOk = await conn.ExecuteScalarAsync<int>("SELECT 1") == 1;
    var redisPing = await redis.GetDatabase().PingAsync();

    return Results.Ok(new
    {
        status = "healthy",
        postgres = pgOk,
        redisLatencyMs = redisPing.TotalMilliseconds
    });
});

app.MapPost("/requests", async (CreateRequestDto dto, NpgsqlDataSource db, CancellationToken ct) =>
{
    if (!BloodGroupExtensions.TryParseCode(dto.BloodGroup, out var bloodGroup))
        return Results.BadRequest(new { error = $"Invalid bloodGroup '{dto.BloodGroup}'." });

    if (dto.UnitsNeeded <= 0)
        return Results.BadRequest(new { error = "unitsNeeded must be greater than 0." });

    if (!Enum.TryParse<UrgencyLevel>(dto.Urgency, ignoreCase: true, out var urgency))
        return Results.BadRequest(new { error = $"Invalid urgency '{dto.Urgency}'. Use critical, high, or routine." });

    var requestId = Guid.NewGuid();
    var now = DateTimeOffset.UtcNow;
    var groupCode = bloodGroup.ToCode();
    var urgencyCode = urgency.ToString().ToLowerInvariant();

    var evt = new RequestCreatedEvent(
        EventId: Guid.NewGuid(),
        RequestId: requestId,
        HospitalId: dto.HospitalId,
        BloodGroup: groupCode,
        UnitsNeeded: dto.UnitsNeeded,
        Urgency: urgencyCode,
        CreatedAt: now);

    var payload = JsonSerializer.Serialize(evt, KafkaTopics.JsonOptions);

    await using var conn = await db.OpenConnectionAsync(ct);
    await using var tx = await conn.BeginTransactionAsync(ct);

    await conn.ExecuteAsync(
        """
        INSERT INTO requests (id, hospital_id, blood_group, units_needed, units_remaining, urgency, status, created_at)
        VALUES (@Id, @HospitalId, @BloodGroup, @UnitsNeeded, @UnitsNeeded, @Urgency, 'open', @CreatedAt)
        """,
        new
        {
            Id = requestId,
            dto.HospitalId,
            BloodGroup = groupCode,
            dto.UnitsNeeded,
            Urgency = urgencyCode,
            CreatedAt = now
        },
        tx);

    await conn.ExecuteAsync(
        """
        INSERT INTO outbox (id, topic, key, payload, created_at)
        VALUES (@Id, @Topic, @Key, @Payload::jsonb, @CreatedAt)
        """,
        new
        {
            Id = Guid.NewGuid(),
            Topic = KafkaTopics.RequestsCreated,
            Key = requestId.ToString(),
            Payload = payload,
            CreatedAt = now
        },
        tx);

    await conn.ExecuteAsync(
        """
        INSERT INTO audit_log (id, entity, entity_id, action, actor, at, details)
        VALUES (@Id, 'request', @EntityId, 'created', 'hospital_api', @At, @Details::jsonb)
        """,
        new
        {
            Id = Guid.NewGuid(),
            EntityId = requestId,
            At = now,
            Details = payload
        },
        tx);

    await tx.CommitAsync(ct);

    return Results.Accepted($"/requests/{requestId}", new { requestId, status = "open", bloodGroup = groupCode, urgency = urgencyCode });
});

app.MapGet("/requests", async (NpgsqlDataSource db, CancellationToken ct) =>
{
    await using var conn = await db.OpenConnectionAsync(ct);
    var rows = await conn.QueryAsync(
        """
        SELECT id, hospital_id AS hospitalId, blood_group AS bloodGroup,
               units_needed AS unitsNeeded, units_remaining AS unitsRemaining,
               urgency, status, created_at AS createdAt
        FROM requests
        ORDER BY created_at DESC
        LIMIT 50
        """);
    return Results.Ok(rows);
});

app.MapGet("/requests/{id:guid}", async (Guid id, NpgsqlDataSource db, CancellationToken ct) =>
{
    await using var conn = await db.OpenConnectionAsync(ct);
    var request = await conn.QuerySingleOrDefaultAsync(
        """
        SELECT id, hospital_id AS hospitalId, blood_group AS bloodGroup,
               units_needed AS unitsNeeded, units_remaining AS unitsRemaining,
               urgency, status, created_at AS createdAt
        FROM requests
        WHERE id = @Id
        """,
        new { Id = id });

    if (request is null) return Results.NotFound();

    var matches = await conn.QueryAsync(
        """
        SELECT id, request_id AS requestId, donor_id AS donorId, unit_id AS unitId,
               source, status, created_at AS createdAt
        FROM request_matches
        WHERE request_id = @Id
        ORDER BY created_at ASC
        """,
        new { Id = id });

    return Results.Ok(new { request, matches });
});

app.MapPost("/donors", async (CreateDonorDto dto, NpgsqlDataSource db, RedisCacheService cache, CancellationToken ct) =>
{
    if (!BloodGroupExtensions.TryParseCode(dto.BloodGroup, out var bloodGroup))
        return Results.BadRequest(new { error = $"Invalid bloodGroup '{dto.BloodGroup}'." });

    var donorId = Guid.NewGuid();
    var groupCode = bloodGroup.ToCode();

    await using var conn = await db.OpenConnectionAsync(ct);
    await conn.ExecuteAsync(
        """
        INSERT INTO donors (id, name, blood_group, last_donation_at, location, available, phone)
        VALUES (@Id, @Name, @BloodGroup, @LastDonationAt, ST_SetSRID(ST_MakePoint(@Lon, @Lat), 4326)::geography, @Available, @Phone)
        """,
        new
        {
            Id = donorId,
            dto.Name,
            BloodGroup = groupCode,
            dto.LastDonationAt,
            Lon = dto.Longitude,
            Lat = dto.Latitude,
            dto.Available,
            dto.Phone
        });

    await cache.UpsertDonorGeoAsync(donorId, bloodGroup, dto.Latitude, dto.Longitude, dto.Available);

    return Results.Created($"/donors/{donorId}", new { donorId, bloodGroup = groupCode, dto.Available });
});

app.MapPost("/donations", async (RecordDonationDto dto, NpgsqlDataSource db, RedisCacheService cache, CancellationToken ct) =>
{
    if (!BloodGroupExtensions.TryParseCode(dto.BloodGroup, out var bloodGroup))
        return Results.BadRequest(new { error = $"Invalid bloodGroup '{dto.BloodGroup}'." });

    if (!Enum.TryParse<BloodComponent>(dto.Component, ignoreCase: true, out var component))
        return Results.BadRequest(new { error = $"Invalid component '{dto.Component}'. Use WholeBlood, RedCells, Platelets, or Plasma." });

    var now = DateTimeOffset.UtcNow;
    var expiresAt = ComponentShelfLife.CalculateExpiry(component, now);
    var unitId = Guid.NewGuid();
    var groupCode = bloodGroup.ToCode();
    var componentCode = component switch
    {
        BloodComponent.WholeBlood => "whole_blood",
        BloodComponent.RedCells => "red_cells",
        BloodComponent.Platelets => "platelets",
        BloodComponent.Plasma => "plasma",
        _ => throw new ArgumentOutOfRangeException()
    };

    var donationEvt = new DonationCompletedEvent(Guid.NewGuid(), dto.BankId, unitId, dto.DonorId, groupCode, componentCode, now, expiresAt);
    var stockEvt = new StockChangedEvent(Guid.NewGuid(), dto.BankId, groupCode, Delta: 1, Reason: "donation", OccurredAt: now);

    await using var conn = await db.OpenConnectionAsync(ct);
    await using var tx = await conn.BeginTransactionAsync(ct);

    await conn.ExecuteAsync(
        """
        INSERT INTO blood_units (id, bank_id, blood_group, component, collected_at, expires_at, status)
        VALUES (@Id, @BankId, @BloodGroup, @Component, @CollectedAt, @ExpiresAt, 'available')
        """,
        new
        {
            Id = unitId,
            dto.BankId,
            BloodGroup = groupCode,
            Component = componentCode,
            CollectedAt = now,
            ExpiresAt = expiresAt
        },
        tx);

    if (dto.DonorId is not null)
    {
        await conn.ExecuteAsync(
            "UPDATE donors SET last_donation_at = @Now WHERE id = @DonorId",
            new { Now = now, DonorId = dto.DonorId },
            tx);
    }

    await conn.ExecuteAsync(
        """
        INSERT INTO outbox (id, topic, key, payload, created_at)
        VALUES (@Id1, @Topic1, @Key, @Payload1::jsonb, @Now),
               (@Id2, @Topic2, @Key, @Payload2::jsonb, @Now)
        """,
        new
        {
            Id1 = Guid.NewGuid(),
            Topic1 = KafkaTopics.DonationsCompleted,
            Payload1 = JsonSerializer.Serialize(donationEvt, KafkaTopics.JsonOptions),
            Id2 = Guid.NewGuid(),
            Topic2 = KafkaTopics.StockChanged,
            Payload2 = JsonSerializer.Serialize(stockEvt, KafkaTopics.JsonOptions),
            Key = dto.BankId.ToString(),
            Now = now
        },
        tx);

    await tx.CommitAsync(ct);

    await cache.IncrementStockAsync(dto.BankId, bloodGroup, 1);

    return Results.Created($"/units/{unitId}", new { unitId, bloodGroup = groupCode, component = componentCode, expiresAt });
});

app.MapGet("/banks/{bankId:guid}/stock", async (Guid bankId, RedisCacheService cache) =>
{
    var stock = new Dictionary<string, long>();
    foreach (var group in Enum.GetValues<BloodGroup>())
    {
        stock[group.ToCode()] = await cache.GetStockCountAsync(bankId, group);
    }
    return Results.Ok(new { bankId, stock });
});

app.MapPost("/admin/cache/rebuild", async (RedisCacheService cache, CancellationToken ct) =>
{
    var (stockKeys, donorEntries) = await cache.RebuildFromDatabaseAsync(ct);
    return Results.Ok(new { stockKeys, donorEntries });
});

app.Run();

public sealed record CreateRequestDto(Guid HospitalId, string BloodGroup, int UnitsNeeded, string Urgency);
public sealed record CreateDonorDto(string Name, string BloodGroup, double Latitude, double Longitude, bool Available, string Phone, DateTimeOffset? LastDonationAt = null);
public sealed record RecordDonationDto(Guid BankId, string BloodGroup, string Component, Guid? DonorId = null);
