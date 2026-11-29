using System.Text.Json;
using Blood.Domain;
using Blood.Infrastructure.Events;
using Blood.Infrastructure.Kafka;
using Blood.Infrastructure.Redis;
using Dapper;
using Npgsql;

namespace Blood.ExpiryScanner;

public sealed class ExpiryScannerWorker : BackgroundService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly RedisCacheService _cache;
    private readonly IKafkaProducer _kafka;
    private readonly IConfiguration _config;
    private readonly ILogger<ExpiryScannerWorker> _logger;

    public ExpiryScannerWorker(
        NpgsqlDataSource dataSource,
        RedisCacheService cache,
        IKafkaProducer kafka,
        IConfiguration config,
        ILogger<ExpiryScannerWorker> logger)
    {
        _dataSource = dataSource;
        _cache = cache;
        _kafka = kafka;
        _config = config;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("ExpiryScanner started.");

        // Run cache rebuild on startup
        try
        {
            var (s, d) = await _cache.RebuildFromDatabaseAsync(stoppingToken);
            _logger.LogInformation("Startup cache rebuild: {StockKeys} stock keys, {DonorEntries} donor geo entries.", s, d);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Startup cache rebuild failed; continuing.");
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ScanAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in ExpiryScanner scan; retrying in 30s.");
            }

            await Task.Delay(TimeSpan.FromMinutes(1), stoppingToken);
        }
    }

    private async Task ScanAsync(CancellationToken ct)
    {
        var warningHours = _config.GetValue("Expiry:WarningHours", ComponentShelfLife.DefaultWarningHours);
        var now = DateTimeOffset.UtcNow;
        var warningCutoff = now.AddHours(warningHours);

        await using var conn = await _dataSource.OpenConnectionAsync(ct);

        // 1. Mark actually-expired units and decrement Redis stock
        var expiredUnits = (await conn.QueryAsync<ExpiredUnitRow>(
            """
            UPDATE blood_units
            SET status = 'expired'
            WHERE status = 'available'
              AND expires_at <= @Now
            RETURNING id AS Id, bank_id AS BankId, blood_group AS BloodGroup, component AS Component, expires_at AS ExpiresAt
            """,
            new { Now = now })).ToList();

        foreach (var unit in expiredUnits)
        {
            if (BloodGroupExtensions.TryParseCode(unit.BloodGroup, out var group))
            {
                await _cache.IncrementStockAsync(unit.BankId, group, -1);
            }

            _logger.LogInformation("Expired unit {UnitId} ({Group}, {Component}) at bank {BankId}.",
                unit.Id, unit.BloodGroup, unit.Component, unit.BankId);
        }

        // 2. Warn about units expiring soon
        var expiringUnits = (await conn.QueryAsync<ExpiringUnitRow>(
            """
            SELECT id AS Id, bank_id AS BankId, blood_group AS BloodGroup,
                   component AS Component, expires_at AS ExpiresAt
            FROM blood_units
            WHERE status = 'available'
              AND expires_at > @Now
              AND expires_at <= @Cutoff
            """,
            new { Now = now, Cutoff = warningCutoff })).ToList();

        foreach (var unit in expiringUnits)
        {
            var hoursRemaining = (unit.ExpiresAt - now).TotalHours;
            var alertEvt = new AlertExpiryEvent(
                Guid.NewGuid(), unit.BankId, unit.Id, unit.BloodGroup, unit.Component,
                unit.ExpiresAt, Math.Round(hoursRemaining, 1), now);

            await _kafka.PublishAsync(
                KafkaTopics.AlertsExpiry,
                unit.BankId.ToString(),
                JsonSerializer.Serialize(alertEvt, KafkaTopics.JsonOptions),
                ct);

            _logger.LogWarning("Expiry warning: unit {UnitId} ({Group}) expires in {Hours:F1}h at bank {BankId}.",
                unit.Id, unit.BloodGroup, hoursRemaining, unit.BankId);
        }

        if (expiredUnits.Count > 0 || expiringUnits.Count > 0)
        {
            _logger.LogInformation("Scan complete: {Expired} expired, {Expiring} expiry warnings.",
                expiredUnits.Count, expiringUnits.Count);
        }
    }

    private sealed record ExpiredUnitRow(Guid Id, Guid BankId, string BloodGroup, string Component, DateTimeOffset ExpiresAt);
    private sealed record ExpiringUnitRow(Guid Id, Guid BankId, string BloodGroup, string Component, DateTimeOffset ExpiresAt);
}
