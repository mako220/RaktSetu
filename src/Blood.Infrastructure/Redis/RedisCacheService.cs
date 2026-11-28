using Blood.Domain;
using Dapper;
using Microsoft.Extensions.Logging;
using Npgsql;
using StackExchange.Redis;

namespace Blood.Infrastructure.Redis;

public sealed class RedisCacheService
{
    private readonly NpgsqlDataSource _dataSource;
    private readonly IConnectionMultiplexer _redis;
    private readonly ILogger<RedisCacheService> _logger;

    public RedisCacheService(
        NpgsqlDataSource dataSource,
        IConnectionMultiplexer redis,
        ILogger<RedisCacheService> logger)
    {
        _dataSource = dataSource;
        _redis = redis;
        _logger = logger;
    }

    public async Task IncrementStockAsync(Guid bankId, BloodGroup group, long delta)
    {
        var db = _redis.GetDatabase();
        await db.StringIncrementAsync(RedisKeys.Stock(bankId, group), delta);
    }

    public async Task UpsertDonorGeoAsync(Guid donorId, BloodGroup group, double latitude, double longitude, bool available)
    {
        var db = _redis.GetDatabase();
        var key = RedisKeys.DonorsGeo(group);
        if (available)
        {
            await db.GeoAddAsync(key, longitude, latitude, donorId.ToString());
        }
        else
        {
            await db.GeoRemoveAsync(key, donorId.ToString());
        }
    }

    public async Task<long> GetStockCountAsync(Guid bankId, BloodGroup group)
    {
        var db = _redis.GetDatabase();
        var val = await db.StringGetAsync(RedisKeys.Stock(bankId, group));
        return val.HasValue && long.TryParse(val.ToString(), out var count) ? count : 0;
    }

    /// <summary>
    /// Rebuilds live stock counters and donor geo indexes from PostgreSQL.
    /// </summary>
    public async Task<(int StockKeys, int DonorGeoEntries)> RebuildFromDatabaseAsync(CancellationToken cancellationToken = default)
    {
        await using var conn = await _dataSource.OpenConnectionAsync(cancellationToken);
        var db = _redis.GetDatabase();

        var stockRows = await conn.QueryAsync<StockRow>(
            """
            SELECT bank_id AS BankId, blood_group AS BloodGroup, COUNT(*)::bigint AS Count
            FROM blood_units
            WHERE status = 'available' AND expires_at > NOW()
            GROUP BY bank_id, blood_group
            """);

        var stockCount = 0;
        foreach (var row in stockRows)
        {
            await db.StringSetAsync(RedisKeys.Stock(row.BankId, row.BloodGroup), row.Count);
            stockCount++;
        }

        // Clear existing donor geo keys before repopulating
        foreach (var group in Enum.GetValues<BloodGroup>())
        {
            await db.KeyDeleteAsync(RedisKeys.DonorsGeo(group));
        }

        var donorRows = await conn.QueryAsync<DonorGeoRow>(
            """
            SELECT id AS Id,
                   blood_group AS BloodGroup,
                   ST_Y(location::geometry) AS Latitude,
                   ST_X(location::geometry) AS Longitude
            FROM donors
            WHERE available = TRUE
            """);

        var donorCount = 0;
        foreach (var row in donorRows)
        {
            await db.GeoAddAsync(RedisKeys.DonorsGeo(row.BloodGroup), row.Longitude, row.Latitude, row.Id.ToString());
            donorCount++;
        }

        _logger.LogInformation("Rebuilt Redis cache: {StockKeys} stock keys, {DonorGeoEntries} donor geo entries",
            stockCount, donorCount);

        return (stockCount, donorCount);
    }

    private sealed record StockRow(Guid BankId, string BloodGroup, long Count);
    private sealed record DonorGeoRow(Guid Id, string BloodGroup, double Latitude, double Longitude);
}
